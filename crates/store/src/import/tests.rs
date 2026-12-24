use std::sync::Arc;

use parity_scale_codec::{Encode, Output};
use scale_info::TypeInfo;
use shukuzo_core::memory::Budget;

use crate::file::{Kind, Storage};
use crate::{ErrorKind, Store, StoreError};

pub(crate) mod kept;
pub(crate) mod points;

impl crate::import::Changes {
    /// The latest native version of `key` at or before `block` in this captured file, read
    /// within the reader workspace the caller reserves.
    pub(crate) fn point(
        &self,
        key: &[u8],
        block: u32,
        allowance: usize,
    ) -> Result<Option<crate::file::Row>, StoreError> {
        let mut pages = self.pin.raw(allowance)?;
        let mut decoding = crate::file::raw::paged::Decoding::default();
        let Some(row) = allowance.checked_sub(pages.row_required()?) else {
            return Err(StoreError::InsufficientMemory);
        };
        let Some(selected) = pages.select(&mut decoding, key, block)? else { return Ok(None) };
        Ok(Some(pages.row(&mut decoding, key, &selected, row)?))
    }
}

/// A runtime's dummy call enum: one pallet's calls at index 0.
#[derive(TypeInfo)]
pub(crate) enum Call {
    Pallet(PalletCall),
}

impl Encode for Call {
    fn encode_to<W: Output + ?Sized>(&self, dest: &mut W) {
        let Self::Pallet(call) = self;
        dest.push_byte(0);
        call.encode_to(dest);
    }
}

#[derive(TypeInfo)]
pub(crate) enum PalletCall {
    Read(u32),
}

impl Encode for PalletCall {
    fn encode_to<W: Output + ?Sized>(&self, dest: &mut W) {
        let Self::Read(value) = self;
        dest.push_byte(0);
        value.encode_to(dest);
    }
}

fn budget() -> Arc<Budget> {
    Arc::new(Budget::try_new(1 << 30).unwrap())
}

/// The common writer's authenticated output, held pending publication.
pub(crate) fn written(
    source: &Arc<Store>,
    store: &Arc<Store>,
    kind: Storage,
    range: crate::file::Range,
) -> crate::close::testing::Pending {
    crate::close::testing::produce(source, store, &Kind::Storage(kind), &range, &budget()).unwrap()
}

pub(crate) fn record_written(store: &Arc<Store>, kind: Storage, range: crate::file::Range) {
    let _ = written(store, store, kind, range).record().unwrap();
}

#[test]
fn written_range_synchronizes_before_closing() {
    let code = kept::runtime(false);
    let (_directory, store, _) = kept::history(core::array::from_fn(|_| code.clone()));
    let verified = written(
        &store,
        &store,
        Storage::Snapshot(shukuzo_core::merkle::Entry::Extrinsics),
        crate::file::Range::Snapshot(4095),
    );
    let pending = store.core().shared.directory.join("pending");
    let observed = Arc::new(core::sync::atomic::AtomicUsize::new(0));
    let (checking, weak) = (Arc::clone(&observed), Arc::downgrade(&store));
    let observer: crate::sync::testing::Observer = Arc::new(move |_, path, _| {
        if path.parent() == Some(pending.as_path()) {
            let store = weak.upgrade().unwrap();
            assert!(
                store.closing().try_lock().is_some(),
                "pending file synchronizes before closing"
            );
            let _ = checking.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
        }
    });
    let observing = crate::sync::testing::observe(&store.core().shared.directory, observer);
    let result = verified.record();
    drop(observing);
    let _ = result.unwrap();
    assert_eq!(observed.load(core::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn scale_decoding_preserves_refusal_and_codec_causes() {
    let bytes = vec![7_u8; 32].encode();
    let small = Arc::new(Budget::try_new(1).unwrap());
    let mut charge = small.charge(0).unwrap();
    let refused = shukuzo_core::scale::decode_all_with::<Vec<u8>, _, _, _>(
        &bytes,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )
    .unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Exhausted);
    assert!(matches!(refused, StoreError::InsufficientMemory));
    let budget = Arc::new(Budget::try_new(1024).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let decoded: Vec<u8> = shukuzo_core::scale::decode_all_with(
        &bytes,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )
    .unwrap();
    assert_eq!(decoded, vec![7; 32]);
    let mut trailing = bytes;
    trailing.push(0);
    let error = shukuzo_core::scale::decode_all_with::<Vec<u8>, _, _, _>(
        &trailing,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(matches!(error, StoreError::Decode(_)), "{error}");
    let source = core::error::Error::source(&error).unwrap();
    assert_eq!(format!("{source}"), "trailing SCALE bytes");
}
