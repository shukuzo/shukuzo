use crate::file::{Kind, Storage};
use crate::{ErrorKind, Store, StoreError};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::scale::decode_all_with;

pub(crate) mod kept;
mod native_batches;
pub(crate) mod points;

const WORK: usize = 32 << 20;

fn budget() -> Arc<Budget> {
    Arc::new(Budget::new(1 << 30).unwrap())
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
    let pending = store.core().directory.join("pending");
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
    let observing = crate::sync::testing::observe(&store.core().directory, observer);
    let result = verified.record();
    drop(observing);
    let _ = result.unwrap();
    assert_eq!(observed.load(core::sync::atomic::Ordering::SeqCst), 1);
}

/// Encodes `value` as SCALE into a buffer of exactly its encoded size, admitted to this
/// charge before it is allocated; the charge then follows the buffer.
fn encode(
    charge: &mut Charge,
    value: &impl parity_scale_codec::Encode,
) -> Result<Vec<u8>, StoreError> {
    let mut encoded = Vec::new();
    charge.reserve(&mut encoded, value.encoded_size())?;
    value.encode_to(&mut encoded);
    Ok(encoded)
}

#[test]
fn scale_decoding_preserves_refusal_and_codec_causes() {
    let bytes = vec![7_u8; 32].encode();
    let small = Arc::new(Budget::new(1).unwrap());
    let mut charge = small.charge(0).unwrap();
    let refused = decode_all_with::<Vec<u8>, _, _, _>(
        &bytes,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )
    .unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Exhausted);
    assert!(matches!(refused, StoreError::InsufficientMemory));
    let budget = Arc::new(Budget::new(1024).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let decoded: Vec<u8> = decode_all_with(
        &bytes,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )
    .unwrap();
    assert_eq!(decoded, vec![7; 32]);
    let mut trailing = bytes;
    trailing.push(0);
    let error = decode_all_with::<Vec<u8>, _, _, _>(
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

/// Encoding admits exactly the encoded size, not the codec's larger size hint, and a budget
/// that cannot admit it refuses before any buffer is allocated.
#[test]
fn encoding_admits_exactly_its_encoded_size() {
    let records = vec![(1_u64, 6_u32), (2, 11), (3, 20)];
    let bytes = records.encoded_size();
    assert!(records.size_hint() > bytes);
    let budget = Arc::new(Budget::new(bytes).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let encoded = encode(&mut charge, &records).unwrap();
    assert_eq!(encoded, records.encode());
    assert_eq!((encoded.len(), encoded.capacity(), charge.bytes()), (bytes, bytes, bytes));
    drop((encoded, charge));
    let short = Arc::new(Budget::new(bytes - 1).unwrap());
    let mut charge = short.charge(0).unwrap();
    let error = encode(&mut charge, &records).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exhausted, "{error}");
    assert_eq!((charge.bytes(), short.remaining_shared()), (0, bytes - 1));
}

#[test]
fn grandpa_justification_encoding_charges_its_capacity() {
    let header =
        shukuzo_test_support::history::chain(1, sp_core::H256::zero(), [sp_core::H256::zero()])
            .remove(0);
    let pair = <sp_consensus_grandpa::AuthorityPair as sp_core::Pair>::from_seed(&[3; 32]);
    let proof = shukuzo_test_support::justification::justification(&header, &[pair], 1, 0);
    let bytes = proof.encoded_size();
    let hinted = proof.encode();
    assert!(hinted.capacity() > bytes);
    let budget = Arc::new(Budget::new(bytes).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let encoded = encode(&mut charge, &proof).unwrap();
    assert_eq!(encoded, hinted);
    assert_eq!((encoded.len(), encoded.capacity(), charge.bytes()), (bytes, bytes, bytes));
}
