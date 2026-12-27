use core::fmt;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_storage::ChildInfo;

use crate::changes::Changes;
use crate::file::raw::paged::rows::KeyRows;
use crate::file::{Kind, Storage};
use crate::state::FlatStorage;
use crate::store::{Committed, Hold};
use crate::{BlockTrie, StoreError, availability};

/// Ordered candidate keys from both states' complete transitions after one common ancestor.
///
/// The coverage check and every page use the same immutable file and lineage owners.
pub struct TransitionKeys<'state> {
    /// The unfinalized writes of both states.
    payloads: [&'state [Arc<Changes>]; 2],
    /// The common ancestor block; every changed block lies strictly after it.
    ancestor: u32,
    /// The blocks after the ancestor that generations and files hold.
    blocks: RangeInclusive<u32>,
    published: &'state Committed,
    chain: H256,
    #[expect(dead_code, reason = "the work lease keeps transition history across pages")]
    hold: Hold,
}

impl fmt::Debug for TransitionKeys<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransitionKeys").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

impl<'state> TransitionKeys<'state> {
    pub(crate) fn try_new(
        state: &'state BlockTrie,
        previous: &'state BlockTrie,
        ancestor: u32,
    ) -> Result<Option<Self>, StoreError> {
        let (flat, earlier) = (state.flat(), previous.flat());
        let numbers = (flat.position()?.number, earlier.position()?.number);
        if ancestor > numbers.0.min(numbers.1) {
            return Err(StoreError::InvalidRange);
        }
        let (Some(at), Some(before)) = (flat.at, earlier.at) else { return Ok(None) };
        let blocks = match ancestor.checked_add(1) {
            Some(first) => first..=at.number.max(before.number),
            None => RangeInclusive::new(1, 0),
        };
        let hold = flat.publication.hold(ancestor).captured();
        let published = newest(flat, earlier);
        hold.check(&published.published, numbers.0.min(numbers.1).min(ancestor.saturating_add(1)))?;
        if !blocks.is_empty() && !availability::transitions(published, &blocks) {
            return Ok(None);
        }
        Ok(Some(TransitionKeys {
            payloads: [flat.changes(), earlier.changes()],
            ancestor,
            blocks,
            published,
            chain: flat.chain.genesis_hash(),
            hold,
        }))
    }
}

fn newest<'state>(first: &'state FlatStorage, second: &'state FlatStorage) -> &'state Committed {
    let first = first.publication.committed();
    let second = second.publication.committed();
    if first.commit >= second.commit { first } else { second }
}

impl TransitionKeys<'_> {
    /// The changed raw keys of one trie under `prefix`, in order and strictly after `after` when
    /// supplied: as many as encode within `max_bytes`, and at least one. Also says whether more
    /// follow. `charge` holds the keys, and beside them one file's reader at a time.
    pub fn page(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        after: Option<&[u8]>,
        max_bytes: usize,
        charge: &mut Charge,
    ) -> Result<(Vec<Vec<u8>>, bool), StoreError> {
        crate::import::check(charge)?;
        let after = after.filter(|after| *after >= prefix);
        let child = child.map(ChildInfo::storage_key);
        let cut_charge = charge.split(0);
        let mut page =
            Page { keys: Vec::new(), bytes: 0, max_bytes, cut: None, cut_charge, charge };
        let finalized = self
            .published
            .sources
            .iter()
            .filter(|(_, range, _)| {
                range.start() <= self.blocks.end() && range.end() >= self.blocks.start()
            })
            .flat_map(|(_, _, lineage)| lineage.changes())
            .filter(|changes| self.blocks.contains(&changes.number()));
        let unfinalized =
            self.payloads.into_iter().flatten().filter(|changes| changes.number() > self.ancestor);
        let mut seen: usize = 0;
        for changes in finalized.chain(unfinalized) {
            for key in crate::generation::keys(changes, child, prefix, after) {
                seen += 1;
                crate::import::check_batch(page.charge, seen)?;
                if page.keep(key)?.is_break() {
                    break;
                }
            }
        }
        if self.blocks.is_empty() {
            return Ok((page.keys, page.cut.is_some()));
        }
        let mut decoder = None;
        match child {
            Some(child) => {
                let kind = Kind::Storage(Storage::Changes(Entry::Child(Box::from(child))));
                self.read_files(&kind, prefix, after, &mut decoder, &mut page)?;
            }
            None => {
                let catalogue = &self.published.published.catalogue;
                let regions = crate::store::changed_regions(catalogue, &self.blocks, prefix, after);
                for (kind, region) in regions {
                    if page.is_past(region.bytes()) {
                        break;
                    }
                    self.read_files(kind, prefix, after, &mut decoder, &mut page)?;
                }
            }
        }
        Ok((page.keys, page.cut.is_some()))
    }

    /// Offers `page` the keys that the files of `kind` changed in the blocks, a file at a time.
    fn read_files(
        &self,
        kind: &Kind,
        prefix: &[u8],
        after: Option<&[u8]>,
        decoder: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        page: &mut Page<'_>,
    ) -> Result<(), StoreError> {
        for (_, kept) in self.published.published.catalogue.overlapping(kind, &self.blocks) {
            let (pages, _held_guard) =
                kept.held(&self.chain, kind).charged(page.charge.budget())?;
            let prefix = if prefix.is_empty() { None } else { Some(Vec::from(prefix)) };
            let mut rows = KeyRows::new(pages, self.blocks.clone(), prefix);
            if let Some(after) = after {
                rows.seek_key(Bound::Excluded(Vec::from(after)));
            }
            rows.restore_decoder(decoder.take());
            let mut seen: usize = 0;
            // Bound: each pass takes one changed key until the file ends or the page is past it.
            while let Some(key) = rows.changed_key()? {
                seen += 1;
                crate::import::check_batch(page.charge, seen)?;
                if page.keep(&key)?.is_break() {
                    break;
                }
            }
            *decoder = rows.take_decoder();
        }
        Ok(())
    }
}

/// The least keys offered so far that fit one page, in order.
struct Page<'charge> {
    keys: Vec<Vec<u8>>,
    /// The encoded bytes of `keys`.
    bytes: usize,
    max_bytes: usize,
    /// The least key without room: the page ends before it.
    cut: Option<Vec<u8>>,
    cut_charge: Charge,
    charge: &'charge mut Charge,
}

impl Page<'_> {
    /// Whether `key` and every later one lie past the page.
    fn is_past(&self, key: &[u8]) -> bool {
        self.cut.as_ref().is_some_and(|cut| key >= cut.as_slice())
    }

    /// Releases any prior `cut` and charges `bytes` for the next one.
    fn charge_cut(&mut self, bytes: usize) -> Result<(), StoreError> {
        self.cut = None;
        self.cut_charge.shrink(self.cut_charge.bytes());
        self.cut_charge.grow(bytes)?;
        Ok(())
    }

    /// Keeps `key` in order, or breaks where it lies past the page.
    fn keep(&mut self, key: &[u8]) -> Result<ControlFlow<()>, StoreError> {
        if self.is_past(key) {
            return Ok(ControlFlow::Break(()));
        }
        let place = match self.keys.last() {
            Some(last) if last.as_slice() >= key => {
                self.keys.binary_search_by(|kept| kept.as_slice().cmp(key))
            }
            _ => Err(self.keys.len()),
        };
        let Err(at) = place else { return Ok(ControlFlow::Continue(())) };
        if at == self.keys.len()
            && !self.keys.is_empty()
            && self.bytes.saturating_add(key.encoded_size()) > self.max_bytes
        {
            self.charge_cut(key.len())?;
            self.cut = Some(Vec::from(key));
            return Ok(ControlFlow::Break(()));
        }
        self.charge.grow(size_of::<Vec<u8>>() + key.len())?;
        self.bytes += key.encoded_size();
        #[expect(
            clippy::disallowed_methods,
            reason = "a binary search position is at most the length"
        )]
        self.keys.insert(at, Vec::from(key));
        // Bound: each pass takes the greatest key until the rest fits or one is left.
        while self.bytes > self.max_bytes && self.keys.len() > 1 {
            let Some(last) = self.keys.pop() else { break };
            self.charge.shrink(size_of::<Vec<u8>>() + last.len());
            self.bytes -= last.encoded_size();
            self.charge_cut(last.len())?;
            self.cut = Some(last);
        }
        Ok(ControlFlow::Continue(()))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use shukuzo_core::merkle;
    mod counts;
    mod generated;

    use super::*;
    use crate::file::Range;

    /// The keys that the generations and files of `published` changed in `blocks`.
    fn persisted<'published>(
        store: &crate::Store,
        published: &'published Committed,
        blocks: RangeInclusive<u32>,
    ) -> TransitionKeys<'published> {
        TransitionKeys {
            payloads: [&[], &[]],
            ancestor: blocks.start().saturating_sub(1),
            hold: Hold::Captured(*blocks.start()),
            blocks,
            published,
            chain: store.chain().genesis_hash(),
        }
    }

    fn candidate(
        store: &crate::Store,
        child: Option<&ChildInfo>,
        blocks: &RangeInclusive<u32>,
        prefix: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let published = store.core().published.load_full();
        Ok(persisted(store, &published, blocks.clone())
            .page(child, prefix, None, 0, &mut Charge::default())?
            .0
            .pop())
    }

    /// A segment's version in the blocks is found whatever a later segment holds, and each
    /// namespace keeps its own keys.
    #[test]
    fn segment_candidates_keep_earlier_segments_and_child_namespaces() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = [0x44; 32];
        let low = [&prefix[..], b"a"].concat();
        let high = [&prefix[..], b"z"].concat();
        let row = |child: Option<&[u8]>, key: &[u8], block| {
            crate::close::tests::change(
                crate::generation::KeyRef::Storage { child, key },
                block,
                Some(merkle::StorageBytes::inline(b"v")),
            )
            .unwrap()
        };
        crate::close::tests::segment_rows(
            &store,
            vec![row(None, &low, 4095), row(Some(b"child"), &low, 4095)],
        )
        .unwrap();
        crate::close::tests::segment_rows(
            &store,
            vec![row(None, &low, 4097), row(None, &high, 4097)],
        )
        .unwrap();
        let child = ChildInfo::new_default(b"child");
        for child in [None, Some(&child)] {
            let Some(key) = candidate(&store, child, &(4095..=4096), &prefix).unwrap() else {
                panic!("the later segment hid the earlier version")
            };
            assert_eq!(key, low);
        }
        assert!(candidate(&store, None, &(4096..=4096), &prefix).unwrap().is_none());
    }

    /// Accepted overlapping changes files end in any order, so a file nested in an earlier one
    /// and ending before the blocks hides none of the earlier file's keys.
    #[test]
    fn transition_keys_read_nested_overlapping_files() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::keyed_through(directory.path(), 31);
        let prefix = [0x14; 32];
        let key = |suffix: u8| [&prefix[..], &[suffix]].concat();
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        for (blocks, written, block) in [(1..=31, 3, 20), (10..=15, 1, 12)] {
            let _ = crate::import::tests::points::record(
                &store,
                &changes,
                Range::Changes(blocks),
                &[crate::file::raw::storage(
                    &key(written),
                    block,
                    Some(merkle::StorageBytes::inline(b"v")),
                    32 << 20,
                )
                .unwrap()],
            );
        }
        let Some(found) = candidate(&store, None, &(20..=20), &prefix).unwrap() else {
            panic!("the nested file hid the outer file's write at 20")
        };
        assert_eq!(found, key(3));
    }

    /// Comparing block `u32::MAX` with itself needs no transition history and yields no keys.
    #[test]
    fn self_diff_at_max_block_needs_no_transitions() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let mut facts = store.core().facts();
        facts.committed = None;
        let published = Arc::new(store.core().opened(facts).unwrap());
        let state = BlockTrie::try_new(
            crate::state::FinalizedView {
                core: Arc::clone(store.core()),
                published,
                hold: None,
                at: Some(crate::block::Key { number: u32::MAX, hash: [0; 32] }),
                root: H256::zero(),
                merkle: None,
                code: None,
            },
            Arc::clone(store.chain()),
            Arc::clone(store.runtimes()),
            None,
            &mut Charge::default(),
        )
        .unwrap();
        let keys = state.transition_keys(&state, u32::MAX).unwrap().unwrap();
        assert_eq!(
            keys.page(None, &[], None, 1 << 20_u32, &mut Charge::default()).unwrap(),
            (Vec::new(), false)
        );
    }
}
