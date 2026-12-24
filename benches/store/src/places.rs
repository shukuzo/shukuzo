//! The slice over a deeper state in a store of 64 blocks per file, holding a block at each place a
//! read finds its state: its blocks committed one finality batch each, each complete file range
//! closed before the next commit as the store's closing task closes it, and its last four blocks
//! imported above the head without finality as a following node imports them. The head, 8,870,699, reads the flat state
//! under the finalized blocks of its range's second segment; 8,870,703 is held; the first segment
//! of the open range 8,870,656..=8,870,719 has drained; 8,870,592..=8,870,655 is the newest closed
//! range and 8,870,528..=8,870,591 the oldest; the first kept block, 8,870,575, is the bootstrap
//! snapshot's.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_store::prepare;
use shukuzo_test_support::slice::Slice;
use sp_core::H256;

use crate::slice;

/// The slice's blocks the store finalizes; the rest it holds above them.
const FINALIZED: usize = 124;

/// A place: its name as a line spells it, the block read there, and a block beside it whose
/// reads take the same files, at which a line first reads its keys so that the line finds the
/// database and file pages warm and only its own block's values unread.
pub(crate) struct Place {
    pub name: &'static str,
    pub number: u32,
    pub hash: H256,
    pub beside: (u32, H256),
}

/// The store, the slice it holds, and its places, the head first.
pub(crate) struct Places {
    pub slice: slice::Bootstrapped,
    pub deep: Slice,
    pub places: Vec<Place>,
}

pub(crate) fn places() -> Places {
    with_cache(slice::CACHE_BYTES)
}

pub(crate) fn with_cache(cache_bytes: u64) -> Places {
    let deep = slice::deep();
    let (slice, blocks) = slice::bootstrapped_with(&deep, cache_bytes);
    let mut hashes = vec![(deep.first.0.number, deep.first.0.hash())];
    hashes.extend(
        blocks.iter().map(|block| (block.finalized.header().number, block.finalized.hash())),
    );
    let mut blocks = blocks.into_iter();
    for block in blocks.by_ref().take(FINALIZED) {
        slice.store.close_all().unwrap();
        slice.commit(block);
    }
    slice.store.close_all().unwrap();
    let preparation = prepare::Backend::new(Arc::clone(&slice.store));
    for block in blocks {
        let _ = slice.hold(&preparation, block.followed());
    }
    let hash = |number: u32| hashes.iter().find(|(at, _)| *at == number).unwrap().1;
    let places = [
        ("at the head", 8_870_699, 8_870_698),
        ("at a held block", 8_870_703, 8_870_702),
        ("in the open range", 8_870_671, 8_870_670),
        ("in the newest closed range", 8_870_623, 8_870_622),
        ("in the oldest closed range", 8_870_583, 8_870_582),
        ("at the first kept block", 8_870_575, 8_870_576),
    ]
    .into_iter()
    .map(|(name, number, beside)| Place {
        name,
        number,
        hash: hash(number),
        beside: (beside, hash(beside)),
    })
    .collect();
    Places { slice, deep, places }
}

impl Places {
    pub(crate) fn place(&self, name: &str) -> &Place {
        self.places.iter().find(|place| place.name == name).unwrap()
    }

    /// The first state's main-trie keys that blocks rewrite and none removes, but the well-known
    /// keys, spread: each is present at every place, which holds its own version.
    pub(crate) fn written(&self) -> Vec<&[u8]> {
        let removed: BTreeSet<&[u8]> = self
            .writes()
            .filter(|(_, value)| value.is_none())
            .map(|(key, _)| key.as_slice())
            .collect();
        let written: BTreeSet<&[u8]> = self.writes().map(|(key, _)| key.as_slice()).collect();
        spread(written.into_iter().filter(|key| {
            !key.starts_with(b":")
                && self.deep.state[&None].contains_key(*key)
                && !removed.contains(key)
        }))
    }

    /// The first state's main-trie keys no block writes, but the well-known keys, spread: every
    /// place reads the first state's version.
    pub(crate) fn unwritten(&self) -> Vec<&[u8]> {
        let written: BTreeSet<&[u8]> = self.writes().map(|(key, _)| key.as_slice()).collect();
        spread(
            self.deep.state[&None]
                .keys()
                .map(Vec::as_slice)
                .filter(|key| !key.starts_with(b":") && !written.contains(key)),
        )
    }

    /// The main-trie keys the slice's first 40 blocks remove and no later block writes again,
    /// spread: absent at the head and in the newest closed range, each kept as a removal.
    pub(crate) fn removed(&self) -> Vec<&[u8]> {
        let mut last = BTreeMap::new();
        for (index, changes) in self.deep.changes.iter().enumerate() {
            for (key, value) in changes.get(&None).into_iter().flatten() {
                let _ = last.insert(key.as_slice(), (index, value.is_none()));
            }
        }
        spread(
            last.into_iter()
                .filter(|(key, (index, removed))| *removed && *index < 40 && !key.starts_with(b":"))
                .map(|(key, _)| key),
        )
    }

    /// The first state's largest child trie, as its storage key names it, and its keys, spread.
    pub(crate) fn child(&self) -> (&[u8], Vec<&[u8]>) {
        let (child, trie) = self
            .deep
            .state
            .iter()
            .filter_map(|(child, trie)| Some((child.as_deref()?, trie)))
            .max_by_key(|(_, trie)| trie.len())
            .unwrap();
        (child, spread(trie.keys().map(Vec::as_slice)))
    }

    /// Keys just after written keys, which no state of the slice holds, spread as those are.
    pub(crate) fn absent(&self) -> Vec<Vec<u8>> {
        let written: BTreeSet<&[u8]> = self.writes().map(|(key, _)| key.as_slice()).collect();
        self.written()
            .into_iter()
            .map(|key| [key, &[0]].concat())
            .filter(|key| {
                !self.deep.state[&None].contains_key(key) && !written.contains(key.as_slice())
            })
            .collect()
    }

    /// The System.Account key the slice's blocks rewrite most often.
    pub(crate) fn hottest_account(&self) -> &[u8] {
        let mut counts = BTreeMap::new();
        for (key, _) in self.writes().filter(|(key, _)| key.starts_with(&account())) {
            *counts.entry(key.as_slice()).or_insert(0_u32) += 1;
        }
        counts.into_iter().max_by_key(|(_, count)| *count).unwrap().0
    }

    /// The main-trie keys a block writes.
    fn writes(&self) -> impl Iterator<Item = &(Vec<u8>, Option<Vec<u8>>)> {
        self.deep.changes.iter().filter_map(|changes| changes.get(&None)).flatten()
    }
}

/// The storage prefix of System.Account.
pub(crate) fn account() -> [u8; 32] {
    [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Account")]
        .concat()
        .try_into()
        .unwrap()
}

/// `keys` in the order of their BLAKE2-256 hashes, which spreads any run of them over the key
/// space, as a block's reads are.
fn spread<'a>(keys: impl Iterator<Item = &'a [u8]>) -> Vec<&'a [u8]> {
    let mut keys: Vec<_> = keys.collect();
    keys.sort_by_cached_key(|key| sp_crypto_hashing::blake2_256(key));
    keys
}
