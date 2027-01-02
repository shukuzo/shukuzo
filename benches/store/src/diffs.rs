//! The storage diff between two finalized states of the store `places` builds, as
//! `archive_v1_storageDiff` reads it: the main-trie keys whose values differ, with their values.
//! One block's diff from its parent at each finalized place but the first kept block, and the
//! diff over 16 and 64 blocks ending in the newest closed range and at the head.
//! Each read runs with a 64 MiB and a 256 MiB store cache, named on its line.

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_store::BlockTrie;
use shukuzo_test_utils::bench;
use sp_state_machine::Backend as _;

use crate::{places, slice};

/// The main-trie keys whose values differ between the state after block `ancestor` and the state
/// after its descendant, with their values in the latter.
pub(crate) fn diff(
    state: &BlockTrie,
    ancestor: (&BlockTrie, u32),
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    changed(state, ancestor.0, &candidates(state, ancestor))
}

fn candidates(state: &BlockTrie, (previous, ancestor): (&BlockTrie, u32)) -> Vec<Vec<u8>> {
    let Some(keys) = state.transition_keys(previous, ancestor).unwrap() else {
        panic!("the store keeps the transition")
    };
    let (found, more) = keys
        .page(None, &[], None, usize::MAX, &mut shukuzo_core::memory::Charge::default())
        .unwrap();
    assert!(!more);
    found
}

fn changed(
    state: &BlockTrie,
    previous: &BlockTrie,
    keys: &[Vec<u8>],
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    keys.iter()
        .filter_map(|key| {
            let value = state.storage(key).unwrap();
            (value != previous.storage(key).unwrap()).then(|| (key.clone(), value))
        })
        .collect()
}

pub(crate) fn run() {
    for cache_bytes in [64 << 20, slice::CACHE_BYTES] {
        reads(cache_bytes);
    }
}

fn reads(cache_bytes: u64) {
    let cache = format!("with a {} MiB cache", cache_bytes >> 20);
    let places = places::with_cache(cache_bytes);
    let store = &places.slice.store;
    let hash = |number: u32| {
        let at = sp_runtime::generic::BlockId::Number(number);
        store.finalized(Some(&at)).unwrap().unwrap().hash()
    };
    let state = |hash| store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
    for name in [
        "at the head",
        "in the open range",
        "in the newest closed range",
        "in the oldest closed range",
    ] {
        let last = places.place(name).number;
        let (from, to) = (hash(last - 1), hash(last));
        bench::bench(&format!("storage diff of one block {name} {cache}"), 2, || {
            diff(&state(to), (&state(from), last - 1))
        });
        let (after, previous) = (state(to), state(from));
        bench::bench(&format!("candidate keys of one block {name} {cache}"), 2, || {
            candidates(&after, (&previous, last - 1))
        });
        let keys = candidates(&after, (&previous, last - 1));
        bench::bench(&format!("endpoint values of one block {name} {cache}"), 2, || {
            changed(&after, &previous, &keys)
        });
    }
    for (name, last) in [("in the newest closed range", 8_870_655), ("at the head", 8_870_699)] {
        for length in [16, 64] {
            let (from, to) = (hash(last - length), hash(last));
            bench::bench(&format!("storage diff over {length} blocks {name} {cache}"), 1, || {
                diff(&state(to), (&state(from), last - length))
            });
        }
    }
}
