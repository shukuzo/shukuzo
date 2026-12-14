//! The storage diff between two finalized states of the store `places` builds, as
//! `archive_v1_storageDiff` reads it: the main-trie keys whose values differ, with their values.
//! One block's diff from its parent at each finalized place but the first kept block, and the
//! diff over 16 and 64 blocks ending in the newest closed range and at the head.
//! Each read runs with a 64 MiB and a 256 MiB store cache, named on its line.

use core::ops::ControlFlow;

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_store::{BlockTrie, Store};
use sp_core::H256;
use sp_state_machine::Backend as _;

use crate::{places, slice};

/// The main-trie keys whose values differ between the state after block `from`, numbered
/// `ancestor`, and the state after its descendant `to`, with their values in the latter.
fn diff(store: &Store, from: H256, ancestor: u32, to: H256) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let state = store.state_at(to, TrieCacheContext::Untrusted).unwrap();
    let previous = store.state_at(from, TrieCacheContext::Untrusted).unwrap();
    let ControlFlow::Continue(Some(keys)) =
        state.transition_keys(&previous, ancestor, &|| false).unwrap()
    else {
        panic!("the store keeps the transition")
    };
    let mut diff = Vec::new();
    let mut after = None;
    while let ControlFlow::Continue(Some(key)) =
        keys.next(None, &[], after.as_deref(), &|| false).unwrap()
    {
        let value = state.storage(&key).unwrap();
        if value != previous.storage(&key).unwrap() {
            diff.push((key.clone(), value));
        }
        after = Some(key);
    }
    diff
}

fn candidates(state: &BlockTrie, previous: &BlockTrie, ancestor: u32) -> Vec<Vec<u8>> {
    let ControlFlow::Continue(Some(keys)) =
        state.transition_keys(previous, ancestor, &|| false).unwrap()
    else {
        panic!("the store keeps the transition")
    };
    let mut found = Vec::new();
    while let ControlFlow::Continue(Some(key)) =
        keys.next(None, &[], found.last().map(Vec::as_slice), &|| false).unwrap()
    {
        found.push(key);
    }
    found
}

pub(crate) fn run() {
    for cache_bytes in [64 << 20, slice::CACHE_BYTES] {
        reads(cache_bytes);
    }
}

fn reads(cache_bytes: u64) {
    let cache_mib = cache_bytes >> 20;
    let places = places::with_cache(cache_bytes);
    let store = &places.slice.store;
    let hash = |number: u32| {
        let at = sp_runtime::generic::BlockId::Number(number);
        store.finalized(Some(&at)).unwrap().unwrap().hash()
    };
    for (name, last) in [
        ("at the head", 8_870_699),
        ("in the open range", 8_870_671),
        ("in the newest closed range", 8_870_623),
        ("in the oldest closed range", 8_870_583),
    ] {
        let (from, to) = (hash(last - 1), hash(last));
        shukuzo_test_utils::bench::bench(
            &format!("storage diff of one block {name} with a {cache_mib} MiB cache"),
            2,
            || diff(store, from, last - 1, to),
        );
        let state = store.state_at(to, TrieCacheContext::Untrusted).unwrap();
        let previous = store.state_at(from, TrieCacheContext::Untrusted).unwrap();
        let keys = candidates(&state, &previous, last - 1);
        shukuzo_test_utils::bench::bench(
            &format!("candidate keys of one block {name} with a {cache_mib} MiB cache"),
            2,
            || candidates(&state, &previous, last - 1),
        );
        shukuzo_test_utils::bench::bench(
            &format!("endpoint values of one block {name} with a {cache_mib} MiB cache"),
            2,
            || {
                keys.iter()
                    .filter_map(|key| {
                        let value = state.storage(key).unwrap();
                        if value != previous.storage(key).unwrap() {
                            Some((key.clone(), value))
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>()
            },
        );
    }
    for (name, last) in [("in the newest closed range", 8_870_655), ("at the head", 8_870_699)] {
        for length in [16, 64] {
            let (from, to) = (hash(last - length), hash(last));
            shukuzo_test_utils::bench::bench(
                &format!("storage diff over {length} blocks {name} with a {cache_mib} MiB cache"),
                1,
                || diff(store, from, last - length, to),
            );
        }
    }
}
