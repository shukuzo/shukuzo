//! The reads SQL's history relations make of one storage entry, System.Account, in the store
//! `places` builds: a point read of one key at a block, as a statement reads `entry_at` for a
//! complete key, at each finalized place for the keys of the entry the slice's blocks rewrite,
//! each once at its block after the block beside it read it; the history of the entry over 1, 16
//! and 64 blocks, as the changes relations scan it; and the blocks at which one key changed over
//! 1, 16 and 64 blocks, as `state_queryStorage` reads them, in the newest closed range and up to
//! the head.
//! Each read runs with a 64 MiB and a 256 MiB store cache, named on its line.

use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_store::Store;
use shukuzo_store::file::{Kind, Storage};
use sp_core::H256;

use crate::{places, slice};

/// The keys a point line reads one per call at its block.
const KEYS: usize = 200;

/// The entry's history over `blocks`, as a changes relation scans it: captured at the store's
/// head, then read batch by batch.
fn history(store: &Arc<Store>, entry: &Entry, blocks: RangeInclusive<u32>) -> usize {
    let head = store.finalized(None).unwrap().unwrap();
    let inputs = [shukuzo_store::import::Requested {
        entries: BTreeSet::from([entry.clone()]),
        blocks: blocks.clone(),
    }];
    let captured = store.history(&head, &inputs, None).unwrap();
    let kind = Kind::Storage(Storage::Changes(entry.clone()));
    let mut rows = captured.scan(&kind, blocks).unwrap();
    let mut read = 0;
    while let Some(batch) =
        rows.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None).unwrap()
    {
        read += batch.len();
    }
    read
}

/// The blocks among `blocks` at which `key` changed, read from the state after the last, as
/// `state_queryStorage` reads them after the key's value at the first.
fn changes(store: &Store, hash: H256, key: &[u8], blocks: RangeInclusive<u32>) -> usize {
    let state = store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
    let ControlFlow::Continue(Some(versions)) =
        state.storage_changes(None, key, blocks, || false).unwrap()
    else {
        panic!("the store keeps the key's history over the blocks")
    };
    versions.map(Result::unwrap).count()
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
    let prefix: [u8; 32] =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Account")]
            .concat()
            .try_into()
            .unwrap();
    let entry = Entry::Main(Key::Prefix(prefix));
    let written: Vec<&[u8]> =
        places.written().into_iter().filter(|key| key.starts_with(&prefix)).take(KEYS).collect();
    let head = store.finalized(None).unwrap().unwrap();
    let numbers = [
        ("at the head", 8_870_699, 8_870_698),
        ("in the open range", 8_870_671, 8_870_670),
        ("in the newest closed range", 8_870_623, 8_870_622),
        ("in the oldest closed range", 8_870_583, 8_870_582),
        ("at the first kept block", 8_870_575, 8_870_576),
    ];
    for (name, block, beside) in numbers {
        let sources = store.require_point(&head, &entry, beside).unwrap();
        for key in &written {
            let _ = core::hint::black_box(
                sources
                    .row(
                        key,
                        shukuzo_store::availability::Provenance::Applied,
                        &mut shukuzo_core::memory::Charge::default(),
                    )
                    .0
                    .unwrap(),
            );
        }
        shukuzo_test_utils::bench::bench(
            &format!("require a point of one entry {name} with a {cache_mib} MiB cache"),
            2_000,
            || store.require_point(&head, &entry, block).unwrap(),
        );
        let sources = store.require_point(&head, &entry, block).unwrap();
        let mut keys = written.iter();
        let calls = u32::try_from(written.len() - 1).unwrap();
        shukuzo_test_utils::bench::bench(
            &format!("point read of written keys {name} with a {cache_mib} MiB cache"),
            calls,
            || {
                sources
                    .row(
                        keys.next().unwrap(),
                        shukuzo_store::availability::Provenance::Applied,
                        &mut shukuzo_core::memory::Charge::default(),
                    )
                    .0
                    .unwrap()
            },
        );
    }
    let spans = [
        ("in the newest closed range", 8_870_655, [1, 16, 64]),
        ("up to the head", 8_870_699, [1, 16, 64]),
    ];
    // The entry's key the slice's blocks rewrite most often.
    let key = places
        .deep
        .changes
        .iter()
        .filter_map(|changes| changes.get(&None))
        .flatten()
        .map(|(key, _)| key)
        .filter(|key| key.starts_with(&prefix))
        .fold(BTreeMap::new(), |mut counts, key| {
            *counts.entry(key).or_insert(0_u32) += 1;
            counts
        })
        .into_iter()
        .max_by_key(|(_, count)| *count)
        .unwrap()
        .0;
    let hash = |number: u32| {
        let at = sp_runtime::generic::BlockId::Number(number);
        store.finalized(Some(&at)).unwrap().unwrap().hash()
    };
    for (name, last, lengths) in spans {
        let at = hash(last);
        for length in lengths {
            let blocks = last + 1 - length..=last;
            shukuzo_test_utils::bench::bench(
                &format!(
                    "history of one entry over {length} blocks {name} with a {cache_mib} MiB cache"
                ),
                20,
                || history(store, &entry, blocks.clone()),
            );
            shukuzo_test_utils::bench::bench(
                &format!(
                    "changes of one key over {length} blocks {name} with a {cache_mib} MiB cache"
                ),
                200,
                || changes(store, at, key, blocks.clone()),
            );
        }
    }
}
