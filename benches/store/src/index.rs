//! The account index lookup, as SQL's index relations read where an account appears: a history
//! captured for the index of `AccountId32` keys at the store's head, its index sources prepared
//! from the files closing wrote, then each index file's rows under the account read batch by
//! batch. Over 1, 16 and 64 blocks of the newest closed range of the store
//! `places` builds, for the account of the System.Account key the slice's blocks rewrite most
//! often.

use crate::places;
use core::ops::RangeInclusive;
use parking_lot::Mutex;
use scale_info::Path;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::import::Occurrence;
use shukuzo_test_utils::bench::bench;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// The index rows under `account` over `blocks`.
fn lookup(store: &Arc<Store>, account: &[u8], blocks: RangeInclusive<u32>) -> usize {
    let entry = Entry::Index(Path {
        segments: ["sp_core", "crypto", "AccountId32"].map(str::to_owned).to_vec(),
    });
    let budget = Arc::new(Budget::new(256 << 20).unwrap());
    let head = store.finalized(None).unwrap().unwrap();
    let inputs = [shukuzo_store::import::Requested {
        entries: Some(BTreeSet::from([entry.clone()])),
        blocks: blocks.clone(),
    }];
    let history = store.history(&head, &inputs, Some(&budget)).unwrap();
    let index = Arc::new(
        store
            .prepare_lookup(
                Arc::new(history),
                entry,
                Occurrence::Keys,
                blocks,
                &[account],
                &budget,
                &|| true,
            )
            .unwrap(),
    );
    let mut found = 0;
    for (kind, range) in index.files() {
        let mut rows = index.scan(kind, range).unwrap();
        rows.restrict_prefix(account.to_vec()).unwrap();
        let output = Mutex::new(budget.charge(0).unwrap());
        loop {
            let mut workspace = budget.charge(0).unwrap();
            let reserve =
                |bytes| output.lock().resize(bytes).map_err(shukuzo_store::StoreError::from);
            let Some(batch) = rows.read_with(&mut workspace, &reserve, None).unwrap() else {
                break;
            };
            found += batch.len();
            drop(batch);
            output.lock().resize(rows.retained_output_bytes().unwrap()).unwrap();
        }
    }
    found
}

pub(crate) fn run() {
    let places = places::places();
    let store = &places.slice.store;
    let prefix =
        [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(b"Account")].concat();
    // A System.Account key is the prefix, the account's BLAKE2-128 and the account.
    let account = places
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
        .0[48..]
        .to_vec();
    for length in [1, 16, 64] {
        let blocks = 8_870_656 - length..=8_870_655;
        let line = format!(
            "look up an account in the index over {length} blocks in the newest closed range"
        );
        bench(&line, 20, || lookup(store, &account, blocks.clone()));
    }
}
