//! The account index lookup, as SQL's index relations read where an account appears: a history
//! captured at the store's head, then a directed walk of one member over 1, 16 or 64 blocks.
//! The account is the one the newest closed range of `places` rewrites most often.

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use scale_info::Path;
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::import::{Direction, Occurrence};

use crate::places;

/// The index rows under `account` over `blocks`.
fn lookup(store: &Arc<Store>, account: &[u8], blocks: RangeInclusive<u32>) -> usize {
    let entry = Entry::Index(Path {
        segments: ["sp_core", "crypto", "AccountId32"].map(str::to_owned).to_vec(),
    });
    let budget = Arc::new(Budget::try_new(256 << 20).unwrap());
    let head = store.finalized(None).unwrap().unwrap();
    let inputs = [shukuzo_store::import::Requested {
        entries: BTreeSet::from([entry.clone()]),
        blocks: blocks.clone(),
    }];
    let history = store.history(&head, &inputs, Some(&budget)).unwrap();
    let (index, refusal) = store
        .prepare_lookup(
            Arc::new(history),
            entry,
            Occurrence::Keys,
            blocks.clone(),
            Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let admit = budget.charge(0).unwrap();
    let mut cursor =
        index.cursor_in(blocks, account, Direction::Forward, usize::MAX, &admit).unwrap();
    let mut found = 0;
    while let Some(row) = cursor.advance(&index, &admit) {
        let _ = row.unwrap();
        found += 1;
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
        .encode();
    for length in [1, 16, 64] {
        let blocks = 8_870_656 - length..=8_870_655;
        let line = format!(
            "look up an account in the index over {length} blocks in the newest closed range"
        );
        shukuzo_test_utils::bench::bench(&line, 20, || lookup(store, &account, blocks.clone()));
    }
}
