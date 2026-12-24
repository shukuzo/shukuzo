//! Stores built from the committed slice of recorded Finney blocks, each with its finalized
//! head and the one server of every statement asked of it, as the node holds them.
use core::ops::RangeInclusive;
use std::sync::Arc;

use shukuzo_store::finality::Finalized;
use sp_core::crypto::{AccountId32, Ss58Codec as _};

use crate::query::Head;
use crate::slice::{self, Built};

/// The file width: closed ranges and an open range above them.
pub(crate) const BLOCKS_PER_FILE: u32 = 32;

/// `System.Account`'s prefix: an account's key follows it with its hash and the account.
pub(crate) const ACCOUNT: &str = "26aa394eea5630e07c48ae0c9558cef7b99d880ec681799c0cf30e8886371da9";

/// The `System.Account` entries at the slice's final block: the accounts of its first state with
/// every block's recorded changes applied.
pub(crate) const ACCOUNTS: usize = 999;

fn open(built: Built) -> (Built, Finalized, Head) {
    let head = built.store.finalized(None).unwrap().unwrap();
    let owner = Head::new(Arc::clone(&built.store));
    (built, head, owner)
}

/// The whole slice, its complete ranges closed.
pub(crate) fn whole() -> (Built, Finalized, Head) {
    open(slice::build(BLOCKS_PER_FILE))
}

/// The slice up to the end of its last complete range, and that range, not yet closed.
pub(crate) fn unclosed() -> (Built, Finalized, Head, RangeInclusive<u32>) {
    let last = shukuzo_test_support::slice::slice().blocks.last().unwrap().header.number;
    let end = last - (last + 1) % BLOCKS_PER_FILE;
    let (built, head, owner) = open(slice::imported(BLOCKS_PER_FILE, Some(end)));
    let range = built.store.unclosed().unwrap().unwrap();
    assert_eq!(range, end + 1 - BLOCKS_PER_FILE..=end);
    (built, head, owner, range)
}

/// A block of each place the whole slice keeps its history in, newest first.
pub(crate) fn places(head: &Finalized) -> [(&'static str, u32); 5] {
    let last = head.header().number;
    let first = shukuzo_test_support::slice::slice().first.0.number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    [
        ("head", last),
        ("open", open),
        ("closed", open - BLOCKS_PER_FILE),
        ("oldest", first + 1),
        ("first", first),
    ]
}

/// The slice's first account by key, one its first state holds, as SQL spells it.
pub(crate) fn account() -> String {
    let state = &shukuzo_test_support::slice::slice().state[&None];
    let (key, _) = state.range(hex::decode(ACCOUNT).unwrap()..).next().unwrap();
    address(&key[48..])
}

/// The SS58 address of the account `id`.
pub(crate) fn address(id: &[u8]) -> String {
    AccountId32::try_from(id).unwrap().to_ss58check()
}
