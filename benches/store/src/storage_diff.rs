//! The storage diff of one block: the main-trie keys whose values differ from its parent's, with
//! their values, as `archive_v1_storageDiff` reads them. The store holds the committed Finney
//! slice's first state and its blocks through the first justified one.

use sc_client_api::backend::{Backend as _, TrieCacheContext};

use crate::{diffs, slice};

pub(crate) fn run() {
    let (slice, mut blocks) = slice::bootstrapped(shukuzo_test_support::slice::slice());
    let justified =
        blocks.iter().position(|block| block.finalized.justification().is_some()).unwrap();
    blocks.truncate(justified + 1);
    let header = blocks[justified].finalized.header().clone();
    for block in blocks {
        slice.store.close_all().unwrap();
        slice.commit(block);
    }
    let state = |hash| slice.store.state_at(hash, TrieCacheContext::Untrusted).unwrap();
    let (state, previous) = (state(header.hash()), state(header.parent_hash));

    shukuzo_test_utils::bench::bench("storage diff of one block", 10, || {
        diffs::diff(&state, (&previous, header.number - 1))
    });
}
