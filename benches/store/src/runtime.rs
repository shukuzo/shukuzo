//! Reads the state a runtime reads while it executes a block, through the store's state backend as
//! the executor's externalities call it: the state after 40 followed blocks of the committed slice
//! over a deeper state, with keys generated under each storage prefix the blocks write, each
//! finalized as GRANDPA finalizes a followed block, read for the main-trie keys the next block
//! writes, one key per call.

use std::sync::Arc;

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_store::prepare;
use sp_state_machine::Backend as _;

use crate::slice;

/// The followed blocks below the read state: fewer than the store holds before closing must run.
const FOLLOWED: usize = 40;

pub(crate) fn run() {
    let deep = slice::deep();
    let (slice, blocks) = slice::bootstrapped(&deep);
    let preparation = prepare::Backend::new(Arc::clone(&slice.store));
    let hash = blocks[FOLLOWED - 1].finalized.hash();
    let mut blocks = blocks.into_iter();
    for (index, block) in blocks.by_ref().take(FOLLOWED).enumerate() {
        slice.follow(&preparation, slice::Block::followed(block));
        // The first block above the bootstrap is history's first point, which closes alone.
        if index == 0 {
            slice.store.close_all().unwrap();
        }
    }
    let keys: Vec<&[u8]> =
        deep.changes[FOLLOWED][&None].iter().map(|(key, _)| key.as_slice()).collect();
    let calls = u32::try_from(keys.len()).unwrap();
    let measure = |place: &str| {
        let state = slice.store.state_at(hash, TrieCacheContext::Trusted).unwrap();
        let mut read = keys.iter().cycle();
        shukuzo_test_utils::bench::bench(
            &format!("read a storage value as the runtime does {place}"),
            calls,
            || state.storage(read.next().unwrap()).unwrap(),
        );
        let mut step = keys.iter().cycle();
        shukuzo_test_utils::bench::bench(
            &format!("step to the next key as the runtime does {place}"),
            calls,
            || state.next_storage_key(step.next().unwrap()).unwrap(),
        );
        let mut at = keys[0].to_vec();
        shukuzo_test_utils::bench::bench(
            &format!("step through the keys as the runtime does {place}"),
            calls,
            || {
                // reason: past the last key the walk starts again at the first.
                at = match state.next_storage_key(&at).unwrap() {
                    Some(next) => next,
                    None => keys[0].to_vec(),
                };
            },
        );
    };
    measure("at the head");
    for block in blocks {
        slice.store.close_all().unwrap();
        slice.follow(&preparation, block.followed());
    }
    slice.store.close_all().unwrap();
    measure("in a closed range");
}
