//! Reads the state the runtime benchmark reads, the state after its 40 followed blocks of the
//! committed slice over a deeper state, once the slice's later blocks have closed that block's file
//! range (8,870,592..=8,870,655), so the store's history files hold it: the same keys through the
//! store's state backend as the executor's externalities call it, one key per call.

use std::sync::Arc;

use sc_client_api::backend::{Backend as _, TrieCacheContext};
use shukuzo_store::prepare;
use sp_state_machine::Backend as _;

use crate::slice;

pub(crate) fn run() {
    let deep = slice::deep();
    let (slice, blocks) = slice::bootstrapped(&deep);
    let preparation = prepare::Backend::new(Arc::clone(&slice.store));
    let mut read = None;
    for (index, block) in blocks.into_iter().enumerate() {
        if index + 1 == crate::runtime::FOLLOWED {
            read = Some(block.finalized.hash());
        }
        slice.store.close_all().unwrap();
        slice.follow(&preparation, slice::Block::followed(block));
    }
    slice.store.close_all().unwrap();
    let state = slice.store.state_at(read.unwrap(), TrieCacheContext::Trusted).unwrap();
    let keys: Vec<&[u8]> = deep.changes[crate::runtime::FOLLOWED][&None]
        .iter()
        .map(|(key, _)| key.as_slice())
        .collect();
    let calls = u32::try_from(keys.len()).unwrap();
    let mut read = keys.iter().cycle();
    shukuzo_test_utils::bench::bench(
        "read distinct storage values at a closed block as the runtime does",
        calls,
        || state.storage(read.next().unwrap()).unwrap(),
    );
    let mut at = keys[0].to_vec();
    shukuzo_test_utils::bench::bench(
        "step through the keys of a closed block as the runtime does",
        calls,
        || {
            // reason: past the last key the walk starts again at the first.
            at = match state.next_storage_key(&at).unwrap() {
                Some(next) => next,
                None => keys[0].to_vec(),
            };
        },
    );
}
