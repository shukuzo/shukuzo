//! Imports blocks of the committed slice of recorded Finney blocks over a deeper state, with keys
//! generated under each storage prefix the blocks write (`Slice::deep`), each block's state root
//! and extrinsics root verified by the store, as a following node imports each block as the best
//! block through the SDK backend, then GRANDPA finalizes it.

use crate::slice;

use shukuzo_store::prepare;
use shukuzo_test_support::slice::Slice;
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;

pub(crate) fn run() {
    let deep = slice::deep();
    for (cache_bytes, suffix) in
        [(slice::CACHE_BYTES, ""), (64 << 20, " with a small cache (64 MiB)")]
    {
        followed(&deep, cache_bytes, suffix);
    }
}

/// Each call imports the next of 40 consecutive blocks and finalizes it, as GRANDPA finalizes
/// each block of a followed chain in a round of its own; they are fewer than the store holds
/// before closing must run.
fn followed(deep: &Slice, cache_bytes: u64, suffix: &str) {
    let (slice, blocks) = slice::bootstrapped_with(deep, cache_bytes);
    let preparation = prepare::Backend::new(Arc::clone(&slice.store));
    let blocks: Vec<_> = blocks.into_iter().map(slice::Block::followed).collect();
    let mut blocks = blocks.into_iter();
    // The first block above the bootstrap is history's first point, which closes alone.
    slice.follow(&preparation, blocks.next().unwrap());
    slice.store.close_each(|| (), |(), _| {}).unwrap();
    bench(&format!("import a followed block{suffix}"), 40, || {
        slice.follow(&preparation, blocks.next().unwrap())
    });
}
