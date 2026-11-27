//! Imports blocks of the committed slice of recorded Finney blocks over a deeper state, with keys
//! generated under each storage prefix the blocks write (`Slice::deep`), in the two shapes the node
//! imports them, each block's state root and extrinsics root verified by the store: the archive
//! command stages each block and finalizes a segment's blocks as one batch, and a following node
//! imports each block as the best block through the SDK backend, then GRANDPA finalizes it.

use crate::slice;

use shukuzo_store::{SEGMENT_BLOCKS, prepare};
use shukuzo_test_support::slice::Slice;
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;

pub(crate) fn run() {
    let deep = slice::deep();
    for (cache_bytes, suffix) in
        [(slice::CACHE_BYTES, ""), (64 << 20, " with a small cache (64 MiB)")]
    {
        archive(&deep, cache_bytes, suffix);
        followed(&deep, cache_bytes, suffix);
    }
}

/// Each call stages the next block, and the call staging a segment's last block finalizes the
/// segment's batch, so the 32 calls are one whole batch and each is one block with a 32nd of its
/// batch's finality. The archive's reader also hands the store the parent trie nodes its diff
/// read; the slice records changes alone, so the store reads them itself.
fn archive(deep: &Slice, cache_bytes: u64, suffix: &str) {
    let (slice, blocks) = slice::bootstrapped_with(deep, cache_bytes);
    let blocks: Vec<_> = blocks.into_iter().map(|block| slice.archived(block)).collect();
    let mut blocks = blocks.into_iter().peekable();
    let ends = |number: u32| (number + 1).is_multiple_of(SEGMENT_BLOCKS);
    // The batch from history's first point to its segment's end; the warm-up call stages its last
    // block and finalizes it.
    let mut batch = Vec::new();
    while let Some(block) = blocks.next_if(|block| !ends(block.number())) {
        batch.push(slice.stage(block));
    }
    bench(&format!("import a block of an archive{suffix}"), SEGMENT_BLOCKS, || {
        let block = blocks.next().unwrap();
        let last = ends(block.number());
        batch.push(slice.stage(block));
        if last {
            slice.finalize(&batch);
            batch.clear();
        }
    });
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
