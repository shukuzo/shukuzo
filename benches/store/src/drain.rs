//! Drains one finalized batch of the slice over a deeper state: the 32 blocks of a segment,
//! imported and finalized in one operation as a following node imports a batch and GRANDPA
//! finalizes it, written by the closing owner as kept segments over the merkle values before them,
//! with their node file, and recorded with the drained state. Each call drains another store built
//! alike, whose batch awaits its drain; the batch lies inside a file range, so no range closes
//! with it.

use crate::slice;

use shukuzo_store::{SEGMENT_BLOCKS, prepare};
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;

const STORES: u32 = 1;

pub(crate) fn run() {
    let deep = slice::deep();
    // The warm-up call drains one store more.
    let stores: Vec<_> = (0..=STORES)
        .map(|_| {
            let (slice, blocks) = slice::bootstrapped(&deep);
            let preparation = prepare::Backend::new(Arc::clone(&slice.store));
            let mut blocks = blocks.into_iter().map(slice::Block::followed);
            // History's first point through its segment's end, which ends a file range: imported,
            // drained and closed here, so the measured call drains the next batch alone.
            let mut batch = Vec::new();
            for block in blocks.by_ref() {
                let last = (block.number() + 1).is_multiple_of(SEGMENT_BLOCKS);
                batch.push(slice.hold(&preparation, block));
                if last {
                    break;
                }
            }
            slice.finalize(batch);
            slice.store.close_each(|| (), |(), _| {}).unwrap();
            let batch: Vec<_> = blocks
                .take(SEGMENT_BLOCKS as usize)
                .map(|block| slice.hold(&preparation, block))
                .collect();
            slice.finalize(batch);
            slice
        })
        .collect();
    let mut awaiting = stores.iter();
    bench("drain a batch of imported blocks", STORES, || {
        assert_eq!(awaiting.next().unwrap().store.close().unwrap(), None)
    });
}
