//! Reads one block body of the committed slice of recorded Finney blocks, imported and closed at
//! 64 blocks per file: at the head, an open row, and at a block of the last closed file range.

use sp_blockchain::Backend as _;

use crate::slice;

pub(crate) fn run() {
    let (slice, blocks) = slice::bootstrapped(shukuzo_test_support::slice::slice());
    let hashes: Vec<_> = blocks
        .iter()
        .map(|block| (block.finalized.header().number, block.finalized.hash()))
        .collect();
    for block in blocks {
        slice.store.close_all().unwrap();
        slice.commit(block);
    }
    slice.store.close_all().unwrap();
    let hash = |number: u32| hashes.iter().find(|(at, _)| *at == number).unwrap().1;
    // The slice's last block is the head; 8,870,592..=8,870,655 is the last closed file range.
    let (head, closed) = (hashes.last().unwrap().1, hash(8_870_623));
    shukuzo_test_utils::bench::bench("body at the head", 20_000, || {
        slice.store.body(head).unwrap()
    });
    shukuzo_test_utils::bench::bench("body at a closed block", 20_000, || {
        slice.store.body(closed).unwrap()
    });
}
