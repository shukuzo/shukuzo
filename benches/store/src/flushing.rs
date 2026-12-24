//! One drain of complete finalized generations in the open range, beside direct writes of the
//! packed files it produced. The base through block 31 is already drained.
//! The next 32, 64 or 256 blocks make one, two or eight complete generations before the next close.
//! The file-writing floor excludes encoding, Merkle folding and the catalogue transaction.

use shukuzo_store::testing::persisted;
use shukuzo_test_utils::bench;

use crate::finalization::{self, Held, Inputs};

const CALLS: u32 = 1;

pub(crate) fn run() {
    let inputs = finalization::inputs(16, 1, 287, true);
    for blocks in [32, 64, 256] {
        let stores: Vec<_> = (0..=CALLS).map(|_| awaiting(&inputs, blocks)).collect();
        let before: Vec<_> =
            stores.iter().map(|held| persisted::names(held.directory.path())).collect();
        let mut pending = stores.iter();
        bench::bench(&format!("drain {blocks} finalized blocks in the open range"), CALLS, || {
            assert_eq!(pending.next().unwrap().store.close().unwrap(), None);
        });
        let files = persisted::produced(stores[1].directory.path(), &before[1]);
        assert_ne!(files, []);
        let bytes: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
        let directories: Vec<_> = (0..=CALLS).map(|_| bench::store_directory()).collect();
        let mut pending = directories.iter();
        bench::bench(
            &format!(
                "write the {blocks} block drain's {} files and {bytes} bytes directly",
                files.len()
            ),
            CALLS,
            || {
                persisted::write(pending.next().unwrap().path(), &files);
            },
        );
    }
}

fn awaiting(inputs: &Inputs, blocks: usize) -> Held {
    let held = finalization::held(inputs, 31);
    finalization::finalize_held(&held, inputs, 1..=31);
    held.store.close_all().unwrap();
    finalization::hold(&held, inputs, 32..=31 + blocks);
    finalization::finalize_held(&held, inputs, 32..=31 + blocks);
    held
}
