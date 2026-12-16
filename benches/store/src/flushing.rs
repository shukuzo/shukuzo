//! One drain of complete finalized generations in the open range, beside direct writes of the
//! packed Changes and Merkle files it produced. The base through block 31 is already drained.
//! The next 32, 64 or 256 blocks make one, two or eight complete generations before the next close.
//! The file-writing floor excludes encoding, Merkle folding and the catalogue transaction.

use shukuzo_store::file;
use shukuzo_store::testing::persisted;
use shukuzo_test_utils::bench;

use crate::finalization::{self, Held, Inputs};

const CALLS: u32 = 1;

pub(crate) fn run() {
    let inputs = finalization::prepare_inputs("prepare the shared drain inputs", || {
        finalization::inputs(16, 1, 287, true)
    });
    for blocks in [32, 64, 256] {
        let mut prepared = Vec::with_capacity(2);
        bench::bench(&format!("prepare a drain of {blocks} finalized blocks"), 1, || {
            prepared.push((0..=CALLS).map(|_| awaiting(&inputs, blocks)).collect::<Vec<_>>());
        });
        let stores = prepared.pop().unwrap();
        drop(prepared);
        let before: Vec<_> =
            stores.iter().map(|held| persisted::names(held.directory.path())).collect();
        let mut pending = stores.iter();
        bench::bench(&format!("drain {blocks} finalized blocks in the open range"), CALLS, || {
            assert_eq!(pending.next().unwrap().store.close().unwrap(), None);
        });
        let files = persisted::produced(stores[1].directory.path(), &before[1]);
        let interval = shukuzo_store::limits::SEGMENT_BLOCKS;
        let step = usize::try_from(interval).unwrap();
        assert_eq!(files.len(), 2 * (blocks / step));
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
        for directory in &directories {
            for (name, bytes) in &files {
                assert_eq!(std::fs::read(directory.path().join(name)).unwrap(), *bytes);
            }
        }
        for held in &stores {
            let last = inputs.finalized[31 + blocks].header();
            let capture = held.store.capture().unwrap();
            let mut segments = capture.records().filter(|entry| {
                entry.from >= 32 && *entry.kind == file::Kind::Chain(file::Chain::Merkle)
            });
            for first in (32..=last.number).step_by(step) {
                let entry = segments.next().unwrap();
                assert_eq!(entry.from, first);
                assert_eq!(entry.record.range, file::Range::Segment(first..=first + interval - 1));
            }
            assert!(segments.next().is_none());
            assert_eq!(held.store.head(), Some((last.number, last.hash())));
            assert_eq!(
                held.store.value(&last.hash(), &crate::generated::key(0)).unwrap(),
                Some(parity_scale_codec::Encode::encode(&(last.number / 16 * 16)))
            );
        }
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
