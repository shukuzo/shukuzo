//! One drain of complete finalized generations in the open range, beside direct writes of the
//! exact history and node bytes it produced. The base through block 31 is already drained; the
//! next 32, 64 or 256 blocks make one, two or eight complete generations, below the next close.
//! The file-writing floor excludes encoding, Merkle folding and the catalogue transaction.

use crate::finalization::{Held, Inputs};
use crate::{finalization, persisted};
use shukuzo_store::Unfinalized;
use shukuzo_test_support::history;
use shukuzo_test_utils::bench::bench;
use sp_storage::StateVersion;

const CALLS: u32 = 1;

pub(crate) fn run() {
    let inputs = finalization::prepare_inputs("prepare the shared drain inputs", || {
        finalization::inputs(16, 1, 287, true)
    });
    for blocks in [32, 64, 256] {
        let mut prepared = Vec::with_capacity(2);
        bench(&format!("prepare a drain of {blocks} finalized blocks"), 1, || {
            prepared.push((0..=CALLS).map(|_| awaiting(&inputs, blocks)).collect::<Vec<_>>());
        });
        let stores = prepared.pop().unwrap();
        drop(prepared);
        let before: Vec<_> =
            stores.iter().map(|held| persisted::names(held.directory.path())).collect();
        let mut pending = stores.iter();
        bench(&format!("drain {blocks} finalized blocks in the open range"), CALLS, || {
            assert_eq!(pending.next().unwrap().store.close().unwrap(), None);
        });
        let files = persisted::produced(stores[1].directory.path(), &before[1]);
        let nodes = files.iter().filter(|(name, _)| name.starts_with("nodes")).count();
        assert_eq!(nodes, blocks / 32);
        let bytes: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
        let directories: Vec<_> = (0..=CALLS).map(|_| persisted::directory()).collect();
        let mut pending = directories.iter();
        bench(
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
            assert_eq!(held.store.head(), Some((last.number, last.hash())));
            assert_eq!(
                held.store.value(&last.hash(), &crate::generated::key(0)).unwrap(),
                Some(parity_scale_codec::Encode::encode(&(last.number / 16 * 16)))
            );
        }
    }
}

fn awaiting(inputs: &Inputs, blocks: usize) -> Held {
    let mut held = finalization::held(inputs, 31);
    {
        let _import = held.store.import_lock().write();
        held.store.finalize(&held.staged).unwrap();
    }
    held.store.close_each(|| (), |(), _| {}).unwrap();
    held.staged.clear();
    {
        let _import = held.store.import_lock().write();
        for (finalized, changes) in
            inputs.finalized[32..=31 + blocks].iter().zip(&inputs.changes[31..])
        {
            let changes = Unfinalized::new(
                finalized.header().clone(),
                changes.clone(),
                Vec::new(),
                StateVersion::V1,
                shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
            );
            held.staged.push(
                held.store
                    .stage(
                        shukuzo_store::Candidate {
                            changes,
                            body: history::empty_body(),
                            version: StateVersion::V1,
                        },
                        finalized,
                    )
                    .unwrap(),
            );
        }
        held.store.finalize(&held.staged).unwrap();
    }
    held
}
