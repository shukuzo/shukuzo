//! Closes one snapshot at the bootstrap block or first history point, beside direct writes of
//! its output bytes. The state holds the named generated keys and runtime code. The bootstrap
//! snapshot is raw; the successor is typed using that code. Database recording is part of the
//! store operation and outside the direct file-writing floor.

use crate::finalization::{Held, Inputs};
use crate::{finalization, generated, persisted};
use shukuzo_store::Unfinalized;
use shukuzo_test_support::history;
use shukuzo_test_utils::bench::bench;
use sp_storage::StateVersion;

const CALLS: u32 = 1;

pub(crate) fn run() {
    for keys in [1, 16, 256] {
        let inputs = finalization::prepare_inputs(
            &format!("prepare snapshot inputs with {keys} keys"),
            || finalization::inputs_at(keys, 1, 1, false, 30, 4096),
        );
        for (place, first_history) in
            [("at the bootstrap block", false), ("at the first history point", true)]
        {
            let mut prepared = Vec::with_capacity(2);
            bench(&format!("prepare a snapshot of {keys} keys {place}"), 1, || {
                prepared.push(
                    (0..=CALLS).map(|_| awaiting(&inputs, first_history)).collect::<Vec<_>>(),
                );
            });
            let stores = prepared.pop().unwrap();
            drop(prepared);
            let before = persisted::names(stores[1].directory.path());
            let point = if first_history { 31 } else { 30 };
            let mut awaiting = stores.iter();
            bench(&format!("close a snapshot of {keys} keys {place}"), CALLS, || {
                assert_eq!(awaiting.next().unwrap().store.close().unwrap(), Some(point..=point));
            });
            let files = persisted::produced(stores[1].directory.path(), &before);
            assert_ne!(files, []);
            let bytes: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
            let directories: Vec<_> = (0..=CALLS).map(|_| persisted::directory()).collect();
            let mut awaiting = directories.iter();
            bench(
                &format!(
                    "write the {keys} key snapshot's {} files and {bytes} bytes {place} directly",
                    files.len()
                ),
                CALLS,
                || {
                    persisted::write(awaiting.next().unwrap().path(), &files);
                },
            );
            for directory in &directories {
                for (name, bytes) in &files {
                    assert_eq!(std::fs::read(directory.path().join(name)).unwrap(), *bytes);
                }
            }
            let finalized = &inputs.finalized[usize::from(first_history)];
            let expected = if first_history {
                inputs.changes[0][0].1.clone()
            } else {
                Some(inputs.state[&generated::key(0)].clone())
            };
            for held in &stores {
                assert_eq!(
                    held.store.value(&finalized.hash(), &generated::key(0)).unwrap(),
                    expected
                );
            }
        }
    }
}

fn awaiting(inputs: &Inputs, first_history: bool) -> Held {
    let held = finalization::bootstrapped(inputs);
    if first_history {
        assert_eq!(held.store.close().unwrap(), Some(30..=30));
        let finalized = &inputs.finalized[1];
        let _import = held.store.import_lock().write();
        let changes = Unfinalized::new(
            finalized.header().clone(),
            inputs.changes[0].clone(),
            Vec::new(),
            StateVersion::V1,
            shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
        );
        let staged = held
            .store
            .stage(
                shukuzo_store::Candidate {
                    changes,
                    body: history::empty_body(),
                    version: StateVersion::V1,
                },
                finalized,
            )
            .unwrap();
        held.store.finalize(&[staged]).unwrap();
    }
    held
}
