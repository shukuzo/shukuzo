//! Drains and closes the newest complete range, 32..=63, after the preceding snapshot has closed.
//! Every block changes the same one, sixteen or 256 keys out of 256. Each call includes segment
//! and node production, flat application, final file encoding and catalogue recording.

use crate::finalization::{Held, Inputs};
use crate::{finalization, generated, persisted};
use shukuzo_store::Unfinalized;
use shukuzo_test_support::history;
use shukuzo_test_utils::bench::bench;
use sp_storage::StateVersion;

const CALLS: u32 = 1;

pub(crate) fn run() {
    for changed in [1, 16, 256] {
        let inputs = finalization::prepare_inputs(
            &format!("prepare closing inputs changing {changed} keys per block"),
            || finalization::inputs_at(256, changed, 33, false, 30, 32),
        );
        let mut prepared = Vec::with_capacity(2);
        bench(&format!("prepare a range changing {changed} keys per block"), 1, || {
            prepared.push((0..=CALLS).map(|_| awaiting(&inputs)).collect::<Vec<_>>());
        });
        let stores = prepared.pop().unwrap();
        drop(prepared);
        let before = persisted::names(stores[1].directory.path());
        let mut pending = stores.iter();
        bench(
            &format!("drain and close the newest range changing {changed} keys per block"),
            CALLS,
            || {
                assert_eq!(pending.next().unwrap().store.close().unwrap(), Some(32..=63));
            },
        );
        let files = persisted::produced(stores[1].directory.path(), &before);
        assert_ne!(files, []);
        assert!(files.iter().all(|(name, _)| !name.starts_with("nodes")));
        for held in &stores {
            let header = inputs.finalized[33].header();
            assert_eq!(held.store.head(), Some((63, header.hash())));
            assert_eq!(
                held.store.value(&header.hash(), &generated::key(0)).unwrap(),
                inputs.changes[32][0].1
            );
        }
    }
}

fn awaiting(inputs: &Inputs) -> Held {
    let mut held = finalization::held(inputs, 1);
    {
        let _import = held.store.import_lock().write();
        held.store.finalize(&held.staged).unwrap();
    }
    held.store.close_each(|| (), |(), _| {}).unwrap();
    held.staged.clear();
    {
        let _import = held.store.import_lock().write();
        for (finalized, changes) in inputs.finalized[2..].iter().zip(&inputs.changes[1..]) {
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
