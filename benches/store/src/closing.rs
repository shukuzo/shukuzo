//! Drains and closes the newest complete range, 32..=63, after the preceding snapshot has closed.
//! Every block changes the same one, sixteen or 256 keys out of 256. Each call writes segments,
//! applies flat changes, encodes the final files and records them in the catalogue.

use shukuzo_store::testing::persisted;
use shukuzo_test_utils::bench;

use crate::finalization::{self, Held, Inputs};
use crate::generated;

const CALLS: u32 = 1;

pub(crate) fn run() {
    for changed in [1, 16, 256] {
        let inputs = finalization::prepare_inputs(
            &format!("prepare closing inputs changing {changed} keys per block"),
            || finalization::inputs_at(256, changed, 33, false, 30, 32),
        );
        let mut prepared = Vec::with_capacity(2);
        bench::bench(&format!("prepare a range changing {changed} keys per block"), 1, || {
            prepared.push((0..=CALLS).map(|_| awaiting(&inputs)).collect::<Vec<_>>());
        });
        let stores = prepared.pop().unwrap();
        drop(prepared);
        let before = persisted::names(stores[1].directory.path());
        let mut pending = stores.iter();
        bench::bench(
            &format!("drain and close the newest range changing {changed} keys per block"),
            CALLS,
            || {
                assert_eq!(pending.next().unwrap().store.close().unwrap(), Some(32..=63));
            },
        );
        let files = persisted::produced(stores[1].directory.path(), &before);
        assert_ne!(files, []);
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
    let held = finalization::held(inputs, 1);
    finalization::finalize_held(&held, inputs, 1..=1);
    held.store.close_all().unwrap();
    let last = inputs.finalized.len() - 1;
    finalization::hold(&held, inputs, 2..=last);
    finalization::finalize_held(&held, inputs, 2..=last);
    held
}
