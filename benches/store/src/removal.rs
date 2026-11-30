//! One pruning pass after complete ranges have closed without pruning, beside unlinking the
//! same old files directly. Each window keeps its named number of blocks and counts the physical
//! files it selects and removes, including packed files; recording and any narrowing remain
//! part of pruning. Copies of one stopped store share each case's imported data. Opening an
//! empty store also removes exactly one, sixteen or 256 orphan files, beside the same database
//! opens and unlinks directly; those lines include opening because orphan cleanup is internal.

use crate::finalization::{Held, Inputs};
use crate::{finalization, generated, persisted};
use core::num::NonZeroU32;
use parity_scale_codec::Encode as _;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::history;
use shukuzo_test_utils::bench::bench;
use sp_storage::StateVersion;
use std::collections::BTreeSet;

const CALLS: u32 = 1;

pub(crate) fn run() {
    let inputs = finalization::prepare_inputs("prepare the shared removal inputs", || {
        finalization::inputs_at(16, 1, 2079, true, 0, 32)
    });
    // The one-block window keeps four additional files for replay of its predecessor.
    for (ranges, window, count) in [(1, 32, 1), (5, 1, 13), (64, 32, 210)] {
        let mut prepared = Vec::with_capacity(2);
        bench(
            &format!("prepare removal after {ranges} ranges with {window} kept blocks"),
            1,
            || {
                prepared.push(stores(&inputs, ranges, window));
            },
        );
        let mut stores = prepared.pop().unwrap();
        drop(prepared);
        let reference = stores.pop().unwrap();
        let before = persisted::names(reference.directory.path());
        let files = persisted::produced(reference.directory.path(), &BTreeSet::new());
        let first = ((ranges + 1) * 32) as u32 - window;
        assert_eq!(reference.store.prune().unwrap(), Some(first));
        let after = persisted::names(reference.directory.path());
        let removed: BTreeSet<_> = before.difference(&after).cloned().collect();
        assert_eq!(removed.len(), count);
        assert!(removed.iter().all(|name| !name.starts_with("nodes")));
        let files: Vec<_> = files.into_iter().filter(|(name, _)| removed.contains(name)).collect();
        let mut awaiting = stores.iter();
        bench(
            &format!(
                "prune {} kept files and remove {} oldest files with {window} kept blocks",
                before.len(),
                removed.len()
            ),
            CALLS,
            || {
                assert_eq!(awaiting.next().unwrap().store.prune().unwrap(), Some(first));
            },
        );
        let directories: Vec<_> = (0..=CALLS)
            .map(|_| {
                let directory = persisted::directory();
                persisted::write(directory.path(), &files);
                directory
            })
            .collect();
        let mut awaiting = directories.iter();
        bench(
            &format!(
                "unlink the same {} oldest files with {window} kept blocks directly",
                removed.len()
            ),
            CALLS,
            || {
                let directory = awaiting.next().unwrap().path();
                for name in &removed {
                    std::fs::remove_file(directory.join(name)).unwrap();
                }
                shukuzo_store::sync::directory(shukuzo_store::sync::issue, directory);
            },
        );
        for held in stores.iter().chain([&reference]) {
            let remaining = persisted::names(held.directory.path());
            assert_eq!(before.difference(&remaining).cloned().collect::<BTreeSet<_>>(), removed);
            let last = &inputs.finalized[(ranges + 1) * 32 - 1];
            assert_eq!(held.store.head(), Some((last.header().number, last.hash())));
            for block in [first, last.header().number] {
                assert_eq!(
                    held.store
                        .value(&inputs.finalized[block as usize].hash(), &generated::key(0))
                        .unwrap(),
                    Some((block / 16 * 16).encode())
                );
            }
        }
        for directory in &directories {
            assert!(persisted::names(directory.path()).is_empty());
        }
    }
    orphans(&inputs);
}

fn orphans(inputs: &Inputs) {
    let mut prepared = Vec::with_capacity(2);
    bench("prepare the empty store for orphan removal", 1, || {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            inputs.chain.clone(),
            Vec::new(),
            Some(Pruning::default()),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: generated::pools(),
                budgets: shukuzo_store::Budgets {
                    cache_bytes: generated::CACHE_BYTES,
                    open_files: 1024,
                },
            },
            None,
            &crate::RANDOMNESS,
        )
        .unwrap();
        drop(store);
        prepared.push(directory);
    });
    let source = prepared.pop().unwrap();
    drop(prepared);
    for count in [1_u32, 16, 256] {
        let files: Vec<_> = (0..count)
            .map(|index| {
                let bytes = index.encode();
                let hash = sp_core::H256::from(sp_crypto_hashing::blake2_256(&bytes));
                (format!("{hash:x}"), bytes)
            })
            .collect();
        let mut prepared = Vec::with_capacity(2);
        bench(&format!("prepare opening with {count} orphan files"), 1, || {
            prepared.push(
                (0..2 * (CALLS + 1))
                    .map(|_| {
                        let directory = shukuzo_test_utils::directory::scratch();
                        persisted::copy(source.path(), directory.path());
                        for (name, bytes) in &files {
                            std::fs::write(directory.path().join(name), bytes).unwrap();
                        }
                        directory
                    })
                    .collect::<Vec<_>>(),
            );
        });
        let directories = prepared.pop().unwrap();
        drop(prepared);
        let (native, direct) = directories.split_at((CALLS + 1) as usize);
        let mut opened = Vec::with_capacity(native.len());
        let mut awaiting = native.iter();
        bench(&format!("open an empty store and remove {count} orphan files"), CALLS, || {
            opened.push(
                Store::open_existing(
                    awaiting.next().unwrap().path(),
                    inputs.chain.clone(),
                    Vec::new(),
                    shukuzo_store::Resources {
                        hasher: shukuzo_store::SeedableRandomState::fixed(),
                        pools: generated::pools(),
                        budgets: shukuzo_store::Budgets {
                            cache_bytes: generated::CACHE_BYTES,
                            open_files: 1024,
                        },
                        hasher: shukuzo_store::SeedableRandomState::fixed(),
                    },
                )
                .unwrap(),
            );
        });
        for store in &opened {
            assert_eq!(store.head(), None);
        }
        let mut databases = Vec::with_capacity(direct.len());
        let mut awaiting = direct.iter();
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(generated::DATABASE_CACHE_BYTES);
        bench(
            &format!("open the databases and unlink {count} orphan files directly"),
            CALLS,
            || {
                let directory = awaiting.next().unwrap().path();
                databases.push((
                    builder.open(directory.join("store.redb")).unwrap(),
                    builder.open(directory.join("state.redb")).unwrap(),
                ));
                for (name, _) in &files {
                    std::fs::remove_file(directory.join(name)).unwrap();
                }
                shukuzo_store::sync::directory(shukuzo_store::sync::issue, directory);
            },
        );
        for directory in &directories {
            assert!(persisted::names(directory.path()).is_empty());
        }
    }
}

fn stores(inputs: &Inputs, ranges: usize, window: u32) -> Vec<Held> {
    let mut held = finalization::bootstrapped_with(
        inputs,
        Pruning { states: NonZeroU32::new(window), blocks: NonZeroU32::new(window) },
    );
    while held.store.close().unwrap().is_some() {}
    let mut next = 1;
    for last in (31..=(ranges + 1) * 32 - 1).step_by(32) {
        held.staged.clear();
        {
            let _import = held.store.import_lock().write();
            for (finalized, changes) in
                inputs.finalized[next..=last].iter().zip(&inputs.changes[next - 1..])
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
        while held.store.close().unwrap().is_some() {}
        next = last + 1;
    }
    let Held { store, staged, directory } = held;
    drop(staged);
    drop(store);
    (0..CALLS + 2)
        .map(|_| {
            let copy = shukuzo_test_utils::directory::scratch();
            persisted::copy(directory.path(), copy.path());
            let store = Store::open_existing(
                copy.path(),
                inputs.chain.clone(),
                Vec::new(),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    pools: generated::pools(),
                    budgets: shukuzo_store::Budgets {
                        cache_bytes: generated::CACHE_BYTES,
                        open_files: 1024,
                    },
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                },
            )
            .unwrap();
            Held { store, staged: Vec::new(), directory: copy }
        })
        .collect()
}
