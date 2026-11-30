//! Opens stopped stores beside redb opening the same database files with the same cache shares.
//! Opened handles live beyond the counted call, so closing is outside the operation. Generated
//! keys accompany the runtime code. Restart cases hold one, sixteen or 256 unfinalized blocks,
//! or the same finalized blocks awaiting drain. Store and redb opens use independent copies of
//! each stopped image. Directory and chain preparation stay outside the open operation.

use crate::{finalization, generated, persisted};
use core::num::NonZeroU32;
use redb::{ReadableDatabase as _, ReadableTableMetadata as _, TableDefinition, TableHandle as _};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::directory::Scratch;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
use std::sync::Arc;

const CALLS: u32 = 1;

struct Case {
    name: String,
    chain: Arc<Request>,
    directories: Vec<Scratch>,
    head: Option<(u32, H256)>,
    values: Vec<(H256, Vec<u8>, Vec<u8>)>,
}

pub(crate) fn run() {
    let pools = generated::pools();
    let mut prepared = Vec::with_capacity(2);
    bench("prepare the stores for opening", 1, || {
        prepared.push(cases());
    });
    let cases = prepared.pop().unwrap();
    drop(prepared);
    for case in cases {
        let (native, direct) = case.directories.split_at((CALLS + 1) as usize);
        let mut opened = Vec::with_capacity(native.len());
        let mut directories = native.iter();
        bench(&format!("open {} through the store", case.name), CALLS, || {
            opened.push(
                Store::open_existing(
                    directories.next().unwrap().path(),
                    Arc::clone(&case.chain),
                    Vec::new(),
                    shukuzo_store::Resources {
                        hasher: shukuzo_store::SeedableRandomState::fixed(),
                        pools: pools.clone(),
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
            assert_eq!(store.head(), case.head);
            for (hash, key, value) in &case.values {
                assert_eq!(store.value(hash, key).unwrap().as_ref(), Some(value));
            }
        }
        drop(opened);

        let mut opened = Vec::with_capacity(direct.len());
        let mut directories = direct.iter();
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(generated::DATABASE_CACHE_BYTES);
        bench(
            &format!("open the two redb databases for {} without replay", case.name),
            CALLS,
            || {
                let directory = directories.next().unwrap().path();
                opened.push((
                    builder.open(directory.join("store.redb")).unwrap(),
                    builder.open(directory.join("state.redb")).unwrap(),
                ));
            },
        );
    }
}

fn cases() -> Vec<Case> {
    let executor = runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let code = runtime::metadata_code(1, 1, runtime::empty_metadata());
    let mut cases = Vec::with_capacity(13);
    for keys in [0, 1, 16, 256] {
        let mut state: BTreeMap<_, _> =
            (0..keys).map(|index| (generated::key(index), vec![0; 8])).collect();
        let _ = state.insert(CODE.to_vec(), code.clone());
        let root = LayoutV1::<BlakeTwo256>::trie_root(&state);
        let first = history::header(30, H256::zero(), root);
        let mut changed = state.clone();
        changed.extend((0..keys).map(|index| (generated::key(index), vec![1; 8])));
        let successor = history::child(&first, LayoutV1::<BlakeTwo256>::trie_root(&changed));
        let forks = [
            spec::fork(0, (first.hash(), first.number)),
            spec::fork(1, (successor.hash(), successor.number)),
        ];
        let document =
            serde_json::to_vec(&spec::document("generated", state.clone(), &forks)).unwrap();
        let (chain, _) = Request::new(&document, &executor, NonZeroU32::new(32)).unwrap();
        for stopped in [false, true] {
            if keys == 0 && stopped {
                continue;
            }
            let directories: Vec<_> = (0..=CALLS)
                .map(|_| {
                    let directory = shukuzo_test_utils::directory::scratch();
                    let store = Store::open(
                        directory.path(),
                        chain.clone(),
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
                    if keys != 0 {
                        let mut authorities = store.authority_set();
                        let finalized = authorities
                            .advance(core::slice::from_ref(&first), None)
                            .unwrap()
                            .unwrap();
                        {
                            let _import = store.import_lock().write();
                            let rows = state.iter().map(|(key, value)| {
                                Ok(shukuzo_store::Row {
                                    child: None,
                                    key: key.clone(),
                                    value: StorageBytes {
                                        hashed: value.len() >= 33,
                                        bytes: value.clone(),
                                    },
                                })
                            });
                            let _ = store.bootstrap(rows, &finalized, None).unwrap();
                        }
                        store.close_each(|| (), |(), _| {}).unwrap();
                        if stopped {
                            let finalized = authorities
                                .advance(core::slice::from_ref(&successor), None)
                                .unwrap()
                                .unwrap();
                            let changes = Unfinalized::new(
                                successor.clone(),
                                (0..keys)
                                    .map(|index| (generated::key(index), Some(vec![1; 8])))
                                    .collect(),
                                Vec::new(),
                                StateVersion::V1,
                                shukuzo_store::Parents::seeded(
                                    shukuzo_store::SeedableRandomState::fixed(),
                                ),
                            );
                            let _import = store.import_lock().write();
                            let _ = store
                                .stage(
                                    shukuzo_store::Candidate {
                                        changes,
                                        body: history::empty_body(),
                                        version: StateVersion::V1,
                                    },
                                    &finalized,
                                )
                                .unwrap();
                        }
                    }
                    drop(store);
                    directory
                })
                .collect();
            let name = if keys == 0 {
                "an empty store".to_owned()
            } else if stopped {
                format!("a stopped store with {keys} changed keys above the head")
            } else {
                format!("a closed store with {keys} keys at the first kept block")
            };
            cases.push(Case {
                name,
                chain: Arc::new(chain.clone()),
                directories,
                head: if keys != 0 { Some((first.number, first.hash())) } else { None },
                values: if stopped {
                    vec![(successor.hash(), generated::key(0), vec![1; 8])]
                } else {
                    Vec::new()
                },
            });
        }
    }
    let inputs = finalization::inputs(16, 1, 256, true);
    for blocks in [1, 16, 256] {
        for finalized in [false, true] {
            cases.push(restart(&inputs, blocks, finalized));
        }
    }
    for case in &mut cases {
        let direct: Vec<_> = case
            .directories
            .iter()
            .map(|source| {
                let directory = shukuzo_test_utils::directory::scratch();
                persisted::copy(source.path(), directory.path());
                directory
            })
            .collect();
        case.directories.extend(direct);
    }
    cases
}

fn restart(inputs: &finalization::Inputs, blocks: usize, finalized: bool) -> Case {
    let held = finalization::held(inputs, blocks);
    if finalized {
        let _import = held.store.import_lock().write();
        held.store.finalize(&held.staged).unwrap();
    }
    let expected = &inputs.finalized[if finalized { blocks } else { 0 }];
    let head = Some((expected.header().number, expected.hash()));
    assert_eq!(held.store.head(), head);
    let finalization::Held { store, staged, directory } = held;
    let closed = store.closed();
    drop(staged);
    drop(store);
    assert_eq!(closed.head().unwrap().unwrap(), head);
    {
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(generated::DATABASE_CACHE_BYTES);
        let database = builder.open(directory.path().join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        assert_eq!(
            read.open_table(TableDefinition::<(), (u32, u32)>::new("drained"))
                .unwrap()
                .get(())
                .unwrap()
                .unwrap()
                .value()
                .0,
            0
        );
        let changes = read.list_tables().unwrap().find(|table| table.name() == "changes").unwrap();
        assert_eq!(read.open_untyped_table(changes).unwrap().len().unwrap(), blocks as u64);
    }
    let directories = (0..=CALLS)
        .map(|_| {
            let copy = shukuzo_test_utils::directory::scratch();
            persisted::copy(directory.path(), copy.path());
            copy
        })
        .collect();
    let values = inputs.finalized[1..=blocks]
        .iter()
        .zip(&inputs.changes)
        .map(|(finalized, changes)| {
            let (key, value) = &changes[0];
            (finalized.hash(), key.clone(), value.clone().unwrap())
        })
        .collect();
    Case {
        name: if finalized {
            format!("a stopped store with {blocks} finalized blocks awaiting drain")
        } else {
            format!("a stopped store with {blocks} held blocks")
        },
        chain: Arc::new(inputs.chain.clone()),
        directories,
        head,
        values,
    }
}
