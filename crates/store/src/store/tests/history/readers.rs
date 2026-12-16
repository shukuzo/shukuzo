use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_test_support::{generated, history, justification};
use shukuzo_test_utils::directory;
use sp_core::Pair as _;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::import::history::point;

const WARP: usize = 40;
const STARTING: u32 = 32;
const WINDOW: u32 = 26;

#[test]
fn the_pruning_window_cannot_supply_a_state_before_the_received_one() {
    let (_directory, store, headers, _storage) =
        crate::store::tests::history::warped_window_with(None, None);
    let code = shukuzo_core::merkle::Entry::Main(
        shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::CODE).into_owned(),
    );
    {
        let current = store.core().published.load_full();
        assert!(
            crate::availability::require_kept(current.published.states(4).as_slice(), &(3..=3))
                .is_err()
        );
    }
    let public = store.availability(3..=3, 4).unwrap();
    assert_eq!(public.as_slice().len(), 1);
    assert!(
        public
            .as_slice()
            .iter()
            .all(|row| !row.available.contains(&code) && !row.absent.contains(&code))
    );
    let head = store.finalized(None).unwrap().unwrap();
    let entries = BTreeSet::from([code.clone()]);
    let captured = store
        .history(
            &head,
            &[crate::import::Requested { entries: entries.clone(), blocks: 3..=3 }],
            None,
        )
        .unwrap();
    let public = captured.rows(&entries, 3..=3, None).unwrap();
    assert!(
        public
            .as_slice()
            .iter()
            .all(|row| !row.available.contains(&code) && !row.absent.contains(&code))
    );
    assert_eq!(
        store
            .availability(2..=2, 4)
            .unwrap()
            .as_slice()
            .iter()
            .map(|row| row.at)
            .collect::<Vec<_>>(),
        [2],
    );
    assert!(matches!(
        store.state_at(headers[3].hash(), TrieCacheContext::Trusted),
        Err(sp_blockchain::Error::UnknownBlock(_))
    ));
    let block_files = || {
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .iter()
            .filter(|((kind, _), _)| *kind == crate::file::Kind::Chain(crate::file::Chain::Block))
            .map(|(key, record)| (key.clone(), record.clone()))
            .collect::<Vec<_>>()
    };
    let authenticated_blocks = block_files();
    assert_ne!(authenticated_blocks, Vec::new());
    let snapshots = |at: u32| {
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .keys()
            .filter(|(kind, number)| {
                *number == at
                    && matches!(kind, crate::file::Kind::Storage(crate::file::Storage::Snapshot(_)))
            })
            .count()
    };

    assert!(!crate::availability::tests::transition_into(&store, 4));
    assert!(snapshots(4) > 0);
    let child = history::child(&headers[4], headers[4].state_root);
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let proof = justification::justification(&child, &[signer], 1, 0).encode();
    crate::store::tests::history::replay(&store, &child, Vec::new(), Some(&proof));
    store.close_all().unwrap();
    assert!(snapshots(4) > 0);
    assert!(authenticated_blocks.iter().all(|block| block_files().contains(block)));
    drop(store.state_at(headers[4].hash(), TrieCacheContext::Trusted).unwrap());
    crate::availability::tests::assert_intervals(&store);
    assert!(crate::availability::tests::transition_into(&store, 5));
}

#[test]
fn a_value_below_the_warp_target_is_not_a_source_at_the_target() {
    let key = b"held below W only".to_vec();
    let value = vec![7; 40];
    let directory = directory::scratch();
    let (store, storage) = crate::store::tests::history::generated_store(directory.path(), None);
    let mut starting = storage.clone();
    let _ = starting.top.insert(key.clone(), value.clone());
    let warp = storage.clone();
    let warp_root = *sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        warp.clone(),
        StateVersion::V1,
    ))
    .root();
    let starting = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        starting,
        StateVersion::V1,
    ));
    let root = store.chain().genesis().state_root;
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=WARP as u32 {
        let state_root = match number.cmp(&STARTING) {
            core::cmp::Ordering::Less => root,
            core::cmp::Ordering::Equal => *starting.root(),
            core::cmp::Ordering::Greater => warp_root,
        };
        headers.push(history::child(headers.last().unwrap(), state_root));
    }
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    crate::store::tests::history::import_warp(&store, &headers, WARP, warp, &signer);
    let mut head = headers[WARP].clone();
    while head.number < 2 * store.chain().blocks_per_file() + 1 {
        let child = history::child(&head, head.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    store.close_all().unwrap();
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&key).into_owned());
    let published = store.core().published.load_full();
    assert!(published.published.drained() > WARP as u32, "W is below the flat state");
    let snapshot = crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone()));
    assert!(
        !published.published.catalogue.contains_key(&(snapshot, STARTING)),
        "only the received state has a snapshot"
    );
    drop(published);
    let value_of = |row: Option<crate::file::Row>| {
        row.and_then(|row| {
            crate::file::storage(row.payload()).unwrap().map(|value| value.bytes.to_vec())
        })
    };
    let (row, _) = point::tests::exact(
        store.core(),
        &store.chain().genesis_hash(),
        &entry,
        &key,
        WARP as u32,
        &crate::store::Hold::Work(store.core().lease(WARP as u32)),
        point::Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert_eq!(value_of(row.unwrap()), None, "a point read at W");
    let finalized = store.finalized(None).unwrap().unwrap();
    let entries = BTreeSet::from([entry.clone()]);
    let captured = store
        .history(
            &finalized,
            &[crate::import::Requested {
                entries: entries.clone(),
                blocks: WARP as u32..=WARP as u32,
            }],
            None,
        )
        .unwrap();
    let mut captured_values = Vec::new();
    for (batch, _) in captured
        .point_rows(
            entry.clone(),
            WARP as u32,
            key.clone(),
            8,
            1 << 20,
            crate::availability::Provenance::Reported,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
    {
        captured_values.extend(batch.unwrap().into_iter().map(|row| value_of(Some(row))));
    }
    assert_eq!(
        captured_values.into_iter().flatten().collect::<Vec<_>>(),
        Vec::<Vec<u8>>::new(),
        "a history capture's point read at W"
    );
    let mut sources = Vec::new();
    let _ = captured
        .files(&entry, WARP as u32..=WARP as u32, |kind, blocks| {
            sources.push((kind.clone(), blocks));
            Ok(())
        })
        .unwrap();
    assert!(
        !sources.iter().any(|(kind, _)| matches!(kind, crate::file::Storage::Snapshot(_))),
        "a history capture's sources at W: {sources:?}"
    );
    drop(captured);
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let _ = crate::proof::produce::interval(&store, WARP as u32..=WARP as u32, &entries, None)
        .expect("an interval proof at W")
        .verify(store.chain(), &budget)
        .expect("its verification");
    let state = store.state_at(headers[WARP].hash(), TrieCacheContext::Trusted).unwrap();
    assert_eq!(state.storage(&key).unwrap(), None, "the SDK state at W");
    let mut args = sp_state_machine::IterArgs::default();
    args.prefix = Some(&key);
    assert_eq!(
        state.keys(args).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
        Vec::<Vec<u8>>::new(),
        "a scan at W"
    );
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum WriteAt {
    /// No write.
    Unwritten,
    /// One write in the file range before W's.
    EarlierRange,
    /// One write in W's file range.
    WarpRange,
}

/// One entry: its value in a starting state below W, a write after that state, and its value at
/// W.
struct WarpCase {
    starting: Option<Vec<u8>>,
    write: WriteAt,
    warp: Option<Vec<u8>>,
    key: Vec<u8>,
}

impl WarpCase {
    fn name(&self) -> String {
        let value = |value: &Option<Vec<u8>>| match value {
            Some(value) => format!("{}", value[0]),
            None => "absent".to_owned(),
        };
        format!(
            "starting {}, write {:?}, W {}",
            value(&self.starting),
            self.write,
            value(&self.warp)
        )
    }

    fn entry(&self) -> shukuzo_core::merkle::Entry {
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&self.key).into_owned())
    }
}

#[test]
fn every_reader_at_the_warp_target_answers_its_state_or_refuses() {
    for (written, complete) in [(6_u8, false), (9, false), (6, true), (9, true)] {
        let blocks_per_file = 32_u32;
        let starting_block = blocks_per_file;
        let warp_block = 2 * blocks_per_file as usize + 8;
        let recorded_block = 2 * blocks_per_file - 1;
        let written = vec![written; 40];
        let mut cases = Vec::new();
        for starting in [Some(vec![7; 40]), Some(vec![8; 40]), None] {
            for warp in [Some(vec![7; 40]), Some(vec![6; 40]), None] {
                for write in [WriteAt::Unwritten, WriteAt::EarlierRange, WriteAt::WarpRange] {
                    let key = format!("read at the warp target {:03}", cases.len()).into_bytes();
                    cases.push(WarpCase {
                        starting: starting.clone(),
                        write,
                        warp: warp.clone(),
                        key,
                    });
                }
            }
        }
        let directory = directory::scratch();
        let (store, storage) =
            crate::store::tests::history::generated_store(directory.path(), None);
        let mut starting = storage.clone();
        let mut warp = storage.clone();
        for case in &cases {
            assert!(!storage.top.contains_key(&case.key), "genesis lacks every case's key");
            if let Some(value) = &case.starting {
                let _ = starting.top.insert(case.key.clone(), value.clone());
            }
            if let Some(value) = &case.warp {
                let _ = warp.top.insert(case.key.clone(), value.clone());
            }
        }
        let warp_root =
            *sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
                warp.clone(),
                StateVersion::V1,
            ))
            .root();
        let write_at = |case: &WarpCase| match case.write {
            WriteAt::Unwritten => None,
            WriteAt::EarlierRange => Some(starting_block + 18),
            WriteAt::WarpRange => Some(warp_block as u32 - 4),
        };
        let starting_storage = starting.clone();
        let earlier_root = |number: u32| {
            let mut state = starting_storage.clone();
            for case in &cases {
                if write_at(case).is_some_and(|block| block <= number) {
                    let _ = state.top.insert(case.key.clone(), written.clone());
                }
            }
            *sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
                state,
                StateVersion::V1,
            ))
            .root()
        };
        let starting = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from(
            (starting, StateVersion::V1),
        );
        let root = store.chain().genesis().state_root;
        let mut headers = vec![store.chain().genesis().clone()];
        let mut roots = BTreeMap::new();
        for number in 1..=warp_block as u32 {
            let state_root = match number.cmp(&starting_block) {
                core::cmp::Ordering::Less => root,
                core::cmp::Ordering::Equal => *starting.root(),
                core::cmp::Ordering::Greater if number == warp_block as u32 => warp_root,
                core::cmp::Ordering::Greater => *roots
                    .entry(
                        cases
                            .iter()
                            .filter(|case| write_at(case).is_some_and(|block| block <= number))
                            .count(),
                    )
                    .or_insert_with(|| earlier_root(number)),
            };
            headers.push(history::child(headers.last().unwrap(), state_root));
        }
        let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);

        if complete {
            crate::store::tests::history::import_warp(
                &store,
                &headers,
                starting_block as usize,
                starting_storage,
                &signer,
            );
            for header in &headers[starting_block as usize + 1..] {
                let at_warp = header.number == warp_block as u32;
                let changes = cases
                    .iter()
                    .filter_map(|case| {
                        if at_warp {
                            let before = if write_at(case).is_some() {
                                Some(&written)
                            } else {
                                case.starting.as_ref()
                            };
                            (before != case.warp.as_ref())
                                .then(|| (case.key.clone(), case.warp.clone()))
                        } else {
                            (write_at(case) == Some(header.number))
                                .then(|| (case.key.clone(), Some(written.clone())))
                        }
                    })
                    .collect();
                let proof = at_warp.then(|| {
                    justification::justification(header, core::slice::from_ref(&signer), 1, 0)
                        .encode()
                });
                crate::store::tests::history::replay(&store, header, changes, proof.as_deref());
            }
        } else {
            crate::store::tests::history::import_warp(
                &store,
                &headers,
                warp_block,
                warp.clone(),
                &signer,
            );

            assert!(matches!(
                store.state_at(headers[recorded_block as usize].hash(), TrieCacheContext::Trusted),
                Err(sp_blockchain::Error::UnknownBlock(_))
            ));
        }
        let mut head = headers[warp_block].clone();
        // Bound: each import advances the head until the third range closes.
        while head.number < 3 * blocks_per_file + 1 {
            let child = history::child(&head, head.state_root);
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, head.hash()).unwrap();
            operation.update_storage(Vec::new(), Vec::new()).unwrap();
            operation
                .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            store.commit_operation(operation).unwrap();
            head = child;
        }
        store.close_all().unwrap();
        assert!(
            store.core().published.load().published.drained() > warp_block as u32,
            "W is below the flat state"
        );
        let value_of = |row: &crate::file::Row| {
            crate::file::storage(row.payload()).unwrap().map(|value| value.bytes.to_vec())
        };
        let finalized = store.finalized(None).unwrap().unwrap();
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());

        let read = |at: u32| {
            let state =
                store.state_at(headers[at as usize].hash(), TrieCacheContext::Trusted).unwrap();
            for case in &cases {
                let name = case.name();
                let expected = match at == warp_block as u32 {
                    true => warp.top.get(&case.key).cloned(),
                    false if write_at(case).is_some_and(|block| block <= at) => {
                        Some(written.clone())
                    }
                    false => case.starting.clone(),
                };
                let entry = case.entry();
                let entries = BTreeSet::from([entry.clone()]);
                let (row, _) = point::tests::exact(
                    store.core(),
                    &store.chain().genesis_hash(),
                    &entry,
                    &case.key,
                    at,
                    &crate::store::Hold::Work(store.core().lease(at)),
                    point::Provenance::Reported,
                    &mut shukuzo_core::memory::Charge::default(),
                );

                assert_eq!(
                    row.unwrap().as_ref().and_then(value_of),
                    expected,
                    "{name}, point at {at}"
                );
                let raw = crate::state::kept::value(
                    &crate::state::kept::Publication::current(store.core()),
                    &store.chain().genesis_hash(),
                    at,
                    &crate::state::kept::Target { child: None, key: &case.key },
                    &mut shukuzo_core::memory::Charge::default(),
                    &mut |found| Ok(found.map(|value| value.bytes.into_owned())),
                )
                .unwrap();
                assert_eq!(raw, expected, "{name}, state at {at}");
                let captured = store
                    .history(
                        &finalized,
                        &[crate::import::Requested { entries: entries.clone(), blocks: at..=at }],
                        None,
                    )
                    .unwrap();
                let mut read = Vec::new();
                for (batch, _) in captured
                    .point_rows(
                        entry.clone(),
                        at,
                        case.key.clone(),
                        8,
                        1 << 20,
                        crate::availability::Provenance::Reported,
                        shukuzo_core::memory::Charge::default(),
                    )
                    .unwrap()
                {
                    read.extend(batch.unwrap());
                }

                assert_eq!(
                    read.last().and_then(value_of),
                    expected,
                    "{name}, captured point at {at}"
                );
                let _ = captured
                    .files(&entry, at..=at, |_, blocks| {
                        assert!(
                            complete || *blocks.start() >= warp_block as u32,
                            "{name}, wrong source {blocks:?}"
                        );
                        Ok(())
                    })
                    .unwrap();
                drop(captured);
                let proof =
                    crate::proof::produce::interval(&store, at..=at, &entries, None).unwrap();
                let _ = proof.verify(store.chain(), &budget).unwrap();
                assert_eq!(state.storage(&case.key).unwrap(), expected, "{name}, SDK at {at}");
                let mut args = sp_state_machine::IterArgs::default();
                args.prefix = Some(&case.key);
                assert_eq!(
                    state.keys(args).unwrap().collect::<Result<Vec<_>, _>>().unwrap(),
                    Vec::from_iter(expected.as_ref().map(|_| case.key.clone())),
                    "{name}, SDK keys at {at}"
                );
            }
        };
        read(warp_block as u32);
        if complete {
            read(recorded_block);
        }
    }
}

#[test]
fn pruning_keeps_a_leased_state_below_the_risen_window() {
    let directory = directory::scratch();
    let (store, storage) = crate::store::tests::history::generated_store(
        directory.path(),
        Some(crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(WINDOW),
            blocks: core::num::NonZeroU32::new(WINDOW),
        }),
    );
    let target = 75;
    let root = store.chain().genesis().state_root;
    let mut headers = vec![store.chain().genesis().clone()];
    while headers.len() <= target as usize {
        headers.push(history::child(headers.last().unwrap(), root));
    }

    crate::store::tests::history::bootstrap(&store, storage);
    for header in &headers[1..] {
        crate::store::tests::history::replay(&store, header, Vec::new(), None);
    }
    let first = store.window().start;
    assert_eq!(first, target - WINDOW + 1);
    store.close_all().unwrap();

    let lease = store.core().lease(first);
    let held = store.state_at(headers[first as usize].hash(), TrieCacheContext::Trusted).unwrap();
    let code = sp_storage::well_known_keys::CODE;
    let expected = held.storage(code).unwrap().unwrap();
    let body = |number| {
        store.core().facts().catalogue.iter().any(|((kind, _), record)| {
            *kind
                == crate::file::Kind::Storage(crate::file::Storage::Changes(
                    shukuzo_core::merkle::Entry::Extrinsics,
                ))
                && record.record().range.blocks().contains(&number)
        })
    };
    // Finality raises the window past the whole file range holding the starting state.
    let mut head = headers[target as usize].clone();
    while store.window().start <= 2 * store.chain().blocks_per_file() + 5 {
        let child = history::child(&head, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    let risen = store.window().start;
    let range_end = 2 * store.chain().blocks_per_file() - 1;
    assert!(first <= range_end && range_end < risen && risen < target);
    store.close_all().unwrap();

    assert!(body(first + 1));
    assert!(body(range_end));
    assert_eq!(held.storage(code).unwrap(), Some(expected));
    drop((held, lease));
    assert_eq!(store.core().leased(), None);
    assert_eq!(store.prune().unwrap(), Some(risen));
    assert!(!body(range_end));
    assert!(body(risen));
    assert!(matches!(
        store.state_at(headers[first as usize].hash(), TrieCacheContext::Trusted),
        Err(sp_blockchain::Error::UnknownBlock(_))
    ));
}
