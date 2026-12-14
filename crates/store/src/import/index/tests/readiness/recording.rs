use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_test_support::{generated, history, justification};
use sp_core::Pair as _;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::Store;
use crate::import::Occurrence;
use crate::import::index::tests::readiness;

/// The blocks of a file range in the chain below.
const BELOW_FILE: u32 = 32;
/// The starting state: the first received state on replay.
const BELOW_STARTING: u32 = BELOW_FILE;
/// The warp target: four file ranges above the starting state, eight blocks into the fifth.
const BELOW_WARP: u32 = 4 * BELOW_FILE + 8;

fn below_key(name: &str, account: u8) -> Vec<u8> {
    [frame_decode::storage::encode_storage_key_prefix("Kept", name).as_slice(), &[account; 32]]
        .concat()
}

/// The `Kept.Events` value of `block`: one event naming an account derived from the block.
fn below_event(block: u32) -> Vec<u8> {
    let mut account = [7_u8; 32];
    account[..4].copy_from_slice(&block.to_le_bytes());
    (parity_scale_codec::Compact(1_u32), 1_u8, (0_u8, 0_u8, account), Vec::<[u8; 32]>::new())
        .encode()
}

/// Block `number`'s writes: the starting state brings a runtime indexing the accounts its maps
/// and events name; account 3 enters through `Written` in the first range and is written nowhere
/// after, so the range that sets and removes it in `Second` reads its parent state from a range
/// two ranges below it; account 5 enters through `Second` in the first range and leaves in the
/// second; events land every fourth block.
fn below_changes(number: u32) -> sp_state_machine::StorageCollection {
    let mut changes = Vec::new();
    if number == BELOW_STARTING {
        changes.push((
            sp_core::storage::well_known_keys::CODE.to_vec(),
            Some(crate::close::tests::kept_event_runtime("Events")),
        ));
        changes.push((below_key("Written", 1), Some(1_u32.encode())));
        changes.push((below_key("Second", 2), Some(2_u32.encode())));
    }
    match number {
        40 => changes.push((below_key("Written", 3), Some(40_u32.encode()))),
        41 => changes.push((below_key("Second", 5), Some(41_u32.encode()))),
        66 => changes.push((below_key("Second", 5), None)),
        70 => changes.push((below_key("Second", 4), Some(70_u32.encode()))),
        100 => changes.push((below_key("Second", 3), Some(100_u32.encode()))),
        101 => changes.push((below_key("Second", 3), None)),
        _ => {}
    }
    if number >= BELOW_STARTING && number.is_multiple_of(4) {
        let key = frame_decode::storage::encode_storage_key_prefix("Kept", "Events").to_vec();
        changes.push((key, Some(below_event(number))));
    }
    changes
}

struct Recorded {
    store: Arc<Store>,
    headers: Vec<Header>,
}

fn recorded(
    start: u32,
    blocks: Option<core::num::NonZeroU32>,
    head_at: u32,
) -> (shukuzo_test_utils::directory::Scratch, Recorded) {
    let pruning =
        blocks.map(|blocks| crate::pruning::Pruning { states: Some(blocks), blocks: Some(blocks) });
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = crate::store::tests::history::generated_store(directory.path(), pruning);
    let mut headers = vec![store.chain().genesis().clone()];
    let mut state = storage;
    let mut starting = None;
    let mut root = store.chain().genesis().state_root;
    for number in 1..=BELOW_WARP {
        let changes = below_changes(number);
        if !changes.is_empty() {
            for (key, value) in changes {
                let _ = match value {
                    Some(value) => state.top.insert(key, value),
                    None => state.top.remove(&key),
                };
            }
            let backend =
                sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
                    state.clone(),
                    StateVersion::V1,
                ));
            root = *backend.root();
        }
        if number == start {
            starting = Some(state.clone());
        }
        headers.push(history::child(headers.last().unwrap(), root));
    }
    let warp = BELOW_WARP as usize;
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);

    crate::store::tests::history::import_warp(
        &store,
        &headers,
        start as usize,
        starting.unwrap(),
        &signer,
    );
    for header in &headers[start as usize + 1..] {
        let proof = (header.number == BELOW_WARP).then(|| {
            justification::justification(header, core::slice::from_ref(&signer), 1, 0).encode()
        });
        crate::store::tests::history::replay(
            &store,
            header,
            below_changes(header.number),
            proof.as_deref(),
        );
    }
    extend(&store, headers[warp].clone(), head_at, &signer);
    store.close_all().unwrap();

    (directory, Recorded { store, headers })
}

fn extend(
    store: &Store,
    mut head: Header,
    head_at: u32,
    signer: &sp_consensus_grandpa::AuthorityPair,
) {
    while head.number < head_at {
        let child = history::child(&head, head.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        // reason: a proof above the warp target ends its finality path at a justified block.
        let justifications = (child.number == head_at).then(|| {
            sp_runtime::Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                parity_scale_codec::Encode::encode(&justification::justification(
                    &child,
                    core::slice::from_ref(signer),
                    1,
                    0,
                )),
            ))
        });
        operation
            .set_block_data(
                child.clone(),
                Some(Vec::new()),
                None,
                justifications,
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
        if store.chain().is_file_range_end(head.number) {
            store.close_all().unwrap();
        }
    }
}

/// The index changes files `store` publishes: their ranges and content-named files.
fn index_files(
    store: &Store,
) -> BTreeMap<(crate::file::Kind, u32), (crate::file::Range, crate::File)> {
    readiness::catalogued(store)
        .into_iter()
        .filter(|((kind, _), _)| {
            matches!(
                kind,
                crate::file::Kind::Storage(crate::file::Storage::Changes(
                    shukuzo_core::merkle::Entry::Index(_)
                ))
            )
        })
        .map(|(key, record)| (key, (record.range, record.file)))
        .collect()
}

fn first(store: &Store) -> Option<u32> {
    crate::store::metadata_row(
        &store.core().db.begin_read().unwrap().open_table(crate::store::METADATA).unwrap(),
        crate::store::FIRST,
    )
    .unwrap()
}

#[test]
fn closing_and_fill_agree_on_index_membership() {
    let (_recorded, recorded) = recorded(BELOW_STARTING, None, 5 * BELOW_FILE + 1);
    let store = &recorded.store;
    let indices = || {
        readiness::catalogued(store)
            .into_iter()
            .filter(|((kind, _), _)| {
                matches!(
                    kind,
                    crate::file::Kind::Storage(
                        crate::file::Storage::Changes(shukuzo_core::merkle::Entry::Index(_))
                            | crate::file::Storage::Snapshot(shukuzo_core::merkle::Entry::Index(_))
                    )
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    let expected = indices();
    let changes = index_files(store);
    for occurrence in [Occurrence::Events, Occurrence::Keys, Occurrence::Signers] {
        let logical = crate::close::tests::kept_account_index();
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(
            occurrence.entry(&logical).unwrap(),
        ));
        assert_eq!(
            changes
                .keys()
                .filter_map(|(held, from)| (*held == kind && *from < BELOW_WARP).then_some(*from))
                .collect::<Vec<_>>(),
            [
                BELOW_STARTING + 1 + u32::from(occurrence == Occurrence::Keys),
                2 * BELOW_FILE,
                3 * BELOW_FILE,
                4 * BELOW_FILE
            ],
            "{kind:?}"
        );
    }
    assert!(expected.keys().any(|(kind, _)| matches!(
        kind,
        crate::file::Kind::Storage(crate::file::Storage::Snapshot(_))
    )));
    let rows = expected
        .keys()
        .map(|(kind, from)| crate::close::tests::index_rows(store, kind, *from))
        .collect::<Vec<_>>();
    readiness::forget(store, &expected.keys().cloned().collect::<Vec<_>>());
    readiness::fill(store).unwrap();
    for ((kind, from), expected) in expected.keys().zip(rows) {
        assert_eq!(
            crate::close::tests::index_rows(store, kind, *from),
            expected,
            "{kind:?} from {from}"
        );
    }
    assert_eq!(indices(), expected);
}

#[test]
fn the_first_history_point_follows_the_received_state() {
    let (_below, below) = recorded(BELOW_WARP, None, 5 * BELOW_FILE + 1);
    let entry = crate::close::tests::kept_account_index();
    let index = BTreeSet::from([entry.clone()]);
    let imported = BELOW_WARP + 1;
    assert_eq!(first(&below.store), Some(imported));
    let entry = Occurrence::Keys.entry(&entry).unwrap();
    let held = |store: &Store| {
        readiness::catalogued(store)
            .into_iter()
            .filter(|((kind, _), _)| {
                *kind == crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone()))
                    || *kind
                        == crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone()))
            })
            .map(|((kind, from), record)| ((kind, from), record.range))
            .collect::<BTreeMap<_, _>>()
    };
    let from_imported = held(&below.store);
    assert_eq!(
        from_imported.keys().map(|(_, from)| *from).min(),
        Some(imported),
        "the index begins after the warp target"
    );
    assert!(from_imported.contains_key(&(
        crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone())),
        imported
    )));
    assert!(!from_imported.contains_key(&(
        crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone())),
        imported
    )));
    assert!(from_imported.contains_key(&(
        crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone())),
        imported + 1
    )));
    let budget = crate::store::tests::budget();
    let below_warp = 3 * BELOW_FILE + 4;
    let after_warp = imported..=imported + 4;
    let proven = |store: &Store, blocks: core::ops::RangeInclusive<u32>| {
        match crate::proof::produce::interval(store, blocks, &index, None) {
            Ok(proof) => {
                let _ = proof.verify(store.chain(), &budget).unwrap();
                true
            }
            Err(error) => {
                assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error:?}");
                false
            }
        }
    };
    assert!(!proven(&below.store, below_warp..=below_warp));
    assert!(proven(&below.store, after_warp));

    let (_complete, complete) = recorded(BELOW_STARTING, None, 5 * BELOW_FILE + 1);
    assert!(proven(&complete.store, below_warp..=below_warp));
    assert!(proven(&complete.store, imported..=imported + 4));
}

#[test]
fn a_window_whose_first_state_is_the_starting_state_reads_its_first_range() {
    let (_window, window) = recorded(
        BELOW_STARTING,
        core::num::NonZeroU32::new(BELOW_WARP - BELOW_STARTING + 1),
        BELOW_WARP,
    );
    assert_eq!(window.store.window().start, BELOW_STARTING);
    assert_eq!(first(&window.store), Some(BELOW_STARTING + 1));

    let (_full, full) = recorded(BELOW_STARTING, None, BELOW_WARP);
    let range = BELOW_STARTING + 1..=2 * BELOW_FILE - 1;
    let keys = [
        below_key("Written", 1),
        below_key("Written", 3),
        below_key("Second", 2),
        frame_decode::storage::encode_storage_key_prefix("Kept", "Events").to_vec(),
    ];
    for number in range.clone() {
        let hash = window.headers[number as usize].hash();
        let state = |store: &Store| store.state_at(hash, TrieCacheContext::Trusted).unwrap();
        let (window_state, full_state) = (state(&window.store), state(&full.store));
        for key in &keys {
            assert_eq!(
                window_state.storage(key).unwrap(),
                full_state.storage(key).unwrap(),
                "block {number}"
            );
        }
    }
    let first_range = |store: &Store| {
        index_files(store)
            .into_iter()
            .filter(|((_, from), _)| range.contains(from))
            .collect::<BTreeMap<_, _>>()
    };
    let expected = first_range(&full.store);
    assert!(!expected.is_empty());
    for (kind, from) in expected.keys() {
        assert_eq!(
            crate::close::tests::index_rows(&window.store, kind, *from),
            crate::close::tests::index_rows(&full.store, kind, *from),
            "the rows of the index file from {from}"
        );
    }
    assert_eq!(first_range(&window.store), expected);
    let index = BTreeSet::from([crate::close::tests::kept_account_index()]);
    let budget = crate::store::tests::budget();
    let proven = |store: &Store, number: u32| match crate::proof::produce::interval(
        store,
        number..=number,
        &index,
        None,
    ) {
        Ok(proof) => {
            let _ = proof.verify(store.chain(), &budget).unwrap();
            true
        }
        Err(error) => {
            assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error:?}");
            false
        }
    };
    for number in range {
        assert!(proven(&window.store, number), "block {number}");
        assert!(proven(&full.store, number), "block {number}");
    }

    let head = window.headers.last().unwrap();
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    extend(&window.store, head.clone(), BELOW_WARP + BELOW_FILE, &signer);
    let next = BELOW_STARTING + BELOW_FILE;
    assert_eq!(window.store.prune().unwrap(), Some(next));
    assert_eq!(window.store.window().start, next);
    assert!(!proven(&window.store, next - 1));
    assert!(matches!(
        window
            .store
            .state_at(window.headers[(next - 1) as usize].hash(), TrieCacheContext::Trusted),
        Err(sp_blockchain::Error::UnknownBlock(_))
    ));
    let proof = crate::proof::produce::interval(&window.store, next..=next, &index, None).unwrap();
    let _ = proof.verify(window.store.chain(), &budget).unwrap();
    let hash = window.headers[next as usize].hash();
    let retained = window.store.state_at(hash, TrieCacheContext::Trusted).unwrap();
    let expected = full.store.state_at(hash, TrieCacheContext::Trusted).unwrap();
    for key in &keys {
        assert_eq!(retained.storage(key).unwrap(), expected.storage(key).unwrap());
    }
}
