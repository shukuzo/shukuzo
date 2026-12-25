//! A runtime is derived once per code hash: every consumer shares the Store's derivation.

use core::assert_matches;
use std::collections::BTreeMap;

use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::ErrorKind;
use shukuzo_store::file::{self, Kind};
use shukuzo_test_support::levels;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys;
use sp_trie::TrieConfiguration as _;

use crate::code;

/// A runtime storing `Physical.Stable` as `u32` whose Metadata API logs each execution to `target`.
fn counting(target: &str) -> Vec<u8> {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Example", 0),
        "Physical",
        "Stable",
        v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    )
    .encode()
    .encode();
    let version =
        shukuzo_test_support::runtime::version("counting", 1, 1, &[("Core", 4), ("Metadata", 1)])
            .encode();
    let data: String = version
        .iter()
        .chain(&metadata)
        .chain(target.as_bytes())
        .map(|byte| format!("\\{byte:02x}"))
        .collect();
    let pack = |offset: usize, length: usize| {
        sp_runtime_interface::pack_ptr_and_len(offset as u32, length as u32)
    };
    let target = pack(version.len() + metadata.len(), target.len());
    wat::parse_str(format!(
        r#"(module
        (import "env" "ext_logging_log_version_1" (func $log (param i32 i64 i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}")
        (func (export "Core_version") (param i32 i32) (result i64) i64.const {})
        (func (export "Metadata_metadata") (param i32 i32) (result i64)
            (call $log (i32.const 2) (i64.const {target}) (i64.const {target}))
            i64.const {}))"#,
        pack(0, version.len()),
        pack(version.len(), metadata.len()),
    ))
    .unwrap()
}

#[test]
fn typed_open_derives_nothing() {
    let target = "typed_open_derives_nothing";
    assert_eq!(levels::logged_calls(target), 0);
    let code = counting(target);
    let stable = frame_decode::storage::encode_storage_key_prefix("Physical", "Stable").to_vec();
    let states: Vec<_> = (0..4_u32)
        .map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (stable.clone(), value.encode()),
            ])
        })
        .collect();
    let (directory, store, headers, mut authority, document) =
        code::history(&states, 4092, json!({}));
    assert_eq!(crate::support::close(&store).unwrap(), Some(4092..=4092));
    code::advance_through(&store, &mut authority, &headers, &states);
    assert_eq!(crate::support::close(&store).unwrap(), Some(4094..=4095));
    drop(store);
    let closed = levels::logged_calls(target);
    let store = code::written::open(directory.path(), &document);
    let entry = Entry::Main(Entry::of(&stable).into_owned());
    // reason: the bootstrap state's `:code` executed block 4093, so it types the snapshot there
    // and the changes from it.
    let typed = [
        (Kind::Storage(file::Storage::Snapshot(entry.clone())), 4093),
        (Kind::Storage(file::Storage::Changes(entry)), 4093),
    ];
    let open = || {
        for (kind, from) in &typed {
            let changes = store.changes(kind, *from).unwrap();
            assert!(
                !code::typed_batches(&store, &changes).unwrap().is_empty(),
                "{kind:?} at {from} is typed"
            );
        }
    };
    for _ in 0..4 {
        open();
    }
    assert_eq!(
        levels::logged_calls(target) - closed,
        0,
        "persisted facts serve reopened typed files"
    );
}

#[test]
fn prepared_runtime_survives_reopen_and_store_drop() {
    let target = "prepared_runtime_survives_reopen_and_store_drop";
    assert_eq!(levels::logged_calls(target), 0);
    let blob = counting(target);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = code::history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    let metadata = code.metadata().unwrap();
    assert_eq!(levels::logged_calls(target), 1);
    drop(store);
    // reason: reopening proves the returned Code kept neither Store nor its directory lock.
    let reopened = code::written::open(directory.path(), &document);
    assert_eq!(code.metadata().unwrap().identity(), metadata.identity());
    let loaded = reopened.runtime(&blob).unwrap();
    assert_eq!(loaded.metadata().unwrap().identity(), metadata.identity());
    assert_eq!(levels::logged_calls(target), 1, "reopen reads successful persisted facts");
}

/// The version and metadata identity of code named by its hash come from one call: `runtimes`
/// answers without reading bytes for the code a store records, whose metadata the recording
/// derived.
#[test]
fn version_and_identity_are_read_by_hash_or_derived() {
    let target = "version_and_identity_are_read_by_hash_or_derived";
    assert_eq!(levels::logged_calls(target), 0);
    let blob = counting(target);
    let hash = sp_crypto_hashing::blake2_256(&blob);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = code::history(&states, 0, json!({}));
    assert_eq!(levels::logged_calls(target), 1, "recording the code derives what it declares");
    let version = store.state().unwrap().code().unwrap().code().version().clone();
    let identity = store.prepared(&hash).unwrap().unwrap().1;
    assert_eq!(levels::logged_calls(target), 1, "recorded code executes no Metadata API again");
    drop(store);
    let reopened = code::written::open(directory.path(), &document);
    assert_eq!(*reopened.state().unwrap().code().unwrap().code().version(), version);
    assert_eq!(reopened.prepared(&hash).unwrap().unwrap().1, identity);
    assert_eq!(levels::logged_calls(target), 1, "prepared code is read by its hash");
}

#[test]
fn unprepared_runtime_survives_store_drop() {
    let target = "unprepared_runtime_survives_store_drop";
    assert_eq!(levels::logged_calls(target), 0);
    let blob = counting(target);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])];
    let (_directory, store, _, _, _) = code::history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    assert_eq!(levels::logged_calls(target), 1, "recording the code derives what it declares");
    drop(store);
    let _ = code.metadata().unwrap();
    assert_eq!(
        levels::logged_calls(target),
        2,
        "an owned unprepared Code keeps its native executor"
    );
}

#[test]
fn executed_substitute_owns_persisted_facts() {
    let original_target = "executed_substitute_original";
    let executed_target = "executed_substitute_selected";
    assert_eq!(
        (levels::logged_calls(original_target), levels::logged_calls(executed_target)),
        (0, 0)
    );
    let original = counting(original_target);
    let substitute = counting(executed_target);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), original.clone())])];
    let (directory, store, _, authority, _) =
        code::history(&states, 0, json!({"0": format!("0x{}", hex::encode(&substitute))}));
    let selected = store.code_at(authority.head().unwrap(), CallContext::Offchain).unwrap();
    assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&substitute));
    assert_eq!(selected.substitute(), Some(0));
    let _ = selected.code().metadata().unwrap();
    drop(store);
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let table = read.open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes")).unwrap();
    assert!(table.get(sp_crypto_hashing::blake2_256(&original)).unwrap().is_none());
    let row = table.get(selected.code().hash()).unwrap().unwrap();
    let durations =
        read.open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("slot-durations")).unwrap();
    assert!(durations.get(sp_crypto_hashing::blake2_256(&original)).unwrap().is_none());
    assert_eq!(durations.get(selected.code().hash()).unwrap().unwrap().value(), [1]);
    let hash = selected.code().hash();
    let (_, selection, aura) = shukuzo_core::scale::decode_all::<(
        sp_version::RuntimeVersion,
        Option<
            Result<
                (shukuzo_store::code::declared::Resolution, Option<u32>),
                shukuzo_store::code::declared::Unread,
            >,
        >,
        Option<Vec<u8>>,
    )>(row.value())
    .unwrap();
    let (resolution, version) = selection.unwrap().unwrap();
    assert_eq!(version, None);
    assert!(aura.is_none());
    let responses = read
        .open_table(redb::TableDefinition::<([u8; 32], u8, u32), &[u8]>::new("runtime-responses"))
        .unwrap();
    assert!(responses.get((sp_crypto_hashing::blake2_256(&original), 1, 0)).unwrap().is_none());
    let mut calls = responses.range((hash, 0, 0)..=(hash, u8::MAX, u32::MAX)).unwrap();
    let (key, original_response) = calls.next().unwrap().unwrap();
    assert!(calls.next().is_none());
    assert_eq!(key.value(), (hash, 1, 0));
    let typed = shukuzo_core::scale::decode_all::<Vec<u8>>(original_response.value()).unwrap();
    assert_eq!(resolution.unwrap().identity, sp_core::blake2_256(&typed));
    assert_eq!(original_response.value(), sp_core::OpaqueMetadata::new(typed).encode());
    assert_eq!(
        (levels::logged_calls(original_target), levels::logged_calls(executed_target)),
        (0, 1)
    );
}

#[test]
fn aborted_runtime_row_keeps_successful_facts() {
    let target = "aborted_runtime_row_keeps_successful_facts";
    assert_eq!(levels::logged_calls(target), 0);
    let blob = counting(target);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = code::history(&states, 0, json!({}));
    let identity = store.runtime(&blob).unwrap().metadata().unwrap().identity();
    drop(store);
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes"))
        .unwrap()
        .insert(sp_crypto_hashing::blake2_256(&blob), b"partial runtime fact".as_slice())
        .unwrap();
    drop(write);
    drop(db);
    let reopened = code::written::open(directory.path(), &document);
    assert_eq!(reopened.runtime(&blob).unwrap().metadata().unwrap().identity(), identity);
    assert_eq!(levels::logged_calls(target), 1, "uncommitted derived bytes are never published");
}

fn aura_counting(target: &str, spec: u32, slot: &[u8], metadata: bool) -> Vec<u8> {
    let version = shukuzo_test_support::runtime::version(
        "aura-counting",
        spec,
        1,
        if metadata {
            &[("Core", 4), ("AuraApi", 1), ("Metadata", 1)]
        } else {
            &[("Core", 4), ("AuraApi", 1)]
        },
    )
    .encode();
    let metadata = shukuzo_test_support::runtime::empty_metadata().encode().encode();
    let data: String = version
        .iter()
        .chain(slot)
        .chain(target.as_bytes())
        .chain(&metadata)
        .map(|byte| format!("\\{byte:02x}"))
        .collect();
    let pack = |offset: usize, length: usize| {
        sp_runtime_interface::pack_ptr_and_len(offset as u32, length as u32)
    };
    let metadata_at = version.len() + slot.len() + target.len();
    let target = pack(version.len() + slot.len(), target.len());
    wat::parse_str(format!(
        r#"(module
        (import "env" "ext_logging_log_version_1" (func $log (param i32 i64 i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{data}")
        (func (export "Core_version") (param i32 i32) (result i64) i64.const {})
        (func (export "AuraApi_slot_duration") (param i32 i32) (result i64)
            (call $log (i32.const 2) (i64.const {target}) (i64.const {target}))
            i64.const {})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {}))"#,
        pack(0, version.len()),
        pack(version.len(), slot.len()),
        pack(metadata_at, metadata.len())
    ))
    .unwrap()
}

const OLD: &str = "aura_slot_duration_old";
const NEW: &str = "aura_slot_duration_new";
#[test]
fn aura_slot_duration_is_kept_per_selected_code() {
    let old = aura_counting(OLD, 1, &6000_u64.encode(), false);
    let new = aura_counting(NEW, 2, &12000_u64.encode(), false);
    assert_eq!((levels::logged_calls(OLD), levels::logged_calls(NEW)), (0, 0));
    let states = [old.clone(), old.clone(), new.clone(), new.clone()]
        .map(|blob| BTreeMap::from([(well_known_keys::CODE.to_vec(), blob)]));
    let (directory, store, headers, mut authority, document) = code::history(&states, 0, json!({}));
    let check = |store: &shukuzo_store::Store, expected| {
        let state = store.state().unwrap();
        let selected = state.code().unwrap();
        for _ in 0..8 {
            assert_eq!(selected.code().aura_slot_duration().unwrap().as_millis(), expected);
        }
        assert_eq!(
            store.prepared(&selected.code().hash()).unwrap(),
            None,
            "Aura facts require no metadata API"
        );
    };
    check(&store, 6000);
    for index in 1..states.len() {
        code::advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
        check(&store, if index < 2 { 6000 } else { 12000 });
    }
    assert_eq!(
        (levels::logged_calls(OLD), levels::logged_calls(NEW)),
        (1, 1),
        "one execution per code hash"
    );
    drop(store);
    let reopened = code::written::open(directory.path(), &document);
    check(&reopened, 12000);
    for (blob, expected) in [(&old, 6000), (&new, 12000)] {
        assert_eq!(
            reopened.runtime(blob).unwrap().aura_slot_duration().unwrap().as_millis(),
            expected
        );
    }
    assert_eq!(
        (levels::logged_calls(OLD), levels::logged_calls(NEW)),
        (1, 1),
        "reopening executes no Aura API"
    );
}

#[test]
fn aura_slot_duration_survives_metadata_preparation() {
    let target = "aura_slot_duration_survives_metadata_preparation";
    let blob = aura_counting(target, 1, &6000_u64.encode(), true);
    assert_eq!(levels::logged_calls(target), 0);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = code::history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let _ = code.metadata().unwrap();
    drop((code, store));
    let reopened = code::written::open(directory.path(), &document);
    let code = reopened.runtime(&blob).unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let _ = code.metadata().unwrap();
    assert_eq!(levels::logged_calls(target), 1, "metadata persistence preserves the Aura fact");
}

#[test]
fn aura_slot_duration_uses_the_executed_substitute() {
    let original_target = "aura_slot_duration_substituted_original";
    let executed_target = "aura_slot_duration_substitute";
    let original = aura_counting(original_target, 1, &6000_u64.encode(), false);
    let substitute = aura_counting(executed_target, 1, &12000_u64.encode(), false);
    assert_eq!(
        (levels::logged_calls(original_target), levels::logged_calls(executed_target)),
        (0, 0)
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), original.clone())]);
    let (directory, store, headers, mut authority, document) = code::history(
        &[state.clone(), state.clone()],
        0,
        json!({"0": format!("0x{}", hex::encode(&substitute))}),
    );
    let selected = store.code_at(authority.head().unwrap(), CallContext::Offchain).unwrap();
    assert_eq!(selected.substitute(), Some(0));
    assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&substitute));
    assert_eq!(selected.code().aura_slot_duration().unwrap().as_millis(), 12000);
    code::advance(&store, &mut authority, &headers[1], &state, &state);
    drop(selected);
    drop(store);
    let reopened = code::written::open(directory.path(), &document);
    assert_eq!(reopened.read_view().clock().unwrap().at(1).unwrap(), 12000);
    assert_eq!(
        (levels::logged_calls(original_target), levels::logged_calls(executed_target)),
        (0, 1)
    );
}

#[test]
fn aura_slot_duration_does_not_memoize_malformed_results() {
    for (target, slot) in [("aura_invalid_short", vec![1]), ("aura_invalid_long", vec![0; 9])] {
        let blob = aura_counting(target, 1, &slot, false);
        assert_eq!(levels::logged_calls(target), 0);
        let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])];
        let (_directory, store, _, _, _) = code::history(&states, 0, json!({}));
        assert_eq!(levels::logged_calls(target), 1, "admission asks once");
        let code = store.runtime(&blob).unwrap();
        for _ in 0..2 {
            let error = code.aura_slot_duration().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Source);
            assert_matches!(
                error,
                shukuzo_store::StoreError::InvalidScale(
                    shukuzo_core::scale::ScaleError::Decode(_)
                        | shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 }
                )
            );
        }
        assert_eq!(levels::logged_calls(target), 3, "malformed Aura results are never memoized");
    }
}

#[test]
fn slot_starts_use_the_executing_codes_duration() {
    assert_eq!((levels::logged_calls("old_slots"), levels::logged_calls("new_slots")), (0, 0));
    let old = aura_counting("old_slots", 1, &6000_u64.encode(), false);
    let new = aura_counting("new_slots", 2, &12000_u64.encode(), false);
    let states = [old.clone(), old, new.clone(), new]
        .map(|blob| BTreeMap::from([(well_known_keys::CODE.to_vec(), blob)]));
    let mut headers = shukuzo_test_support::history::chain(
        0,
        sp_core::H256::zero(),
        states.iter().map(sp_trie::LayoutV1::<BlakeTwo256>::trie_root),
    );
    headers[3].digest = sp_runtime::Digest {
        logs: vec![sp_runtime::DigestItem::PreRuntime(
            sp_consensus_babe::BABE_ENGINE_ID,
            sp_consensus_babe::digests::PreDigest::SecondaryPlain(
                sp_consensus_babe::digests::SecondaryPlainPreDigest {
                    authority_index: 0,
                    slot: 5_u64.into(),
                },
            )
            .encode(),
        )],
    };
    let mut missing = shukuzo_test_support::history::child(&headers[3], headers[3].state_root);
    missing.digest = sp_runtime::Digest::default();
    headers.push(missing);
    let (directory, store, headers, mut authority, document) = code::history_from_headers(
        &states,
        headers,
        json!({}),
        shukuzo_store::pruning::Pruning::default(),
        code::hard_forks,
    );
    let genesis = store.read_view().clock().unwrap();
    for index in 1..states.len() {
        code::advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    assert!(genesis.blocks().is_empty());
    assert_matches!(genesis.at(1), Err(shukuzo_store::StoreError::MissingHistory { block: 1 }));
    let clock = store.read_view().clock().unwrap();
    assert_eq!(clock.blocks(), 1..=3);
    let mut times = Vec::new();
    clock.gather(&[(1, 3), (2, 2), (2, 1)], |time| times.push(time)).unwrap();
    assert_eq!(times, [6000, 12000, 60000, 12000, 12000, 6000]);
    assert_eq!(clock.first(clock.blocks(), |time| time > 12000).unwrap(), 3);
    let finalized = authority.advance(&headers[4..], None).unwrap().unwrap();
    assert_matches!(
        shukuzo_store::testing::commit_empty(&store, &finalized),
        Err(shukuzo_store::StoreError::MissingSlot { block: 4 })
    );
    assert_eq!(store.head().unwrap().0, 3);
    let path = directory.path().join("block-times-1");
    let bytes = [1_u64, 2, 5].map(u64::to_le_bytes).concat();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    drop(store);
    // A crash after the next slot reached disk but before the head transaction committed.
    std::fs::write(&path, [&bytes[..], &6_u64.to_le_bytes()].concat()).unwrap();
    let opened = code::written::open(directory.path(), &document);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(opened.read_view().clock().unwrap().at(3).unwrap(), 60000);
    assert_eq!((levels::logged_calls("old_slots"), levels::logged_calls("new_slots")), (1, 1));
}

#[test]
fn a_window_starts_with_the_imported_block_unless_it_changed_the_runtime() {
    let code = aura_counting("window_slots", 1, &6000_u64.encode(), false);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let states = [state.clone(), state.clone()];
    let root = sp_trie::LayoutV1::<BlakeTwo256>::trie_root(&state);
    for changed in [false, true] {
        let mut imported = shukuzo_test_support::history::header(8, sp_core::H256::zero(), root);
        if changed {
            imported.digest.push(sp_runtime::DigestItem::RuntimeEnvironmentUpdated);
        }
        let next = shukuzo_test_support::history::child(&imported, root);
        let (directory, store, headers, mut authority, _) = code::history_from_headers(
            &states,
            vec![imported, next],
            json!({}),
            shukuzo_store::pruning::Pruning::default(),
            code::hard_forks,
        );
        let path = directory.path().join("block-times-1");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
        let clock = store.read_view().clock().unwrap();
        assert_eq!(clock.at(8).ok(), (!changed).then_some(48000));
        code::advance(&store, &mut authority, &headers[1], &state, &state);
        assert_eq!(std::fs::read(&path).unwrap(), 9_u64.to_le_bytes());
        let clock = store.read_view().clock().unwrap();
        assert_eq!(clock.at(9).unwrap(), 54000);
        assert_matches!(clock.at(7), Err(shukuzo_store::StoreError::MissingHistory { block: 7 }));
        if changed {
            assert_eq!(clock.blocks(), 9..=9);
            assert_matches!(
                clock.require(&(8..=9)),
                Err(shukuzo_store::StoreError::MissingTimeCode { first: 8, last: 8 })
            );
        } else {
            assert_eq!(clock.blocks(), 8..=9);
            let mut times = Vec::new();
            clock.gather(&[(8, 9), (9, 8), (8, 8)], |time| times.push(time)).unwrap();
            assert_eq!(times, [48000, 54000, 54000, 48000, 48000]);
        }
    }
}

#[test]
fn the_duration_refusal_keeps_both_declarations_in_engine_order() {
    for (blob, expected) in [
        (
            shukuzo_test_support::generated::aura_counting(1, 12000, "different_slots", None),
            Some((12000, 6000)),
        ),
        (aura_counting("no_slots", 1, &0_u64.encode(), false), None),
    ] {
        let code = sp_crypto_hashing::blake2_256(&blob);
        let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), blob)]);
        let (_directory, store, headers, mut authority, _) =
            code::history(&[state.clone(), state.clone()], 0, json!({}));
        code::advance(&store, &mut authority, &headers[1], &state, &state);
        let clock = store.read_view().clock().unwrap();
        assert_matches!(clock.require(&(1..=1)), Err(shukuzo_store::StoreError::MissingDuration { block: 1, hash, conflict }) if hash.0 == code && conflict.as_deref().copied() == expected);
    }
}

fn untyped(spec: u32, duration: u64) -> Vec<u8> {
    shukuzo_test_support::runtime::module(&[
        (
            "Core_version",
            shukuzo_test_support::runtime::version(
                "untyped",
                spec,
                1,
                &[("Core", 4), ("AuraApi", 1)],
            )
            .encode(),
        ),
        ("AuraApi_slot_duration", duration.encode()),
    ])
}

#[test]
fn a_duration_decrease_must_keep_the_slot_starts_in_order() {
    let old = untyped(1, 12000);
    let new = untyped(2, 6000);
    let states = [old.clone(), old, new.clone(), new.clone(), new]
        .map(|blob| BTreeMap::from([(well_known_keys::CODE.to_vec(), blob)]));
    for third in [3_u64, 5] {
        let mut headers = shukuzo_test_support::history::chain(
            0,
            sp_core::H256::zero(),
            states.iter().map(sp_trie::LayoutV1::<BlakeTwo256>::trie_root),
        );
        headers[3].digest = shukuzo_test_support::history::digest(third);
        headers[4].parent_hash = headers[3].hash();
        headers[4].digest = shukuzo_test_support::history::digest(third + 1);
        let (directory, store, headers, mut authority, document) = code::history_from_headers(
            &states,
            headers,
            json!({}),
            shukuzo_store::pruning::Pruning::default(),
            code::hard_forks,
        );
        for index in 1..states.len() {
            code::advance(
                &store,
                &mut authority,
                &headers[index],
                &states[index - 1],
                &states[index],
            );
        }
        drop(store);
        let store = code::written::open(directory.path(), &document);
        let clock = store.read_view().clock().unwrap();
        assert_eq!(clock.at(2).unwrap(), 24000);
        assert_eq!(clock.at(3).unwrap(), i64::try_from(third).unwrap() * 6000);
        let found = clock.first(1..=4, |at| at >= 20000);
        if third == 3 {
            let error = found.unwrap_err().to_string();
            assert!(error.contains("block 3") && error.contains("block 2"), "{error}");
            assert_eq!(clock.first(3..=4, |at| at >= 20000).unwrap(), 4);
        } else {
            assert_eq!(found.unwrap(), 2);
        }
    }
}

#[test]
fn an_advertised_engine_must_answer_in_its_version() {
    let valid = |slot_duration| {
        sp_consensus_babe::BabeConfiguration {
            slot_duration,
            epoch_length: 10,
            c: (1, 4),
            authorities: Vec::new(),
            randomness: [0; 32],
            allowed_slots: sp_consensus_babe::AllowedSlots::PrimarySlots,
        }
        .encode()
    };
    for (api, response, expected) in
        [(2, vec![1], None), (3, valid(6000), None), (2, valid(0), Some(6000))]
    {
        let code = shukuzo_test_support::runtime::module(&[
            (
                "Core_version",
                shukuzo_test_support::runtime::version(
                    "engines",
                    1,
                    1,
                    &[("Core", 4), ("AuraApi", 1), ("BabeApi", api)],
                )
                .encode(),
            ),
            ("AuraApi_slot_duration", 6000_u64.encode()),
            ("BabeApi_configuration", response),
        ]);
        let hash = sp_crypto_hashing::blake2_256(&code);
        let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
        let (_directory, store, headers, mut authority, _) =
            code::history(&[state.clone(), state.clone()], 0, json!({}));
        code::advance(&store, &mut authority, &headers[1], &state, &state);
        let time = store.read_view().clock().unwrap().at(1);
        match expected {
            Some(ms) => assert_eq!(time.unwrap(), ms),
            None => {
                assert_matches!(time,Err(shukuzo_store::StoreError::MissingDuration{block:1, hash:code,conflict:None}) if code.0==hash)
            }
        }
    }
}
