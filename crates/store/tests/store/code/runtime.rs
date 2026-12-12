//! A runtime is derived once per code hash: every consumer shares the Store's derivation.

use core::assert_matches;
use std::collections::BTreeMap;

use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use redb::ReadableDatabase as _;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::{ErrorKind, code};
use shukuzo_test_support::levels::logged_calls;
use sp_core::traits::CallContext;
use sp_storage::well_known_keys::CODE;

use crate::code::{advance, history};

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
fn runtime_derived_once_per_code_hash() {
    const TARGET: &str = "runtime_derived_once_per_code_hash";
    let calls = || logged_calls(TARGET);
    assert_eq!(calls(), 0);
    let code = counting(TARGET);
    let stable = frame_decode::storage::encode_storage_key_prefix("Physical", "Stable").to_vec();
    let states: Vec<_> = (0..4_u32)
        .map(|value| {
            BTreeMap::from([(CODE.to_vec(), code.clone()), (stable.clone(), value.encode())])
        })
        .collect();
    let states = crate::code::after_bootstrap(&states);
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let (_directory, store, headers, mut authority, _) = history(&states, first, json!({}));
    crate::code::advance_through(&store, &mut authority, &headers, &states);
    let head = authority.head().unwrap().clone();
    // Sessions select the head's code and capture runtime history repeatedly.
    for _ in 0..3 {
        for context in [CallContext::Offchain, CallContext::Onchain] {
            let _ = store.code_at(&head, context).unwrap().code().metadata().unwrap();
            let history = store
                .code_history(&head, first + 1..=first + 4, context, Some(&crate::budget()))
                .unwrap();
            for code::Run { states: _, selection } in
                code::prepare(history.sources(), context, &mut history.charge().unwrap()).unwrap()
            {
                let _ = selection.unwrap().code().metadata().unwrap();
            }
        }
    }
    assert_eq!(calls(), 1, "one derivation serves the source store");
}

#[test]
fn typed_open_derives_nothing() {
    const TARGET: &str = "typed_open_derives_nothing";
    assert_eq!(logged_calls(TARGET), 0);
    let code = counting(TARGET);
    let stable = frame_decode::storage::encode_storage_key_prefix("Physical", "Stable").to_vec();
    let states: Vec<_> = (0..4_u32)
        .map(|value| {
            BTreeMap::from([(CODE.to_vec(), code.clone()), (stable.clone(), value.encode())])
        })
        .collect();
    let (directory, store, headers, mut authority, document) = history(&states, 4092, json!({}));
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4092..=4092)))
    }
    .unwrap();
    crate::code::advance_through(&store, &mut authority, &headers, &states);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4094..=4095)))
    }
    .unwrap();
    drop(store);
    let closed = logged_calls(TARGET);
    let store = crate::code::written::open(directory.path(), &document);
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
                !crate::code::typed_batches(&store, &changes).unwrap().is_empty(),
                "{kind:?} at {from} is typed"
            );
        }
    };
    for _ in 0..4 {
        open();
    }
    assert_eq!(logged_calls(TARGET) - closed, 0, "persisted facts serve reopened typed files");
}

#[test]
fn open_compiles_no_unused_runtime() {
    const TARGET: &str = "open_compiles_no_unused_runtime";
    assert_eq!(logged_calls(TARGET), 0);
    let code = counting(TARGET);
    let states = [BTreeMap::from([(CODE.to_vec(), code)])];
    let (directory, store, _, _, document) = history(&states, 0, json!({}));
    drop(store);
    let opened = logged_calls(TARGET);
    for _ in 0..2 {
        drop(crate::code::open(directory.path(), &document, None));
    }
    assert_eq!(logged_calls(TARGET), opened, "opening derives no runtime");
}

#[test]
fn prepared_runtime_survives_reopen_and_store_drop() {
    const TARGET: &str = "prepared_runtime_survives_reopen_and_store_drop";
    assert_eq!(logged_calls(TARGET), 0);
    let blob = counting(TARGET);
    let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    let metadata = code.metadata().unwrap();
    assert_eq!(logged_calls(TARGET), 1);
    drop(store);
    // reason: reopening proves the returned Code kept neither Store nor its directory lock.
    let reopened = crate::code::written::open(directory.path(), &document);
    assert_eq!(code.metadata().unwrap().identity(), metadata.identity());
    let loaded = reopened.runtime(&blob).unwrap();
    assert_eq!(loaded.metadata().unwrap().identity(), metadata.identity());
    assert_eq!(logged_calls(TARGET), 1, "reopen reads successful persisted facts");
}

/// The version and metadata identity of code named by its hash come from one call: `runtimes/2`
/// answers without reading bytes for the code a store records, whose metadata the recording
/// derived.
#[test]
fn version_and_identity_are_read_by_hash_or_derived() {
    const TARGET: &str = "version_and_identity_are_read_by_hash_or_derived";
    assert_eq!(logged_calls(TARGET), 0);
    let blob = counting(TARGET);
    let hash = sp_crypto_hashing::blake2_256(&blob);
    let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = history(&states, 0, json!({}));
    assert_eq!(logged_calls(TARGET), 1, "recording the code derives what it declares");
    let version = store.runtime_version(&hash).unwrap();
    let identity = store.metadata_identity(&hash).unwrap();
    assert_eq!(logged_calls(TARGET), 1, "recorded code executes no Metadata API again");
    drop(store);
    let reopened = crate::code::written::open(directory.path(), &document);
    assert_eq!(reopened.runtime_version(&hash).unwrap(), version);
    assert_eq!(reopened.metadata_identity(&hash).unwrap(), identity);
    assert_eq!(logged_calls(TARGET), 1, "prepared code is read by its hash");
}

#[test]
fn unprepared_runtime_survives_store_drop() {
    const TARGET: &str = "unprepared_runtime_survives_store_drop";
    assert_eq!(logged_calls(TARGET), 0);
    let blob = counting(TARGET);
    let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
    let (_directory, store, _, _, _) = history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    assert_eq!(logged_calls(TARGET), 1, "recording the code derives what it declares");
    drop(store);
    let _ = code.metadata().unwrap();
    assert_eq!(logged_calls(TARGET), 2, "an owned unprepared Code keeps its native executor");
}

#[test]
fn concurrent_metadata_prepares_once() {
    const TARGET: &str = "concurrent_metadata_prepares_once";
    assert_eq!(logged_calls(TARGET), 0);
    let blob = counting(TARGET);
    let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
    let (_directory, store, _, _, _) = history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    let start = std::sync::Barrier::new(8);
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns concurrent callers and joins them before returning"
    )]
    std::thread::scope(|scope| {
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let code = &code;
            let start = &start;
            tasks.push(scope.spawn(move || {
                let _ = start.wait();
                code.metadata().unwrap().identity()
            }));
        }
        let identities: Vec<_> = tasks.into_iter().map(|task| task.join().unwrap()).collect();
        assert!(identities.windows(2).all(|pair| pair[0] == pair[1]));
    });
    assert_eq!(logged_calls(TARGET), 1, "counts executions, not shared Arc identities");
}

#[test]
fn executed_substitute_owns_persisted_facts() {
    const ORIGINAL: &str = "executed_substitute_original";
    const EXECUTED: &str = "executed_substitute_selected";
    assert_eq!((logged_calls(ORIGINAL), logged_calls(EXECUTED)), (0, 0));
    let original = counting(ORIGINAL);
    let substitute = counting(EXECUTED);
    let states = [BTreeMap::from([(CODE.to_vec(), original.clone())])];
    let (directory, store, _, authority, _) =
        history(&states, 0, json!({"0": format!("0x{}", hex::encode(&substitute))}));
    let selected = store.code_at(authority.head().unwrap(), CallContext::Offchain).unwrap();
    assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&substitute));
    assert_eq!(selected.substitute(), Some(0));
    let _ = selected.code().metadata().unwrap();
    drop(store);
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let table =
        read.open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes/2")).unwrap();
    assert!(table.get(sp_crypto_hashing::blake2_256(&original)).unwrap().is_none());
    let row = table.get(selected.code().hash()).unwrap().unwrap();
    #[expect(clippy::type_complexity, reason = "the persisted runtime fact inventory")]
    let ((_, typed, responses), aura): (
        (sp_version::RuntimeVersion, Option<Vec<u8>>, Vec<((String, Vec<u8>), Vec<u8>)>),
        Option<Vec<u8>>,
    ) = shukuzo_core::scale::decode_all(row.value()).unwrap();
    assert!(aura.is_none());
    assert_eq!(responses.len(), 1);
    let ((method, input), original_response) = &responses[0];
    assert_eq!(method, "Metadata_metadata");
    assert_eq!(input, b"");
    assert_eq!(*original_response, sp_core::OpaqueMetadata::new(typed.unwrap()).encode());
    assert_eq!((logged_calls(ORIGINAL), logged_calls(EXECUTED)), (0, 1));
}

#[test]
fn aborted_runtime_row_keeps_successful_facts() {
    const TARGET: &str = "aborted_runtime_row_keeps_successful_facts";
    assert_eq!(logged_calls(TARGET), 0);
    let blob = counting(TARGET);
    let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = history(&states, 0, json!({}));
    let identity = store.runtime(&blob).unwrap().metadata().unwrap().identity();
    drop(store);
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes/2"))
        .unwrap()
        .insert(sp_crypto_hashing::blake2_256(&blob), b"partial runtime fact".as_slice())
        .unwrap();
    drop(write);
    drop(db);
    let reopened = crate::code::written::open(directory.path(), &document);
    assert_eq!(reopened.runtime(&blob).unwrap().metadata().unwrap().identity(), identity);
    assert_eq!(logged_calls(TARGET), 1, "uncommitted derived bytes are never published");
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

#[test]
fn aura_slot_duration_is_kept_per_selected_code() {
    const OLD: &str = "aura_slot_duration_old";
    const NEW: &str = "aura_slot_duration_new";
    let old = aura_counting(OLD, 1, &6000_u64.encode(), false);
    let new = aura_counting(NEW, 2, &12000_u64.encode(), false);
    assert_eq!((logged_calls(OLD), logged_calls(NEW)), (0, 0));
    let states = [old.clone(), old.clone(), new.clone(), new.clone()]
        .map(|blob| BTreeMap::from([(CODE.to_vec(), blob)]));
    let (directory, store, headers, mut authority, document) = history(&states, 0, json!({}));
    let check = |store: &shukuzo_store::Store, expected| {
        let state = store.state().unwrap();
        let selected = state.code(CallContext::Offchain).unwrap();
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
        advance(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
        check(&store, if index < 2 { 6000 } else { 12000 });
    }
    assert_eq!((logged_calls(OLD), logged_calls(NEW)), (1, 1), "one execution per code hash");
    drop(store);
    let reopened = crate::code::written::open(directory.path(), &document);
    check(&reopened, 12000);
    for (blob, expected) in [(&old, 6000), (&new, 12000)] {
        assert_eq!(
            reopened.runtime(blob).unwrap().aura_slot_duration().unwrap().as_millis(),
            expected
        );
    }
    assert_eq!((logged_calls(OLD), logged_calls(NEW)), (1, 1), "reopening executes no Aura API");
}

#[test]
fn aura_slot_duration_survives_metadata_preparation() {
    const TARGET: &str = "aura_slot_duration_survives_metadata_preparation";
    let blob = aura_counting(TARGET, 1, &6000_u64.encode(), true);
    assert_eq!(logged_calls(TARGET), 0);
    let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
    let (directory, store, _, _, document) = history(&states, 0, json!({}));
    let code = store.runtime(&blob).unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let _ = code.metadata().unwrap();
    drop((code, store));
    let reopened = crate::code::written::open(directory.path(), &document);
    let code = reopened.runtime(&blob).unwrap();
    assert_eq!(code.aura_slot_duration().unwrap().as_millis(), 6000);
    let _ = code.metadata().unwrap();
    assert_eq!(logged_calls(TARGET), 1, "metadata persistence preserves the Aura fact");
}

#[test]
fn aura_slot_duration_uses_the_executed_substitute() {
    const ORIGINAL: &str = "aura_slot_duration_substituted_original";
    const EXECUTED: &str = "aura_slot_duration_substitute";
    let original = aura_counting(ORIGINAL, 1, &6000_u64.encode(), false);
    let substitute = aura_counting(EXECUTED, 1, &12000_u64.encode(), false);
    assert_eq!((logged_calls(ORIGINAL), logged_calls(EXECUTED)), (0, 0));
    let states = [BTreeMap::from([(CODE.to_vec(), original.clone())])];
    let (_directory, store, _, authority, _) =
        history(&states, 0, json!({"0": format!("0x{}", hex::encode(&substitute))}));
    let selected = store.code_at(authority.head().unwrap(), CallContext::Offchain).unwrap();
    assert_eq!(selected.substitute(), Some(0));
    assert_eq!(selected.code().hash(), sp_crypto_hashing::blake2_256(&substitute));
    assert_eq!(selected.code().aura_slot_duration().unwrap().as_millis(), 12000);
    assert_eq!((logged_calls(ORIGINAL), logged_calls(EXECUTED)), (0, 1));
}

#[test]
fn aura_slot_duration_does_not_memoize_malformed_results() {
    for (target, slot) in [("aura_invalid_short", vec![1]), ("aura_invalid_long", vec![0; 9])] {
        let blob = aura_counting(target, 1, &slot, false);
        assert_eq!(logged_calls(target), 0);
        let states = [BTreeMap::from([(CODE.to_vec(), blob.clone())])];
        let (_directory, store, _, _, _) = history(&states, 0, json!({}));
        let code = store.runtime(&blob).unwrap();
        for _ in 0..2 {
            assert_matches!(
                code.aura_slot_duration(),
                Err(ref error) if error.kind() == ErrorKind::Source
            );
        }
        assert_eq!(logged_calls(target), 2, "malformed Aura results are never memoized");
    }
}
