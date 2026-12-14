use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{
    Database, ReadableDatabase as _, ReadableTable as _, TableDefinition, TableHandle as _,
};
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_blockchain::HeaderBackend as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, ChildStorageCollection, StorageCollection};
use sp_storage::{ChildInfo, StateVersion, well_known_keys};

use crate::file::{self, Kind, Range, Storage};
use crate::pruning::Pruning;
use crate::store::backend::tests::{self, Signed};
use crate::store::{self, Stored, block_times, counts, view};
use crate::{Budgets, ErrorKind, Resources, Store, StoreError};

type TableRows = Vec<(Vec<u8>, Vec<u8>)>;

const ENV_KILL_PATH: &str = "SHUKUZO_MIG_KILL_PATH";
const ENV_KILL_STEP: &str = "SHUKUZO_MIG_KILL_STEP";

/// Imports and returns the child of `parent` writing `main` and `children`.
fn child_with_storage(
    store: &Store,
    parent: &Header,
    main: StorageCollection,
    children: ChildStorageCollection,
) -> Header {
    let infos: Vec<_> = children.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
    let state = store.state_at(parent.hash(), TrieCacheContext::Untrusted).unwrap();
    let root = state
        .full_storage_root(
            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            infos.iter().zip(&children).map(|(info, (_, rows))| {
                (info, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
            }),
            StateVersion::V1,
        )
        .0;
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
        digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
    };
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    tests::update_storage(&mut operation, main, children, StateVersion::V1).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    header
}

/// A store of `chain` at `path` with three finalized blocks, closed.
fn written(chain: &mut Signed, path: &Path) {
    let store = chain.open(path, None);
    for index in 1..=3_u8 {
        let parent = chain.headers[chain.headers.len() - 1].clone();
        let (header, changes) = chain.child(&store, &parent, (b"a", vec![index; 8]), &[]);
        tests::import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        tests::finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        chain.headers.push(header);
    }
}

/// A head as the chain database records it: its number and hash.
type Head = Option<(u32, [u8; 32])>;

/// The chain database's version and its two heads.
fn recorded(path: &Path) -> (Option<u32>, Head, Head) {
    let db = Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let version = read.open_table(store::VERSION).unwrap().get(()).unwrap().map(|row| row.value());
    let resume = read.open_table(store::RESUME).unwrap();
    let head = |key| resume.get(key).unwrap().map(|row| row.value());
    (version, head(store::COMMITTED), head(store::FINALIZED))
}

/// The chain row the chain database at `path` keeps.
fn chain_row(path: &Path) -> Vec<u8> {
    let db = Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    read.open_table(store::CHAIN).unwrap().get(0).unwrap().unwrap().value().to_vec()
}

fn open_default(path: &Path, chain: &Signed) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain.chain(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

fn table_names(path: &Path) -> BTreeSet<String> {
    let db = Database::open(path).unwrap();
    let read = db.begin_read().unwrap();
    read.list_tables().unwrap().map(|table| table.name().to_owned()).collect()
}

fn dump_table<K: redb::Key + 'static, V: redb::Value + 'static>(
    read: &redb::ReadTransaction,
    table: TableDefinition<'_, K, V>,
) -> TableRows {
    read.open_table(table)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (
                K::as_bytes(&key.value()).as_ref().to_vec(),
                V::as_bytes(&value.value()).as_ref().to_vec(),
            )
        })
        .collect()
}

/// Captures exact key-order byte digests for all nine data tables of `state.redb`.
fn state_digests(path: &Path) -> BTreeMap<&'static str, TableRows> {
    let db = Database::open(path.join(view::FILE)).unwrap();
    let read = db.begin_read().unwrap();

    let head = TableDefinition::<&[u8], Stored<crate::state::flat::Row<'static>>>::new("head");
    let graves =
        TableDefinition::<&[u8], Stored<crate::state::flat::History<'static>>>::new("graves");
    let child_head =
        TableDefinition::<(&[u8], &[u8]), Stored<crate::state::flat::Row<'static>>>::new(
            "child_head",
        );
    let child_graves = TableDefinition::<
        (&[u8], &[u8]),
        Stored<crate::state::flat::History<'static>>,
    >::new("child_graves");

    BTreeMap::from([
        ("store_identity", dump_table(&read, store::STORE_ID)),
        ("applied", dump_table(&read, view::APPLIED)),
        ("live_counts", dump_table(&read, counts::LIVE)),
        ("head", dump_table(&read, head)),
        ("values", dump_table(&read, crate::state::flat::MAIN.values)),
        ("graves", dump_table(&read, graves)),
        ("child_head", dump_table(&read, child_head)),
        ("child_values", dump_table(&read, crate::state::flat::CHILDREN.values)),
        ("child_graves", dump_table(&read, child_graves)),
    ])
}

#[derive(Default)]
struct V11Options {
    extra_state_meta: bool,
    legacy_metadata: bool,
    retired_tables: bool,
    retired_dirs: bool,
    inject_v1_index: bool,
}

/// Rewrites a closed format-1 store at `path` into a faithful version-11 (chain 11, state 3) store.
fn downgrade_to_v11(path: &Path, options: &V11Options) {
    // 1. State DB: remove `version`, add `state_metadata[0] = 3`.
    {
        let db = Database::open(path.join(view::FILE)).unwrap();
        let write = db.begin_write().unwrap();
        assert!(write.delete_table(store::VERSION).unwrap());
        let state_meta = TableDefinition::<u8, u32>::new("state_metadata");
        {
            let mut table = write.open_table(state_meta).unwrap();
            let _ = table.insert(0, crate::format::SOURCE_STATE).unwrap();
            if options.extra_state_meta {
                let _ = table.insert(1, 7).unwrap();
            }
        }
        write.commit().unwrap();
    }

    // 2. Slot file: `block-times-1` -> `block-times`.
    fs::rename(path.join(block_times::FILE), path.join("block-times")).unwrap();

    // 3. Chain DB: remove `version`, add `metadata[0] = 11`, re-tag pruning, rename 6 tables,
    //    re-append rev-2 suffix to Index keys, and optionally seed retired v11 leftovers.
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        assert!(write.delete_table(store::VERSION).unwrap());

        {
            let mut meta = write.open_table(store::METADATA).unwrap();
            let _ = meta.insert(0, crate::format::SOURCE_STORE).unwrap();
            if options.legacy_metadata {
                for (key, value) in [(1_u8, 4_u32), (11, 2), (14, 9), (18, 12)] {
                    let _ = meta.insert(key, value).unwrap();
                }
            }
        }

        let pruning_bytes = {
            let table = write.open_table(store::PRUNING).unwrap();
            let current = table.get(0).unwrap().unwrap().value().to_vec();
            [&[2_u8][..], &current].concat()
        };
        let _ =
            write.open_table(store::PRUNING).unwrap().insert(0, pruning_bytes.as_slice()).unwrap();

        write
            .rename_table(
                crate::code::history::IDENTITIES,
                TableDefinition::<u32, Option<[u8; 32]>>::new("code/1"),
            )
            .unwrap();
        write
            .rename_table(
                <crate::code::history::HeapPages as crate::code::history::Family>::TABLE,
                TableDefinition::<u32, Option<u64>>::new("heappages/1"),
            )
            .unwrap();
        write
            .rename_table(
                crate::ethereum::OCCURRENCES,
                TableDefinition::<((u8, [u8; 8]), (u32, &[u8])), ()>::new("ethereum/3"),
            )
            .unwrap();
        write
            .rename_table(
                crate::runtime::PREPARED,
                TableDefinition::<[u8; 32], &[u8]>::new("runtimes/3"),
            )
            .unwrap();
        write
            .rename_table(
                crate::runtime::DURATIONS,
                TableDefinition::<[u8; 32], &[u8]>::new("slot-durations/1"),
            )
            .unwrap();
        write
            .rename_table(
                crate::code::declared::DECLARATIONS,
                TableDefinition::<((u8, &'static str), (&'static str, u32)), &'static [u8]>::new(
                    "declarations/1",
                ),
            )
            .unwrap();

        // Append revision byte `2` to any format-1 Index rows in `files` and `replay_files`.
        {
            let mut files = write.open_table(store::RAW_FILES).unwrap();
            let mut retagged = Vec::new();
            for row in files.iter().unwrap() {
                let (key, value) = row.unwrap();
                let (encoded, from) = key.value();
                let decoded = parity_scale_codec::DecodeAll::decode_all(&mut &*encoded).unwrap();
                if matches!(
                    decoded,
                    Kind::Storage(
                        Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_))
                    )
                ) {
                    retagged.push((encoded.to_vec(), from, value.value().to_vec()));
                }
            }
            for (encoded, from, record) in retagged {
                let _ = files.remove((encoded.as_slice(), from)).unwrap();
                let v11_key = [encoded.as_slice(), &[2_u8]].concat();
                let _ = files.insert((v11_key.as_slice(), from), record.as_slice()).unwrap();
            }
        }
        {
            let mut replays = write.open_table(store::RAW_REPLAY_FILES).unwrap();
            let mut retagged = Vec::new();
            for row in replays.iter().unwrap() {
                let (key, value) = row.unwrap();
                let (encoded, from) = key.value();
                let decoded = parity_scale_codec::DecodeAll::decode_all(&mut &*encoded).unwrap();
                if matches!(
                    decoded,
                    Kind::Storage(
                        Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_))
                    )
                ) {
                    retagged.push((encoded.to_vec(), from, value.value()));
                }
            }
            for (encoded, from, hash) in retagged {
                let _ = replays.remove((encoded.as_slice(), from)).unwrap();
                let v11_key = [encoded.as_slice(), &[2_u8]].concat();
                let _ = replays.insert((v11_key.as_slice(), from), hash).unwrap();
            }
        }

        if options.inject_v1_index {
            let fixtures: Vec<serde_json::Value> =
                serde_json::from_str(include_str!("index-v1.json")).unwrap();
            for (ordinal, fixture) in fixtures.iter().enumerate() {
                let key = hex::decode(fixture["key"].as_str().unwrap()).unwrap();
                let record = hex::decode(fixture["record"].as_str().unwrap()).unwrap();
                let raw = store::catalogue_record(&record).unwrap();
                let file_path = path.join(raw.file.name());
                // ordinal 0 missing, ordinal 1 damaged, ordinal 2 intact.
                if ordinal == 1 {
                    fs::write(&file_path, b"damaged-v1-index").unwrap();
                } else if ordinal == 2 {
                    fs::write(&file_path, hex::decode(fixture["file"].as_str().unwrap()).unwrap())
                        .unwrap();
                }
                let key = <(Stored<Kind>, u32) as redb::Value>::from_bytes(&key);
                let _ = write
                    .open_table(store::RAW_FILES)
                    .unwrap()
                    .insert(key, record.as_slice())
                    .unwrap();
                let _ = write
                    .open_table(store::RAW_REPLAY_FILES)
                    .unwrap()
                    .insert(key, raw.file.hash().0)
                    .unwrap();
            }
        }

        if options.retired_tables {
            let _ = write
                .open_table(TableDefinition::<u32, u32>::new("executed"))
                .unwrap()
                .insert(0, 1)
                .unwrap();
            let _ = write
                .open_table(TableDefinition::<(Stored<Kind>, u32), store::RawRecord>::new(
                    "pending",
                ))
                .unwrap();
        }

        write.commit().unwrap();
    }

    if options.retired_dirs {
        let nodes = path.join("nodes");
        fs::create_dir_all(&nodes).unwrap();
        fs::write(nodes.join("leftover"), b"retired").unwrap();

        let hash_dir = path.join("executions").join("a".repeat(64));
        fs::create_dir_all(hash_dir.join("spill").join("parent-1")).unwrap();
        fs::write(hash_dir.join("state.redb"), b"retired-checkpoint").unwrap();
        fs::write(hash_dir.join("spill").join("parent-1").join("part"), b"spill").unwrap();

        let seed_dir = path.join("executions").join("seed-42");
        fs::create_dir_all(&seed_dir).unwrap();
        fs::write(seed_dir.join("part"), b"seed").unwrap();

        let retired_dir = path.join("executions").join("retired-7");
        fs::create_dir_all(&retired_dir).unwrap();
        fs::write(retired_dir.join("part"), b"retired").unwrap();
    }
}

#[test]
fn open_refuses_a_changed_slot_in_the_committed_prefix() {
    let mut chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    written(&mut chain, directory.path());
    let path = directory.path().join(block_times::FILE);
    let mut slots = fs::read(&path).unwrap();
    slots[8] ^= 1;
    fs::write(&path, &slots).unwrap();
    let result = open_default(directory.path(), &chain);
    assert!(matches!(result, Err(StoreError::RecordMismatch)));
    assert_eq!(fs::read(&path).unwrap(), slots);
}

/// Reopening a current store keeps its heads, chain inputs, slot file and authority set, and
/// refuses every version other than the current one without changing the store.
#[test]
fn reopened_store_keeps_its_heads_inputs_and_slots_and_refuses_older_versions() {
    let mut chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    written(&mut chain, directory.path());
    let (_, committed, finalized) = recorded(directory.path());
    assert!(committed.is_some());
    assert_eq!(finalized, committed);
    let slots = directory.path().join(block_times::FILE);
    let fresh = fs::read(&slots).unwrap();
    assert_eq!(
        fresh,
        chain.headers[1..]
            .iter()
            .flat_map(|header| u64::from(header.number).to_le_bytes())
            .collect::<Vec<_>>()
    );
    let row = chain_row(directory.path());

    let store = chain.reopen_pruned(directory.path(), Pruning::default());
    assert_eq!(fs::read(&slots).unwrap(), fresh);
    let head = store.head();
    assert_eq!(store.finalized_head(), head);
    let restored = store.authority_set();
    assert!(restored.head().is_some(), "reopen restored no finalized head");
    assert_eq!(store.hash(0).unwrap(), Some(store.info().genesis_hash));
    drop(store);
    assert_eq!(recorded(directory.path()), (Some(crate::format::STORE), committed, committed));
    assert_eq!(chain_row(directory.path()), row);
    let reopened = chain.reopen_pruned(directory.path(), Pruning::default()).authority_set();
    assert_eq!(restored.head(), reopened.head());
    assert_eq!(restored.set_id(), reopened.set_id());

    // Format-1 stores refuse any other value in `version[()]`.
    for version in [0_u32, 2] {
        {
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write.open_table(store::VERSION).unwrap().insert((), version).unwrap();
            write.commit().unwrap();
        }
        let before = store::tests::tree(directory.path());
        let refused = open_default(directory.path(), &chain);
        assert!(
            matches!(
                refused,
                Err(StoreError::UnsupportedVersion {
                    found: Some(found),
                    opens: crate::format::STORE
                }) if found == version
            ),
            "{refused:?}"
        );
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // Restoring `version[()] = 1` and adding stray `runtime-metadata/1` is refused.
    {
        let db = Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(store::VERSION).unwrap().insert((), crate::format::STORE).unwrap();
        let _ = write.open_table(crate::runtime::METADATA_IDENTITIES).unwrap();
        write.commit().unwrap();
    }
    let stray = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(
            stray,
            Err(StoreError::UnsupportedDerivedTable { ref name })
                if name == crate::runtime::METADATA_IDENTITIES.name()
        ),
        "{stray:?}"
    );
}

/// Clean and leftover-rich version-11 stores convert to release format 1, matching a fresh store's
/// exact table inventories, preserving every state row byte-for-byte, `aux`, authority set,
/// `store_identity` and `executions/requests.redb`, setting `UNFILLED = 0` so fill restores
/// derived indexes, and reopening idempotently with zero conversion logs.
#[test]
fn convert_11_to_1_clean_and_leftover_rich_matches_fresh_inventory() {
    let fresh_dir = shukuzo_test_utils::directory::scratch();
    let fresh_chain = Signed::new();
    drop(fresh_chain.open(fresh_dir.path(), None));
    let expected_chain_tables = table_names(&fresh_dir.path().join("store.redb"));
    let expected_state_tables = table_names(&fresh_dir.path().join(view::FILE));

    for leftover_rich in [false, true] {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        {
            let store = chain.open(path, None);
            let large_value = vec![0x5A_u8; 256];
            // Block 1: inline main + out-of-line main + child keys (inline + out-of-line).
            let p0 = chain.headers[0].clone();
            let h1 = child_with_storage(
                &store,
                &p0,
                vec![
                    (b"inline".to_vec(), Some(b"v1".to_vec())),
                    (b"big".to_vec(), Some(large_value)),
                ],
                vec![(
                    b"child-a".to_vec(),
                    vec![
                        (b"ck1".to_vec(), Some(b"cv1".to_vec())),
                        (b"ck2".to_vec(), Some(vec![0x7B_u8; 200])),
                    ],
                )],
            );
            tests::finalize(&store, &[&h1], chain.justify(&h1), Vec::new()).unwrap();
            chain.headers.push(h1.clone());

            // Block 2: delete inline main + delete child key so graves & child_graves are populated.
            let h2 = child_with_storage(
                &store,
                &h1,
                vec![(b"keep".to_vec(), Some(b"v2".to_vec())), (b"inline".to_vec(), None)],
                vec![(b"child-a".to_vec(), vec![(b"ck1".to_vec(), None)])],
            );
            tests::finalize(&store, &[&h2], chain.justify(&h2), Vec::new()).unwrap();
            chain.headers.push(h2);

            store.close_all().unwrap();

            // Write an aux row and a requests.redb reservation.
            sc_client_api::AuxStore::insert_aux(
                &*store,
                &[(b"aux-k".as_slice(), b"aux-v".as_slice())],
                &[],
            )
            .unwrap();
            let requests = crate::execution::Requests::open(Arc::clone(&store), 1 << 20).unwrap();
            assert!(requests.reserve(b"peer", 2, chain.headers[2].hash().as_bytes(), &[]).unwrap());
            drop(requests);

            // Seed a format-1 Index row (which downgrade_to_v11 re-tags as rev-2) so converter retires it.
            let logical = Entry::Index(scale_info::Path {
                segments: vec!["sp_core".into(), "crypto".into(), "AccountId32".into()],
            });
            let entry = crate::import::Occurrence::Keys.entry(&logical).unwrap();
            let idx_kind = Kind::Storage(Storage::Changes(entry));
            let idx_record = crate::close::tests::native_record(
                &store,
                &idx_kind,
                Range::Changes(1..=2),
                Vec::new(),
            );
            let write = store.core().db.begin_write().unwrap();
            let _ = write
                .open_table(store::FILES)
                .unwrap()
                .insert((idx_kind.clone(), 1), &idx_record)
                .unwrap();
            let _ = write
                .open_table(store::REPLAY_FILES)
                .unwrap()
                .insert((idx_kind, 1), idx_record.file.hash().0)
                .unwrap();
            store.commit_flushed(write, store.core().facts()).unwrap();
        }

        let before_state = state_digests(path);
        let before_slots = fs::read(path.join(block_times::FILE)).unwrap();
        let before_id = {
            let db = Database::open(path.join("store.redb")).unwrap();
            let read = db.begin_read().unwrap();
            read.open_table(store::STORE_ID).unwrap().get(()).unwrap().unwrap().value()
        };
        let before_rev = {
            let db = Database::open(path.join("store.redb")).unwrap();
            let read = db.begin_read().unwrap();
            read.open_table(store::CATALOGUE_REVISION).unwrap().get(()).unwrap().unwrap().value()
        };
        let before_authority = open_default(path, &chain).unwrap().authority_set();

        downgrade_to_v11(
            path,
            &V11Options {
                extra_state_meta: leftover_rich,
                legacy_metadata: leftover_rich,
                retired_tables: leftover_rich,
                retired_dirs: leftover_rich,
                inject_v1_index: leftover_rich,
            },
        );

        // Both reader and Store::check must refuse version 11 with UpgradePending { found: 11 }
        // without changing a single byte.
        let frozen_v11 = store::tests::tree(path);
        let reader_err = store::tests::reader(path, chain.chain()).map(drop);
        assert!(
            matches!(reader_err, Err(StoreError::UpgradePending { found: 11 })),
            "reader: {reader_err:?}"
        );
        let check_err = Store::check(path, 64 << 20, crate::sync::testing::observed);
        assert!(
            matches!(check_err, Err(StoreError::UpgradePending { found: 11 })),
            "check: {check_err:?}"
        );
        assert_eq!(store::tests::tree(path), frozen_v11, "read-only refusal modified v11 store");

        // Writable open converts 11 -> 1.
        let (converted, logs) = store::tests::logged(|| open_default(path, &chain).unwrap());
        assert!(logs.iter().any(|line| line.contains("Converting ")), "{logs:?}");
        assert!(logs.iter().any(|line| line.contains("Replaced file=state.redb")), "{logs:?}");
        assert!(logs.iter().any(|line| line.contains("Converted store=1 state=1")), "{logs:?}");

        // UNFILLED = 0 is present right after conversion; fill clears it.
        {
            let read = converted.core().db.begin_read().unwrap();
            assert_eq!(
                read.open_table(store::METADATA)
                    .unwrap()
                    .get(store::UNFILLED)
                    .unwrap()
                    .map(|row| row.value()),
                Some(0)
            );
            for retired_key in [0_u8, 1, 11, 14, 18] {
                assert!(
                    read.open_table(store::METADATA).unwrap().get(retired_key).unwrap().is_none(),
                    "metadata key {retired_key} survived"
                );
            }
            assert_eq!(
                read.open_table(store::VERSION).unwrap().get(()).unwrap().map(|row| row.value()),
                Some(crate::format::STORE)
            );
            assert_eq!(
                read.open_table(store::STORE_ID).unwrap().get(()).unwrap().unwrap().value(),
                before_id
            );
            // All old rev-1 & rev-2 Index rows retired, catalogue_revision bumped by 1.
            assert_eq!(
                read.open_table(store::CATALOGUE_REVISION)
                    .unwrap()
                    .get(())
                    .unwrap()
                    .unwrap()
                    .value(),
                before_rev + 1
            );
            for row in read.open_table(store::FILES).unwrap().iter().unwrap() {
                let (key, _) = row.unwrap();
                assert!(!key.value().0.is_derived(), "old index survived in files");
            }
            for row in read.open_table(store::REPLAY_FILES).unwrap().iter().unwrap() {
                let (key, _) = row.unwrap();
                assert!(!key.value().0.is_derived(), "old index survived in replay_files");
            }
        }
        tests::settle(&converted).unwrap();
        while converted.fill().unwrap().is_some() {}
        {
            let read = converted.core().db.begin_read().unwrap();
            assert!(
                read.open_table(store::METADATA).unwrap().get(store::UNFILLED).unwrap().is_none(),
                "UNFILLED cleared after fill"
            );
        }

        // Verify aux, authority set, requests.redb, slots, and retired directory cleanup.
        assert_eq!(
            sc_client_api::AuxStore::get_aux(&*converted, b"aux-k").unwrap().as_deref(),
            Some(b"aux-v".as_slice())
        );
        let after_authority = converted.authority_set();
        assert_eq!(after_authority.head(), before_authority.head());
        assert_eq!(after_authority.set_id(), before_authority.set_id());
        let requests = crate::execution::Requests::open(Arc::clone(&converted), 1 << 20).unwrap();
        assert_eq!(requests.count(b"peer", chain.headers[2].hash().as_bytes(), &[]).unwrap(), 1);
        drop((requests, converted));

        assert!(!path.join("block-times").exists());
        assert_eq!(fs::read(path.join(block_times::FILE)).unwrap(), before_slots);
        assert!(!path.join("nodes").exists());
        assert!(!path.join("executions").join("a".repeat(64)).exists());
        assert!(!path.join("executions").join("seed-42").exists());
        assert!(!path.join("executions").join("retired-7").exists());
        assert!(path.join("executions").join("requests.redb").exists());

        // Exact release-1 table inventories match fresh store.
        assert_eq!(table_names(&path.join("store.redb")), expected_chain_tables);
        assert_eq!(table_names(&path.join(view::FILE)), expected_state_tables);
        assert_eq!(state_digests(path), before_state);

        // Store::check passes on converted format-1 store.
        assert!(Store::check(path, 64 << 20, crate::sync::testing::observed).unwrap().intact);

        // 1 -> 1 reopen is idempotent with zero conversion logs.
        let (reopened, reopen_logs) = store::tests::logged(|| open_default(path, &chain).unwrap());
        assert!(
            !reopen_logs
                .iter()
                .any(|line| line.contains("Converting ") || line.contains("Converted ")),
            "{reopen_logs:?}"
        );
        drop(reopened);

        // Reader opens converted format-1 store byte-identically.
        let before_read = store::tests::tree(path);
        let read_only = store::tests::reader(path, chain.chain()).unwrap();
        assert_eq!(read_only.head(), Some((chain.headers[2].number, chain.headers[2].hash())));
        drop(read_only);
        assert_eq!(store::tests::tree(path), before_read);
    }
}

/// Dropping `pending` during 11 -> 1 conversion prunes code/heappages rows supported solely by
/// pending sources, removes sole-pending `runtimes`/`slot-durations` rows, refolds `declarations`
/// from surviving prepared facts, preserves shared code, and refuses missing prepared facts.
#[test]
fn convert_11_to_1_prunes_pending_only_code_and_refolds_declarations() {
    let code_a = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let code_b = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        shukuzo_test_support::runtime::empty_metadata(),
    );
    let hash_a = sp_crypto_hashing::blake2_256(&code_a);
    let hash_b = sp_crypto_hashing::blake2_256(&code_b);
    assert_ne!(hash_a, hash_b);

    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(well_known_keys::CODE.to_vec(), Some(code_a.clone()))],
    )]);
    let committed_block = chain.headers[0].number;

    for drop_prepared_for_survivor in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        {
            let store = chain.open(path, None);
            // Prepare both code A (committed at block 0) and code B (to be pending-only at block 50).
            let _ = store.runtime(&code_a).unwrap().metadata().unwrap();
            let _ = store.runtime(&code_b).unwrap().metadata().unwrap();
            let _ = store.runtime(&code_b).unwrap().aura_slot_duration();
            store.close_all().unwrap();
            drop(store);
        }

        downgrade_to_v11(path, &V11Options { retired_tables: true, ..V11Options::default() });

        // Seed `code/1`, `heappages/1`, `pending`, and `slot-durations/1` for block 50 (pending-only B)
        // and block 60 (pending, sharing committed hash A).
        {
            let db = Database::open(path.join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            let code_v11 = TableDefinition::<u32, Option<[u8; 32]>>::new("code/1");
            let heap_v11 = TableDefinition::<u32, Option<u64>>::new("heappages/1");
            let dur_v11 = TableDefinition::<[u8; 32], &[u8]>::new("slot-durations/1");
            let runtimes_v11 = TableDefinition::<[u8; 32], &[u8]>::new("runtimes/3");
            let pending_v11 =
                TableDefinition::<(Stored<Kind>, u32), store::RawRecord>::new("pending");

            let _ = write.open_table(code_v11).unwrap().insert(50, Some(hash_b)).unwrap();
            let _ = write.open_table(code_v11).unwrap().insert(60, Some(hash_a)).unwrap();
            let _ = write.open_table(heap_v11).unwrap().insert(50, Some(64)).unwrap();
            let _ = write.open_table(dur_v11).unwrap().insert(hash_b, [1_u8].as_slice()).unwrap();
            if drop_prepared_for_survivor {
                let _ = write.open_table(runtimes_v11).unwrap().remove(hash_a).unwrap();
            }

            let dummy_file = crate::File::import(&mut b"pending-code".as_slice()).unwrap();
            let code_kind = Kind::Storage(Storage::Changes(Entry::Main(
                Entry::of(well_known_keys::CODE).into_owned(),
            )));
            let heap_kind = Kind::Storage(Storage::Changes(Entry::Main(
                Entry::of(well_known_keys::HEAP_PAGES).into_owned(),
            )));
            let rec = file::Record {
                file: dummy_file,
                range: Range::Changes(48..=63),
                crc: 0,
                writes: file::LogicalWrites::default(),
            };
            let rec_bytes = <file::Record as redb::Value>::as_bytes(&rec);
            let _ = write
                .open_table(pending_v11)
                .unwrap()
                .insert((code_kind.encode().as_slice(), 48), rec_bytes.as_slice())
                .unwrap();
            let _ = write
                .open_table(pending_v11)
                .unwrap()
                .insert((heap_kind.encode().as_slice(), 48), rec_bytes.as_slice())
                .unwrap();
            write.commit().unwrap();
        }

        if drop_prepared_for_survivor {
            let refused = open_default(path, &chain).map(drop);
            assert!(matches!(refused, Err(StoreError::MissingRecord)), "{refused:?}");
            continue;
        }

        let store = open_default(path, &chain).unwrap();
        let read = store.core().db.begin_read().unwrap();
        let codes = read.open_table(crate::code::history::IDENTITIES).unwrap();
        assert!(codes.get(committed_block).unwrap().is_some(), "committed genesis code survives");
        assert!(codes.get(50).unwrap().is_none(), "pending-only block 50 code pruned");
        assert!(codes.get(60).unwrap().is_none(), "pending-only block 60 entry pruned");

        let heaps = read
            .open_table(<crate::code::history::HeapPages as crate::code::history::Family>::TABLE)
            .unwrap();
        assert!(heaps.get(50).unwrap().is_none(), "pending-only heappages pruned");

        let runtimes = read.open_table(crate::runtime::PREPARED).unwrap();
        assert!(runtimes.get(hash_a).unwrap().is_some(), "shared committed runtime A survives");
        assert!(runtimes.get(hash_b).unwrap().is_none(), "sole-pending runtime B removed");

        let durations = read.open_table(crate::runtime::DURATIONS).unwrap();
        assert!(durations.get(hash_b).unwrap().is_none(), "sole-pending duration B removed");
    }
}

/// Invalid source stores are refused during pre-flight read-only validation without mutating any
/// byte on disk.
#[test]
fn convert_11_to_1_refuses_invalid_sources_before_touching_disk() {
    let make_v11 = || {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        downgrade_to_v11(directory.path(), &V11Options::default());
        (chain, directory)
    };

    // 1. Unsupported legacy store versions in metadata[0] (all != 11).
    for version in [0_u32, 6, 7, 8, 9, 10, 12] {
        let (chain, directory) = make_v11();
        {
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write.open_table(store::METADATA).unwrap().insert(0, version).unwrap();
            write.commit().unwrap();
        }
        let before = store::tests::tree(directory.path());
        let refused = open_default(directory.path(), &chain).map(drop);
        assert!(
            matches!(refused, Err(StoreError::UnsupportedSourceVersion { found }) if found == version),
            "version {version}: {refused:?}"
        );
        let expected_kind = if version > 11 { ErrorKind::Newer } else { ErrorKind::Request };
        assert_eq!(refused.unwrap_err().kind(), expected_kind);
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 2. Wrong state_metadata[0] (2, 4).
    for state_ver in [2_u32, 4] {
        let (chain, directory) = make_v11();
        {
            let db = Database::open(directory.path().join(view::FILE)).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write
                .open_table(TableDefinition::<u8, u32>::new("state_metadata"))
                .unwrap()
                .insert(0, state_ver)
                .unwrap();
            write.commit().unwrap();
        }
        let before = store::tests::tree(directory.path());
        let refused = open_default(directory.path(), &chain).map(drop);
        assert!(
            matches!(
                refused,
                Err(StoreError::UnsupportedVersion {
                    found: Some(found),
                    opens: crate::format::SOURCE_STATE
                }) if found == state_ver
            ),
            "state {state_ver}: {refused:?}"
        );
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 3. Mismatched store_identity between chain and state.
    {
        let (chain, directory) = make_v11();
        {
            let db = Database::open(directory.path().join(view::FILE)).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write.open_table(store::STORE_ID).unwrap().insert((), [0xEE; 32]).unwrap();
            write.commit().unwrap();
        }
        let before = store::tests::tree(directory.path());
        assert!(matches!(open_default(directory.path(), &chain), Err(StoreError::RecordMismatch)));
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 4. Stray `runtime-metadata/1` in v11 chain.
    {
        let (chain, directory) = make_v11();
        {
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write.open_table(crate::runtime::METADATA_IDENTITIES).unwrap();
            write.commit().unwrap();
        }
        let before = store::tests::tree(directory.path());
        let refused = open_default(directory.path(), &chain).map(drop);
        assert!(
            matches!(refused, Err(StoreError::UnsupportedDerivedTable { ref name }) if name == "runtime-metadata/1"),
            "{refused:?}"
        );
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 5. Damaged `executions/requests.redb`.
    {
        let (chain, directory) = make_v11();
        let exec = directory.path().join("executions");
        fs::create_dir_all(&exec).unwrap();
        fs::write(exec.join("requests.redb"), b"corrupt-requests-db").unwrap();
        let before = store::tests::tree(directory.path());
        let _ = open_default(directory.path(), &chain).unwrap_err();
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 7. Both slot files present, or neither present.
    {
        let (chain, directory) = make_v11();
        let _ = fs::copy(
            directory.path().join("block-times"),
            directory.path().join(block_times::FILE),
        )
        .unwrap();
        let before = store::tests::tree(directory.path());
        assert!(matches!(
            open_default(directory.path(), &chain),
            Err(StoreError::UnexpectedEntry { .. })
        ));
        assert_eq!(store::tests::tree(directory.path()), before);
    }
    {
        let (chain, directory) = make_v11();
        fs::remove_file(directory.path().join("block-times")).unwrap();
        let before = store::tests::tree(directory.path());
        assert!(matches!(
            open_default(directory.path(), &chain),
            Err(StoreError::MissingEntry { .. })
        ));
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 8. Invalid `version` table (wrong type) alongside `metadata[0] = 11` never falls back.
    {
        let (chain, directory) = make_v11();
        {
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write
                .open_table(TableDefinition::<u8, u8>::new("version"))
                .unwrap()
                .insert(0, 1)
                .unwrap();
            write.commit().unwrap();
        }
        let before = store::tests::tree(directory.path());
        let refused = open_default(directory.path(), &chain).map(drop);
        assert!(
            matches!(
                &refused,
                Err(StoreError::AccessDatabase(source))
                    if matches!(**source, redb::Error::TableTypeMismatch { .. })
            ),
            "{refused:?}"
        );
        assert_eq!(store::tests::tree(directory.path()), before);
    }

    // 9. Lock contention on v11 directory returns StoreBusy without modifying disk.
    {
        let (chain, directory) = make_v11();
        let held = Store::admit_directory(directory.path(), 64 << 20);
        // admit_directory refuses v11 with UpgradePending and releases the lock; hold the lock directly.
        assert!(matches!(held, Err(StoreError::UpgradePending { found: 11 })));
        let lock_file = fs::File::open(directory.path()).unwrap();
        rustix::fs::flock(&lock_file, rustix::fs::FlockOperation::NonBlockingLockExclusive)
            .unwrap();
        let before = store::tests::tree(directory.path());
        assert!(matches!(open_default(directory.path(), &chain), Err(StoreError::StoreBusy)));
        assert_eq!(store::tests::tree(directory.path()), before);
        drop(lock_file);
    }
}

/// Interruptions at every conversion boundary - stale state temp, already-replaced format-1 state,
/// already-renamed `block-times-1`, and child-process SIGKILL at each sync - resume cleanly to the
/// exact same state.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test runs itself as a child process, and the environment is the only channel to it"
)]
fn convert_11_to_1_resumes_cleanly_after_every_cut() {
    if let (Some(target), Some(step)) =
        (std::env::var_os(ENV_KILL_PATH), std::env::var_os(ENV_KILL_STEP))
    {
        let target = std::path::PathBuf::from(target);
        let kill_at: usize = step.to_str().unwrap().parse().unwrap();
        let chain = Signed::new();
        let count = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        let _obs = crate::sync::testing::observe(
            &target,
            Arc::new(move |_file, _path, _extent| {
                if seen.fetch_add(1, Ordering::SeqCst) == kill_at {
                    let _ = rustix::process::kill_process(
                        rustix::process::getpid(),
                        rustix::process::Signal::KILL,
                    );
                    std::process::abort();
                }
            }),
        );
        let _ = open_default(&target, &chain);
        std::process::exit(0);
    }

    // 1. Stale `pending/state.redb.mig` left by an aborted state rewrite.
    {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        let expected = state_digests(directory.path());
        downgrade_to_v11(directory.path(), &V11Options::default());
        let pending = directory.path().join("pending");
        fs::create_dir_all(&pending).unwrap();
        fs::write(pending.join("state.redb.mig"), b"truncated-staging").unwrap();

        let store = open_default(directory.path(), &chain).unwrap();
        assert_eq!(store.head(), Some((chain.headers[3].number, chain.headers[3].hash())));
        drop(store);
        assert!(!pending.exists());
        assert_eq!(state_digests(directory.path()), expected);
    }

    // 2. State already replaced with format-1 `state.redb` while `store.redb` is still v11,
    //    both before and after `block-times` rename.
    for slots_already_renamed in [false, true] {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        let expected = state_digests(directory.path());
        let state_v1_bytes = fs::read(directory.path().join(view::FILE)).unwrap();
        downgrade_to_v11(directory.path(), &V11Options::default());
        // Simulate crash right after replacing state.redb (and optionally after renaming slots).
        fs::write(directory.path().join(view::FILE), &state_v1_bytes).unwrap();
        if slots_already_renamed {
            fs::rename(
                directory.path().join("block-times"),
                directory.path().join(block_times::FILE),
            )
            .unwrap();
        }
        let store = open_default(directory.path(), &chain).unwrap();
        assert_eq!(store.head(), Some((chain.headers[3].number, chain.headers[3].hash())));
        drop(store);
        assert_eq!(state_digests(directory.path()), expected);
        assert!(
            Store::check(directory.path(), 64 << 20, crate::sync::testing::observed)
                .unwrap()
                .intact
        );
    }

    // 3. Recorded child-process SIGKILL at each sync boundary during conversion recovers cleanly.
    // Measure how many syncs a full conversion performs, then kill at every sync boundary up to
    // the final chain commit and confirm reopen completes with identical digests.
    let mut chain = Signed::new();
    let probe = shukuzo_test_utils::directory::scratch();
    written(&mut chain, probe.path());
    downgrade_to_v11(probe.path(), &V11Options::default());
    let total_syncs = Arc::new(AtomicUsize::new(0));
    {
        let seen = Arc::clone(&total_syncs);
        let _obs = crate::sync::testing::observe(
            probe.path(),
            Arc::new(move |_, _, _| {
                let _ = seen.fetch_add(1, Ordering::SeqCst);
            }),
        );
        drop(open_default(probe.path(), &chain).unwrap());
    }
    let syncs = total_syncs.load(Ordering::SeqCst);
    assert!(syncs >= 4, "expected state + dir + slot + chain syncs, observed {syncs}");

    let exe = std::env::current_exe().unwrap();
    for kill_at in 0..syncs {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        let expected = state_digests(directory.path());
        downgrade_to_v11(directory.path(), &V11Options::default());

        let status = std::process::Command::new(&exe)
            .args([
                "--exact",
                "store::tests::format::convert_11_to_1_resumes_cleanly_after_every_cut",
                "--nocapture",
            ])
            .env(ENV_KILL_PATH, directory.path())
            .env(ENV_KILL_STEP, kill_at.to_string())
            .status()
            .unwrap();
        assert!(!status.success(), "child at cut {kill_at} should have been killed");

        let reopened = open_default(directory.path(), &chain).unwrap();
        assert_eq!(reopened.head(), Some((chain.headers[3].number, chain.headers[3].hash())));
        drop(reopened);
        assert_eq!(state_digests(directory.path()), expected);
        let settled = open_default(directory.path(), &chain).unwrap();
        tests::settle(&settled).unwrap();
        while settled.fill().unwrap().is_some() {}
        drop(settled);
        assert!(
            Store::check(directory.path(), 64 << 20, crate::sync::testing::observed)
                .unwrap()
                .intact
        );
    }
}
