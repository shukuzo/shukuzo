pub mod backend;
pub mod blockchain;
pub mod capture;
pub mod chain;
pub mod code;
pub mod file;
pub mod finney;
pub mod gap;
pub mod inventory;
pub mod proof;
pub mod pruning;
pub mod routing;
pub mod runtime;
pub mod support;

use core::num::NonZeroU32;
use std::alloc::System;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rayon::ThreadPoolBuilder;
use redb::{Database, ReadableDatabase as _, TableDefinition, TableHandle as _, Value as _};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_store::chain::Request;
use shukuzo_store::{Checked, ErrorKind, Store, StoreError, Unfinalized, genesis};
use shukuzo_test_utils::allocations::Counting;
use sp_core::{H256, ed25519};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

use crate::support::chain::chain;
use shukuzo_test_support::runtime::executor;

/// The caller-drawn values of every store these tests create.
pub(crate) const RANDOMNESS: shukuzo_store::Randomness =
    shukuzo_store::Randomness { identity: [1; 32] };

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

const METADATA: TableDefinition<'_, u8, u32> = TableDefinition::new("metadata");

pub(crate) fn budget() -> Arc<shukuzo_core::memory::Budget> {
    Arc::new(shukuzo_core::memory::Budget::new(512 << 20).unwrap())
}

pub(crate) fn admission() -> shukuzo_core::memory::Charge {
    budget().charge(0).unwrap()
}

fn open(path: &Path) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain(&[shukuzo_test_support::spec::small_genesis()]),
        Vec::new(),
        Some(shukuzo_store::pruning::Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &RANDOMNESS,
    )
}

#[test]
fn blocks_per_file_is_recorded_and_refused_before_recovery() {
    let root = shukuzo_test_utils::directory::scratch();
    let document = serde_json::to_vec(&input()).unwrap();
    for stored in [32, 64, 4096] {
        let path = root.path().join(stored.to_string());
        let configured = |blocks| {
            Request::new(&document, &executor(), Some(NonZeroU32::new(blocks).unwrap()), None)
                .unwrap()
                .0
        };
        let identity = configured(stored).identity(0);
        drop(open_chain(&path, configured(stored)).unwrap());
        let other = if stored == 32 { 64 } else { 32 };
        assert_eq!(configured(other).identity(0), identity);
        // A successful open sweeps an abandoned pending file. A file range length refusal must precede it.
        let pending = path.join("pending").join("blocks-per-file-refusal");
        fs::create_dir_all(pending.parent().unwrap()).unwrap();
        fs::write(&pending, b"keep").unwrap();
        let error = open_chain(&path, configured(other)).err().unwrap();
        assert!(
            matches!(error, StoreError::BlocksPerFileMismatch { stored: found } if found == stored),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::Request);
        assert_eq!(
            error.to_string(),
            format!(
                "store keeps files of {stored} blocks; declare blocksPerFile {stored} in the chain spec's shukuzo section, or omit it"
            )
        );
        assert_eq!(fs::read(&pending).unwrap(), b"keep");
        let store = open_chain(&path, configured(stored)).unwrap();
        assert_eq!(store.chain().blocks_per_file(), stored);
    }
}

/// A chain that declares its file range creates its store with it; the same chain without the
/// declaration opens that store at its recorded range; a range off the segment length is refused.
#[test]
fn a_declared_file_range_is_the_new_stores() {
    let root = shukuzo_test_utils::directory::scratch();
    let path = root.path().join("store");
    let declared = |blocks: Option<u32>| {
        let mut input = input();
        if let Some(blocks) = blocks {
            input["shukuzo"]["blocksPerFile"] = json!(blocks);
        }
        Request::new(&serde_json::to_vec(&input).unwrap(), &executor(), None, None)
    };
    let store = open_chain(&path, declared(Some(64)).unwrap().0).unwrap();
    assert_eq!(store.chain().blocks_per_file(), 64);
    drop(store);
    let store = open_chain(&path, declared(None).unwrap().0).unwrap();
    assert_eq!(store.chain().blocks_per_file(), 64);
    drop(store);
    let error = open_chain(&path, declared(Some(32)).unwrap().0).err().unwrap();
    assert!(matches!(error, StoreError::BlocksPerFileMismatch { stored: 64 }), "{error:?}");
    assert!(matches!(declared(Some(33)).err(), Some(StoreError::InvalidBlocksPerFile)));
}

#[test]
fn store_refuses_unknown_version() {
    let root = shukuzo_test_utils::directory::scratch();
    let path = root.path().join("store");
    let store = open(&path).unwrap();
    drop(store);
    drop(open(&path).unwrap());
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(METADATA).unwrap().insert(0, 8).unwrap();
        write.commit().unwrap();
    }
    let refused = |result: Result<Arc<Store>, StoreError>| matches!(result, Err(error) if error.kind() == ErrorKind::Newer && matches!(error, StoreError::UnsupportedVersion { found: Some(8), opens: shukuzo_store::format::STORE }));
    assert!(refused(open(&path)));
    assert!(refused(Store::open_existing(
        &path,
        chain(&[shukuzo_test_support::spec::small_genesis()]),
        Vec::new(),
        shukuzo_store::Resources {
            pools: pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
            hasher: shukuzo_store::SeedableRandomState::fixed()
        }
    )));
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(METADATA).unwrap().insert(0, 99).unwrap();
        write.commit().unwrap();
    }
    assert!(matches!(
        open(&path).err().unwrap(),
        StoreError::UnsupportedVersion { found: Some(99), opens: shukuzo_store::format::STORE }
    ));
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let read = db.begin_read().unwrap();
        assert_eq!(read.open_table(METADATA).unwrap().get(0).unwrap().unwrap().value(), 99);
    }
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(METADATA).unwrap().insert(0, 0).unwrap();
        write.commit().unwrap();
    }
    let older = open(&path).err().unwrap();
    assert_eq!(older.kind(), ErrorKind::Damaged);
    assert!(
        matches!(
            older,
            StoreError::UnsupportedVersion { found: Some(0), opens: shukuzo_store::format::STORE }
        ),
        "{older:?}"
    );
    assert_eq!(
        older.to_string(),
        format!(
            "store version 0 is not one this binary opens, up to version {}; keep it and sync into a new base path",
            shukuzo_store::format::STORE
        )
    );
    let unversioned = root.path().join("unversioned");
    fs::create_dir(&unversioned).unwrap();
    drop(Database::create(unversioned.join("store.redb")).unwrap());
    // reason: a database without the version table lacks that table; one with the table and no
    // row records no version.
    assert!(matches!(
        open(&unversioned).err().unwrap(),
        StoreError::MissingEntry { name } if name == "metadata"
    ));
    {
        let db = Database::open(unversioned.join("store.redb")).unwrap();
        assert_eq!(db.begin_read().unwrap().list_tables().unwrap().count(), 0);
        let write = db.begin_write().unwrap();
        let _ = write.open_table(METADATA).unwrap();
        write.commit().unwrap();
    }
    assert!(matches!(
        open(&unversioned).err().unwrap(),
        StoreError::UnsupportedVersion { found: None, opens: shukuzo_store::format::STORE }
    ));
}

/// An existing version tag does not make an incompatible table readable.
#[test]
fn store_of_another_layout_is_refused() {
    let root = shukuzo_test_utils::directory::scratch();
    let path = root.path().join("store");
    drop(open(&path).unwrap());
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        assert!(write.delete_table(TableDefinition::<u8, &[u8]>::new("chain")).unwrap());
        let _ = write
            .open_table(TableDefinition::<u16, u8>::new("chain"))
            .unwrap()
            .insert(0, 0)
            .unwrap();
        write.commit().unwrap();
    }
    assert!(
        matches!(open(&path).err().unwrap(), StoreError::AccessDatabase(source) if matches!(*source, redb::Error::TableTypeMismatch { table: _, key: _, value: _ }))
    );
}

#[test]
fn a_store_from_an_older_build_names_its_directory_and_how_to_start_again() {
    let root = shukuzo_test_utils::directory::scratch();
    for missing in ["finalized_authority_set", "authority_set_changes", "blocks", "aux"] {
        let path = root.path().join(missing);
        let open = |blocks| {
            Store::open(
                &path,
                chain(&[shukuzo_test_support::spec::small_genesis()]),
                Vec::new(),
                Some(shukuzo_store::pruning::Pruning {
                    states: NonZeroU32::new(blocks),
                    blocks: NonZeroU32::new(blocks),
                }),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    pools: pools(),
                    budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
                },
                None,
                &RANDOMNESS,
            )
        };
        drop(open(101).unwrap());
        let pruning = || {
            let db = Database::open(path.join("store.redb")).unwrap();
            let read = db.begin_read().unwrap();
            let table = read.open_table(TableDefinition::<u8, &[u8]>::new("pruning")).unwrap();
            let row = table.get(0).unwrap().unwrap();
            row.value().to_vec()
        };
        let before = pruning();
        {
            let db = Database::open(path.join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            assert!(write.delete_table(TableDefinition::<(), &[u8]>::new(missing)).unwrap());
            write.commit().unwrap();
        }
        let expected = format!(
            "the store lacks {missing}, which its format names; keep it and sync into a new base path"
        );
        for result in [
            open(51),
            Store::open_existing(
                &path,
                chain(&[shukuzo_test_support::spec::small_genesis()]),
                Vec::new(),
                shukuzo_store::Resources {
                    pools: pools(),
                    budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                },
            ),
        ] {
            let error = result.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::Damaged, "{}", shukuzo_core::error::report(&error));
            assert!(
                matches!(&error, StoreError::MissingEntry { name } if name == missing),
                "{error:?}"
            );
            let message = shukuzo_core::error::report(&error);
            assert_eq!(message.lines().count(), 1);
            assert_eq!(message, expected);
        }
        assert_eq!(pruning(), before);
    }
}

#[test]
fn store_requires_exclusive_ownership() {
    let root = shukuzo_test_utils::directory::scratch();
    let store = open(root.path()).unwrap();
    let Err(error) = open(root.path()) else { panic!("a second open shared the store") };
    assert!(error.kind() == ErrorKind::Request && matches!(error, StoreError::StoreBusy));
    assert_eq!(
        format!("{error}"),
        "another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI"
    );
    drop(store);
    drop(open(root.path()).unwrap());
}

#[test]
fn store_rejects_invalid_files() {
    let root = shukuzo_test_utils::directory::scratch();
    let file = root.path().join("file");
    fs::write(&file, b"not a directory").unwrap();
    let error = open(&file).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Request);
    assert!(matches!(&error, StoreError::OccupiedPath { path } if *path == file), "{error:?}");
    assert_eq!(
        format!("{error}"),
        format!(
            "{} is taken; a new store needs an absent path or an empty directory",
            file.display()
        )
    );

    let empty = root.path().join("empty");
    fs::create_dir(&empty).unwrap();
    fs::write(empty.join("store.redb"), []).unwrap();
    assert!(
        matches!(open(&empty), Err(error) if error.kind() == ErrorKind::Damaged && matches!(error, StoreError::StoreEmpty))
    );
    assert_eq!(fs::read(empty.join("store.redb")).unwrap(), Vec::<u8>::new());
}

#[test]
fn damaged_redb_page_is_refused() {
    let root = shukuzo_test_utils::directory::scratch();
    let path = root.path().join("store");
    drop(open(&path).unwrap());
    let value = (0..=u8::MAX).collect::<Vec<_>>();
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write
            .open_table(TableDefinition::<&[u8], &[u8]>::new("aux"))
            .unwrap()
            .insert(b"key".as_slice(), value.as_slice())
            .unwrap();
        write.commit().unwrap();
    }
    let mut bytes = fs::read(path.join("store.redb")).unwrap();
    let offsets = bytes
        .windows(value.len())
        .enumerate()
        .filter(|(_, window)| *window == value.as_slice())
        .map(|(offset, _)| offset)
        .collect::<Vec<_>>();
    assert_eq!(offsets.len(), 1);
    bytes[offsets[0]] ^= 1;
    fs::write(path.join("store.redb"), bytes).unwrap();
    drop(open(&path).unwrap());
    assert!(
        matches!(Store::check(&path, 64 << 20, shukuzo_store::sync::testing::observed).err().unwrap(), StoreError::AccessDatabase(source) if matches!(*source, redb::Error::Corrupted(_)) && source.to_string() == "DB corrupted: Primary is corrupted despite 2-phase commit")
    );
}

fn input() -> Value {
    serde_json::from_slice(&shukuzo_test_support::spec::small(&[
        shukuzo_test_support::spec::small_genesis(),
    ]))
    .unwrap()
}

fn chain_of(input: &Value) -> Result<(Request, sp_storage::Storage), StoreError> {
    Request::new(&serde_json::to_vec(input).unwrap(), &executor(), NonZeroU32::new(32), None)
}

fn open_chain(path: &Path, chain: Request) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain,
        Vec::new(),
        Some(shukuzo_store::pruning::Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &RANDOMNESS,
    )
}

fn open_input(path: &Path, input: &Value) -> Result<Arc<Store>, StoreError> {
    open_chain(path, chain_of(input)?.0)
}

fn bootstrap(path: &Path, input: &Value) -> Arc<Store> {
    let (chain, storage) = chain_of(input).unwrap();
    let rows = genesis::rows(storage, chain.code().version().state_version());
    let store = open_chain(path, chain).unwrap();
    let finalized = store
        .authority_set()
        .advance(core::slice::from_ref(store.chain().genesis()), None)
        .unwrap()
        .unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store.bootstrap(rows.map(Ok), &finalized, None).unwrap();
    }
    store
}

#[test]
fn cosmetic_chain_spec_edit_opens() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut original = input();
    original["shukuzo"]["indexAliases"] =
        json!([[["a", "Key"], ["b", "Key"]], [["b", "Key"], ["c", "Key"]]]);
    let store = bootstrap(directory.path(), &original);
    let head = store.head();
    let identity = store.chain().identity(0);
    let document_hash = store.chain().hash();
    drop(store);
    let mut edited = original.clone();
    edited["name"] = json!("renamed chain");
    edited["id"] = json!("other-id");
    edited["bootNodes"] = json!([]);
    edited["protocolId"] = json!("other-protocol");
    edited["forkId"] = json!("network-fork");
    edited["properties"] = json!({"ss58Format": 0, "tokenSymbol": "UNIT", "tokenDecimals": 12});
    edited["chainType"] = json!("Live");
    edited["telemetryEndpoints"] =
        json!([["/dns/telemetry.example/tcp/443/x-parity-wss/%2Fsubmit%2F", 0]]);
    edited["shukuzo"]["indexAliases"] = json!([[["c", "Key"], ["a", "Key"], ["b", "Key"]]]);
    let store = open_input(directory.path(), &edited).unwrap();
    assert_eq!(store.head(), head);
    assert_eq!(store.chain().identity(0), identity);
    assert_ne!(store.chain().hash(), document_hash);
    assert_eq!(store.chain().name(), "renamed chain");
    drop(store);
    let pretty = serde_json::to_vec_pretty(&edited).unwrap();
    let (chain, _) = Request::new(&pretty, &executor(), NonZeroU32::new(32), None).unwrap();
    assert_eq!(chain.identity(0), identity);
    drop(open_input(directory.path(), &original).unwrap());
}

/// A changed code substitute refuses at any head, naming `codeSubstitutes`, even one starting
/// above the head: every substitute the store records is compared, not only those it has used.
#[test]
fn changed_code_substitute_refuses_at_any_head() {
    let directory = shukuzo_test_utils::directory::scratch();
    let original = input();
    drop(bootstrap(directory.path(), &original));
    let substitute = format!(
        "0x{}",
        hex::encode(shukuzo_test_support::runtime::metadata_code(
            2,
            1,
            shukuzo_test_support::runtime::empty_metadata()
        ))
    );
    let mut added = original.clone();
    added["codeSubstitutes"] = json!({"100": substitute});
    let mut moved = original.clone();
    moved["codeSubstitutes"] = json!({"200": substitute});
    for changed in [&added, &moved] {
        assert!(matches!(
            open_input(directory.path(), changed),
            Err(StoreError::ChainSpecMismatch { block: 0 })
        ));
    }
    let created = shukuzo_test_utils::directory::scratch();
    drop(bootstrap(created.path(), &added));
    for changed in [&original, &moved] {
        assert!(matches!(
            open_input(created.path(), changed),
            Err(StoreError::ChainSpecMismatch { block: 0 })
        ));
    }
    drop(open_input(created.path(), &added).unwrap());
    drop(open_input(directory.path(), &original).unwrap());
}

/// `forkBlocks` and `badBlocks` bind nothing in the store: they are read from the document at each
/// start, so a changed list opens and the new document's values are in force.
#[test]
fn fork_and_bad_blocks_are_read_from_the_document_at_each_start() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut document = input();
    let (fork, bad) = ((7, H256::repeat_byte(7)), H256::repeat_byte(9));
    document["forkBlocks"] = json!([fork]);
    document["badBlocks"] = json!([bad]);
    let store = bootstrap(directory.path(), &document);
    assert_eq!(store.chain().fork_blocks(), &Some(vec![fork]));
    assert_eq!(store.chain().bad_blocks(), &Some([bad].into()));
    drop(store);
    let (fork, bad) = ((8, H256::repeat_byte(8)), H256::repeat_byte(10));
    document["forkBlocks"] = json!([fork]);
    document["badBlocks"] = json!([bad]);
    let store = open_input(directory.path(), &document).unwrap();
    assert_eq!(store.chain().fork_blocks(), &Some(vec![fork]));
    assert_eq!(store.chain().bad_blocks(), &Some([bad].into()));
    drop(store);
    let object = document.as_object_mut().unwrap();
    let _ = object.remove("forkBlocks");
    let _ = object.remove("badBlocks");
    let store = open_input(directory.path(), &document).unwrap();
    assert_eq!(store.chain().fork_blocks(), &None);
    assert_eq!(store.chain().bad_blocks(), &None);
}

#[test]
fn hard_fork_above_head_adopted_at_open() {
    let directory = shukuzo_test_utils::directory::scratch();
    let original = input();
    let store = bootstrap(directory.path(), &original);
    let mut next: Header = store.chain().genesis().clone();
    next.number = 1;
    next.parent_hash = store.chain().genesis().hash();
    let identity = store.chain().identity(0);
    let previous_provenance = store.chain().hard_forks();
    drop(store);
    let mut edited = original.clone();
    edited["shukuzo"]["hardForks"].as_array_mut().unwrap().push(json!({
        "setId": 7, "block": [next.hash(), 1],
        "authorities": [[ed25519::Public::from_raw([9; 32]), 1]], "lastFinalized": null
    }));
    let store = open_input(directory.path(), &edited).unwrap();
    assert_eq!(store.head().unwrap().0, 0);
    assert_eq!(store.chain().identity(0), identity);
    assert_ne!(store.chain().hard_forks(), previous_provenance);
    let mut authorities = store.authority_set();
    let finalized = authorities.advance(core::slice::from_ref(&next), None).unwrap().unwrap();
    assert_eq!(authorities.set_id(), 7);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(0..=0)))
    }
    .unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: Unfinalized::new(
                        next.clone(),
                        Vec::new(),
                        Vec::new(),
                        StateVersion::V1,
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
            .unwrap();
    }
    let identity = store.chain().identity(1);
    drop(store);
    let store = open_input(directory.path(), &edited).unwrap();
    assert_eq!(store.head(), Some((1, next.hash())));
    assert_eq!(store.authority_set().set_id(), 7);
    assert_eq!(store.chain().identity(1), identity);
    drop(store);
    let mut changed_used = edited.clone();
    changed_used["shukuzo"]["hardForks"][1]["authorities"][0][1] = json!(2);
    assert!(matches!(
        open_input(directory.path(), &changed_used),
        Err(StoreError::ChainSpecMismatch { block: 1 })
    ));
    assert_eq!(open_input(directory.path(), &original).unwrap_err().kind(), ErrorKind::Request);
    drop(open_input(directory.path(), &edited).unwrap());

    let empty = shukuzo_test_utils::directory::scratch();
    let mut initial = original.clone();
    initial["shukuzo"]["hardForks"][0]["block"][1] = json!(10);
    drop(open_input(empty.path(), &initial).unwrap());
    initial["shukuzo"]["hardForks"][0]["setId"] = json!(99);
    let store = open_input(empty.path(), &initial).unwrap();
    assert!(store.head().is_none());
    assert!(store.authority_set().head().is_none());
    assert_eq!(store.authority_set().set_id(), 99);
}

#[test]
fn substitute_change_refused_at_open() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut original = input();
    original["codeSubstitutes"] = json!({"2": original["genesis"]["raw"]["top"]["0x3a636f6465"]});
    drop(bootstrap(directory.path(), &original));
    for substitutes in [json!({}), json!({"3": original["codeSubstitutes"]["2"]})] {
        let mut edited = original.clone();
        edited["codeSubstitutes"] = substitutes;
        assert!(matches!(
            open_input(directory.path(), &edited),
            Err(StoreError::ChainSpecMismatch { block: 0 })
        ));
    }
    let mut changed_blob = original.clone();
    let mut code =
        hex::decode(original["codeSubstitutes"]["2"].as_str().unwrap().trim_start_matches("0x"))
            .unwrap();
    code.extend_from_slice(&[0, 3, 2, b'x', b'x']);
    changed_blob["codeSubstitutes"]["2"] = json!(format!("0x{}", hex::encode(code)));
    assert!(matches!(
        open_input(directory.path(), &changed_blob),
        Err(StoreError::ChainSpecMismatch { block: 0 })
    ));
    drop(open_input(directory.path(), &original).unwrap());
}

#[test]
fn interpretation_changes_refused_before_recovery() {
    let directory = shukuzo_test_utils::directory::scratch();
    let original = input();
    let store = bootstrap(directory.path(), &original);
    let mut genesis = store.chain().genesis().clone();
    let stored_genesis = genesis.hash();
    drop(store);
    let pending = directory.path().join("pending");
    fs::create_dir(&pending).unwrap();
    fs::write(pending.join("sentinel"), b"pending bytes").unwrap();
    let orphan = directory.path().join("a".repeat(64));
    fs::write(&orphan, b"unreferenced bytes").unwrap();
    let mut edits = Vec::new();
    for field in ["timestamp", "indexAliases"] {
        let mut edited = original.clone();
        edited["shukuzo"][field] = match field {
            "timestamp" => json!([H256::repeat_byte(3), scale_info::TypeDefPrimitive::U64]),
            _ => json!([[["a", "Key"], ["b", "Key"]]]),
        };
        edits.push(edited);
    }
    let mut changed = original.clone();
    changed["genesis"]["raw"]["top"]["0x61"] = json!("0x6368616e676564");
    let top = changed["genesis"]["raw"]["top"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| {
            (
                hex::decode(key.trim_start_matches("0x")).unwrap(),
                hex::decode(value.as_str().unwrap().trim_start_matches("0x")).unwrap(),
            )
        })
        .collect();
    genesis.state_root = BlakeTwo256::trie_root(top, StateVersion::V1);
    changed["shukuzo"]["hardForks"][0]["block"][0] = json!(genesis.hash());
    edits.push(changed);
    let genesis_edit = edits.len() - 1;
    for (index, edited) in edits.into_iter().enumerate() {
        let error = open_input(directory.path(), &edited).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Request);
        if index == genesis_edit {
            assert!(
                matches!(error, StoreError::ChainMismatch { genesis } if genesis == stored_genesis),
                "{error:?}"
            );
        } else {
            assert!(matches!(error, StoreError::ChainSpecMismatch { block: 0 }), "{error:?}");
        }
        assert_eq!(fs::read(pending.join("sentinel")).unwrap(), b"pending bytes");
        assert_eq!(fs::read(&orphan).unwrap(), b"unreferenced bytes");
    }
    let store = open_input(directory.path(), &original).unwrap();
    assert_eq!(store.head().unwrap().0, 0);
    assert!(!pending.exists());
    assert!(!orphan.exists());

    let empty = shukuzo_test_utils::directory::scratch();
    let mut future = original.clone();
    future["shukuzo"]["hardForks"][0]["block"][1] = json!(10);
    let store = open_input(empty.path(), &future).unwrap();
    let identity = store.chain().identity(0);
    let stored_genesis = store.chain().genesis().hash();
    drop(store);
    future["genesis"]["raw"]["top"]["0x61"] = json!("0x6368616e676564");
    let (changed, _) =
        Request::new(&serde_json::to_vec(&future).unwrap(), &executor(), NonZeroU32::new(32), None)
            .unwrap();
    assert_ne!(changed.identity(0).0, identity.0);
    assert_eq!(changed.identity(0).1, identity.1);
    assert!(
        matches!(open_input(empty.path(), &future), Err(StoreError::ChainMismatch { genesis }) if genesis == stored_genesis)
    );
}

/// A state and a closing pool of their own for one store, so no other test's work runs on
/// their threads.
pub(crate) fn pools() -> shukuzo_store::Pools {
    let pool = || Arc::new(ThreadPoolBuilder::new().num_threads(2).build().unwrap());
    shukuzo_store::Pools {
        state: pool(),
        closing: pool(),
        effects: shukuzo_store::sync::testing::observed,
    }
}

fn store_image(path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut image = Vec::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let name = PathBuf::from(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            image.extend(
                store_image(&entry.path())
                    .into_iter()
                    .map(|(child, bytes)| (name.join(child), bytes)),
            );
        } else {
            image.push((name, fs::read(entry.path()).unwrap()));
        }
    }
    image.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    image
}

#[test]
fn admission_refuses_an_older_store_with_a_positive_pruning_floor() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path();
    let input = input();
    let store = bootstrap(path, &input);
    store.close_all().unwrap();
    drop(store);
    {
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let mut metadata = write.open_table(METADATA).unwrap();
        let _ = metadata.insert(0, 2).unwrap();
        let _ = metadata.insert(15, 1).unwrap();
        drop(metadata);
        write.commit().unwrap();
    }
    let pending = path.join("pending");
    fs::create_dir_all(&pending).unwrap();
    fs::write(pending.join("untouched"), b"unchanged").unwrap();
    let before = store_image(path);
    let opened = open_input(path, &input);
    assert!(matches!(
        opened,
        Err(StoreError::UnsupportedVersion { found: Some(2), opens: shukuzo_store::format::STORE })
    ));
    assert!(store_image(path) == before, "the older store changed before refusal");
}

#[test]
fn a_fresh_store_records_its_format_and_table_inventory() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path();
    drop(bootstrap(path, &input()));
    let main = Database::open(path.join("store.redb")).unwrap();
    let state = Database::open(path.join("state.redb")).unwrap();
    let main = main.begin_read().unwrap();
    let state = state.begin_read().unwrap();
    let metadata = main.open_table(METADATA).unwrap();
    let flat = metadata.get(14).unwrap().unwrap().value();
    assert_eq!(u32::as_bytes(&flat), [1, 0, 0, 0]);
    assert_eq!(metadata.get(0).unwrap().unwrap().value(), 6);
    let versions = TableDefinition::<u8, u32>::new("state_metadata");
    assert_eq!(state.open_table(versions).unwrap().get(0).unwrap().unwrap().value(), 3);
    let identity = TableDefinition::<(), [u8; 32]>::new("store_identity");
    assert_eq!(
        main.open_table(identity).unwrap().get(()).unwrap().unwrap().value(),
        state.open_table(identity).unwrap().get(()).unwrap().unwrap().value(),
    );
    let tables = |read: &redb::ReadTransaction| {
        let mut names: Vec<_> =
            read.list_tables().unwrap().map(|table| table.name().to_owned()).collect();
        names.sort_unstable();
        names
    };
    assert_eq!(
        tables(&main),
        [
            "authority_set_changes",
            "aux",
            "best",
            "blocks",
            "bodies",
            "catalogue_revision",
            "chain",
            "changes",
            "code/1",
            "declarations/1",
            "displaced",
            "drained",
            "ethereum/3",
            "executed",
            "files",
            "finalized_authority_set",
            "grandpa_signals",
            "heappages/1",
            "import_order",
            "key_lookup",
            "leaves",
            "metadata",
            "pending",
            "pruning",
            "replay_files",
            "resume",
            "runtime-metadata/1",
            "runtimes/2",
            "store_identity",
        ]
    );
    assert_eq!(
        tables(&state),
        [
            "applied",
            "child_graves",
            "child_head",
            "child_values",
            "graves",
            "head",
            "live_counts",
            "state_metadata",
            "store_identity",
            "values"
        ]
    );
}

#[test]
fn admission_preserves_a_populated_store_missing_its_chain_database() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path();
    let original = input();
    let store = bootstrap(path, &original);
    store.close_all().unwrap();
    drop(store);
    fs::remove_file(path.join("store.redb")).unwrap();
    let pending = path.join("pending");
    fs::create_dir_all(&pending).unwrap();
    fs::write(pending.join("entry"), b"untouched").unwrap();
    let before = store_image(path);

    let reopened = open_input(path, &original);
    assert!(store_image(path) == before, "the incomplete directory changed");
    assert!(
        matches!(&reopened, Err(StoreError::MissingEntry { name }) if name.ends_with("store.redb")),
        "{:?}",
        reopened.as_ref().err()
    );
}

fn newer_store(path: &Path, dirty: bool) {
    drop(open(path).unwrap());
    let main = path.join("store.redb");
    {
        let database = Database::open(&main).unwrap();
        let write = database.begin_write().unwrap();
        let _ = write.open_table(METADATA).unwrap().insert(0, 99).unwrap();
        write.commit().unwrap();
    }
    if dirty {
        // The redb 3 header's byte after its magic carries the recovery-required flag.
        let mut original = fs::read(&main).unwrap();
        original[9] |= 2;
        fs::write(&main, original).unwrap();
    }
}

#[test]
fn admission_identifies_a_newer_store_before_open_repairs_it() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path();
    newer_store(path, true);
    let before = store_image(path);
    let opened = open(path);
    assert!(matches!(
        opened,
        Err(StoreError::UnsupportedVersion {
            found: Some(99),
            opens: shukuzo_store::format::STORE
        })
    ));
    assert!(store_image(path) == before, "ordinary open changed the refused store");
}

#[test]
fn admission_identifies_a_newer_store_before_check_repairs_it() {
    for dirty in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        newer_store(path, dirty);
        let before = store_image(path);
        let checked = Store::check(path, 64 << 20, shukuzo_store::sync::testing::observed);
        assert!(
            matches!(
                checked,
                Err(StoreError::UnsupportedVersion {
                    found: Some(99),
                    opens: shukuzo_store::format::STORE
                })
            ),
            "{checked:?}, dirty = {dirty}"
        );
        assert!(store_image(path) == before, "integrity check changed the refused store");
    }
}

#[test]
fn check_store_accepts_an_interrupted_supported_store() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path();
    drop(open(path).unwrap());
    let main = path.join("store.redb");
    let mut interrupted = fs::read(&main).unwrap();
    interrupted[9] |= 2;
    fs::write(&main, &interrupted).unwrap();

    let check = || Store::check(path, 64 << 20, shukuzo_store::sync::testing::observed);
    assert!(matches!(check().unwrap(), Checked { intact: true, damaged } if damaged.is_empty()));
    assert!(matches!(check().unwrap(), Checked { intact: true, damaged } if damaged.is_empty()));
    drop(open(path).unwrap());
}

#[test]
fn check_store_is_exclusive_and_never_creates() {
    let root = shukuzo_test_utils::directory::scratch();
    let path = root.path().join("store");
    let absent = Store::check(&path, 64 << 20, shukuzo_store::sync::testing::observed).unwrap_err();
    assert_eq!(absent.kind(), ErrorKind::Request);
    assert!(
        matches!(&absent, StoreError::MissingStore { path: refused } if *refused == path),
        "{absent:?}"
    );
    assert_eq!(
        format!("{absent}"),
        format!(
            "no store at {}; pass the --base-path and --chain the node runs with",
            path.display()
        )
    );
    assert!(!path.exists());
    let store = open(&path).unwrap();
    let busy = Store::check(&path, 64 << 20, shukuzo_store::sync::testing::observed).unwrap_err();
    assert!(matches!(busy, StoreError::StoreBusy), "{busy:?}");
    assert_eq!(
        format!("{busy}"),
        "another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI"
    );
    drop(store);
    assert!(matches!(
        Store::check(&path, 64 << 20, shukuzo_store::sync::testing::observed).unwrap(),
        Checked { intact: true, damaged } if damaged.is_empty()
    ));
}

#[test]
fn check_store_refuses_an_empty_database() {
    let root = shukuzo_test_utils::directory::scratch();
    fs::write(root.path().join("store.redb"), []).unwrap();
    let empty =
        Store::check(root.path(), 64 << 20, shukuzo_store::sync::testing::observed).unwrap_err();
    assert_eq!(empty.kind(), ErrorKind::Damaged);
    assert!(matches!(empty, StoreError::StoreEmpty), "{empty:?}");
    assert_eq!(fs::read(root.path().join("store.redb")).unwrap(), Vec::<u8>::new());
}

#[test]
fn check_store_refuses_damage_and_empty_files_in_both_databases() {
    // reason: each database holds only the tables its format declares, so the value goes in a
    // declared table of each: the chain database's auxiliary rows and the state's long values.
    const AUX: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("aux");
    const VALUES: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("values");
    let value = (0..64_u8).collect::<Vec<_>>();
    for damaged in ["store.redb", "state.redb"] {
        let directory = shukuzo_test_utils::directory::scratch();
        drop(open(directory.path()).unwrap());
        for name in ["store.redb", "state.redb"] {
            let db = Database::open(directory.path().join(name)).unwrap();
            let mut write = db.begin_write().unwrap();
            write.set_two_phase_commit(true);
            if name == "store.redb" {
                let _ = write
                    .open_table(AUX)
                    .unwrap()
                    .insert(b"key".as_slice(), value.as_slice())
                    .unwrap();
            } else {
                let _ = write
                    .open_table(VALUES)
                    .unwrap()
                    .insert(b"key".as_slice(), value.as_slice())
                    .unwrap();
            }
            write.commit().unwrap();
        }
        assert!(matches!(
            Store::check(directory.path(), 1 << 20, shukuzo_store::sync::testing::observed)
                .unwrap(),
            Checked { intact: true, damaged } if damaged.is_empty()
        ));
        let path = directory.path().join(damaged);
        let original = fs::read(&path).unwrap();
        let offsets = original
            .windows(value.len())
            .enumerate()
            .filter_map(|(at, bytes)| if bytes == value { Some(at) } else { None })
            .collect::<Vec<_>>();
        let [offset] = offsets.as_slice() else {
            panic!("the database stores one copy of the value: {offsets:?}")
        };
        let mut corrupted = original.clone();
        corrupted[*offset] ^= 1;
        fs::write(&path, &corrupted).unwrap();
        let error = Store::check(directory.path(), 1 << 20, shukuzo_store::sync::testing::observed)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Backend);
        assert!(
            matches!(&error, StoreError::AccessDatabase(source) if matches!(**source, redb::Error::Corrupted(_)) && source.to_string() == "DB corrupted: Primary is corrupted despite 2-phase commit"),
            "{error:?}"
        );
        assert_eq!(
            &fs::read(&path).unwrap()[*offset..*offset + value.len()],
            &corrupted[*offset..*offset + value.len()],
        );
        fs::write(&path, original).unwrap();
        assert!(matches!(
            Store::check(directory.path(), 1 << 20, shukuzo_store::sync::testing::observed)
                .unwrap(),
            Checked { intact: true, damaged } if damaged.is_empty()
        ));
        fs::write(&path, []).unwrap();
        let error = Store::check(directory.path(), 1 << 20, shukuzo_store::sync::testing::observed)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Damaged);
        assert!(matches!(error, StoreError::StoreEmpty), "{error:?}");
        assert_eq!(fs::read(&path).unwrap(), Vec::<u8>::new());
        for healthy in ["store.redb", "state.redb"].into_iter().filter(|name| *name != damaged) {
            let db = Database::open(directory.path().join(healthy)).unwrap();
            let read = db.begin_read().unwrap();
            if healthy == "store.redb" {
                let table = read.open_table(AUX).unwrap();
                assert_eq!(table.get(b"key".as_slice()).unwrap().unwrap().value(), value);
            } else {
                let table = read.open_table(VALUES).unwrap();
                assert_eq!(table.get(b"key".as_slice()).unwrap().unwrap().value(), value);
            }
        }
    }
}
