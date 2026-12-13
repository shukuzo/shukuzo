use std::path::Path;

use redb::{ReadableDatabase as _, TableHandle as _};
use sc_client_api::backend::NewBlockState;
use sp_blockchain::HeaderBackend as _;

use crate::store::backend::tests::{Signed, finalize, import};
use crate::store::{COMMITTED, FINALIZED, MERKLE, METADATA, RESUME, view};

/// A store of `chain` at `path` with three finalized blocks, closed.
fn written(chain: &mut Signed, path: &Path) {
    let store = chain.open(path, None);
    for index in 1..=3_u8 {
        let parent = chain.headers[chain.headers.len() - 1].clone();
        let (header, changes) = chain.child(&store, &parent, (b"a", vec![index; 8]), &[]);
        import(&store, &header, changes, Vec::new(), NewBlockState::Best).unwrap();
        finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
        chain.headers.push(header);
    }
}

/// A head as the chain database records it: its number and hash.
type Head = Option<(u32, [u8; 32])>;

/// The chain database's version, its two heads, and whether it holds the Merkle table.
fn recorded(path: &Path) -> (Option<u32>, Head, Head, bool) {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let version = read.open_table(METADATA).unwrap().get(0).unwrap().map(|row| row.value());
    let resume = read.open_table(RESUME).unwrap();
    let head = |key| resume.get(key).unwrap().map(|row| row.value());
    let merkle = read.list_tables().unwrap().any(|table| table.name() == MERKLE.name());
    (version, head(COMMITTED), head(FINALIZED), merkle)
}

/// The chain row the chain database at `path` keeps.
fn chain_row(path: &Path) -> Vec<u8> {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    read.open_table(crate::store::CHAIN).unwrap().get(0).unwrap().unwrap().value().to_vec()
}

/// Rewrites the closed chain database at `path` as `version` records the same store: version 3
/// with one head, each with the Merkle table, and each before version 6 without the declaration
/// history.
fn downgrade(path: &Path, version: u32) {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    if version < crate::format::DECLARED {
        let _ = write.delete_table(crate::code::declared::DECLARATIONS).unwrap();
    }
    if version == crate::format::STORE_UPGRADED {
        let _ = write.open_table(RESUME).unwrap().remove(FINALIZED).unwrap();
    }
    let _ = write.open_table(MERKLE).unwrap().insert(b"a".as_slice(), b"b".as_slice()).unwrap();
    let _ = write.open_table(METADATA).unwrap().insert(0, version).unwrap();
    crate::testing::of_earlier_inputs(&write, &[]);
    let _ = write.open_table(METADATA).unwrap().insert(16, 3).unwrap();
    std::fs::remove_file(path.join("block-times")).unwrap();
    write.commit().unwrap();
}

/// Leaves the chain database at `path` as a process killed during its upgrade from `version`
/// leaves it: the file as the open database, version 3's finalized row the open commits first,
/// and the upgrade's uncommitted transaction have written it.
fn killed(path: &Path, version: u32) {
    let file = path.join("store.redb");
    let image = path.join("killed");
    {
        let db = redb::Builder::new().set_cache_size(1 << 16).open(&file).unwrap();
        if version == crate::format::STORE_UPGRADED {
            crate::store::finalized_recorded(&db).unwrap().commit().unwrap();
        }
        let upgrade = crate::store::upgraded(&db).unwrap();
        let _ = std::fs::copy(&file, &image).unwrap();
        drop(upgrade);
    }
    std::fs::rename(&image, &file).unwrap();
}

/// The finalized head a chain database of `version` records for a store finalized through its
/// committed head `committed`.
fn finalized_at(version: u32, committed: Head) -> Head {
    if version == crate::format::STORE_UPGRADED { None } else { committed }
}

#[test]
fn open_refuses_a_changed_slot_in_the_committed_prefix() {
    let mut chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    written(&mut chain, directory.path());
    let path = directory.path().join("block-times");
    let mut slots = std::fs::read(&path).unwrap();
    slots[8] ^= 1;
    std::fs::write(&path, &slots).unwrap();
    let result = crate::Store::open(
        directory.path(),
        chain.chain(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(matches!(result, Err(crate::StoreError::RecordMismatch)));
    assert_eq!(std::fs::read(&path).unwrap(), slots);
}

/// A version 3 to 8 chain database opens as the current version with one logged line: version
/// 3's finalized head is the head it committed, recorded before the store loads, and the Merkle
/// table versions 3 and 4 kept is deleted. The upgrade writes the chain database alone and leaves
/// the state database as it is.
#[test]
fn an_earlier_store_opens_upgraded() {
    for version in crate::format::STORE_UPGRADED..crate::format::STORE {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        let (_, committed, finalized, merkle) = recorded(directory.path());
        assert!(committed.is_some());
        assert_eq!(finalized, committed);
        assert!(!merkle);
        let current = (Some(crate::format::STORE), committed, committed, false);
        let earlier = finalized_at(version, committed);
        let slots = directory.path().join("block-times");
        let fresh = std::fs::read(&slots).unwrap();
        assert_eq!(
            fresh,
            chain.headers[1..]
                .iter()
                .flat_map(|header| u64::from(header.number).to_le_bytes())
                .collect::<Vec<_>>()
        );
        let row = chain_row(directory.path());
        downgrade(directory.path(), version);
        assert_eq!(recorded(directory.path()), (Some(version), committed, earlier, true));
        let state = std::fs::read(directory.path().join(view::FILE)).unwrap();
        {
            let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
            if version == crate::format::STORE_UPGRADED {
                crate::store::finalized_recorded(&db).unwrap().commit().unwrap();
            }
            // reason: the store's upgrade keeps its chain inputs in the same transaction.
            let upgrade = crate::store::upgraded(&db).unwrap();
            let _ =
                upgrade.open_table(crate::store::CHAIN).unwrap().insert(0, row.as_slice()).unwrap();
            upgrade.commit().unwrap();
        }
        assert!(
            std::fs::read(directory.path().join(view::FILE)).unwrap() == state,
            "the chain database's upgrade changed the state database"
        );
        assert_eq!(recorded(directory.path()), current);
        std::fs::write(&slots, &fresh).unwrap();
        downgrade(directory.path(), version);
        let (store, lines) = crate::store::tests::logged(|| {
            chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default())
        });
        assert_eq!(
            lines,
            [format!(
                "INFO Upgrading chain database version from {version} to {}",
                crate::format::STORE
            )]
        );
        assert_eq!(std::fs::read(&slots).unwrap(), fresh);
        let head = store.head();
        assert_eq!(store.finalized_head(), head);
        let restored = store.authority_set();
        assert!(restored.head().is_some(), "the upgrading open restored no finalized head");
        assert_eq!(store.hash(0).unwrap(), Some(store.info().genesis_hash));
        drop(store);
        assert_eq!(recorded(directory.path()), current);
        assert_eq!(chain_row(directory.path()), row, "the upgrade keeps the chain row's form");
        let reopened = chain
            .reopen_pruned(directory.path(), crate::pruning::Pruning::default())
            .authority_set();
        assert_eq!(restored.head(), reopened.head());
        assert_eq!(restored.set_id(), reopened.set_id());
    }
}

/// An upgrade killed before its commit leaves the earlier version with its finalized head
/// recorded, and the next open upgrades it.
#[test]
fn an_upgrade_killed_before_its_commit_is_finished_by_the_next_open() {
    for version in crate::format::STORE_UPGRADED..crate::format::STORE {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        let (_, committed, _, _) = recorded(directory.path());
        downgrade(directory.path(), version);
        killed(directory.path(), version);
        std::fs::write(directory.path().join("block-times"), [0; 13]).unwrap();
        assert_eq!(recorded(directory.path()), (Some(version), committed, committed, true));
        drop(chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default()));
        assert_eq!(
            recorded(directory.path()),
            (Some(crate::format::STORE), committed, committed, false)
        );
    }
}
