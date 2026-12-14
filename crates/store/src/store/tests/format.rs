use std::path::Path;

use redb::ReadableDatabase as _;
use sc_client_api::backend::NewBlockState;
use sp_blockchain::HeaderBackend as _;

use crate::store::backend::tests::{self, Signed};
use crate::store::{self, view};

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
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let version = read.open_table(store::METADATA).unwrap().get(0).unwrap().map(|row| row.value());
    let resume = read.open_table(store::RESUME).unwrap();
    let head = |key| resume.get(key).unwrap().map(|row| row.value());
    (version, head(store::COMMITTED), head(store::FINALIZED))
}

/// The chain row the chain database at `path` keeps.
fn chain_row(path: &Path) -> Vec<u8> {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    read.open_table(store::CHAIN).unwrap().get(0).unwrap().unwrap().value().to_vec()
}

/// Rewrites the closed chain database at `path` as `version` records the same store.
fn downgrade(path: &Path, version: u32) {
    let db = redb::Database::open(path.join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write.open_table(store::METADATA).unwrap().insert(0, version).unwrap();
    if version < crate::format::SLOTS {
        crate::testing::of_earlier_inputs(&write, &[]);
        let _ = write.open_table(store::METADATA).unwrap().insert(16, 3).unwrap();
        std::fs::remove_file(path.join("block-times")).unwrap();
    } else {
        store::testing::earlier_runtimes(&write);
    }
    write.commit().unwrap();
}

/// Captures the chain database at `path` just before the upgrade commits.
fn killed(path: &Path) {
    let file = path.join("store.redb");
    let image = path.join("killed");
    {
        let db = redb::Builder::new().set_cache_size(1 << 16).open(&file).unwrap();
        let upgrade = store::upgraded(&db).unwrap();
        let _ = std::fs::copy(&file, &image).unwrap();
        drop(upgrade);
    }
    std::fs::rename(&image, &file).unwrap();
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

/// An earlier chain database opens at the current version with one logged line. Its upgrade
/// leaves the state database as it is.
#[test]
fn an_earlier_store_opens_upgraded() {
    for version in crate::format::STORE_UPGRADED..crate::format::STORE {
        let mut chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        written(&mut chain, directory.path());
        let (_, committed, finalized) = recorded(directory.path());
        assert!(committed.is_some());
        assert_eq!(finalized, committed);
        let current = (Some(crate::format::STORE), committed, committed);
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
        assert_eq!(recorded(directory.path()), (Some(version), committed, committed));
        let state = std::fs::read(directory.path().join(view::FILE)).unwrap();
        {
            let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
            // reason: the store's upgrade keeps its chain inputs in the same transaction.
            let upgrade = store::upgraded(&db).unwrap();
            let _ = upgrade.open_table(store::CHAIN).unwrap().insert(0, row.as_slice()).unwrap();
            upgrade.commit().unwrap();
        }
        assert!(
            std::fs::read(directory.path().join(view::FILE)).unwrap() == state,
            "the chain database's upgrade changed the state database"
        );
        assert_eq!(recorded(directory.path()), current);
        std::fs::write(&slots, &fresh).unwrap();
        downgrade(directory.path(), version);
        let (store, lines) = store::tests::logged(|| {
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
        let (_, committed, _) = recorded(directory.path());
        downgrade(directory.path(), version);
        killed(directory.path());
        if version < crate::format::SLOTS {
            std::fs::write(directory.path().join("block-times"), [0; 13]).unwrap();
        }
        assert_eq!(recorded(directory.path()), (Some(version), committed, committed));
        drop(chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default()));
        assert_eq!(recorded(directory.path()), (Some(crate::format::STORE), committed, committed));
    }
}
