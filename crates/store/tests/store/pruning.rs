use core::num::NonZeroU32;
use std::collections::BTreeMap;

use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::Entry;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{ErrorKind, Store, StoreError};

use crate::support::chain::chain;

#[test]
fn a_stored_entry_selection_is_refused_before_recovery() {
    let directory = shukuzo_test_utils::directory::scratch();
    drop(crate::open(directory.path()).unwrap());
    let selection = BTreeMap::from([(
        Entry::Main(Entry::of(b"selected").into_owned()),
        "Storage.Item".to_owned(),
    )]);
    let bytes = (Some(selection), None::<NonZeroU32>).encode();
    let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_table(redb::TableDefinition::<u8, &[u8]>::new("pruning"))
        .unwrap()
        .insert(0, bytes.as_slice())
        .unwrap();
    write.commit().unwrap();
    drop(db);
    let pending = directory.path().join("pending").join("selected-history");
    std::fs::create_dir_all(pending.parent().unwrap()).unwrap();
    std::fs::write(&pending, b"keep").unwrap();
    let error = crate::open(directory.path()).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Damaged);
    assert!(matches!(error, StoreError::UnsupportedPruning), "{error:?}");
    assert_eq!(
        error.to_string(),
        "the store's pruning record is not one this binary reads; keep it and sync into a new base path"
    );
    assert_eq!(std::fs::read(&pending).unwrap(), b"keep");
}

#[test]
fn pruning_is_a_store_fact() {
    let open = |path: &std::path::Path, pruning: Option<Pruning>| {
        Store::open(
            path,
            chain(&[shukuzo_test_support::spec::small_genesis()]),
            pruning,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
    };
    // reason: redb rewrites its own header on every writable open; store data is the table contents.
    let files = |path: &std::path::Path| {
        let mut files =
            std::fs::read_dir(path).unwrap().map(|entry| entry.unwrap().path()).collect::<Vec<_>>();
        files.sort();
        files
    };
    for blocks in [None, Some(NonZeroU32::new(100).unwrap())] {
        let directory = shukuzo_test_utils::directory::scratch();
        let pruning = Pruning { states: blocks, blocks };
        drop(open(directory.path(), Some(pruning.clone())).unwrap());
        let store = open(directory.path(), None).unwrap();
        assert_eq!(store.pruning(), &pruning);
        drop(store);
        drop(open(directory.path(), Some(pruning.clone())).unwrap());
        let before = files(directory.path());
        let other = Pruning {
            states: blocks.xor(NonZeroU32::new(100)),
            blocks: blocks.xor(NonZeroU32::new(100)),
        };
        let Err(error) = open(directory.path(), Some(other)) else {
            panic!("an archive and a window became each other")
        };
        assert!(
            matches!(&error, StoreError::PruningMismatch { stored } if *stored == blocks)
                && error.kind() == ErrorKind::Request,
            "{error}"
        );
        assert_eq!(files(directory.path()), before);
        assert_eq!(open(directory.path(), None).unwrap().pruning(), &pruning);
    }
}

/// A pruning refusal names the stored and requested pruning as their flags spell them.
#[test]
fn pruning_refusal_names_flags() {
    let open = |path: &std::path::Path, pruning: Option<Pruning>| {
        Store::open(
            path,
            chain(&[shukuzo_test_support::spec::small_genesis()]),
            pruning,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::RANDOMNESS,
        )
    };
    let directory = shukuzo_test_utils::directory::scratch();
    drop(
        open(
            directory.path(),
            Some(Pruning { states: NonZeroU32::new(100), blocks: NonZeroU32::new(100) }),
        )
        .unwrap(),
    );
    let Err(error) = open(directory.path(), Some(Pruning { states: None, blocks: None })) else {
        panic!("a differing pruning opened the store")
    };
    assert_eq!(error.kind(), ErrorKind::Request);
    assert_eq!(
        error.to_string(),
        "store keeps the states of the last 100 blocks; omit --state-pruning or give it a number of blocks"
    );
    let archive = shukuzo_test_utils::directory::scratch();
    drop(open(archive.path(), Some(Pruning { states: None, blocks: None })).unwrap());
    let Err(error) = open(
        archive.path(),
        Some(Pruning { states: NonZeroU32::new(100), blocks: NonZeroU32::new(100) }),
    ) else {
        panic!("a window opened a store keeping every state")
    };
    assert_eq!(
        error.to_string(),
        "store keeps every state; omit --state-pruning or give --state-pruning archive-canonical"
    );
}
