use std::fs;
use std::path::Path;
use std::sync::Arc;

use redb::{Database, ReadableDatabase as _, TableDefinition};
use sc_client_api::backend::NewBlockState;
use sp_blockchain::HeaderBackend as _;

use crate::pruning::Pruning;
use crate::store::backend::tests::{self, Signed};
use crate::store::{self, block_times, view};
use crate::{Budgets, Resources, Store, StoreError};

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
/// refuses every version other than the current one, any undeclared table, and any earlier
/// layout without a `version` table, leaving the store untouched.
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
    for version in [0_u32, 2, 11] {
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

    // Restoring `version[()] = 1` and adding stray `runtime-metadata/1` is refused as unexpected.
    {
        let db = Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(store::VERSION).unwrap().insert((), crate::format::STORE).unwrap();
        let stray: TableDefinition<'_, ([u8; 32], [u8; 32]), ()> =
            TableDefinition::new("runtime-metadata/1");
        let _ = write.open_table(stray).unwrap();
        write.commit().unwrap();
    }
    let stray = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(stray, Err(StoreError::UnexpectedEntry { ref name }) if name == "runtime-metadata/1"),
        "{stray:?}"
    );

    // An unconverted version-11 layout (no `version` table, `metadata[0] = 11`, `state_metadata[0] = 3`)
    // is refused by both writable open and reader without modifying disk.
    {
        let db = Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        assert!(write.delete_table(store::VERSION).unwrap());
        let _ = write.open_table(store::METADATA).unwrap().insert(0, 11).unwrap();
        write.commit().unwrap();
    }
    {
        let db = Database::open(directory.path().join(view::FILE)).unwrap();
        let write = db.begin_write().unwrap();
        assert!(write.delete_table(store::VERSION).unwrap());
        let state_meta: TableDefinition<'_, u8, u32> = TableDefinition::new("state_metadata");
        let _ = write.open_table(state_meta).unwrap().insert(0, 3).unwrap();
        write.commit().unwrap();
    }
    let before = store::tests::tree(directory.path());
    let writer_err = open_default(directory.path(), &chain);
    assert!(
        matches!(writer_err, Err(StoreError::MissingEntry { ref name }) if name == "version"),
        "{writer_err:?}"
    );
    let reader_err = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(reader_err, Err(StoreError::MissingEntry { ref name }) if name == "version"),
        "{reader_err:?}"
    );
    assert_eq!(store::tests::tree(directory.path()), before);
}
