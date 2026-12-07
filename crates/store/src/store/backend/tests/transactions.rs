//! The redb read transactions and table opens of each block and state read at each read tier: a
//! read uses its publication's read transaction, which the commit began, and the tables that
//! publication opened for an earlier read, so a read begins no transaction and a repeated read
//! opens no table.

use crate::Store;
use crate::state::{BlockTrie, FlatStorage};
use crate::store::backend::{BlockImportOperation, Reset, Submission};
use sc_client_api::backend::{Backend, BlockImportOperation as _, NewBlockState, TrieCacheContext};
use shukuzo_core::block::Header;
use sp_blockchain::HeaderBackend;
use sp_core::H256;
use sp_state_machine::{Backend as _, InMemoryBackend, IterArgs};
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, ChildrenMap, StateVersion, Storage, StorageChild, StorageMap};
use std::collections::BTreeMap;

/// The State of block `hash`.
fn state_of(store: &Store, hash: &H256) -> BlockTrie<FlatStorage> {
    Backend::state_at(store, *hash, TrieCacheContext::Untrusted).unwrap()
}

/// The redb read transactions `read` began and the tables it opened on this thread.
fn counted<T>(read: impl FnOnce() -> T) -> (T, [usize; 2]) {
    crate::probe::tests::clear(crate::probe::Site::ReadBegun);
    crate::probe::tests::clear(crate::probe::Site::TableOpened);
    let value = read();
    (
        value,
        [
            crate::probe::tests::counted(crate::probe::Site::ReadBegun),
            crate::probe::tests::counted(crate::probe::Site::TableOpened),
        ],
    )
}

/// Each block and state read at `header`, twice: its transactions and table opens the first time
/// and again.
fn reads(store: &Store, header: &Header) -> serde_json::Value {
    let hash = header.hash();
    let held = state_of(store, &hash);
    let operations: [(&str, &dyn Fn()); 7] = [
        ("header", &|| {
            let _ = HeaderBackend::header(store, hash).unwrap().unwrap();
        }),
        ("block_hash", &|| {
            let _ = HeaderBackend::hash(store, header.number).unwrap().unwrap();
        }),
        ("value", &|| {
            let _ = store.value(&hash, b"k").unwrap();
        }),
        ("state_at", &|| {
            let _ = state_of(store, &hash);
        }),
        ("storage", &|| {
            let _ = held.storage(b"k").unwrap();
        }),
        ("query_storage_at", &|| {
            for key in [&b"k"[..], CODE, b"absent"] {
                let _ = held.storage(key).unwrap();
            }
        }),
        ("iteration", &|| {
            assert!(held.keys(IterArgs::default()).unwrap().map(Result::unwrap).count() >= 1);
        }),
    ];
    // reason: a miss in prepared runtime facts begins a transaction and opens a table, so a
    // zero below is a counted path that began none.
    assert_eq!(counted(|| store.prepared(&[0xEE; 32]).unwrap()), (None, [1, 1]));
    assert_eq!(
        counted(|| sc_client_api::backend::AuxStore::get_aux(store, b"absent").unwrap()).1,
        [0, 1]
    );
    let mut counts = serde_json::Map::new();
    for (name, read) in operations {
        let (_, first) = counted(read);
        let (_, again) = counted(read);
        assert_eq!(
            [first[0], again[0], again[1]],
            [0, 0, 0],
            "{name} at block {} begins no read transaction, and again opens no table: \
             first {first:?}, again {again:?}",
            header.number
        );
        let _ =
            counts.insert(String::from(name), serde_json::json!({"first": first, "again": again}));
    }
    serde_json::json!({"block": header.number, "reads": counts})
}

/// The block and state reads at the head's generation, the open range, a closed range and the
/// oldest kept block each open the redb transactions and tables `reads` counts.
#[test]
fn redb_transactions_per_read() {
    let (_directory, chain, store, mut headers) = super::finalized_chain(None, 1);
    // reason: as the node's closing task does, so a block ending a file range finds the range
    // before it closed.
    for index in 2..=50 {
        super::extend(&chain, &store, &mut headers, index);
        crate::store::tests::drain(&store);
        super::settle(&store).unwrap();
    }
    for index in 51..=52 {
        super::extend(&chain, &store, &mut headers, index);
    }
    let published = store.core.published.load_full();
    let drained = published.published.drained();
    let blocks_per_file = store.chain().blocks_per_file();
    let open_range = drained - drained % blocks_per_file;
    let [oldest, closed, open, head] = [0, 21, 41, 52].map(|index| &headers[index]);
    let closed_file = published.published.catalogue.iter().any(|((kind, _), record)| {
        matches!(kind, crate::file::Kind::Storage(crate::file::Storage::Changes(_)))
            && record.record().range.blocks().contains(&closed.number)
    });
    drop(published);
    assert!(
        closed_file
            && closed.number < open_range
            && (open_range..=drained).contains(&open.number)
            && drained < head.number,
        "blocks {}, {}, {} and {} are a closed range's, the open range's and the head's \
         generation's: drained {drained}, open range from {open_range}, closed file {closed_file}",
        oldest.number,
        closed.number,
        open.number,
        head.number
    );
    for header in [head, open, closed, oldest] {
        let _ = reads(&store, header);
    }
}

/// `storage` with its child root's first byte flipped, or with its child tries removed.
fn corrupted(mut storage: Storage, root_key: &[u8], corruption: Corruption) -> Storage {
    match corruption {
        Corruption::Root => storage.top.get_mut(root_key).unwrap()[0] ^= 1,
        Corruption::Children => storage.children_default.clear(),
    }
    storage
}

/// What `corrupted` changes.
#[derive(Clone, Copy)]
enum Corruption {
    /// The child root's first byte is flipped.
    Root,
    /// The child tries are removed.
    Children,
}

#[test]
fn state_import_refuses_conflicting_child_roots_without_replacing_storage() {
    let child_info = ChildInfo::new_default(b"child");
    let root_key = child_info.prefixed_storage_key().into_inner();
    let storage = Storage {
        top: BTreeMap::from([(Vec::from(b"kept"), vec![1; 40])]),
        children_default: ChildrenMap::from([(
            Vec::from(b"child"),
            StorageChild { data: BTreeMap::from([(Vec::from(b"key"), vec![2; 40])]), child_info },
        )]),
    };
    for version in [StateVersion::V0, StateVersion::V1] {
        let expected =
            *InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((storage.clone(), version))
                .root();
        for commit in [None, Some(false), Some(true)] {
            for corruption in [Corruption::Children, Corruption::Root] {
                let mut operation = BlockImportOperation::default();
                assert_eq!(operation.reset_storage(storage.clone(), version).unwrap(), expected);
                let (top, children_default, _) = pending(&operation);
                let canonical = Storage { top, children_default };
                let accepted = match commit {
                    Some(commit) => operation.set_genesis_state(canonical.clone(), commit, version),
                    None => operation.reset_storage(canonical.clone(), version),
                };
                assert_eq!(accepted.unwrap(), expected);
                let before = pending(&operation);
                let malformed = corrupted(canonical, &root_key, corruption);
                let result = match commit {
                    Some(commit) => operation.set_genesis_state(malformed, commit, version),
                    None => operation.reset_storage(malformed, version),
                };
                let error = result.unwrap_err();
                assert!(matches!(error, sp_blockchain::Error::InvalidState), "{error:?}");
                assert_eq!(pending(&operation), before);
            }
        }
    }
}

/// The accepted storage reset `operation` keeps, and its state version.
fn pending(operation: &BlockImportOperation) -> (StorageMap, ChildrenMap, StateVersion) {
    let Some(Reset::Pairs { state: storage, version }) = &operation.storage else {
        panic!("the operation keeps its accepted storage reset")
    };
    (storage.top.clone(), storage.children_default.clone(), *version)
}

#[test]
fn indexed_bodies_are_refused_without_changing_the_pending_block() {
    let header = shukuzo_test_support::history::header(1, H256::zero(), H256::repeat_byte(1));
    let other = shukuzo_test_support::history::child(&header, H256::repeat_byte(2));
    for indexed in [None, Some(Vec::new())] {
        let mut operation: BlockImportOperation = BlockImportOperation::default();
        operation.mark_head(header.hash()).unwrap();
        operation.insert_aux([(Vec::from(b"kept"), Some(vec![7]))]).unwrap();
        for populated in [false, true] {
            if populated {
                operation
                    .set_block_data(
                        header.clone(),
                        Some(Vec::new()),
                        indexed.clone(),
                        None,
                        NewBlockState::Best,
                    )
                    .unwrap();
                assert_eq!(
                    operation.block,
                    Some(Submission {
                        header: header.clone(),
                        body: Some(vec![0]),
                        justifications: None,
                        leaf: NewBlockState::Best,
                    })
                );
            }
            for rejected in [vec![Vec::new()], vec![vec![1]]] {
                let before = (operation.block.clone(), operation.head, operation.aux.clone());
                let error = operation
                    .set_block_data(
                        other.clone(),
                        Some(Vec::new()),
                        Some(rejected),
                        None,
                        NewBlockState::Normal,
                    )
                    .unwrap_err();
                assert!(
                    matches!(
                        &error,
                        sp_blockchain::Error::Backend(message)
                            if *message == format!("{}", crate::StoreError::UnsupportedRequest)
                    ),
                    "{error:?}"
                );
                assert_eq!(
                    (operation.block.clone(), operation.head, operation.aux.clone()),
                    before
                );
            }
        }
    }
}
