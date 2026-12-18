//! Refusal leaves the import operation unchanged.

use std::collections::BTreeMap;

use sc_client_api::backend::{BlockImportOperation as _, NewBlockState};
use sp_state_machine::InMemoryBackend;
use sp_storage::{ChildInfo, ChildrenMap, StateVersion, Storage, StorageChild, StorageMap};

use crate::store::backend::{BlockImportOperation, Reset, Submission};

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
    let Some(Reset::Pairs(state)) = &operation.storage else {
        panic!("the operation keeps its accepted storage reset")
    };
    let storage = state.pairs();
    (storage.top.clone(), storage.children_default.clone(), state.version())
}

#[test]
fn indexed_bodies_are_refused_without_changing_the_pending_block() {
    let header = shukuzo_test_support::history::header(
        1,
        sp_core::H256::zero(),
        sp_core::H256::repeat_byte(1),
    );
    let other = shukuzo_test_support::history::child(&header, sp_core::H256::repeat_byte(2));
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
