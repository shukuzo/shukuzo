//! SDK archive databases, written by the SDK's own backend as an archive node writes them.
use crate::slice::Slice;
use crate::spec::Header;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_state_machine::Backend as _;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
use sp_storage::{ChildInfo, StateVersion};
use std::path::Path;

/// Writes `slice` into an SDK `ParityDB` database at `path` through the SDK's own backend, as an
/// archive node keeps it: `genesis` without state, the slice's first block with its whole state and
/// justification, and each later block with its body, justification and the trie nodes its
/// changes write, every block finalized. Each state root the SDK computes equals its header's.
pub fn write(path: &Path, slice: &Slice, genesis: &Header, version: StateVersion) {
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
    let database = sc_client_db::Backend::<crate::spec::Block>::new(
        sc_client_db::DatabaseSettings {
            trie_cache_maximum_size: None,
            state_pruning: Some(sc_client_db::PruningMode::ArchiveAll),
            source: sc_client_db::DatabaseSource::ParityDb { path: path.to_owned() },
            blocks_pruning: sc_client_db::BlocksPruning::KeepAll,
            metrics_registry: None,
        },
        0,
    )
    .unwrap();
    let justifications = |justification: Option<&Vec<u8>>| {
        justification.map(|justification| {
            sp_runtime::Justifications::from((GRANDPA_ENGINE_ID, justification.clone()))
        })
    };
    let mut operation = database.begin_operation().unwrap();
    operation
        .set_block_data(genesis.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    database.commit_operation(operation).unwrap();
    let (first, proof) = &slice.first;
    // reason: the SDK derives each child root in the main trie from the child trie's pairs.
    let top = |key: &Vec<u8>| !key.starts_with(DEFAULT_CHILD_STORAGE_KEY_PREFIX);
    let storage = sp_storage::Storage {
        top: slice.state[&None]
            .iter()
            .filter(|(key, _)| top(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        children_default: slice
            .state
            .iter()
            .filter_map(|(child, trie)| {
                let child = child.as_ref()?;
                Some((
                    child.clone(),
                    sp_storage::StorageChild {
                        data: trie.clone(),
                        child_info: ChildInfo::new_default(child),
                    },
                ))
            })
            .collect(),
    };
    let mut operation = database.begin_operation().unwrap();
    assert_eq!(operation.reset_storage(storage, version).unwrap(), first.state_root);
    operation
        .set_block_data(
            first.clone(),
            None,
            None,
            justifications(Some(proof)),
            NewBlockState::Final,
        )
        .unwrap();
    database.commit_operation(operation).unwrap();
    for (block, changes) in slice.blocks.iter().zip(&slice.changes) {
        let mut operation = database.begin_operation().unwrap();
        database.begin_state_operation(&mut operation, block.header.parent_hash).unwrap();
        let children: Vec<_> = changes
            .iter()
            .filter_map(|(child, rows)| Some((ChildInfo::new_default(child.as_ref()?), rows)))
            .collect();
        let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
            changes
                .get(&None)
                .into_iter()
                .flatten()
                .filter(|(key, _)| top(key))
                .map(|(key, value)| (key.as_slice(), value.as_deref())),
            children.iter().map(|(child, rows)| {
                (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
            }),
            version,
        );
        assert_eq!(root, block.header.state_root, "block {}", block.header.number);
        operation.update_db_storage(transaction).unwrap();
        operation
            .set_block_data(
                block.header.clone(),
                Some(block.body.clone()),
                None,
                justifications(block.justification.as_ref()),
                NewBlockState::Final,
            )
            .unwrap();
        database.commit_operation(operation).unwrap();
    }
}
