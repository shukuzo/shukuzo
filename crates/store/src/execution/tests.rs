use core::time::Duration;
use shukuzo_core::merkle::StorageBytes;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, mpsc};

use hash_db::HashDB as _;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::backend::{
    AuxStore, Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_test_support::{generated, history, justification, spec};
use sp_blockchain::{CachedHeaderMetadata, HeaderBackend as _, HeaderMetadata as _};
use sp_core::Pair as _;
use sp_core::traits::{CallContext, CodeExecutor as _, RuntimeCode, WrappedRuntimeCode};
use sp_runtime::traits::Hash as _;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, Ext, OverlayedChanges};
use sp_storage::{ChildInfo, StateVersion};

use crate::Store;
use crate::chain::Request;
use crate::code::history::{Family as _, HeapPages};
use crate::execution::Backend;
use crate::file::packed::{Binding, Packed, RegionKey};
use crate::import::Occurrence;
use crate::store::tests::PowerLoss;

pub(crate) fn starting() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, Arc<Backend>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, execution) = starting_at(directory.path());
    (directory, store, execution)
}

pub(crate) fn starting_at(directory: &std::path::Path) -> (Arc<Store>, Arc<Backend>) {
    starting_pruned_at(directory, None)
}

pub(crate) fn starting_pruned_at(
    directory: &std::path::Path,
    blocks: Option<core::num::NonZeroU32>,
) -> (Arc<Store>, Arc<Backend>) {
    let (chain, storage) = Request::new(
        &spec::small(&[spec::small_genesis()]),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let store = Store::open(
        directory,
        chain,
        Vec::new(),
        blocks.map(|blocks| crate::pruning::Pruning { states: Some(blocks), blocks: Some(blocks) }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    if store.head().is_none() {
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(store.chain().genesis()), None)
            .unwrap()
            .unwrap();
        let _ = store
            .bootstrap(
                crate::genesis::rows(storage.clone(), StateVersion::V1).map(Ok),
                &finalized,
                None,
            )
            .unwrap();
    }
    let execution = Backend::genesis(Arc::clone(&store), &storage).unwrap();
    (store, execution)
}

/// Imports a proved warp state and its complete preceding ancestry.
fn import_warp(
    store: &Arc<Store>,
    headers: &[shukuzo_core::block::Header],
    at: usize,
    storage: sp_storage::Storage,
    signer: &sp_consensus_grandpa::AuthorityPair,
) {
    let header = &headers[at];
    store
        .warp(&[crate::finality::WarpSyncFragment {
            header: header.clone(),
            justification: justification::justification(
                header,
                core::slice::from_ref(signer),
                1,
                0,
            ),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = crate::testing::record_ancestry(
        store,
        headers[..at].iter().rev().cloned().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
}

/// An execution cannot add pins to the live head's pruning owners.
#[test]
fn execution_refuses_head_pins() {
    let (_directory, store, execution) = starting();
    let hash = store.chain().genesis_hash();
    assert!(matches!(execution.pin_block(hash), Err(sp_blockchain::Error::Backend(_))));
    assert_eq!(store.tree().read().lowest_pin(), None);
}

/// The SDK's unit-returning unpin cannot release a pin belonging to the head.
#[test]
fn execution_does_not_unpin_head() {
    let (_directory, store, execution) = starting();
    let hash = store.chain().genesis_hash();
    store.pin_block(hash).unwrap();
    execution.unpin_block(hash);
    assert_eq!(store.tree().read().lowest_pin(), Some(0));
    store.unpin_block(hash);
    assert_eq!(store.tree().read().lowest_pin(), None);
}

/// Metadata eviction through an execution cannot remove an entry from the live cache.
#[test]
fn execution_does_not_evict_head_metadata() {
    let (_directory, store, execution) = starting();
    let hash = store.chain().genesis_hash();
    store.insert_header_metadata(hash, CachedHeaderMetadata::from(store.chain().genesis()));
    execution.blockchain().remove_header_metadata(hash);
    assert!(crate::store::tests::caches_header_metadata(&store, &hash));
}

/// The spill records the same transition as head import, including absent and unchanged children.
#[test]
fn historical_execution_spills_only_state_transitions() {
    spills_only_state_transitions(false, false);
}

/// Recording consumes the update's old Values, without another parent-key read.
#[test]
fn execution_spill_uses_captured_old_values() {
    spills_only_state_transitions(true, false);
}

/// A transaction for the genuine block cannot authenticate an altered logical delta.
#[test]
fn execution_refuses_changed_input_with_valid_transaction() {
    spills_only_state_transitions(false, true);
}

fn spills_only_state_transitions(check_reads: bool, alter_input: bool) {
    let (_directory, store, execution) = starting();
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    let mut parent = store.chain().genesis().clone();
    for (value, earlier) in [(7u8, 17u8), (7, 18), (8, 18)] {
        let mut main =
            vec![(b"missing".to_vec(), None), (b"value".to_vec(), Some(vec![value; 64]))];
        let children = vec![
            (b"empty".to_vec(), vec![(b"missing".to_vec(), None)]),
            (
                b"space".to_vec(),
                vec![(b"missing".to_vec(), None), (b"value".to_vec(), Some(vec![value; 64]))],
            ),
            (b"earlier".to_vec(), vec![(b"value".to_vec(), Some(vec![earlier; 64]))]),
        ];
        let scope = execution.scope();
        let state = execution.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
        let child_info =
            children.iter().map(|(child, _)| ChildInfo::new_default(child)).collect::<Vec<_>>();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            child_info.iter().zip(&children).map(|(info, (_, rows))| {
                (info, rows.iter().map(|(key, value)| (&key[..], value.as_deref())))
            }),
            StateVersion::V1,
        );
        let prepared = scope
            .finish(
                state.root(),
                &sp_state_machine::StorageChanges {
                    main_storage_changes: main.clone(),
                    child_storage_changes: children.clone(),
                    transaction: transaction.clone(),
                    transaction_storage_root: root,
                    offchain_storage_changes: Default::default(),
                    transaction_index_changes: Vec::new(),
                },
                StateVersion::V1,
            )
            .unwrap();
        drop(state);
        let header = history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction.clone()).unwrap();
        operation.update_storage(main.clone(), children.clone()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        if alter_input {
            main[1].1 = Some(vec![99; 64]);
        }
        crate::execution::trie::tests::OLD_VALUE_READS.with(|reads| reads.set(0));
        let applied = run.apply(
            &header.hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: main,
                child_storage_changes: children,
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            prepared,
            Vec::new(),
            StateVersion::V1,
        );
        if alter_input {
            assert!(
                applied.is_err(),
                "a valid transaction does not authenticate changed logical input"
            );
            assert_eq!(run.number(), parent.number);
            assert!(run.records.is_empty());
            return;
        }
        applied.unwrap();
        if check_reads {
            assert_eq!(crate::execution::trie::tests::OLD_VALUE_READS.with(|reads| reads.get()), 0);
        }
        assert_eq!(
            run.live.get(&shukuzo_core::merkle::Entry::Main(
                shukuzo_core::merkle::Entry::of(b"value").into_owned()
            )),
            Some(&1)
        );
        assert_eq!(
            run.live.get(&shukuzo_core::merkle::Entry::Child(b"space".to_vec().into_boxed_slice())),
            Some(&1)
        );
        let state = store.state_at(header.hash(), TrieCacheContext::Trusted).unwrap();
        assert_eq!(run.merkle, *state.merkle().unwrap());
        parent = header;
    }
    assert!(run.records.is_empty());
    crate::execution::trie::tests::OLD_VALUE_READS.with(|reads| reads.set(0));
    run.spill().unwrap();
    if check_reads {
        assert_eq!(crate::execution::trie::tests::OLD_VALUE_READS.with(|reads| reads.get()), 0);
    }
    let mut actual = BTreeMap::new();
    for ((kind, _), record) in &run.records {
        if let crate::file::Kind::Storage(crate::file::Storage::Changes(entry)) = kind {
            let pin = crate::pin::spilled(
                store.core(),
                &run.spill,
                &store.chain().genesis_hash(),
                kind,
                record,
            );
            let mut input = pin.scan_keys(1 << 20, 1..=3, None).unwrap();
            let mut rows = Vec::new();
            while let Some(batch) = input.read(1 << 20).unwrap() {
                rows.extend(batch.into_iter().map(|row| {
                    let value =
                        crate::file::storage(row.payload()).unwrap().map(StorageBytes::into_owned);
                    (row.key().to_vec(), row.block, value)
                }));
            }
            let _ = actual.insert(entry.clone(), rows);
        }
    }
    let values = vec![
        (b"value".to_vec(), 1, Some(StorageBytes::hashed(vec![7; 64]))),
        (b"value".to_vec(), 3, Some(StorageBytes::hashed(vec![8; 64]))),
    ];
    let earlier = vec![
        (b"value".to_vec(), 1, Some(StorageBytes::hashed(vec![17; 64]))),
        (b"value".to_vec(), 2, Some(StorageBytes::hashed(vec![18; 64]))),
    ];
    let roots =
        [(b"earlier".as_slice(), [(1, 17u8), (2, 18)]), (b"space".as_slice(), [(1, 7), (3, 8)])]
            .into_iter()
            .flat_map(|(child, values)| {
                values.map(|(block, value)| {
                    let root = sp_runtime::traits::BlakeTwo256::trie_root(
                        vec![(b"value".to_vec(), vec![value; 64])],
                        StateVersion::V1,
                    );
                    (
                        [sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, child]
                            .concat(),
                        block,
                        Some(StorageBytes::inline(root.as_bytes().to_vec())),
                    )
                })
            })
            .collect();
    assert_eq!(
        actual,
        BTreeMap::from([
            (
                shukuzo_core::merkle::Entry::Main(
                    shukuzo_core::merkle::Entry::of(b"value").into_owned()
                ),
                values.clone()
            ),
            (
                shukuzo_core::merkle::Entry::Main(
                    shukuzo_core::merkle::Entry::of(
                        sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX
                    )
                    .into_owned()
                ),
                roots,
            ),
            (shukuzo_core::merkle::Entry::Child(b"earlier".to_vec().into_boxed_slice()), earlier),
            (shukuzo_core::merkle::Entry::Child(b"space".to_vec().into_boxed_slice()), values),
        ])
    );

    let entry = shukuzo_core::merkle::Entry::Child(Box::from(b"space".as_slice()));
    let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone()));
    let captured = run.segments(&kind, &(1..=3));
    drop((run, execution, store));
    assert!(!captured.is_empty(&entry).unwrap());
}

/// Committing two positions for one physical value keeps its bytes until both positions move.
#[test]
fn execution_commits_shared_node_multiplicity() {
    let (_directory, store, execution) = starting();
    let _run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    let mut parent = store.chain().genesis().clone();
    let child = ChildInfo::new_default(b"space");
    for step in 0..2 {
        let top =
            if step == 0 { vec![(b"spacekey".to_vec(), Some(vec![7; 64]))] } else { Vec::new() };
        let value = if step == 0 { vec![7; 64] } else { vec![8; 64] };
        let (root, transaction) = {
            let state = execution.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
            state.full_storage_root(
                top.iter().map(|(key, value)| (&key[..], value.as_deref())),
                [(&child, [(b"key".as_slice(), Some(value.as_slice()))].into_iter())].into_iter(),
                StateVersion::V1,
            )
        };
        let header = history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction.clone()).unwrap();
        operation
            .update_storage(
                top,
                vec![(child.storage_key().to_vec(), vec![(b"key".to_vec(), Some(value.clone()))])],
            )
            .unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        execution.commit(&header.hash(), &root, transaction, Vec::new()).unwrap();
        let state = execution.state_at(header.hash(), TrieCacheContext::Trusted).unwrap();
        assert_eq!(state.storage(b"spacekey").unwrap(), Some(vec![7; 64]));
        assert_eq!(state.child_storage(&child, b"key").unwrap(), Some(value));
        parent = header;
    }
}

/// A stored fork header does not authenticate a reception boundary.
#[test]
fn received_state_refuses_noncanonical_header() {
    let (_directory, store, _) = starting();
    let source = sp_state_machine::new_in_mem::<sp_runtime::traits::BlakeTwo256>();
    let header = history::child(store.chain().genesis(), *source.root());
    let hash = header.hash();
    let mut operation = store.begin_operation().unwrap();
    operation.set_block_data(header, None, None, None, NewBlockState::Normal).unwrap();
    store.commit_operation(operation).unwrap();
    assert!(store.header(hash).unwrap().is_some());
    assert_eq!(store.hash(1).unwrap(), None);
    assert!(matches!(
        Backend::received(Arc::clone(&store), 1).map_err(sp_blockchain::Error::from),
        Err(sp_blockchain::Error::Backend(_) | sp_blockchain::Error::UnknownBlock(_))
    ));
    let canonical = history::child(store.chain().genesis(), store.chain().genesis().state_root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, store.chain().genesis_hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(canonical.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let boundary = Backend::received(store, 1).unwrap().unwrap();
    assert_eq!(boundary.header(), &canonical);
    assert!(matches!(
        boundary.position_nodes(&sp_trie::MemoryDB::default()).map_err(sp_blockchain::Error::from),
        Err(sp_blockchain::Error::Backend(_))
    ));
}

/// The best head is not a finality-authenticated starting state.
#[test]
fn received_state_refuses_unfinalized_best_header() {
    let (_directory, store, _) = starting();
    let header = history::child(store.chain().genesis(), store.chain().genesis().state_root);
    let mut operation = store.begin_operation().unwrap();
    operation.set_block_data(header.clone(), None, None, None, NewBlockState::Best).unwrap();
    store.commit_operation(operation).unwrap();
    assert_eq!(store.hash(1).unwrap(), Some(header.hash()));
    assert_eq!(store.info().finalized_number, 0);
    assert!(matches!(
        Backend::received(store, 1).map_err(sp_blockchain::Error::from),
        Err(sp_blockchain::Error::Backend(_) | sp_blockchain::Error::UnknownBlock(_))
    ));
}

/// A fork header held by the head cannot become an execution's committed block.
#[test]
fn execution_refuses_stored_fork_child() {
    let (_directory, store, execution) = starting();
    let _run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    let genesis = store.chain().genesis().clone();
    let canonical = history::child(&genesis, genesis.state_root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(canonical.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let mut fork = canonical.clone();
    fork.digest.push(sp_runtime::DigestItem::Other(vec![1]));
    let mut operation = store.begin_operation().unwrap();
    operation.set_block_data(fork.clone(), None, None, None, NewBlockState::Normal).unwrap();
    store.commit_operation(operation).unwrap();
    let state = execution.state_at(genesis.hash(), TrieCacheContext::Trusted).unwrap();
    let (root, transaction) = state.full_storage_root(
        core::iter::empty(),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    drop(state);
    assert!(execution.commit(&fork.hash(), &root, transaction, Vec::new()).is_err());
    assert_eq!(
        sp_blockchain::HeaderBackend::info(execution.blockchain()).best_hash,
        genesis.hash()
    );
}

/// The execution's standalone entry roots equal the head through entry movement and child removal.
#[test]
fn execution_merkle_delta_matches_head() {
    let (_directory, store, execution) = starting();
    let _run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    let child = ChildInfo::new_default(b"child");
    let mut parent = store.chain().genesis().clone();
    let prefix = [7; 32];
    let neighbour = [8; 32];
    let mut first = prefix.to_vec();
    first.push(1);
    let mut second = prefix.to_vec();
    second.push(2);
    let mut outside = neighbour.to_vec();
    outside.push(1);
    let steps = [
        (
            vec![(b"short".to_vec(), Some(vec![1; 64])), (first.clone(), Some(vec![2; 64]))],
            vec![(b"key".to_vec(), Some(vec![3; 64]))],
        ),
        (
            vec![(outside.clone(), Some(vec![4])), (second.clone(), Some(vec![5]))],
            vec![(b"key".to_vec(), Some(vec![6]))],
        ),
        (
            vec![(first, None), (outside, None), (b"short".to_vec(), None)],
            vec![(b"key".to_vec(), None)],
        ),
        (vec![(second, None)], Vec::new()),
    ];
    for (mut main, child_rows) in steps {
        main.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let state = execution.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            [(&child, child_rows.iter().map(|(key, value)| (&key[..], value.as_deref())))]
                .into_iter(),
            StateVersion::V1,
        );
        drop(state);
        let header = history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction.clone()).unwrap();
        operation.update_storage(main, vec![(child.storage_key().to_vec(), child_rows)]).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        execution.commit(&header.hash(), &root, transaction, Vec::new()).unwrap();
        let trie = execution.blockchain.execution.read();
        let crate::execution::trie::Inventory { merkle: inventory, live } =
            trie.nodes.inventory(&trie.root).unwrap();
        assert_eq!(inventory.root(), root);
        let head = store.state_at(header.hash(), TrieCacheContext::Trusted).unwrap();
        assert_eq!(inventory, *head.merkle().unwrap());
        let main = crate::execution::trie::rows(&head, None, &[])
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let historical = execution.state_at(header.hash(), TrieCacheContext::Trusted).unwrap();
        let historical = crate::execution::trie::rows(&historical, None, &[])
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(main, historical);
        let mut counts = BTreeMap::<shukuzo_core::merkle::Entry, u64>::new();
        for row in &main {
            let entry = shukuzo_core::merkle::Entry::Main(
                shukuzo_core::merkle::Entry::of(&row.key).into_owned(),
            );
            *counts.entry(entry).or_default() += 1;
        }
        for crate::execution::StoredRow { key, value: StorageBytes { hashed: _, bytes: root } } in
            &main
        {
            if let Some(child) =
                key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                && !root.is_empty()
            {
                let info = ChildInfo::new_default(child);
                let entry = shukuzo_core::merkle::Entry::Child(child.to_vec().into_boxed_slice());
                for row in crate::execution::trie::rows(&head, Some(info), &[]).unwrap() {
                    let _ = row.unwrap();
                    *counts.entry(entry.clone()).or_default() += 1;
                }
            }
        }
        assert_eq!(live, counts);
        parent = header;
    }
}

/// Recording rebases the range inventory and never changes the head's import facts.
#[test]
fn historical_execution_never_moves_the_head() {
    let (_directory, store, execution) = starting();
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    let mut parent = store.chain().genesis().clone();
    for step in 1u8..=3 {
        let main = vec![(b"value".to_vec(), Some(vec![step; 64]))];
        let state = execution.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        drop(state);
        let header = history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction.clone()).unwrap();
        operation.update_storage(main.clone(), Vec::new()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert!(
            run.apply_raw(
                header.hash(),
                sp_state_machine::StorageChanges {
                    main_storage_changes: main.clone(),
                    child_storage_changes: Vec::new(),
                    offchain_storage_changes: Default::default(),
                    transaction: transaction.clone(),
                    transaction_storage_root: sp_core::H256::repeat_byte(255),
                    transaction_index_changes: Vec::new(),
                },
                Vec::new(),
                StateVersion::V1,
            )
            .is_err()
        );
        assert_eq!(run.number(), parent.number, "a bad root cannot advance its execution");
        assert!(run.records.is_empty(), "a bad root cannot spill a block");
        run.apply_raw(
            header.hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: main,
                child_storage_changes: Vec::new(),
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            Vec::new(),
            StateVersion::V1,
        )
        .unwrap();
        let info = sp_blockchain::HeaderBackend::info(&*store);
        let facts = || {
            let read = store.core().db.begin_read().unwrap();
            let table = read.open_table(crate::store::METADATA).unwrap();
            let metadata = (
                crate::store::metadata_row(&table, crate::store::FIRST).unwrap(),
                crate::store::metadata_row(&table, crate::store::COMPLETE).unwrap(),
                crate::store::metadata(&table, crate::store::OPEN).unwrap(),
                table.get(crate::store::SNAPSHOT).unwrap().map(|row| row.value()),
            );
            let stated = store.core().state.begin_read().unwrap();
            let state = stated
                .open_table(crate::state::STATE)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    format!("{:?} {:?}", key.value(), value.value())
                })
                .collect::<Vec<_>>();
            let blocks = read
                .open_table(crate::block::BLOCKS)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    format!("{:?} {:?}", key.value(), value.value())
                })
                .collect::<Vec<_>>();
            let children = stated
                .open_table(crate::state::CHILDREN)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    format!("{:?} {:?}", key.value(), value.value())
                })
                .collect::<Vec<_>>();
            let bodies = read
                .open_table(crate::block::BODIES)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    format!("{:?} {:?}", key.value(), value.value())
                })
                .collect::<Vec<_>>();
            let counts = stated
                .open_table(crate::store::counts::LIVE)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    format!("{:?} {:?}", key.value(), value.value())
                })
                .collect::<Vec<_>>();
            let segments = store
                .core()
                .published
                .load()
                .published
                .catalogue
                .iter()
                .filter(|((kind, from), _)| crate::close::tests::segment(&store, kind, *from))
                .map(|(key, record)| (key.clone(), record.clone()))
                .collect::<Vec<_>>();
            let info = sp_blockchain::HeaderBackend::info(&*store);
            (
                metadata,
                state,
                blocks,
                store.core().published.load().published.drained,
                (children, bodies, counts, segments),
                (info.best_number, info.best_hash, info.finalized_number, info.finalized_hash),
            )
        };
        // reason: preparing runtime facts may flush the shared database and reset its flush
        // counter; that physical bookkeeping is not head state or head closing progress.
        let before = facts();
        run.record().unwrap();
        assert_eq!(before, facts());
        assert_eq!(store.head(), Some((info.finalized_number, info.finalized_hash)));
        assert_eq!(run.parent(), u32::from(step));
        assert!(run.records.is_empty());
        assert_eq!(store.validated().unwrap(), Some(u32::from(step)));
        parent = header;
    }
}

/// A store pruned to its last three blocks, warped to block 4 above genesis's hard fork with
/// headers 0..=3 kept as ancestry, and an execution backend from genesis; its executions of
/// blocks 1 and 2 are committed but not recorded.
pub(crate) fn warped_window() -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<Store>,
    Arc<Backend>,
    Vec<shukuzo_core::block::Header>,
    sp_storage::Storage,
) {
    warped_window_with(None, None)
}

/// [`warped_window`] whose warp state at 4 also holds `heap_pages` as `:heappages`, and whose
/// block 3 writes `written`, which the states at 3 and 4 hold.
pub(crate) fn warped_window_with(
    heap_pages: Option<u64>,
    written: Option<(&[u8], &[u8])>,
) -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<Store>,
    Arc<Backend>,
    Vec<shukuzo_core::block::Header>,
    sp_storage::Storage,
) {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = warped_store(directory.path());
    let mut third = storage.clone();
    if let Some((key, value)) = written {
        let _ = third.top.insert(key.to_vec(), value.to_vec());
    }
    let mut warped = third.clone();
    if let Some(pages) = heap_pages {
        let _ = warped.top.insert(
            sp_storage::well_known_keys::HEAP_PAGES.to_vec(),
            parity_scale_codec::Encode::encode(&pages),
        );
    }
    assert!(warped.children_default.is_empty());
    let root = |storage: &sp_storage::Storage| {
        <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(
            storage.top.clone(),
        )
    };
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=4 {
        headers.push(history::child(
            headers.last().unwrap(),
            match number {
                4 if heap_pages.is_some() || written.is_some() => root(&warped),
                3 if written.is_some() => root(&third),
                _ => headers[0].state_root,
            },
        ));
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, 4, warped, &key);
    assert_eq!(store.window().start, 2);
    assert_eq!(store.history_trust().unwrap(), crate::execution::Trust::Warp);
    assert_eq!(crate::testing::finality_validated(&store).unwrap(), None);
    assert!(matches!(
        store.state_at(headers[2].hash(), TrieCacheContext::Trusted),
        Err(sp_blockchain::Error::UnknownBlock(_))
    ));
    let execution = warped_execution(&store, &storage, &headers);
    (directory, store, execution, headers, storage)
}

/// Seeds the trie of block 2, whose state is identical to genesis.
pub(crate) fn warped_execution(
    store: &Arc<Store>,
    storage: &sp_storage::Storage,
    headers: &[shukuzo_core::block::Header],
) -> Arc<Backend> {
    seeded_execution(store, storage, &headers[2])
}

/// Positions the fixture's state at its finalized boundary, before the replay begins.
pub(crate) fn seeded_execution(
    store: &Arc<Store>,
    storage: &sp_storage::Storage,
    header: &shukuzo_core::block::Header,
) -> Arc<Backend> {
    let boundary = Backend::received(Arc::clone(store), header.number).unwrap().unwrap();
    assert_eq!(boundary.header(), header);
    let state = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        storage.clone(),
        StateVersion::V1,
    ));
    assert_eq!(state.root(), &header.state_root);
    let pool = boundary.pool(1 << 20).unwrap();
    let rows = crate::execution::Response::whole(state.backend_storage(), state.root()).unwrap();
    pool.insert(&rows).unwrap();
    boundary.position(pool.complete().unwrap(), 1 << 20).unwrap()
}

/// Backfill and execution recording each hold closing during their work before the other
/// writers start. All three writers complete after that first writer releases the slot,
/// on a closing pool of one thread.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "detached writers carry their results through bounded channels so a deadlock can fail"
)]
fn closing_completes_at_width_one_beside_backfill_and_execution() {
    for execution_first in [false, true] {
        let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
        let directory = shukuzo_test_utils::directory::scratch();
        let (chain, storage) = Request::new(
            &generated::document(&[(generated::genesis().hash(), 0)]),
            &crate::chain::tests::executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(crate::pruning::Pruning {
                states: core::num::NonZeroU32::new(3),
                blocks: core::num::NonZeroU32::new(3),
            }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: pool(),
                    closing: pool(),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let mut headers = vec![store.chain().genesis().clone()];
        for _ in 1..=4 {
            headers.push(history::child(headers.last().unwrap(), headers[0].state_root));
        }
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        store
            .warp(&[crate::finality::WarpSyncFragment {
                header: headers[4].clone(),
                justification: justification::justification(&headers[4], &[key], 1, 0),
            }])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage.clone(), StateVersion::V1).unwrap();
        operation
            .set_block_data(headers[4].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = crate::testing::record_ancestry(&store, vec![(headers[3].clone(), Vec::new())])
            .unwrap();
        let execution = Backend::genesis(Arc::clone(&store), &storage).unwrap();
        let mut starting = unjoined(&store, &execution);
        let timeout = Duration::from_secs(10);
        let (entered, flushing) = mpsc::sync_channel(1);
        let (release, released) = mpsc::sync_channel(1);
        let released = Mutex::new(released);
        let observed = core::sync::atomic::AtomicBool::new(false);
        let writer = Arc::clone(&store);
        let path = store.core().directory.join("store.redb");
        let observer: crate::sync::testing::Observer = Arc::new(move |_, syncing, _| {
            if syncing == path && !observed.swap(true, core::sync::atomic::Ordering::SeqCst) {
                entered.send(writer.closing().try_lock().is_none()).unwrap();
                released.lock().recv_timeout(timeout).unwrap();
            }
        });
        let observing = if !execution_first {
            Some(crate::sync::testing::observe(&store.core().directory, Arc::clone(&observer)))
        } else {
            None
        };
        let ancestors =
            headers[..3].iter().rev().map(|header| (header.clone(), Vec::new())).collect();
        let (backfilled, backfill) = mpsc::sync_channel(1);
        let writer = Arc::clone(&store);
        let backfilling = move || {
            backfilled.send(crate::testing::record_ancestry(&writer, ancestors)).unwrap();
        };
        let (record_entered, record_entering) = mpsc::sync_channel(1);
        let (record_release, record_released) = mpsc::sync_channel(1);
        let (recorded, recording) = mpsc::sync_channel(1);
        let recording_work = move || {
            crate::close::execution::tests::BEFORE_RECORD.with_borrow_mut(|hook| {
                *hook = Some(Box::new(move |run| {
                    record_entered.send(run.store.closing().try_lock().is_none()).unwrap();
                    record_released.recv_timeout(timeout).unwrap();
                }));
            });
            recorded.send(starting.record()).unwrap();
        };
        let closing_held = if execution_first {
            let _ = std::thread::spawn(recording_work);
            let held = record_entering.recv_timeout(timeout);
            let _ = std::thread::spawn(backfilling);
            held
        } else {
            let _ = std::thread::spawn(backfilling);
            let held = flushing.recv_timeout(timeout);
            let _ = std::thread::spawn(recording_work);
            held
        };
        let (attempted, attempting) = mpsc::sync_channel(1);
        let caller = Arc::clone(&store);
        store.inject(crate::store::Site::Slot, move || {
            assert!(caller.closing_pool().current_thread_index().is_none());
            attempted.send(()).unwrap();
        });
        let (closed, closing) = mpsc::sync_channel(1);
        let writer = Arc::clone(&store);
        let _ = std::thread::spawn(move || closed.send(writer.close()).unwrap());
        let attempted = attempting.recv_timeout(timeout);
        record_release.send(()).unwrap();
        release.send(()).unwrap();
        let _ = backfill.recv_timeout(timeout).unwrap().unwrap();
        let _ = closing.recv_timeout(timeout).unwrap().unwrap();
        recording.recv_timeout(timeout).unwrap().unwrap();
        drop(observing);
        drop(observer);
        attempted.unwrap();
        assert!(
            closing_held.unwrap(),
            "the first writer released closing during its work; execution first: {execution_first}"
        );
        assert_eq!(store.lowest_block().unwrap().unwrap().number, 0);
    }
}

/// A producer takes the closing slot before it submits work to the closing pool, as recording and
/// execution closing do. Closing started while such a producer holds the slot attempts the slot
/// outside the one-thread closing pool, so the producer's submission, made only once closing
/// attempts the slot, runs, and closing then completes. Closing that attempted the slot inside the
/// pool would hold the pool's only thread while waiting for the slot, and the producer's
/// submission would wait for that thread.
#[test]
fn closing_waits_for_the_slot_outside_its_pool() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        crate::chain::tests::chain(&[spec::small_genesis()]),
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let (held, holding) = mpsc::sync_channel(1);
    let (submit, submitting) = mpsc::sync_channel(1);
    let (submitted, ran) = mpsc::sync_channel(1);
    let (attempted, attempting) = mpsc::sync_channel(1);
    let (closed, closing) = mpsc::sync_channel(1);
    let caller = Arc::clone(&store);
    store.inject(crate::store::Site::Slot, move || {
        assert!(caller.closing_pool().current_thread_index().is_none());
        attempted.send(()).unwrap()
    });
    #[expect(
        clippy::disallowed_methods,
        reason = "the producer and closing outlive a failing schedule, whose wait the test bounds instead of joining"
    )]
    {
        let producer = Arc::clone(&store);
        let _ = std::thread::spawn(move || {
            let _slot_guard = producer.closing().lock();
            held.send(()).unwrap();
            submitting.recv_timeout(Duration::from_secs(10)).unwrap();
            producer.closing_pool().install(|| ());
            submitted.send(()).unwrap();
        });
        holding.recv_timeout(Duration::from_secs(10)).unwrap();
        let store = Arc::clone(&store);
        let _ = std::thread::spawn(move || closed.send(store.close().map(drop)).unwrap());
    }
    // reason: the timeouts only bound a failing schedule; each step waits for the one before it.
    attempting.recv_timeout(Duration::from_secs(10)).expect("closing attempted the slot");
    assert!(closing.try_recv().is_err(), "closing ran while a producer held the slot");
    submit.send(()).unwrap();
    ran.recv_timeout(Duration::from_secs(10))
        .expect("the producer's submission waited for the pool thread closing held");
    closing
        .recv_timeout(Duration::from_secs(10))
        .expect("closing finished once the producer released the slot")
        .unwrap();
}

/// The changes of a block over `parent` that writes no storage.
pub(crate) fn empty_changes(
    execution: &Backend,
    parent: &shukuzo_core::block::Header,
) -> sp_state_machine::StorageChanges<sp_runtime::traits::BlakeTwo256> {
    let state = execution.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
    let (root, transaction) = state.full_storage_root(
        core::iter::empty(),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    sp_state_machine::StorageChanges {
        main_storage_changes: Vec::new(),
        child_storage_changes: Vec::new(),
        offchain_storage_changes: Default::default(),
        transaction,
        transaction_storage_root: root,
        transaction_index_changes: Vec::new(),
    }
}

/// The store of [`warped_window`] at `path`, keeping its last three blocks, and its chain's
/// genesis storage.
pub(crate) fn warped_store(path: &std::path::Path) -> (Arc<Store>, sp_storage::Storage) {
    generated_store(
        path,
        Some(crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(3),
            blocks: core::num::NonZeroU32::new(3),
        }),
    )
}

/// The changes of a block over `parent` that writes `key` as `value`.
pub(crate) fn written_changes(
    execution: &Backend,
    parent: &shukuzo_core::block::Header,
    key: &[u8],
    value: &[u8],
) -> sp_state_machine::StorageChanges<sp_runtime::traits::BlakeTwo256> {
    let state = execution.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
    let (root, transaction) = state.full_storage_root(
        core::iter::once((key, Some(value))),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    sp_state_machine::StorageChanges {
        main_storage_changes: vec![(key.to_vec(), Some(value.to_vec()))],
        child_storage_changes: Vec::new(),
        offchain_storage_changes: Default::default(),
        transaction,
        transaction_storage_root: root,
        transaction_index_changes: Vec::new(),
    }
}

/// The starting state at block 3 of [`warped_window`], authenticated by its header but not
/// joined to the executed prefix.
pub(crate) fn unjoined(store: &Arc<Store>, execution: &Backend) -> crate::execution::Run {
    let mut pool = sp_trie::MemoryDB::<sp_runtime::traits::BlakeTwo256>::default();
    let nodes = execution.blockchain.execution.read().nodes.rows();
    for (_, (bytes, rc)) in nodes {
        if rc > 0 {
            let _ = hash_db::HashDB::insert(&mut pool, hash_db::EMPTY_PREFIX, &bytes);
        }
    }
    let upper =
        Backend::received(Arc::clone(store), 3).unwrap().unwrap().position_nodes(&pool).unwrap();
    crate::execution::Run::new(upper, 1 << 20).unwrap()
}

/// An independent starting state whose `:heappages` is absent and never written keeps it as an
/// empty snapshot, and a reopen keeps the starting state's row beside the unclosed warp state's
/// own row: equal or differing, the lower starting state never stands for the warp state.
#[test]
fn absent_heap_pages_seed_survives_reopen() {
    absent_heap_pages_seed_survives_reopen_under(None);
    absent_heap_pages_seed_survives_reopen_under(Some(2048));
}

/// An open of a store whose execution left records waiting states their validation, after
/// recovery and before the store serves.
#[test]
fn an_open_states_the_validation_it_runs() {
    let (directory, store, execution, _headers, _storage) = warped_window_with(None, None);
    let upper = unjoined(&store, &execution);
    assert!(!rows(&store, crate::store::PENDING).is_empty());
    let chain = Arc::clone(store.chain());
    drop((upper, execution, store));
    let pruning = crate::pruning::Pruning {
        states: core::num::NonZeroU32::new(3),
        blocks: core::num::NonZeroU32::new(3),
    };
    let (_reopened, stated) =
        crate::store::tests::opened_stating(directory.path(), chain, &pruning);
    assert_eq!(stated.first(), Some(&crate::Settling::Recovering), "{stated:?}");
    assert_eq!(stated.last(), Some(&crate::Settling::Validating), "{stated:?}");
}

fn absent_heap_pages_seed_survives_reopen_under(warp: Option<u64>) {
    let (directory, store, execution, _headers, _storage) = warped_window_with(warp, None);
    let upper = unjoined(&store, &execution);
    let rows = |store: &Store| {
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(HeapPages::TABLE)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (block, pages) = row.unwrap();
                (block.value(), pages.value())
            })
            .collect::<Vec<_>>()
    };
    let answer = |store: &Store| {
        let read = store.core().db.begin_read().unwrap();
        [3, 4].map(|state| crate::code::history::heap_pages(&read, state).unwrap())
    };
    let recorded = rows(&store);
    assert_eq!(recorded, [(3, None), (4, warp)]);
    assert_eq!(answer(&store), [None, warp]);
    let empty = crate::file::Kind::Storage(crate::file::Storage::Snapshot(
        shukuzo_core::merkle::Entry::Main(
            shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::HEAP_PAGES).into_owned(),
        ),
    ));
    // reason: the starting state at 3 waits for validation, so its empty snapshot is pending.
    assert!(self::rows(&store, crate::store::PENDING).contains_key(&(empty, 3)));
    let chain = Arc::clone(store.chain());
    drop((upper, execution, store));
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(3),
            blocks: core::num::NonZeroU32::new(3),
        }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    // reason: validation has not reached W, so W's snapshots stay.
    assert_eq!(rows(&store), recorded);
    assert_eq!(answer(&store), [None, warp]);
}

/// A warp import commits its state and then closes its snapshots. Where the close fails after
/// the commit, the store reopens between the two with the imported state's `:heappages` named
/// from that state, beside the starting state below it, and keeps both through its close: the
/// row below never stands for the imported state.
#[test]
fn heap_pages_of_an_unclosed_warp_survive_reopen() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = warped_store(directory.path());
    let mut warped = storage.clone();
    let _ = warped.top.insert(
        sp_storage::well_known_keys::HEAP_PAGES.to_vec(),
        parity_scale_codec::Encode::encode(&2048_u64),
    );
    let root =
        <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(
            warped.top.clone(),
        );
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=4 {
        let state_root = if number == 4 { root } else { headers[0].state_root };
        headers.push(history::child(headers.last().unwrap(), state_root));
    }
    // reason: a regular file where the close writes its scratch fails the close after the
    // import's commit, as a failing disk would; the operator removes it before the reopen.
    let pending = directory.path().join("pending");
    if pending.is_dir() {
        std::fs::remove_dir_all(&pending).unwrap();
    }
    std::fs::write(&pending, b"closing obstruction").unwrap();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[crate::finality::WarpSyncFragment {
            header: headers[4].clone(),
            justification: justification::justification(
                &headers[4],
                core::slice::from_ref(&key),
                1,
                0,
            ),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(warped, StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[4].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    assert!(store.commit_operation(operation).is_err(), "the obstructed close failed");
    std::fs::remove_file(&pending).unwrap();
    let snapshot = crate::file::Kind::Storage(crate::file::Storage::Snapshot(
        shukuzo_core::merkle::Entry::Main(
            shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::HEAP_PAGES).into_owned(),
        ),
    ));
    assert_eq!(store.head().map(|(number, _)| number), Some(4), "the import committed");
    assert!(!rows(&store, crate::store::FILES).contains_key(&(snapshot.clone(), 4)));
    let _ = crate::testing::record_ancestry(
        &store,
        headers[..4].iter().rev().cloned().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
    let execution = warped_execution(&store, &storage, &headers);
    let upper = unjoined(&store, &execution);
    // reason: the starting state recorded below; the imported state's snapshot is still unwritten.
    assert!(!rows(&store, crate::store::FILES).contains_key(&(snapshot.clone(), 4)));
    let held = |store: &Store| {
        let read = store.core().db.begin_read().unwrap();
        let rows = read
            .open_table(HeapPages::TABLE)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (block, pages) = row.unwrap();
                (block.value(), pages.value())
            })
            .collect::<Vec<_>>();
        (rows, [3, 4].map(|state| crate::code::history::heap_pages(&read, state).unwrap()))
    };
    let expected = (vec![(3, None), (4, Some(2048))], [None, Some(2048)]);
    let chain = Arc::clone(store.chain());
    drop((upper, execution, store));
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(3),
            blocks: core::num::NonZeroU32::new(3),
        }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(held(&store), expected);
    store.close_all().unwrap();
    assert!(rows(&store, crate::store::FILES).contains_key(&(snapshot, 4)));
    assert_eq!(held(&store), expected);
}

/// A window above the first hard fork uses warp trust and exposes only its executed prefix.
#[test]
fn pruning_window_reads_its_executed_prefix() {
    let (_directory, store, execution, headers, _storage) = warped_window();
    let changes = |parent: &shukuzo_core::block::Header| empty_changes(&execution, parent);
    // A complete authenticated starting state is still unjoined. Its native files wait outside
    // the view, so neither the public availability relation nor a captured history query reads it.
    let upper = unjoined(&store, &execution);
    assert_eq!(store.validated().unwrap(), None);
    let code = shukuzo_core::merkle::Entry::Main(
        shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::CODE).into_owned(),
    );
    {
        let current = store.core().published.load_full();
        assert!(current.published.require_states(&(3..=3), 4).is_err());
    }
    assert!(rows(&store, crate::store::PENDING).keys().any(|(_, from)| *from == 3));
    let public = store.availability(3..=3).unwrap();
    assert_eq!(public.as_slice().len(), 1);
    assert!(
        public
            .as_slice()
            .iter()
            .all(|row| !row.available.contains(&code) && !row.absent.contains(&code))
    );
    let head = store.finalized(None).unwrap().unwrap();
    let entries = BTreeSet::from([code.clone()]);
    let captured = store
        .history(
            &head,
            &[crate::import::Requested { entries: Some(entries.clone()), blocks: 3..=3 }],
            None,
        )
        .unwrap();
    let public = captured.rows(&entries, 3..=3, None).unwrap();
    assert!(
        public
            .as_slice()
            .iter()
            .all(|row| !row.available.contains(&code) && !row.absent.contains(&code))
    );
    drop((captured, upper));
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    assert_eq!(store.validated().unwrap(), Some(2));
    assert_eq!(
        store.availability(2..=2).unwrap().as_slice().iter().map(|row| row.at).collect::<Vec<_>>(),
        [2],
    );
    drop(store.state_at(headers[2].hash(), TrieCacheContext::Trusted).unwrap());
    assert!(matches!(
        store.state_at(headers[3].hash(), TrieCacheContext::Trusted),
        Err(sp_blockchain::Error::UnknownBlock(_))
    ));
    let block_files = || {
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .iter()
            .filter(|((kind, _), _)| *kind == crate::file::Kind::Chain(crate::file::Chain::Block))
            .map(|(key, record)| (key.clone(), record.clone()))
            .collect::<Vec<_>>()
    };
    let authenticated_blocks = block_files();
    assert_ne!(authenticated_blocks, Vec::new());
    run.apply_raw(headers[3].hash(), changes(&headers[2]), Vec::new(), StateVersion::V1).unwrap();
    run.record().unwrap();
    assert_eq!(
        block_files(),
        authenticated_blocks,
        "execution keeps the authenticated block file spanning its recorded range"
    );
    assert_eq!(store.validated().unwrap(), Some(3));
    drop(store.state_at(headers[3].hash(), TrieCacheContext::Trusted).unwrap());
    crate::availability::tests::assert_intervals(&store);
    assert!(
        !crate::availability::tests::transition_into(&store, 4),
        "nothing covers the transition into W while validation is below W"
    );
    let snapshots = |at: u32| {
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .keys()
            .filter(|(kind, number)| {
                *number == at
                    && matches!(kind, crate::file::Kind::Storage(crate::file::Storage::Snapshot(_)))
            })
            .count()
    };
    assert!(snapshots(4) > 0, "W's snapshots live while validation is below W");
    run.apply_raw(headers[4].hash(), changes(&headers[3]), Vec::new(), StateVersion::V1).unwrap();
    run.record().unwrap();
    assert_eq!(store.validated().unwrap(), Some(4));
    // reason: a later pruning window's floor for an entry no closing snapshots again, an
    // unchanged child trie, is its snapshot at W.
    assert!(snapshots(4) > 0, "W's snapshots stay once validation reaches W");
    drop(store.state_at(headers[4].hash(), TrieCacheContext::Trusted).unwrap());
    crate::availability::tests::assert_intervals(&store);
    assert!(
        crate::availability::tests::transition_into(&store, 4),
        "the transition into W is covered once validation reaches W"
    );
}

/// A starting state below W that validation has not joined is not on the chain a read at or
/// after W follows: an entry it holds and W does not is empty at W, by a point read, a scan, a
/// history capture, an interval proof and the SDK state, after closing has moved W below the flat
/// state.
#[test]
fn an_unjoined_starting_state_is_not_read_at_the_warp_target() {
    below_the_warp_target();
}

/// Imports W = 40 over headers whose block 32 holds a starting state with one more key than
/// genesis, W holding genesis, and reads that key at W.
fn below_the_warp_target() {
    const WARP: usize = 40;
    const STARTING: u32 = 32;
    let key = b"held below W only".to_vec();
    let value = vec![7; 40];
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = generated_store(directory.path(), None);
    let mut starting = storage.clone();
    let _ = starting.top.insert(key.clone(), value.clone());
    let warp = storage.clone();
    let warp_root = *sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        warp.clone(),
        StateVersion::V1,
    ))
    .root();
    let starting = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        starting,
        StateVersion::V1,
    ));
    let root = store.chain().genesis().state_root;
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=WARP as u32 {
        let state_root = match number.cmp(&STARTING) {
            core::cmp::Ordering::Less => root,
            core::cmp::Ordering::Equal => *starting.root(),
            core::cmp::Ordering::Greater => warp_root,
        };
        headers.push(history::child(headers.last().unwrap(), state_root));
    }
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, WARP, warp, &signer);
    let mut head = headers[WARP].clone();
    while head.number < 2 * store.chain().blocks_per_file() + 1 {
        let child = history::child(&head, head.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    store.close_all().unwrap();
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        &starting,
        usize::MAX,
        &[],
    )
    .unwrap();
    let execution = Backend::received(Arc::clone(&store), STARTING)
        .unwrap()
        .expect("a starting state below W")
        .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
        .unwrap();
    let run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    assert!(
        store.validated().unwrap().is_none_or(|validated| validated < STARTING),
        "validation is below the starting state"
    );
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&key).into_owned());
    let published = store.core().published.load_full();
    assert!(published.published.drained > WARP as u32, "W is below the flat state");
    let snapshot = crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone()));
    assert!(
        !published.published.catalogue.contains_key(&(snapshot.clone(), STARTING)),
        "no publication names the unjoined starting state"
    );
    assert!(
        rows(&store, crate::store::PENDING).contains_key(&(snapshot, STARTING)),
        "the starting state's snapshot waits for validation"
    );
    drop(published);
    let value_of = |row: Option<crate::file::Row>| {
        row.and_then(|row| {
            crate::file::storage(row.payload()).unwrap().map(|value| value.bytes.to_vec())
        })
    };
    let (row, _) = crate::import::history::point::tests::exact(
        store.core(),
        &store.chain().genesis_hash(),
        &entry,
        &key,
        WARP as u32,
        &crate::store::Hold::Work(store.core().lease(WARP as u32)),
        crate::import::history::point::Absent::Baseline,
        crate::import::history::point::Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    );
    assert_eq!(value_of(row.unwrap()), None, "a point read at W");
    let mut rows = crate::import::cursor::Rows::new(
        Arc::clone(store.core()),
        &store.chain().genesis_hash(),
        crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone())),
        WARP as u32..=WARP as u32,
        0,
        crate::store::Hold::Work(store.core().lease(*(WARP as u32..=WARP as u32).start())),
    )
    .unwrap();
    let mut scanned = Vec::new();
    while let Some(batch) =
        rows.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None).unwrap()
    {
        scanned.extend(batch.into_iter().map(|row| value_of(Some(row))));
    }
    assert_eq!(
        scanned.into_iter().flatten().collect::<Vec<_>>(),
        Vec::<Vec<u8>>::new(),
        "a source scan at W"
    );
    let finalized = store.finalized(None).unwrap().unwrap();
    let entries = BTreeSet::from([entry.clone()]);
    let captured = store
        .history(
            &finalized,
            &[crate::import::Requested {
                entries: Some(entries.clone()),
                blocks: WARP as u32..=WARP as u32,
            }],
            None,
        )
        .unwrap();
    let mut captured_values = Vec::new();
    for (batch, _) in captured
        .point_rows(
            entry.clone(),
            WARP as u32,
            key.clone(),
            8,
            1 << 20,
            crate::availability::Provenance::Reported,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
    {
        captured_values.extend(batch.unwrap().into_iter().map(|row| value_of(Some(row))));
    }
    assert_eq!(
        captured_values.into_iter().flatten().collect::<Vec<_>>(),
        Vec::<Vec<u8>>::new(),
        "a history capture's point read at W"
    );
    let mut sources = Vec::new();
    let _ = captured
        .files(&entry, WARP as u32..=WARP as u32, |kind, blocks| {
            sources.push((kind.clone(), blocks));
            Ok(())
        })
        .unwrap();
    assert!(
        !sources.iter().any(|(kind, _)| matches!(kind, crate::file::Storage::Snapshot(_))),
        "a history capture's sources at W: {sources:?}"
    );
    drop(captured);
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let _ = crate::proof::produce::interval(&store, WARP as u32..=WARP as u32, &entries, None)
        .expect("an interval proof at W")
        .verify(store.chain(), &budget)
        .expect("its verification");
    let state = store.state_at(headers[WARP].hash(), TrieCacheContext::Trusted).unwrap();
    assert_eq!(state.storage(&key).unwrap(), None, "the SDK state at W");
    let mut args = sp_state_machine::IterArgs::default();
    args.prefix = Some(&key);
    assert_eq!(
        state.keys(args).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
        Vec::<Vec<u8>>::new(),
        "a scan at W"
    );
    drop(run);
}

/// Where a write to an entry falls between a starting state below W and W, in the span
/// validation has not joined.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Unjoined {
    /// No write.
    Unwritten,
    /// One write in the file range before W's.
    EarlierRange,
    /// One write in W's file range.
    WarpRange,
}

/// One entry: its value in a starting state below W, a write after that state, and its value at
/// W.
struct WarpCase {
    starting: Option<Vec<u8>>,
    unjoined: Unjoined,
    warp: Option<Vec<u8>>,
    key: Vec<u8>,
}

impl WarpCase {
    fn name(&self) -> String {
        let value = |value: &Option<Vec<u8>>| match value {
            Some(value) => format!("{}", value[0]),
            None => "absent".to_owned(),
        };
        format!(
            "starting {}, write {:?}, W {}",
            value(&self.starting),
            self.unjoined,
            value(&self.warp)
        )
    }

    fn entry(&self) -> shukuzo_core::merkle::Entry {
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&self.key).into_owned())
    }
}

/// Every reader at W, for every value a starting state below W holds for an entry, every write
/// between that state and W and every value W holds for it, refuses as unavailable or answers W's
/// own value; a point read and the SDK state answer. Once validation joins the starting state,
/// every reader answers W's own value.
#[test]
fn every_reader_at_the_warp_target_answers_its_state_or_refuses() {
    let mut failures = Vec::new();
    read_at_the_warp_target(9, false, &mut failures);
    read_at_the_warp_target(9, true, &mut failures);
    assert_eq!(failures, Vec::<String>::new());
}

/// An executed write equal to W's own value keeps the entry's commitment constant from the write
/// to W, while the starting state below holds another value: no reader at W answers the starting
/// state's value, before or after validation joins it.
#[test]
fn an_executed_write_equal_to_the_warp_targets_value_never_reads_the_starting_state_at_w() {
    let mut failures = Vec::new();
    read_at_the_warp_target(6, false, &mut failures);
    assert_eq!(failures, Vec::<String>::new());
}

/// Imports W = 72 over headers whose block 32 holds a starting state, with one entry per case,
/// executes blocks 33 to 71 from that state, writing each case's write
/// of `written` at its block and recording each range, and reads every entry at W by every reader; then
/// executes blocks 1 to 32 from genesis, which joins the starting state's execution, and reads
/// every entry at W again; then executes W itself from its predecessor, whose join merges the
/// validated prefix with W's interval, and reads every entry at W once more. Where `transient`,
/// genesis joins the starting state's execution while it has recorded blocks 33 to 63 only, and
/// every reader at W and at 63 reads before the rest of the execution joins.
fn read_at_the_warp_target(written: u8, transient: bool, failures: &mut Vec<String>) {
    const BLOCKS_PER_FILE: u32 = 32;
    const STARTING: u32 = BLOCKS_PER_FILE;
    const WARP: usize = 2 * BLOCKS_PER_FILE as usize + 8;
    const RECORDED: u32 = 2 * BLOCKS_PER_FILE - 1;
    let written = vec![written; 40];
    let mut cases = Vec::new();
    for starting in [Some(vec![7; 40]), Some(vec![8; 40]), None] {
        for warp in [Some(vec![7; 40]), Some(vec![6; 40]), None] {
            for unjoined in [Unjoined::Unwritten, Unjoined::EarlierRange, Unjoined::WarpRange] {
                let key = format!("read at the warp target {:03}", cases.len()).into_bytes();
                cases.push(WarpCase {
                    starting: starting.clone(),
                    unjoined,
                    warp: warp.clone(),
                    key,
                });
            }
        }
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = generated_store(directory.path(), None);
    let mut starting = storage.clone();
    let mut warp = storage.clone();
    for case in &cases {
        assert!(!storage.top.contains_key(&case.key), "genesis lacks every case's key");
        if let Some(value) = &case.starting {
            let _ = starting.top.insert(case.key.clone(), value.clone());
        }
        if let Some(value) = &case.warp {
            let _ = warp.top.insert(case.key.clone(), value.clone());
        }
    }
    let warp_root = *sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        warp.clone(),
        StateVersion::V1,
    ))
    .root();
    // reason: the execution from the starting state writes each case's write at its block; the
    // headers carry the roots of the states it computes, and W's state follows them.
    let write_at = |case: &WarpCase| match case.unjoined {
        Unjoined::Unwritten => None,
        Unjoined::EarlierRange => Some(STARTING + 18),
        Unjoined::WarpRange => Some(WARP as u32 - 4),
    };
    let starting_storage = starting.clone();
    let executed_root = |number: u32| {
        let mut state = starting_storage.clone();
        for case in &cases {
            if write_at(case).is_some_and(|block| block <= number) {
                let _ = state.top.insert(case.key.clone(), written.clone());
            }
        }
        *sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
            state,
            StateVersion::V1,
        ))
        .root()
    };
    let starting = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        starting,
        StateVersion::V1,
    ));
    let root = store.chain().genesis().state_root;
    let mut headers = vec![store.chain().genesis().clone()];
    let mut roots = BTreeMap::new();
    for number in 1..=WARP as u32 {
        let state_root = match number.cmp(&STARTING) {
            core::cmp::Ordering::Less => root,
            core::cmp::Ordering::Equal => *starting.root(),
            core::cmp::Ordering::Greater if number == WARP as u32 => warp_root,
            core::cmp::Ordering::Greater => *roots
                .entry(
                    cases
                        .iter()
                        .filter(|case| write_at(case).is_some_and(|block| block <= number))
                        .count(),
                )
                .or_insert_with(|| executed_root(number)),
        };
        headers.push(history::child(headers.last().unwrap(), state_root));
    }
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, WARP, warp.clone(), &signer);
    let mut head = headers[WARP].clone();
    while head.number < 3 * BLOCKS_PER_FILE + 1 {
        let child = history::child(&head, head.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    store.close_all().unwrap();
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        &starting,
        usize::MAX,
        &[],
    )
    .unwrap();
    let execution = Backend::received(Arc::clone(&store), STARTING)
        .unwrap()
        .expect("a starting state below W")
        .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
        .unwrap();
    let run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    assert!(
        store.validated().unwrap().is_none_or(|validated| validated < STARTING),
        "validation is below the starting state"
    );
    assert!(
        store.core().published.load().published.drained > WARP as u32,
        "W is below the flat state"
    );
    // reason: the execution from the starting state records its ranges through its own record
    // path, with the Merkle history its states carry; the chain's flat state at W stays as W's
    // import wrote it.
    let mut run = run;
    let writes = |number: u32| -> sp_state_machine::StorageCollection {
        cases
            .iter()
            .filter(|case| write_at(case) == Some(number))
            .map(|case| (case.key.clone(), Some(written.clone())))
            .collect()
    };
    execute(
        &execution,
        &mut run,
        &headers,
        STARTING + 1..if transient { RECORDED + 1 } else { WARP as u32 },
        &writes,
        &[RECORDED],
    );
    let value_of = |row: &crate::file::Row| {
        crate::file::storage(row.payload()).unwrap().map(|value| value.bytes.to_vec())
    };
    let finalized = store.finalized(None).unwrap().unwrap();
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    // reason: before the join every reader at W answers W's value or refuses; after it, every
    // reader answers W's value for an entry the store keeps.
    let read = |phase: &str, at: u32, failures: &mut Vec<String>| {
        let joined = phase != "unjoined";
        for case in &cases {
            let name = case.name();
            let expected = match at == WARP as u32 {
                true => warp.top.get(&case.key).cloned(),
                false if write_at(case).is_some_and(|block| block <= at) => Some(written.clone()),
                false => case.starting.clone(),
            };
            let entry = case.entry();
            let entries = BTreeSet::from([entry.clone()]);
            let unsound = |reader: &str, result: &Result<Option<Vec<u8>>, crate::StoreError>| {
                let sound = match result {
                    Err(error) => !joined && error.kind() == crate::ErrorKind::Unavailable,
                    Ok(found) => *found == expected,
                };
                if !sound {
                    Some(format!("{name}, {phase}: {reader} at {at}: {result:?}"))
                } else {
                    None
                }
            };
            let (row, _) = crate::import::history::point::tests::exact(
                store.core(),
                &store.chain().genesis_hash(),
                &entry,
                &case.key,
                at,
                &crate::store::Hold::Work(store.core().lease(at)),
                crate::import::history::point::Absent::Baseline,
                crate::import::history::point::Provenance::Reported,
                &mut shukuzo_core::memory::Charge::default(),
            );
            let point = row.map(|row| row.as_ref().and_then(value_of));
            failures.extend(unsound("a point read", &point));
            if point.is_err() {
                failures.push(format!("{name}: a point read refuses a kept entry: {point:?}"));
            }
            failures.extend(unsound(
                "a state read",
                &crate::state::kept::get(
                    &crate::state::kept::Publication::current(store.core()),
                    &store.chain().genesis_hash(),
                    Some(at),
                    None,
                    None,
                    None,
                    &case.key,
                )
                .map(|found| found.map(|found| found.value.bytes)),
            ));
            let scanned = crate::import::cursor::Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone())),
                at..=at,
                0,
                crate::store::Hold::Work(store.core().lease(*(at..=at).start())),
            )
            .and_then(|mut rows| {
                let mut read = Vec::new();
                while let Some(batch) =
                    rows.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)?
                {
                    read.extend(batch);
                }
                Ok(read.last().and_then(value_of))
            });
            failures.extend(unsound("a source scan", &scanned));
            let captured = store.history(
                &finalized,
                &[crate::import::Requested { entries: Some(entries.clone()), blocks: at..=at }],
                None,
            );
            match &captured {
                Ok(captured) => {
                    let captured_point = (|| -> Result<_, crate::StoreError> {
                        let mut read = Vec::new();
                        for (batch, _) in captured.point_rows(
                            entry.clone(),
                            at,
                            case.key.clone(),
                            8,
                            1 << 20,
                            crate::availability::Provenance::Reported,
                            shukuzo_core::memory::Charge::default(),
                        )? {
                            read.extend(batch?);
                        }
                        Ok(read.last().and_then(value_of))
                    })();
                    failures.extend(unsound("a history capture's point read", &captured_point));
                }
                Err(error) if !joined && error.kind() == crate::ErrorKind::Unavailable => {}
                Err(error) => failures.push(format!(
                    "{name}, {phase}: a history capture's point read at {at}: {error:?}"
                )),
            }
            if let Ok(captured) = &captured {
                let mut sources = Vec::new();
                let emitted = captured.files(&entry, at..=at, |kind, blocks| {
                    sources.push((kind.clone(), blocks));
                    Ok(())
                });
                match emitted {
                    Err(error) if !joined && error.kind() == crate::ErrorKind::Unavailable => {}
                    Err(error) => failures
                        .push(format!("{name}: a history capture's sources at W: {error:?}")),
                    // reason: once joined, the executed history is the store's own below W.
                    Ok(_) if joined => {}
                    Ok(_) => {
                        for (kind, blocks) in &sources {
                            let (file, sound) = match kind {
                                crate::file::Storage::Changes(_) => (
                                    "changes",
                                    *blocks.end() <= STARTING || *blocks.start() > WARP as u32,
                                ),
                                crate::file::Storage::Snapshot(_) => (
                                    "snapshot",
                                    match *blocks.start() {
                                        block if block >= WARP as u32 => true,
                                        STARTING => case.starting == expected,
                                        0 => expected.is_none(),
                                        _ => false,
                                    },
                                ),
                            };
                            if !sound {
                                failures.push(format!(
                                    "{name}: a history capture's source at W: {file} {blocks:?}"
                                ));
                            }
                        }
                    }
                }
            }
            drop(captured);
            match crate::proof::produce::interval(&store, at..=at, &entries, None) {
                Err(error) if !joined && error.kind() == crate::ErrorKind::Unavailable => {}
                Err(error) => failures.push(format!("{name}: an interval proof at W: {error:?}")),
                Ok(proof) => {
                    if let Err(error) = proof.verify(store.chain(), &budget) {
                        failures.push(format!(
                            "{name}: an interval proof at W does not verify: {error:?}"
                        ));
                    }
                }
            }
            let state = store.state_at(headers[at as usize].hash(), TrieCacheContext::Trusted);
            match &state {
                Err(error) => {
                    failures.push(format!(
                        "{name}: the SDK state at W refuses a kept entry: {error:?}"
                    ));
                }
                Ok(state) => {
                    let read = state.storage(&case.key);
                    match &read {
                        Ok(found) if *found != expected => {
                            failures.push(format!("{name}: the SDK state at W: {read:?}"));
                        }
                        Err(error) => failures.push(format!(
                            "{name}: the SDK state at W refuses a kept entry: {error:?}"
                        )),
                        _ => {}
                    }
                    let mut args = sp_state_machine::IterArgs::default();
                    args.prefix = Some(&case.key);
                    let keys =
                        state.keys(args).and_then(|keys| keys.collect::<Result<Vec<_>, _>>());
                    match &keys {
                        Ok(keys)
                            if *keys
                                != Vec::from_iter(expected.as_ref().map(|_| case.key.clone())) =>
                        {
                            failures.push(format!("{name}: an SDK key scan at W: {keys:?}"));
                        }
                        Err(error) => failures.push(format!(
                            "{name}: an SDK key scan at W refuses a kept entry: {error:?}"
                        )),
                        _ => {}
                    }
                }
            }
        }
    };
    // reason: a transient join reaches only the range recorded first, below W's predecessor;
    // readers at W read W's interval, readers at the validated block the prefix.
    if !transient {
        read("unjoined", WARP as u32, failures);
    }
    // reason: the genesis execution starts only to join.
    let genesis_execution = Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let mut genesis_run =
        crate::execution::Run::new(Arc::clone(&genesis_execution), 1 << 20).unwrap();
    execute(
        &genesis_execution,
        &mut genesis_run,
        &headers,
        1..STARTING + 1,
        &|number| match number {
            STARTING => cases
                .iter()
                .filter_map(|case| Some((case.key.clone(), Some(case.starting.clone()?))))
                .collect(),
            _ => Vec::new(),
        },
        &[BLOCKS_PER_FILE - 1],
    );
    if transient {
        assert_eq!(
            store.validated().unwrap(),
            Some(RECORDED),
            "the execution below joins the starting state's first recorded range"
        );
        read("transient", WARP as u32, failures);
        read("transient", RECORDED, failures);
        execute(&execution, &mut run, &headers, RECORDED + 1..WARP as u32, &writes, &[]);
    }
    assert_eq!(
        store.validated().unwrap(),
        Some(WARP as u32 - 1),
        "the execution below joins the starting state's execution"
    );
    read("joined", WARP as u32, failures);
    // reason: executing W from its predecessor reaches W's own state, and its join merges the
    // validated prefix with W's interval.
    execute(
        &execution,
        &mut run,
        &headers,
        WARP as u32..WARP as u32 + 1,
        &|_| cases.iter().map(|case| (case.key.clone(), case.warp.clone())).collect(),
        &[],
    );
    assert_eq!(
        store.validated().unwrap(),
        Some(WARP as u32),
        "the starting state's execution through W merges the two intervals"
    );
    read("merged", WARP as u32, failures);
    drop((run, genesis_run, genesis_execution, execution));
}

/// Executes `blocks` on `run` over `headers`, each block writing `changes(number)` to main
/// storage and reaching its header's state root, and records after each block `records` names
/// and after the last.
fn execute(
    execution: &Arc<Backend>,
    run: &mut crate::execution::Run,
    headers: &[spec::Header],
    blocks: core::ops::Range<u32>,
    changes: &dyn Fn(u32) -> sp_state_machine::StorageCollection,
    records: &[u32],
) {
    for number in blocks {
        let main = changes(number);
        let index = number as usize;
        let state =
            execution.state_at(headers[index - 1].hash(), TrieCacheContext::Trusted).unwrap();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        drop(state);
        assert_eq!(root, headers[index].state_root, "block {number}");
        run.apply_raw(
            headers[index].hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: main,
                child_storage_changes: Vec::new(),
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            Vec::new(),
            StateVersion::V1,
        )
        .unwrap();
        if records.contains(&number) {
            run.record().unwrap();
        }
    }
    run.record().unwrap();
}

/// A captured parent keeps serving its authenticated root after its backend is dropped.
#[test]
fn captured_execution_parent_outlives_the_backend() {
    let (_directory, store, backend) = starting();
    let expected = store.state().unwrap().storage(sp_storage::well_known_keys::CODE).unwrap();
    let state = backend.state_at_current();
    assert!(expected.is_some());
    drop((backend, store));
    assert_eq!(state.storage(sp_storage::well_known_keys::CODE).unwrap(), expected);
}

/// A real host trie read records its storage cause before the executor erases the host panic.
#[test]
fn missing_execution_node_is_not_a_refusal() {
    let (_directory, store, backend) = starting();
    let expected = store.chain().genesis().state_root;
    let code = wat::parse_str(
        r#"(module
        (import "env" "ext_storage_get_version_1" (func $get (param i64) (result i64)))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "a")
        (func (export "read") (param i32 i32) (result i64)
            i64.const 4294967296 call $get drop i64.const 0))"#,
    )
    .unwrap();
    let runtime = RuntimeCode {
        code_fetcher: &WrappedRuntimeCode(code.as_slice().into()),
        heap_pages: None,
        hash: sp_core::hashing::blake2_256(&code).to_vec(),
    };
    backend.clear_nodes();
    let state = backend.state_at_current();
    let mut overlay = OverlayedChanges::default();
    let mut ext = Ext::new(&mut overlay, &state, None);
    let _unwind = sp_panic_handler::AbortGuard::force_unwind();
    let result = crate::chain::tests::executor()
        .call(&mut ext, &runtime, "read", &[], CallContext::Onchain)
        .0
        .unwrap_err();
    assert!(
        matches!(
            result,
            sc_executor::error::Error::RuntimePanicked(_)
                | sc_executor::error::Error::AbortedDueToPanic(_)
                | sc_executor::error::Error::AbortedDueToTrap(_)
        ),
        "{result:?}"
    );
    {
        let errors = backend.errors();
        let storage = errors.lock();
        let error = storage
            .storage
            .as_ref()
            .expect("Nodes must save the storage error before the host trap");
        assert!(
            matches!(error, crate::StoreError::MissingNode { hash } if *hash == expected),
            "{error:?}"
        );
    }
    let missing = sp_core::H256::repeat_byte(7);
    assert_ne!(missing, expected);
    assert_eq!(
        sp_state_machine::TrieBackendStorage::<sp_runtime::traits::BlakeTwo256>::get(
            state.as_trie_backend().backend_storage(),
            &missing,
            hash_db::EMPTY_PREFIX,
        ),
        Err(shukuzo_core::error::report(&crate::StoreError::MissingNode { hash: missing }))
    );
    let errors = backend.errors();
    let first = errors.lock();
    let first = first.storage.as_ref().unwrap();
    assert!(
        matches!(first, crate::StoreError::MissingNode { hash } if *hash == expected),
        "the first storage error stays: {first:?}"
    );
}

/// Native negative counts can become live again without replacing their node bytes with empties.
#[test]
fn execution_commit_preserves_native_negative_refcounts() {
    let (_directory, store, backend) = starting();
    let root = store.chain().genesis().state_root;
    let _run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let bytes = backend
        .blockchain
        .execution
        .read()
        .nodes
        .node(&root, &hash_db::EMPTY_PREFIX)
        .unwrap()
        .unwrap();
    {
        let scratch = backend.scratch.lock();
        let mut state = backend.blockchain.execution.write();
        let mut removed = sp_state_machine::BackendTransaction::default();
        removed.remove(&root, hash_db::EMPTY_PREFIX);
        removed.remove(&root, hash_db::EMPTY_PREFIX);
        state.nodes = scratch.as_ref().unwrap().apply(&state.nodes, removed).unwrap();
        assert_eq!(state.nodes.raw(&root, &hash_db::EMPTY_PREFIX).unwrap().1, -1_i32);
    }
    let header = history::child(store.chain().genesis(), root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, store.chain().genesis_hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let mut transaction =
        sp_state_machine::BackendTransaction::<sp_runtime::traits::BlakeTwo256>::default();
    transaction.emplace(root, hash_db::EMPTY_PREFIX, bytes.clone());
    transaction.emplace(root, hash_db::EMPTY_PREFIX, bytes.clone());
    backend.commit(&header.hash(), &root, transaction, Vec::new()).unwrap();
    let state = backend.blockchain.execution.read();
    assert_eq!(state.nodes.node(&root, &hash_db::EMPTY_PREFIX).unwrap(), Some(bytes));
    assert_eq!(state.nodes.raw(&root, &hash_db::EMPTY_PREFIX).unwrap().1, 1_i32);
}

/// A committed deletion frees its physical node bytes instead of leaving a zero-count history.
#[test]
fn execution_discards_unreferenced_node_bytes() {
    let (_directory, store, backend) = starting();
    let _run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let old = store.chain().genesis().state_root;
    assert!(
        backend
            .blockchain
            .execution
            .read()
            .nodes
            .node(&old, &hash_db::EMPTY_PREFIX)
            .unwrap()
            .is_some()
    );
    let main = vec![(b"more".to_vec(), Some(vec![42; 64]))];
    let state = backend.state_at_current();
    let (root, transaction) = state.storage_root(
        main.iter().map(|(key, value)| (&key[..], value.as_deref())),
        StateVersion::V1,
    );
    drop(state);
    let header = history::child(store.chain().genesis(), root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, store.chain().genesis_hash()).unwrap();
    operation.update_db_storage(transaction.clone()).unwrap();
    operation.update_storage(main, Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    backend.commit(&header.hash(), &root, transaction, Vec::new()).unwrap();
    assert!(
        backend.blockchain.execution.read().nodes.raw(&old, &hash_db::EMPTY_PREFIX).is_none(),
        "zero-count node bytes must not accumulate across recorded ranges"
    );
    assert!(
        backend
            .blockchain
            .execution
            .read()
            .nodes
            .node(&old, &hash_db::EMPTY_PREFIX)
            .unwrap()
            .is_none(),
        "a removed node must also be absent from the cache"
    );
}

/// A native transaction may contain inert zero rows which keys() deliberately omits.
#[test]
fn execution_discards_zero_delta_node_bytes() {
    let (_directory, store, backend) = starting();
    let _run = crate::execution::Run::new(Arc::clone(&backend), 1 << 20).unwrap();
    let root = store.chain().genesis().state_root;
    let header = history::child(store.chain().genesis(), root);
    let mut transaction =
        sp_state_machine::BackendTransaction::<sp_runtime::traits::BlakeTwo256>::default();
    let transient = transaction.insert(hash_db::EMPTY_PREFIX, &[42; 64]);
    transaction.remove(&transient, hash_db::EMPTY_PREFIX);
    assert_eq!(transaction.raw(&transient, hash_db::EMPTY_PREFIX).unwrap().1, 0);
    assert!(transaction.keys().is_empty());
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, store.chain().genesis_hash()).unwrap();
    operation.update_db_storage(Default::default()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    backend.commit(&header.hash(), &root, transaction, Vec::new()).unwrap();
    assert!(
        backend.blockchain.execution.read().nodes.raw(&transient, &hash_db::EMPTY_PREFIX).is_none(),
        "a zero delta must not add unreachable bytes to the live trie"
    );
}

/// Execution and extraction share the update and its captured old Values.
#[test]
fn repeated_execution_root_requests_share_one_update() {
    thread_local! { static UPDATES: core::cell::Cell<u32> = const { core::cell::Cell::new(0) }; }
    fn observe(event: &'static str, start: bool) {
        if event == "update" && start {
            UPDATES.with(|count| count.set(count.get() + 1));
        }
    }
    let (_directory, _store, backend) = starting();
    let _scope = backend.scope();
    let state = backend.state_at_current();
    Store::observe_roots(Some(observe));
    let request = || {
        state.full_storage_root(
            [(b"key".as_slice(), Some(b"value".as_slice()))].into_iter(),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        )
    };
    let (first, mut first_records) = request();
    let (second, mut second_records) = request();
    Store::observe_roots(None);
    assert_eq!(first, second);
    assert_eq!(first_records.drain(), second_records.drain());
    assert_eq!(UPDATES.with(|count| count.get()), 1);
}

/// A block's second root request over its parent continues the first request's update, and its
/// root is the root the SDK computes over the parent's state with that delta.
#[test]
fn second_execution_root_continues_the_first() {
    thread_local! { static CONTINUED: core::cell::Cell<u32> = const { core::cell::Cell::new(0) }; }
    fn observe(event: &'static str, start: bool) {
        if event == "continued update" && start {
            CONTINUED.with(|count| count.set(count.get() + 1));
        }
    }
    let (_directory, _store, backend) = starting();
    let _scope = backend.scope();
    let state = backend.state_at_current();
    let request = |delta: &[(&[u8], Option<&[u8]>)]| {
        state
            .full_storage_root(
                delta.iter().copied(),
                core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
                StateVersion::V1,
            )
            .0
    };
    let first: &[(&[u8], Option<&[u8]>)] = &[(b"first", Some(b"one")), (b"kept", Some(b"two"))];
    let second: &[(&[u8], Option<&[u8]>)] = &[
        (b"first", Some(b"changed")),
        (b"kept", Some(b"two")),
        (b"second", Some(b"three")),
        (sp_storage::well_known_keys::HEAP_PAGES, None),
    ];
    Store::observe_roots(Some(observe));
    let _ = request(first);
    let root = request(second);
    Store::observe_roots(None);
    assert_eq!(CONTINUED.with(|count| count.get()), 1, "the second request continues the first");
    let (_, genesis) = Request::new(
        &spec::small(&[spec::small_genesis()]),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let parent = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        genesis,
        StateVersion::V1,
    ));
    assert_eq!(
        root,
        parent
            .full_storage_root(
                second.iter().copied(),
                core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
                StateVersion::V1,
            )
            .0
    );
}

#[test]
fn preparation_backend_refuses_store_mutations() {
    let (_directory, store, _execution) = starting();
    let backend = crate::prepare::Backend::new(Arc::clone(&store));
    let before =
        (store.core().writes.database_bytes.get(), store.core().writes.history_bytes.get());
    let hash = store.chain().genesis_hash();
    let read_only = |result: sp_blockchain::Result<_>| matches!(result, Err(sp_blockchain::Error::Backend(message)) if message == "preparation backend is read-only");
    assert!(read_only(backend.begin_operation().map(drop)));
    let mut operation = store.begin_operation().unwrap();
    assert!(backend.begin_state_operation(&mut operation, hash).is_err());
    assert!(backend.commit_operation(operation).is_err());
    assert!(backend.finalize_block(hash, None).is_err());
    assert!(backend.append_justification(hash, (*b"TEST", vec![1])).is_err());
    assert!(
        AuxStore::insert_aux(backend.as_ref(), &[(b"no".as_slice(), b"write".as_slice())], &[])
            .is_err()
    );
    assert!(read_only(backend.revert(1, false).map(drop)));
    assert!(backend.remove_leaf_block(hash).is_err());
    assert!(backend.offchain_storage().is_none());
    assert_eq!(AuxStore::get_aux(store.as_ref(), b"no").unwrap(), None);
    assert_eq!(
        (store.core().writes.database_bytes.get(), store.core().writes.history_bytes.get()),
        before
    );
}

#[test]
fn preparation_scope_drops_results_on_refusal_and_unwind() {
    enum End {
        Drop,
        Refused,
        Unwind,
    }
    let (_directory, store, _execution) = starting();
    let backend = crate::prepare::Backend::new(Arc::clone(&store));
    let _lock = backend.lock();
    for ending in [End::Drop, End::Refused, End::Unwind] {
        let scope = backend.scope();
        let state =
            backend.state_at(store.chain().genesis_hash(), TrieCacheContext::Untrusted).unwrap();
        let (root, transaction) = state.full_storage_root(
            [(b"key".as_slice(), Some(b"value".as_slice()))].into_iter(),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        assert_eq!(store.root_results_held(), 1);
        assert_eq!(store.active_preparations(), 1);
        match ending {
            End::Drop => drop(scope),
            End::Refused => {
                let changes = sp_state_machine::StorageChanges {
                    main_storage_changes: vec![(b"key".to_vec(), Some(b"different".to_vec()))],
                    child_storage_changes: Vec::new(),
                    offchain_storage_changes: Default::default(),
                    transaction,
                    transaction_storage_root: root,
                    transaction_index_changes: Vec::new(),
                };
                assert!(matches!(
                    scope.finish(state.root(), &changes, StateVersion::V1),
                    Err(error) if error.kind() == crate::ErrorKind::Source
                ));
            }
            End::Unwind => {
                assert!(
                    std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || {
                        let _scope = scope;
                        panic!("refuse after checked root request");
                    }))
                    .is_err()
                );
            }
        }
        // reason: a captured State must see the emptied scope before that State itself drops.
        assert_eq!(store.root_results_held(), 0);
        assert_eq!(store.active_preparations(), 0);
        drop(state);
    }
}

#[test]
fn unclaimed_prepared_result_drops_before_import_unlocks() {
    let (_directory, store, _execution) = starting();
    let backend = crate::prepare::Backend::new(Arc::clone(&store));
    let _lock = backend.lock();
    let scope = backend.scope();
    let state =
        backend.state_at(store.chain().genesis_hash(), TrieCacheContext::Untrusted).unwrap();
    let (root, transaction) = state.full_storage_root(
        [(b"key".as_slice(), Some(b"value".as_slice()))].into_iter(),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    let changes = sp_state_machine::StorageChanges {
        main_storage_changes: vec![(b"key".to_vec(), Some(b"value".to_vec()))],
        child_storage_changes: Vec::new(),
        transaction,
        transaction_storage_root: root,
        offchain_storage_changes: Default::default(),
        transaction_index_changes: Vec::new(),
    };
    let prepared = scope.finish(state.root(), &changes, StateVersion::V1).unwrap();
    assert_eq!(store.active_preparations(), 0);
    let publication = backend.publish(&sp_core::H256::repeat_byte(9), prepared);
    assert_eq!(store.root_results_held(), 1);
    drop(publication);
    assert_eq!(store.root_results_held(), 0);
    assert!(store.core().preparing.is_locked());
}

/// A streamed warp target imports only the completed state its preparation handed over for its
/// own hash, through Storage holding exactly that state's `:code`; missing input leaves the
/// code-only root the Client refuses, and another hash or code refuses before any write.
#[test]
fn streamed_target_refuses_missing_or_mismatched_hash() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = generated_store(directory.path(), None);
    // The target's state holds a key beside the code, so its root is not the code-only root.
    let mut storage = storage;
    let _ = storage.top.insert(b"kept".to_vec(), vec![7; 64]);
    let source = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
        storage.clone(),
        StateVersion::V1,
    ));
    let mut headers = vec![store.chain().genesis().clone()];
    for _ in 0..4 {
        headers.push(history::child(headers.last().unwrap(), *source.root()));
    }
    let target = headers[4].clone();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[crate::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification::justification(&target, &[key], 1, 0),
        }])
        .unwrap();
    let pool = crate::execution::Pool::new(&store, target.clone(), 1 << 20).unwrap();
    pool.insert(
        &crate::execution::Response::whole(source.backend_storage(), &target.state_root).unwrap(),
    )
    .unwrap();
    let completed = Arc::new(pool.complete().unwrap());
    let code = storage.top[sp_storage::well_known_keys::CODE].clone();
    let only = |code: Vec<u8>| sp_storage::Storage {
        top: [(sp_storage::well_known_keys::CODE.to_vec(), code)].into(),
        children_default: Default::default(),
    };
    let preparation = crate::prepare::Backend::new(Arc::clone(&store));
    // Without a handed state the operation's root is the code-only root, which Client refuses.
    let mut operation = store.begin_operation().unwrap();
    assert_ne!(
        operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap(),
        target.state_root
    );
    drop(operation);
    // A handoff for another hash, other code or other keys refuses.
    for (hash, storage) in [
        (sp_core::H256::repeat_byte(9), only(code.clone())),
        (target.hash(), only(vec![0; 8])),
        (target.hash(), {
            let mut storage = only(code.clone());
            let _ = storage.top.insert(b"extra".to_vec(), vec![1]);
            storage
        }),
    ] {
        let _handed = preparation.hand_received(&hash, Arc::clone(&completed));
        let mut operation = store.begin_operation().unwrap();
        assert!(matches!(
            operation.reset_storage(storage, StateVersion::V1),
            Err(sp_blockchain::Error::InvalidState)
        ));
    }
    // A state bound to the target cannot import another block.
    {
        let _handed = preparation.hand_received(&target.hash(), Arc::clone(&completed));
        let mut operation = store.begin_operation().unwrap();
        assert_eq!(
            operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap(),
            target.state_root
        );
        operation
            .set_block_data(headers[3].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        assert!(store.commit_operation(operation).is_err());
    }
    assert_eq!(store.info().finalized_state, None);
    let _handed = preparation.hand_received(&target.hash(), Arc::clone(&completed));
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let state = store.state_at(target.hash(), TrieCacheContext::Trusted).unwrap();
    assert_eq!(state.storage(sp_storage::well_known_keys::CODE).unwrap(), Some(code));
    assert_eq!(
        state.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
        source.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>()
    );
}

/// Executed history recorded at or below the history head joins its keys' file ranges in their
/// flat rows. The execution from genesis writes a key at block 1, in file range 0, and deletes it
/// at block 33, in range 1, so the warp state at 40 holds no row of it but the one that joining
/// gives it; a read at block 32, whose range holds only the later deletion, takes that row's
/// range 0 and answers from the range's snapshot at 31.
#[test]
fn executed_history_below_the_history_head_joins_its_keys_ranges() {
    // reason: an execution records each file range it completes, and its last one at its end.
    executed_below_the_warp_target(&[31]);
}

/// The store's public `Run` executes past a file range's end it has not recorded, and one
/// `record` then covers blocks 1 to 39 across the boundary at 32. Its files must read back, or the
/// record must refuse: today its writer declares one Merkle `Changes(1..=39)` that its own reader
/// refuses as an invalid physical range (FD-4a item 3; the node records every range end, so only
/// a direct caller of `Run` reaches this).
#[test]
fn one_record_across_a_file_range_boundary_writes_files_its_reader_reads() {
    executed_below_the_warp_target(&[]);
}

/// Executes blocks 1 to 39 below a warp target at 40, recording after each block `records` names
/// and at the end, then reads the key the execution wrote at 1 and deleted at 33.
fn executed_below_the_warp_target(records: &[usize]) {
    const WARP: usize = 40;
    let key = b"joined by execution".to_vec();
    let value = vec![7; 40];
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = generated_store(directory.path(), None);
    let mut written = storage.top.clone();
    let _ = written.insert(key.clone(), value.clone());
    let written =
        <sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root(written);
    let mut headers = vec![store.chain().genesis().clone()];
    for number in 1..=WARP {
        let root = match number {
            1..33 => written,
            _ => headers[0].state_root,
        };
        headers.push(history::child(headers.last().unwrap(), root));
    }
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, WARP, storage.clone(), &signer);
    let execution = Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    for number in 1..WARP {
        let main = match number {
            1 => vec![(key.clone(), Some(value.clone()))],
            33 => vec![(key.clone(), None)],
            _ => Vec::new(),
        };
        let state =
            execution.state_at(headers[number - 1].hash(), TrieCacheContext::Trusted).unwrap();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        drop(state);
        assert_eq!(root, headers[number].state_root);
        run.apply_raw(
            headers[number].hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: main,
                child_storage_changes: Vec::new(),
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            Vec::new(),
            StateVersion::V1,
        )
        .unwrap();
        if records.contains(&number) {
            run.record().unwrap();
        }
    }
    run.record().unwrap();
    assert_eq!(store.validated().unwrap(), Some(WARP as u32 - 1));
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&key).into_owned());
    let read = |number: u32| {
        let (row, _) = crate::import::history::point::tests::exact(
            store.core(),
            &store.chain().genesis_hash(),
            &entry,
            &key,
            number,
            &crate::store::Hold::Work(store.core().lease(number)),
            crate::import::history::point::Absent::Captured(None),
            crate::import::history::point::Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        row.unwrap().map(|row| {
            let value = crate::file::storage(row.payload()).unwrap();
            (row.block, value.map(|value| value.bytes.to_vec()))
        })
    };
    assert_eq!(read(1), Some((1, Some(value.clone()))), "range 0's own Keys");
    assert_eq!(read(32), Some((1, Some(value))), "the joined row keeps the write");
    assert_eq!(read(35), Some((33, None)), "deleted at 33");
    // reason: a store keeping every entry answers `state_at` and its scans from the intervals, so
    // no ordinary read derives the files generation's timeline (L-AVAIL-1).
    for number in [1, 31, 32, 35, 39] {
        let state = store.state_at(headers[number].hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(
            state.storage(&key).unwrap().is_some(),
            (1..33).contains(&number),
            "block {number}"
        );
        assert!(state.pairs(Default::default()).unwrap().count() > 0);
    }
    // reason: interval proofs and Index preparation reconstruct the validated prefix below W
    // before validation reaches W.
    let published = store.core().published.load_full();
    let code = shukuzo_core::merkle::Entry::Main(
        shukuzo_core::merkle::Entry::of(sp_storage::well_known_keys::CODE).into_owned(),
    );
    let catalogue = published.file_catalogue(crate::store::FileAccess::Physical).unwrap();
    for number in [1, 32, 39] {
        for entry in [&entry, &code] {
            crate::availability::prerequisite(
                &store,
                &published,
                &catalogue,
                &(number..=number),
                entry,
            )
            .unwrap();
        }
    }
    drop(published);
    crate::availability::tests::assert_intervals(&store);
    assert!(
        !crate::availability::tests::transition_into(&store, WARP as u32),
        "nothing covers the transition into W while validation is below W"
    );
    // The execution through W merges the validated prefix with W's interval.
    let state = execution.state_at(headers[WARP - 1].hash(), TrieCacheContext::Trusted).unwrap();
    let (root, transaction) = state.full_storage_root(
        core::iter::empty::<(&[u8], Option<&[u8]>)>(),
        core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    drop(state);
    assert_eq!(root, headers[WARP].state_root);
    run.apply_raw(
        headers[WARP].hash(),
        sp_state_machine::StorageChanges {
            main_storage_changes: Vec::new(),
            child_storage_changes: Vec::new(),
            offchain_storage_changes: Default::default(),
            transaction,
            transaction_storage_root: root,
            transaction_index_changes: Vec::new(),
        },
        Vec::new(),
        StateVersion::V1,
    )
    .unwrap();
    run.record().unwrap();
    assert_eq!(store.validated().unwrap(), Some(WARP as u32));
    assert_eq!(read(35), Some((33, None)), "deleted at 33 after the merge");
    crate::availability::tests::assert_intervals(&store);
    assert!(
        crate::availability::tests::transition_into(&store, WARP as u32),
        "the transition into W is covered once validation reaches W"
    );
}

/// A starting state leased below a window that finality then raises past its file range keeps
/// the bodies its execution reads; once the execution records past the window's first block,
/// pruning returns the store to its window.
#[test]
fn pruning_keeps_a_leased_execution_below_the_risen_window() {
    const WINDOW: u32 = 26;
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = generated_store(
        directory.path(),
        Some(crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(WINDOW),
            blocks: core::num::NonZeroU32::new(WINDOW),
        }),
    );
    let target = 75;
    let root = store.chain().genesis().state_root;
    let mut headers = vec![store.chain().genesis().clone()];
    while headers.len() <= target as usize {
        headers.push(history::child(headers.last().unwrap(), root));
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, target as usize, storage, &key);
    let first = store.window().start;
    assert_eq!(first, target - WINDOW + 1);
    store.close_all().unwrap();
    let (proof, _) = {
        let source = store.state().unwrap();
        sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            source.as_trie_backend(),
            usize::MAX,
            &[],
        )
        .unwrap()
    };
    let execution = Backend::received(Arc::clone(&store), first)
        .unwrap()
        .expect("the window's first block")
        .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
        .unwrap();
    // Finality raises the window past the whole file range holding the starting state.
    let mut head = headers[target as usize].clone();
    while store.window().start <= 2 * store.chain().blocks_per_file() + 5 {
        let child = history::child(&head, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    let risen = store.window().start;
    let range_end = 2 * store.chain().blocks_per_file() - 1;
    assert!(first <= range_end && range_end < risen && risen < target);
    store.close_all().unwrap();
    assert!(
        store.leased_body(first + 1).unwrap().is_some(),
        "pruning removed a body the leased execution reads"
    );
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    for number in first + 1..=target {
        let index = number as usize;
        run.apply_raw(
            headers[index].hash(),
            empty_changes(&execution, &headers[index - 1]),
            Vec::new(),
            StateVersion::V1,
        )
        .unwrap();
        if number == range_end {
            run.record().unwrap();
            store.close_all().unwrap();
            assert!(
                store.leased_body(range_end).unwrap().is_some(),
                "a recorded range end below the window keeps its execution's inputs"
            );
        }
    }
    run.record().unwrap();
    assert_eq!(store.validated().unwrap(), Some(target));
    // reason: pruning keeps from the lower of the window's first block and the lowest lease.
    assert!(
        store.core().leased().is_some_and(|leased| leased >= risen),
        "the execution has passed the window's first block, so pruning is back inside its window"
    );
    drop((run, execution));
    assert_eq!(store.core().leased(), None);
    store.close_all().unwrap();
    assert!(store.leased_body(risen).unwrap().is_some());
}

/// The blocks of a file range in the chain below.
const BELOW_FILE: u32 = 32;
/// The starting state: the received state an execution from below the warp target starts at.
const BELOW_STARTING: u32 = BELOW_FILE;
/// The warp target: four file ranges above the starting state, eight blocks into the fifth.
const BELOW_WARP: u32 = 4 * BELOW_FILE + 8;

fn below_key(name: &str, account: u8) -> Vec<u8> {
    [frame_decode::storage::encode_storage_key_prefix("Kept", name).as_slice(), &[account; 32]]
        .concat()
}

/// The `Kept.Events` value of `block`: one event naming an account derived from the block.
fn below_event(block: u32) -> Vec<u8> {
    let mut account = [7_u8; 32];
    account[..4].copy_from_slice(&block.to_le_bytes());
    (parity_scale_codec::Compact(1_u32), 1_u8, (0_u8, 0_u8, account), Vec::<[u8; 32]>::new())
        .encode()
}

/// Block `number`'s writes: the starting state brings a runtime indexing the accounts its maps
/// and events name; account 3 enters through `Written` in the first range and is written nowhere
/// after, so the range that sets and removes it in `Second` reads its parent state from a range
/// two ranges below it; account 5 enters through `Second` in the first range and leaves in the
/// second; events land every fourth block.
fn below_changes(number: u32) -> sp_state_machine::StorageCollection {
    let mut changes = Vec::new();
    if number == BELOW_STARTING {
        changes.push((
            sp_core::storage::well_known_keys::CODE.to_vec(),
            Some(crate::close::tests::kept_event_runtime("Events")),
        ));
        changes.push((below_key("Written", 1), Some(1_u32.encode())));
        changes.push((below_key("Second", 2), Some(2_u32.encode())));
    }
    match number {
        40 => changes.push((below_key("Written", 3), Some(40_u32.encode()))),
        41 => changes.push((below_key("Second", 5), Some(41_u32.encode()))),
        66 => changes.push((below_key("Second", 5), None)),
        70 => changes.push((below_key("Second", 4), Some(70_u32.encode()))),
        100 => changes.push((below_key("Second", 3), Some(100_u32.encode()))),
        101 => changes.push((below_key("Second", 3), None)),
        _ => {}
    }
    if number >= BELOW_STARTING && number.is_multiple_of(4) {
        let key = frame_decode::storage::encode_storage_key_prefix("Kept", "Events").to_vec();
        changes.push((key, Some(below_event(number))));
    }
    changes
}

/// A store keeping every entry, imported at the warp target over the chain whose blocks write
/// [`below_changes`], with its head a range above it.
struct Below {
    directory: shukuzo_test_utils::directory::Scratch,
    pruning: Option<crate::pruning::Pruning>,
    store: Arc<Store>,
    storage: sp_storage::Storage,
    headers: Vec<spec::Header>,
    starting: sp_state_machine::InMemoryBackend<sp_runtime::traits::BlakeTwo256>,
}

/// A fresh generated-chain store with 32-block files and its genesis storage.
fn generated_store(
    directory: &std::path::Path,
    pruning: Option<crate::pruning::Pruning>,
) -> (Arc<Store>, sp_storage::Storage) {
    let (chain, storage) = Request::new(
        &generated::document(&[(generated::genesis().hash(), 0)]),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let store = Store::open(
        directory,
        chain,
        Vec::new(),
        pruning,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    (store, storage)
}

fn below() -> Below {
    below_with(None, 5 * BELOW_FILE + 1)
}

/// The chain of [`below`] in a store keeping the last `blocks` blocks, or every block, with its
/// head at `head`.
fn below_with(blocks: Option<core::num::NonZeroU32>, head_at: u32) -> Below {
    below_pruned(
        blocks.map(|blocks| crate::pruning::Pruning { states: Some(blocks), blocks: Some(blocks) }),
        head_at,
    )
}

/// The chain of [`below`] in a store keeping what `pruning` keeps, with its head at `head`.
fn below_pruned(pruning: Option<crate::pruning::Pruning>, head_at: u32) -> Below {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, storage) = generated_store(directory.path(), pruning.clone());
    let mut headers = vec![store.chain().genesis().clone()];
    let mut state = storage.clone();
    let mut starting = None;
    let mut root = store.chain().genesis().state_root;
    for number in 1..=BELOW_WARP {
        let changes = below_changes(number);
        if !changes.is_empty() {
            for (key, value) in changes {
                let _ = match value {
                    Some(value) => state.top.insert(key, value),
                    None => state.top.remove(&key),
                };
            }
            let backend =
                sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
                    state.clone(),
                    StateVersion::V1,
                ));
            root = *backend.root();
            if number == BELOW_STARTING {
                starting = Some(backend);
            }
        }
        headers.push(history::child(headers.last().unwrap(), root));
    }
    let warp = BELOW_WARP as usize;
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    import_warp(&store, &headers, warp, state, &signer);
    let mut head = headers[warp].clone();
    while head.number < head_at {
        let child = history::child(&head, head.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        // reason: a proof above the warp target ends its finality path at a justified block.
        let justifications = (child.number == head_at).then(|| {
            sp_runtime::Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                parity_scale_codec::Encode::encode(&justification::justification(
                    &child,
                    core::slice::from_ref(&signer),
                    1,
                    0,
                )),
            ))
        });
        operation
            .set_block_data(
                child.clone(),
                Some(Vec::new()),
                None,
                justifications,
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    store.close_all().unwrap();
    Below {
        directory,
        pruning,
        store,
        storage,
        headers,
        starting: starting.expect("the starting state writes"),
    }
}

impl Below {
    /// Executes blocks 1 to the starting state from genesis, recording at the range end below it.
    fn genesis(&self) {
        let execution = Backend::genesis(Arc::clone(&self.store), &self.storage).unwrap();
        let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
        execute(
            &execution,
            &mut run,
            &self.headers,
            1..BELOW_STARTING + 1,
            &below_changes,
            &[BELOW_FILE - 1],
        );
    }

    /// Executes blocks from the starting state to the block below the warp target from its
    /// received state, recording at each range end.
    fn starting(&self) {
        let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            &self.starting,
            usize::MAX,
            &[],
        )
        .unwrap();
        let execution = Backend::received(Arc::clone(&self.store), BELOW_STARTING)
            .unwrap()
            .expect("a starting state below the warp target")
            .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
            .unwrap();
        let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
        execute(
            &execution,
            &mut run,
            &self.headers,
            BELOW_STARTING + 1..BELOW_WARP,
            &below_changes,
            &[2 * BELOW_FILE - 1, 3 * BELOW_FILE - 1, 4 * BELOW_FILE - 1],
        );
    }

    /// An execution from the received state at `starting`, the state the chain's blocks through
    /// it write.
    fn received(&self, starting: u32) -> Arc<Backend> {
        let mut storage = self.storage.clone();
        for number in 1..=starting {
            for (key, value) in below_changes(number) {
                let _ = match value {
                    Some(value) => storage.top.insert(key, value),
                    None => storage.top.remove(&key),
                };
            }
        }
        let state = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
            storage,
            StateVersion::V1,
        ));
        let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            &state,
            usize::MAX,
            &[],
        )
        .unwrap();
        Backend::received(Arc::clone(&self.store), starting)
            .unwrap()
            .expect("a starting state below the warp target")
            .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
            .unwrap()
    }

    /// Drops the store and opens it again from its directory.
    fn reopen(self) -> Self {
        let Self { directory, pruning, store, storage, headers, starting } = self;
        drop(store);
        let (store, _) = generated_store(directory.path(), pruning.clone());
        Self { directory, pruning, store, storage, headers, starting }
    }
}

/// The rows of `table` in `store`'s database.
fn rows(
    store: &Store,
    table: redb::TableDefinition<'_, (crate::file::Kind, u32), crate::file::Record>,
) -> BTreeMap<(crate::file::Kind, u32), crate::file::Record> {
    store
        .core()
        .db
        .begin_read()
        .unwrap()
        .open_table(table)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, record) = row.unwrap();
            (key.value(), record.value())
        })
        .collect()
}

/// The index changes files `store` publishes: their ranges and content-named files.
fn index_files(
    store: &Store,
) -> BTreeMap<(crate::file::Kind, u32), (crate::file::Range, crate::File)> {
    rows(store, crate::store::FILES)
        .into_iter()
        .filter(|((kind, _), _)| {
            matches!(
                kind,
                crate::file::Kind::Storage(crate::file::Storage::Changes(
                    shukuzo_core::merkle::Entry::Index(_)
                ))
            )
        })
        .map(|(key, record)| (key, (record.range, record.file)))
        .collect()
}

fn first(store: &Store) -> Option<u32> {
    crate::store::metadata_row(
        &store.core().db.begin_read().unwrap().open_table(crate::store::METADATA).unwrap(),
        crate::store::FIRST,
    )
    .unwrap()
}

/// The view holds no record that starts below the warp target and ends above the validated
/// prefix, and every pending record is one.
fn assert_view_holds_the_validated_prefix(store: &Store) {
    let validated = store.validated().unwrap();
    let above = |record: &crate::file::Record| {
        *record.range.blocks().start() < BELOW_WARP
            && validated.is_none_or(|validated| *record.range.blocks().end() > validated)
    };
    // reason: bodies below the warp target are authenticated by their headers, not by execution.
    let state = |kind: &crate::file::Kind| {
        !matches!(
            kind,
            crate::file::Kind::Storage(crate::file::Storage::Changes(
                shukuzo_core::merkle::Entry::Extrinsics
            )) | crate::file::Kind::Chain(_)
        )
    };
    let published = rows(store, crate::store::FILES);
    assert_eq!(
        published
            .iter()
            .filter(|((kind, _), record)| state(kind) && above(record))
            .collect::<Vec<_>>(),
        Vec::<(&(crate::file::Kind, u32), &crate::file::Record)>::new(),
        "the view names an unjoined record below the warp target"
    );
    assert!(rows(store, crate::store::PENDING).values().all(above), "a pending record is joined");
}

/// The index files an execution from a starting state below the warp target derives before
/// validation joins it, its parent state read through its own records, are the files the same
/// execution derives after validation has joined its starting state: for a source key written two
/// ranges below its range, for the event source and across several ranges waiting at once.
#[test]
fn index_files_derived_before_validation_joins_equal_those_derived_after() {
    let joined = below();
    joined.genesis();
    assert_eq!(joined.store.validated().unwrap(), Some(BELOW_STARTING));
    joined.starting();
    assert_eq!(joined.store.validated().unwrap(), Some(BELOW_WARP - 1));
    let unjoined = below();
    unjoined.starting();
    assert!(unjoined.store.validated().unwrap().is_none_or(|validated| validated < BELOW_STARTING));
    for occurrence in [Occurrence::Events, Occurrence::Keys, Occurrence::Signers] {
        let logical = crate::close::tests::kept_account_index();
        let entry = unjoined.store.core().interpretation.entry(occurrence, &logical).unwrap();
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry));
        assert_eq!(
            rows(&unjoined.store, crate::store::PENDING)
                .keys()
                .filter_map(|(held, from)| (held == &kind).then_some(*from))
                .collect::<Vec<_>>(),
            [BELOW_STARTING + 1, 2 * BELOW_FILE, 3 * BELOW_FILE, 4 * BELOW_FILE],
            "each range's {occurrence:?} index waits"
        );
    }
    assert_view_holds_the_validated_prefix(&unjoined.store);
    unjoined.genesis();
    assert_eq!(unjoined.store.validated().unwrap(), Some(BELOW_WARP - 1));
    assert_view_holds_the_validated_prefix(&unjoined.store);
    let range = |files: &BTreeMap<(crate::file::Kind, u32), (crate::file::Range, crate::File)>| {
        files
            .iter()
            .filter(|((_, from), _)| (BELOW_STARTING + 1..BELOW_WARP).contains(from))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    let expected = range(&index_files(&joined.store));
    assert_eq!(expected.len(), 12);
    let found = range(&index_files(&unjoined.store));
    for (kind, from) in expected.keys() {
        assert_eq!(
            crate::close::tests::index_rows(&unjoined.store, kind, *from),
            crate::close::tests::index_rows(&joined.store, kind, *from),
            "the rows of the index file from {from}"
        );
    }
    assert_eq!(found, expected);
}

/// An index closing reads its parent's snapshot of a source entry through the execution's own
/// publication. Where no snapshot lies at the parent, the read rebuilds it from the snapshot and
/// changes below, which for an execution validation has not joined are its waiting records, named
/// by no installed publication: the rebuilt rows are those the joined history holds there.
#[test]
fn a_rebuilt_parent_snapshot_of_an_unjoined_execution_holds_the_joined_rows() {
    let parent = 2 * BELOW_FILE - 1;
    let second = shukuzo_core::merkle::Entry::Main(
        shukuzo_core::merkle::Entry::of(&frame_decode::storage::encode_storage_key_prefix(
            "Kept", "Second",
        ))
        .into_owned(),
    );
    let kind = crate::file::Kind::Storage(crate::file::Storage::Snapshot(second));
    let read = |store: &Store, through: Option<Arc<crate::store::Committed>>| {
        let mut cursor = crate::import::cursor::Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            kind.clone(),
            parent..=parent,
            0,
            crate::store::Hold::Work(store.core().lease(*(parent..=parent).start())),
        )
        .unwrap();
        if let Some(through) = through {
            cursor.read_through(through);
        }
        let mut rows = Vec::new();
        while let Some(page) = cursor
            .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap()
        {
            rows.extend(
                page.into_iter().map(|row| (row.key().to_vec(), row.block, row.payload().to_vec())),
            );
        }
        rows
    };
    let joined = below();
    joined.genesis();
    joined.starting();
    let expected = read(&joined.store, None);
    assert!(!expected.is_empty(), "the map's members at the parent");
    let unjoined = below();
    let execution = unjoined.received(BELOW_STARTING);
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    execute(
        &execution,
        &mut run,
        &unjoined.headers,
        BELOW_STARTING + 1..parent + 1,
        &below_changes,
        &[],
    );
    assert!(unjoined.store.validated().unwrap().is_none_or(|validated| validated < BELOW_STARTING));
    let own = crate::close::execution::own(&unjoined.store, &run, parent + 1).unwrap();
    assert!(
        own.published.catalogue.get(&(kind.clone(), parent)).is_none(),
        "no snapshot lies at the parent, so the read rebuilds it"
    );
    assert_eq!(read(&unjoined.store, Some(own)), expected);
}

/// A state proof's finality path ends at a justified block at or above the proven one: a store
/// whose finalized head carries no justification refuses to prove that head, and proves the
/// justified block below it.
#[test]
fn a_proof_of_an_unjustified_head_refuses() {
    let below = below();
    let store = &below.store;
    let justified = store.info().finalized_number;
    let head = store.header(store.info().finalized_hash).unwrap().unwrap();
    let child = history::child(&head, head.state_root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, head.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    store.close_all().unwrap();
    let keys = BTreeSet::from([sp_core::storage::well_known_keys::CODE.to_vec()]);
    let refused = crate::proof::produce::point(store, child.number, None, &keys, None)
        .expect_err("a proof whose finality path ends at an unjustified block");
    assert!(
        matches!(refused, crate::StoreError::UnknownJustification { block } if block == child.number),
        "{refused:?}"
    );
    assert_eq!(
        refused.kind(),
        crate::ErrorKind::Unavailable,
        "the node holds no justification for the block yet"
    );
    let _ = crate::proof::produce::point(store, justified, None, &keys, None)
        .unwrap()
        .verify(store.chain(), &crate::store::tests::budget())
        .unwrap();
}

/// The content-named files of `store`'s directory: their count and bytes.
fn held_files(store: &Store) -> (usize, u64) {
    std::fs::read_dir(&store.core().directory)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().len() == 64)
        .fold((0, 0), |(count, bytes), entry| (count + 1, bytes + entry.metadata().unwrap().len()))
}

/// The execution reaching a waiting starting state joins it with that state's own snapshot,
/// writing none of it again: after the join the store holds the files, and their bytes, of the
/// same executions joined in order, and every file a record names.
#[test]
fn a_join_writes_no_second_snapshot_of_the_starting_state() {
    let in_order = below();
    in_order.genesis();
    in_order.starting();
    let joined = below();
    joined.starting();
    joined.genesis();
    assert_eq!(joined.store.validated().unwrap(), Some(BELOW_WARP - 1));
    let named = rows(&joined.store, crate::store::FILES)
        .values()
        .map(|record| record.file.name())
        .collect::<BTreeSet<_>>();
    assert_eq!(held_files(&joined.store), held_files(&in_order.store));
    assert_eq!(held_files(&joined.store).0, named.len(), "no file outlives its records");
}

/// A restart between an execution's records and the validation that joins them keeps them
/// waiting outside the view; validation after the restart joins them, leaving the view an
/// uninterrupted execution leaves.
#[test]
fn records_waiting_across_a_restart_join_when_validation_reaches_them() {
    let uninterrupted = below();
    uninterrupted.starting();
    uninterrupted.genesis();
    let below = below();
    let before = first(&below.store);
    below.starting();
    let pending = rows(&below.store, crate::store::PENDING);
    assert!(!pending.is_empty());
    let below = below.reopen();
    assert_eq!(rows(&below.store, crate::store::PENDING), pending);
    assert_view_holds_the_validated_prefix(&below.store);
    assert_eq!(first(&below.store), before, "the first history point waits for the join");
    below.genesis();
    assert_eq!(below.store.validated().unwrap(), Some(BELOW_WARP - 1));
    assert!(rows(&below.store, crate::store::PENDING).is_empty());
    assert_eq!(
        rows(&below.store, crate::store::FILES),
        rows(&uninterrupted.store, crate::store::FILES)
    );
}

/// A join applies its files as one ordered change. A starting state at the last block of a file
/// range waits with its merkle snapshot there; the execution from genesis records the range ending
/// at that block at once, so its merkle changes file joins together with the waiting snapshot, a
/// file of the same kind it overlaps, and replaces it as it would have replaced it in the view.
#[test]
fn a_join_applies_the_overlapping_files_of_one_kind_in_order() {
    let below = below();
    let starting = 2 * BELOW_FILE - 1;
    let merkle = crate::file::Kind::Chain(crate::file::Chain::Merkle);
    let execution = below.received(starting);
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    execute(
        &execution,
        &mut run,
        &below.headers,
        starting + 1..BELOW_WARP,
        &below_changes,
        &[3 * BELOW_FILE - 1, 4 * BELOW_FILE - 1],
    );
    drop((run, execution));
    assert!(rows(&below.store, crate::store::PENDING).contains_key(&(merkle.clone(), starting)));
    let execution = Backend::genesis(Arc::clone(&below.store), &below.storage).unwrap();
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    execute(&execution, &mut run, &below.headers, 1..starting + 1, &below_changes, &[]);
    drop((run, execution));
    assert_eq!(below.store.validated().unwrap(), Some(BELOW_WARP - 1));
    assert!(rows(&below.store, crate::store::PENDING).is_empty());
    assert_view_holds_the_validated_prefix(&below.store);
    assert_eq!(
        rows(&below.store, crate::store::FILES)
            .into_iter()
            .filter(|((kind, from), _)| *kind == merkle && (BELOW_FILE..=starting).contains(from))
            .map(|(_, record)| record.range)
            .collect::<Vec<_>>(),
        [crate::file::Range::Changes(BELOW_FILE..=starting)]
    );
}

/// A waiting record whose block the joining execution records again is dropped at the join, the
/// joining execution's file standing for both; the join removes every file of a waiting record
/// that neither the view nor a waiting record names, and keeps every file one names.
#[test]
fn files_of_records_dropped_at_the_join_are_removed_once_unreferenced() {
    let below = below();
    below.starting();
    let pending = rows(&below.store, crate::store::PENDING);
    assert!(!pending.is_empty());
    below.genesis();
    assert!(rows(&below.store, crate::store::PENDING).is_empty());
    let named = rows(&below.store, crate::store::FILES)
        .values()
        .chain(rows(&below.store, crate::store::PENDING).values())
        .map(|record| record.file.name())
        .collect::<BTreeSet<_>>();
    let present = |name: &String| below.store.core().directory.join(name).exists();
    assert_eq!(
        pending
            .values()
            .map(|record| record.file.name())
            .filter(|name| present(name) != named.contains(name))
            .collect::<Vec<_>>(),
        Vec::<String>::new(),
        "a waiting record's file survives exactly while a record names it"
    );
    assert!(named.iter().all(present), "a file the view names is removed");
}

/// One region of a packed file a test writes: its catalogue kind, range and rows.
type Region = (crate::file::Kind, crate::file::Range, Vec<crate::file::raw::Row>);

/// The storage changes region of `key` over `blocks`, writing it at its first and last block.
fn changes_region(key: &[u8], blocks: core::ops::RangeInclusive<u32>) -> Region {
    let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(key).into_owned()),
    ));
    let rows = [*blocks.start(), *blocks.end()]
        .map(|block| {
            crate::file::raw::storage(
                key,
                block,
                Some(StorageBytes::inline(&[block as u8; 33])),
                1 << 20,
            )
            .unwrap()
        })
        .to_vec();
    (kind, crate::file::Range::Changes(blocks), rows)
}

/// Writes `regions` into one packed changes file over `binding` in `store`'s directory, as an
/// execution's closing writes its records of one file range.
fn packed_file(
    store: &Store,
    binding: crate::file::Range,
    regions: &[Region],
) -> crate::file::raw::Claim {
    let binding = Binding {
        chain: store.chain().genesis_hash(),
        kind: crate::file::packed::Kind::Changes,
        range: binding,
    };
    let declaration = binding.bytes(store.chain().blocks_per_file());
    let pending = store.pending().unwrap();
    let mut output = tempfile::NamedTempFile::new_in(pending.path()).unwrap();
    let mut packed =
        Packed::new(output.as_file_mut(), pending.path(), &declaration, binding.domain(), 1 << 20)
            .unwrap();
    let mut keyed = regions
        .iter()
        .map(|(kind, range, rows)| (RegionKey::of(kind, range), range.blocks(), rows))
        .collect::<Vec<_>>();
    keyed.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    for (key, blocks, rows) in keyed {
        packed = packed
            .push(key, crate::file::Domain { first: *blocks.start(), last: *blocks.end() }, rows)
            .unwrap();
    }
    let (claim, _, _) = packed.finish().unwrap();
    let _ = std::fs::copy(output.path(), store.core().directory.join(claim.file.name())).unwrap();
    claim
}

/// Records `published` in the view and `waiting` as waiting records, each region at the first
/// block after the starting state in `claim`'s file, and the execution's range through `executed`.
fn record_regions(
    store: &Store,
    claim: &crate::file::raw::Claim,
    published: &[Region],
    waiting: &[Region],
    executed: u32,
) {
    let record = |range: &crate::file::Range| crate::file::Record {
        file: claim.file,
        range: range.clone(),
        crc: claim.footer_crc,
        writes: crate::file::LogicalWrites::default(),
    };
    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    {
        let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
        for (kind, range, _) in published {
            let key = (kind.clone(), BELOW_STARTING + 1);
            publication.insert(store.core(), &key, &record(range)).unwrap();
            let _ = files.insert(key, record(range)).unwrap();
        }
        let mut pending = write.open_table(crate::store::PENDING).unwrap();
        for (kind, range, _) in waiting {
            let _ = pending.insert((kind.clone(), BELOW_STARTING + 1), record(range)).unwrap();
        }
        let _ = write
            .open_table(crate::execution::EXECUTED)
            .unwrap()
            .insert(BELOW_STARTING + 1, executed)
            .unwrap();
    }
    store.commit_flushed(write, publication).unwrap();
}

/// Finalizes empty blocks until the store's window starts at `risen`, then closes and prunes.
fn raise_window(store: &Store, risen: u32) {
    let mut head = store.header(store.info().finalized_hash).unwrap().unwrap();
    while store.window().start < risen {
        let child = history::child(&head, head.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
    }
    store.close_all().unwrap();
    let _ = store.prune().unwrap();
}

/// The rows the view's record of `kind` at the first block after the starting state reads.
fn published_rows(store: &Store, kind: &crate::file::Kind) -> Vec<crate::file::raw::Row> {
    let published = store.core().published.load_full();
    let pin = published
        .published
        .catalogue
        .get(&(kind.clone(), BELOW_STARTING + 1))
        .expect("a published record")
        .held(&store.chain().genesis_hash(), kind);
    let domain = crate::file::domain(kind, pin.declared_range());
    let mut scan = pin.scan_keys(pin.read_bytes().unwrap(), domain.blocks(), None).unwrap();
    let mut read = Vec::new();
    while let Some(required) = scan.required().unwrap() {
        read.extend(scan.read(required).unwrap().into_iter().flatten());
    }
    read
}

/// A packed file holds the regions of one execution's waiting records, one ending below the
/// window and one reaching it. Pruning keeps both while the execution reaches the window; once
/// validation joins them, pruning removes the record below the window from the view, and the
/// other reads its rows.
#[test]
fn pruning_keeps_every_waiting_record_of_an_execution_reaching_the_window_until_it_joins() {
    // reason: a window of every block through the head keeps both records' blocks.
    let head_at = BELOW_WARP + 1;
    let below = below_with(core::num::NonZeroU32::new(head_at), head_at);
    let store = &below.store;
    assert_eq!(store.window().start, 1);
    let risen = BELOW_FILE + 18;
    let long = BELOW_STARTING + 1..=2 * BELOW_FILE - 1;
    let records = [
        changes_region(b"short", BELOW_STARTING + 1..=risen - 3),
        changes_region(b"long", long.clone()),
    ];
    let claim = packed_file(store, records[1].1.clone(), &records);
    let file = store.core().directory.join(claim.file.name());
    // reason: the execution that wrote both records recorded its range with them, below a
    // validated prefix that does not reach it.
    record_regions(store, &claim, &[], &records, *long.end());
    // Finality raises the window past the short record and into the long one.
    raise_window(store, risen);
    let key = |at: usize| (records[at].0.clone(), BELOW_STARTING + 1);
    assert_eq!(
        rows(store, crate::store::PENDING).into_keys().collect::<BTreeSet<_>>(),
        BTreeSet::from([key(0), key(1)]),
        "pruning keeps every waiting record of an execution that reaches the window"
    );
    assert!(file.exists(), "the waiting records name the file");
    store.refresh_validated().unwrap();
    assert_eq!(store.validated().unwrap(), Some(*long.end()));
    assert!(rows(store, crate::store::PENDING).is_empty());
    store.close_all().unwrap();
    let _ = store.prune().unwrap();
    let published = rows(store, crate::store::FILES);
    assert!(!published.contains_key(&key(0)), "pruning removes the joined record below the window");
    assert!(published.contains_key(&key(1)));
    assert_eq!(published_rows(store, &records[1].0), records[1].2);
}

/// An execution from a received starting state above a gap validation has not joined writes its
/// index snapshot from its own interval: the published snapshot below the gap misses the
/// membership the gap's blocks change, a member the gap removes among it, which the execution's
/// first changes, stating its starting state's members, do not name. Once the gap's execution joins it, its rows equal those
/// of the same snapshot in a store whose execution from genesis reached the starting state first.
/// A starting state at a range's last block snapshots the index in its first recorded range; one
/// inside a range recorded before that range ends snapshots it in a later recorded range, whose
/// parent's runtime declares the index as every block after it does.
#[test]
fn an_index_snapshot_above_an_unjoined_gap_holds_the_membership_of_its_own_state() {
    for (starting, records) in [
        (3 * BELOW_FILE - 1, vec![4 * BELOW_FILE - 1]),
        (2 * BELOW_FILE + 16, vec![2 * BELOW_FILE + 20, 4 * BELOW_FILE - 1]),
    ] {
        index_snapshot_above_an_unjoined_gap(starting, &records);
    }
}

fn index_snapshot_above_an_unjoined_gap(starting: u32, records: &[u32]) {
    let index_snapshots = |store: &Store| {
        rows(store, crate::store::FILES)
            .into_keys()
            .filter(|(kind, from)| {
                (starting + 1..BELOW_WARP).contains(from)
                    && matches!(
                        kind,
                        crate::file::Kind::Storage(crate::file::Storage::Snapshot(
                            shukuzo_core::merkle::Entry::Index(_)
                        ))
                    )
            })
            .collect::<Vec<_>>()
    };
    let joined = below();
    let genesis = Backend::genesis(Arc::clone(&joined.store), &joined.storage).unwrap();
    let mut run = crate::execution::Run::new(Arc::clone(&genesis), 1 << 20).unwrap();
    execute(
        &genesis,
        &mut run,
        &joined.headers,
        1..starting + 1,
        &below_changes,
        &[BELOW_FILE - 1, 2 * BELOW_FILE - 1],
    );
    drop((run, genesis));
    let execution = joined.received(starting);
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    execute(
        &execution,
        &mut run,
        &joined.headers,
        starting + 1..BELOW_WARP,
        &below_changes,
        records,
    );
    drop((run, execution));
    assert_eq!(joined.store.validated().unwrap(), Some(BELOW_WARP - 1));

    let gap = below();
    let genesis = Backend::genesis(Arc::clone(&gap.store), &gap.storage).unwrap();
    let mut lower = crate::execution::Run::new(Arc::clone(&genesis), 1 << 20).unwrap();
    execute(
        &genesis,
        &mut lower,
        &gap.headers,
        1..2 * BELOW_FILE,
        &below_changes,
        &[BELOW_FILE - 1],
    );
    assert_eq!(gap.store.validated().unwrap(), Some(2 * BELOW_FILE - 1));
    let execution = gap.received(starting);
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    execute(&execution, &mut run, &gap.headers, starting + 1..BELOW_WARP, &below_changes, records);
    drop((run, execution));
    execute(&genesis, &mut lower, &gap.headers, 2 * BELOW_FILE..starting + 1, &below_changes, &[]);
    drop((lower, genesis));
    assert_eq!(gap.store.validated().unwrap(), Some(BELOW_WARP - 1));
    let expected = index_snapshots(&joined.store);
    assert!(
        !expected.is_empty(),
        "the starting execution from {starting} snapshots its index below the warp target"
    );
    assert_eq!(index_snapshots(&gap.store), expected, "starting at {starting}");
    for (kind, from) in &expected {
        assert_eq!(
            crate::close::tests::index_rows(&gap.store, kind, *from),
            crate::close::tests::index_rows(&joined.store, kind, *from),
            "the rows of the index snapshot at {from}, starting at {starting}"
        );
    }
}

/// A window that rises past waiting records alone, removing nothing from the view, removes those
/// records and the file only they name.
#[test]
fn a_window_rise_removing_only_waiting_records_removes_them_and_their_file() {
    let head_at = BELOW_WARP + 1;
    let below = below_with(core::num::NonZeroU32::new(head_at), head_at);
    let store = &below.store;
    // reason: a window past the first file range prunes its bodies before the record waits.
    raise_window(store, BELOW_FILE + 1);
    let risen = BELOW_FILE + 18;
    let waiting = [changes_region(b"waiting", BELOW_STARTING + 1..=risen - 3)];
    let claim = packed_file(store, waiting[0].1.clone(), &waiting);
    let file = store.core().directory.join(claim.file.name());
    record_regions(store, &claim, &[], &waiting, risen - 3);
    let before = rows(store, crate::store::FILES);
    raise_window(store, risen);
    let after = rows(store, crate::store::FILES);
    assert!(
        before.iter().all(|(key, record)| after.get(key) == Some(record)),
        "the window's rise removes nothing from the view"
    );
    assert!(rows(store, crate::store::PENDING).is_empty());
    assert!(!file.exists(), "no record names the file");
}

/// A lease of a block an abandoned execution's waiting record serves, taken after the pass
/// selected the record and before it commits, keeps the record and its file until it drops.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the pruning thread that waits between selection and commit"
)]
fn a_lease_taken_during_a_pass_keeps_the_waiting_records_it_reads() {
    let head_at = BELOW_WARP + 1;
    let below = below_with(core::num::NonZeroU32::new(head_at), head_at);
    let store = &below.store;
    raise_window(store, BELOW_FILE + 1);
    let risen = BELOW_FILE + 18;
    let read = risen - 4;
    let waiting = [changes_region(b"waiting", BELOW_STARTING + 1..=risen - 3)];
    let claim = packed_file(store, waiting[0].1.clone(), &waiting);
    let file = store.core().directory.join(claim.file.name());
    record_regions(store, &claim, &[], &waiting, risen - 3);
    let held = store.core().lease(read);
    raise_window(store, risen);
    let pending = rows(store, crate::store::PENDING);
    assert!(!pending.is_empty(), "a lease present at the selection keeps the records");
    drop(held);
    let (entered, entering) = mpsc::sync_channel(1);
    let (proceed, proceeding) = mpsc::sync_channel(1);
    let pruning = Arc::clone(store);
    let pruner = std::thread::spawn(move || {
        crate::prune::tests::PUBLICATION_ENTRY.set(Some((entered, proceeding)));
        pruning.prune()
    });
    entering.recv().unwrap();
    let leased = store.core().lease(read);
    proceed.send(()).unwrap();
    assert_eq!(pruner.join().unwrap().unwrap(), Some(read));
    assert_eq!(rows(store, crate::store::PENDING), pending);
    assert!(file.exists(), "the waiting records name the file");
    drop(leased);
    let _ = store.prune().unwrap();
    assert!(rows(store, crate::store::PENDING).is_empty());
    assert!(!file.exists(), "no record names the file");
}

/// An execution from a received starting state whose waiting range crosses the window when it
/// rises keeps every waiting record, those wholly below the window too, since its later ranges
/// read the entries the earlier ones hold. Once validation joins them and pruning runs, every
/// block from the window's first block reads the state and index rows of a store whose window
/// never rose, and no block below it reads.
#[test]
fn an_execution_whose_waiting_range_crosses_a_risen_window_keeps_every_waiting_record() {
    let head_at = BELOW_WARP + 1;
    let risen = 2 * BELOW_FILE + 5;
    let reference = below();
    reference.genesis();
    reference.starting();
    assert_eq!(reference.store.validated().unwrap(), Some(BELOW_WARP - 1));
    // reason: a window starting below the starting state leaves its execution unjoined.
    let below_window = BELOW_STARTING / 2;
    let pruned = below_with(core::num::NonZeroU32::new(head_at - below_window + 1), head_at);
    let store = &pruned.store;
    pruned.starting();
    assert!(store.validated().unwrap().is_none_or(|validated| validated < BELOW_STARTING));
    let waiting = rows(store, crate::store::PENDING);
    assert!(
        waiting.values().any(|record| *record.range.blocks().end() < risen),
        "a waiting record ends below the risen window"
    );
    assert_eq!(store.window().start, below_window);
    raise_window(store, risen);
    assert_eq!(store.window().start, risen);
    assert_eq!(
        rows(store, crate::store::PENDING),
        waiting,
        "pruning keeps every waiting record of an execution that reaches the window"
    );
    store.refresh_validated().unwrap();
    assert_eq!(store.validated().unwrap(), Some(BELOW_WARP - 1));
    assert!(rows(store, crate::store::PENDING).is_empty());
    store.close_all().unwrap();
    let _ = store.prune().unwrap();
    let pairs = |store: &Store, number: u32| -> Result<Vec<_>, crate::StoreError> {
        let state =
            store.state_at(pruned.headers[number as usize].hash(), TrieCacheContext::Trusted)?;
        Ok(state.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>())
    };
    for number in risen..BELOW_WARP {
        assert_eq!(
            pairs(store, number).unwrap(),
            pairs(&reference.store, number).unwrap(),
            "the state at {number}"
        );
    }
    for number in 1..risen {
        assert!(pairs(store, number).is_err(), "the state at {number}");
    }
    // reason: pruning rebases the index file the window's first block falls in, so the
    // relation is compared row by row over the window's blocks.
    let index = |store: &Arc<Store>| {
        index_files(store)
            .into_keys()
            .flat_map(|(kind, from)| crate::close::tests::index_rows(store, &kind, from))
            .filter(|row| (risen..BELOW_WARP).contains(&row.3))
            .collect::<BTreeSet<_>>()
    };
    let expected = index(&reference.store);
    assert!(!expected.is_empty(), "the index changes in the window");
    assert_eq!(index(store), expected);
}

/// Installs a hook that stops the `joins`-th validation transaction after this one before it
/// commits.
fn stop_validation(joins: usize) {
    crate::close::execution::tests::BEFORE_COMMIT.set(Some(Box::new(move || match joins {
        0 => panic!("stopped before the join commits"),
        joins => stop_validation(joins - 1),
    })));
}

/// A crash between two joins of a cascade leaves a shorter validated prefix whose records are in
/// the view, the rest waiting; the next open joins the rest.
#[test]
fn a_crash_between_two_joins_leaves_a_shorter_prefix_and_open_resumes() {
    let below = below();
    below.starting();
    let execution = Backend::genesis(Arc::clone(&below.store), &below.storage).unwrap();
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    execute(&execution, &mut run, &below.headers, 1..BELOW_STARTING, &below_changes, &[]);
    assert_eq!(below.store.validated().unwrap(), Some(BELOW_STARTING - 1));
    let power = Arc::new(Mutex::new(PowerLoss::new(below.directory.path())));
    let images = Arc::new(Mutex::new(BTreeMap::new()));
    let chain_database = below.store.core().directory.join("store.redb");
    let observer: crate::sync::testing::Observer = Arc::new({
        let power = Arc::clone(&power);
        let images = Arc::clone(&images);
        let source = Arc::downgrade(&below.store);
        move |_, path, _| {
            if path == chain_database {
                let source = source.upgrade().unwrap();
                let validated = source.core().published.load().published.validated.unwrap();
                let _ = images.lock().entry(validated).or_insert_with(|| {
                    let image = shukuzo_test_utils::directory::scratch();
                    power.lock().restore_stable(image.path());
                    image
                });
            }
        }
    });
    let observing = power.lock().before(observer);
    // reason: the last record joins its own range, the next transaction the starting state's
    // first range; the one after stops.
    stop_validation(2);
    let stopped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        execute(
            &execution,
            &mut run,
            &below.headers,
            BELOW_STARTING..BELOW_STARTING + 1,
            &below_changes,
            &[],
        )
    }));
    assert!(stopped.is_err());
    crate::close::execution::tests::BEFORE_COMMIT.set(None);
    drop(observing);
    assert_eq!(below.store.validated().unwrap(), Some(2 * BELOW_FILE - 1));
    assert_view_holds_the_validated_prefix(&below.store);
    assert!(!rows(&below.store, crate::store::PENDING).is_empty());
    assert_eq!(
        images.lock().keys().copied().collect::<Vec<_>>(),
        [BELOW_STARTING - 1, BELOW_STARTING]
    );
    let image = shukuzo_test_utils::directory::scratch();
    power.lock().restore_stable(image.path());
    let _ = images.lock().insert(2 * BELOW_FILE - 1, image);
    for (validated, image) in images.lock().iter() {
        let database = redb::Database::open(image.path().join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        assert_eq!(
            read.open_table(crate::store::METADATA)
                .unwrap()
                .get(crate::store::VALIDATED)
                .unwrap()
                .map(|row| row.value()),
            Some(*validated),
            "the committed prefix survives without closing the original store"
        );
        drop(read);
        drop(database);
        let (recovered, _) = generated_store(image.path(), below.pruning.clone());
        let (through, waiting) = if *validated == BELOW_STARTING - 1 {
            (BELOW_STARTING - 1, true)
        } else {
            (BELOW_WARP - 1, false)
        };
        assert_eq!(recovered.validated().unwrap(), Some(through));
        assert_eq!(rows(&recovered, crate::store::PENDING).is_empty(), !waiting);
        assert_view_holds_the_validated_prefix(&recovered);
    }
    drop(power);
    drop((run, execution));
    let below = below.reopen();
    assert_eq!(below.store.validated().unwrap(), Some(BELOW_WARP - 1));
    assert!(rows(&below.store, crate::store::PENDING).is_empty());
    assert_view_holds_the_validated_prefix(&below.store);
}

/// The first history point moves when validation joins the starting state, not when its
/// execution records. A store imported at the warp target keeps its index from the block after
/// it: a snapshot there, and a changes file from there deriving storage presence after that
/// block. Until the join no index history below the warp target is proven; after it, history
/// from the starting state's first block is.
#[test]
fn the_first_history_point_moves_when_validation_joins() {
    let below = below();
    let entry = crate::close::tests::kept_account_index();
    let index = BTreeSet::from([entry.clone()]);
    let imported = BELOW_WARP + 1;
    assert_eq!(first(&below.store), Some(imported));
    let entry = below.store.core().interpretation.entry(Occurrence::Keys, &entry).unwrap();
    let held = |store: &Store| {
        rows(store, crate::store::FILES)
            .into_iter()
            .filter(|((kind, _), _)| {
                *kind == crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone()))
                    || *kind
                        == crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone()))
            })
            .map(|((kind, from), record)| ((kind, from), record.range))
            .collect::<BTreeMap<_, _>>()
    };
    let from_imported = held(&below.store);
    assert_eq!(
        from_imported.keys().map(|(_, from)| *from).min(),
        Some(imported),
        "the index begins after the warp target"
    );
    assert!(from_imported.contains_key(&(
        crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone())),
        imported
    )));
    assert!(!from_imported.contains_key(&(
        crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone())),
        imported
    )));
    assert!(from_imported.contains_key(&(
        crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone())),
        imported + 1
    )));
    let budget = crate::store::tests::budget();
    let below_warp = 3 * BELOW_FILE + 4;
    let after_warp = imported..=imported + 4;
    let proven = |store: &Store, blocks: core::ops::RangeInclusive<u32>| {
        match crate::proof::produce::interval(store, blocks, &index, None) {
            Ok(proof) => {
                let _ = proof.verify(store.chain(), &budget).unwrap();
                true
            }
            Err(error) => {
                assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error:?}");
                false
            }
        }
    };
    assert!(!proven(&below.store, below_warp..=below_warp));
    assert!(proven(&below.store, after_warp.clone()));
    below.starting();
    assert_eq!(first(&below.store), Some(imported));
    assert!(!proven(&below.store, below_warp..=below_warp));
    below.genesis();
    assert!(first(&below.store).is_some_and(|first| first <= 1));
    assert!(proven(&below.store, below_warp..=below_warp));
    assert!(
        proven(&below.store, after_warp),
        "the index above the warp target, derived after its snapshot there, proves after the join"
    );
    let joined = held(&below.store);
    assert_eq!(
        joined
            .iter()
            .filter(|((_, from), _)| *from >= imported)
            .map(|(key, range)| (key.clone(), range.clone()))
            .collect::<BTreeMap<_, _>>(),
        from_imported,
        "the join leaves the index from the block after the warp target as it was"
    );
}

/// A store keeping a window whose first state is the starting state: the execution from it derives
/// its first block against that state as any other, and every block of its first range reads as
/// the execution from genesis leaves it, by the SDK state, the index files and an index proof
/// verified against the chain's roots.
#[test]
fn a_window_whose_first_state_is_the_starting_state_reads_its_first_range() {
    let window =
        below_with(core::num::NonZeroU32::new(BELOW_WARP - BELOW_STARTING + 1), BELOW_WARP);
    assert_eq!(window.store.window().start, BELOW_STARTING);
    window.starting();
    assert!(
        window.store.validated().unwrap().is_some_and(|validated| validated >= 2 * BELOW_FILE - 1)
    );
    let joined = below();
    joined.genesis();
    joined.starting();
    let range = BELOW_STARTING + 1..=2 * BELOW_FILE - 1;
    let keys = [
        below_key("Written", 1),
        below_key("Written", 3),
        below_key("Second", 2),
        frame_decode::storage::encode_storage_key_prefix("Kept", "Events").to_vec(),
    ];
    for number in range.clone() {
        let hash = window.headers[number as usize].hash();
        let state = |store: &Store| store.state_at(hash, TrieCacheContext::Trusted).unwrap();
        let (window_state, joined_state) = (state(&window.store), state(&joined.store));
        for key in &keys {
            assert_eq!(
                window_state.storage(key).unwrap(),
                joined_state.storage(key).unwrap(),
                "block {number}"
            );
        }
    }
    let first_range = |store: &Store| {
        index_files(store)
            .into_iter()
            .filter(|((_, from), _)| range.contains(from))
            .collect::<BTreeMap<_, _>>()
    };
    let expected = first_range(&joined.store);
    assert!(!expected.is_empty());
    for (kind, from) in expected.keys() {
        assert_eq!(
            crate::close::tests::index_rows(&window.store, kind, *from),
            crate::close::tests::index_rows(&joined.store, kind, *from),
            "the rows of the index file from {from}"
        );
    }
    assert_eq!(first_range(&window.store), expected);
    let index = BTreeSet::from([crate::close::tests::kept_account_index()]);
    let budget = crate::store::tests::budget();
    let proven = |store: &Store, number: u32| match crate::proof::produce::interval(
        store,
        number..=number,
        &index,
        None,
    ) {
        Ok(proof) => {
            let _ = proof.verify(store.chain(), &budget).unwrap();
            true
        }
        Err(error) => {
            assert_eq!(error.kind(), crate::ErrorKind::Unavailable, "{error:?}");
            false
        }
    };
    let mut proofs = 0;
    for number in range {
        let joined_proves = proven(&joined.store, number);
        assert_eq!(proven(&window.store, number), joined_proves, "block {number}");
        proofs += usize::from(joined_proves);
    }
    assert!(proofs > 0);
}

#[test]
fn execution_bodies_refuse_blocks_before_the_recorded_lease() {
    let (_directory, store, execution) = starting();
    let mut headers = vec![store.chain().genesis().clone()];
    for _ in 0..2 {
        let parent = headers.last().unwrap();
        let header = history::child(parent, parent.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        headers.push(header);
    }
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    for number in 1..=2 {
        assert_eq!(execution.lease.lock().number(), number - 1);
        assert_eq!(execution.body(number - 1).unwrap(), Some(Vec::new()));
        run.apply_raw(
            headers[number as usize].hash(),
            empty_changes(&execution, &headers[number as usize - 1]),
            Vec::new(),
            StateVersion::V1,
        )
        .unwrap();
        assert_eq!(execution.lease.lock().number(), number - 1);
        assert_eq!(execution.body(number - 1).unwrap(), Some(Vec::new()));
        run.record().unwrap();
        assert_eq!(execution.lease.lock().number(), number);
        assert_eq!(execution.body(number).unwrap(), Some(Vec::new()));
        assert_eq!(store.leased_body(number - 1).unwrap(), Some(Vec::new()));
        let before = crate::store::tests::finalization::snapshot(&store);
        let error = execution.body(number - 1).unwrap_err();
        assert!(
            matches!(error, crate::StoreError::MissingHistory { block } if block == number - 1),
            "{error:?}"
        );
        assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
    }
}

#[test]
fn execution_backend_refuses_sdk_mutations_without_writes() {
    let (_directory, store, execution) = starting();
    AuxStore::insert_aux(store.as_ref(), &[(b"kept".as_slice(), b"value".as_slice())], &[])
        .unwrap();
    let before = crate::store::tests::finalization::snapshot(&store);
    let head = store.head();
    let facts = || {
        let current = execution.blockchain.execution.read();
        (current.number, current.hash, current.root, current.aux.clone())
    };
    let previous = facts();
    let refused = |result: sp_blockchain::Result<()>| {
        let error = result.unwrap_err();
        assert!(
            matches!(
                &error,
                sp_blockchain::Error::Backend(message)
                    if message == "execution clients do not import or finalize blocks"
            ),
            "{error:?}"
        );
        assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
        assert_eq!(store.head(), head);
        assert_eq!(facts(), previous);
        assert_eq!(AuxStore::get_aux(store.as_ref(), b"kept").unwrap(), Some(b"value".to_vec()));
        assert_eq!(AuxStore::get_aux(store.as_ref(), b"new").unwrap(), None);
        assert_eq!(AuxStore::get_aux(execution.as_ref(), b"new").unwrap(), None);
    };
    let hash = store.chain().genesis_hash();
    refused(execution.begin_operation().map(|_| ()));
    refused(execution.finalize_block(hash, None));
    refused(execution.append_justification(hash, (*b"TEST", vec![1])));
    refused(AuxStore::insert_aux(
        execution.as_ref(),
        &[(b"new".as_slice(), b"changed".as_slice())],
        &[b"kept".as_slice()],
    ));
    refused(execution.revert(1, false).map(|_| ()));
    refused(execution.remove_leaf_block(hash));
}
