//! Separates root preparation from a followed block's prepared import, then commits a finalized
//! successor directly. Each operation has the same update through the SDK's memory database
//! handler beside it; the root line uses the SDK trie directly. All parents hold the same 256
//! generated keys and runtime code, with one, sixteen or 256 keys changed per block.

use std::sync::Arc;

use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::{Materialized, prepare};
use shukuzo_test_support::history;
use sp_blockchain::HeaderBackend as _;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend, StorageChanges, StorageCollection};
use sp_storage::{ChildInfo, StateVersion};

use crate::finalization::{self, Held, Inputs};

const CALLS: u32 = 1;

pub(crate) fn run() {
    for changed in [1, 16, 256] {
        let inputs = finalization::prepare_inputs(
            &format!("prepare import inputs changing {changed} keys"),
            || finalization::inputs(256, changed, 32, false),
        );
        for (place, parent, drained) in [
            ("above the flat head", 0, false),
            ("above 16 held blocks", 16, false),
            ("above the drained head", 31, true),
        ] {
            lines(&inputs, changed, place, parent, drained);
        }
        for (place, parent, drained) in [
            ("above the flat head", 0, false),
            ("above a finalized open head", 16, false),
            ("above the drained head", 31, true),
        ] {
            commits(&inputs, changed, place, parent, drained);
        }
    }
    batches();
}

/// A complete queue drain, including root preparation and every SDK backend import.
fn batches() {
    let inputs = finalization::inputs(256, 16, 128, true);
    for blocks in [1_usize, 128] {
        let prepared = (0..=CALLS).map(|_| finalization::bootstrapped(&inputs)).collect::<Vec<_>>();
        let mut awaiting = prepared.iter();
        shukuzo_test_utils::bench::bench(
            &format!("complete an SDK import batch of {blocks} blocks"),
            CALLS,
            || {
                let held = awaiting.next().unwrap();
                for (finalized, writes) in inputs.finalized[1..=blocks].iter().zip(&inputs.changes)
                {
                    let header = finalized.header();
                    let preparing = prepare::Backend::new(Arc::clone(&held.store));
                    let (changes, prepared) = prepare(&preparing, header, writes);
                    let _preparing = preparing.lock();
                    let _published = preparing.publish(&header.hash(), prepared);
                    let _import = held.store.import_lock().write();
                    import(&*held.store, header.clone(), changes, NewBlockState::Best);
                }
                held.store.finish_import_batch(blocks).unwrap();
                assert_eq!(held.store.info().best_number, blocks as u32);
                assert_eq!(held.store.info().finalized_number, 0);
            },
        );
    }
}

fn parent(inputs: &Inputs, blocks: usize, drained: bool) -> Held {
    let held = finalization::held(inputs, blocks);
    if drained {
        finalization::finalize_held(&held, inputs, 1..=blocks);
        held.store.close_all().unwrap();
    }
    held
}

fn lines(inputs: &Inputs, changed: u32, place: &str, at: usize, drained: bool) {
    let mut prepared = Vec::with_capacity(2);
    shukuzo_test_utils::bench::bench(
        &format!("prepare imports of {changed} keys {place}"),
        1,
        || {
            let followed: Vec<_> = (0..=CALLS).map(|_| parent(inputs, at, drained)).collect();
            let sdk_parent = || {
                let backend = finalization::sdk(inputs, at);
                if drained {
                    let mut operation = backend.begin_operation().unwrap();
                    for finalized in &inputs.finalized[1..=at] {
                        operation.mark_finalized(finalized.hash(), None).unwrap();
                    }
                    backend.commit_operation(operation).unwrap();
                }
                backend
            };
            let sdk: Vec<_> = (0..=CALLS).map(|_| sdk_parent()).collect();
            prepared.push((followed, sdk));
        },
    );
    let (followed, sdk) = prepared.pop().unwrap();
    drop(prepared);
    let finalized = &inputs.finalized[at + 1];
    let header = finalized.header();
    let changes = &inputs.changes[at];
    let mut state = inputs.state.clone();
    for changes in &inputs.changes[..at] {
        for (key, value) in changes {
            let _ = state.insert(key.clone(), value.clone().unwrap());
        }
    }
    let trie = InMemoryBackend::<BlakeTwo256>::from((state, StateVersion::V1));
    let preparing = prepare::Backend::new(Arc::clone(&followed[0].store));
    shukuzo_test_utils::bench::bench(
        &format!("prepare a followed root changing {changed} keys {place}"),
        32,
        || prepare(&preparing, header, changes),
    );
    shukuzo_test_utils::bench::bench(
        &format!("compute the SDK trie root changing {changed} keys {place}"),
        32,
        || {
            let result = root(&trie, changes);
            assert_eq!(result.0, header.state_root);
            result
        },
    );

    let mut followed_inputs = followed
        .iter()
        .map(|held| {
            let preparing = prepare::Backend::new(Arc::clone(&held.store));
            let (changes, prepared) = prepare(&preparing, header, changes);
            (held, preparing, changes, prepared)
        })
        .collect::<Vec<_>>()
        .into_iter();
    shukuzo_test_utils::bench::bench(
        &format!("commit a prepared followed block changing {changed} keys {place}"),
        CALLS,
        || {
            let (held, preparing, changes, prepared) = followed_inputs.next().unwrap();
            {
                let _preparing = preparing.lock();
                let _published = preparing.publish(&header.hash(), prepared);
                let _import = held.store.import_lock().write();
                import(&*held.store, header.clone(), changes, NewBlockState::Best);
            }
            held.store.finish_import_batch(1).unwrap();
        },
    );
    let mut sdk_inputs = sdk
        .iter()
        .map(|backend| {
            let state = backend.state_at(header.parent_hash, TrieCacheContext::Untrusted).unwrap();
            let (root, transaction) = root(&state, changes);
            assert_eq!(root, header.state_root);
            (backend, storage(changes.clone(), root, transaction))
        })
        .collect::<Vec<_>>()
        .into_iter();
    shukuzo_test_utils::bench::bench(
        &format!("commit {changed} prepared keys in the SDK memory handler {place}"),
        CALLS,
        || {
            let (backend, changes) = sdk_inputs.next().unwrap();
            import(backend, header.clone(), changes, NewBlockState::Best);
        },
    );
    let key = &changes[0].0;
    for held in &followed {
        assert_eq!(held.store.value(&header.hash(), key).unwrap(), changes[0].1);
    }
    for backend in &sdk {
        let state = backend.state_at(header.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(state.storage(key).unwrap(), changes[0].1);
    }
}

fn commits(inputs: &Inputs, changed: u32, place: &str, at: usize, drained: bool) {
    let mut prepared = Vec::with_capacity(2);
    shukuzo_test_utils::bench::bench(
        &format!("prepare direct finalized import of {changed} keys {place}"),
        1,
        || {
            let native: Vec<_> = (0..=CALLS)
                .map(|_| {
                    let held = finalization::held(inputs, at);
                    finalization::finalize_held(&held, inputs, 1..=at);
                    if drained {
                        held.store.close_all().unwrap();
                    }
                    held
                })
                .collect();
            let sdk: Vec<_> = (0..=CALLS)
                .map(|_| {
                    let backend = finalization::sdk(inputs, at);
                    if at != 0 {
                        let mut operation = backend.begin_operation().unwrap();
                        for finalized in &inputs.finalized[1..=at] {
                            operation.mark_finalized(finalized.hash(), None).unwrap();
                        }
                        backend.commit_operation(operation).unwrap();
                    }
                    backend
                })
                .collect();
            let changes: Vec<_> = (0..=CALLS).map(|_| inputs.changes[at].clone()).collect();
            prepared.push((native, sdk, changes.clone(), changes));
        },
    );
    let (native, sdk, blocks, changes) = prepared.pop().unwrap();
    drop(prepared);
    let finalized = &inputs.finalized[at + 1];
    let mut awaiting = native.iter().zip(blocks);
    shukuzo_test_utils::bench::bench(
        &format!("commit a finalized archive block changing {changed} keys {place}"),
        CALLS,
        || {
            let (held, main) = awaiting.next().unwrap();
            let _import = held.store.import_lock().write();
            let state = held.store.state().unwrap();
            let header = finalized.header().clone();
            let block = Materialized::received(&state, header, main, Vec::new()).unwrap();
            held.store.commit(block, history::empty_body(), finalized.justification()).unwrap();
        },
    );
    for held in &native {
        assert_eq!(held.store.state().unwrap().root(), &finalized.header().state_root);
    }
    let mut awaiting = sdk.iter().zip(changes);
    shukuzo_test_utils::bench::bench(
        &format!("update and finalize {changed} keys through the SDK memory handler {place}"),
        CALLS,
        || {
            let (backend, changes) = awaiting.next().unwrap();
            let state = backend
                .state_at(finalized.header().parent_hash, TrieCacheContext::Untrusted)
                .unwrap();
            let (root, transaction) = root(&state, &changes);
            assert_eq!(root, finalized.header().state_root);
            import(
                backend,
                finalized.header().clone(),
                storage(changes, root, transaction),
                NewBlockState::Final,
            );
        },
    );
    for held in &native {
        assert_eq!(held.store.head(), Some((finalized.header().number, finalized.hash())));
        for (key, value) in &inputs.changes[at] {
            assert_eq!(held.store.value(&finalized.hash(), key).unwrap(), *value);
        }
    }
    for backend in &sdk {
        let info = backend.blockchain().info();
        assert_eq!(
            (info.finalized_number, info.finalized_hash),
            (finalized.header().number, finalized.hash())
        );
        let state = backend.state_at(finalized.hash(), TrieCacheContext::Untrusted).unwrap();
        for (key, value) in &inputs.changes[at] {
            assert_eq!(state.storage(key).unwrap(), *value);
        }
    }
}

fn borrowed(changes: &StorageCollection) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
    changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref()))
}

fn root(
    backend: &impl sp_state_machine::Backend<BlakeTwo256>,
    changes: &StorageCollection,
) -> (sp_core::H256, sp_state_machine::BackendTransaction<BlakeTwo256>) {
    let children: [(ChildInfo, StorageCollection); 0] = [];
    backend.full_storage_root(
        borrowed(changes),
        children.iter().map(|(child, changes)| (child, borrowed(changes))),
        StateVersion::V1,
    )
}

fn storage(
    changes: StorageCollection,
    root: sp_core::H256,
    transaction: sp_state_machine::BackendTransaction<BlakeTwo256>,
) -> StorageChanges<BlakeTwo256> {
    StorageChanges {
        main_storage_changes: changes,
        child_storage_changes: Vec::new(),
        offchain_storage_changes: Default::default(),
        transaction,
        transaction_storage_root: root,
        transaction_index_changes: Vec::new(),
    }
}

pub(crate) fn prepare(
    backend: &prepare::Backend,
    header: &Header,
    changes: &StorageCollection,
) -> (StorageChanges<BlakeTwo256>, prepare::Prepared) {
    let _preparing = backend.lock();
    let scope = backend.scope();
    let state = backend.state_at(header.parent_hash, TrieCacheContext::Untrusted).unwrap();
    let (root, transaction) = root(&state, changes);
    assert_eq!(root, header.state_root);
    let changes = storage(changes.clone(), root, transaction);
    let prepared = scope.finish().unwrap();
    (changes, prepared)
}

pub(crate) fn import(
    backend: &impl sc_client_api::backend::Backend<Block>,
    header: Header,
    changes: StorageChanges<BlakeTwo256>,
    state: NewBlockState,
) {
    let mut operation = backend.begin_operation().unwrap();
    backend.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_db_storage(changes.transaction).unwrap();
    operation.update_storage(changes.main_storage_changes, changes.child_storage_changes).unwrap();
    operation.set_block_data(header, Some(Vec::new()), None, None, state).unwrap();
    backend.commit_operation(operation).unwrap();
}
