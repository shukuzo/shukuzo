//! Finalizes an already held route without importing, draining or closing in the counted call.
//! The store backend and the SDK's in-memory database handler receive the same blocks. That handler's line excludes disk persistence. Each block changes one of
//! sixteen keys; finality starts above the closed bootstrap state with exactly the named number
//! of held blocks. Chain inputs and authenticated headers are shared across every size.
//! The SDK memory database has no trie cache, avoiding a process scan each time a database opens.

use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, prepare};
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::bench::Scope;
use shukuzo_test_utils::directory::Scratch;
use sp_blockchain::HeaderBackend as _;
use sp_consensus_grandpa::AuthorityPair;
use sp_core::{H256, Pair as _};
use sp_state_machine::{Backend as _, StorageCollection};
use sp_storage::{StateVersion, Storage};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::{generated, ingestion};

const CALLS: u32 = 1;

pub(crate) struct Inputs {
    pub chain: Request,
    pub state: BTreeMap<Vec<u8>, Vec<u8>>,
    pub finalized: Vec<Finalized>,
    pub changes: Vec<StorageCollection>,
}

pub(crate) struct Held {
    pub store: Arc<Store>,
    pub directory: Scratch,
}

pub(crate) fn run() {
    let inputs = prepare_inputs("prepare the shared finality inputs", || inputs(16, 1, 256, true));
    for blocks in [1, 16, 256] {
        let mut prepared = Vec::with_capacity(2);
        shukuzo_test_utils::bench::bench(
            &format!("prepare finality over {blocks} held blocks"),
            1,
            || {
                let followed: Vec<_> = (0..=CALLS).map(|_| held(&inputs, blocks)).collect();
                let sdk: Vec<_> = (0..=CALLS).map(|_| sdk(&inputs, blocks)).collect();
                prepared.push((followed, sdk));
            },
        );
        let (followed, sdk) = prepared.pop().unwrap();
        drop(prepared);
        let headers: Vec<_> = inputs.finalized[1..=blocks]
            .iter()
            .map(|finalized| finalized.header().clone())
            .collect();
        let hashes: Vec<_> = headers.iter().map(Header::hash).collect();
        let mut awaiting = followed.iter();
        shukuzo_test_utils::bench::bench(
            &format!("finalize {blocks} held blocks through the store backend"),
            CALLS,
            || {
                let held = awaiting.next().unwrap();
                let _import = held.store.import_lock().write();
                finalize(&*held.store, &hashes);
            },
        );
        let mut awaiting = sdk.iter();
        shukuzo_test_utils::bench::bench(
            &format!("finalize {blocks} blocks in the SDK memory database handler"),
            CALLS,
            || finalize(awaiting.next().unwrap(), &hashes),
        );
        let last = headers.last().unwrap();
        for held in &followed {
            assert_eq!(held.store.head(), Some((last.number, last.hash())));
            assert_eq!(
                held.store.value(&last.hash(), &generated::key(0)).unwrap(),
                Some((last.number / 16 * 16).encode()),
            );
        }
        for backend in sdk {
            let info = backend.blockchain().info();
            assert_eq!((info.finalized_number, info.finalized_hash), (last.number, last.hash()));
        }
    }
}

/// Loading the input runtime can schedule the Wasmtime cache statistics worker.
pub(crate) fn prepare_inputs<F: FnMut() -> Inputs>(name: &str, mut prepare: F) -> Inputs {
    let mut prepared = Vec::with_capacity(2);
    Scope::SharedProcess.measure(name, 1, || prepared.push(prepare()));
    prepared.pop().unwrap()
}

pub(crate) fn inputs(keys: u32, changed: u32, blocks: u32, rotating: bool) -> Inputs {
    inputs_at(keys, changed, blocks, rotating, 0, 4096)
}

pub(crate) fn inputs_at(
    keys: u32,
    changed: u32,
    blocks: u32,
    rotating: bool,
    first: u32,
    width: u32,
) -> Inputs {
    let mut state: BTreeMap<_, _> =
        (0..keys).map(|index| (generated::key(index), 0_u32.encode())).collect();
    let _ = state.insert(
        sp_storage::well_known_keys::CODE.to_vec(),
        runtime::metadata_code(1, 1, runtime::empty_metadata()),
    );
    let initial = state.clone();
    let mut roots = vec![LayoutV1::<sp_runtime::traits::BlakeTwo256>::trie_root(&state)];
    let changes: Vec<_> = (1_u32..=blocks)
        .map(|number| {
            let writes = (0..changed)
                .map(|index| {
                    let index = if rotating { (number * changed + index) % keys } else { index };
                    let key = generated::key(index);
                    let value = number.encode();
                    let _ = state.insert(key.clone(), value.clone());
                    (key, Some(value))
                })
                .collect();
            roots.push(LayoutV1::<sp_runtime::traits::BlakeTwo256>::trie_root(&state));
            writes
        })
        .collect();
    let headers = history::chain(first, H256::zero(), roots);
    let pair = AuthorityPair::from_seed(&[1; 32]);
    let mut fork = spec::fork(0, (headers[0].hash(), first));
    fork.authorities = vec![(pair.public(), 1)];
    let document =
        serde_json::to_vec(&spec::document("generated", initial.clone(), &[fork])).unwrap();
    let executor = runtime::executor();
    let (chain, _) =
        Request::new(&document, &executor, Some(NonZeroU32::new(width).unwrap()), None).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain.clone(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: generated::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let first = authorities.advance(&headers[..1], None).unwrap().unwrap();
    let proof =
        shukuzo_test_support::justification::justification(headers.last().unwrap(), &[pair], 1, 0)
            .encode();
    let last = authorities.advance(&headers[1..], Some(&proof)).unwrap().unwrap();
    let mut route = vec![last];
    for header in headers[1..].iter().rev().skip(1) {
        route.push(route.last().unwrap().parent(header.clone()).unwrap());
    }
    let finalized = core::iter::once(first).chain(route.into_iter().rev()).collect();
    Inputs { chain, state: initial, finalized, changes }
}

pub(crate) fn bootstrapped(inputs: &Inputs) -> Held {
    bootstrapped_with(inputs, Pruning::default())
}

pub(crate) fn bootstrapped_with(inputs: &Inputs, pruning: Pruning) -> Held {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        inputs.chain.clone(),
        Some(pruning),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: generated::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    {
        let _import = store.import_lock().write();
        let rows = inputs.state.iter().map(|(key, value)| {
            Ok(shukuzo_store::Row {
                child: None,
                key: key.clone(),
                value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
            })
        });
        let _ = store
            .bootstrap(
                rows,
                inputs.finalized[0].header(),
                inputs.finalized[0].justification(),
                None,
            )
            .unwrap();
    }
    Held { store, directory }
}

/// A bootstrapped and closed store holding `inputs`' first `blocks` blocks above its head.
pub(crate) fn held(inputs: &Inputs, blocks: usize) -> Held {
    let held = bootstrapped(inputs);
    held.store.close_all().unwrap();
    hold(&held, inputs, 1..=blocks);
    held
}

/// Imports `inputs`' `blocks` as a following node imports a batch, each the best block, without
/// finality.
pub(crate) fn hold(held: &Held, inputs: &Inputs, blocks: RangeInclusive<usize>) {
    let changes = &inputs.changes[blocks.start() - 1..];
    for (finalized, changes) in inputs.finalized[blocks.clone()].iter().zip(changes) {
        hold_block(&held.store, finalized.header(), changes);
    }
    held.store.finish_import_batch(blocks.count()).unwrap();
}

/// Imports `header` with `changes` over its parent as a following node imports the best block,
/// its root prepared first.
pub(crate) fn hold_block(store: &Arc<Store>, header: &Header, changes: &StorageCollection) {
    let preparing = prepare::Backend::new(Arc::clone(store));
    let (changes, prepared) = ingestion::prepare(&preparing, header, changes);
    let _preparing = preparing.lock();
    let _published = preparing.publish(&header.hash(), prepared);
    let _import = store.import_lock().write();
    ingestion::import(&**store, header.clone(), changes, NewBlockState::Best);
}

/// Finalizes `inputs`' held `blocks` in one operation, as GRANDPA finalizes a route.
pub(crate) fn finalize_held(held: &Held, inputs: &Inputs, blocks: RangeInclusive<usize>) {
    let hashes: Vec<_> = inputs.finalized[blocks].iter().map(Finalized::hash).collect();
    let _import = held.store.import_lock().write();
    finalize(&*held.store, &hashes);
}

pub(crate) fn sdk_empty() -> sc_client_db::Backend<Block> {
    sc_client_db::Backend::new(
        sc_client_db::DatabaseSettings {
            trie_cache_maximum_size: None,
            state_pruning: Some(sc_client_db::PruningMode::ArchiveAll),
            source: sc_client_db::DatabaseSource::Custom {
                db: Arc::new(sp_database::MemDb::new()),
                require_create_flag: true,
            },
            blocks_pruning: sc_client_db::BlocksPruning::KeepAll,
            metrics_registry: None,
        },
        1024,
    )
    .unwrap()
}

pub(crate) fn sdk(inputs: &Inputs, blocks: usize) -> sc_client_db::Backend<Block> {
    let backend = sdk_empty();
    let mut operation = backend.begin_operation().unwrap();
    let root = operation
        .reset_storage(
            Storage { top: inputs.state.clone(), children_default: Default::default() },
            StateVersion::V1,
        )
        .unwrap();
    assert_eq!(root, inputs.finalized[0].header().state_root);
    operation
        .set_block_data(
            inputs.finalized[0].header().clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Final,
        )
        .unwrap();
    backend.commit_operation(operation).unwrap();
    for (finalized, changes) in inputs.finalized[1..=blocks].iter().zip(&inputs.changes) {
        let mut operation = backend.begin_operation().unwrap();
        backend.begin_state_operation(&mut operation, finalized.header().parent_hash).unwrap();
        let (root, transaction) = operation.state().unwrap().unwrap().storage_root(
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            StateVersion::V1,
        );
        assert_eq!(root, finalized.header().state_root);
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(changes.clone(), Vec::new()).unwrap();
        operation
            .set_block_data(
                finalized.header().clone(),
                Some(Vec::new()),
                None,
                None,
                NewBlockState::Best,
            )
            .unwrap();
        backend.commit_operation(operation).unwrap();
    }
    backend
}

fn finalize(backend: &impl sc_client_api::backend::Backend<Block>, hashes: &[H256]) {
    let mut operation = backend.begin_operation().unwrap();
    for hash in hashes {
        operation.mark_finalized(*hash, None).unwrap();
    }
    backend.commit_operation(operation).unwrap();
}
