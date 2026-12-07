use core::num::NonZeroU32;
use parity_scale_codec::Encode;
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, LocalBackend, NewBlockState,
};
use sc_network::PeerId;
use sc_network::request_responses::IncomingRequest;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_executor::Executor;
use shukuzo_node::{cli, service};
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::justification::justification;
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::directory::Scratch;
use sp_blockchain::Backend as _;
use sp_consensus_grandpa::AuthorityPair;
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{DigestItem, OpaqueExtrinsic};
use sp_state_machine::Backend as _;
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion, Storage};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tokio::runtime::Runtime;

pub(crate) const BLOCKS_PER_FILE: u32 = 64;
pub(crate) const LAST: u32 = 350;
pub(crate) const FIRST: u32 = 128;
pub(crate) const KEYS: u32 = 256;
pub(crate) const CODES: usize = (LAST / BLOCKS_PER_FILE + 1) as usize;

pub(crate) struct Serving {
    pub client: Arc<service::Client>,
    pub memory:
        Arc<service::ClientOf<sc_client_api::in_mem::Backend<Block>, Executor<HostFunctions>>>,
    pub store: Arc<Store>,
    pub headers: Vec<Header>,
    pub bodies: Vec<Vec<OpaqueExtrinsic>>,
    pub proofs: Vec<Vec<u8>>,
    pub document: Vec<u8>,
    pub storage: Storage,
    pub directory: Scratch,
}

pub(crate) fn prepare() -> Serving {
    prepare_sizes(&[], 0, None, &pools(), |index, _| key(index), value, None)
}

pub(crate) fn prepare_values() -> Serving {
    prepare_sizes(&[1, 16, 256], 0, None, &pools(), |index, _| key(index), value, None)
}

pub(crate) fn prepare_keys(key: fn(u32, u32) -> Vec<u8>) -> Serving {
    prepare_sizes(&[1, 16, 256], 0, None, &pools(), key, value, None)
}

pub(crate) fn prepare_child(child: &ChildInfo, key: fn(u32, u32) -> Vec<u8>) -> Serving {
    prepare_sizes(&[1, 16, 256], 0, None, &pools(), key, value, Some(child))
}

pub(crate) fn prepare_changes(value: fn(u32) -> Option<Vec<u8>>) -> Serving {
    prepare_sizes(&[1, 16, 256], 0, None, &pools(), |index, _| key(index), value, None)
}

pub(crate) fn prepare_headers(bytes: usize, pools: &shukuzo_store::Pools) -> Serving {
    prepare_sizes(&[1, 16, 256], bytes, None, pools, |index, _| key(index), value, None)
}

pub(crate) fn prepare_codes(codes: &[Vec<u8>; CODES], pools: &shukuzo_store::Pools) -> Serving {
    prepare_sizes(&[1, 16, 256], 0, Some(codes), pools, |index, _| key(index), value, None)
}

pub(crate) fn pools() -> shukuzo_store::Pools {
    shukuzo_store::Pools {
        state: Arc::new(
            rayon::ThreadPoolBuilder::new().num_threads(1).use_current_thread().build().unwrap(),
        ),
        closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
        effects: shukuzo_store::sync::issue,
    }
}

fn prepare_sizes(
    sizes: &[usize],
    digest: usize,
    codes: Option<&[Vec<u8>; CODES]>,
    pools: &shukuzo_store::Pools,
    key: fn(u32, u32) -> Vec<u8>,
    value: fn(u32) -> Option<Vec<u8>>,
    child: Option<&ChildInfo>,
) -> Serving {
    let mut prepared = Vec::new();
    let name = if let Some(codes) = codes {
        let bytes: usize = codes.iter().map(Vec::len).sum();
        format!("prepare {} blocks with {CODES} runtimes of {bytes} bytes", LAST + 1)
    } else if digest == 0 {
        format!("prepare network serving of {} blocks", LAST + 1)
    } else {
        format!("prepare {} blocks with {digest} digest bytes", LAST + 1)
    };
    bench(&name, 1, || {
        prepared.push(build(pools.clone(), sizes, digest, codes, key, value, child))
    });
    prepared.pop().unwrap()
}

fn build(
    pools: shukuzo_store::Pools,
    sizes: &[usize],
    digest: usize,
    codes: Option<&[Vec<u8>; CODES]>,
    key: fn(u32, u32) -> Vec<u8>,
    value: fn(u32) -> Option<Vec<u8>>,
    child: Option<&ChildInfo>,
) -> Serving {
    let mut top: BTreeMap<_, _> = (0..KEYS).map(|index| (key(index, 0), vec![9; 64])).collect();
    for (index, size) in sizes.iter().enumerate() {
        let _ = top.insert(key(index as u32, 0), vec![9; *size]);
    }
    let _previous = match value(0) {
        Some(value) => top.insert(key(KEYS - 1, 0), value),
        None => top.remove(&key(KEYS - 1, 0)),
    };
    let code = match codes {
        Some(codes) => codes[0].clone(),
        None => runtime::metadata_code(1, 1, runtime::empty_metadata()),
    };
    let _ = top.insert(CODE.to_vec(), code);
    let child_top = child.map(|child| {
        let mut rows: BTreeMap<_, _> =
            (0..KEYS).map(|index| (key(index, 0), vec![8; 64])).collect();
        for (index, size) in sizes.iter().enumerate() {
            let _ = rows.insert(key(index as u32, 0), vec![8; *size]);
        }
        let _ = rows.insert(key(KEYS - 1, 0), child_value(0).unwrap());
        let root = BlakeTwo256::trie_root(
            rows.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
            StateVersion::V1,
        );
        let _ = top.insert(child.prefixed_storage_key().into_inner(), root.encode());
        rows
    });
    let bodies: Vec<Vec<OpaqueExtrinsic>> = (0..=LAST)
        .map(|number| {
            if number == 0 {
                Vec::new()
            } else {
                let payload = [&number.to_le_bytes()[..], &[3; 60]].concat();
                vec![OpaqueExtrinsic::from_bytes(&payload.encode()).unwrap()]
            }
        })
        .collect();
    let mut state = top.clone();
    let mut child_state = child_top.clone();
    let mut parent = Default::default();
    let headers: Vec<_> = bodies
        .iter()
        .zip(0..=LAST)
        .map(|(body, number)| {
            for (key, value) in writes(number, codes, key, value) {
                let _previous = match value {
                    Some(value) => state.insert(key, value),
                    None => state.remove(&key),
                };
            }
            if let Some((child, rows)) = child.zip(child_state.as_mut()) {
                for (key, value) in writes(number, None, key, child_value) {
                    let _previous = match value {
                        Some(value) => rows.insert(key, value),
                        None => rows.remove(&key),
                    };
                }
                let root = BlakeTwo256::trie_root(
                    rows.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
                    StateVersion::V1,
                );
                let _ = state.insert(child.prefixed_storage_key().into_inner(), root.encode());
            }
            let root = BlakeTwo256::trie_root(
                state.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
                StateVersion::V1,
            );
            let mut header = history::header(number, parent, root);
            header.extrinsics_root = BlakeTwo256::ordered_trie_root(
                body.iter().map(Encode::encode).collect(),
                StateVersion::V1,
            );
            if number != 0 && digest != 0 {
                header.digest.push(DigestItem::Other(vec![number as u8; digest]));
            }
            parent = header.hash();
            header
        })
        .collect();
    let signer = AuthorityPair::from_seed(&[7; 32]);
    let mut fork = spec::fork(0, (headers[0].hash(), 0));
    fork.authorities = vec![(signer.public(), 1)];
    let mut document = spec::document("generated", top.clone(), &[fork]);
    if let Some((child, rows)) = child.zip(child_top.as_ref()) {
        let rows: serde_json::Map<_, _> = rows
            .iter()
            .map(|(key, value)| {
                (
                    format!("0x{}", hex::encode(key)),
                    serde_json::Value::String(format!("0x{}", hex::encode(value))),
                )
            })
            .collect();
        let name = format!("0x{}", hex::encode(child.storage_key()));
        document["genesis"]["raw"]["childrenDefault"][name] = rows.into();
    }
    let document = serde_json::to_vec(&document).unwrap();
    let executor = runtime::executor::<HostFunctions>(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let (chain, storage) =
        Request::new(&document, &executor, Some(NonZeroU32::new(BLOCKS_PER_FILE).unwrap()))
            .unwrap();
    assert_eq!(chain.genesis(), &headers[0]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning {
            states: NonZeroU32::new(LAST - FIRST + 1),
            blocks: NonZeroU32::new(LAST - FIRST + 1),
        }),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools,
            budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let proofs: Vec<_> = headers
        .iter()
        .map(|header| justification(header, core::slice::from_ref(&signer), 1, 0).encode())
        .collect();
    for ((header, body), proof) in headers.iter().zip(&bodies).zip(&proofs) {
        store.close_each(|| (), |(), _| {}).unwrap();
        let finalized =
            authorities.advance(core::slice::from_ref(header), Some(proof)).unwrap().unwrap();
        let _import = store.import_lock().write();
        if header.number == 0 {
            let _ = store
                .bootstrap(
                    top.iter()
                        .map(|(key, value)| {
                            Ok(shukuzo_store::Row {
                                child: None,
                                key: key.clone(),
                                value: StorageBytes {
                                    hashed: value.len() >= 33,
                                    bytes: value.clone(),
                                },
                            })
                        })
                        .chain(child.zip(child_top.as_ref()).into_iter().flat_map(
                            |(child, rows)| {
                                rows.iter().map(move |(key, value)| {
                                    Ok(shukuzo_store::Row {
                                        child: Some(child.clone()),
                                        key: key.clone(),
                                        value: StorageBytes {
                                            hashed: value.len() >= 33,
                                            bytes: value.clone(),
                                        },
                                    })
                                })
                            },
                        )),
                    &finalized,
                    None,
                )
                .unwrap();
        } else {
            let _ = store
                .commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            writes(header.number, codes, key, value).collect(),
                            child
                                .map(|child| {
                                    (
                                        child.storage_key().to_vec(),
                                        writes(header.number, None, key, child_value).collect(),
                                    )
                                })
                                .into_iter()
                                .collect(),
                            StateVersion::V1,
                            shukuzo_store::Parents::seeded(
                                shukuzo_store::SeedableRandomState::fixed(),
                            ),
                        ),
                        body: body.encode(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
                .unwrap();
        }
    }
    store.close_each(|| (), |(), _| {}).unwrap();
    let _ = store.prune().unwrap();
    assert_eq!(store.window().start, FIRST);
    let memory = Arc::new(sc_client_api::in_mem::Backend::<Block>::new());
    for ((header, body), proof) in headers.iter().zip(&bodies).zip(&proofs) {
        let mut operation = memory.begin_operation().unwrap();
        if header.number == 0 {
            // reason: the SDK memory reset derives child roots and requires prefixed child-map keys.
            let mut genesis = storage.clone();
            genesis.top.retain(|key, _| !sp_storage::well_known_keys::is_child_storage_key(key));
            genesis.children_default = genesis
                .children_default
                .into_values()
                .map(|child| (child.child_info.prefixed_storage_key().into_inner(), child))
                .collect();
            let root = operation.reset_storage(genesis, StateVersion::V1).unwrap();
            assert_eq!(root, header.state_root);
        } else {
            memory.begin_state_operation(&mut operation, header.parent_hash).unwrap();
            let changes: Vec<_> = writes(header.number, codes, key, value).collect();
            let child_changes: Vec<_> = child
                .map(|child| {
                    (
                        child.clone(),
                        writes(header.number, None, key, child_value).collect::<Vec<_>>(),
                    )
                })
                .into_iter()
                .collect();
            let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                child_changes.iter().map(|(child, rows)| {
                    (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
                StateVersion::V1,
            );
            assert_eq!(root, header.state_root);
            operation.update_db_storage(transaction).unwrap();
            operation
                .update_storage(
                    changes,
                    child_changes
                        .into_iter()
                        .map(|(child, rows)| (child.storage_key().to_vec(), rows))
                        .collect(),
                )
                .unwrap();
        }
        operation
            .set_block_data(
                header.clone(),
                if header.number >= FIRST { Some(body.clone()) } else { None },
                None,
                Some(sp_runtime::Justifications::from((
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    proof.clone(),
                ))),
                NewBlockState::Final,
            )
            .unwrap();
        memory.commit_operation(operation).unwrap();
    }
    assert!(store.body(headers[(FIRST - 1) as usize].hash()).unwrap().is_none());
    assert!(store.body(headers[FIRST as usize].hash()).unwrap().is_some());
    Serving {
        client: client(Arc::clone(&store), storage.clone()),
        memory: client(memory, storage.clone()),
        store,
        headers,
        bodies,
        proofs,
        document,
        storage,
        directory,
    }
}

fn client<B: LocalBackend<Block> + 'static>(
    backend: Arc<B>,
    storage: Storage,
) -> Arc<service::ClientOf<B, Executor<HostFunctions>>> {
    let executor = runtime::executor::<HostFunctions>(sc_executor::DEFAULT_HEAP_ALLOC_PAGES);
    let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
        storage,
        false,
        Arc::clone(&backend),
        executor.clone(),
    )
    .unwrap();
    Arc::new(
        sc_service::client::new_with_backend(
            backend,
            executor,
            genesis,
            Box::new(sp_core::testing::TaskExecutor::new()),
            None,
            None,
            sc_service::ClientConfig { no_genesis: true, ..Default::default() },
        )
        .unwrap(),
    )
}

pub(crate) fn request(
    runtime: &Runtime,
    inbound: &async_channel::Sender<IncomingRequest>,
    payload: &[u8],
    peer: PeerId,
) -> Vec<u8> {
    runtime.block_on(async {
        let (response, received) = futures::channel::oneshot::channel();
        inbound
            .send(IncomingRequest { peer, payload: payload.to_vec(), pending_response: response })
            .await
            .unwrap();
        let response = received.await.unwrap();
        assert_eq!(response.reputation_changes, []);
        response.result.unwrap()
    })
}

pub(crate) fn places() -> [(&'static str, u32); 6] {
    [
        ("at the head", LAST),
        ("in the open range", 335),
        ("in the newest closed range", 287),
        ("in the oldest closed range", 159),
        ("at the first kept block", FIRST),
        ("below the pruning window", FIRST - 1),
    ]
}

pub(crate) fn key(index: u32) -> Vec<u8> {
    [&[77; 32][..], &index.to_be_bytes()].concat()
}

pub(crate) fn runtime_places() -> Vec<(String, u32)> {
    let mut places: Vec<_> = places()
        .into_iter()
        .filter(|(_, number)| *number >= FIRST)
        .map(|(place, number)| (place.to_owned(), number))
        .collect();
    for number in
        (FIRST / BLOCKS_PER_FILE + 1..=LAST / BLOCKS_PER_FILE).map(|index| index * BLOCKS_PER_FILE)
    {
        places.extend([
            (format!("before the runtime change at {number}"), number - 1),
            (format!("at the runtime change at {number}"), number),
            (format!("after the runtime change at {number}"), number + 1),
        ]);
    }
    places
}

fn value(number: u32) -> Option<Vec<u8>> {
    let mut value = vec![9; 64];
    value[..4].copy_from_slice(&number.to_le_bytes());
    Some(value)
}

fn child_value(number: u32) -> Option<Vec<u8>> {
    let mut value = vec![8; 64];
    value[..4].copy_from_slice(&number.to_le_bytes());
    Some(value)
}

fn writes(
    number: u32,
    codes: Option<&[Vec<u8>; CODES]>,
    key: fn(u32, u32) -> Vec<u8>,
    value: fn(u32) -> Option<Vec<u8>>,
) -> impl Iterator<Item = (Vec<u8>, Option<Vec<u8>>)> {
    let code = codes
        .filter(|_| number != 0 && number.is_multiple_of(BLOCKS_PER_FILE))
        .map(|codes| (CODE.to_vec(), Some(codes[(number / BLOCKS_PER_FILE) as usize].clone())));
    let current = key(KEYS - 1, number);
    let previous = (if number != 0 { Some(key(KEYS - 1, number - 1)) } else { None })
        .filter(|previous| previous != &current)
        .map(|previous| (previous, None));
    [code, previous, Some((current, value(number)))].into_iter().flatten()
}

pub(crate) fn configuration(
    document: &[u8],
    directory: &Path,
    runtime: &Runtime,
) -> sc_service::Configuration {
    let path = directory.join("chain.json");
    std::fs::write(&path, document).unwrap();
    let line = [
        "shukuzo",
        "--chain",
        path.to_str().unwrap(),
        "--base-path",
        directory.to_str().unwrap(),
        "--listen-addr=/ip4/127.0.0.1/tcp/0",
        "--rpc-port=0",
        "--no-prometheus",
    ]
    .map(std::ffi::OsString::from);
    let cli::Command::Run(run) = cli::options::parse(&line).unwrap().command else {
        panic!("the service command")
    };
    let mut config = cli::configuration(
        &run,
        cli::chain_spec(document).unwrap(),
        core::num::NonZeroUsize::new(4).unwrap(),
        runtime.handle().clone(),
    )
    .unwrap();
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    config
}
