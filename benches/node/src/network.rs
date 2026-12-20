use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode;
use sc_network::PeerId;
use sc_network::request_responses::IncomingRequest;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_node::{cli, service};
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::{history, runtime, spec};
use shukuzo_test_utils::directory::Scratch;
use sp_consensus_grandpa::AuthorityPair;
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{DigestItem, OpaqueExtrinsic};
use sp_storage::{ChildInfo, StateVersion};
use tokio::runtime::Runtime;

pub(crate) const BLOCKS_PER_FILE: u32 = 64;
pub(crate) const LAST: u32 = 350;
pub(crate) const FIRST: u32 = 128;
pub(crate) const KEYS: u32 = 256;
pub(crate) const CODES: usize = (LAST / BLOCKS_PER_FILE + 1) as usize;

pub(crate) struct Serving {
    pub store: Arc<Store>,
    pub headers: Vec<Header>,
    pub document: Vec<u8>,
    pub storage: shukuzo_store::genesis::Rooted,
    pub directory: Scratch,
}

pub(crate) struct Fixture<'a> {
    pub sizes: &'a [usize],
    pub digest: usize,
    pub codes: Option<&'a [Vec<u8>; CODES]>,
    pub key: fn(u32, u32) -> Vec<u8>,
    pub value: fn(u32) -> Option<Vec<u8>>,
    pub child: Option<&'a ChildInfo>,
}

impl Default for Fixture<'_> {
    fn default() -> Self {
        Self {
            sizes: &[1, 16, 256],
            digest: 0,
            codes: None,
            key: |index, _| key(index),
            value,
            child: None,
        }
    }
}

pub(crate) fn prepare(fixture: Fixture<'_>) -> Serving {
    let Fixture { codes, digest, .. } = fixture;
    let mut prepared = Vec::new();
    let name = if let Some(codes) = codes {
        let bytes: usize = codes.iter().map(Vec::len).sum();
        format!("prepare {} blocks with {CODES} runtimes of {bytes} bytes", LAST + 1)
    } else if digest == 0 {
        format!("prepare network serving of {} blocks", LAST + 1)
    } else {
        format!("prepare {} blocks with {digest} digest bytes", LAST + 1)
    };
    shukuzo_test_utils::bench::bench(&name, 1, || prepared.push(build(&fixture)));
    prepared.pop().unwrap()
}

fn build(fixture: &Fixture<'_>) -> Serving {
    let Fixture { sizes, digest, codes, key, value, child } = *fixture;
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
    let _ = top.insert(sp_storage::well_known_keys::CODE.to_vec(), code);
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
    fork.authorities = vec![(signer.public().into(), 1)];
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
    let executor = runtime::executor();
    let (chain, storage) = Request::try_from_input(
        shukuzo_store::chain::input::Input::parse(&document).unwrap(),
        &executor,
        Some(NonZeroU32::new(BLOCKS_PER_FILE).unwrap()),
        None,
    )
    .unwrap();
    assert_eq!(chain.genesis(), &headers[0]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Some(Pruning {
            states: NonZeroU32::new(LAST - FIRST + 1),
            blocks: NonZeroU32::new(LAST - FIRST + 1),
        }),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::issue,
            budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
        },
        None,
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    for (header, body) in headers.iter().zip(&bodies) {
        let proof = shukuzo_test_support::justification::justification(
            header,
            core::slice::from_ref(&signer),
            1,
            0,
        )
        .encode();
        store.close_all().unwrap();
        let finalized =
            authorities.advance(core::slice::from_ref(header), Some(&proof)).unwrap().unwrap();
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
                    finalized.header(),
                    None,
                )
                .unwrap();
        } else {
            store
                .commit(
                    shukuzo_store::Materialized::received(
                        &store.state().unwrap(),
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
                    )
                    .unwrap(),
                    body.encode(),
                    finalized.justification(),
                )
                .unwrap();
        }
    }
    store.close_all().unwrap();
    let _ = store.prune().unwrap();
    assert_eq!(store.window().start, FIRST);
    Serving { store, headers, document, storage, directory }
}

pub(crate) fn client(built: &Serving) -> Arc<service::Client> {
    let backend = Arc::clone(&built.store);
    let executor = runtime::executor();
    let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
        built.storage.pairs().clone(),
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
    let code =
        codes.filter(|_| number != 0 && number.is_multiple_of(BLOCKS_PER_FILE)).map(|codes| {
            (
                sp_storage::well_known_keys::CODE.to_vec(),
                Some(codes[(number / BLOCKS_PER_FILE) as usize].clone()),
            )
        });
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
    let mut config =
        cli::configuration(&run, cli::chain_spec(document).unwrap(), runtime.handle().clone())
            .unwrap();
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    config
}
