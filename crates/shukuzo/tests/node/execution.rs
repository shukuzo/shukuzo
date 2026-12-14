//! Historical execution runs the authenticated pre-seal header over its own state.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::FutureExt as _;
use parity_scale_codec::{Compact, Encode as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use sc_network::service::traits::RequestResponseConfig as _;
use sc_network::{IfDisconnected, Litep2pNetworkBackend};
use sc_rpc_spec_v2::archive::{Archive, ArchiveApiServer as _};
use shukuzo_core::block::Block;
use shukuzo_node::{execution, service};
use shukuzo_test_support::{generated, history, runtime, spec};
use shukuzo_test_utils::wait;
use sp_core::Pair as _;
use sp_runtime::DigestItem;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::{StateVersion, well_known_keys};

use crate::{client, node};

mod state_sync;

/// Requests above finality keep the requested height and authenticated head in their refusal.
#[test]
fn historical_execution_names_request_above_finality() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        let (store, _service) = client::start(directory.path(), &document);
        let (config, _) = node::configuration(&document, directory.path(), &["--sync=full"], 32);
        let (_, storage) =
            service::chain(&config, &document, None, core::num::NonZeroU32::new(32), None).unwrap();
        let backend =
            shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
        let recording = execution::Import::new(
            service::client_config(&config, store.chain()),
            &store,
            backend,
            service::EXECUTION_CACHE_BYTES,
        )
        .unwrap();
        let error = execution::worker::import(&store, &recording, 1).unwrap_err();
        assert!(
            matches!(
                error,
                execution::ExecutionError::Store(shukuzo_store::StoreError::MissingHistory {
                    block: 1
                })
            ),
            "{error:?}"
        );
        assert_eq!(store.head().unwrap().0, 0);
    });
}

/// The runtime traps if `execute_block` receives the seal history execution removes.
#[test]
fn historical_execution_removes_the_seal() {
    node::run(async {
        sealed_header(false).await;
    });
}

/// An unavailable runtime method is an execution error, never a reason to refuse its block.
#[test]
fn historical_missing_runtime_method_is_not_a_refusal() {
    node::run(async {
        sealed_header(true).await;
    });
}

async fn sealed_header(missing_method: bool) {
    let version = runtime::version("pre-seal", 1, 1, &[("Core", 5), ("Metadata", 1)]).encode();
    let metadata = runtime::empty_metadata().encode().encode();
    let bytes = |bytes: &[u8]| bytes.iter().map(|byte| format!("\\{byte:02x}")).collect::<String>();
    let digest =
        (sp_core::H256::zero(), Compact(1_u32), sp_core::H256::zero(), sp_core::H256::zero())
            .encoded_size();
    let code = wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (data (i32.const 0) "{version_bytes}")
        (data (i32.const {metadata_at}) "{metadata_bytes}")
        (func (export "Core_version") (param i32 i32) (result i64) i64.const {version_result})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {metadata_result})
        (func (export "{execute_method}") (param $input i32) (param i32) (result i64)
            (if (i32.ne (i32.load8_u offset={digest} (local.get $input)) (i32.const 4))
                (then unreachable))
            i64.const 0))"#,
        execute_method = if missing_method { "unused" } else { "Core_execute_block" },
        version_bytes = bytes(&version),
        metadata_at = version.len(),
        metadata_bytes = bytes(&metadata),
        version_result = sp_runtime_interface::pack_ptr_and_len(0, version.len() as u32),
        metadata_result =
            sp_runtime_interface::pack_ptr_and_len(version.len() as u32, metadata.len() as u32),
    ))
    .unwrap();
    let root = BlakeTwo256::trie_root(
        vec![(well_known_keys::CODE.to_vec(), code.clone())],
        StateVersion::V1,
    );
    let genesis = history::header(0, sp_core::H256::zero(), root);
    let document = serde_json::to_vec(&spec::document(
        "pre-seal",
        [(well_known_keys::CODE.to_vec(), code)],
        &[spec::fork(0, (genesis.hash(), 0))],
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _service) = client::start(directory.path(), &document);
    let (config, _) = node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let (_, storage) =
        service::chain(&config, &document, None, core::num::NonZeroU32::new(32), None).unwrap();
    let backend = shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let signer = sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED);
    let mut header = history::child(&genesis, root);
    header.digest.push(DigestItem::Seal(
        sp_consensus_aura::AURA_ENGINE_ID,
        signer.sign(header.hash().as_bytes()).encode(),
    ));
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let head = store.head();
    let recording = execution::Import::new(
        service::client_config(&config, store.chain()),
        &store,
        Arc::clone(&backend),
        service::EXECUTION_CACHE_BYTES,
    )
    .unwrap();
    if missing_method {
        let error = execution::worker::import(&store, &recording, 1).unwrap_err();
        assert!(!matches!(error, execution::ExecutionError::Refused(_)), "{error:?}");
        assert!(shukuzo_core::error::report(&error).contains("Core_execute_block"));
        assert_eq!(store.head(), head);
        return;
    }
    assert!(execution::worker::import(&store, &recording, 1).unwrap());
    assert!(backend.have_state_at(header.hash(), 1));
    assert_eq!(store.head(), head);
}

/// One SDK `StateSync`, including its proof provider and positioned-node seam, supplies an upper seed.
fn seed(
    store: Arc<shukuzo_store::Store>,
    source: &sp_state_machine::InMemoryBackend<BlakeTwo256>,
    number: u32,
) -> Arc<shukuzo_store::execution::Backend> {
    state_sync::seed(store, number, |start| {
        let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            source,
            1 << 20,
            start,
        )
        .unwrap();
        proof.into_compact_proof::<BlakeTwo256>(*source.root()).unwrap()
    })
}

/// Upper files are readable through state, archive RPC and history points only when the lower execution joins.
pub(crate) async fn joined_ranges() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let (config, _) = node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let (chain, storage) =
        service::chain(&config, &document, None, core::num::NonZeroU32::new(32), None).unwrap();
    std::fs::create_dir_all(&config.data_path).unwrap();
    let store = shukuzo_store::testing::open(
        &service::store_directory(&config.data_path),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let mut headers = vec![store.chain().genesis().clone()];
    let signer = sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED);
    let blocks = store.chain().blocks_per_file();
    for _ in 1..3 * blocks {
        let mut header = history::child(headers.last().unwrap(), headers[0].state_root);
        header.digest.push(DigestItem::Seal(
            sp_consensus_aura::AURA_ENGINE_ID,
            signer.sign(header.hash().as_bytes()).encode(),
        ));
        headers.push(header);
    }
    let target = headers.last().unwrap();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: shukuzo_test_support::justification::justification(target, &[key], 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage.clone(), StateVersion::V1).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[..headers.len() - 1]
            .iter()
            .rev()
            .cloned()
            .map(|header| (header, Vec::new()))
            .collect(),
    )
    .unwrap();
    let service = service::new_partial(&config, Arc::clone(&store), storage.clone()).unwrap();
    let source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let (root, nodes) = source.full_storage_root(
        storage.top.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
        core::iter::empty::<(&sp_storage::ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
        StateVersion::V1,
    );
    let source = sp_state_machine::TrieBackendBuilder::new(nodes, root).build();
    let lower = shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let lower = execution::Import::new(
        service::client_config(&config, store.chain()),
        &store,
        lower,
        service::EXECUTION_CACHE_BYTES,
    )
    .unwrap();
    let upper = execution::Import::new(
        service::client_config(&config, store.chain()),
        &store,
        seed(Arc::clone(&store), &source, blocks - 1),
        service::EXECUTION_CACHE_BYTES,
    )
    .unwrap();
    for number in blocks..3 * blocks {
        assert!(execution::worker::import(&store, &upper, number).unwrap());
    }
    let probe = &headers[(2 * blocks - 1) as usize];
    let module = Archive::new(
        Arc::clone(&service.parts.client),
        Arc::clone(&store),
        store.chain().genesis_hash(),
        Arc::new(service.task_manager.spawn_handle()),
    )
    .into_rpc();
    for joined in [false, true] {
        if joined {
            for number in 1..blocks {
                assert!(execution::worker::import(&store, &lower, number).unwrap());
            }
        }
        let state = service.parts.client.state_at(probe.hash());
        assert_eq!(state.is_ok(), joined);
        if let Ok(state) = state {
            assert_eq!(
                state.storage(well_known_keys::CODE).unwrap(),
                storage.top.get(well_known_keys::CODE).cloned()
            );
        }
        let request = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"archive_v1_storage","params":[probe.hash(),[{"key":"0x3a636f6465","type":"value"}]]}).to_string();
        let (response, mut events) =
            wait::completed("the JSON-RPC request returns", module.raw_json_request(&request, 4))
                .await
                .unwrap();
        assert!(
            serde_json::from_str::<serde_json::Value>(&response).unwrap()["result"].is_number(),
            "{response}"
        );
        let mut error = false;
        let mut value = None;
        wait::completed("the storage subscription sends its done or error event", async {
            while let Some(event) = events.recv().await {
                let event: serde_json::Value = serde_json::from_str(&event).unwrap();
                let result = &event["params"]["result"];
                match result["event"].as_str() {
                    Some("storageError") => {
                        error = true;
                        break;
                    }
                    Some("storageDone") => break,
                    _ => {
                        if result["value"].is_string() {
                            value = result["value"].as_str().map(str::to_owned);
                        }
                    }
                }
            }
        })
        .await;
        assert_eq!(error, !joined);
        if joined {
            assert_eq!(
                value,
                Some(format!("0x{}", hex::encode(&storage.top[well_known_keys::CODE])))
            );
        }
        let head = store.finalized(None).unwrap().unwrap();
        let entry = shukuzo_core::merkle::Entry::Main(
            shukuzo_core::merkle::Entry::of(well_known_keys::CODE).into_owned(),
        );
        let read = store.require_point(&head, &entry, probe.number);
        if joined {
            let (row, _) = read.unwrap().row(
                well_known_keys::CODE,
                shukuzo_store::availability::Provenance::Reported,
                &mut shukuzo_core::memory::Charge::default(),
            );
            let row = row.unwrap().unwrap();
            assert_eq!(
                shukuzo_store::file::storage(row.payload()).unwrap().unwrap().bytes,
                storage.top[well_known_keys::CODE]
            );
        } else {
            let error = read.err().unwrap();
            assert_eq!(error.kind(), shukuzo_store::ErrorKind::Unavailable);
            assert!(
                matches!(error, shukuzo_store::StoreError::MissingHistory { block } if block == probe.number),
                "{error:?}"
            );
        }
    }
}

/// A requesting reception restarts while the SDK server and its duplicate-request record stay alive.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test connects its protocol peer before checking restart admission"
)]
fn restart_never_sends_a_third_identical_state_request() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        let (store, service) = client::start(directory.path(), &document);
        let id = sc_network::config::ProtocolId::from("execution-restart-test");
        let genesis = store.chain().genesis_hash();
        let (state_requests, configuration) =
            sc_network_sync::state_request_handler::StateRequestHandler::<Block, _>::new::<
                Litep2pNetworkBackend,
            >(&id, None, Arc::clone(&service.parts.client), 8);
        let protocol = configuration.protocol_name().clone();
        let server = shukuzo_test_support::network::request_peer(&genesis, &[], configuration);
        let (incoming, _requests) = async_channel::bounded(1);
        let configuration = sc_network_sync::state_request_handler::generate_protocol_config::<
            _,
            Block,
            Litep2pNetworkBackend,
        >(&id, genesis, None, incoming);
        let timeout = configuration.request_timeout;
        let receiver =
            shukuzo_test_support::network::request_peer(&genesis, &[&server], configuration);
        let mut serving = tokio::spawn(state_requests.run());
        let failed = async {
            tokio::select! {
                biased;
                error = shukuzo_test_support::network::died(&receiver, [&server]) => error,
                result = &mut serving => format!("the state request handler ended: {result:?}"),
            }
        }
        .boxed_local()
        .shared();
        // An empty target is rejected before the SDK records a duplicate key, and establishes the connection.
        let _connected = wait::value(
            "the SDK state server answers the connection request",
            shukuzo_test_utils::process::PROGRESS,
            || "the initial state request has no response".to_owned(),
            failed.clone(),
            receiver.network().request(
                server.network().local_peer_id(),
                protocol.clone(),
                Vec::new(),
                None,
                IfDisconnected::TryConnect,
            ),
        )
        .await;
        let connected =
            parking_lot::Mutex::new(BTreeMap::from([(server.network().local_peer_id(), None)]));
        let mut served = BTreeSet::new();
        for attempt in 0..3 {
            let scheduler = execution::Scheduler::new(
                core::num::NonZeroUsize::new(1).unwrap(),
                execution::Span::new(store.chain(), 0, 31).unwrap(),
                Arc::clone(store.chain()),
            );
            scheduler.available(&[[
                store.chain().genesis().clone(),
                history::child(store.chain().genesis(), store.chain().genesis().state_root),
            ]]);
            let reservation = scheduler.reserve(execution::Connection::Connected).unwrap();
            let (_stop, stopped) = tokio::sync::watch::channel(false);
            let receiving = wait::value(
                "the requested starting state is received or cancelled",
                shukuzo_test_utils::process::PROGRESS,
                || format!("attempt {attempt}; {} connected state peers", connected.lock().len()),
                failed.clone(),
                execution::state::receive(
                    Arc::clone(&store),
                    reservation,
                    Arc::new(
                        shukuzo_store::execution::Requests::open(
                            Arc::clone(&store),
                            service::STATE_REQUEST_CACHE_BYTES,
                        )
                        .unwrap(),
                    ),
                    stopped,
                    execution::state::Peers {
                        network: receiver.network(),
                        protocol: (protocol.clone(), timeout),
                        connected: &connected,
                        served: &mut served,
                        parallel: 1,
                    },
                ),
            );
            tokio::pin!(receiving);
            if attempt == 2 {
                assert!(
                    tokio::time::timeout(core::time::Duration::from_millis(100), &mut receiving)
                        .await
                        .is_err()
                );
                drop(_stop);
            }
            let result = receiving.await.unwrap();
            assert_eq!(result.is_some(), attempt < 2);
            drop(result);
            if attempt == 2 {
                assert_eq!(scheduler.status().waiting, 1);
                assert_eq!(scheduler.status().refused, []);
            }
            assert_eq!(
                server.network().peer_reputation(&receiver.network().local_peer_id()),
                0,
                "the native SDK server must never receive a third identical request"
            );
        }
        drop(failed);
        serving.abort();
        assert!(
            wait::completed("the state request handler stops", serving)
                .await
                .unwrap_err()
                .is_cancelled()
        );
    });
}

/// An unfinished range inside BABE restarts from its saved end, across later epochs.
#[test]
fn babe_execution_restarts_inside_a_later_epoch() {
    node::run(async {
        for (stopped, recorded) in [(4, 0_u32), (35, 31)] {
            let directory = shukuzo_test_utils::directory::scratch();
            let document = generated::document(&[(generated::genesis().hash(), 0)]);
            let (store, mut following) = client::start(directory.path(), &document);
            let mut headers = vec![store.chain().genesis().clone()];
            let keys: sp_keystore::KeystorePtr =
                Arc::new(sp_keystore::testing::MemoryKeystore::new());
            let authority = sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED);
            assert_eq!(
                keys.sr25519_generate_new(
                    sp_consensus_babe::KEY_TYPE,
                    Some(&format!("0x{}", hex::encode(generated::SEED)))
                )
                .unwrap(),
                authority.public().into()
            );
            for slot in 1..=85 {
                let parent = headers.last().unwrap();
                let header = if slot < 3 {
                    crate::sync::aura(parent, slot, Vec::new())
                } else {
                    let logs = if (slot - 3) % 10 == 0 {
                        vec![DigestItem::Consensus(
                            sp_consensus_babe::BABE_ENGINE_ID,
                            sp_consensus_babe::ConsensusLog::NextEpochData(
                                sp_consensus_babe::digests::NextEpochDescriptor {
                                    authorities: vec![(
                                        sp_consensus_babe::AuthorityPair::from_seed(
                                            &generated::SEED,
                                        )
                                        .public(),
                                        1,
                                    )],
                                    randomness: [0; 32],
                                },
                            )
                            .encode(),
                        )]
                    } else {
                        Vec::new()
                    };
                    let index = (slot - 3) / 10;
                    let epoch =
                        sc_consensus_babe::Epoch::from(generated::epoch(index, 3 + index * 10));
                    let (digest, _) =
                        sc_consensus_babe::authorship::claim_slot(slot.into(), &epoch, &keys)
                            .unwrap();
                    let mut header = crate::sync::babe(parent, slot, logs);
                    let _ = header.digest.pop();
                    header.digest.logs[0] =
                        DigestItem::PreRuntime(sp_consensus_babe::BABE_ENGINE_ID, digest.encode());
                    header.digest.push(DigestItem::Seal(
                        sp_consensus_babe::BABE_ENGINE_ID,
                        authority.sign(header.hash().as_bytes()).encode(),
                    ));
                    header
                };
                headers.push(header);
            }
            let incoming = headers[1..]
                .iter()
                .map(|header| sc_consensus::IncomingBlock {
                    hash: header.hash(),
                    header: Some(header.clone()),
                    body: Some(Vec::new()),
                    indexed_body: None,
                    justifications: None,
                    origin: None,
                    allow_missing_state: false,
                    skip_execution: false,
                    import_existing: false,
                    state: None,
                })
                .collect();
            for (result, hash) in crate::queue::import(
                &mut following.task_manager,
                &mut following.parts.import_queue,
                sp_consensus::BlockOrigin::NetworkInitialSync,
                incoming,
            )
            .await
            {
                assert!(result.is_ok(), "{hash:?}: {result:?}");
            }
            for number in [31_usize, 63, 85] {
                let finalized = &headers[number];
                following
                    .parts
                    .client
                    .finalize_block(
                        finalized.hash(),
                        Some((
                            sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                            crate::sync::justify(finalized, &generated::SEED, 0),
                        )),
                        true,
                    )
                    .unwrap();
                store.close_all().unwrap();
            }
            let before = following.parts.client.info();
            assert_eq!(before.finalized_number, 85);
            let (config, _) =
                node::configuration(&document, directory.path(), &["--sync=full"], 32);
            let (_, storage) =
                service::chain(&config, &document, None, core::num::NonZeroU32::new(32), None)
                    .unwrap();
            let client_config = service::client_config(&config, store.chain());
            let backend =
                shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
            let recording = execution::Import::new(
                client_config.clone(),
                &store,
                Arc::clone(&backend),
                service::EXECUTION_CACHE_BYTES,
            )
            .unwrap();
            for number in 1..=stopped {
                assert!(execution::worker::import(&store, &recording, number).unwrap());
            }
            assert_eq!(backend.blockchain().info().best_number, stopped);
            let directory = backend.scratch_directory().unwrap();
            drop((recording, backend));
            let saved = shukuzo_store::execution::Backend::stored(&store, 1 << 20)
                .unwrap()
                .stored
                .into_iter()
                .find(|state| state.directory() == directory)
                .unwrap();
            assert_eq!(saved.number(), recorded);
            let backend = saved.restore().unwrap().backend().unwrap();
            let recording = execution::Import::new(
                client_config,
                &store,
                Arc::clone(&backend),
                service::EXECUTION_CACHE_BYTES,
            )
            .unwrap();
            for number in recorded.checked_add(1).unwrap()..=85 {
                assert!(execution::worker::import(&store, &recording, number).unwrap());
            }
            assert_eq!(backend.blockchain().info().best_hash, headers[85].hash());
            let after = following.parts.client.info();
            assert_eq!(before.best_hash, after.best_hash);
            assert_eq!(before.finalized_hash, after.finalized_hash);
        }
    });
}

#[tokio::test]
async fn historical_root_mismatch_refuses_the_block_without_recording_changes() {
    let code = generated::copying(b"input", b"output");
    let top = vec![(well_known_keys::CODE.to_vec(), code), (b"input".to_vec(), vec![1, 2, 3, 4])];
    let root = BlakeTwo256::trie_root(top.clone(), StateVersion::V1);
    let genesis = history::header(0, sp_core::H256::zero(), root);
    let document = serde_json::to_vec(&spec::document(
        "historical",
        top,
        &[spec::fork(0, (genesis.hash(), 0))],
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _following) = client::start(directory.path(), &document);
    let (config, _) = node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let (_, storage) =
        service::chain(&config, &document, None, core::num::NonZeroU32::new(32), None).unwrap();
    let expected = storage.top.clone();
    let backend = shukuzo_store::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let header = crate::sync::aura(&genesis, 1, Vec::new());
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let recording = execution::Import::new(
        service::client_config(&config, store.chain()),
        &store,
        Arc::clone(&backend),
        service::EXECUTION_CACHE_BYTES,
    )
    .unwrap();
    let head = store.head();
    let validated = store.validated().unwrap();
    let ranges = store.executed_ranges().unwrap();
    let captured = store.capture().unwrap();
    let before = sp_blockchain::HeaderBackend::info(backend.blockchain());
    let error = execution::worker::import(&store, &recording, 1).unwrap_err();
    let execution::ExecutionError::Refused(execution::Mismatch::State(error)) = error else {
        panic!("state-root mismatch was not a block refusal: {error:?}");
    };
    assert!(matches!(*error, sp_blockchain::Error::InvalidStateRoot));
    let after = sp_blockchain::HeaderBackend::info(backend.blockchain());
    assert_eq!((after.best_number, after.best_hash), (before.best_number, before.best_hash));
    let state =
        backend.state_at(genesis.hash(), sc_client_api::TrieCacheContext::Untrusted).unwrap();
    assert_eq!(
        state.pairs(Default::default()).unwrap().collect::<Result<BTreeMap<_, _>, _>>().unwrap(),
        expected
    );
    drop(state);
    recording.progress().record().unwrap();
    assert_eq!(store.head(), head);
    assert_eq!(store.validated().unwrap(), validated);
    assert_eq!(store.executed_ranges().unwrap(), ranges);
    assert!(store.capture().unwrap().records().eq(captured.records()));
}
