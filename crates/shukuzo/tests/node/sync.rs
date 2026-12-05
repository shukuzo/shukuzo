//! The import queue the node assembles over `Store`, over generated chains.

use crate::node::{Running, alive, holds};
use crate::{node, queue};
use shukuzo_test_utils::wait;

use arrow_flight::sql::ProstMessageExt as _;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _};
use parity_scale_codec::{DecodeAll as _, Encode};
use prost::Message as _;
use sc_client_api::backend::{
    AuxStore as _, Backend as _, BlockImportOperation as _, NewBlockState,
};
use sc_client_api::{
    BlockBackend, BlockchainEvents, CallExecutor as _, ExecutorProvider as _, HeaderBackend,
    ProofProvider,
};
use sc_consensus::{
    BasicQueue, BlockImport as _, BlockImportStatus, ImportQueue as _, IncomingBlock,
};
use sc_consensus_grandpa::{GrandpaParams, SharedVoterState, VotingRulesBuilder};
use sc_executor::WasmExecutor;
use sc_network::config::FullNetworkConfiguration;
use sc_network::service::traits::{NetworkService, RequestResponseConfig as _};
use sc_network::{
    Event, IfDisconnected, Litep2pNetworkBackend, NetworkBackend, NetworkPeers as _,
    NetworkRequest as _, NetworkStateInfo as _, NetworkWorker, NotificationService, ProtocolName,
};
use sc_network_sync::service::network::NetworkServiceProvider;
use sc_network_sync::{BlockRequest, Direction, SyncEventStream as _, SyncingService};
use sc_service::config::{DatabaseSource, Multiaddr, MultiaddrWithPeerId, PrometheusConfig, Role};
use sc_service::{BuildNetworkAdvancedParams, Configuration, TaskManager, WarpSyncConfig};
use sc_transaction_pool_api::OffchainTransactionPoolFactory;
use serde_json::json;
use shukuzo_core::block::{Block, Header};
use shukuzo_node::service::{Client, Service};
use shukuzo_node::{cli, service};
use shukuzo_store::Store;
use shukuzo_test_support::levels::logged_calls;
const BLOCKS_PER_FILE: u32 = 32;
use core::net::SocketAddr;
use core::time::Duration;
use shukuzo_store::file::Kind;
use shukuzo_test_support::generated::{SEED, document, genesis};
use shukuzo_test_support::history;
use shukuzo_test_support::justification::justification;
use sp_blockchain::{Backend as _, Info};
use sp_consensus::BlockOrigin;
use sp_consensus_babe::BABE_ENGINE_ID;
use sp_consensus_babe::digests::{NextEpochDescriptor, PreDigest, SecondaryPlainPreDigest};
use sp_consensus_grandpa::{GRANDPA_ENGINE_ID, ScheduledChange};
use sp_core::traits::CallContext;
use sp_core::{H256, Pair as _};
use sp_keystore::Keystore as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{DigestItem, Justifications};
use sp_storage::well_known_keys::CODE;
use sp_storage::{StateVersion, Storage};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use substrate_prometheus_endpoint::Registry;

mod authorities;
mod refusal;

/// The calls `method` of a runtime has received through the executor of every node of this
/// process, including attempts that fail before they enter Wasm.
pub(crate) fn runtime_calls(method: &str) -> usize {
    shukuzo_executor::testing::calls(method)
}

pub(crate) fn aura_input(rows: Vec<(Vec<u8>, Vec<u8>)>) -> (Header, Vec<u8>) {
    let root = BlakeTwo256::trie_root(rows.clone(), StateVersion::V1);
    let genesis = history::header(0, H256::zero(), root);
    let mut input: serde_json::Value =
        serde_json::from_slice(&document(&[(genesis.hash(), 0)])).unwrap();
    input["genesis"]["raw"]["top"] = json!(
        rows.into_iter()
            .map(|(key, value)| (
                format!("0x{}", hex::encode(key)),
                format!("0x{}", hex::encode(value))
            ))
            .collect::<std::collections::BTreeMap<_, _>>()
    );
    (genesis, serde_json::to_vec(&input).unwrap())
}

/// Runs a node test with every scratch owner outside the runtime, including on unwind.
pub(crate) fn run<const N: usize>(
    test: impl AsyncFnOnce([&shukuzo_test_utils::directory::Scratch; N]),
) {
    let directories: [_; N] = core::array::from_fn(|_| shukuzo_test_utils::directory::scratch());
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(wait::completed("the node test completes", test(directories.each_ref())));
}

/// An empty store at `path` over the chain `document` declares and the node's service over it,
/// opened as the binary opens them under its configuration from `args`.
pub(crate) fn open(path: &Path, document: &[u8], args: &[&str]) -> (Configuration, Service) {
    let (config, command) = node::configuration(document, path, args, 32);
    let (store, genesis) = node::store(&config, &command, document, 1).unwrap();
    let service = service::new_partial(&config, store, genesis, None).unwrap();
    (config, service)
}

async fn close(partial: Service) {
    let Service { task_manager, parts } = partial;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
}

/// An empty store over the generated chain finalized from genesis, with the client and import
/// queue over it.
fn node(path: &Path) -> Node {
    let (_, service) = open(path, &document(&[(genesis().hash(), 0)]), &["--sync=full"]);
    Node {
        client: service.parts.client,
        queue: service.parts.import_queue,
        tasks: service.task_manager,
    }
}

struct Node {
    client: Arc<Client>,
    queue: BasicQueue<Block>,
    tasks: TaskManager,
}

impl Node {
    /// Imports `blocks` through the queue as sync delivers them and returns each block's result.
    async fn import(&mut self, blocks: &[(Header, Option<Vec<u8>>)]) -> queue::Processed {
        queue::import(
            &mut self.tasks,
            &mut self.queue,
            BlockOrigin::NetworkBroadcast,
            incoming(blocks),
        )
        .await
    }
}

/// `blocks` with empty bodies, each with its GRANDPA justification, as sync hands them to a queue.
pub(crate) fn incoming(blocks: &[(Header, Option<Vec<u8>>)]) -> Vec<IncomingBlock<Block>> {
    blocks
        .iter()
        .map(|(header, justification)| IncomingBlock {
            hash: header.hash(),
            header: Some(header.clone()),
            body: Some(Vec::new()),
            indexed_body: None,
            justifications: justification
                .clone()
                .map(|proof| Justifications::from((GRANDPA_ENGINE_ID, proof))),
            origin: None,
            allow_missing_state: false,
            skip_execution: false,
            import_existing: false,
            state: None,
        })
        .collect()
}

/// A child of `parent` with state `root`, `engine`'s pre-runtime digest `pre`,
/// the further digest items `logs` and a `DigestItem::Seal` signed by the authority from `SEED`.
pub(crate) fn child(
    parent: &Header,
    root: H256,
    engine: [u8; 4],
    pre: Vec<u8>,
    logs: Vec<DigestItem>,
) -> Header {
    let mut header = history::child(parent, root);
    header.digest.push(DigestItem::PreRuntime(engine, pre));
    for log in logs {
        header.digest.push(log);
    }
    let pre_hash = header.hash();
    let signature = if engine == BABE_ENGINE_ID {
        sp_consensus_babe::AuthorityPair::from_seed(&SEED).sign(pre_hash.as_ref()).encode()
    } else {
        sp_consensus_aura::sr25519::AuthorityPair::from_seed(&SEED).sign(pre_hash.as_ref()).encode()
    };
    header.digest.push(DigestItem::Seal(engine, signature));
    header
}

pub(crate) fn aura(parent: &Header, slot: u64, logs: Vec<DigestItem>) -> Header {
    child(
        parent,
        parent.state_root,
        sp_consensus_aura::AURA_ENGINE_ID,
        sp_consensus_babe::Slot::from(slot).encode(),
        logs,
    )
}

pub(crate) fn babe(parent: &Header, slot: u64, logs: Vec<DigestItem>) -> Header {
    child(
        parent,
        parent.state_root,
        BABE_ENGINE_ID,
        PreDigest::SecondaryPlain(SecondaryPlainPreDigest {
            authority_index: 0,
            slot: slot.into(),
        })
        .encode(),
        logs,
    )
}

/// A GRANDPA justification of `header` by set `set`, whose one authority is the one from `seed`.
pub(crate) fn justify(header: &Header, seed: &[u8; 32], set: u64) -> Vec<u8> {
    justification(header, &[sp_consensus_grandpa::AuthorityPair::from_seed(seed)], 1, set).encode()
}

/// One queue imports a chain authored under Aura and then under BABE: each header's pre-runtime
/// digest selects its engine, so only the BABE blocks carry BABE's block weight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn digest_selects_engine() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = node(directory.path());
    let first = aura(&genesis(), 1, Vec::new());
    let second = aura(&first, 2, Vec::new());
    let descriptor = NextEpochDescriptor {
        authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
        randomness: [0; 32],
    };
    let third = babe(
        &second,
        3,
        vec![DigestItem::Consensus(
            BABE_ENGINE_ID,
            sp_consensus_babe::ConsensusLog::NextEpochData(descriptor).encode(),
        )],
    );
    let fourth = babe(&third, 4, Vec::new());
    let headers = [first, second, third, fourth];
    let blocks = headers.clone().map(|header| (header, None));
    for (result, hash) in node.import(&blocks).await {
        assert!(
            matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))),
            "{hash:?}: {result:?}"
        );
    }
    assert_eq!(node.client.info().best_hash, headers[3].hash());
    let weights = headers
        .iter()
        .map(|header| {
            sc_consensus_babe::aux_schema::load_block_weight(&*node.client, header.hash()).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(weights, [None, None, Some(0), Some(0)]);
}

/// The queue's two verifiers must hand each executed block to the preparation importer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_import_keeps_prepared_roots_across_aura_to_babe() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, mut service) =
        open(directory.path(), &document(&[(genesis().hash(), 0)]), &["--sync=full"]);
    let first = aura(&genesis(), 1, Vec::new());
    let second = aura(&first, 2, Vec::new());
    let third = babe(
        &second,
        3,
        vec![DigestItem::Consensus(
            BABE_ENGINE_ID,
            sp_consensus_babe::ConsensusLog::NextEpochData(NextEpochDescriptor {
                authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
                randomness: [0; 32],
            })
            .encode(),
        )],
    );
    let fourth = babe(&third, 4, Vec::new());
    for header in [&first, &second, &third, &fourth] {
        let before = service.parts.backend.root_updates();
        let imported = queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&[(header.clone(), None)]),
        )
        .await;
        assert!(
            matches!(imported[..], [(Ok(BlockImportStatus::ImportedUnknown(..)), _)]),
            "{imported:?}"
        );
        // reason: generated::code makes no runtime root call; the SDK drains its overlay
        // through full_storage_root once. The queue runs on another thread, so use the Store counter.
        assert_eq!(
            service.parts.backend.root_updates() - before,
            1,
            "block {}: zero extra commit updates",
            header.number
        );
        assert_eq!(service.parts.backend.root_results_held(), 0);
        assert_eq!(service.parts.backend.active_preparations(), 0);
        assert_eq!(service.parts.client.info().best_hash, header.hash());
    }
    let before = service.parts.backend.root_updates();
    let mut known = incoming(&[(fourth.clone(), None)]);
    known[0].import_existing = true;
    let imported = queue::import(
        &mut service.task_manager,
        &mut service.parts.import_queue,
        BlockOrigin::NetworkBroadcast,
        known,
    )
    .await;
    assert!(
        matches!(imported[..], [(Ok(BlockImportStatus::ImportedKnown(4, _)), _)]),
        "{imported:?}"
    );
    assert_eq!(service.parts.backend.root_updates(), before);
    assert_eq!(service.parts.backend.root_results_held(), 0);
    assert_eq!(service.parts.backend.active_preparations(), 0);
    assert_eq!(
        sc_consensus_babe::aux_schema::load_block_weight(&*service.parts.client, first.hash())
            .unwrap(),
        None
    );
    assert_eq!(
        sc_consensus_babe::aux_schema::load_block_weight(&*service.parts.client, third.hash())
            .unwrap(),
        Some(0)
    );
    close(service).await;
}

fn prepared_params(
    header: &Header,
    execute_if_possible: bool,
    body: bool,
    existing: bool,
) -> sc_consensus::BlockImportParams<Block> {
    let mut params =
        sc_consensus::BlockImportParams::new(BlockOrigin::NetworkBroadcast, header.clone());
    params.state_action = if execute_if_possible {
        sc_consensus::StateAction::ExecuteIfPossible
    } else {
        sc_consensus::StateAction::Execute
    };
    params.body = body.then(Vec::new);
    params.import_existing = existing;
    params.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(false));
    params
}

fn no_prepared_updates(store: &Store, before: u64) {
    assert_eq!(
        store.root_updates(),
        before,
        "refusal or header-only forward executes no root update"
    );
    assert_eq!(store.root_results_held(), 0);
    assert_eq!(store.active_preparations(), 0);
}

async fn prepared_starting_state(path: &Path) -> (Service, Header, Header) {
    let input = document(&[(genesis().hash(), 0)]);
    let (config, mut service) = open(path, &input, &["--sync=warp"]);
    let (_, storage) = service::chain(
        &config,
        &input,
        None,
        core::num::NonZeroU32::new(service.parts.backend.chain().blocks_per_file()),
    )
    .unwrap();
    let first = aura(&genesis(), 1, Vec::new());
    let second = aura(&first, 2, Vec::new());
    warp_through_queue(&mut service, storage, &[(second.clone(), 0)]).await;
    assert_eq!(
        service.parts.client.block_status(second.hash()).unwrap(),
        sp_consensus::BlockStatus::InChainWithState
    );
    assert_eq!(
        service.parts.client.block_status(first.hash()).unwrap(),
        sp_consensus::BlockStatus::Unknown
    );
    (service, first, second)
}

#[test]
fn prepared_import_checks_own_block_before_parent() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (mut service, first, second) = prepared_starting_state(directory.path()).await;
        for missing in [true, false] {
            if !missing {
                let _ = shukuzo_store::testing::record_ancestry(
                    &service.parts.backend,
                    vec![(first.clone(), Vec::new()), (genesis(), Vec::new())],
                )
                .unwrap();
                assert_eq!(
                    service.parts.client.block_status(first.hash()).unwrap(),
                    sp_consensus::BlockStatus::InChainPruned
                );
            }
            for execute_if_possible in [false, true] {
                for body in [false, true] {
                    for header in [&second, &first].into_iter().take(if missing { 1 } else { 2 }) {
                        let before = service.parts.backend.root_updates();
                        assert_eq!(
                            alive(
                                "the prepared block import returns",
                                &mut [("importing", &mut service.task_manager)],
                                service.parts.consensus.import_block(prepared_params(
                                    header,
                                    execute_if_possible,
                                    body,
                                    false
                                )),
                            )
                            .await
                            .unwrap(),
                            sc_consensus::ImportResult::AlreadyInChain,
                            "block {}, unknown parent={missing}, execute_if_possible={execute_if_possible}, body={body}",
                            header.number
                        );
                        no_prepared_updates(&service.parts.backend, before);
                    }
                }
            }
        }
        close(service).await;
    });
}

#[test]
fn prepared_import_refuses_known_bad_and_unknown_parents() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (mut service, _first, second) = prepared_starting_state(directory.path()).await;
        let unknown = history::header(3, H256::repeat_byte(9), second.state_root);
        for execute_if_possible in [false, true] {
            for body in [false, true] {
                for header in [&second, &unknown] {
                    let before = service.parts.backend.root_updates();
                    assert_eq!(
                        alive(
                            "the prepared block import returns",
                            &mut [("importing", &mut service.task_manager)],
                            service.parts.consensus.import_block(prepared_params(
                                header,
                                execute_if_possible,
                                body,
                                true
                            )),
                        )
                        .await
                        .unwrap(),
                        sc_consensus::ImportResult::UnknownParent
                    );
                    no_prepared_updates(&service.parts.backend, before);
                }
            }
        }
        close(service).await;

        let directory = shukuzo_test_utils::directory::scratch();
        let bad = aura(&genesis(), 1, Vec::new());
        let mut input: serde_json::Value =
            serde_json::from_slice(&document(&[(genesis().hash(), 0)])).unwrap();
        input["badBlocks"] = json!([bad.hash()]);
        let (_, mut service) =
            open(directory.path(), &serde_json::to_vec(&input).unwrap(), &["--sync=full"]);
        assert!(service.parts.backend.chain().bad_blocks().as_ref().unwrap().contains(&bad.hash()));
        for existing in [false, true] {
            for execute_if_possible in [false, true] {
                for body in [false, true] {
                    let before = service.parts.backend.root_updates();
                    assert_eq!(
                        alive(
                            "the prepared block import returns",
                            &mut [("importing", &mut service.task_manager)],
                            service.parts.consensus.import_block(prepared_params(
                                &bad,
                                execute_if_possible,
                                body,
                                existing
                            )),
                        )
                        .await
                        .unwrap(),
                        sc_consensus::ImportResult::KnownBad
                    );
                    no_prepared_updates(&service.parts.backend, before);
                }
            }
        }
        close(service).await;
    });
}

#[test]
fn prepared_import_preserves_pruned_parent_and_header_only_results() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (mut service, first, second) = prepared_starting_state(directory.path()).await;
        let _ = shukuzo_store::testing::record_ancestry(
            &service.parts.backend,
            vec![(first.clone(), Vec::new()), (genesis(), Vec::new())],
        )
        .unwrap();
        assert_eq!(
            service.parts.client.block_status(first.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainPruned
        );
        let facts = || {
            (
                service.parts.client.header(second.hash()).unwrap(),
                service.parts.client.body(second.hash()).unwrap(),
                service.parts.client.justifications(second.hash()).unwrap(),
            )
        };
        let expected_facts = facts();
        assert_eq!(expected_facts.0, Some(second.clone()));
        assert_eq!(expected_facts.1, Some(Vec::new()));
        assert!(expected_facts.2.as_ref().unwrap().get(GRANDPA_ENGINE_ID).is_some());
        // An SDK notification can still pin the warp target during its stateless re-import.
        // Hold that pin explicitly so parent-state availability cannot depend on unpin scheduling.
        sc_client_api::Backend::pin_block(&*service.parts.backend, second.hash()).unwrap();
        for execute_if_possible in [false, true] {
            for body in [false, true] {
                for header in [&first, &second] {
                    let before = service.parts.backend.root_updates();
                    let result = alive(
                        "the prepared block import returns",
                        &mut [("importing", &mut service.task_manager)],
                        service.parts.consensus.import_block(prepared_params(
                            header,
                            execute_if_possible,
                            body,
                            true,
                        )),
                    )
                    .await
                    .unwrap();
                    let expected = if execute_if_possible {
                        let client = &*service.parts.client;
                        alive(
                            "the prepared block import returns",
                            &mut [("importing", &mut service.task_manager)],
                            client.import_block(prepared_params(
                                header,
                                execute_if_possible,
                                body,
                                true,
                            )),
                        )
                        .await
                        .unwrap()
                    } else {
                        sc_consensus::ImportResult::MissingState
                    };
                    assert_eq!(
                        result, expected,
                        "execute_if_possible={execute_if_possible}, body={body}"
                    );
                    if execute_if_possible {
                        assert!(
                            matches!(result, sc_consensus::ImportResult::Imported(_)),
                            "{result:?}"
                        );
                    }
                    no_prepared_updates(&service.parts.backend, before);
                    let _ = service.parts.client.state_at(first.hash()).unwrap_err();
                }
            }
        }
        assert_eq!(facts(), expected_facts, "kept facts while pinned");
        assert_eq!(
            service.parts.client.block_status(second.hash()).unwrap(),
            sp_consensus::BlockStatus::InChainWithState
        );
        let _ = service.parts.client.state_at(second.hash()).unwrap();
        for (offset, execute_if_possible) in [false, true].into_iter().enumerate() {
            let child = aura(&second, 3 + offset as u64, Vec::new());
            let before = service.parts.backend.root_updates();
            let result = alive(
                "the prepared block import returns",
                &mut [("importing", &mut service.task_manager)],
                service.parts.consensus.import_block(prepared_params(
                    &child,
                    execute_if_possible,
                    false,
                    false,
                )),
            )
            .await
            .unwrap();
            let client = &*service.parts.client;
            let expected = alive(
                "the prepared block import returns",
                &mut [("importing", &mut service.task_manager)],
                client.import_block(prepared_params(&child, execute_if_possible, false, true)),
            )
            .await
            .unwrap();
            assert_eq!(result, expected);
            assert!(matches!(result, sc_consensus::ImportResult::Imported(_)), "{result:?}");
            let _ = service.parts.client.state_at(child.hash()).unwrap_err();
            no_prepared_updates(&service.parts.backend, before);
        }
        sc_client_api::Backend::unpin_block(&*service.parts.backend, second.hash());
        assert_eq!(facts(), expected_facts, "kept facts after unpin");
        close(service).await;
    });
}

#[test]
fn prepared_import_forwards_non_execution_to_sdk() {
    node::run(async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (_, mut service) =
            open(directory.path(), &document(&[(genesis().hash(), 0)]), &["--sync=full"]);
        for body in [false, true] {
            let header = aura(&genesis(), 1 + u64::from(body), Vec::new());
            let before = service.parts.backend.root_updates();
            let mut params = prepared_params(&header, false, body, false);
            params.state_action = sc_consensus::StateAction::Skip;
            let result = alive(
                "the prepared block import returns",
                &mut [("importing", &mut service.task_manager)],
                service.parts.consensus.import_block(params),
            )
            .await
            .unwrap();
            let mut params = prepared_params(&header, false, body, true);
            params.state_action = sc_consensus::StateAction::Skip;
            let client = &*service.parts.client;
            assert_eq!(
                result,
                alive(
                    "the prepared block import returns",
                    &mut [("importing", &mut service.task_manager)],
                    client.import_block(params),
                )
                .await
                .unwrap()
            );
            assert!(matches!(result, sc_consensus::ImportResult::Imported(_)), "{result:?}");
            let _ = service.parts.client.state_at(header.hash()).unwrap_err();
            no_prepared_updates(&service.parts.backend, before);
        }
        close(service).await;
    });
}

/// Block 1 installs new code through `execute_block`; only that new code can produce block 2's
/// independently SDK-derived marker root. Forcing old code for block 2 must fail its import.
#[test]
fn queued_upgrade_executes_new_code_and_keeps_both_facts() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                use redb::{ReadableDatabase as _, ReadableTableMetadata as _};
                use std::io::Write as _;
                const MARKER: &[u8] = b":queued-upgrade-executed";
                const VALUE: &[u8] = b"only runtime two writes this";
                const OLD: &str = "aura_node_upgrade_old";
                const NEW: &str = "aura_node_upgrade_new";
                const OVERRIDE: &str = "aura_node_upgrade_override";
                let new = shukuzo_test_support::generated::aura_counting(2, 12000, NEW, Some((MARKER, VALUE)));
                let old = shukuzo_test_support::generated::aura_counting(1, 6000, OLD, Some((CODE, &new)));
                let replacement = shukuzo_test_support::generated::aura_facts(
                    ("generated", 1),
                    Some(Encode::encode(&6000_u64)),
                    shukuzo_test_support::runtime::storage_metadata(
                        ("Override", 0),
                        "Override",
                        "Value",
                        frame_metadata::v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
                    ),
                    OVERRIDE,
                    Some((CODE, &new)),
                );
                let initial = (
                    0,
                    0,
                    logged_calls(OLD),
                    0,
                    logged_calls(OVERRIDE),
                    0,
                    logged_calls(NEW),
                );
                let hashes = [
                    sp_crypto_hashing::blake2_256(&replacement),
                    sp_crypto_hashing::blake2_256(&new),
                ];
                assert_ne!(hashes[0], hashes[1]);
                let root = |rows| BlakeTwo256::trie_root(rows, StateVersion::V1);
                let (genesis, input) = aura_input(vec![(CODE.to_vec(), old.clone())]);
                let first = child(
                    &genesis,
                    root(vec![(CODE.to_vec(), new.clone())]),
                    sp_consensus_aura::AURA_ENGINE_ID,
                    sp_consensus_babe::Slot::from(1_u64).encode(),
                    vec![DigestItem::RuntimeEnvironmentUpdated],
                );
                let second = child(
                    &first,
                    root(vec![
                        (CODE.to_vec(), new.clone()),
                        (MARKER.to_vec(), VALUE.to_vec()),
                    ]),
                    sp_consensus_aura::AURA_ENGINE_ID,
                    sp_consensus_babe::Slot::from(2_u64).encode(),
                    Vec::new(),
                );
                let third = aura(&second, 3, Vec::new());
                let fourth = aura(&third, 4, Vec::new());
                let directory = core::mem::ManuallyDrop::new(shukuzo_test_utils::directory::scratch());
                let _diagnostic = writeln!(
                    std::io::stderr(),
                    "A6 queued upgrade scratch: {}",
                    directory.path().display()
                );
                std::fs::write(directory.path().join("override.wasm"), &replacement).unwrap();
                let (tasks, database, store, result) = {
                    let (mut config, command) =
                        node::configuration(&input, directory.path(), &["--sync=full"], 32);
                    config.wasm_runtime_overrides = Some(directory.path().to_owned());
                    let (store, initial_state) = node::store(&config, &command, &input, 1).unwrap();
                    let mut service = service::new_partial(&config, store, initial_state, None).unwrap();
                    let store = service.parts.backend.clone();
                    let result = core::panic::AssertUnwindSafe(async {
                        assert_eq!(service.parts.client.info().genesis_hash, genesis.hash());
                        let mut observations = vec![initial];
                        for (header, expected_hash) in [
                            (&first, hashes[0]),
                            (&second, hashes[1]),
                            (&third, hashes[1]),
                            (&fourth, hashes[1]),
                        ] {
                            let mut finality = service.parts.client.finality_notification_stream();
                            let imported = queue::import(
                                &mut service.task_manager,
                                &mut service.parts.import_queue,
                                BlockOrigin::NetworkBroadcast,
                                incoming(&[(header.clone(), Some(justify(header, &SEED, 0)))]),
                            )
                            .await;
                            assert_eq!(imported.len(), 1);
                            assert_eq!(imported[0].1, header.hash());
                            assert!(
                                matches!(&imported[0].0, Ok(BlockImportStatus::ImportedUnknown(..))),
                                "queued upgrade block {}: {imported:?}",
                                header.number
                            );
                            if service.parts.client.info().finalized_hash != header.hash() {
                                // reason: GRANDPA ignores inline justifications between periods unless sync requests one.
                                service.parts.import_queue.service_ref().import_justifications(
                                    sc_network::PeerId::random(),
                                    header.hash(),
                                    header.number,
                                    Justifications::from((GRANDPA_ENGINE_ID, justify(header, &SEED, 0))),
                                );
                                let client = &service.parts.client;
                                alive(
                                    &format!("block {} is finalized", header.number),
                                    &mut [("importing", &mut service.task_manager)],
                                    async {
                                        while client.info().finalized_hash != header.hash() {
                                            let _ = finality.next().await.expect(
                                                "the queued upgrade finality stream stays open",
                                            );
                                        }
                                    },
                                )
                                .await;
                            }
                            assert_eq!(
                                service.parts.client.info().finalized_hash,
                                header.hash(),
                                "finalized after queued block {}",
                                header.number
                            );
                            let finalized = service.parts.backend.finalized(None).unwrap().unwrap();
                            let selected = service.parts
                                .backend
                                .code_at(&finalized, CallContext::Onchain)
                                .unwrap();
                            assert_eq!(
                                selected.code().hash(),
                                expected_hash,
                                "the runtime that executed each queued block"
                            );
                            let _ = selected.code().metadata().unwrap();
                            observations.push((header.number, 0, logged_calls(OLD), 1, logged_calls(OVERRIDE), usize::from(header.number > 1), logged_calls(NEW)));
                            assert_eq!(
                                selected.code().aura_slot_duration().unwrap().as_millis(),
                                if header.number == 1 { 6000 } else { 12000 },
                                "the first post-upgrade verification has the new code's duration"
                            );
                        }
                        eprintln!("upgrade Aura counts (block, expected canonical, observed canonical, expected override, observed override, expected new, observed new): {observations:?}");
                        assert!(observations.iter().all(|(_, expected, observed, replacement, selected, new, calls)| expected == observed && replacement == selected && new == calls), "one Aura execution for the new code hash: {observations:?}");
                        let state = service.parts
                            .backend
                            .state()
                            .unwrap();
                        assert_eq!(
                            sp_state_machine::Backend::storage(&state, CODE).unwrap(),
                            Some(new)
                        );
                        assert_eq!(
                            sp_state_machine::Backend::storage(&state, MARKER).unwrap(),
                            Some(VALUE.to_vec())
                        );
                        assert_eq!(state.merkle().unwrap().root(), fourth.state_root);
                    })
                    .catch_unwind()
                    .await;
                    (
                        service.task_manager,
                        service::store_directory(&config.data_path).join("store.redb"),
                        store,
                        result,
                    )
                };
                let shutdown = core::panic::AssertUnwindSafe(async move {
                    shukuzo_test_support::service::shutdown(tasks).await;
                    drop(Arc::into_inner(store).expect("native owners must release the queued upgrade store"));
                })
                .catch_unwind()
                .await;
                if let Err(shutdown) = shutdown {
                    let _diagnostic = writeln!(
                        std::io::stderr(),
                        "A6 queued upgrade cleanup failed; retained scratch: {}",
                        directory.path().display()
                    );
                    if let Err(original) = result {
                        std::panic::resume_unwind(original);
                    }
                    std::panic::resume_unwind(shutdown);
                }
                let _directory = core::mem::ManuallyDrop::into_inner(directory);
                if let Err(panic) = result {
                    std::panic::resume_unwind(panic);
                }
                let db = redb::Database::open(database).unwrap();
                let read = db.begin_read().unwrap();
                let rows = read
                    .open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes/2"))
                    .unwrap();
                assert_eq!(
                    rows.len().unwrap(),
                    2,
                    "both actual executed codes have successful facts"
                );
                for (hash, spec_version) in hashes.into_iter().zip([1, 2]) {
                    let row = rows.get(hash).unwrap().unwrap();
                    let ((version, selected, calls), duration) = <(
                        (sp_version::RuntimeVersion, Option<Vec<u8>>, Vec<((String, Vec<u8>), Vec<u8>)>),
                        Option<Vec<u8>>,
                    )>::decode_all(&mut row.value())
                    .unwrap();
                    assert_eq!(version.spec_version, spec_version);
                    assert_eq!(
                        shukuzo_core::scale::decode_all::<sp_consensus_aura::SlotDuration>(&duration.unwrap())
                            .unwrap()
                            .as_millis(),
                        u64::from(spec_version) * 6000,
                        "the full-sync Aura verifier persists each executed code's slot duration"
                    );
                    let (_, original) = calls
                        .iter()
                        .find(|((method, input), _)| method == "Metadata_metadata" && input.is_empty())
                        .unwrap();
                    assert_eq!(
                        *original,
                        sp_core::OpaqueMetadata::new(selected.unwrap()).encode()
                    );
                }
            })
    })
}

#[test]
fn aura_slot_duration_matches_sdk_heap_contexts() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let mut trailing = Encode::encode(&60000_u64);
                trailing.push(99);
                let mut excessive_trailing = Encode::encode(&65536_u64);
                excessive_trailing.push(99);
                let mut observations = Vec::new();
                for (target, heap, refused) in [
                    ("aura_node_heap", Encode::encode(&60000_u64), false),
                    ("aura_node_heap_trailing", trailing, false),
                    ("aura_node_heap_malformed", vec![0], false),
                    ("aura_node_heap_excessive", Encode::encode(&65536_u64), true),
                    (
                        "aura_node_heap_excessive_trailing",
                        excessive_trailing,
                        true,
                    ),
                ] {
                    let before = runtime_calls("AuraApi_slot_duration");
                    let code = shukuzo_test_support::generated::aura_counting(
                        1,
                        6000,
                        target,
                        Some((sp_storage::well_known_keys::HEAP_PAGES, &heap)),
                    );
                    let (genesis, input) = aura_input(vec![(CODE.to_vec(), code.clone())]);
                    let directory = shukuzo_test_utils::directory::scratch();
                    let (_, service) = open(directory.path(), &input, &["--sync=full"]);
                    let mut node = Node {
                        client: service.parts.client,
                        queue: service.parts.import_queue,
                        tasks: service.task_manager,
                    };
                    let header = child(
                        &genesis,
                        BlakeTwo256::trie_root(
                            vec![
                                (CODE.to_vec(), code),
                                (sp_storage::well_known_keys::HEAP_PAGES.to_vec(), heap.clone())
                            ],
                            StateVersion::V1,
                        ),
                        sp_consensus_aura::AURA_ENGINE_ID,
                        Encode::encode(&sp_consensus_babe::Slot::from(1_u64)),
                        Vec::new(),
                    );
                    let imported = node.import(&[(header.clone(), None)]).await;
                    assert!(
                        matches!(&imported[0].0, Ok(BlockImportStatus::ImportedUnknown(..))),
                        "{imported:?}"
                    );
                    let sdk = node
                        .client
                        .executor()
                        .call(
                            header.hash(),
                            "AuraApi_slot_duration",
                            &[],
                            CallContext::Offchain,
                        )
                        .map(|bytes| {
                            shukuzo_core::scale::decode_all::<sp_consensus_aura::SlotDuration>(&bytes)
                                .unwrap()
                                .as_millis()
                        });
                    let ours = node
                        .client
                        .state_at(header.hash())
                        .unwrap()
                        .execution_code(CallContext::Offchain)
                        .and_then(|selection| selection.code().aura_slot_duration())
                        .map(|value| value.as_millis());
                    let sdk = sdk.map_err(|error| error.to_string());
                    let ours = ours.map_err(|error| match &error {
                        shukuzo_store::StoreError::CallRuntime(source) => {
                            sp_blockchain::Error::VersionInvalid(source.to_string()).to_string()
                        }
                        _ => core::error::Error::source(&error)
                            .map_or_else(|| error.to_string(), ToString::to_string),
                    });
                    let calls = runtime_calls("AuraApi_slot_duration") - before;
                    let expected_calls = 1 + usize::from(!refused);
                    observations.push(json!({"heap":hex::encode(heap),"expected_refusal":refused,"sdk":sdk,"ours":ours,"expected_calls":expected_calls,"observed_calls":calls,"pass":sdk == ours && sdk.is_err() == refused && calls == expected_calls}));
                }
                eprintln!(
                    "heap SDK comparisons: {}",
                    serde_json::to_string_pretty(&observations).unwrap()
                );
                assert!(
                    observations.iter().all(|row| row["pass"] == true),
                    "heap SDK comparisons: {}",
                    serde_json::to_string_pretty(&observations).unwrap()
                );
            })
    })
}

/// The code hash stays unchanged across the configured substitute boundary, including a
/// later read on a shorter fork; the selected facts must follow the parent height.
#[test]
fn aura_slot_duration_follows_substitute_activation() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                const ORIGINAL: &str = "aura_node_activation_original";
                const SUBSTITUTE: &str = "aura_node_activation_substitute";
                let code = shukuzo_test_support::generated::aura_counting(1, 6000, ORIGINAL, None);
                let replacement = shukuzo_test_support::generated::aura_counting(1, 12000, SUBSTITUTE, None);
                let mut observations = vec![(0, 0, logged_calls(ORIGINAL), 0, logged_calls(SUBSTITUTE))];
                let (genesis, input) = aura_input(vec![(CODE.to_vec(), code.clone())]);
                let mut input: serde_json::Value = serde_json::from_slice(&input).unwrap();
                input["codeSubstitutes"] = json!({"2": format!("0x{}", hex::encode(&replacement))});
                let directory = shukuzo_test_utils::directory::scratch();
                let (_, service) = open(
                    directory.path(),
                    &serde_json::to_vec(&input).unwrap(),
                    &["--sync=full"],
                );
                let mut node = Node {
                    client: service.parts.client,
                    queue: service.parts.import_queue,
                    tasks: service.task_manager,
                };
                let mut parent = genesis.clone();
                for slot in 1..=5 {
                    let header = aura(&parent, slot, Vec::new());
                    let imported = node.import(&[(header.clone(), None)]).await;
                    assert!(
                        matches!(&imported[0].0, Ok(BlockImportStatus::ImportedUnknown(..))),
                        "{imported:?}"
                    );
                    observations.push((
                        slot,
                        1,
                        logged_calls(ORIGINAL),
                        usize::from(slot >= 3),
                        logged_calls(SUBSTITUTE),
                    ));
                    let state = node.client.state_at(header.hash()).unwrap();
                    assert_eq!(
                        sp_state_machine::Backend::storage_hash(&state, CODE).unwrap(),
                        Some(H256::from(sp_crypto_hashing::blake2_256(&code)))
                    );
                    parent = header;
                }
                let fork = aura(&genesis, 10, Vec::new());
                let imported = node.import(&[(fork.clone(), None)]).await;
                assert!(
                    matches!(&imported[0].0, Ok(BlockImportStatus::ImportedUnknown(..))),
                    "{imported:?}"
                );
                observations.push((10, 1, logged_calls(ORIGINAL), 1, logged_calls(SUBSTITUTE)));
                let selected = node
                    .client
                    .state_at(fork.hash())
                    .unwrap()
                    .code(CallContext::Offchain)
                    .unwrap();
                let sdk = sc_consensus_aura::standalone::slot_duration_at::<
                    sp_consensus_aura::sr25519::AuthorityId,
                    _,
                    _,
                >(&*node.client, fork.hash())
                .unwrap();
                assert_eq!(selected.code().aura_slot_duration().unwrap(), sdk);
                eprintln!(
                    "substitute Aura counts (block, expected original, observed original, expected substitute, observed substitute): {observations:?}"
                );
                assert!(
                    observations.iter().all(
                        |(_, expected, observed, replacement, calls)| expected == observed
                            && replacement == calls
                    ),
                    "one fact after activation: {observations:?}"
                );
            })
    })
}

/// Imported forward, a block whose standard set change carries no justification asks sync for
/// one, and GRANDPA keeps the set before it until that block is finalized: the new set's
/// justification of a later block finalizes nothing (`grandpa/src/import.rs:419,741-750`).
/// Crossing such a block needs its justification or a forced hard fork.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_sync_stops_at_justification_less_set_change() {
    const NEXT: [u8; 32] = [3; 32];
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = node(directory.path());
    let change = ScheduledChange {
        next_authorities: vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&NEXT).public(), 1)],
        delay: 0,
    };
    let first = aura(
        &genesis(),
        1,
        vec![DigestItem::Consensus(
            GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change).encode(),
        )],
    );
    let second = aura(&first, 2, Vec::new());
    let third = aura(&second, 3, Vec::new());
    let proof = justify(&third, &NEXT, 1);
    let results = node.import(&[(first, None), (second, None), (third, Some(proof))]).await;
    let needs_justification = results
        .into_iter()
        .map(|(result, hash)| match result {
            Ok(BlockImportStatus::ImportedUnknown(_, aux, _)) => aux.needs_justification,
            other => panic!("{hash:?}: {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(needs_justification, [true, false, false]);
    assert_eq!(node.client.info().finalized_number, 0);
}

/// Imported forward, a standard set change signalled with a delay, whose signalling block
/// carries no justification, asks for none there: GRANDPA asks for the enactment block's, the
/// delay later (`authorities.rs:653`, `import.rs:670`), the set before the change finalizes it,
/// and the new set then finalizes onward. Finney's changes signalled at 5,614,869 and 5,614,888
/// with delay 3 have this shape, so full sync crosses them without a skipped justification.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_sync_crosses_a_delayed_set_change_at_its_enactment() {
    const NEXT: [u8; 32] = [3; 32];
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = node(directory.path());
    let change = ScheduledChange {
        next_authorities: vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&NEXT).public(), 1)],
        delay: 3,
    };
    let signal = aura(
        &genesis(),
        1,
        vec![DigestItem::Consensus(
            GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change).encode(),
        )],
    );
    let second = aura(&signal, 2, Vec::new());
    let third = aura(&second, 3, Vec::new());
    let enacted = aura(&third, 4, Vec::new());
    let next = aura(&enacted, 5, Vec::new());
    let handoff = justify(&enacted, &SEED, 0);
    let results = node
        .import(&[(signal, None), (second, None), (third, None), (enacted.clone(), Some(handoff))])
        .await;
    let needs_justification = results
        .into_iter()
        .map(|(result, hash)| match result {
            Ok(BlockImportStatus::ImportedUnknown(_, aux, _)) => aux.needs_justification,
            other => panic!("{hash:?}: {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(needs_justification, [false, false, false, false]);
    assert_eq!(node.client.info().finalized_hash, enacted.hash());
    for (result, hash) in node.import(&[(next.clone(), None)]).await {
        assert!(
            matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))),
            "{hash:?}: {result:?}"
        );
    }
    let mut finality = node.client.finality_notification_stream();
    // reason: GRANDPA ignores inline justifications between periods unless sync requests one.
    node.queue.service_ref().import_justifications(
        sc_network::PeerId::random(),
        next.hash(),
        next.number,
        Justifications::from((GRANDPA_ENGINE_ID, justify(&next, &NEXT, 1))),
    );
    let client = &node.client;
    alive(
        "the justified block past the enactment is finalized",
        &mut [("importing", &mut node.tasks)],
        async {
            while client.info().finalized_hash != next.hash() {
                let _ = finality.next().await.expect("the client's finality stream stays open");
            }
        },
    )
    .await;
}

/// The bound address another in-process node dials to reach `network`.
fn address(network: &Arc<dyn NetworkService>) -> MultiaddrWithPeerId {
    MultiaddrWithPeerId {
        multiaddr: network.listen_addresses()[0].clone(),
        peer_id: network.local_peer_id(),
    }
}

fn port(address: &Multiaddr) -> u16 {
    address
        .iter()
        .find_map(|protocol| {
            if let sc_network::multiaddr::Protocol::Tcp(port) = protocol {
                Some(port)
            } else {
                None
            }
        })
        .unwrap()
}

#[test]
fn peer_address_is_bound_before_publication() {
    run(async |[directory]| {
        let (config, service) =
            open(directory.path(), &document(&[(genesis().hash(), 0)]), &["--sync=full"]);
        let claimed =
            std::net::TcpListener::bind(("127.0.0.1", port(&config.network.listen_addresses[0])))
                .unwrap();
        let (tasks, network, _, _) = Running::start(config, service);
        let peer = address(&network);
        drop(claimed);
        let _ = std::net::TcpListener::bind(("127.0.0.1", port(&peer.multiaddr))).unwrap_err();
        tasks.stop().await;
    });
}

type Follower<'a> = (&'a str, Arc<dyn HeaderBackend<Block>>, &'a mut dyn node::Mortal);

/// Waits until `condition` holds of `client`'s chain information, while the nodes `nodes` live.
async fn until<C: HeaderBackend<Block> + ?Sized>(
    what: &str,
    nodes: &mut [(&str, &mut dyn node::Mortal)],
    client: &Arc<C>,
    condition: impl Fn(&Info<Block>) -> bool,
) {
    holds(what, nodes, async || condition(&client.info())).await;
}

/// Waits until `ready` holds of `store`, checking it at each of the store's commits, while the
/// nodes `nodes` live.
async fn committed(
    what: &str,
    nodes: &mut [(&str, &mut dyn node::Mortal)],
    store: &Store,
    ready: impl Fn() -> bool,
) {
    alive(what, nodes, async {
        loop {
            // reason: a store a failed task ended fails this wait through its node's death, which
            // names the task.
            let Ok(commit) = store.changed() else {
                return core::future::pending().await;
            };
            if ready() {
                break;
            }
            if commit.await.is_err() {
                return core::future::pending().await;
            }
        }
    })
    .await;
}

/// How long the built binary, a child process, may take to reach its peer before the test stops
/// it: a test the runner ends would leave the child running.
const GENERATED: Duration = Duration::from_secs(60);

/// The SDK builder's sync engine, exposed separately so its command-channel lifetime can be
/// exercised without a network worker holding another command handle.
#[expect(clippy::type_complexity, reason = "the SDK's engine and network handles")]
pub(crate) fn sdk_syncing<Net: NetworkBackend<Block, H256>, C>(
    config: &Configuration,
    client: Arc<C>,
    tasks: &TaskManager,
    net_config: &mut FullNetworkConfiguration<Block, H256, Net>,
    imports: Box<dyn sc_consensus::import_queue::ImportQueueService<Block>>,
    warp_sync_config: Option<WarpSyncConfig<Block>>,
    metrics: sc_network::NotificationMetrics,
) -> (
    core::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
    SyncingService<Block>,
    Net::NotificationProtocolConfig,
    NetworkServiceProvider,
)
where
    C: HeaderBackend<Block>
        + BlockBackend<Block>
        + sp_blockchain::HeaderMetadata<Block, Error = sp_blockchain::Error>
        + ProofProvider<Block>
        + 'static,
{
    let provider = NetworkServiceProvider::new();
    let spawn = tasks.spawn_handle();
    let registry = config.prometheus_config.as_ref().map(|config| &config.registry);
    let downloader = sc_service::build_default_block_downloader(
        &config.protocol_id(),
        config.chain_spec.fork_id(),
        net_config,
        provider.handle(),
        Arc::clone(&client),
        config.network.default_peers_set.in_peers as usize
            + config.network.default_peers_set.out_peers as usize,
        &spawn,
    );
    let strategy = sc_service::build_polkadot_syncing_strategy(
        config.protocol_id(),
        config.chain_spec.fork_id(),
        net_config,
        warp_sync_config,
        downloader,
        Arc::clone(&client),
        &spawn,
        registry,
    )
    .unwrap();
    let (engine, sync, announces) = sc_network_sync::engine::SyncingEngine::new(
        sc_network::config::Roles::from(&config.role),
        client,
        registry,
        metrics,
        net_config,
        config.protocol_id(),
        config.chain_spec.fork_id(),
        Box::new(sp_consensus::block_validation::DefaultBlockAnnounceValidator),
        strategy,
        provider.handle(),
        imports,
        net_config.peer_store_handle(),
    )
    .unwrap();
    // reason: the SDK engine polls its command channel with `select_next_some`. As in the
    // product's service, its own command handle must live until the engine future drops.
    let commands = sync.clone();
    let engine = async move {
        engine.run().await;
        drop(commands);
    };
    (Box::pin(engine), sync, announces, provider)
}

/// The network an SDK peer builds over `client`, as Subtensor's `new_full` builds it, with
/// GRANDPA's notification protocol and `warp_sync_config`: a stand-in for a Subtensor node.
#[expect(clippy::type_complexity, reason = "the SDK's network handles")]
fn sdk_network<
    Net: NetworkBackend<Block, H256>,
    C,
    P: sc_transaction_pool_api::TransactionPool<Block = Block, Hash = H256> + 'static,
>(
    config: &Configuration,
    client: Arc<C>,
    tasks: &TaskManager,
    pool: Arc<P>,
    queue: BasicQueue<Block>,
    warp_sync_config: Option<WarpSyncConfig<Block>>,
) -> (
    Arc<dyn NetworkService>,
    Arc<SyncingService<Block>>,
    Box<dyn NotificationService>,
    ProtocolName,
    tokio::sync::oneshot::Receiver<String>,
    Box<dyn core::any::Any + Send>,
)
where
    C: sp_api::ProvideRuntimeApi<Block>
        + sp_blockchain::HeaderMetadata<Block, Error = sp_blockchain::Error>
        + sp_consensus::block_validation::Chain<Block>
        + BlockBackend<Block>
        + sp_runtime::traits::BlockIdTo<Block, Error = sp_blockchain::Error>
        + ProofProvider<Block>
        + HeaderBackend<Block>
        + BlockchainEvents<Block>
        + 'static,
{
    let mut net_config = FullNetworkConfiguration::<_, _, Net>::new(&config.network, None);
    let metrics = Net::register_notification_metrics(None);
    let protocol_name = sc_consensus_grandpa::protocol_standard_name(
        &client.info().genesis_hash,
        &config.chain_spec,
    );
    let (protocol, notifications) = sc_consensus_grandpa::grandpa_peers_set_config::<Block, Net>(
        protocol_name.clone(),
        metrics.clone(),
        net_config.peer_store_handle(),
    );
    net_config.add_notification_protocol(protocol);
    let (engine, sync_service, block_announce_config, network_service_provider) =
        sdk_syncing::<Net, _>(
            config,
            Arc::clone(&client),
            tasks,
            &mut net_config,
            queue.service(),
            warp_sync_config,
            metrics.clone(),
        );
    let ended = node::watch_task(tasks, "syncing", engine);
    let (network, system_rpc, transactions, sync) =
        sc_service::build_network_advanced(BuildNetworkAdvancedParams {
            role: config.role,
            protocol_id: config.protocol_id(),
            fork_id: config.chain_spec.fork_id(),
            ipfs_server: config.network.ipfs_server,
            announce_block: config.announce_block,
            net_config,
            client,
            transaction_pool: pool,
            spawn_handle: tasks.spawn_handle(),
            import_queue: queue,
            sync_service,
            block_announce_config,
            network_service_provider,
            metrics_registry: config.prometheus_config.as_ref().map(|config| &config.registry),
            metrics,
        })
        .unwrap();
    // reason: the transaction handler polls its controller with `select_next_some` over an
    // async-channel receiver, whose termination can change between selection and polling.
    // Return these handles to the shutdown owner: signalling the tasks is not enough to
    // release them, because an in-flight poll may still use the controller's receiver.
    (network, sync, notifications, protocol_name, ended, Box::new((system_rpc, transactions)))
}

/// The service refuses a sync mode it cannot follow before it creates its store: `--sync full` over
/// a chain whose first hard fork is not genesis while the store holds no state from it, naming the
/// hard fork, because SDK GRANDPA cannot follow finality from genesis there. A chain finalized from
/// genesis starts in full sync, and an archive warp-syncs.
#[test]
fn sync_mode_follows_first_hard_fork() {
    run(async |[root]| {
        let third = aura(&aura(&aura(&genesis(), 1, Vec::new()), 2, Vec::new()), 3, Vec::new());
        let hard_fork = format!(
            "--sync full follows GRANDPA from genesis, but the chain's first hard fork is block 3 {:?} and the store holds no state from it; start with --sync warp",
            third.hash()
        );
        let later = (third.hash(), 3);
        let first = (genesis().hash(), 0);
        for (index, (fork, args, refused)) in [
            (later, &["--sync=full"][..], Some(hard_fork.as_str())),
            (later, &["--sync=warp"][..], None),
            (first, &["--sync=full"][..], None),
            (first, &["--sync=warp", "--state-pruning=all"][..], None),
        ]
        .into_iter()
        .enumerate()
        {
            let directory = root.path().join(index.to_string());
            let input = document(&[fork]);
            let (config, command) = node::configuration(&input, &directory, args, 32);
            match (node::store(&config, &command, &input, 1), refused) {
                (Err(error), Some(refusal)) => {
                    // reason: the refusal reaches the operator as itself, with no error-type prefix.
                    assert_eq!(shukuzo_core::error::report(&error), refusal);
                    assert!(
                        !service::store_directory(&config.data_path).try_exists().unwrap(),
                        "{args:?} over the hard fork at {fork:?} created its store"
                    );
                }
                (Ok((store, genesis)), None) => {
                    let service = service::new_partial(&config, store, genesis, None).unwrap();
                    let (tasks, network, rpc, _) = Running::start(config, service);
                    // reason: the JSON-RPC handlers hold the transaction pool, whose background task
                    // serves it until its last handle drops.
                    drop((network, rpc));
                    tasks.stop().await;
                }
                (opened, _) => {
                    panic!("{args:?} over the hard fork at {fork:?}: {:?}", opened.err())
                }
            }
        }
    });
}

/// Subtensor's Finney chain spec as it ships starts at genesis with set 0, so `--sync full` opens
/// over it, and the client over its store at Finney's genesis hash and header, as an unmodified
/// `node-subtensor` full-syncs Finney; the same spec with Shukuzo's extension declaring no hard
/// fork, whose first is then the trusted checkpoint, is still refused before its store is
/// created, naming block 8,867,448.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finney_full_sync_follows_its_genesis_first_hard_fork() {
    let shipped = shukuzo_test_utils::vectors::protected("chain/finney/source.json");
    let declared = shukuzo_test_support::spec::finney(&[]);
    let checkpoint =
        shukuzo_test_support::spec::checkpoint(&serde_json::from_slice(&shipped).unwrap());
    for (input, refused) in [
        (shipped.clone(), None),
        (
            declared,
            Some(format!(
                "--sync full follows GRANDPA from genesis, but the chain's first hard fork is block 8867448 {:?} and the store holds no state from it; start with --sync warp",
                checkpoint.hash()
            )),
        ),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (config, command) = node::configuration(&input, directory.path(), &["--sync=full"], 32);
        match (node::store(&config, &command, &input, 1), refused) {
            (Ok((store, genesis)), None) => {
                let expected: serde_json::Value = serde_json::from_slice(
                    &shukuzo_test_utils::vectors::protected("chain/finney/expected.json"),
                )
                .unwrap();
                let hash: H256 = serde_json::from_value(expected["genesis_hash"].clone()).unwrap();
                assert_eq!(store.chain().first_hard_fork(), (hash, 0));
                let client = service::new_partial(&config, Arc::clone(&store), genesis, None)
                    .unwrap()
                    .parts
                    .client;
                assert_eq!(client.info().genesis_hash, hash);
                assert_eq!(client.header(hash).unwrap().as_ref(), Some(store.chain().genesis()));
            }
            (Err(error), Some(refusal)) => {
                assert_eq!(shukuzo_core::error::report(&error), refusal);
                assert!(!service::store_directory(&config.data_path).try_exists().unwrap());
            }
            (opened, refused) => panic!("{refused:?}: {:?}", opened.err()),
        }
    }
}

/// The node's GRANDPA voter, a non-authority at Subtensor's justification period of 512 blocks,
/// finalizes from the commits an authority's voter gossips, and the store commits each
/// finalization as SDK GRANDPA made it: the second lies within the first's period, so the voter
/// gives it no justification, and the store commits it all the same. The node's one SDK state
/// request for its finalized block's whole state is answered from the authority's store by the
/// unchanged `StateRequestHandler`, with a range proof that the SDK's `verify_range_proof`, as
/// state sync checks it, finds complete against that block's state root.
#[test]
fn voter_finalization_commits() {
    run(async |[authority, directory]| {
        let input = document(&[(genesis().hash(), 0)]);
        let (mut config, command) =
            node::configuration(&input, authority.path(), &["--sync=full"], 32);
        config.role = Role::Authority;
        let (store, storage) = node::store(&config, &command, &input, 1).unwrap();
        let Service {
            task_manager: tasks,
            parts:
                service::Parts {
                    client,
                    keystore_container: keystore,
                    import_queue: queue,
                    transaction_pool: pool,
                    link,
                    voter: registration,
                    backend: _,
                    genesis: _,
                    serving: _,
                    consensus: _,
                },
        } = service::new_partial(&config, store, storage, None).unwrap();
        let _ = keystore
            .keystore()
            .ed25519_generate_new(
                sp_consensus_grandpa::KEY_TYPE,
                Some(&format!("0x{}", hex::encode(SEED))),
            )
            .unwrap();
        let mut imports = queue.service();
        let (network, sync, notification_service, protocol_name, syncing_ended, commands) =
            sdk_network::<Litep2pNetworkBackend, _, _>(
                &config,
                Arc::clone(&client),
                &tasks,
                Arc::clone(&pool),
                queue,
                None,
            );
        let voter = sc_consensus_grandpa::run_grandpa_voter(GrandpaParams {
            config: sc_consensus_grandpa::Config {
                gossip_duration: Duration::from_millis(333),
                justification_generation_period: service::GRANDPA_JUSTIFICATION_PERIOD,
                name: None,
                observer_enabled: false,
                keystore: Some(keystore.keystore()),
                local_role: Role::Authority,
                telemetry: None,
                protocol_name,
            },
            link,
            network: Arc::clone(&network),
            sync: Arc::clone(&sync),
            notification_service,
            voting_rule: VotingRulesBuilder::default().build(),
            prometheus_registry: None,
            shared_voter_state: SharedVoterState::empty(),
            telemetry: None,
            offchain_tx_pool_factory: OffchainTransactionPoolFactory::new(pool),
        })
        .unwrap();
        let _shutdown = registration.start(&tasks.spawn_essential_handle(), Box::pin(voter));
        let mut authority = node::Sdk::new(tasks, client.clone()).with_task(syncing_ended);

        let (node_config, service) = open(
            directory.path(),
            &input,
            &["--sync=full", &format!("--bootnodes={}", address(&network))],
        );
        let node = Arc::clone(&service.parts.client);
        let (mut running, node_network, _, _) = Running::start(node_config, service);
        connected(
            &sync,
            &[&address(&node_network)],
            &mut [("authority", &mut authority), ("node", &mut running)],
        )
        .await;

        let mut parent = genesis();
        let mut finalized = 0;
        for slot in [1, 7] {
            let blocks = (slot..slot + 6)
                .map(|slot| {
                    parent = aura(&parent, slot, Vec::new());
                    (parent.clone(), None)
                })
                .collect::<Vec<_>>();
            extend(
                &mut *imports,
                &blocks,
                &[&*node],
                &mut [("authority", &mut authority), ("node", &mut running)],
            )
            .await;
            until(
                &format!("the node finalizes a block above {finalized}"),
                &mut [("authority", &mut authority), ("node", &mut running)],
                &node,
                |info| info.finalized_number > finalized,
            )
            .await;
            let info = node.info();
            finalized = info.finalized_number;
            assert_eq!(
                info.finalized_state,
                Some((info.finalized_hash, finalized)),
                "block {finalized} is finalized without its state committed"
            );
            if slot == 7 {
                assert_eq!(node.justifications(info.finalized_hash).unwrap(), None);
            }
        }
        let state = sc_network_sync::state_request_handler::generate_protocol_config::<
            _,
            Block,
            Litep2pNetworkBackend,
        >(
            &config.protocol_id(),
            client.info().genesis_hash,
            config.chain_spec.fork_id(),
            async_channel::bounded(1).0,
        );
        let header = node.header(node.info().finalized_hash).unwrap().unwrap();
        let (bytes, _) = alive(
            "the authority answers the finalized block's state request",
            &mut [("authority", &mut authority), ("node", &mut running)],
            node_network.request(
                network.local_peer_id(),
                state.protocol_name().clone(),
                prost_sdk::Message::encode_to_vec(&sc_network_sync::StateRequest {
                    block: header.hash().encode(),
                    start: Vec::new(),
                    no_proof: false,
                }),
                None,
                IfDisconnected::TryConnect,
            ),
        )
        .await
        .unwrap();
        let response =
            <sc_network_sync::StateResponse as prost_sdk::Message>::decode(&*bytes).unwrap();
        let proof = sp_trie::CompactProof::decode_all(&mut response.proof.as_slice()).unwrap();
        let (_, depth) = node.verify_range_proof(header.state_root, proof, &[]).unwrap();
        assert_eq!(depth, 0);
        drop(node_network);
        running.stop().await;
        shukuzo_test_support::service::shutdown_keeping(authority.tasks, commands).await;
    });
}

/// A started node's directory stays open after its tasks have ended and every handle the caller
/// held has dropped, while an owner of its store that no task registry lists, as a JSON-RPC
/// serving thread is until it observes the server's stop, has not let go: its database has not
/// closed and a second open is refused. Once that owner lets go, the database closes and the
/// directory opens again.
#[test]
fn directory_reopens_once_the_store_is_released() {
    run(async |[directory]| {
        let input = document(&[(genesis().hash(), 0)]);
        let (config, service) = open(directory.path(), &input, &["--sync=full"]);
        let store = Arc::clone(&service.parts.backend);
        let (tasks, ..) = Running::start(config, service);
        let (release, gate) = futures::channel::oneshot::channel::<()>();
        let owner = Arc::clone(&store);
        let owning = tokio::spawn(async move {
            wait::completed("the startup gate is released", gate).await.unwrap();
            drop(owner);
        });
        tasks.stop().await;
        let closed = store.closed();
        drop(store);
        assert!(!closed.wait(Duration::ZERO));
        let (config, command) = node::configuration(&input, directory.path(), &["--sync=full"], 32);
        let refused = node::store(&config, &command, &input, 1).map(drop).unwrap_err();
        assert!(
            matches!(
                &*refused,
                sc_cli::Error::Application(cause) if matches!(
                    cause.downcast_ref::<shukuzo_store::StoreError>(),
                    Some(shukuzo_store::StoreError::StoreBusy)
                )
            ),
            "{refused:#}"
        );
        release.send(()).unwrap();
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
        let (_, service) = open(directory.path(), &input, &["--sync=full"]);
        close(service).await;
        wait::completed("the queued startup task releases its store", owning).await.unwrap();
    });
}

/// Returns once the database `store` opened has closed, as the binary's stop waits for it, so its
/// directory opens again. The node's tasks having ended is not enough: the JSON-RPC serving
/// threads, which no task registry lists, own the store until they observe the server's stop.
async fn released(store: Arc<Store>) {
    let closed = store.closed();
    drop(store);
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
}

/// An empty node warp-syncs from a node that holds a chain finalized from genesis: the serving
/// node generates the warp proof from its store and GRANDPA's records, the empty node verifies it
/// over its chain input's hard forks, downloads the target block and its state through the SDK's
/// state requests, and imports that state, whose root `Client` checks against the target's header.
/// The target is the empty node's first hard fork.
#[test]
fn node_warp_syncs_from_node() {
    run(async |[serving, directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let third = aura(&second, 3, Vec::new());
        let input = document(&[(genesis().hash(), 0)]);
        let (config, mut service) = open(serving.path(), &input, &["--sync=full"]);
        let proof = justify(&third, &SEED, 0);
        let blocks = [(first, None), (second, None), (third.clone(), Some(proof))];
        for (result, hash) in queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(&blocks),
        )
        .await
        {
            assert!(
                matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))),
                "{hash:?}: {result:?}"
            );
        }
        assert_eq!(service.parts.client.info().finalized_hash, third.hash());
        let (mut serving, network, _, _) = Running::start(config, service);

        let warping = document(&[(third.hash(), third.number)]);
        let (warp_config, service) = open(
            directory.path(),
            &warping,
            &["--sync=warp", &format!("--bootnodes={}", address(&network))],
        );
        let (client, store) =
            (Arc::clone(&service.parts.client), Arc::clone(&service.parts.backend));
        assert_eq!(client.info().finalized_state, None);
        let (mut syncing, ..) = Running::start(warp_config, service);
        until(
            "the warping node finalizes the warp target",
            &mut [("serving", &mut serving), ("warping", &mut syncing)],
            &client,
            |info| info.finalized_hash == third.hash(),
        )
        .await;
        assert_eq!(client.info().finalized_state, Some((third.hash(), 3)));
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), third.state_root);
        syncing.stop().await;
        drop(client);
        released(store).await;

        // reason: the store now holds its first hard fork's state, so it restarts in full sync, as
        // the SDK continues a synced database in full sync.
        let (config, service) = open(directory.path(), &warping, &["--sync=full"]);
        let client = Arc::clone(&service.parts.client);
        let (tasks, network, rpc, _) = Running::start(config, service);
        assert_eq!(client.info().finalized_state, Some((third.hash(), 3)));
        drop((client, network, rpc));
        tasks.stop().await;
        serving.stop().await;
    });
}

#[tokio::test]
async fn node_configuration_preserves_chain_bootnodes_and_explicit_peers() {
    use clap::CommandFactory as _;
    use sc_cli::SubstrateCli as _;

    let input = shukuzo_test_support::spec::finney(&[]);
    let document: serde_json::Value = serde_json::from_slice(&input).unwrap();
    let bootnodes: Vec<MultiaddrWithPeerId> = document["bootNodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|address| address.as_str().unwrap().parse().unwrap())
        .collect();
    assert_ne!(bootnodes, []);
    let peer: MultiaddrWithPeerId =
        "/ip4/127.0.0.1/tcp/30333/p2p/12D3KooWEyoppNCUx8Yx66oV9fJnriXwCcXwDDUA2kj6vnc6iDEp"
            .parse()
            .unwrap();
    assert!(!bootnodes.contains(&peer));
    for explicit in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let chain = directory.path().join("chain.json");
        std::fs::write(&chain, &input).unwrap();
        let mut arguments = vec![
            "shukuzo".to_owned(),
            "--chain".to_owned(),
            chain.to_str().unwrap().to_owned(),
            "--base-path".to_owned(),
            directory.path().to_str().unwrap().to_owned(),
            "--sync=warp".to_owned(),
            "--no-prometheus".to_owned(),
        ];
        let mut expected = bootnodes.clone();
        if explicit {
            arguments.push(format!("--bootnodes={peer}"));
            expected.push(peer.clone());
        }
        let matches =
            cli::Cli::setup_command(cli::Cli::command()).try_get_matches_from(arguments).unwrap();
        let (parsed, _) = cli::parse(&matches).unwrap();
        let config = cli::configuration(&parsed, tokio::runtime::Handle::current()).unwrap();
        assert_eq!(config.network.boot_nodes, expected, "explicit={explicit}");
    }
}

/// A reserved Shukuzo peer supplies warp state and authenticated ancestor blocks to genesis, the
/// chain's first hard fork: under `--sync warp` the client commits no genesis state, as the SDK's
/// `no_genesis` does, so the SDK warp-syncs from genesis too. Headers, bodies and verified
/// justifications become available while state starts at W.
#[test]
fn reserved_node_serves_blocks() {
    run(async |[holding, directory]| {
        let input = document(&[(genesis().hash(), 0)]);
        let (config, mut service) = open(holding.path(), &input, &["--sync=full"]);
        let (client, store) =
            (Arc::clone(&service.parts.client), Arc::clone(&service.parts.backend));
        let mut parent = genesis();
        // reason: the store holds at most `UNFINALIZED_BLOCKS` blocks while finality stalls, so
        // justifications come at GRANDPA's import period.
        let blocks: Vec<_> = (1..BLOCKS_PER_FILE)
            .map(|number| {
                parent = aura(&parent, u64::from(number), Vec::new());
                let justified = number % service::GRANDPA_JUSTIFICATION_PERIOD == 0;
                (parent.clone(), if justified { Some(justify(&parent, &SEED, 0)) } else { None })
            })
            .collect();
        for blocks in blocks.chunks(service::GRANDPA_JUSTIFICATION_PERIOD as usize) {
            for (result, hash) in queue::import(
                &mut service.task_manager,
                &mut service.parts.import_queue,
                BlockOrigin::NetworkBroadcast,
                incoming(blocks),
            )
            .await
            {
                assert!(
                    matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))),
                    "{hash:?}: {result:?}"
                );
            }
            store.close_all().unwrap();
        }
        // reason: GRANDPA imports a block's justification between periods only as sync requests it.
        service.parts.import_queue.service_ref().import_justifications(
            sc_network::PeerId::random(),
            parent.hash(),
            parent.number,
            Justifications::from((GRANDPA_ENGINE_ID, justify(&parent, &SEED, 0))),
        );
        until(
            "the holding node finalizes its last block",
            &mut [("holding", &mut service.task_manager)],
            &client,
            |info| info.finalized_number == parent.number,
        )
        .await;
        assert_eq!(
            (client.info().finalized_number, client.info().finalized_hash),
            (parent.number, parent.hash())
        );
        store.close_all().unwrap();
        let (mut holding, network, _, _) = Running::start(config, service);

        let (node_config, command) = node::configuration(
            &input,
            &directory.path().join("node"),
            &["--sync=warp", &format!("--reserved-nodes={}", address(&network))],
            32,
        );
        let (node_store, genesis) = node::store(&node_config, &command, &input, 1).unwrap();
        let node_service =
            service::new_partial(&node_config, Arc::clone(&node_store), genesis, None).unwrap();
        let node_client = Arc::clone(&node_service.parts.client);
        let (mut warping, ..) = Running::start(node_config, node_service);
        until(
            "the node finalizes the holding node's last block",
            &mut [("holding", &mut holding), ("node", &mut warping)],
            &node_client,
            |info| info.finalized_hash == parent.hash(),
        )
        .await;
        committed(
            "backfill reaches genesis",
            &mut [("holding", &mut holding), ("node", &mut warping)],
            &node_store,
            || {
                node_store.lowest_block().unwrap().is_some_and(|header| header.number == 0)
                    && node_store.justified().unwrap() == Some(1)
            },
        )
        .await;
        assert_eq!(node_store.first_complete_block(), Some(parent.number));
        assert_eq!(node_client.info().finalized_state, Some((parent.hash(), parent.number)));
        assert_eq!(node_store.state().unwrap().merkle().unwrap().root(), parent.state_root);
        for (header, proof) in &blocks {
            assert_eq!(node_store.header(header.hash()).unwrap(), Some(header.clone()));
            assert_eq!(
                sp_blockchain::Backend::body(&*node_store, header.hash()).unwrap(),
                Some(Vec::new())
            );
            if let Some(proof) = proof {
                assert_eq!(
                    sp_blockchain::Backend::justifications(&*node_store, header.hash())
                        .unwrap()
                        .unwrap()
                        .get(GRANDPA_ENGINE_ID),
                    Some(proof)
                );
            }
            if header.number < parent.number {
                let _ = sc_client_api::Backend::state_at(
                    &*node_store,
                    header.hash(),
                    sc_client_api::backend::TrieCacheContext::Untrusted,
                )
                .unwrap_err();
            }
        }
        let state_file =
            |shukuzo_store::testing::KeptFile { kind, from: _, file: _ }: &shukuzo_store::testing::KeptFile| {
                matches!(
                    kind,
                    Kind::Storage(
                        shukuzo_store::file::Storage::Changes(entry)
                            | shukuzo_store::file::Storage::Snapshot(entry)
                    ) if *entry != shukuzo_core::merkle::Entry::Extrinsics
                )
            };
        assert!(
            node_store.files(None, 0, parent.number).unwrap().iter().all(|file| !state_file(file))
        );

        warping.stop().await;
        holding.stop().await;
    });
}

/// An empty archive store under `--sync full` over the generated chain with the hard forks
/// `forks`, which has imported `blocks` through its queue, closing each justification period's
/// files, with its configuration and service. It keeps every block, so a peer syncs any of them
/// from it.
async fn imported(
    path: &Path,
    forks: &[(H256, u32)],
    blocks: &[(Header, Option<Vec<u8>>)],
) -> (Configuration, Service) {
    let (config, mut service) =
        open(path, &document(forks), &["--sync=full", "--state-pruning=all"]);
    for blocks in blocks.chunks(service::GRANDPA_JUSTIFICATION_PERIOD as usize) {
        for (result, hash) in queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkBroadcast,
            incoming(blocks),
        )
        .await
        {
            assert!(
                matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))),
                "{hash:?}: {result:?}"
            );
        }
        service.parts.backend.close_all().unwrap();
    }
    (config, service)
}

/// A node over the generated chain with the hard forks `forks` that imports `blocks` through its
/// queue and then serves its peers; `imports` adds later blocks as its own.
struct Generated {
    client: Arc<Client>,
    address: MultiaddrWithPeerId,
    imports: Box<dyn sc_consensus::import_queue::ImportQueueService<Block>>,
    running: Running,
}

async fn generated(
    path: &Path,
    forks: &[(H256, u32)],
    blocks: &[(Header, Option<Vec<u8>>)],
) -> Generated {
    let (config, service) = imported(path, forks, blocks).await;
    serving(config, service)
}

fn serving(config: Configuration, service: Service) -> Generated {
    let imports = service.parts.import_queue.service();
    let client = Arc::clone(&service.parts.client);
    let (running, network, _, _) = Running::start(config, service);
    Generated { client, address: address(&network), imports, running }
}

fn warp_chain() -> &'static [Header; 6] {
    static CHAIN: std::sync::LazyLock<[Header; 6]> = std::sync::LazyLock::new(|| {
        let mut chain = vec![genesis()];
        for slot in 1..=5 {
            chain.push(aura(chain.last().unwrap(), slot, Vec::new()));
        }
        chain.try_into().unwrap()
    });
    &CHAIN
}

/// An empty node started under `--sync warp` over the generated chain with the hard forks
/// `forks`, whose one peer is `peer`, and a service of its import queue.
fn warping(
    path: &Path,
    forks: &[(H256, u32)],
    peer: MultiaddrWithPeerId,
) -> (
    Arc<Store>,
    Arc<Client>,
    Box<dyn sc_consensus::import_queue::ImportQueueService<Block>>,
    Running,
) {
    warping_through(path, forks, &[&format!("--bootnodes={peer}")])
}

/// An empty archive node started under `--sync warp` over the generated chain with the hard forks
/// `forks`, whose peers the flags `peering` name, and a service of its import queue.
fn warping_through(
    path: &Path,
    forks: &[(H256, u32)],
    peering: &[&str],
) -> (
    Arc<Store>,
    Arc<Client>,
    Box<dyn sc_consensus::import_queue::ImportQueueService<Block>>,
    Running,
) {
    let args = [&["--sync=warp", "--state-pruning=all"][..], peering].concat();
    let (config, service) = open(path, &document(forks), &args);
    let (store, client) = (Arc::clone(&service.parts.backend), Arc::clone(&service.parts.client));
    let imports = service.parts.import_queue.service();
    assert_eq!(client.info().finalized_state, None);
    let (tasks, ..) = Running::start(config, service);
    (store, client, imports, tasks)
}

/// An empty node warp-syncs to a target above its first hard fork, a later trusted
/// checkpoint, and the store's authority fold extends from the hard fork to the target across the
/// blocks between, which gap sync then brings. The checkpoint's own justification arrives as the
/// warp proof's first fragment, which the serving node generates from its kept justification, and
/// the store keeps it beside its head with the checkpoint's header. `reserved_node_serves_blocks`
/// warp-syncs where the first hard fork is genesis.
#[test]
fn warp_target_above_first_hard_fork() {
    run(async |[source, directory]| {
        let chain = warp_chain();
        let target = chain[chain.len() - 1].clone();
        let checkpoint = justify(&chain[2], &SEED, 0);
        let proof = justify(&target, &SEED, 0);
        let fork = (chain[2].hash(), 2);
        let blocks = chain[1..]
            .iter()
            .map(|header| {
                let justification = match header.number {
                    2 => Some(checkpoint.clone()),
                    number if number == target.number => Some(proof.clone()),
                    _ => None,
                };
                (header.clone(), justification)
            })
            .collect::<Vec<_>>();
        assert_eq!(blocks.len(), 5);
        let (config, mut service) =
            imported(source.path(), &[(genesis().hash(), 0), fork], &blocks).await;
        assert!(authorities::justification(&mut service, &target, proof.clone()).await);
        let mut serving = serving(config, service);
        assert_eq!(serving.client.info().finalized_hash, target.hash());
        let (store, client, _, mut running) =
            warping(directory.path(), &[fork], serving.address.clone());
        until(
            "the warping node finalizes the warp target",
            &mut [("serving", &mut serving.running), ("warping", &mut running)],
            &client,
            |info| info.finalized_hash == target.hash(),
        )
        .await;
        assert_eq!(client.info().finalized_state, Some((target.hash(), target.number)));
        // reason: backfill fills every block below the target newest first to genesis, below the
        // first hard fork too.
        committed(
            "backfill reaches genesis",
            &mut [("serving", &mut serving.running), ("warping", &mut running)],
            &store,
            || store.lowest_block().unwrap().is_some_and(|lowest| lowest.number == 0),
        )
        .await;
        for below in [1, 3, target.number - 1] {
            let header = &chain[below as usize];
            assert_eq!(client.header(header.hash()).unwrap().as_ref(), Some(header));
        }
        assert_eq!(
            client.justifications(target.hash()).unwrap(),
            Some(Justifications::from((GRANDPA_ENGINE_ID, proof)))
        );
        assert_eq!(client.hash(2).unwrap(), Some(chain[2].hash()));
        assert_eq!(
            client.justifications(chain[2].hash()).unwrap(),
            Some(Justifications::from((GRANDPA_ENGINE_ID, checkpoint)))
        );
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), target.state_root);
        running.stop().await;
        serving.running.stop().await;
    });
}

/// A node that warp-syncs follows its peer's next block above the warp target, whether that peer
/// is a boot node or a reserved peer under `--reserved-only`, whose disconnect the network backend
/// ignores: chain sync's peers join at the target, each with its latest best block, and nothing
/// waits for a peer to leave.
#[test]
fn warped_node_follows_boot_and_reserved_peers() {
    run(async |[boot_source, boot, reserved_source, reserved]| {
        let chain = warp_chain();
        let target = chain[chain.len() - 1].clone();
        let blocks = chain[1..]
            .iter()
            .map(|header| {
                let justified = header.number == target.number;
                (header.clone(), if justified { Some(justify(header, &SEED, 0)) } else { None })
            })
            .collect::<Vec<_>>();
        assert_eq!(blocks.len(), 5);
        let next = aura(&target, u64::from(target.number + 1), Vec::new());
        for (source, directory, reserving) in
            [(boot_source, boot, false), (reserved_source, reserved, true)]
        {
            let (config, mut service) =
                imported(source.path(), &[(genesis().hash(), 0)], &blocks).await;
            assert!(
                authorities::justification(&mut service, &target, justify(&target, &SEED, 0)).await
            );
            let mut serving = serving(config, service);
            let named = serving.address.to_string();
            let peering = if !reserving {
                vec![format!("--bootnodes={named}")]
            } else {
                vec!["--reserved-only".to_owned(), format!("--reserved-nodes={named}")]
            };
            let peering = peering.iter().map(String::as_str).collect::<Vec<_>>();
            let (_store, client, _, mut running) =
                warping_through(directory.path(), &[(genesis().hash(), 0)], &peering);
            until(
                "the warping node finalizes the warp target",
                &mut [("serving", &mut serving.running), ("warping", &mut running)],
                &client,
                |info| info.finalized_hash == target.hash(),
            )
            .await;
            serving.imports.import_blocks(BlockOrigin::Own, incoming(&[(next.clone(), None)]));
            until(
                "the warped node imports its peer's block above the target",
                &mut [("serving", &mut serving.running), ("warping", &mut running)],
                &client,
                |info| info.best_hash == next.hash(),
            )
            .await;
            running.stop().await;
            serving.running.stop().await;
        }
    });
}

/// The executor Subtensor's node builds (`sc_service::new_wasm_executor` with its 60,000 heap pages,
/// `node/src/command.rs:369`), for an SDK node standing in for it.
fn sdk_executor(
    config: &sc_service::config::ExecutorConfiguration,
) -> WasmExecutor<shukuzo_store::runtime::HostFunctions> {
    let heap = sc_executor::HeapAllocStrategy::Static { extra_pages: service::HEAP_PAGES };
    WasmExecutor::builder()
        .with_execution_method(config.wasm_method)
        .with_onchain_heap_alloc_strategy(heap)
        .with_offchain_heap_alloc_strategy(heap)
        .with_max_runtime_instances(config.max_runtime_instances)
        .with_runtime_cache_size(config.runtime_cache_size)
        .build()
}

/// An unmodified SDK node over the SDK's own database, as Subtensor's `new_full` assembles one:
/// its Aura queue, its network with GRANDPA's protocol and warp provider, and its GRANDPA voter,
/// whose metrics `metrics` gathers. An authority votes with the generated chain's key and, as
/// Subtensor's does, stores a justification only every `GRANDPA_JUSTIFICATION_PERIOD` blocks and
/// at set changes; any other node votes with none. A stand-in for a Subtensor node.
pub(crate) struct SdkNode {
    pub client: Arc<
        sc_service::TFullClient<
            Block,
            service::RuntimeApi,
            WasmExecutor<shukuzo_store::runtime::HostFunctions>,
        >,
    >,
    pub backend: Arc<sc_service::TFullBackend<Block>>,
    pub authorities: sc_consensus_grandpa::SharedAuthoritySet<H256, u32>,
    pub network: Arc<dyn NetworkService>,
    pub sync: Arc<SyncingService<Block>>,
    pub imports: Box<dyn sc_consensus::import_queue::ImportQueueService<Block>>,
    pub metrics: Registry,
    pub _silent: Option<Box<dyn NotificationService>>,
    pub tasks: node::Sdk,
    pub commands: Box<dyn core::any::Any + Send>,
}

impl SdkNode {
    /// The node's first listen address: libp2p, unlike litep2p, binds it after its network starts.
    fn address(&self) -> MultiaddrWithPeerId {
        address(&self.network)
    }

    /// Drops node handles and stops the tasks, retaining their command handles until every
    /// registered task has finished, so no in-flight poll sees its controller close.
    pub(crate) async fn stop(self) {
        let Self {
            client,
            backend,
            authorities,
            network,
            sync,
            imports,
            metrics,
            _silent,
            tasks,
            commands,
        } = self;
        drop((client, backend, authorities, network, sync, imports, metrics, _silent));
        shukuzo_test_support::service::shutdown_keeping(tasks.tasks, commands).await;
    }
}

/// Starts an authority `SdkNode` over the generated chain finalized from genesis, whose database
/// lives in `directory`, on the current runtime.
fn sdk_peer(directory: &Path) -> SdkNode {
    sdk_node::<Litep2pNetworkBackend>(
        &document(&[(genesis().hash(), 0)]),
        directory,
        &["--sync=full"],
        Role::Authority,
        true,
    )
}

/// Starts a full `SdkNode` over the chain `input` whose database lives in `directory` and whose
/// only peer is `only`, warp-syncing from `input`'s checkpoint, once its block-announce handshake
/// with `only` completes; `serving` is the node at `only`, whose death fails the wait.
async fn sdk_follower<Net: NetworkBackend<Block, H256>>(
    input: &[u8],
    directory: &Path,
    only: &MultiaddrWithPeerId,
    serving: &mut dyn node::Mortal,
) -> SdkNode {
    let mut follower =
        sdk_node::<Net>(input, directory, &["--sync=warp", "--reserved-only"], Role::Full, true);
    // reason: the follower knows no peer until `only` is reserved, so no sync precedes this.
    assert_eq!(follower.client.info().finalized_state, None);
    follower.network.add_reserved_peer(only.clone()).unwrap();
    let mut connected = follower.sync.event_stream("sdk-shukuzo-handshake");
    // reason: the SDK's syncing engine replays its connected peers to a new event stream
    // (`engine.rs:659-665`), so a handshake that completes before this subscription is still seen.
    let accepted = alive(
        "the SDK follower's block-announce handshake with its Shukuzo peer",
        &mut [("SDK follower", &mut follower.tasks), ("Shukuzo peer", serving)],
        async {
            while let Some(event) = connected.next().await {
                if let sc_network_sync::SyncEvent::PeerConnected(peer) = event {
                    return Some(peer);
                }
            }
            None
        },
    )
    .await;
    assert!(
        matches!(accepted, Some(peer) if peer == only.peer_id),
        "SDK block-announce handshake with its sole Shukuzo peer must complete: {accepted:?}"
    );
    follower
}

/// Waits until `sync`'s block-announce handshake with each of `peers` completes, while the nodes
/// `nodes`, `sync`'s own and those of `peers`, live. A syncing engine announces an imported block
/// only to the peers it has registered (`engine.rs:523`), and a peer whose handshake named an
/// older best block never asks for one it was not announced, so a test waits here, on the
/// announcing node's `sync`, before that node imports a block its peers must follow.
pub(crate) async fn connected(
    sync: &SyncingService<Block>,
    peers: &[&MultiaddrWithPeerId],
    nodes: &mut [(&str, &mut dyn node::Mortal)],
) {
    let mut events = sync.event_stream("sdk-handshakes");
    let mut waiting: BTreeSet<_> = peers.iter().map(|peer| peer.peer_id).collect();
    alive("the block-announce handshakes complete", nodes, async {
        while !waiting.is_empty() {
            let event = events
                .next()
                .await
                .expect("the syncing engine's event stream stays open while it runs");
            if let sc_network_sync::SyncEvent::PeerConnected(peer) = event {
                let _ = waiting.remove(&peer);
            }
        }
    })
    .await;
}

/// Starts an `SdkNode` in `role` over the chain `input`, whose database lives in `directory`,
/// under the node flags `args`, on the current runtime.
pub(crate) fn sdk_node<Net: NetworkBackend<Block, H256>>(
    input: &[u8],
    directory: &Path,
    args: &[&str],
    role: Role,
    gossips: bool,
) -> SdkNode {
    let (mut config, _) = node::configuration(input, directory, args, 32);
    // reason: the stock node builds its genesis storage through the SDK's spec, which Shukuzo's
    // raw spec refuses to do.
    config.chain_spec = Box::new(
        sc_service::GenericChainSpec::<sc_service::NoExtension>::from_json_bytes(input.to_vec())
            .unwrap(),
    );
    config.role = role;
    config.database = DatabaseSource::ParityDb { path: directory.join("db") };
    let (client, backend, keystore, tasks) = sc_service::new_full_parts::<
        Block,
        service::RuntimeApi,
        _,
    >(&config, None, sdk_executor(&config.executor))
    .unwrap();
    let client = Arc::new(client);
    let authority = config.role.is_authority();
    if authority {
        let _ = keystore
            .keystore()
            .ed25519_generate_new(
                sp_consensus_grandpa::KEY_TYPE,
                Some(&format!("0x{}", hex::encode(SEED))),
            )
            .unwrap();
    }
    let (grandpa, link) = sc_consensus_grandpa::block_import(
        Arc::clone(&client),
        service::GRANDPA_JUSTIFICATION_PERIOD,
        &client,
        sc_consensus::LongestChain::new(Arc::clone(&backend)),
        None,
        None,
    )
    .unwrap();
    let authorities = link.shared_authority_set().clone();
    let slot_duration = sc_consensus_aura::slot_duration(&*client).unwrap();
    #[expect(
        closure_returning_async_block,
        reason = "the import queue takes `Fn(Hash, Args) -> Fut` with one fixed future type, which an async closure's borrowing future does not satisfy"
    )]
    let queue = sc_consensus_aura::import_queue::<
        sp_consensus_aura::sr25519::AuthorityPair,
        _,
        _,
        _,
        _,
        _,
    >(sc_consensus_aura::ImportQueueParams {
        block_import: grandpa.clone(),
        justification_import: Some(Box::new(grandpa)),
        client: Arc::clone(&client),
        create_inherent_data_providers: move |_, ()| async move {
            let timestamp = sp_timestamp::InherentDataProvider::from_system_time();
            let slot = sp_consensus_aura::inherents::InherentDataProvider::from_timestamp_and_slot_duration(
                *timestamp,
                slot_duration,
            );
            Ok((slot, timestamp))
        },
        spawner: &tasks.spawn_essential_handle(),
        registry: None,
        check_for_equivocation: Default::default(),
        telemetry: None,
        compatibility_mode: sc_consensus_aura::CompatibilityMode::None,
    })
    .unwrap();
    let imports = queue.service();
    let pool = Arc::new(
        sc_transaction_pool::Builder::new(
            tasks.spawn_essential_handle(),
            Arc::clone(&client),
            authority.into(),
        )
        .build(),
    );
    let provider = sc_consensus_grandpa::warp_proof::NetworkProvider::new(
        Arc::clone(&backend),
        authorities.clone(),
        sc_consensus_grandpa::warp_proof::HardForks::new_hard_forked_authorities(Vec::new()),
    );
    let (network, sync, notification_service, protocol_name, syncing_ended, commands) =
        sdk_network::<Net, _, _>(
            &config,
            Arc::clone(&client),
            &tasks,
            Arc::clone(&pool),
            queue,
            Some(WarpSyncConfig::WithProvider(Arc::new(provider))),
        );
    let metrics = Registry::new();
    // reason: an authority votes for its best block, so it finalizes the last imported one.
    let voting_rule =
        if authority { VotingRulesBuilder::new() } else { VotingRulesBuilder::default() };
    let silent = if gossips {
        let voter = sc_consensus_grandpa::run_grandpa_voter(GrandpaParams {
            config: sc_consensus_grandpa::Config {
                // reason: a round lasts five gossip durations; local peers need no more than this.
                gossip_duration: Duration::from_millis(50),
                justification_generation_period: service::GRANDPA_JUSTIFICATION_PERIOD,
                name: None,
                observer_enabled: false,
                keystore: if authority { Some(keystore.keystore()) } else { None },
                local_role: config.role,
                telemetry: None,
                protocol_name,
            },
            link,
            network: Arc::clone(&network),
            sync: Arc::clone(&sync),
            notification_service,
            voting_rule: voting_rule.build(),
            prometheus_registry: Some(metrics.clone()),
            shared_voter_state: SharedVoterState::empty(),
            telemetry: None,
            offchain_tx_pool_factory: OffchainTransactionPoolFactory::new(pool),
        })
        .unwrap();
        tasks.spawn_essential_handle().spawn_blocking("grandpa-voter", None, voter);
        None
    } else {
        Some(notification_service)
    };
    let tasks = node::Sdk::new(tasks, client.clone()).with_task(syncing_ended);
    SdkNode {
        client,
        backend,
        authorities,
        network,
        sync,
        imports,
        metrics,
        _silent: silent,
        tasks,
        commands,
    }
}

/// A Shukuzo node's configuration and service over `directory` for the chain `input`, warp-syncing,
/// with the chain's genesis storage and the registry its metrics are gathered in.
fn metered(input: &[u8], directory: &Path) -> (Configuration, Service, Storage, Registry) {
    let (mut config, command) = node::configuration(input, directory, &["--sync=warp"], 32);
    let metrics = Registry::new();
    config.prometheus_config = Some(PrometheusConfig {
        port: SocketAddr::from(([127, 0, 0, 1], 0)),
        registry: metrics.clone(),
    });
    let (store, storage) = node::store(&config, &command, input, 1).unwrap();
    let service = service::new_partial(&config, store, storage.clone(), None).unwrap();
    (config, service, storage, metrics)
}

/// An unmodified SDK node warp-syncs to its first hard fork from a checkpoint-only Shukuzo node,
/// whose SDK block response must carry the target's body.
#[test]
fn sdk_node_warp_syncs_to_first_hard_fork() {
    run(async |[serving, directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let target = aura(&second, 3, Vec::new());
        let input = document(&[(target.hash(), target.number)]);
        let (config, mut service) = open(serving.path(), &input, &["--sync=warp"]);
        let (_, storage) =
            service::chain(&config, &input, None, core::num::NonZeroU32::new(32)).unwrap();
        warp_through_queue(&mut service, storage, &[(target.clone(), 0)]).await;
        let (mut serving, network, _, _) = Running::start(config, service);
        let mut follower = sdk_follower::<Litep2pNetworkBackend>(
            &input,
            directory.path(),
            &address(&network),
            &mut serving,
        )
        .await;
        until(
            "the SDK follower finalizes the warp target",
            &mut [("SDK follower", &mut follower.tasks), ("serving", &mut serving)],
            &follower.client,
            |info| info.finalized_state == Some((target.hash(), target.number)),
        )
        .await;
        follower.stop().await;
        serving.stop().await;
    });
}

/// An unmodified SDK node warp-syncs to its first hard fork from a Shukuzo node whose store the
/// archive import built from an SDK database holding that block as an SDK node that warp-synced
/// to it holds it: its header, body, justification and state, written by the SDK's own backend.
/// The import keeps the body, so the Shukuzo node answers the SDK node's request for the target
/// block with it, and the SDK node completes its warp sync.
#[test]
fn sdk_node_warp_syncs_from_an_imported_archive() {
    run(async |[archive, serving, directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let target = aura(&second, 3, Vec::new());
        let input = document(&[(target.hash(), target.number)]);
        {
            let database = sc_client_db::Backend::<Block>::new(
                sc_client_db::DatabaseSettings {
                    trie_cache_maximum_size: None,
                    state_pruning: Some(sc_client_db::PruningMode::ArchiveAll),
                    source: DatabaseSource::ParityDb { path: archive.path().join("db") },
                    blocks_pruning: sc_client_db::BlocksPruning::KeepAll,
                    metrics_registry: None,
                },
                0,
            )
            .unwrap();
            let mut operation = database.begin_operation().unwrap();
            operation
                .set_block_data(genesis(), Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            database.commit_operation(operation).unwrap();
            let mut operation = database.begin_operation().unwrap();
            let storage = Storage {
                top: [(CODE.to_vec(), shukuzo_test_support::generated::code())].into(),
                children_default: Default::default(),
            };
            assert_eq!(
                operation.reset_storage(storage, StateVersion::V1).unwrap(),
                target.state_root
            );
            operation
                .set_block_data(
                    target.clone(),
                    Some(Vec::new()),
                    None,
                    Some(Justifications::from((GRANDPA_ENGINE_ID, justify(&target, &SEED, 0)))),
                    NewBlockState::Final,
                )
                .unwrap();
            database.commit_operation(operation).unwrap();
        }
        let (config, command) = node::configuration(&input, serving.path(), &["--sync=warp"], 32);
        let (store, storage) = node::store(&config, &command, &input, 1).unwrap();
        let secondary = archive.path().join("secondary");
        std::fs::create_dir(&secondary).unwrap();
        let source = Arc::new(
            shukuzo_node::archive::Db::open(&archive.path().join("db"), &secondary, store.chain())
                .unwrap(),
        );
        shukuzo_node::import::run(Arc::clone(&store), source, storage.clone()).await.unwrap();
        assert_eq!(store.head(), Some((3, target.hash())));
        let service = service::new_partial(&config, store, storage, None).unwrap();
        let service::Started { task_manager: mut tasks, network, rpc: _, shutdown: _ } =
            service::start(crate::rpc::rpc_listeners(&config), config, service, None)
                .map_err(|failure| failure.error)
                .unwrap();
        let mut follower = sdk_follower::<Litep2pNetworkBackend>(
            &input,
            directory.path(),
            &address(&network),
            &mut tasks,
        )
        .await;
        until(
            "the SDK follower finalizes the imported archive's warp target",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            &follower.client,
            |info| info.finalized_state == Some((target.hash(), target.number)),
        )
        .await;
        assert_eq!(follower.client.block_body(target.hash()).unwrap(), Some(Vec::new()));
        follower.stop().await;
        shukuzo_test_support::service::shutdown(tasks).await;
    });
}

/// An unmodified SDK node whose only peer is a Shukuzo node follows it, whatever block that node
/// itself warp-synced to. The Shukuzo node warp-syncs past the set change at block 3, whose block
/// only its backfill brings, and has no peer to backfill from. An SDK node warp-syncs from genesis
/// to its head across that change all the same, over the fragment of the Shukuzo node's own warp
/// proof it kept, and another does again after the Shukuzo node restarts. Once backfilled from an
/// SDK authority, and past a change its own GRANDPA follows, a third SDK node, on libp2p, which
/// Subtensor operators may still select, completes the block-announce handshake with it over
/// litep2p, the one backend it builds, warp-syncs from genesis across both changes to its finalized
/// head, block-syncs above it and exchanges GRANDPA neighbour packets with it.
#[test]
fn sdk_node_syncs_from_shukuzo() {
    run(async |[authority, serving, early, restarted, later]| {
        let first = aura(&genesis(), 1, Vec::new());
        let change = aura(&first, 2, vec![scheduled_change()]);
        let target = aura(&change, 3, Vec::new());
        let headers = [genesis(), first, change, target.clone()];
        let mut peer = sdk_peer(authority.path());
        let blocks = headers[1..].iter().map(|header| (header.clone(), None)).collect::<Vec<_>>();
        peer.imports.import_blocks(BlockOrigin::Own, incoming(&blocks));
        until(
            "the SDK authority finalizes its last block",
            &mut [("SDK authority", &mut peer.tasks)],
            &peer.client,
            |info| info.finalized_hash == target.hash(),
        )
        .await;

        let input = document(&[(genesis().hash(), 0)]);
        let (config, mut service, storage, metrics) = metered(&input, serving.path());
        warp_through_queue(&mut service, storage, &[(headers[2].clone(), 0), (target.clone(), 1)])
            .await;
        let store = Arc::clone(&service.parts.backend);
        assert_eq!(store.justified().unwrap(), Some(3));
        assert_eq!(store.set_changes().unwrap(), [(0, 2)]);
        let (mut tasks, network, rpc, _) = Running::start(config, service);
        let only = address(&network);
        let family = |registry: &Registry, name: &str| {
            registry
                .gather()
                .into_iter()
                .filter(|family| family.get_name() == name)
                .flat_map(|family| family.get_metric().to_vec())
                .collect::<Vec<_>>()
        };
        let warp_requests = |registry: &Registry| {
            let warp = |metric: &substrate_prometheus_endpoint::prometheus::proto::Metric| {
                metric.get_label().iter().any(|label| {
                    label.get_name() == "protocol" && label.get_value().ends_with("/sync/warp")
                })
            };
            let served = family(registry, "substrate_sub_libp2p_requests_in_success_total")
                .iter()
                .filter(|metric| warp(metric))
                .map(|metric| metric.get_histogram().get_sample_count())
                .sum::<u64>();
            let refused = family(registry, "substrate_sub_libp2p_requests_in_failure_total")
                .iter()
                .filter(|metric| warp(metric))
                .map(|metric| metric.get_counter().get_value())
                .sum::<f64>();
            (served, refused)
        };

        let warped = async |path: &Path,
                            only: &MultiaddrWithPeerId,
                            metrics: &Registry,
                            serving: &mut Running| {
            let mut follower =
                sdk_follower::<Litep2pNetworkBackend>(&input, path, only, &mut *serving).await;
            until(
                "the SDK follower finalizes the Shukuzo node's warp target",
                &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", serving)],
                &follower.client,
                |info| info.finalized_state == Some((target.hash(), target.number)),
            )
            .await;
            assert_eq!(follower.authorities.set_id(), 1);
            assert_eq!(
                warp_requests(metrics),
                (1, 0.0),
                "a Shukuzo node serves the warp proof across the change its own warp proof crossed"
            );
            follower.stop().await;
        };
        warped(early.path(), &only, &metrics, &mut tasks).await;
        drop((rpc, network, metrics));
        tasks.stop().await;
        released(store).await;

        let (config, service, _, metrics) = metered(&input, serving.path());
        let store = Arc::clone(&service.parts.backend);
        assert_eq!(store.justified().unwrap(), Some(3));
        assert_eq!(store.set_changes().unwrap(), [(0, 2)]);
        let shukuzo = Arc::clone(&service.parts.client);
        let mut imports = service.parts.import_queue.service();
        let (mut tasks, network, rpc, _) = Running::start(config, service);
        let only = address(&network);
        warped(restarted.path(), &only, &metrics, &mut tasks).await;

        // reason: a node that imports a change before its peer holds the block's justification
        // asks again only after the SDK's 10 s retry (`EXTRA_RETRY_WAIT`,
        // `justification_requests.rs:41`), so the authority finalizes its next change before the
        // Shukuzo node reaches it, which then syncs the justified block.
        let followed = aura(&target, 4, vec![scheduled_change()]);
        peer.imports.import_blocks(BlockOrigin::Own, incoming(&[(followed.clone(), None)]));
        until(
            "the SDK authority finalizes its next change",
            &mut [("SDK authority", &mut peer.tasks)],
            &peer.client,
            |info| info.finalized_hash == followed.hash(),
        )
        .await;
        network.add_reserved_peer(peer.address()).unwrap();
        committed(
            "the Shukuzo node backfills to block 1 from the SDK authority",
            &mut [("Shukuzo", &mut tasks), ("SDK authority", &mut peer.tasks)],
            &store,
            || store.justified().unwrap() == Some(1),
        )
        .await;
        until(
            "the Shukuzo node finalizes the SDK authority's next change",
            &mut [("Shukuzo", &mut tasks), ("SDK authority", &mut peer.tasks)],
            &shukuzo,
            |info| info.finalized_hash == followed.hash(),
        )
        .await;
        assert_eq!(store.set_changes().unwrap(), [(0, 2), (1, 4)]);
        peer.stop().await;
        let neighbours = |registry: &Registry| {
            family(registry, "substrate_finality_grandpa_communication_gossip_validator_messages")
                .iter()
                .filter(|metric| {
                    metric.get_label().iter().any(|label| {
                        label.get_name() == "message" && label.get_value() == "neighbor"
                    })
                })
                .map(|metric| metric.get_counter().get_value())
                .sum::<f64>()
        };
        let before = neighbours(&metrics);

        let mut follower =
            sdk_follower::<NetworkWorker<Block, H256>>(&input, later.path(), &only, &mut tasks)
                .await;
        until(
            "the libp2p SDK follower finalizes the Shukuzo node's head",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            &follower.client,
            |info| info.finalized_state == Some((followed.hash(), followed.number)),
        )
        .await;
        assert_eq!(follower.authorities.set_id(), 2);
        let peers = alive(
            "the SDK follower answers peers_info",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            follower.sync.peers_info(),
        )
        .await
        .unwrap();
        assert_eq!(peers.iter().map(|(peer, _)| *peer).collect::<Vec<_>>(), [only.peer_id]);
        // reason: the node announces its next blocks only to a peer its syncing engine has
        // registered, which its `system_peers` lists.
        let follower_peer = follower.network.local_peer_id().to_string();
        holds(
            "the Shukuzo node registers the libp2p SDK follower",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            async || {
                let peers: Vec<sc_rpc_api::system::PeerInfo<H256, u32>> =
                    rpc.handle().call("system_peers", Vec::<()>::new()).await.unwrap();
                peers.iter().any(|peer| peer.peer_id == follower_peer)
            },
        )
        .await;
        let next = aura(&followed, 5, Vec::new());
        let last = aura(&next, 6, Vec::new());
        assert_eq!(last.number, 6);
        imports.import_blocks(
            BlockOrigin::NetworkBroadcast,
            incoming(&[(next.clone(), None), (last.clone(), None)]),
        );
        until(
            "the libp2p SDK follower block-syncs the Shukuzo node's best block",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            &follower.client,
            |info| info.best_hash == last.hash(),
        )
        .await;
        until(
            "the SDK follower fills its historical block gap from its only peer",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            &follower.client,
            |info| info.block_gap.is_none(),
        )
        .await;
        for header in headers.iter().chain([&followed, &next, &last]) {
            assert_eq!(follower.client.header(header.hash()).unwrap().as_ref(), Some(header));
            assert_eq!(
                follower.client.block_body(header.hash()).unwrap(),
                Some(Vec::new()),
                "body at block {}",
                header.number,
            );
        }
        holds(
            "the libp2p SDK follower and the Shukuzo node exchange GRANDPA neighbour packets",
            &mut [("SDK follower", &mut follower.tasks), ("Shukuzo", &mut tasks)],
            async || neighbours(&follower.metrics) > 0.0 && neighbours(&metrics) > before,
        )
        .await;
        follower.stop().await;
        drop((imports, rpc, network, shukuzo, store));
        tasks.stop().await;
    });
}

/// A GRANDPA change to the generated chain's one authority again, at once: the next set.
fn scheduled_change() -> DigestItem {
    DigestItem::Consensus(
        GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
            next_authorities: vec![(
                sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public(),
                1,
            )],
            delay: 0,
        })
        .encode(),
    )
}

fn finality_headers() -> &'static [Header; 13] {
    static HEADERS: std::sync::LazyLock<[Header; 13]> = std::sync::LazyLock::new(|| {
        let mut headers = vec![genesis()];
        for number in 1..=12 {
            let logs = (number == 3).then(scheduled_change).into_iter().collect();
            headers.push(aura(headers.last().unwrap(), number, logs));
        }
        headers.try_into().unwrap()
    });
    &HEADERS
}

/// The sum of the metric `name` over the labels of `registry` that `selected` keeps, counters and
/// gauges alike.
fn metric(
    registry: &Registry,
    name: &str,
    selected: impl Fn(&substrate_prometheus_endpoint::prometheus::proto::Metric) -> bool,
) -> f64 {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == name)
        .flat_map(|family| family.get_metric().to_vec())
        .filter(|metric| selected(metric))
        .map(|metric| metric.get_counter().get_value() + metric.get_gauge().get_value())
        .sum()
}

/// The GRANDPA round `registry`'s voter is in.
fn round(registry: &Registry) -> f64 {
    metric(registry, "substrate_finality_grandpa_round", |_| true)
}

/// SDK sync supplies bodies over the peer network. Delayed justifications enter the target
/// import queue directly and finalize several file ranges at once. Blocks arrive one at a time
/// through `extend`, so SDK announcement limits cannot discard the batch tip. Repeated closing backpressure
/// must preserve the SDK peer and continue to the next justified batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sdk_sync_progresses_through_repeated_multi_range_finality_backpressure() {
    let source_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let mut source = sdk_node::<Litep2pNetworkBackend>(
        &input,
        source_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    let boot = format!("--bootnodes={}", source.address());
    let (config, command) =
        node::configuration(&input, target_directory.path(), &["--sync=full", &boot], 32);
    let (chain, storage) =
        service::chain(&config, &input, None, command.run().store_params.blocks_per_file).unwrap();
    let closing = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    let state = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap());
    std::fs::create_dir_all(
        Path::new(&service::store_directory(&config.data_path)).parent().unwrap(),
    )
    .unwrap();
    let store = Store::open(
        &service::store_directory(&config.data_path),
        chain,
        Vec::new(),
        Some(shukuzo_store::pruning::Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state,
                closing: Arc::clone(&closing),
                sync: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let partial = service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
    let client = Arc::clone(&partial.parts.client);
    let mut imports = partial.parts.import_queue.service();
    let (mut tasks, network, rpc, _) = Running::start(config, partial);
    let target_peer = network.local_peer_id();
    connected(
        &source.sync,
        &[&address(&network)],
        &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
    )
    .await;
    let batch_blocks = 2 * store.chain().blocks_per_file();
    let mut parent = genesis();
    let mut initial = Vec::new();
    for _ in 0..2 {
        parent = aura(&parent, u64::from(parent.number + 1), Vec::new());
        initial.push((parent.clone(), None));
    }
    extend(
        &mut *source.imports,
        &initial,
        &[&*client],
        &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
    )
    .await;
    // The SDK node commits a block before its GRANDPA import stores the block's justification,
    // so a block request answered in between carries none, and nothing asks for it again.
    let proof = Justifications::from((GRANDPA_ENGINE_ID, justify(&parent, &SEED, 0)));
    source.imports.import_justifications(target_peer, parent.hash(), parent.number, proof.clone());
    imports.import_justifications(
        source.network.local_peer_id(),
        parent.hash(),
        parent.number,
        proof,
    );
    until(
        "the node finalizes the source's first blocks",
        &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
        &client,
        |info| info.finalized_hash == parent.hash(),
    )
    .await;
    for _ in 0..2 {
        committed(
            "the node's store closes its open range",
            &mut [("node", &mut tasks)],
            &store,
            || store.boundary().unwrap().is_none(),
        )
        .await;
        let mut batch = Vec::new();
        for _ in 0..batch_blocks {
            parent = aura(&parent, u64::from(parent.number + 1), Vec::new());
            batch.push((parent.clone(), None));
        }
        extend(
            &mut *source.imports,
            &batch,
            &[&*client],
            &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
        )
        .await;
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let (entered, entering) = std::sync::mpsc::sync_channel(1);
        closing.spawn(move || {
            entered.send(()).unwrap();
            let _released: Result<(), std::sync::mpsc::RecvError> =
                wait::receive("the blocked import queue is released", &held);
        });
        wait::receive("the import queue reaches its held block", &entering).unwrap();
        let proof = Justifications::from((GRANDPA_ENGINE_ID, justify(&parent, &SEED, 0)));
        source.imports.import_justifications(
            target_peer,
            parent.hash(),
            parent.number,
            proof.clone(),
        );
        imports.import_justifications(
            source.network.local_peer_id(),
            parent.hash(),
            parent.number,
            proof,
        );
        // Executed blocks enter one SDK finality operation spanning two file ranges.
        // Closing is delayed only after execution, so its pool cannot block header preparation.
        until(
            "the node finalizes a batch spanning two file ranges",
            &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
            &client,
            |info| info.finalized_hash == parent.hash(),
        )
        .await;
        assert!(store.unclosed().unwrap().is_some());
        let next = aura(&parent, u64::from(parent.number + 1), Vec::new());
        let mut following = Vec::new();
        let mut last = next;
        following.push((last.clone(), None));
        for _ in 1..batch_blocks {
            last = aura(&last, u64::from(last.number + 1), Vec::new());
            following.push((last.clone(), None));
        }
        extend(
            &mut *source.imports,
            &following,
            &[&*client],
            &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
        )
        .await;
        // Between the SDK's 512-block periods, sync delivers requested justifications separately.
        let proof = Justifications::from((GRANDPA_ENGINE_ID, justify(&last, &SEED, 0)));
        source.imports.import_justifications(target_peer, last.hash(), last.number, proof.clone());
        imports.import_justifications(
            source.network.local_peer_id(),
            last.hash(),
            last.number,
            proof,
        );
        assert!(client.info().finalized_number < last.number);
        release.send(()).unwrap();
        until(
            "the node finalizes past its delayed closing",
            &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
            &client,
            |info| info.finalized_hash == last.hash(),
        )
        .await;
        assert!(
            alive(
                "the SDK source returns its peers after delayed closing",
                &mut [("SDK source", &mut source.tasks), ("node", &mut tasks)],
                source.sync.peers_info(),
            )
            .await
            .unwrap()
            .iter()
            .any(|(peer, _)| *peer == target_peer),
            "SDK kept its peer after delayed closing"
        );
        parent = last;
    }
    assert_eq!(client.info().finalized_number, 2 + 4 * batch_blocks);
    drop((rpc, network, client, store));
    tasks.stop().await;
    source.stop().await;
}

/// Extends an authority's chain by `blocks` through its queue `imports`, each once every client of
/// `followers` imports the one before, while the nodes `nodes`, the authority's among them, live:
/// a sync peer validates at most four of a peer's announcements at once and drops the rest
/// (`block_announce_validator.rs:45`), and a dropped announcement of a chain that grows no further
/// leaves its node behind. Each follower is already a peer the announcing node has registered
/// (`connected`).
async fn extend(
    imports: &mut dyn sc_consensus::import_queue::ImportQueueService<Block>,
    blocks: &[(Header, Option<Vec<u8>>)],
    followers: &[&dyn HeaderBackend<Block>],
    nodes: &mut [(&str, &mut dyn node::Mortal)],
) {
    for block in blocks {
        imports.import_blocks(BlockOrigin::Own, incoming(core::slice::from_ref(block)));
        holds(
            &format!("every follower imports block {}", block.0.number),
            &mut *nodes,
            async || followers.iter().all(|follower| follower.info().best_hash == block.0.hash()),
        )
        .await;
    }
}

/// A Shukuzo node, as the binary starts it, with its metrics.
struct Following {
    client: Arc<Client>,
    store: Arc<Store>,
    network: Arc<dyn NetworkService>,
    rpc: sc_service::RpcHandlers,
    metrics: Registry,
    tasks: Running,
    closed: shukuzo_store::Closed,
}

impl Following {
    /// Starts the node over the store in `directory` under the node flags `args`, its store
    /// opening at the finalized block `finalized`.
    fn start(input: &[u8], directory: &Path, args: &[&str], finalized: H256) -> Self {
        let (mut config, command) = node::configuration(input, directory, args, 32);
        let metrics = Registry::new();
        config.prometheus_config = Some(PrometheusConfig {
            port: SocketAddr::from(([127, 0, 0, 1], 0)),
            registry: metrics.clone(),
        });
        let (store, storage) = node::store(&config, &command, input, 1).unwrap();
        let closed = store.closed();
        let service = service::new_partial(&config, store, storage, None).unwrap();
        let client = Arc::clone(&service.parts.client);
        let store = Arc::clone(&service.parts.backend);
        assert_eq!(client.info().finalized_hash, finalized);
        let (tasks, network, rpc, _) = Running::start(config, service);
        Self { client, store, network, rpc, metrics, tasks, closed }
    }

    /// Ends the node as the binary's stop ends it, with no flush of its own: every handle
    /// dropped, then its tasks, and returns once its store's database has closed, so the caller
    /// can reopen it.
    async fn stop(self) {
        let Self { client, store, network, rpc, metrics, tasks, closed } = self;
        drop((client, store, network, rpc, metrics));
        tasks.stop().await;
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
    }
}

/// A Shukuzo node resumes finality after a restart as an SDK node does. An authority finalizes a
/// chain whose set changes at block 3. Two SDK relays follow it: one gossips GRANDPA, the other
/// registers GRANDPA's protocol and never reads it, as most Finney full nodes never gossip GRANDPA
/// to a full node. A Shukuzo node and an SDK node follow the relays alone. Both stop together
/// through their stop paths; the authority finalizes six more blocks and the gossiping relay's
/// rounds pass the followers' by more than GRANDPA's catch-up threshold; both reopen their
/// databases under their node keys. Shukuzo's finalized head reaches the authority's through
/// GRANDPA, with no justification, as the SDK node's does. A store that loses
/// GRANDPA's voter state across the reopen starts its voter in the genesis set and never does.
#[test]
fn restart_resumes_finality() {
    run(
        async |[
            authority_directory,
            gossiping_directory,
            silent_directory,
            sdk_directory,
            shukuzo_directory,
        ]| {
            let headers = finality_headers();
            let blocks =
                headers[1..].iter().map(|header| (header.clone(), None)).collect::<Vec<_>>();
            let (before, after) = blocks.split_at(6);
            let (stopped, target) = (headers[6].clone(), headers[12].clone());
            let origin = (genesis().hash(), 0);
            let input = document(&[origin]);
            let mut authority = sdk_peer(authority_directory.path());
            let boot = format!("--bootnodes={}", authority.address());
            let mut gossiping = sdk_node::<Litep2pNetworkBackend>(
                &input,
                gossiping_directory.path(),
                &["--sync=full", &boot],
                Role::Full,
                true,
            );
            let mut silent = sdk_node::<Litep2pNetworkBackend>(
                &input,
                silent_directory.path(),
                &["--sync=full", &boot],
                Role::Full,
                false,
            );
            connected(
                &authority.sync,
                &[&gossiping.address(), &silent.address()],
                &mut [
                    ("SDK authority", &mut authority.tasks),
                    ("gossiping relay", &mut gossiping.tasks),
                    ("silent relay", &mut silent.tasks),
                ],
            )
            .await;
            extend(
                &mut *authority.imports,
                before,
                &[&*gossiping.client, &*silent.client],
                &mut [
                    ("SDK authority", &mut authority.tasks),
                    ("gossiping relay", &mut gossiping.tasks),
                    ("silent relay", &mut silent.tasks),
                ],
            )
            .await;
            // reason: a node that imports the change at block 3 before its peers hold the block's
            // justification asks again only after the SDK's 10 s retry (`EXTRA_RETRY_WAIT`,
            // `justification_requests.rs:41`), so the followers start once both relays hold it:
            // the gossiping relay finalizes on to block 6 through GRANDPA, the silent relay only
            // through the change's justification.
            for (name, client, finalized) in [
                ("gossiping relay", &gossiping.client, &stopped),
                ("silent relay", &silent.client, &headers[3]),
            ] {
                until(
                    &format!("the {name} finalizes block {}", finalized.number),
                    &mut [
                        ("gossiping relay", &mut gossiping.tasks),
                        ("silent relay", &mut silent.tasks),
                        ("SDK authority", &mut authority.tasks),
                    ],
                    client,
                    |info| info.finalized_hash == finalized.hash(),
                )
                .await;
            }
            let relays = [
                format!("--reserved-nodes={}", gossiping.address()),
                format!("--reserved-nodes={}", silent.address()),
            ];
            let follow = ["--sync=full", "--reserved-only", &relays[0], &relays[1]];
            let mut sdk = sdk_node::<Litep2pNetworkBackend>(
                &input,
                sdk_directory.path(),
                &follow,
                Role::Full,
                true,
            );
            let mut shukuzo =
                Following::start(&input, shukuzo_directory.path(), &follow, genesis().hash());
            let followers = [sdk.address(), address(&shukuzo.network)];
            for relay in [&gossiping.sync, &silent.sync] {
                connected(
                    relay,
                    &[&followers[0], &followers[1]],
                    &mut [
                        ("SDK authority", &mut authority.tasks),
                        ("gossiping relay", &mut gossiping.tasks),
                        ("silent relay", &mut silent.tasks),
                        ("SDK follower", &mut sdk.tasks),
                        ("Shukuzo", &mut shukuzo.tasks),
                    ],
                )
                .await;
            }
            let followers: [Follower<'_>; 2] = [
                ("SDK follower", sdk.client.clone(), &mut sdk.tasks),
                ("Shukuzo", shukuzo.client.clone(), &mut shukuzo.tasks),
            ];
            for (name, client, node) in followers {
                until(
                    &format!("the {name} finalizes block {}", stopped.number),
                    &mut [
                        (name, node),
                        ("gossiping relay", &mut gossiping.tasks),
                        ("silent relay", &mut silent.tasks),
                        ("SDK authority", &mut authority.tasks),
                    ],
                    &client,
                    |info| info.finalized_hash == stopped.hash(),
                )
                .await;
            }
            assert_eq!(sdk.authorities.set_id(), 1);

            let left = round(&sdk.metrics).max(round(&shukuzo.metrics));
            sdk.stop().await;
            shukuzo.stop().await;
            extend(
                &mut *authority.imports,
                after,
                &[&*gossiping.client, &*silent.client],
                &mut [
                    ("SDK authority", &mut authority.tasks),
                    ("gossiping relay", &mut gossiping.tasks),
                    ("silent relay", &mut silent.tasks),
                ],
            )
            .await;
            until(
                "the gossiping relay finalizes the authority's head",
                &mut [
                    ("gossiping relay", &mut gossiping.tasks),
                    ("SDK authority", &mut authority.tasks),
                ],
                &gossiping.client,
                |info| info.finalized_hash == target.hash(),
            )
            .await;
            // reason: a voter more than `CATCH_UP_THRESHOLD` (2) rounds behind a peer asks it for a
            // catch-up (`communication/gossip.rs:1122-1160`), the route that does not depend on how long
            // the relay's current round has run.
            holds(
                "the gossiping relay's rounds pass the followers' by the catch-up threshold",
                &mut [
                    ("gossiping relay", &mut gossiping.tasks),
                    ("SDK authority", &mut authority.tasks),
                ],
                async || round(&gossiping.metrics) > left + 2.0,
            )
            .await;

            let mut sdk = sdk_node::<Litep2pNetworkBackend>(
                &input,
                sdk_directory.path(),
                &follow,
                Role::Full,
                true,
            );
            assert_eq!(sdk.client.info().finalized_state, Some((stopped.hash(), stopped.number)));
            let mut shukuzo =
                Following::start(&input, shukuzo_directory.path(), &follow, stopped.hash());
            let followers: [Follower<'_>; 2] = [
                ("SDK follower", sdk.client.clone(), &mut sdk.tasks),
                ("Shukuzo", shukuzo.client.clone(), &mut shukuzo.tasks),
            ];
            for (name, client, node) in followers {
                until(
                    &format!("the restarted {name} finalizes the authority's head"),
                    &mut [
                        (name, node),
                        ("gossiping relay", &mut gossiping.tasks),
                        ("silent relay", &mut silent.tasks),
                        ("SDK authority", &mut authority.tasks),
                    ],
                    &client,
                    |info| info.finalized_number >= target.number,
                )
                .await;
            }
            assert_eq!(shukuzo.client.justifications(target.hash()).unwrap(), None);
            let routes = metric(
                &shukuzo.metrics,
                "substrate_finality_grandpa_communication_gossip_validator_messages",
                |metric| {
                    metric.get_label().iter().any(|label| {
                        label.get_name() == "message"
                            && ["catch_up", "commit"].contains(&label.get_value())
                    })
                },
            );
            assert!(routes > 0.0, "Shukuzo's GRANDPA validated no catch-up or commit");

            shukuzo.stop().await;
            sdk.stop().await;
            silent.stop().await;
            gossiping.stop().await;
            authority.stop().await;
        },
    );
}

/// SDK warp proofs enact scheduled changes immediately; the store must still verify each
/// fragment under the set selected by the header's delay, including across proof messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_proof_keeps_delayed_store_signatures_distinct_from_sdk() {
    use sc_consensus_grandpa::warp_proof::{HardForks, NetworkProvider};
    use sc_network_sync::strategy::warp::{
        EncodedProof, VerificationResult, WarpSyncProvider as _,
    };
    use shukuzo_store::finality::WarpSyncFragment;

    let directory = shukuzo_test_utils::directory::scratch();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
    let authorities = vec![(key.public(), 1)];
    for delay in [0, 2] {
        let (_, service) = open(
            &directory.path().join(delay.to_string()),
            &document(&[(genesis().hash(), 0)]),
            &["--sync=warp"],
        );
        let store = &service.parts.backend;
        let mut change = history::child(&genesis(), genesis().state_root);
        change.digest.push(DigestItem::Consensus(
            GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(ScheduledChange {
                next_authorities: authorities.clone(),
                delay,
            })
            .encode(),
        ));
        let target = history::child(&change, change.state_root);
        let fragment = |header: &Header, set| WarpSyncFragment {
            header: header.clone(),
            justification: justification(header, core::slice::from_ref(&key), 1, set),
        };
        let fragments = [fragment(&change, 0), fragment(&target, 1)];
        let provider = NetworkProvider::new(
            Arc::clone(store),
            service.parts.link.shared_authority_set().clone(),
            HardForks::new_hard_forked_authorities(vec![
                sc_consensus_grandpa::AuthoritySetHardFork {
                    set_id: 0,
                    block: (genesis().hash(), 0),
                    authorities: authorities.clone(),
                    last_finalized: None,
                },
            ]),
        );
        let verified = provider
            .verify(&EncodedProof((&fragments[..], true).encode()), 0, authorities.clone())
            .unwrap();
        assert!(matches!(verified, VerificationResult::Complete(1, ref next, ref header)
                if next == &authorities && header == &target));
        let continued = provider
            .verify(&EncodedProof((&fragments[..1], false).encode()), 0, authorities.clone())
            .unwrap();
        assert!(matches!(continued, VerificationResult::Partial(1, ref next, hash)
                if next == &authorities && hash == change.hash()));
        match (delay, store.warp(&fragments)) {
            (0, Ok(())) => {}
            (2, Err(error)) => {
                assert_eq!(error.kind(), shukuzo_store::ErrorKind::Source);
                assert!(matches!(
                    &error,
                    shukuzo_store::StoreError::CallClient(source)
                        if matches!(
                            &**source,
                            sp_blockchain::Error::BadJustification(message)
                                if message == "invalid signature for precommit in grandpa justification"
                        )
                ));
                // reason: a rejected assembled proof must not publish even its valid prefix.
                store.warp(&fragments[..1]).unwrap();
                assert!(store.warp(&fragments[1..]).is_err());
                let delayed = fragment(&target, 0);
                store.warp(core::slice::from_ref(&delayed)).unwrap();
                assert!(
                    provider
                        .verify(
                            &EncodedProof((core::slice::from_ref(&delayed), true).encode()),
                            1,
                            authorities.clone(),
                        )
                        .is_err()
                );
            }
            (delay, result) => panic!("unexpected store admission for delay {delay}: {result:?}"),
        }
        drop(provider);
        close(service).await;
    }
}

/// An empty node warp-syncs from an SDK peer over the SDK's own database whose GRANDPA voter, as
/// Subtensor's does, stores a justification only every `GRANDPA_JUSTIFICATION_PERIOD` blocks: the
/// target block arrives without one, and the store finalizes it from the warp proof's last
/// fragment, which it keeps as the target's justification.
#[test]
fn warp_target_finalizes_from_proof() {
    run(async |[directory, receiving]| {
        let mut peer = sdk_peer(directory.path());
        // reason: the voter keeps the justification of its first finalization
        // (`environment.rs:1375-1378`), so the target is the second.
        let mut parent = genesis();
        for slot in [1, 4] {
            let blocks = (slot..slot + 3)
                .map(|slot| {
                    parent = aura(&parent, slot, Vec::new());
                    (parent.clone(), None)
                })
                .collect::<Vec<_>>();
            peer.imports.import_blocks(BlockOrigin::Own, incoming(&blocks));
            until(
                "the SDK authority finalizes its last block",
                &mut [("SDK authority", &mut peer.tasks)],
                &peer.client,
                |info| info.finalized_hash == parent.hash(),
            )
            .await;
        }
        let target = parent;
        assert_eq!(peer.client.justifications(target.hash()).unwrap(), None);
        let proof =
            sc_consensus_grandpa::best_justification::<_, Block>(&*peer.backend).unwrap().unwrap();
        assert_eq!(proof.target(), (6, target.hash()));

        let (store, node, _, mut running) =
            warping(receiving.path(), &[(genesis().hash(), 0)], peer.address());
        until(
            "the warping node finalizes the warp target",
            &mut [("SDK authority", &mut peer.tasks), ("warping", &mut running)],
            &node,
            |info| info.finalized_hash == target.hash(),
        )
        .await;
        assert_eq!(node.info().finalized_state, Some((target.hash(), 6)));
        assert_eq!(
            node.justifications(target.hash()).unwrap(),
            Some(Justifications::from((GRANDPA_ENGINE_ID, proof.encode())))
        );
        assert_eq!(store.state().unwrap().merkle().unwrap().root(), target.state_root);
    });
}

fn sdk_backfill_blocks(change_at: u32, last: u32) -> Vec<(Header, Option<Vec<u8>>)> {
    let change = ScheduledChange {
        next_authorities: vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public(), 1)],
        delay: 0,
    };
    let mut parent = genesis();
    (1..=last)
        .map(|number| {
            let logs = (number == change_at)
                .then(|| {
                    DigestItem::Consensus(
                        GRANDPA_ENGINE_ID,
                        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change.clone())
                            .encode(),
                    )
                })
                .into_iter()
                .collect();
            parent = aura(&parent, number.into(), logs);
            (parent.clone(), None)
        })
        .collect()
}

async fn import_sdk_blocks(peer: &mut SdkNode, blocks: &[(Header, Option<Vec<u8>>)]) {
    for window in blocks.chunks(256) {
        peer.imports.import_blocks(BlockOrigin::Own, incoming(window));
        until(
            "the SDK authority finalizes the window's last block",
            &mut [("SDK authority", &mut peer.tasks)],
            &peer.client,
            |info| info.finalized_hash == window.last().unwrap().0.hash(),
        )
        .await;
    }
}

/// A node warp-synced from an SDK peer over the SDK's own database fills every block below its warp
/// target W newest first to genesis through the SDK's block request protocol: each header and
/// justification equals the peer's, the ancestry authenticates the blocks and the sets derived from
/// genesis verify the justifications, the set change below W is among the store's derived changes,
/// and the store writes the block file of the complete file range below W. The filled node then
/// serves what SDK nodes ask of it: a warp proof from genesis, across the set change only backfill
/// brings, and each block request's blocks. Warp import, block
/// import and backfill finish while every serving-surface permit is held: serving work never gates
/// history.
#[test]
fn backfill_fills_blocks_below_warp_target() {
    const CHANGE: u32 = 513;
    const FILE_BLOCKS: u32 = 640;
    run(async |[directory, node_directory, warped_directory]| {
        let mut peer = sdk_peer(directory.path());
        let blocks = sdk_backfill_blocks(CHANGE, FILE_BLOCKS + 1);
        const { assert!(CHANGE > service::GRANDPA_JUSTIFICATION_PERIOD) };
        assert!(blocks.len() / 128 >= 3);
        let headers = core::iter::once(genesis())
            .chain(blocks.iter().map(|(header, _)| header.clone()))
            .collect::<Vec<_>>();
        import_sdk_blocks(&mut peer, &blocks).await;

        let (config, service) = open(
            node_directory.path(),
            &document(&[(genesis().hash(), 0)]),
            &["--sync=warp", "--state-pruning=all", &format!("--bootnodes={}", peer.address())],
        );
        let (store, node) = (Arc::clone(&service.parts.backend), Arc::clone(&service.parts.client));
        let serving = Arc::clone(&service.parts.serving);
        let permits = serving.available_permits();
        let held =
            Arc::clone(&serving).try_acquire_many_owned(permits.try_into().unwrap()).unwrap();
        let (mut tasks, network, _, _) = Running::start(config, service);
        until(
            "the node warp-syncs",
            &mut [("SDK authority", &mut peer.tasks), ("node", &mut tasks)],
            &node,
            |info| info.finalized_number > 0,
        )
        .await;
        // reason: the kept justifications settle once backfill reaches genesis and the sets
        // derive.
        committed(
            "backfill keeps block 1's justification",
            &mut [("SDK authority", &mut peer.tasks), ("node", &mut tasks)],
            &store,
            || store.justified().unwrap() == Some(1),
        )
        .await;
        let target = node.info().finalized_number;
        let blocks_per_file = store.chain().blocks_per_file();
        assert!(target > blocks_per_file, "{target}");
        assert!(target / 128 >= 3);
        for header in &headers[1..target as usize] {
            let hash = header.hash();
            assert_eq!(node.hash(header.number).unwrap(), Some(hash));
            assert_eq!(node.header(hash).unwrap().as_ref(), Some(header));
            assert_eq!(
                node.justifications(hash).unwrap(),
                peer.client.justifications(hash).unwrap(),
                "block {}",
                header.number
            );
        }
        assert!(node.justifications(headers[CHANGE as usize].hash()).unwrap().is_some());
        let changes = store.set_changes().unwrap();
        assert!(changes.iter().any(|(_, number)| *number == CHANGE), "{changes:?}");
        committed(
            "backfill writes the first range's block file",
            &mut [("node", &mut tasks)],
            &store,
            || shukuzo_store::testing::close_gap_blocks(&store, 1..=blocks_per_file - 1).unwrap(),
        )
        .await;
        assert!(store.has_block_file(1..=blocks_per_file - 1).unwrap());
        assert_eq!(serving.available_permits(), 0);
        drop(held);
        assert_eq!(serving.available_permits(), permits);

        // What a warp-syncing or block-requesting node asks of the node once backfill has filled
        // it. A node with it as its only peer warp-syncs from genesis, across the set change below
        // the warp target that only backfill brings, which GRANDPA's set-change list never records,
        // so the node's provider generates that proof over the store's derived sets. Each 128-block
        // request, as the SDK's block request handler answers it through the client's hash, header,
        // body and justification reads, returns what the SDK peer holds.
        // reason: the warping node reaches the backfilled node alone, by its reserved set
        // without discovery, so its warp proof is the backfilled node's. SDK peer information
        // covers connections established during startup; the stream records later openings.
        let only = address(&network);
        let (warped_config, warped_service) = open(
            warped_directory.path(),
            &document(&[(genesis().hash(), 0)]),
            &[
                "--sync=warp",
                "--reserved-only",
                &format!("--reserved-nodes={only}"),
                &format!("--bootnodes={only}"),
            ],
        );
        let warped = Arc::clone(&warped_service.parts.client);
        let (mut warped_tasks, warped_network, warped_rpc, _) =
            Running::start(warped_config, warped_service);
        let mut opened = BTreeSet::new();
        let mut events = warped_network.event_stream("warped-peers");
        until(
            "the warping node warp-syncs from the backfilled node",
            &mut [("backfilled", &mut tasks), ("warping", &mut warped_tasks)],
            &warped,
            |info| info.finalized_number >= target,
        )
        .await;
        assert_eq!(warped.hash(target).unwrap(), node.hash(target).unwrap());
        let active: Vec<sc_rpc_api::system::PeerInfo<H256, u32>> =
            warped_rpc.handle().call("system_peers", Vec::<()>::new()).await.unwrap();
        while let Some(Some(event)) = futures::FutureExt::now_or_never(events.next()) {
            if let Event::NotificationStreamOpened {
                remote,
                protocol: _,
                negotiated_fallback: _,
                role: _,
                received_handshake: _,
            } = event
            {
                let _ = opened.insert(remote);
            }
        }
        drop(events);
        opened.extend(
            active.into_iter().map(|peer| peer.peer_id.parse::<sc_network::PeerId>().unwrap()),
        );
        assert!(opened.contains(&only.peer_id), "{opened:?}");
        assert!(!opened.contains(&peer.address().peer_id), "{opened:?}");
        for window in headers[1..target as usize].chunks(128) {
            for header in window.iter().rev() {
                let hash = node.hash(header.number).unwrap().unwrap();
                assert_eq!(node.header(hash).unwrap().as_ref(), Some(header));
                assert_eq!(
                    node.block_body(hash).unwrap(),
                    peer.client.block_body(hash).unwrap(),
                    "block {}",
                    header.number
                );
                let _ = node.justifications(hash).unwrap();
            }
        }
        drop((warped_rpc, warped_network, warped));
        warped_tasks.stop().await;
        drop((network, node, store));
        tasks.stop().await;
        peer.stop().await;
    });
}

/// Backfill through the SDK's network, from two peers: a node warp-synced from an honest peer
/// backfills to genesis while the other peer, announcing only genesis so that sync asks nothing of
/// it, serves another chain's blocks by number through the SDK's block request handler, so none of
/// its responses links to the authenticated block above. The node keeps the honest blocks, reports
/// no block gap, and its peer store holds sync's verification failure against the invalid peer
/// alone.
#[test]
fn backfill_reports_an_invalid_link_to_the_peer_store() {
    run(async |[source, fork_directory, directory]| {
        // reason: more blocks than one SDK block request returns, justified at the last one, the
        // first finalization a warp proof ends at.
        let last: u32 = 130;
        let justified = |offset: u64| {
            let mut chain = vec![genesis()];
            for slot in 1..=u64::from(last) {
                chain.push(aura(&chain[chain.len() - 1], slot + offset, Vec::new()));
            }
            let proof = justify(&chain[last as usize], &SEED, 0);
            let blocks: Vec<_> = chain[1..]
                .iter()
                .map(|header| {
                    (header.clone(), if header.number == last { Some(proof.clone()) } else { None })
                })
                .collect();
            (chain, blocks)
        };
        let root = (genesis().hash(), 0);
        let (chain, blocks) = justified(0);
        let mut serving = generated(source.path(), &[root], &blocks).await;
        let (_, fork) =
            imported(fork_directory.path(), &[root], &justified(u64::from(last)).1).await;
        let mut invalid = crate::relay::peer(Arc::clone(&fork.parts.client), &[], None, Vec::new());

        let (mut config, service) = open(
            directory.path(),
            &document(&[root]),
            &[
                "--sync=warp",
                &format!("--bootnodes={}", serving.address),
                &format!("--bootnodes={}", invalid.address),
            ],
        );
        // reason: warp sync asks for proofs only of peers at the median best block, so once both
        // peers are connected it asks the honest one alone.
        config.network.min_peers_to_start_warp_sync = Some(2);
        let (store, client) =
            (Arc::clone(&service.parts.backend), Arc::clone(&service.parts.client));
        let (mut tasks, network, _, _) = Running::start(config, service);
        until(
            "the node warp-syncs from the honest peer",
            &mut [
                ("node", &mut tasks),
                ("honest", &mut serving.running),
                ("invalid", &mut invalid),
            ],
            &client,
            |info| info.finalized_hash == chain[last as usize].hash(),
        )
        .await;
        committed(
            "backfill reaches genesis",
            &mut [("node", &mut tasks), ("honest", &mut serving.running)],
            &store,
            || store.lowest_block().unwrap().is_some_and(|lowest| lowest.number == 0),
        )
        .await;
        for header in &chain {
            assert_eq!(client.header(header.hash()).unwrap().as_ref(), Some(header));
        }
        assert_eq!(client.info().block_gap, None);
        // reason: sync's verification failure costs 2^29, which the peer store's decay halves only
        // after 139 s.
        let reputation = network.peer_reputation(&invalid.address.peer_id);
        assert!(reputation < -(1 << 20), "invalid peer: {reputation}");
        let reputation = network.peer_reputation(&serving.address.peer_id);
        assert!(reputation > -(1 << 20), "honest peer: {reputation}");
        drop((network, client, store));
        tasks.stop().await;
        serving.running.stop().await;
        invalid.stop().await;
        let backend = Arc::clone(&fork.parts.backend);
        close(fork).await;
        assert_eq!(Arc::strong_count(&backend), 1, "the invalid peer's tasks released its store");
        drop(backend);
    });
}

/// An empty node warp-syncs to a BABE block of a chain that switched from Aura: BABE is built from
/// the `BabeApi` configuration of the target's state, the one state the warp-synced store holds,
/// and its state import reads the target's epochs, under which the node's import queue then
/// imports the next BABE block as block sync hands it over.
#[test]
fn warp_target_builds_babe() {
    run(async |[source, directory]| {
        let first = aura(&genesis(), 1, Vec::new());
        let second = aura(&first, 2, Vec::new());
        let descriptor = NextEpochDescriptor {
            authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
            randomness: [0; 32],
        };
        let third = babe(
            &second,
            3,
            vec![DigestItem::Consensus(
                BABE_ENGINE_ID,
                sp_consensus_babe::ConsensusLog::NextEpochData(descriptor).encode(),
            )],
        );
        let fourth = babe(&third, 4, Vec::new());
        let proof = justify(&fourth, &SEED, 0);
        let mut serving = generated(
            source.path(),
            &[(genesis().hash(), 0)],
            &[(first, None), (second, None), (third, None), (fourth.clone(), Some(proof))],
        )
        .await;
        let peer = format!("--bootnodes={}", serving.address);
        let (config, service) = open(
            directory.path(),
            &document(&[(genesis().hash(), 0)]),
            &["--sync=warp", "--state-pruning=all", &peer],
        );
        let mut publication = service.parts.consensus.state();
        assert!(matches!(publication.borrow().as_ref(), service::ConsensusMode::Aura));
        let client = Arc::clone(&service.parts.client);
        let mut imports = service.parts.import_queue.service();
        let (mut tasks, ..) = Running::start(config, service);
        until(
            "the warping node finalizes the BABE warp target",
            &mut [("serving", &mut serving.running), ("warping", &mut tasks)],
            &client,
            |info| info.finalized_state == Some((fourth.hash(), 4)),
        )
        .await;
        let configuration = sp_consensus_babe::BabeApi::configuration(
            &*sp_api::ProvideRuntimeApi::runtime_api(&*client),
            fourth.hash(),
        )
        .unwrap();
        holds(
            "BABE's state import writes the target's epochs",
            &mut [("warping", &mut tasks)],
            async || babe_epochs_written(&*client, &configuration),
        )
        .await;
        let published = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let published = Arc::clone(&*publication.borrow_and_update());
                if matches!(published.as_ref(), service::ConsensusMode::Babe(_)) {
                    break published;
                }
                publication.changed().await.unwrap();
            }
        })
        .await
        .expect("the completed state import publishes BABE before another block");
        let service::ConsensusMode::Babe(link) = published.as_ref() else {
            // reason: the loop returns only a BABE publication.
            unreachable!();
        };
        let restored =
            sc_consensus_babe::aux_schema::load_epoch_changes::<Block, _>(&*client, &configuration)
                .unwrap();
        assert_eq!(link.epoch_changes().shared_data().encode(), restored.shared_data().encode());
        let fifth = babe(&fourth, 5, Vec::new());
        // reason: releasing the warp's held download disconnects the serving peer, and SDK block
        // sync backs it off for 60 s (`strategy/disconnected_peers.rs:41`) before it would ask for
        // #5, so #5 enters the queue as sync hands a received block over.
        imports.import_blocks(BlockOrigin::NetworkBroadcast, incoming(&[(fifth.clone(), None)]));
        until(
            "the warped node imports the next BABE block",
            &mut [("warping", &mut tasks)],
            &client,
            |info| info.best_hash == fifth.hash(),
        )
        .await;
        assert_eq!(
            sc_consensus_babe::aux_schema::load_block_weight(&*client, fifth.hash()).unwrap(),
            Some(0)
        );
        tasks.stop().await;
        serving.running.stop().await;
    });
}

fn babe_epochs_written(
    backend: &impl sc_client_api::AuxStore,
    configuration: &sp_consensus_babe::BabeConfiguration,
) -> bool {
    // reason: state import writes the version and epochs together; observing that version first
    // prevents the SDK's two reads from selecting the old decoder across the first write.
    backend.get_aux(b"babe_epoch_changes_version").unwrap().is_some()
        && sc_consensus_babe::aux_schema::load_epoch_changes::<Block, _>(backend, configuration)
            .unwrap()
            .shared_data()
            .tree()
            .roots()
            .next()
            .is_some()
}

#[test]
fn babe_epoch_wait_reads_only_the_version_before_state_import() {
    #[derive(Default)]
    struct Auxiliary(parking_lot::Mutex<Vec<Vec<u8>>>);

    impl sc_client_api::AuxStore for Auxiliary {
        fn insert_aux<
            'a,
            'b: 'a,
            'c: 'a,
            I: IntoIterator<Item = &'a (&'c [u8], &'c [u8])>,
            D: IntoIterator<Item = &'a &'b [u8]>,
        >(
            &self,
            _: I,
            _: D,
        ) -> sp_blockchain::Result<()> {
            panic!("the epoch wait only reads auxiliary data");
        }

        // claim(accessor-prefix): `get_aux` is the method name `AuxStore` declares.
        fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
            self.0.lock().push(key.to_vec());
            Ok(None)
        }
    }

    let auxiliary = Auxiliary::default();
    let configuration = sp_consensus_babe::BabeConfiguration {
        slot_duration: 6000,
        epoch_length: 10,
        c: (1, 4),
        authorities: Vec::new(),
        randomness: [0; 32],
        allowed_slots: sp_consensus_babe::AllowedSlots::PrimaryAndSecondaryPlainSlots,
    };
    assert!(!babe_epochs_written(&auxiliary, &configuration));
    assert_eq!(
        *auxiliary.0.lock(),
        [b"babe_epoch_changes_version".to_vec()],
        "an epoch read after an absent version can cross the first state import's write"
    );
}

/// The built binary keeps what it committed through a stop signal: it full-syncs generated blocks
/// to their first justification from a node that holds them, takes SIGINT, and a read-only `query`
/// over its store reads the synced head back from disk; a second run syncs to the end of the first
/// justification period and takes SIGTERM, and the store reads back that head. Each stop exits
/// successfully.
#[test]
fn binary_keeps_commits_at_stop_signals() {
    const FILE_BLOCKS: u32 = 64;
    run(async |[source, directory]| {
        const STOP: Duration = Duration::from_secs(90);
        const _: () = assert!(GENERATED.as_secs() < STOP.as_secs());
        const FIRST: u32 = 8;
        let period = service::GRANDPA_JUSTIFICATION_PERIOD;
        let mut chain = vec![genesis()];
        for slot in 1..=period {
            chain.push(aura(&chain[chain.len() - 1], slot.into(), Vec::new()));
        }
        // reason: GRANDPA imports any block's justification as its first finalization, then one
        // only at its period (`environment.rs:1359-1382`), so the second round ends at one.
        let round = |start: u32, end: u32| {
            chain[start as usize..=end as usize]
                .iter()
                .map(|header| {
                    let justified = header.number == end;
                    (header.clone(), if justified { Some(justify(header, &SEED, 0)) } else { None })
                })
                .collect::<Vec<_>>()
        };
        let input = document(&[(genesis().hash(), 0)]);
        let mut serving =
            generated(source.path(), &[(genesis().hash(), 0)], &round(1, FIRST)).await;
        let file = directory.path().join("chain.json");
        std::fs::write(&file, &input).unwrap();
        let base = directory.path().join("base");
        let (file, base) = (file.to_str().unwrap(), base.to_str().unwrap());
        let head = |arguments: &[&str]| {
            let output = wait::output(
                std::process::Command::new(env!("CARGO_BIN_EXE_shukuzo"))
                    .args(["query", "--format", "json"])
                    .args(arguments)
                    .arg("SELECT max(number) AS head FROM blocks"),
            )
            .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()[0]["head"].as_u64()
        };
        for (start, end, signal) in [(1, FIRST, "-INT"), (FIRST + 1, period, "-TERM")] {
            if serving.client.info().finalized_number < end {
                serving.imports.import_blocks(BlockOrigin::Own, incoming(&round(start, end)));
                until(
                    &format!("the serving node finalizes block {end}"),
                    &mut [("serving", &mut serving.running)],
                    &serving.client,
                    |info| info.finalized_number == end,
                )
                .await;
            }
            let reserved = serving.address.to_string();
            let (running, lines) = crate::binary::node_with(
                Path::new(file),
                Some(Path::new(base)),
                &[
                    "--sync",
                    "full",
                    "--state-pruning",
                    "all",
                    "--no-prometheus",
                    "--reserved-nodes",
                    &reserved,
                ],
                FILE_BLOCKS,
            );
            let mut seen = Vec::new();
            let deadline = wait::Deadline::new(GENERATED);
            let flight = loop {
                let line = crate::binary::line(&lines, &deadline, "Flight SQL address", &seen);
                if let Some((_, addresses)) = line.split_once(" INFO  Flight SQL addresses=") {
                    break format!("http://{}", addresses.split(',').next().unwrap());
                }
                seen.push(line);
            };
            wait::until(
                "the binary's synced head",
                GENERATED,
                || format!("the last head is below {end}"),
                || head(&["--connect", &flight]) == Some(end.into()),
            );
            let status = running.stop(signal, STOP);
            let last = wait::drained("the stopped syncing process closes its log", &lines)
                .into_iter()
                .collect::<std::io::Result<Vec<_>>>()
                .unwrap()
                .join("\n");
            assert!(status.success(), "{signal}: {status}: {last}");
            assert_eq!(head(&["--chain", file, "--base-path", base]), Some(end.into()), "{signal}");
        }
        let Generated { running, client: _, address: _, imports: _ } = serving;
        running.stop().await;
    });
}

/// Warp-syncs the empty `service` through its queue to the last of `fragments` with `storage`,
/// the generated chain's genesis storage.
async fn warp_through_queue(service: &mut Service, storage: Storage, fragments: &[(Header, u64)]) {
    assert!(storage.children_default.is_empty());
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
    let fragments: Vec<_> = fragments
        .iter()
        .map(|(header, set)| shukuzo_store::finality::WarpSyncFragment {
            header: header.clone(),
            justification: justification(header, core::slice::from_ref(&key), 1, *set),
        })
        .collect();
    // reason: the node's warp-sync provider verifies a proof through GRANDPA's, which keeps the
    // set the proof authenticates for the target's state import, and hands the store the
    // fragments.
    let provider = sc_consensus_grandpa::warp_proof::NetworkProvider::new(
        Arc::clone(&service.parts.backend),
        service.parts.link.shared_authority_set().clone(),
        sc_consensus_grandpa::warp_proof::HardForks::new_hard_forked_authorities(Vec::new()),
    );
    let _ = sc_network_sync::strategy::warp::WarpSyncProvider::verify(
        &provider,
        &sc_network_sync::strategy::warp::EncodedProof((&fragments, true).encode()),
        0,
        vec![(key.public(), 1)],
    )
    .unwrap();
    service.parts.backend.warp(&fragments).unwrap();
    // reason: `warp` refused an empty proof above.
    let target = &fragments.last().unwrap().header;
    let imported = queue::import(
        &mut service.task_manager,
        &mut service.parts.import_queue,
        BlockOrigin::NetworkInitialSync,
        vec![IncomingBlock {
            hash: target.hash(),
            header: Some(target.clone()),
            body: Some(Vec::new()),
            indexed_body: None,
            justifications: None,
            origin: None,
            allow_missing_state: false,
            skip_execution: false,
            import_existing: false,
            state: Some(sc_consensus::ImportedState {
                block: target.hash(),
                state: sp_state_machine::KeyValueStates(vec![
                    sp_state_machine::KeyValueStorageLevel {
                        state_root: Vec::new(),
                        parent_storage_keys: Vec::new(),
                        key_values: storage.top.into_iter().collect(),
                    },
                ]),
            }),
        }],
    )
    .await;
    assert!(
        matches!(imported[..], [(Ok(BlockImportStatus::ImportedUnknown(..)), _)]),
        "{imported:?}"
    );
}

/// Initial-sync state import must update the SDK handshake before another block arrives.
#[test]
fn warp_state_import_updates_block_announce_handshake() {
    run(async |[directory, observer]| {
        let target = aura(&genesis(), 1, Vec::new());
        let input = document(&[(genesis().hash(), 0)]);
        let (config, command) =
            node::configuration(&input, directory.path(), &["--sync=warp"], BLOCKS_PER_FILE);
        let (store, storage) = node::store(&config, &command, &input, 1).unwrap();
        let service =
            service::new_partial(&config, Arc::clone(&store), storage.clone(), None).unwrap();
        let client = Arc::clone(&service.parts.client);
        let mut importing = service.parts.import_queue.service();
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
        let fragment = shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification(&target, core::slice::from_ref(&key), 1, 0),
        };
        let provider = sc_consensus_grandpa::warp_proof::NetworkProvider::new(
            Arc::clone(&store),
            service.parts.link.shared_authority_set().clone(),
            sc_consensus_grandpa::warp_proof::HardForks::new_hard_forked_authorities(Vec::new()),
        );
        let _ = sc_network_sync::strategy::warp::WarpSyncProvider::verify(
            &provider,
            &sc_network_sync::strategy::warp::EncodedProof(
                (core::slice::from_ref(&fragment), true).encode(),
            ),
            0,
            vec![(key.public(), 1)],
        )
        .unwrap();
        store.warp(&[fragment]).unwrap();
        let (mut tasks, network, _, _) = Running::start(config, service);
        let mut blocks = incoming(&[(target.clone(), None)]);
        // reason: SDK state sync reimports authenticated headers without parent state (strategy/state.rs:222-233).
        blocks[0].import_existing = true;
        blocks[0].allow_missing_state = true;
        blocks[0].state = Some(sc_consensus::ImportedState {
            block: target.hash(),
            state: sp_state_machine::KeyValueStates(vec![sp_state_machine::KeyValueStorageLevel {
                state_root: Vec::new(),
                parent_storage_keys: Vec::new(),
                key_values: storage.top.into_iter().collect(),
            }]),
        });
        importing.import_blocks(BlockOrigin::NetworkInitialSync, blocks);
        until(
            "the node imports the warp target's state",
            &mut [("node", &mut tasks)],
            &client,
            |info| info.best_hash == target.hash(),
        )
        .await;
        let only = address(&network);
        let mut follower = sdk_node::<Litep2pNetworkBackend>(
            &input,
            observer.path(),
            &["--sync=full", "--reserved-only", &format!("--reserved-nodes={only}")],
            Role::Full,
            false,
        );
        let sync = Arc::clone(&follower.sync);
        let observed = alive(
            "the SDK observer learns the node's best block",
            &mut [("SDK observer", &mut follower.tasks), ("node", &mut tasks)],
            async {
                loop {
                    let peers = sync.peers_info().await.unwrap();
                    if let Some((_, peer)) = peers.into_iter().find(|(id, _)| *id == only.peer_id) {
                        break (peer.best_hash, peer.best_number);
                    }
                    tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
                }
            },
        )
        .await;
        assert_eq!(observed, (target.hash(), target.number));
        drop(sync);
        shukuzo_test_support::service::shutdown(follower.tasks.tasks).await;
        tasks.stop().await;
    });
}

/// A full-sync node's initial-sync imports, as SDK chain sync gives them while it is major syncing,
/// move the best block its handshake gives a peer that connects afterwards.
#[test]
fn initial_sync_imports_update_block_announce_handshake() {
    run(async |[directory, observer]| {
        let input = document(&[(genesis().hash(), 0)]);
        let (config, service) = open(directory.path(), &input, &["--sync=full"]);
        let client = Arc::clone(&service.parts.client);
        let mut importing = service.parts.import_queue.service();
        let (mut tasks, network, _, _) = Running::start(config, service);
        let mut parent = genesis();
        let blocks: Vec<_> = (1..=3)
            .map(|slot| {
                parent = aura(&parent, slot, Vec::new());
                (parent.clone(), None)
            })
            .collect();
        importing.import_blocks(BlockOrigin::NetworkInitialSync, incoming(&blocks));
        until(
            "the node imports its initial-sync blocks",
            &mut [("node", &mut tasks)],
            &client,
            |info| info.best_hash == parent.hash(),
        )
        .await;
        let only = address(&network);
        let mut follower = sdk_node::<Litep2pNetworkBackend>(
            &input,
            observer.path(),
            &["--sync=full", "--reserved-only", &format!("--reserved-nodes={only}")],
            Role::Full,
            false,
        );
        let sync = Arc::clone(&follower.sync);
        let observed = alive(
            "the SDK observer learns the node's best block",
            &mut [("SDK observer", &mut follower.tasks), ("node", &mut tasks)],
            async {
                loop {
                    let peers = sync.peers_info().await.unwrap();
                    if let Some((_, peer)) = peers.into_iter().find(|(id, _)| *id == only.peer_id) {
                        break (peer.best_hash, peer.best_number);
                    }
                    tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
                }
            },
        )
        .await;
        assert_eq!(observed, (parent.hash(), parent.number));
        drop(sync);
        shukuzo_test_support::service::shutdown(follower.tasks.tasks).await;
        tasks.stop().await;
    });
}

/// A warp target's finality is checked at bootstrap, before a later justified block advances it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warp_bootstrap_finality_precedes_forward_execution() {
    let first = aura(&genesis(), 1, Vec::new());
    let second = aura(&first, 2, Vec::new());
    let target = aura(&second, 3, Vec::new());
    let change = ScheduledChange {
        next_authorities: vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public(), 1)],
        delay: 0,
    };
    let next = aura(
        &target,
        4,
        vec![DigestItem::Consensus(
            GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change).encode(),
        )],
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let (config, mut service) = open(directory.path(), &input, &["--sync=warp"]);
    let (_, storage) =
        service::chain(&config, &input, None, core::num::NonZeroU32::new(32)).unwrap();
    warp_through_queue(&mut service, storage, &[(target.clone(), 0)]).await;
    let finalized = service.parts.client.info();
    assert_eq!(
        (finalized.finalized_number, finalized.finalized_hash),
        (target.number, target.hash()),
        "finalized block after warp bootstrap; observed header: {:?}; authenticated target header: {target:?}",
        service.parts.client.header(finalized.finalized_hash).unwrap(),
    );
    let processed = queue::import(
        &mut service.task_manager,
        &mut service.parts.import_queue,
        BlockOrigin::NetworkInitialSync,
        incoming(&[(next.clone(), Some(justify(&next, &SEED, 0)))]),
    )
    .await;
    assert!(
        matches!(processed.as_slice(), [(Ok(BlockImportStatus::ImportedUnknown(..)), _)]),
        "forward justified block {}: {processed:?}",
        next.number,
    );
    let finalized = service.parts.client.info();
    assert_eq!(
        (finalized.finalized_number, finalized.finalized_hash),
        (next.number, next.hash()),
        "finalized block after forward execution; observed header: {:?}; authenticated next header: {next:?}",
        service.parts.client.header(finalized.finalized_hash).unwrap(),
    );
    close(service).await;
}

/// SDK blocks without execution are refused before GRANDPA can record a scheduled change,
/// whether their attached proof is invalid or valid. The same valid block still imports through
/// the executing SDK path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skip_execution_blocks_never_reach_grandpa() {
    let change = ScheduledChange {
        next_authorities: vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public(), 1)],
        delay: 0,
    };
    let changed = aura(
        &genesis(),
        1,
        vec![DigestItem::Consensus(
            GRANDPA_ENGINE_ID,
            sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(change).encode(),
        )],
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, mut service) =
        open(directory.path(), &document(&[(genesis().hash(), 0)]), &["--sync=full"]);
    let set = service.parts.link.shared_authority_set().clone();
    let recorded = || {
        set.authority_set_changes()
            .iter_from(0)
            .into_iter()
            .flatten()
            .filter(|(_, number)| *number == 1)
            .count()
    };
    let malicious = justify(&changed, &[9; 32], 0);
    let honest = justify(&changed, &SEED, 0);
    for proof in [Some(malicious.clone()), Some(malicious), Some(honest.clone()), None] {
        let mut block = incoming(&[(changed.clone(), proof)]).pop().unwrap();
        block.origin = Some(sc_network::PeerId::random());
        block.allow_missing_state = true;
        block.skip_execution = true;
        let processed = queue::import(
            &mut service.task_manager,
            &mut service.parts.import_queue,
            BlockOrigin::NetworkInitialSync,
            vec![block],
        )
        .await;
        assert!(
            matches!(
                processed.as_slice(),
                [(Err(sc_consensus::BlockImportError::VerificationFailed(_, reason)), hash)]
                    if *hash == changed.hash()
                    && reason.contains("arrives without execution outside backfill")
            ),
            "SDK skip-execution refusal: {processed:?}"
        );
        assert_eq!(recorded(), 0, "refused block changed GRANDPA's recorded sets");
        assert!(service.parts.backend.header(changed.hash()).unwrap().is_none());
        assert_eq!(service.parts.client.info().finalized_hash, genesis().hash());
    }
    let processed = queue::import(
        &mut service.task_manager,
        &mut service.parts.import_queue,
        BlockOrigin::NetworkBroadcast,
        incoming(&[(changed.clone(), Some(honest))]),
    )
    .await;
    assert!(
        matches!(processed.as_slice(), [(Ok(BlockImportStatus::ImportedUnknown(..)), _)]),
        "{processed:?}"
    );
    assert_eq!(recorded(), 1);
    assert_eq!(service.parts.client.info().finalized_hash, changed.hash());
    close(service).await;
}

/// Native ancestry backfill imports Aura and BABE headers without constructing BABE from a
/// historical parent state. The restarted store holds only the warp target's state; reaching
/// genesis still keeps every ancestor header and its authenticated body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_babe_ancestors_import_without_babe_built() {
    let first = aura(&genesis(), 1, Vec::new());
    let second = aura(&first, 2, Vec::new());
    let third = babe(
        &second,
        3,
        vec![DigestItem::Consensus(
            BABE_ENGINE_ID,
            sp_consensus_babe::ConsensusLog::NextEpochData(NextEpochDescriptor {
                authorities: vec![(sp_consensus_babe::AuthorityPair::from_seed(&SEED).public(), 1)],
                randomness: [0; 32],
            })
            .encode(),
        )],
    );
    let fourth = babe(&third, 4, Vec::new());
    let target = babe(&fourth, 5, Vec::new());
    let directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let (config, service) = open(directory.path(), &input, &["--sync=warp"]);
    let (_, storage) =
        service::chain(&config, &input, None, core::num::NonZeroU32::new(32)).unwrap();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
    // reason: the store takes the warp target's state through its backend, as it holds it after a
    // restart, so no import through the queue builds BABE in this process.
    let store = &service.parts.backend;
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification(&target, core::slice::from_ref(&key), 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let version = [StateVersion::V0, StateVersion::V1]
        .into_iter()
        .find(|version| {
            store.begin_operation().unwrap().reset_storage(storage.clone(), *version).unwrap()
                == target.state_root
        })
        .unwrap();
    let _ = operation.reset_storage(storage, version).unwrap();
    operation
        .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let ancestors = [fourth, third, second, first];
    let lowest = shukuzo_store::testing::record_ancestry(
        store,
        ancestors.iter().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .expect("native ancestry must not require BABE parent state");
    assert_eq!(lowest, genesis());
    assert_eq!(store.lowest_block().unwrap(), Some(genesis()));
    for header in ancestors {
        assert_eq!(store.header(header.hash()).unwrap(), Some(header.clone()));
        assert_eq!(store.body(header.hash()).unwrap(), Some(Vec::new()));
    }
    assert_eq!(service.parts.client.info().finalized_hash, target.hash());
    close(service).await;
}

/// The histograms `every_operation_is_measured` requires to move, each a metric name and, for one
/// series of a labelled family, its label: the node's cold-start phases, the store's open phases,
/// each block import phase, closing, flush, backfill range and gap batch, state reads at the head
/// and at a historical block, a JSON-RPC method through the SDK's own histogram, and the served SQL
/// statement and every served Flight call.
const MEASURED: [(&str, Option<(&str, &str)>); 23] = [
    ("shukuzo_start_chain_time", None),
    ("shukuzo_start_client_time", None),
    ("shukuzo_start_network_time", None),
    ("shukuzo_open_recovery_time", None),
    ("shukuzo_open_prune_time", None),
    ("substrate_block_verification_time", None),
    ("substrate_block_verification_and_import_time", None),
    ("shukuzo_block_commit_time", None),
    ("shukuzo_block_finality_time", None),
    ("shukuzo_closing_time", None),
    ("shukuzo_flush_time", None),
    ("shukuzo_backfill_range_time", None),
    ("shukuzo_gap_batch_time", None),
    ("shukuzo_state_read_time", Some(("block", "head"))),
    ("shukuzo_state_read_time", Some(("block", "historical"))),
    ("substrate_rpc_calls_time", Some(("method", "chain_getHeader"))),
    ("shukuzo_sql_statement_time", None),
    ("shukuzo_flight_call_time", Some(("call", "get_flight_info"))),
    ("shukuzo_flight_call_time", Some(("call", "get_schema"))),
    ("shukuzo_flight_call_time", Some(("call", "do_get"))),
    ("shukuzo_flight_call_time", Some(("call", "do_put"))),
    ("shukuzo_flight_call_time", Some(("call", "do_action"))),
    ("shukuzo_flight_call_time", Some(("call", "list_actions"))),
];

/// The `MEASURED` histograms `registry` holds no observation of.
fn unmeasured(registry: &Registry) -> Vec<String> {
    let families = registry.gather();
    MEASURED
        .iter()
        .filter(|(name, label)| {
            let observed: u64 = families
                .iter()
                .filter(|family| family.get_name() == *name)
                .flat_map(
                    substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric,
                )
                .filter(|metric| {
                    label.is_none_or(|(key, value)| {
                        metric
                            .get_label()
                            .iter()
                            .any(|pair| pair.get_name() == key && pair.get_value() == value)
                    })
                })
                .map(|metric| metric.get_histogram().get_sample_count())
                .sum();
            observed == 0
        })
        .map(|(name, label)| format!("{name} {label:?}"))
        .collect()
}

/// A node started with a Prometheus registry times each operation once it runs. Over the
/// generated chain it warp-syncs through its queue to block 3, keeps blocks 2 and 1 by backfill,
/// executes blocks 4 and 5 and finalizes 5 as GRANDPA's voter does, flushes, reads block 4's state,
/// closes the raw backfilled ancestor bodies, then starts and answers a JSON-RPC call and Flight
/// SQL calls; every listed histogram then holds an observation, so removing any one operation's
/// fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_operation_is_measured() {
    use arrow::array::{ArrayRef, RecordBatch, StringArray};
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use sp_state_machine::Backend as _;

    let first = aura(&genesis(), 1, Vec::new());
    let second = aura(&first, 2, Vec::new());
    let target = aura(&second, 3, Vec::new());
    let next = aura(&target, 4, Vec::new());
    let last = aura(&next, 5, Vec::new());
    let directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let (mut config, command) = node::configuration(&input, directory.path(), &["--sync=warp"], 32);
    let registry = Registry::new();
    config.prometheus_config = Some(PrometheusConfig {
        port: SocketAddr::from(([127, 0, 0, 1], 0)),
        registry: registry.clone(),
    });
    let (store, storage) = node::store(&config, &command, &input, 1).unwrap();
    let code = storage.top.get(CODE).cloned();
    let mut service =
        service::new_partial(&config, Arc::clone(&store), storage.clone(), None).unwrap();
    warp_through_queue(&mut service, storage, &[(target.clone(), 0)]).await;
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        [second, first].into_iter().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
    let processed = queue::import(
        &mut service.task_manager,
        &mut service.parts.import_queue,
        BlockOrigin::NetworkBroadcast,
        incoming(&[(next.clone(), None), (last.clone(), None)]),
    )
    .await;
    assert!(processed.iter().all(|(result, _)| result.is_ok()), "{processed:?}");
    // reason: GRANDPA imports a justification within a period it has already finalized in only
    // where the block enacts a set change (`environment.rs:1370-1381`), so the test finalizes as
    // its voter does.
    sc_client_api::Finalizer::finalize_block(&*service.parts.client, last.hash(), None, true)
        .unwrap();
    assert_eq!(service.parts.client.info().finalized_hash, last.hash());
    let historical =
        store.state_at(next.hash(), sc_client_api::backend::TrieCacheContext::Untrusted).unwrap();
    assert_eq!(historical.storage(CODE).unwrap(), code);
    assert!(shukuzo_store::testing::close_gap_blocks(&store, 1..=target.number - 1).unwrap());

    let (mut tasks, _, rpc, _) = Running::start(config, service);
    let address = rpc.listen_addresses()[0].to_string();
    let parts = address.split('/').collect::<Vec<_>>();
    let body =
        json!({"jsonrpc": "2.0", "id": 1, "method": "chain_getHeader", "params": []}).to_string();
    let address = format!("{}:{}", parts[2], parts[4]);
    let mut stream = alive(
        "the HTTP metrics probe connects",
        &mut [("node", &mut tasks)],
        tokio::net::TcpStream::connect(&address),
    )
    .await
    .unwrap();
    alive("the HTTP metrics probe writes its request", &mut [("node", &mut tasks)], tokio::io::AsyncWriteExt::write_all(
        &mut stream,
        format!(
            "POST / HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    ))
    .await
    .unwrap();
    let mut response = Vec::new();
    let _ = alive(
        "the HTTP metrics probe receives its complete response",
        &mut [("node", &mut tasks)],
        tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut response),
    )
    .await
    .unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&response));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = shukuzo_sql::flight::Server::new(
        Arc::new(shukuzo_sql::session::Head::new(Arc::clone(&store))),
        64 << 20,
        shukuzo_sql::flight::MAX_TICKETS,
        Some(shukuzo_sql::flight::Metrics::register(&registry).unwrap()),
    );
    let mut serving = tokio::spawn(shukuzo_node::flight::serve(
        vec![listener],
        server,
        Duration::from_secs(10),
        Duration::from_secs(60),
        16 << 20,
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let mut nodes: [(&str, &mut dyn node::Mortal); 2] =
        [("node", &mut tasks), ("Flight SQL server", &mut serving)];
    let mut client = alive("the metered Flight connection opens", &mut nodes, async {
        FlightSqlServiceClient::new(
            tonic::transport::Channel::from_shared(uri).unwrap().connect().await.unwrap(),
        )
    })
    .await;
    let info = alive(
        "the metered Flight query returns",
        &mut nodes,
        client.execute("SELECT 1".into(), None),
    )
    .await
    .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let data: Vec<_> = alive("the metered Flight result stream ends", &mut nodes, async {
        client.do_get(ticket).await.unwrap().try_collect().await.unwrap()
    })
    .await;
    assert_eq!(data.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let mut prepared = alive(
        "the metered prepared statement is created",
        &mut nodes,
        client.prepare("SELECT $1".into(), None),
    )
    .await
    .unwrap();
    let value: ArrayRef = Arc::new(StringArray::from(vec!["value"]));
    prepared.set_parameters(RecordBatch::try_from_iter([("value", value)]).unwrap()).unwrap();
    let _ = alive("the metered prepared statement executes", &mut nodes, prepared.execute())
        .await
        .unwrap();
    alive("the metered prepared statement closes", &mut nodes, prepared.close()).await.unwrap();
    let _ = alive(
        "the metered Flight schema is returned",
        &mut nodes,
        client.inner_mut().get_schema(arrow_flight::FlightDescriptor::new_cmd(
            arrow_flight::sql::CommandStatementQuery {
                query: "SELECT 1".into(),
                transaction_id: None,
            }
            .as_any()
            .encode_to_vec(),
        )),
    )
    .await
    .unwrap();
    let actions: Vec<_> = alive("the metered Flight actions stream ends", &mut nodes, async {
        client
            .inner_mut()
            .list_actions(arrow_flight::Empty {})
            .await
            .unwrap()
            .into_inner()
            .try_collect()
            .await
            .unwrap()
    })
    .await;
    assert_ne!(actions, []);

    // reason: the server observes a DoGet and its statement once their stream drops, after the
    // client has read it.
    holds(
        "every operation's metrics are observed",
        &mut [("node", &mut tasks), ("Flight SQL server", &mut serving)],
        async || unmeasured(&registry).is_empty(),
    )
    .await;
    drop(client);
    serving.abort();
    drop((historical, rpc, store));
    tasks.stop().await;
}

/// The native CLI boundary keeps the actual Store error and its I/O cause, while preserving the
/// Store's useful display and report rather than adding an SDK service-error prefix.
#[tokio::test]
async fn service_open_preserves_the_typed_store_cause() {
    let directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let (config, _) = node::configuration(&input, directory.path(), &["--sync=full"], 32);
    let chain = shukuzo_store::chain::Request::new(
        &input,
        &crate::support::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap()
    .0;
    let path = service::store_directory(&config.data_path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"a file cannot be a store directory").unwrap();
    let error = match service::open(
        &config,
        chain,
        shukuzo_store::pruning::Request::default(),
        service::resources(crate::support::pools(), shukuzo_store::SeedableRandomState::fixed()),
        &crate::RANDOMNESS,
    ) {
        Ok(_) => panic!("a regular file cannot hold the store"),
        Err(error) => error,
    };
    let sc_cli::Error::Application(cause) = &error else {
        panic!("native application cause: {error}")
    };
    let stored =
        cause.downcast_ref::<shukuzo_store::StoreError>().expect("the Store error remains typed");
    assert_eq!(stored.kind(), shukuzo_store::ErrorKind::Backend);
    assert!(matches!(stored, shukuzo_store::StoreError::Create(_)), "{stored:?}");
    assert_eq!(error.to_string(), stored.to_string());
    assert_eq!(shukuzo_core::error::report(&error), shukuzo_core::error::report(stored));
    assert_eq!(std::fs::read(path).unwrap(), b"a file cannot be a store directory");
}

/// The production queue accepts valid/equivocating Aura seals without writing log-only AUX rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aura_no_equivocation_aux_writes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut node = node(directory.path());
    let slot = sp_timestamp::Timestamp::current().as_millis() / 6000;
    let first = aura(&genesis(), slot, Vec::new());
    let second = aura(&genesis(), slot, vec![DigestItem::Other(vec![1])]);
    for (result, hash) in node.import(&[(first, None), (second, None)]).await {
        assert!(
            matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))),
            "{hash:?}: {result:?}"
        );
    }
    let mut bad_seal = aura(&genesis(), slot, Vec::new());
    let _seal = bad_seal.digest.pop();
    let bad_slot = child(
        &genesis(),
        genesis().state_root,
        sp_consensus_aura::AURA_ENGINE_ID,
        Vec::new(),
        Vec::new(),
    );
    let bad_root = child(
        &genesis(),
        H256::repeat_byte(99),
        sp_consensus_aura::AURA_ENGINE_ID,
        sp_consensus_babe::Slot::from(slot).encode(),
        Vec::new(),
    );
    for (result, _) in node.import(&[(bad_seal, None), (bad_slot, None), (bad_root, None)]).await {
        assert!(result.is_err(), "{result:?}");
    }
    assert_eq!(node.client.info().finalized_hash, genesis().hash());
    assert!(node.client.get_aux(b"slot_header_start").unwrap().is_none());
    let mut key = b"slot_header_map".to_vec();
    key.extend(Encode::encode(&slot));
    assert!(node.client.get_aux(&key).unwrap().is_none());
}

/// Serving overload queues Flight fairly while the real import queue continues without P.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overload_preserves_import_and_flight() {
    use arrow_flight::flight_service_server::FlightService as _;
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, partial) =
        open(directory.path(), &document(&[(genesis().hash(), 0)]), &["--sync=full"]);
    let pool = Arc::clone(&partial.parts.serving);
    let count = pool.available_permits();
    let mut occupied = Arc::clone(&pool).try_acquire_many_owned(count as u32).unwrap();
    let sql = shukuzo_sql::flight::Server::new(
        Arc::new(shukuzo_sql::session::Head::new(Arc::clone(&partial.parts.backend))),
        64 << 20,
        1,
        None,
    )
    .with_serving(Arc::clone(&pool), service::TARGET);
    let mut node = Node {
        client: partial.parts.client,
        queue: partial.parts.import_queue,
        tasks: partial.task_manager,
    };
    let block = aura(&genesis(), 1, Vec::new());
    let imported = node.import(&[(block.clone(), None)]).await;
    assert!(
        imported
            .iter()
            .all(|(result, _)| matches!(result, Ok(BlockImportStatus::ImportedUnknown(..))))
    );
    assert_eq!(node.client.info().best_hash, block.hash());
    let mut request = tonic::Request::new(arrow_flight::FlightDescriptor::new_cmd(
        arrow_flight::sql::CommandStatementQuery { query: "SELECT 1".into(), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    ));
    let _ =
        request.extensions_mut().insert(Arc::new(shukuzo_sql::flight::Connection::new(16 << 20)));
    let mut flight = Box::pin(sql.get_schema(request));
    assert!(futures::poll!(flight.as_mut()).is_pending());
    let mut noisy = Box::pin(Arc::clone(&pool).acquire_many_owned(1));
    assert!(futures::poll!(noisy.as_mut()).is_pending());
    drop(occupied.split(1).unwrap());
    let _ = wait::completed("the Flight request acquires its permit", flight).await.unwrap();
    let noisy = wait::completed("the competing request acquires its permit", noisy).await.unwrap();
    drop((noisy, occupied));
    assert_eq!(pool.available_permits(), count);
}

#[tokio::test]
async fn full_sync_refuses_an_existing_store_without_finalized_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let third = aura(&aura(&aura(&genesis(), 1, Vec::new()), 2, Vec::new()), 3, Vec::new());
    let input = document(&[(third.hash(), 3)]);
    let (config, command) = node::configuration(&input, directory.path(), &["--sync=warp"], 32);
    let path = service::store_directory(&config.data_path);
    let (store, _) = node::store(&config, &command, &input, 1).unwrap();
    assert!(path.is_dir());
    assert_eq!(store.head(), None);
    let before = (store.head(), store.validated().unwrap(), store.executed_ranges().unwrap());
    let closed = store.closed();
    drop(store);
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;

    let (config, _) = node::configuration(&input, directory.path(), &["--sync=full"], 32);
    let (chain, _) = service::chain(&config, &input, None, core::num::NonZeroU32::new(32)).unwrap();
    let Err(error) = service::open(
        &config,
        chain,
        shukuzo_store::pruning::Request::default(),
        service::resources(crate::support::pools(), shukuzo_store::SeedableRandomState::fixed()),
        &crate::RANDOMNESS,
    ) else {
        panic!("full sync opened a checkpoint store without finalized state");
    };
    assert_eq!(
        shukuzo_core::error::report(&error),
        format!(
            "--sync full follows GRANDPA from genesis, but the chain's first hard fork is block 3 {:?} and the store holds no state from it; start with --sync warp",
            third.hash(),
        ),
    );
    let store = crate::setup::store(&path, &input, 32);
    assert_eq!(
        (store.head(), store.validated().unwrap(), store.executed_ranges().unwrap(),),
        before,
    );
}

#[tokio::test]
async fn backfilled_block_responses_match_sdk_direction_fields_limits_and_justifications() {
    use sc_network_common::sync::message::BlockAttributes;
    use sc_network_sync::block_request::FromBlock;

    let directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let (config, command) = node::configuration(&input, directory.path(), &["--sync=warp"], 32);
    let (store, storage) = node::store(&config, &command, &input, 1).unwrap();
    let service = service::new_partial(&config, Arc::clone(&store), storage.clone(), None).unwrap();
    let ours = Arc::clone(&service.parts.client);
    let sdk_backend = Arc::new(sc_client_db::Backend::<Block>::new_test(256, 0));
    let executor = crate::support::executor();
    let sdk = Arc::new(
        sc_service::client::new_with_backend::<_, _, _, _, ()>(
            Arc::clone(&sdk_backend),
            executor.clone(),
            sc_service::GenesisBlockBuilder::new_with_storage(
                storage.clone(),
                true,
                Arc::clone(&sdk_backend),
                executor,
            )
            .unwrap(),
            Box::new(sp_core::testing::TaskExecutor::new()),
            None,
            None,
            sc_service::ClientConfig::default(),
        )
        .unwrap(),
    );
    let mut headers = vec![genesis()];
    let mut bodies = vec![Vec::new()];
    for number in 1_u8..=130 {
        let body = vec![sp_runtime::OpaqueExtrinsic::from_bytes(&[4, number]).unwrap()];
        let mut header = history::child(headers.last().unwrap(), headers[0].state_root);
        header.extrinsics_root = <BlakeTwo256 as sp_runtime::traits::Hash>::ordered_trie_root(
            body.iter().map(Encode::encode).collect(),
            StateVersion::V1,
        );
        headers.push(header);
        bodies.push(body);
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&SEED);
    let fragments = [64_usize, 130].map(|index| shukuzo_store::finality::WarpSyncFragment {
        header: headers[index].clone(),
        justification: justification(&headers[index], core::slice::from_ref(&key), 1, 0),
    });
    for (index, header) in headers.iter().enumerate().skip(1) {
        let mut operation = sdk_backend.begin_operation().unwrap();
        sdk_backend.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(
                header.clone(),
                Some(bodies[index].clone()),
                None,
                fragments.iter().find(|fragment| fragment.header.hash() == header.hash()).map(
                    |fragment| {
                        Justifications::from((GRANDPA_ENGINE_ID, fragment.justification.encode()))
                    },
                ),
                NewBlockState::Final,
            )
            .unwrap();
        sdk_backend.commit_operation(operation).unwrap();
    }
    {
        let _import = store.import_lock().write();
        store.warp(&fragments).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
        operation
            .set_block_data(
                headers[130].clone(),
                Some(bodies[130].clone()),
                None,
                None,
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = shukuzo_store::testing::record_ancestry(
            &store,
            (1..130)
                .rev()
                .map(|index| {
                    (headers[index].clone(), bodies[index].iter().map(Encode::encode).collect())
                })
                .collect(),
        )
        .unwrap();
    }
    assert!(shukuzo_store::testing::close_gap_blocks(&store, 1..=31).unwrap());
    assert!(store.has_block_file(1..=31).unwrap());
    let all = BlockAttributes::HEADER | BlockAttributes::BODY | BlockAttributes::JUSTIFICATION;
    for (fields, start, by_hash, direction, max, expected) in [
        (BlockAttributes::HEADER, 1, false, Direction::Ascending, 3, vec![1_u32, 2, 3]),
        (BlockAttributes::HEADER, 129, true, Direction::Descending, 3, vec![129, 128, 127]),
        (BlockAttributes::BODY, 63, true, Direction::Ascending, 3, vec![63, 64, 65]),
        (BlockAttributes::JUSTIFICATION, 65, false, Direction::Descending, 3, vec![65, 64, 63]),
        (all, 63, false, Direction::Ascending, 3, vec![63, 64, 65]),
        (all, 65, true, Direction::Descending, 3, vec![65, 64, 63]),
        (all, 1, false, Direction::Ascending, 0, (1..=128).collect()),
        (all, 130, true, Direction::Descending, 129, (3..=130).rev().collect()),
        (all, 130, false, Direction::Ascending, 4, vec![130]),
    ] {
        for multiple in [false, true] {
            let request = BlockRequest {
                fields: fields.to_be_u32(),
                from_block: Some(if by_hash {
                    FromBlock::Hash(headers[start].hash().encode())
                } else {
                    FromBlock::Number(Encode::encode(&headers[start].number))
                }),
                direction: direction as i32,
                max_blocks: max,
                support_multiple_justifications: multiple,
            };
            let answered = crate::pruning::answer(Arc::clone(&ours), &request).await;
            let theirs = crate::pruning::answer(Arc::clone(&sdk), &request).await;
            assert_eq!(answered, theirs, "{request:?}");
            assert_eq!(answered.blocks.len(), expected.len());
            for (block, number) in answered.blocks.iter().zip(&expected) {
                let index = usize::try_from(*number).unwrap();
                assert_eq!(block.hash, headers[index].hash().encode());
                assert_eq!(block.header.is_empty(), !fields.contains(BlockAttributes::HEADER));
                assert_eq!(
                    block.body,
                    if fields.contains(BlockAttributes::BODY) {
                        bodies[index].iter().map(Encode::encode).collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    },
                );
                let proof = fragments
                    .iter()
                    .find(|fragment| fragment.header.hash() == headers[index].hash());
                let carries = fields.contains(BlockAttributes::JUSTIFICATION) && proof.is_some();
                assert_eq!(!block.justifications.is_empty(), carries && multiple);
                assert_eq!(!block.justification.is_empty(), carries && !multiple);
            }
        }
    }
    drop(ours);
    close(service).await;
}

/// The warp proof requests a Shukuzo node's registry counts as answered.
fn proof_requests(registry: &Registry) -> u64 {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == "substrate_sub_libp2p_requests_out_success_total")
        .flat_map(|family| family.get_metric().to_vec())
        .filter(|metric| {
            metric.get_label().iter().any(|label| {
                label.get_name() == "protocol" && label.get_value().ends_with("/sync/warp")
            })
        })
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

/// Blocks 1 to `last` above genesis, each sealed at `slot` plus its number, with the set-0
/// justification `SEED` signs at each block of `proven`.
fn proven_chain(
    parent: &Header,
    first: u32,
    last: u32,
    slot: u64,
    proven: &[u32],
) -> Vec<(Header, Option<Vec<u8>>)> {
    let mut parent = parent.clone();
    let mut blocks = Vec::new();
    for number in first..=last {
        parent = aura(&parent, slot + u64::from(number), Vec::new());
        let proof = proven.contains(&number).then(|| justify(&parent, &SEED, 0));
        blocks.push((parent.clone(), proof));
    }
    blocks
}

/// A Shukuzo node that holds its bound of unfinalized blocks finalizes them on the proof of a
/// block beyond them: an unmodified SDK node holds 2,000 blocks and finalized only 1,600. The
/// node asks it once for a warp proof from its finalized head, links 1,600 to its held best by
/// headers, finalizes 1,024 on that proof, then imports the rest and finalizes 1,600.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_blocks_finalize_on_a_proof_beyond_them() {
    let source_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let mut source = sdk_node::<Litep2pNetworkBackend>(
        &input,
        source_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    let blocks = proven_chain(&genesis(), 1, 2000, 0, &[1600]);
    let (held, proven, last) =
        (blocks[1023].0.clone(), blocks[1599].0.clone(), blocks[1999].0.clone());
    source.imports.import_blocks(BlockOrigin::Own, incoming(&blocks));
    until(
        "the SDK node holds 2,000 blocks and finalized 1,600",
        &mut [("SDK", &mut source.tasks)],
        &source.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", source.address())],
        genesis().hash(),
    );
    until(
        "the node finalizes its held best on the proof beyond it",
        &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.finalized_number >= held.number,
    )
    .await;
    assert_eq!(node.client.hash(held.number).unwrap(), Some(held.hash()));
    until(
        "the node imports the rest and finalizes the proven block",
        &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    assert_eq!(proof_requests(&node.metrics), 1);
    node.stop().await;
    source.stop().await;
}

/// A peer that proves nothing beyond the held blocks leaves them held, and the node asks it once
/// when it starts to hold them and once for each height it announces after that, and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_without_a_proof_is_asked_once_per_announced_height() {
    let source_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let mut source = sdk_node::<Litep2pNetworkBackend>(
        &input,
        source_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    let mut blocks = proven_chain(&genesis(), 1, 2000, 0, &[]);
    source.imports.import_blocks(BlockOrigin::Own, incoming(&blocks));
    let last = blocks[1999].0.clone();
    until(
        "the SDK node holds 2,000 blocks",
        &mut [("SDK", &mut source.tasks)],
        &source.client,
        |info| info.best_hash == last.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", source.address())],
        genesis().hash(),
    );
    until(
        "the node holds its bound",
        &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_number == 1024,
    )
    .await;
    holds(
        "the node asks the peer once",
        &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
        async || proof_requests(&node.metrics) == 1,
    )
    .await;
    for announced in 2..=4_u64 {
        let parent = blocks.last().unwrap().0.clone();
        let next = proven_chain(&parent, parent.number + 1, parent.number + 1, 0, &[]);
        source.imports.import_blocks(BlockOrigin::Own, incoming(&next));
        let header = next[0].0.clone();
        until(
            "the SDK node imports the next block",
            &mut [("SDK", &mut source.tasks)],
            &source.client,
            |info| info.best_hash == header.hash(),
        )
        .await;
        sc_network::NetworkBlock::announce_block(&*source.sync, header.hash(), None);
        blocks.extend(next);
        holds(
            "the node asks the announcing peer once for its new height",
            &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
            async || proof_requests(&node.metrics) == announced,
        )
        .await;
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    let info = node.client.info();
    assert_eq!(
        (info.best_number, info.finalized_number, proof_requests(&node.metrics)),
        (1024, 0, 4)
    );
    node.stop().await;
    source.stop().await;
}

/// Healthy sync never holds the bound and asks no peer for a proof: a node follows an SDK node
/// whose justifications lie closer together than the held blocks to its head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_sync_asks_for_no_proof() {
    let source_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let mut source = sdk_node::<Litep2pNetworkBackend>(
        &input,
        source_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    let blocks = proven_chain(&genesis(), 1, 1536, 0, &[512, 1024, 1536]);
    let last = blocks[1535].0.clone();
    source.imports.import_blocks(BlockOrigin::Own, incoming(&blocks));
    until(
        "the SDK node finalizes 1,536",
        &mut [("SDK", &mut source.tasks)],
        &source.client,
        |info| info.finalized_hash == last.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", source.address())],
        genesis().hash(),
    );
    until(
        "the node finalizes 1,536",
        &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.finalized_hash == last.hash(),
    )
    .await;
    assert_eq!(proof_requests(&node.metrics), 0);
    node.stop().await;
    source.stop().await;
}

/// A held best that is not an ancestor of the proven block leaves the highest held block on the
/// proven chain to finalize: the node holds a fork through 1,024 that leaves the proven chain
/// above 900, so it finalizes 900 on the proof of 1,600, which displaces the fork, then follows
/// the proven chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_fork_off_the_proven_chain_finalizes_their_common_ancestor() {
    let canonical_directory = shukuzo_test_utils::directory::scratch();
    let fork_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let canonical_blocks = proven_chain(&genesis(), 1, 2000, 0, &[1600]);
    let common = canonical_blocks[899].0.clone();
    let mut fork_blocks = canonical_blocks[..900].to_vec();
    fork_blocks.extend(proven_chain(&common, 901, 1024, 1_000_000, &[]));
    let (proven, last) = (canonical_blocks[1599].0.clone(), canonical_blocks[1999].0.clone());
    let mut fork = sdk_node::<Litep2pNetworkBackend>(
        &input,
        fork_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    fork.imports.import_blocks(BlockOrigin::Own, incoming(&fork_blocks));
    let forked = fork_blocks[1023].0.clone();
    until(
        "the fork's SDK node holds its 1,024 blocks",
        &mut [("fork", &mut fork.tasks)],
        &fork.client,
        |info| info.best_hash == forked.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", fork.address())],
        genesis().hash(),
    );
    until(
        "the node holds the fork at its bound",
        &mut [("fork", &mut fork.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_hash == forked.hash(),
    )
    .await;
    let mut canonical = sdk_node::<Litep2pNetworkBackend>(
        &input,
        canonical_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", address(&node.network))],
        Role::Full,
        false,
    );
    canonical.imports.import_blocks(BlockOrigin::Own, incoming(&canonical_blocks));
    until(
        "the node finalizes the held block the fork shares with the proven chain",
        &mut [
            ("fork", &mut fork.tasks),
            ("canonical", &mut canonical.tasks),
            ("Shukuzo", &mut node.tasks),
        ],
        &node.client,
        |info| info.finalized_number >= common.number,
    )
    .await;
    until(
        "the node follows the proven chain and finalizes its proven block",
        &mut [
            ("fork", &mut fork.tasks),
            ("canonical", &mut canonical.tasks),
            ("Shukuzo", &mut node.tasks),
        ],
        &node.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    assert_eq!(node.client.hash(common.number).unwrap(), Some(common.hash()));
    assert_eq!(node.client.hash(1024).unwrap(), Some(canonical_blocks[1023].0.hash()));
    node.stop().await;
    canonical.stop().await;
    fork.stop().await;
}

/// A node reopened at its bound holds it again at the first block it is refused and finalizes
/// the held blocks on a peer's proof: it filled its bound from a peer without a proof, stopped,
/// and reopens beside a peer that proves 1,600.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_reopened_at_its_bound_finalizes_on_a_proof() {
    let unproven_directory = shukuzo_test_utils::directory::scratch();
    let proving_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let proving_blocks = proven_chain(&genesis(), 1, 2000, 0, &[1600]);
    let unproven_blocks: Vec<_> =
        proving_blocks.iter().map(|(header, _)| (header.clone(), None)).collect();
    let mut unproven = sdk_node::<Litep2pNetworkBackend>(
        &input,
        unproven_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    unproven.imports.import_blocks(BlockOrigin::Own, incoming(&unproven_blocks));
    let last = unproven_blocks[1999].0.clone();
    until(
        "the SDK node holds 2,000 blocks",
        &mut [("SDK", &mut unproven.tasks)],
        &unproven.client,
        |info| info.best_hash == last.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", unproven.address())],
        genesis().hash(),
    );
    until(
        "the node holds its bound",
        &mut [("SDK", &mut unproven.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_number == 1024,
    )
    .await;
    node.stop().await;
    unproven.stop().await;
    let mut proving = sdk_node::<Litep2pNetworkBackend>(
        &input,
        proving_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    let proven = proving_blocks[1599].0.clone();
    proving.imports.import_blocks(BlockOrigin::Own, incoming(&proving_blocks));
    until(
        "the proving SDK node finalizes 1,600",
        &mut [("SDK", &mut proving.tasks)],
        &proving.client,
        |info| info.finalized_hash == proven.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", proving.address())],
        genesis().hash(),
    );
    until(
        "the reopened node finalizes the proven block",
        &mut [("SDK", &mut proving.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    assert_eq!(proof_requests(&node.metrics), 1);
    node.stop().await;
    proving.stop().await;
}

/// A held window wholly off the proven chain enters no state the node stays in: it holds
/// 1,024 blocks of one chain from genesis, and a second peer proves 1,600 of another that
/// shares only genesis. The proven chain's first block enters final, as every block below the
/// proven one is, finality displaces the held chain, and the node follows the proven chain to
/// its proven block: one request to the first peer, one to the second when it connects, and one
/// when the proven chain fills the held blocks again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_window_off_the_proven_chain_gives_way_to_it() {
    let held_directory = shukuzo_test_utils::directory::scratch();
    let proving_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let held_blocks = proven_chain(&genesis(), 1, 2000, 0, &[]);
    let proving_blocks = proven_chain(&genesis(), 1, 2100, 0, &[1600]);
    assert_ne!(held_blocks[0].0.hash(), proving_blocks[0].0.hash());
    let (proven, last) = (proving_blocks[1599].0.clone(), proving_blocks[2099].0.clone());
    let mut held = sdk_node::<Litep2pNetworkBackend>(
        &input,
        held_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    held.imports.import_blocks(BlockOrigin::Own, incoming(&held_blocks));
    let tip = held_blocks[1999].0.clone();
    until(
        "the first SDK node holds its 2,000 blocks",
        &mut [("held", &mut held.tasks)],
        &held.client,
        |info| info.best_hash == tip.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", held.address())],
        genesis().hash(),
    );
    until(
        "the node holds the first chain at its bound",
        &mut [("held", &mut held.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_number == 1024,
    )
    .await;
    let mut proving = sdk_node::<Litep2pNetworkBackend>(
        &input,
        proving_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    proving.imports.import_blocks(BlockOrigin::Own, incoming(&proving_blocks));
    until(
        "the second SDK node holds 2,100 blocks and finalized 1,600",
        &mut [("proving", &mut proving.tasks)],
        &proving.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    node.network.add_reserved_peer(proving.address()).unwrap();
    until(
        "the node follows the proven chain to its proven block",
        &mut [
            ("held", &mut held.tasks),
            ("proving", &mut proving.tasks),
            ("Shukuzo", &mut node.tasks),
        ],
        &node.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    assert_eq!(node.client.hash(1).unwrap(), Some(proving_blocks[0].0.hash()));
    assert_eq!(proof_requests(&node.metrics), 3);
    node.stop().await;
    proving.stop().await;
    held.stop().await;
}

/// A forced authority change between the held blocks and the proven block holds the blocks with
/// that reason: an SDK node's chain signals a forced change at 1,300 and proves 1,600. The node
/// walks down from 1,600, meets the change and holds its 1,024 blocks awaiting a declaration of
/// block 1,300.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forced_change_beyond_the_held_blocks_awaits_its_declaration() {
    let source_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let mut blocks = proven_chain(&genesis(), 1, 1299, 0, &[]);
    let forced = sp_consensus_grandpa::ConsensusLog::<u32>::ForcedChange(
        0,
        ScheduledChange {
            next_authorities: vec![(
                sp_consensus_grandpa::AuthorityPair::from_seed(&SEED).public(),
                1,
            )],
            delay: 10_000,
        },
    );
    let signalling = aura(
        &blocks[1298].0,
        1300,
        vec![DigestItem::Consensus(GRANDPA_ENGINE_ID, forced.encode())],
    );
    blocks.push((signalling.clone(), None));
    blocks.extend(proven_chain(&signalling, 1301, 2000, 0, &[1600]));
    let proven = blocks[1599].0.clone();
    let mut source = sdk_node::<Litep2pNetworkBackend>(
        &input,
        source_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    source.imports.import_blocks(BlockOrigin::Own, incoming(&blocks));
    until(
        "the SDK node finalizes 1,600",
        &mut [("SDK", &mut source.tasks)],
        &source.client,
        |info| info.finalized_hash == proven.hash(),
    )
    .await;
    let mut node = Following::start(
        &input,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", source.address())],
        genesis().hash(),
    );
    let held = node.store.holding().watch();
    holds(
        "the node holds its blocks awaiting the forced change's declaration",
        &mut [("SDK", &mut source.tasks), ("Shukuzo", &mut node.tasks)],
        async || {
            matches!(
                held.borrow().as_ref(),
                Some(shukuzo_store::ImportHold::Limit(held))
                    if held.awaiting == shukuzo_store::Awaiting::Declaration { block: 1300 }
            )
        },
    )
    .await;
    let line = held.borrow().as_ref().map(ToString::to_string);
    assert_eq!(
        line.as_deref(),
        Some(
            "#1,300 forces a GRANDPA authority change, which this Shukuzo lacks; a newer Shukuzo declares it"
        )
    );
    let info = node.client.info();
    assert_eq!((info.best_number, info.finalized_number), (1024, 0));
    node.stop().await;
    source.stop().await;
}

/// A block a verified proof makes final that this node refuses ends the node, naming the block
/// and why: its chain input lists the proving chain's first block as bad, the node holds 1,024
/// blocks of another chain from genesis, and a peer proves 1,600 of the proving chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proven_final_block_this_node_refuses_ends_it() {
    let held_directory = shukuzo_test_utils::directory::scratch();
    let proving_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let held_blocks = proven_chain(&genesis(), 1, 2000, 0, &[]);
    let proving_blocks = proven_chain(&genesis(), 1, 2100, 0, &[1600]);
    let refused = proving_blocks[0].0.hash();
    let mut listing: serde_json::Value = serde_json::from_slice(&input).unwrap();
    listing["badBlocks"] = json!([format!("{refused:#x}")]);
    let listing = serde_json::to_vec(&listing).unwrap();
    let (proven, last) = (proving_blocks[1599].0.clone(), proving_blocks[2099].0.clone());
    let mut held = sdk_node::<Litep2pNetworkBackend>(
        &input,
        held_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    held.imports.import_blocks(BlockOrigin::Own, incoming(&held_blocks));
    let tip = held_blocks[1999].0.clone();
    until(
        "the first SDK node holds its 2,000 blocks",
        &mut [("held", &mut held.tasks)],
        &held.client,
        |info| info.best_hash == tip.hash(),
    )
    .await;
    let mut node = Following::start(
        &listing,
        target_directory.path(),
        &["--sync=full", &format!("--bootnodes={}", held.address())],
        genesis().hash(),
    );
    until(
        "the node holds the first chain at its bound",
        &mut [("held", &mut held.tasks), ("Shukuzo", &mut node.tasks)],
        &node.client,
        |info| info.best_number == 1024,
    )
    .await;
    let mut proving = sdk_node::<Litep2pNetworkBackend>(
        &input,
        proving_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    proving.imports.import_blocks(BlockOrigin::Own, incoming(&proving_blocks));
    until(
        "the second SDK node holds 2,100 blocks and finalized 1,600",
        &mut [("proving", &mut proving.tasks)],
        &proving.client,
        |info| info.best_hash == last.hash() && info.finalized_hash == proven.hash(),
    )
    .await;
    node.network.add_reserved_peer(proving.address()).unwrap();
    let store = Arc::clone(&node.store);
    holds(
        "the node ends on the block it refuses",
        &mut [("held", &mut held.tasks), ("proving", &mut proving.tasks)],
        async || store.ended().is_some(),
    )
    .await;
    let Some(shukuzo_store::End::Failed(error)) = store.ended() else {
        panic!("the node ended otherwise: {:?}", store.ended().map(|end| format!("{end:?}")));
    };
    assert_eq!(
        shukuzo_core::error::report(&*error),
        "this node refused block 1, final by the verified proof of block 1600: its check answered KnownBad"
    );
    assert_eq!(node.client.info().finalized_number, 0);
    drop(store);
    node.stop().await;
    proving.stop().await;
    held.stop().await;
}

/// The first block of the proven fork is itself an enactment. Store and SDK must adopt the same
/// signing set before the next justification, and keep it across reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proven_first_successor_advances_grandpa_and_survives_reopen() {
    let held_directory = shukuzo_test_utils::directory::scratch();
    let proving_directory = shukuzo_test_utils::directory::scratch();
    let target_directory = shukuzo_test_utils::directory::scratch();
    let input = document(&[(genesis().hash(), 0)]);
    let held_blocks = proven_chain(&genesis(), 1, 1025, 0, &[]);
    let mut held = sdk_node::<Litep2pNetworkBackend>(
        &input,
        held_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    held.imports.import_blocks(BlockOrigin::Own, incoming(&held_blocks));
    until(
        "the stock peer holds the unproven chain",
        &mut [("held SDK", &mut held.tasks)],
        &held.client,
        |info| info.best_number == 1025,
    )
    .await;

    let (config, partial) = open(
        target_directory.path(),
        &input,
        &["--sync=full", &format!("--bootnodes={}", held.address())],
    );
    let store = Arc::clone(&partial.parts.backend);
    let closed = store.closed();
    let client = Arc::clone(&partial.parts.client);
    let authorities = partial.parts.link.shared_authority_set().clone();
    let mut consensus = partial.parts.consensus.clone();
    let (mut node, network, _, _) = Running::start(config, partial);
    let holding = store.holding().watch();
    holds(
        "the store refuses the next unproven block",
        &mut [("held SDK", &mut held.tasks), ("Shukuzo", &mut node)],
        async || {
            matches!(
                holding.borrow().as_ref(),
                Some(shukuzo_store::ImportHold::Limit(hold))
                    if hold.awaiting == shukuzo_store::Awaiting::Proof
            )
        },
    )
    .await;
    assert_eq!((client.info().best_number, client.info().finalized_number), (1024, 0));

    let first = aura(&genesis(), 1, vec![scheduled_change()]);
    let proof = justify(&first, &SEED, 0);
    let mut proving = sdk_node::<Litep2pNetworkBackend>(
        &input,
        proving_directory.path(),
        &["--sync=full"],
        Role::Full,
        false,
    );
    proving
        .imports
        .import_blocks(BlockOrigin::Own, incoming(&[(first.clone(), Some(proof.clone()))]));
    until(
        "the proving SDK finalizes the enactment",
        &mut [("proving SDK", &mut proving.tasks)],
        &proving.client,
        |info| info.finalized_hash == first.hash(),
    )
    .await;
    assert_eq!(proving.authorities.set_id(), 1);

    let tails = proven_chain(&first, 2, 1026, 0, &[]);
    let second = &tails[0].0;
    let third = &tails[1].0;
    proving.imports.import_blocks(BlockOrigin::Own, incoming(&tails));
    until(
        "the proving SDK announces a best beyond the held peer",
        &mut [("proving SDK", &mut proving.tasks)],
        &proving.client,
        |info| info.best_number == 1026,
    )
    .await;
    network.add_reserved_peer(proving.address()).unwrap();
    holds(
        "Shukuzo commits the proved first block with its justification",
        &mut [("proving SDK", &mut proving.tasks), ("Shukuzo", &mut node)],
        async || {
            client.info().finalized_hash == first.hash()
                && client.justifications(first.hash()).unwrap().is_some()
        },
    )
    .await;
    assert_eq!(
        (store.authority_set().set_id(), authorities.set_id()),
        (proving.authorities.set_id(), proving.authorities.set_id()),
        "store and SDK after the proved first successor enacted"
    );

    until(
        "Shukuzo imports the next set's blocks",
        &mut [("proving SDK", &mut proving.tasks), ("Shukuzo", &mut node)],
        &client,
        |info| info.best_number >= third.number,
    )
    .await;
    sc_consensus::JustificationImport::import_justification(
        &mut consensus,
        second.hash(),
        second.number,
        (GRANDPA_ENGINE_ID, justify(second, &SEED, 1)),
    )
    .await
    .unwrap();
    assert_eq!(client.info().finalized_hash, second.hash());
    drop((holding, network, consensus, authorities, client, store));
    node.stop().await;
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;

    let (config, partial) = open(target_directory.path(), &input, &["--sync=full"]);
    let client = Arc::clone(&partial.parts.client);
    let store = Arc::clone(&partial.parts.backend);
    let authorities = partial.parts.link.shared_authority_set().clone();
    let mut consensus = partial.parts.consensus.clone();
    assert_eq!(client.info().finalized_hash, second.hash());
    assert_eq!((store.authority_set().set_id(), authorities.set_id()), (1, 1));
    let (node, _, _, _) = Running::start(config, partial);
    sc_consensus::JustificationImport::import_justification(
        &mut consensus,
        third.hash(),
        third.number,
        (GRANDPA_ENGINE_ID, justify(third, &SEED, 1)),
    )
    .await
    .unwrap();
    assert_eq!(client.info().finalized_hash, third.hash());
    drop((consensus, authorities, client, store));
    node.stop().await;
    proving.stop().await;
    held.stop().await;
}
