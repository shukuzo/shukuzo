mod forks;

use core::time::Duration;
use std::path::Path;
use std::sync::Arc;

use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_client_api::{Finalizer as _, HeaderBackend as _};
use sc_consensus::{BlockImport as _, BlockImportParams, LongestChain, Verifier as _};
use sc_rpc_api::DenyUnsafe;
use sc_service::config::KeystoreConfig;
use sc_service::{KeystoreContainer, TaskManager};
use sc_transaction_pool_api::OffchainTransactionPoolFactory;
use serde_json::{Value, json};
use shukuzo_core::block::{Block, Header};
use shukuzo_node::service::consensus::ConsensusMode;
use shukuzo_test_support::{generated, history, runtime, spec};
use sp_consensus::BlockOrigin;
use sp_consensus_babe::digests::NextEpochDescriptor;
use sp_consensus_babe::{AllowedSlots, BabeConfiguration, ConsensusLog};
use sp_core::Pair as _;
use sp_core::crypto::{ByteArray as _, key_types};
use sp_runtime::DigestItem;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;

use crate::node;
use crate::rpc::Node;

const ANSWER: Duration = Duration::from_secs(5);

fn claim(configuration: &BabeConfiguration) -> sp_consensus_babe::digests::PreDigest {
    let pair = sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED);
    let keys: sp_keystore::KeystorePtr = Arc::new(sp_keystore::testing::MemoryKeystore::new());
    keys.insert(
        key_types::BABE,
        &format!("0x{}", hex::encode(generated::SEED)),
        &pair.public().to_raw_vec(),
    )
    .unwrap();
    let epoch = sc_consensus_babe::Epoch::genesis(configuration, 3.into());
    (3_u64..13)
        .find_map(|slot| {
            sc_consensus_babe::authorship::claim_slot_using_keys(
                slot.into(),
                &epoch,
                &keys,
                &[(pair.public(), 0)],
            )
            .map(|(digest, _)| digest)
        })
        .unwrap()
}

fn document(slots: AllowedSlots) -> (Header, Vec<u8>, BabeConfiguration) {
    let configuration = BabeConfiguration {
        slot_duration: 6000,
        epoch_length: 10,
        c: if slots == AllowedSlots::PrimarySlots { (1, 2) } else { (0, 1) },
        authorities: vec![(
            sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED).public(),
            1,
        )],
        randomness: [0; 32],
        allowed_slots: slots,
    };
    let start = u64::from(claim(&configuration).slot());
    let top = vec![(sp_storage::well_known_keys::CODE.to_vec(), code(&configuration, start))];
    let genesis = history::header(
        0,
        sp_core::H256::zero(),
        BlakeTwo256::trie_root(top.clone(), StateVersion::V1),
    );
    let mut fork = spec::fork(0, (genesis.hash(), 0));
    fork.authorities =
        vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public().into(), 1)];
    let document = serde_json::to_vec(&spec::document("babe", top, &[fork])).unwrap();
    (genesis, document, configuration)
}

fn code(configuration: &BabeConfiguration, start: u64) -> Vec<u8> {
    let epoch = |index: u64, first: u64| sp_consensus_babe::Epoch {
        epoch_index: index,
        start_slot: first.into(),
        duration: configuration.epoch_length,
        authorities: configuration.authorities.clone(),
        randomness: configuration.randomness,
        config: sp_consensus_babe::BabeEpochConfiguration {
            c: configuration.c,
            allowed_slots: configuration.allowed_slots,
        },
    };
    runtime::module(&[
        (
            "Core_version",
            runtime::version(
                "babe",
                1,
                1,
                &[
                    ("Core", 5),
                    ("Metadata", 1),
                    ("BlockBuilder", 6),
                    ("AuraApi", 1),
                    ("BabeApi", 2),
                ],
            )
            .encode(),
        ),
        ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ("Core_execute_block", Vec::new()),
        ("BlockBuilder_check_inherents", sp_inherents::CheckInherentsResult::new().encode()),
        ("AuraApi_slot_duration", 6000_u64.encode()),
        ("BabeApi_configuration", configuration.encode()),
        ("BabeApi_current_epoch_start", start.encode()),
        ("BabeApi_current_epoch", epoch(0, start).encode()),
        ("BabeApi_next_epoch", epoch(1, start + configuration.epoch_length).encode()),
    ])
}

fn keystore(path: &Path) -> KeystoreConfig {
    KeystoreConfig::Path { path: path.join("keystore"), password: None }
}

struct Started {
    node: Node,
    genesis: Header,
    configuration: BabeConfiguration,
}

impl Started {
    fn start(path: &Path, slots: AllowedSlots, policy: &str) -> Self {
        let (header, document, configuration) = document(slots);
        let (mut config, command) =
            node::configuration(&document, path, &["--sync=full", policy], 32);
        config.keystore = keystore(path);
        let node = crate::rpc::configured(config, command, &document);
        Self { node, genesis: header, configuration }
    }

    async fn select(&self) -> Header {
        let pair = sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED);
        let digest = claim(&self.configuration);
        let mut header = history::child(&self.genesis, self.genesis.state_root);
        header.digest.logs[0] =
            DigestItem::PreRuntime(sp_consensus_babe::BABE_ENGINE_ID, digest.encode());
        header.digest.push(DigestItem::Consensus(
            sp_consensus_babe::BABE_ENGINE_ID,
            ConsensusLog::NextEpochData(NextEpochDescriptor {
                authorities: self.configuration.authorities.clone(),
                randomness: [0; 32],
            })
            .encode(),
        ));
        header.digest.push(DigestItem::Seal(
            sp_consensus_babe::BABE_ENGINE_ID,
            pair.sign(header.hash().as_ref()).encode(),
        ));
        let mut block = BlockImportParams::new(BlockOrigin::NetworkBroadcast, header.clone());
        block.body = Some(Vec::new());
        let consensus = self.node.consensus.clone();
        let verified =
            tokio::time::timeout(ANSWER, consensus.verify(block)).await.unwrap().unwrap();
        let imported =
            tokio::time::timeout(ANSWER, consensus.import_block(verified)).await.unwrap().unwrap();
        assert!(matches!(imported, sc_consensus::ImportResult::Imported(_)));
        assert_eq!(self.node.client.info().best_hash, header.hash());
        assert!(matches!(self.node.consensus.state().borrow().as_ref(), ConsensusMode::Babe(_)));
        header
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.node.call(method, params).await
    }

    async fn shutdown(self) {
        self.node.shutdown().await;
    }
}

struct Sdk {
    module: RpcModule<()>,
    tasks: TaskManager,
    queue: sc_consensus::BasicQueue<Block>,
}

impl Sdk {
    fn start(started: &Started, keys: sp_keystore::KeystorePtr, policy: DenyUnsafe) -> Self {
        let publication = started.node.consensus.state();
        let selected = Arc::clone(&*publication.borrow());
        let ConsensusMode::Babe(link) = selected.as_ref() else {
            panic!("BABE must be selected before constructing its SDK handler");
        };
        let link = link.clone();
        let duration = link.config().slot_duration();
        let (block_import, _) = sc_consensus_babe::block_import(
            link.config().clone(),
            Arc::clone(&started.node.client),
            Arc::clone(&started.node.client),
        )
        .unwrap();
        let tasks = TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (queue, handle) = sc_consensus_babe::import_queue(sc_consensus_babe::ImportQueueParams {
            link,
            block_import,
            justification_import: None,
            client: Arc::clone(&started.node.client),
            select_chain: LongestChain::new(Arc::clone(&started.node.store)),
            create_inherent_data_providers: move |_, ()| {
                core::future::ready(Ok((sp_consensus_babe::inherents::InherentDataProvider::from_timestamp_and_slot_duration(0.into(), duration),)))
            },
            spawner: &tasks.spawn_essential_handle(),
            registry: None,
            telemetry: None,
            offchain_tx_pool_factory: OffchainTransactionPoolFactory::new(Arc::clone(&started.node.pool)),
        }).unwrap();
        let mut module =
            sc_consensus_babe_rpc::BabeApiServer::into_rpc(sc_consensus_babe_rpc::Babe::new(
                Arc::clone(&started.node.client),
                handle,
                keys,
                LongestChain::new(Arc::clone(&started.node.store)),
            ))
            .remove_context();
        let _ = module.extensions_mut().insert(policy);
        Self { module, tasks, queue }
    }

    async fn answer(&self, params: Value) -> Value {
        let request =
            json!({"jsonrpc":"2.0", "id":1, "method":"babe_epochAuthorship", "params":params})
                .to_string();
        let (answer, _) = tokio::time::timeout(ANSWER, self.module.raw_json_request(&request, 1))
            .await
            .unwrap()
            .unwrap();
        serde_json::from_str(&answer).unwrap()
    }

    async fn shutdown(self) {
        drop((self.module, self.queue));
        shukuzo_test_support::service::shutdown(self.tasks).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_authorship_matches_sdk_for_imported_epochs_and_local_keys() {
    for slots in [
        AllowedSlots::PrimarySlots,
        AllowedSlots::PrimaryAndSecondaryPlainSlots,
        AllowedSlots::PrimaryAndSecondaryVRFSlots,
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let started = Started::start(directory.path(), slots, "--rpc-methods=unsafe");
        let _ = started.select().await;
        let expected = KeystoreContainer::new(&KeystoreConfig::Path {
            path: directory.path().join("sdk-keys"),
            password: None,
        })
        .unwrap();
        let sdk = Sdk::start(&started, expected.keystore(), DenyUnsafe::No);
        for seed in [None, Some([5; 32]), Some(generated::SEED)] {
            if let Some(seed) = seed {
                let pair = sp_consensus_babe::AuthorityPair::from_seed(&seed);
                let uri = format!("0x{}", hex::encode(seed));
                let public = pair.public().to_raw_vec();
                expected.keystore().insert(key_types::BABE, &uri, &public).unwrap();
                let inserted = started
                    .call(
                        "author_insertKey",
                        json!(["babe", uri, format!("0x{}", hex::encode(&public))]),
                    )
                    .await;
                assert!(inserted.get("error").is_none(), "{inserted}");
            }
            for params in [json!([]), json!({})] {
                let expected = sdk.answer(params.clone()).await;
                let actual = started.call("babe_epochAuthorship", params).await;
                assert_eq!(actual, expected);
                assert!(actual.get("error").is_none(), "{actual}");
                assert_eq!(
                    actual["result"].as_object().unwrap().len(),
                    usize::from(seed == Some(generated::SEED))
                );
            }
        }
        sdk.shutdown().await;
        started.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_authorship_uses_copied_keys_after_restart_without_another_block() {
    let directory = shukuzo_test_utils::directory::scratch();
    let slots = AllowedSlots::PrimaryAndSecondaryVRFSlots;
    let pair = sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED);
    let keys = KeystoreContainer::new(&keystore(directory.path())).unwrap();
    keys.keystore()
        .insert(
            key_types::AURA,
            &format!("0x{}", hex::encode(generated::SEED)),
            &pair.public().to_raw_vec(),
        )
        .unwrap();
    drop(keys);
    let started = Started::start(directory.path(), slots, "--rpc-methods=unsafe");
    let header = started.select().await;
    let before = started.call("babe_epochAuthorship", json!([])).await;
    let authority = serde_json::to_value(pair.public()).unwrap();
    assert_eq!(
        before["result"][authority.as_str().unwrap()]["secondary_vrf"],
        json!((3_u64..13).collect::<Vec<_>>()),
        "{before}"
    );
    started.node.client.finalize_block(header.hash(), None, true).unwrap();
    started.shutdown().await;
    let restarted = Started::start(directory.path(), slots, "--rpc-methods=unsafe");
    assert_eq!(restarted.node.client.info().best_hash, header.hash());
    assert!(matches!(restarted.node.consensus.state().borrow().as_ref(), ConsensusMode::Babe(_)));
    let keys = KeystoreContainer::new(&KeystoreConfig::Path {
        path: directory.path().join("sdk-keys"),
        password: None,
    })
    .unwrap();
    keys.keystore()
        .insert(
            key_types::BABE,
            &format!("0x{}", hex::encode(generated::SEED)),
            &pair.public().to_raw_vec(),
        )
        .unwrap();
    let sdk = Sdk::start(&restarted, keys.keystore(), DenyUnsafe::No);
    let actual = restarted.call("babe_epochAuthorship", json!([])).await;
    assert_eq!(actual, sdk.answer(json!([])).await);
    assert_eq!(actual, before);
    sdk.shutdown().await;
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_authorship_preserves_sdk_policy_in_babe_mode() {
    for (policy, flag) in
        [(DenyUnsafe::Yes, "--rpc-methods=safe"), (DenyUnsafe::No, "--rpc-methods=unsafe")]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let started =
            Started::start(directory.path(), AllowedSlots::PrimaryAndSecondaryPlainSlots, flag);
        let _ = started.select().await;
        let keys: sp_keystore::KeystorePtr = Arc::new(sp_keystore::testing::MemoryKeystore::new());
        let mut sdk = Sdk::start(&started, keys, policy);
        for params in [json!([]), json!({}), json!([1])] {
            let actual = started.call("babe_epochAuthorship", params.clone()).await;
            assert_eq!(actual, sdk.answer(params.clone()).await, "{flag}");
            if matches!(policy, DenyUnsafe::No) {
                let _ = sdk.module.extensions_mut().insert(DenyUnsafe::No);
                let request = json!({
                    "jsonrpc": "2.0", "id": 1, "method": "babe_epochAuthorship", "params": params,
                })
                .to_string();
                let (local, _) = started.node.rpc.handlers().rpc_query(&request).await.unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&local).unwrap(),
                    sdk.answer(params).await
                );
                let _ = sdk.module.extensions_mut().insert(policy);
            }
        }
        let methods = started.call("rpc_methods", json!([])).await;
        assert!(
            methods["result"]["methods"]
                .as_array()
                .unwrap()
                .iter()
                .any(|method| method == "babe_epochAuthorship"),
            "{methods}"
        );
        sdk.shutdown().await;
        started.shutdown().await;
    }
}
