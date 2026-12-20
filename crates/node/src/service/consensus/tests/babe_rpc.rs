use core::num::NonZeroU32;
use std::sync::Arc;

use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_client_api::HeaderBackend as _;
use sc_consensus::{BlockImport as _, Verifier as _};
use sc_network_sync::strategy::warp::{EncodedProof, WarpSyncProvider as _};
use serde_json::{Value, json};
use shukuzo_store::Store;
use shukuzo_test_support::{generated, history, runtime};
use shukuzo_test_utils::wait;
use sp_consensus_babe::{AllowedSlots, BabeConfiguration, BabeEpochConfiguration};
use sp_core::Pair as _;
use sp_core::crypto::{ByteArray as _, key_types};
use sp_keystore::Keystore as _;

use crate::service::Service;
use crate::service::consensus::Consensus;

pub(crate) struct BabeRpc {
    module: RpcModule<()>,
    remote: crate::rpc::tests::RemoteFixture,
}

impl core::ops::Deref for BabeRpc {
    type Target = RpcModule<()>;

    fn deref(&self) -> &Self::Target {
        &self.module
    }
}

pub(crate) fn module(partial: &Service, store: &Arc<Store>) -> BabeRpc {
    let remote = crate::rpc::tests::RemoteFixture::with_parts(
        Arc::clone(store),
        Arc::clone(&partial.parts.client),
        Some(Arc::clone(&partial.parts.transaction_pool)),
        Some(partial.parts.keystore_container.keystore()),
        Some(partial.parts.consensus.state()),
        None,
        crate::boundary::UnsafeGate::Allow,
    );
    let mut module = RpcModule::new(());
    let control_permits = Arc::new(tokio::sync::Semaphore::new(2));
    crate::rpc::register_service_forwarders(
        &mut module,
        &["babe_epochAuthorship"],
        &remote.boundary,
        &control_permits,
    )
    .unwrap();
    let _ = module.extensions_mut().insert(sc_rpc_api::DenyUnsafe::No);
    BabeRpc { module, remote }
}

pub(crate) async fn unchanged(module: &BabeRpc, consensus: &Consensus) -> Value {
    module.remote.sync_consensus(matches!(
        consensus.state().borrow().as_ref(),
        crate::service::consensus::ConsensusMode::Babe(_)
    ));
    let before = crate::service::engines::tests::constructions(&consensus.engines);
    let request =
        json!({"jsonrpc":"2.0","id":1,"method":"babe_epochAuthorship","params":[]}).to_string();
    let mut answers = Vec::new();
    for _ in 0..3 {
        let (answer, _) = tokio::time::timeout(wait::ANSWER, module.raw_json_request(&request, 1))
            .await
            .unwrap()
            .unwrap();
        answers.push(serde_json::from_str::<Value>(&answer).unwrap());
    }
    assert_eq!(
        crate::service::engines::tests::constructions(&consensus.engines),
        before,
        "RPC requests construct no consensus engine"
    );
    assert!(answers.windows(2).all(|pair| pair[0] == pair[1]));
    answers.remove(0)
}

fn code(current: &sp_consensus_babe::Epoch) -> Vec<u8> {
    let configuration = BabeConfiguration {
        slot_duration: 6000,
        epoch_length: current.duration,
        c: current.config.c,
        authorities: current.authorities.clone(),
        randomness: current.randomness,
        allowed_slots: current.config.allowed_slots,
    };
    let next = sp_consensus_babe::Epoch {
        epoch_index: current.epoch_index + 1,
        start_slot: (u64::from(current.start_slot) + current.duration).into(),
        ..current.clone()
    };
    runtime::module(&[
        (
            "Core_version",
            runtime::version(
                "received",
                2,
                1,
                &[
                    ("Core", 5),
                    ("Metadata", 1),
                    ("BabeApi", 2),
                    ("GrandpaApi", 3),
                    ("AuraApi", 1),
                    ("BlockBuilder", 6),
                ],
            )
            .encode(),
        ),
        ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ("Core_execute_block", Vec::new()),
        ("BlockBuilder_check_inherents", sp_inherents::CheckInherentsResult::new().encode()),
        ("AuraApi_slot_duration", 6000_u64.encode()),
        (
            "AuraApi_authorities",
            vec![sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED).public()]
                .encode(),
        ),
        ("BabeApi_configuration", configuration.encode()),
        ("BabeApi_current_epoch_start", current.start_slot.encode()),
        ("BabeApi_current_epoch", current.encode()),
        ("BabeApi_next_epoch", next.encode()),
        ("GrandpaApi_current_set_id", 0_u64.encode()),
        (
            "GrandpaApi_grandpa_authorities",
            vec![(
                sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public(),
                1_u64,
            )]
            .encode(),
        ),
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_authorship_uses_received_state_without_constructing_consensus() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let path = directory.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let (_, config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
            "--sync=warp",
        ],
    );
    assert!(config.no_genesis());
    let open = || {
        let (chain, storage) = crate::service::chain(
            &config,
            shukuzo_store::chain::input::Input::parse(&document).unwrap(),
            None,
            None,
            None,
        )
        .unwrap();
        std::fs::create_dir_all(
            std::path::Path::new(&crate::service::store_directory(&config.data_path))
                .parent()
                .unwrap(),
        )
        .unwrap();
        let store = shukuzo_store::testing::open(
            &crate::service::store_directory(&config.data_path),
            chain,
            Some(shukuzo_store::pruning::Pruning { states: NonZeroU32::new(32), blocks: None }),
            shukuzo_store::sync::testing::observed,
        );
        let partial = crate::service::new_partial(&config, Arc::clone(&store), storage).unwrap();
        (store, partial)
    };
    let (store, partial) = open();
    assert!(partial.parts.client.info().finalized_state.is_none());
    let engines = &partial.parts.consensus;
    let publication = engines.state();
    let selected = Arc::clone(&*publication.borrow());
    assert!(matches!(selected.as_ref(), crate::service::consensus::ConsensusMode::Aura));
    let rpc = module(&partial, &store);
    assert_eq!(unchanged(&rpc, engines).await["error"]["message"], json!("Method not found"));
    let before = crate::service::engines::tests::constructions(&engines.engines);
    let genesis = store.chain().genesis().clone();
    let mut current = generated::epoch(1, 13);
    current.config = BabeEpochConfiguration {
        c: (0, 1),
        allowed_slots: AllowedSlots::PrimaryAndSecondaryVRFSlots,
    };
    let code = code(&current);
    let mut source = sp_state_machine::new_in_mem::<sp_runtime::traits::BlakeTwo256>();
    source.insert(
        [(None, vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(code.clone()))])],
        sp_storage::StateVersion::V1,
    );
    let mut target = history::child(&genesis, *source.root());
    let keys: sp_keystore::KeystorePtr = Arc::new(sp_keystore::testing::MemoryKeystore::new());
    let pair = sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED);
    keys.insert(
        key_types::BABE,
        &format!("0x{}", hex::encode(generated::SEED)),
        &pair.public().to_raw_vec(),
    )
    .unwrap();
    let (digest, _) = sc_consensus_babe::authorship::claim_slot_using_keys(
        current.start_slot,
        &current.clone().into(),
        &keys,
        &[(pair.public(), 0)],
    )
    .unwrap();
    target.digest.logs[0] =
        sp_runtime::DigestItem::PreRuntime(sp_consensus_babe::BABE_ENGINE_ID, digest.encode());
    target.digest.push(sp_runtime::DigestItem::Seal(
        sp_consensus_babe::BABE_ENGINE_ID,
        pair.sign(target.hash().as_ref()).encode(),
    ));
    let fragments = [shukuzo_store::finality::WarpSyncFragment {
        header: target.clone(),
        justification: crate::service::tests::justify(&target, 0),
    }];
    let set = partial.parts.link.shared_authority_set();
    #[expect(
        clippy::disallowed_methods,
        reason = "the warp provider times its proof from this start"
    )]
    let started = std::time::Instant::now();
    let _ = crate::service::proof::WarpProvider::new(Arc::clone(&store), set.clone(), started)
        .verify(
            &EncodedProof((fragments.as_slice(), true).encode()),
            0,
            store.chain().extension().hard_forks()[0].authorities.clone(),
        )
        .unwrap();
    let pool = shukuzo_store::execution::Pool::try_new(&store, target.clone(), 1 << 20).unwrap();
    pool.insert(
        &shukuzo_store::execution::Response::whole(source.backend_storage(), source.root())
            .unwrap(),
    )
    .unwrap();
    let completed = Arc::new(pool.complete().unwrap());
    let received = Arc::downgrade(&completed);
    let receiving = engines.receiving(shukuzo_store::prepare::Target::Received(completed));
    let mut block = sc_consensus::BlockImportParams::new(
        sp_consensus::BlockOrigin::NetworkInitialSync,
        target.clone(),
    );
    block.body = Some(Vec::new());
    block.state_action = sc_consensus::StateAction::ApplyChanges(
        sc_consensus::StorageChanges::Import(sc_consensus::ImportedState {
            block: target.hash(),
            state: sp_state_machine::KeyValueStates(vec![sp_state_machine::KeyValueStorageLevel {
                state_root: Vec::new(),
                parent_storage_keys: Vec::new(),
                key_values: vec![(sp_storage::well_known_keys::CODE.to_vec(), code)],
            }]),
        }),
    );
    let verified =
        tokio::time::timeout(wait::ANSWER, receiving.verify(block)).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&selected, &*publication.borrow()));
    assert!(matches!(
        tokio::time::timeout(wait::ANSWER, receiving.import_block(verified))
            .await
            .unwrap()
            .unwrap(),
        sc_consensus::ImportResult::Imported(_)
    ));
    drop(receiving);
    assert_eq!(received.strong_count(), 0);
    assert!(!Arc::ptr_eq(&selected, &*publication.borrow()));
    assert_eq!(partial.parts.client.info().best_hash, target.hash());
    partial
        .parts
        .keystore_container
        .keystore()
        .insert(
            key_types::BABE,
            &format!("0x{}", hex::encode(generated::SEED)),
            &sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED).public().to_raw_vec(),
        )
        .unwrap();
    let imported = unchanged(&rpc, engines).await;
    let claims = imported["result"].as_object().unwrap().values().next().unwrap();
    assert_eq!(claims["secondary_vrf"], serde_json::json!((13_u64..23).collect::<Vec<_>>()));

    assert!(
        !before.1 && crate::service::engines::tests::constructions(&engines.engines).1,
        "the state import constructs its consensus engine"
    );
    drop(rpc);
    shutdown(store, partial).await;
    let (store, partial) = open();
    assert_eq!(partial.parts.client.info().best_hash, target.hash());
    let rpc = module(&partial, &store);
    assert_eq!(unchanged(&rpc, &partial.parts.consensus).await, imported);
    drop(rpc);
    shutdown(store, partial).await;
}

async fn shutdown(store: Arc<Store>, partial: Service) {
    let closed = store.closed();
    drop(store);
    drop(partial.parts);
    shukuzo_test_support::service::shutdown(partial.task_manager).await;
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
}
