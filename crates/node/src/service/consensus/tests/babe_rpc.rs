use std::sync::Arc;

use jsonrpsee::RpcModule;
use parity_scale_codec::Encode as _;
use sc_cli::SubstrateCli as _;
use sc_client_api::HeaderBackend as _;
use sc_consensus::{BlockImport as _, Verifier as _};
use serde_json::{Value, json};
use shukuzo_store::Store;
use shukuzo_test_support::{generated, history, runtime};
use shukuzo_test_utils::wait;
use sp_consensus_babe::{AllowedSlots, BabeConfiguration, BabeEpochConfiguration};
use sp_core::Pair as _;
use sp_core::crypto::{ByteArray as _, key_types};
use sp_keystore::Keystore as _;

use crate::service::consensus::ConsensusRequest;
use crate::service::tests::justify;
use crate::service::{Consensus, Service};

pub(crate) fn module(partial: &Service, store: &Arc<Store>) -> RpcModule<()> {
    let mut module = crate::rpc::keystore::babe::module(
        Arc::clone(&partial.parts.client),
        Arc::clone(store),
        partial.parts.keystore_container.keystore(),
        partial.parts.consensus.state(),
    );
    let _ = module.extensions_mut().insert(sc_rpc_api::DenyUnsafe::No);
    module
}

async fn constructions(consensus: &Consensus) -> (usize, bool) {
    tokio::time::timeout(wait::ANSWER, async {
        let (reply, result) = tokio::sync::oneshot::channel();
        consensus.requests.send(ConsensusRequest::Babe(reply)).await.unwrap();
        result.await.unwrap()
    })
    .await
    .unwrap()
}

pub(crate) async fn unchanged(module: &RpcModule<()>, consensus: &Consensus) -> Value {
    let before = constructions(consensus).await;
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
        constructions(consensus).await,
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
        ("AuraApi_slot_duration", 6000u64.encode()),
        (
            "AuraApi_authorities",
            vec![sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED).public()]
                .encode(),
        ),
        ("BabeApi_configuration", configuration.encode()),
        ("BabeApi_current_epoch_start", current.start_slot.encode()),
        ("BabeApi_current_epoch", current.encode()),
        ("BabeApi_next_epoch", next.encode()),
        ("GrandpaApi_current_set_id", 0u64.encode()),
        (
            "GrandpaApi_grandpa_authorities",
            vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public(), 1u64)]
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
    let cli = crate::cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        path.to_str().unwrap(),
        "--base-path",
        directory.path().to_str().unwrap(),
        "--no-prometheus",
        "--sync=warp",
    ])
    .unwrap();
    let crate::cli::Subcommand::Run(run) = &cli.command else {
        panic!("service command");
    };
    let config = cli.create_configuration(run, tokio::runtime::Handle::current()).unwrap();
    assert!(config.no_genesis());
    let open = || {
        let (chain, storage) =
            crate::service::chain(&config, &document, None, run.store_params.blocks_per_file)
                .unwrap();
        std::fs::create_dir_all(
            std::path::Path::new(&crate::service::store_directory(&config.data_path))
                .parent()
                .unwrap(),
        )
        .unwrap();
        let store = Store::open(
            &crate::service::store_directory(&config.data_path),
            chain,
            Vec::new(),
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: crate::tests::pools(),
                budgets: shukuzo_store::Budgets {
                    cache_bytes: crate::service::CACHE_BYTES,
                    open_files: crate::service::OPEN_FILES,
                },
            },
            None,
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let partial =
            crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
        (store, partial)
    };
    let (store, partial) = open();
    assert!(partial.parts.client.info().finalized_state.is_none());
    let engines = &partial.parts.consensus;
    let publication = engines.state();
    let selected = Arc::clone(&*publication.borrow());
    assert!(matches!(selected.as_ref(), crate::service::ConsensusMode::Aura));
    let rpc = module(&partial, &store);
    assert_eq!(unchanged(&rpc, engines).await["error"]["message"], json!("Method not found"));
    let before = constructions(engines).await;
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
    target.digest.push(sp_runtime::DigestItem::PreRuntime(
        sp_consensus_babe::BABE_ENGINE_ID,
        digest.encode(),
    ));
    target.digest.push(sp_runtime::DigestItem::Seal(
        sp_consensus_babe::BABE_ENGINE_ID,
        pair.sign(target.hash().as_ref()).encode(),
    ));
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justify(&target, 0),
        }])
        .unwrap();
    let pool = shukuzo_store::execution::Pool::new(&store, target.clone(), 1 << 20).unwrap();
    pool.insert(
        &shukuzo_store::execution::Response::whole(source.backend_storage(), source.root())
            .unwrap(),
    )
    .unwrap();
    let completed = Arc::new(pool.complete().unwrap());
    let received = Arc::downgrade(&completed);
    let receiving = engines.receiving(completed);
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
    assert_eq!(claims["secondary_vrf"], serde_json::json!((13u64..23).collect::<Vec<_>>()));

    assert!(
        !before.1 && constructions(engines).await.1,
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
