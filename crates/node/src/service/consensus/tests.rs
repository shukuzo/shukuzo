use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use futures::FutureExt as _;
use parity_scale_codec::Encode as _;
use sc_client_api::{AuxStore as _, HeaderBackend as _};
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult,
    JustificationImport as _, StateAction,
};
use shukuzo_store::End;
use shukuzo_store::finality::record;
use shukuzo_test_support::{generated, history, spec};
use shukuzo_test_utils::wait;
use sp_consensus_babe::digests::{PreDigest, SecondaryPlainPreDigest};
use sp_core::Pair as _;

use crate::service::consensus::{ConsensusMode, Shutdown};
use crate::service::tests;

mod babe_rpc;

/// The store over `document` at `config`'s data path and the partial service over it.
fn opened(
    config: &sc_service::Configuration,
    document: &[u8],
    pruning: Option<shukuzo_store::pruning::Pruning>,
) -> (Arc<shukuzo_store::Store>, crate::service::Service) {
    let (chain, storage) = crate::service::chain(
        config,
        shukuzo_store::chain::input::Input::read(document).unwrap(),
        None,
        None,
        None,
    )
    .unwrap();
    std::fs::create_dir_all(
        std::path::Path::new(&crate::service::store_directory(&config.data_path)).parent().unwrap(),
    )
    .unwrap();
    let store = shukuzo_store::testing::open(
        &crate::service::store_directory(&config.data_path),
        chain,
        pruning,
        shukuzo_store::sync::testing::observed,
    );
    let service = crate::service::new_partial(config, Arc::clone(&store), storage).unwrap();
    (store, service)
}

/// Stops `service` and waits for its database, which `store` shares, to close.
async fn close(store: Arc<shukuzo_store::Store>, service: crate::service::Service) {
    let closed = store.closed();
    drop(store);
    let crate::service::Service { task_manager, parts } = service;
    drop(parts);
    shukuzo_test_support::service::shutdown(task_manager).await;
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aura_checks_the_post_quantum_seal_selected_by_the_parent() {
    let scheme = subtensor_pq_consensus::ConsensusSchemeId::MlDsa44;
    let public = scheme.public_from_seed(&generated::SEED).unwrap();
    let key = subtensor_pq_consensus::PqAuthorityId::new(scheme, public).unwrap();
    let code = generated::post_quantum_aura(key.encode());
    let genesis = generated::genesis_holding(&code);
    let document = generated::document_holding(&code, &[(genesis.hash(), 0)]);
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, mut config) = crate::tests::configured(
        &document,
        &["--base-path", directory.path().to_str().unwrap(), "--no-prometheus"],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let (store, service) = opened(&config, &document, None);
    let header = history::child(&genesis, genesis.state_root);
    let mut seal = scheme.encode();
    seal.extend(
        scheme
            .sign(
                &generated::SEED,
                header.hash().as_ref(),
                subtensor_pq_consensus::AURA_CONTEXT,
                None,
            )
            .unwrap(),
    );
    for accepted in [true, false] {
        let mut sealed = header.clone();
        sealed
            .digest
            .push(sp_runtime::DigestItem::Seal(sp_consensus_aura::AURA_ENGINE_ID, seal.clone()));
        let block = BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, sealed);
        let answer = sc_consensus::Verifier::verify(&service.parts.consensus, block).await;
        assert_eq!(answer.is_ok(), accepted, "{:?}", answer.err());
        seal[1] ^= 1;
    }
    close(store, service).await;
}

/// A block whose justification votes for a block by another number is imported without it, and the
/// set change it enacts waits for a justification that does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_justification_votes_for_blocks_by_their_numbers() {
    let directory = shukuzo_test_utils::directory::scratch();
    let genesis = generated::genesis();
    let mut header = history::child(&genesis, genesis.state_root);
    header.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
            sp_consensus_grandpa::ScheduledChange {
                next_authorities: vec![(tests::authority(1).public().into(), 1)],
                delay: 0,
            },
        )
        .encode_for_digest(),
    ));
    let document = generated::document(&[(genesis.hash(), 0)]);
    let (_, mut config) = crate::tests::configured(
        &document,
        &["--base-path", directory.path().to_str().unwrap(), "--no-prometheus"],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let (store, service) = opened(&config, &document, None);
    let proof = |number| {
        let proof = tests::justify_with_child(&header, 0, number);
        (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.encode())
    };
    let mut importing = service.parts.consensus.clone();
    let mut block =
        BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header.clone());
    block.body = Some(Vec::new());
    block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
    block.justifications = Some(proof(3).into());
    let imported = importing.import_block(block).await.unwrap();
    let ImportResult::Imported(aux) = imported else { panic!("{imported:?}") };
    assert!(aux.needs_justification && aux.bad_justification, "{aux:?}");
    for (number, finalized) in [(3, 0), (2, 1)] {
        let justified =
            importing.import_justification(header.hash(), header.number, proof(number)).await;
        assert_eq!(justified.is_ok(), finalized == 1, "{justified:?}");
        assert_eq!(service.parts.client.info().finalized_number, finalized);
    }
    drop(importing);
    close(store, service).await;
}

/// A hard fork held behind the enactment its parent signals holds the next block's import until
/// the justification enacting that change, which crosses the fork: the run ends with the held
/// import and every later import refused and finality where the justification left it, and the
/// next start records the fork's finality and declared set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_justification_releases_a_held_crossing_that_ends_the_run() {
    let directory = shukuzo_test_utils::directory::scratch();
    let genesis = generated::genesis();
    let next = || vec![(tests::authority(1).public().into(), 1)];
    let mut first = history::child(&genesis, genesis.state_root);
    first.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
            sp_consensus_grandpa::ScheduledChange { next_authorities: next(), delay: 0 },
        )
        .encode_for_digest(),
    ));
    let second = history::child(&first, first.state_root);
    let third = history::child(&second, second.state_root);
    let mut origin = spec::fork(0, (genesis.hash(), 0));
    origin.authorities = vec![(tests::authority(0).public().into(), 1)];
    let mut declared = spec::fork(7, (second.hash(), 2));
    declared.authorities = next();
    let document = serde_json::to_vec(&spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
        &[origin, declared],
    ))
    .unwrap();
    let path = directory.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let (_, mut config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
        ],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let incoming = |header| {
        let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header);
        block.body = Some(Vec::new());
        block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
        block
    };
    let (store, service) = opened(&config, &document, None);
    let importing = &service.parts.consensus;
    let mut justifying = importing.clone();
    for header in [&first, &second] {
        let imported = importing.import_block(incoming(header.clone())).await.unwrap();
        assert!(matches!(imported, ImportResult::Imported(_)), "{imported:?}");
    }
    let mut held = importing.import_block(incoming(third.clone()));
    assert!(held.as_mut().now_or_never().is_none(), "the held fork holds the next import");
    assert!(store.ended().is_none());

    let proof = (sp_consensus_grandpa::GRANDPA_ENGINE_ID, tests::justify(&first, 0).encode());
    justifying.import_justification(first.hash(), first.number, proof).await.unwrap();
    assert!(matches!(store.ended(), Some(End::Crossed { set: 7, block: 2 })));
    let refused = wait::completed("the justification releases the held import", held).await;
    assert!(matches!(refused, Err(sp_consensus::Error::ClientImport(_))), "{refused:?}");
    let before = shukuzo_store::sync::testing::counts(&store).root_updates;
    let refused = importing.import_block(incoming(third.clone())).await;
    assert!(matches!(refused, Err(sp_consensus::Error::ClientImport(_))), "{refused:?}");
    let proof = (sp_consensus_grandpa::GRANDPA_ENGINE_ID, tests::justify(&second, 1).encode());
    let refused = justifying.import_justification(second.hash(), second.number, proof).await;
    assert!(matches!(refused, Err(sp_consensus::Error::ClientImport(_))), "{refused:?}");
    assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates - before, 0);
    assert!(service.parts.client.header(third.hash()).unwrap().is_none());
    assert_eq!(service.parts.client.info().finalized_hash, first.hash());
    let bytes = service.parts.client.get_aux(record::GRANDPA_AUTHORITY_SET).unwrap().unwrap();
    assert_eq!(record::grandpa_set(&bytes).unwrap(), (1, next()));
    drop(justifying);
    close(store, service).await;

    let (store, service) = opened(&config, &document, None);
    assert!(store.ended().is_none(), "a crossing at the start ends nothing");
    assert_eq!(service.parts.client.info().finalized_hash, second.hash());
    let bytes = service.parts.client.get_aux(record::GRANDPA_AUTHORITY_SET).unwrap().unwrap();
    assert_eq!(record::grandpa_set(&bytes).unwrap(), (7, next()));
    close(store, service).await;
}

#[tokio::test]
async fn the_importer_keeps_the_pin_worker_until_it_drops() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let (_, mut config) = crate::tests::configured(
        &document,
        &["--base-path", directory.path().to_str().unwrap(), "--no-prometheus"],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let (_store, service) = opened(&config, &document, None);
    let importer = service.parts.consensus;
    let worker = importer.pinning.lock().first().unwrap().downgrade().unwrap();
    shukuzo_test_support::service::shutdown(service.task_manager).await;
    assert!(worker.upgrade().unwrap().now_or_never().is_none());
    drop(importer);
    assert!(worker.upgrade().is_none());
}

struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// The stop acknowledgement follows destruction of the SDK future, while its network is live.
#[tokio::test]
async fn voter_stop_drops_the_future_before_acknowledging() {
    let manager = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Dropped(Arc::clone(&dropped));
    let (began, started) = tokio::sync::oneshot::channel();
    let voter = async move {
        let _held = held;
        began.send(()).unwrap();
        core::future::pending::<()>().await;
    };
    let (syncing, mut stopping) = tokio::sync::watch::channel(());
    let handoff = crate::prepared::Handoff::default();
    let proposal = handoff.lock().await;
    let (mut stopped_trigger, running) = tokio::sync::oneshot::channel::<()>();
    let trigger = crate::service::authoring::Trigger {
        run: async move { running.await.unwrap() }.boxed(),
        handoff: Arc::clone(&handoff),
    };
    let stop = crate::service::consensus::spawn_voter(
        &manager.spawn_essential_handle(),
        Some(trigger),
        voter.boxed(),
        syncing,
    );
    wait::completed("the voter starts", started).await.unwrap();
    let mut stopped = stop(manager);
    wait::completed("the trigger drops before the proposal drains", stopped_trigger.closed()).await;
    assert!(!dropped.load(Ordering::SeqCst));
    assert!(!stopping.has_changed().unwrap());
    drop(proposal);
    wait::completed("sync stops after the voter", stopping.changed()).await.unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    assert!(stopped.as_mut().now_or_never().is_none());
    drop(stopping);
    let registry = wait::completed("the voter acknowledges its stop", stopped).await.unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    let _ = crate::cli::stop::wait(
        async { Ok(registry) },
        None,
        crate::cli::stop::tests::deadline(),
        &mut None,
    )
    .await
    .unwrap();
}

/// The voter sends its stop request in its final poll, after the request receiver was polled.
/// Its normal completion still acknowledges that request without a closed-channel error.
#[tokio::test]
async fn voter_completion_acknowledges_a_concurrent_stop() {
    let manager = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let (finish, finishing) =
        tokio::sync::oneshot::channel::<(Shutdown, sc_service::TaskManager)>();
    let (wait, waiting) = tokio::sync::oneshot::channel();
    let voter = async move {
        let (stop, manager) =
            wait::completed("the voter receives its stop request", finishing).await.unwrap();
        assert!(wait.send(stop(manager)).is_ok());
    };
    let stop = crate::service::consensus::spawn_voter(
        &manager.spawn_essential_handle(),
        None,
        voter.boxed(),
        tokio::sync::watch::Sender::new(()),
    );
    assert!(finish.send((stop, manager)).is_ok());
    let acknowledgement =
        wait::completed("the voter produces its stop acknowledgement", waiting).await.unwrap();
    let registry = wait::completed("the completed voter acknowledges its stop", acknowledgement)
        .await
        .expect("a completed voter acknowledges the concurrent stop");
    let _ = crate::cli::stop::wait(
        async { Ok(registry) },
        None,
        crate::cli::stop::tests::deadline(),
        &mut None,
    )
    .await
    .unwrap();
}

struct ManagerDropped(Arc<AtomicBool>, Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for ManagerDropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        if let Some(ended) = self.1.take() {
            let _sent = ended.send(());
        }
    }
}

struct VoterDropped(Arc<AtomicBool>, Option<tokio::sync::oneshot::Sender<bool>>);

impl Drop for VoterDropped {
    fn drop(&mut self) {
        if let Some(ended) = self.1.take() {
            let _sent = ended.send(!self.0.load(Ordering::SeqCst));
        }
    }
}

/// A second signal may drop the wait while a voter poll is still running. Its shutdown request
/// owns the manager already, so the network cannot be cancelled before that poll and voter end.
#[tokio::test]
async fn voter_owns_the_manager_when_the_stop_wait_is_dropped() {
    let mut manager =
        sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let dropped = Arc::new(AtomicBool::new(false));
    let (manager_ended, manager_stopped) = tokio::sync::oneshot::channel();
    manager.keep_alive(ManagerDropped(Arc::clone(&dropped), Some(manager_ended)));
    let (voter_ended, voter_stopped) = tokio::sync::oneshot::channel();
    let held = VoterDropped(Arc::clone(&dropped), Some(voter_ended));
    let (began, started) = tokio::sync::oneshot::channel();
    let (release, ending) = mpsc::sync_channel(0);
    let voter = async move {
        let _held = held;
        began.send(()).unwrap();
        wait::receive("the voter is released from its poll", &ending).unwrap();
        core::future::pending::<()>().await;
    };
    let stop = crate::service::consensus::spawn_voter(
        &manager.spawn_essential_handle(),
        None,
        voter.boxed(),
        tokio::sync::watch::Sender::new(()),
    );
    wait::completed("the voter starts", started).await.unwrap();
    drop(stop(manager));
    let dropped_before_release = dropped.load(Ordering::SeqCst);
    release.send(()).unwrap();
    assert!(
        wait::completed("the voter drops its captures", voter_stopped).await.unwrap(),
        "the voter drops while its manager is alive"
    );
    wait::completed("the task manager drops its captures", manager_stopped).await.unwrap();
    assert!(!dropped_before_release, "dropping the wait keeps the shutdown request alive");
}

/// A caller dropping the optional shutdown wait leaves GRANDPA running until the manager stops.
#[tokio::test]
async fn dropping_voter_stop_does_not_stop_the_voter() {
    let manager = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Dropped(Arc::clone(&dropped));
    let (began, started) = tokio::sync::oneshot::channel();
    let voter = async move {
        let _held = held;
        began.send(()).unwrap();
        core::future::pending::<()>().await;
    };
    drop(crate::service::consensus::spawn_voter(
        &manager.spawn_essential_handle(),
        None,
        voter.boxed(),
        tokio::sync::watch::Sender::new(()),
    ));
    wait::completed("the voter starts", started).await.unwrap();
    assert!(!dropped.load(Ordering::SeqCst), "the voter is still running");
    shukuzo_test_support::service::shutdown(manager).await;
    assert!(dropped.load(Ordering::SeqCst));
}

/// Headers naming BABE over one imported parent, none signed by its authority, are refused, build
/// BABE's verifier and block import once under the parent's configuration however many arrive,
/// and leave the chain's BABE engines unchosen. Reads construct nothing before or after a
/// successful import and startup restoration; a rejected state import keeps the selection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forged_babe_headers_over_one_parent_build_one_engine() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let path = directory.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let (_, mut config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
        ],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let (store, partial) = opened(&config, &document, None);
    let rpc = babe_rpc::module(&partial, &store);
    let engines = &partial.parts.consensus;
    let absent = babe_rpc::unchanged(&rpc, engines).await;
    assert_eq!(absent["error"]["message"], serde_json::json!("Method not found"));
    let genesis = store.chain().genesis().clone();
    let stranger = sp_consensus_babe::AuthorityPair::from_seed(&[9; 32]);
    for slot in 1..=4_u64 {
        let mut header = history::child(&genesis, genesis.state_root);
        header.digest.logs[0] = sp_runtime::DigestItem::PreRuntime(
            sp_consensus_babe::BABE_ENGINE_ID,
            PreDigest::SecondaryPlain(SecondaryPlainPreDigest {
                authority_index: 0,
                slot: slot.into(),
            })
            .encode(),
        );
        header.digest.push(sp_runtime::DigestItem::Seal(
            sp_consensus_babe::BABE_ENGINE_ID,
            stranger.sign(header.hash().as_ref()).encode(),
        ));
        let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header);
        block.body = Some(Vec::new());
        let refused = sc_consensus::Verifier::verify(engines, block).await.err().unwrap();
        assert!(refused.contains("Bad signature"), "slot {slot}: {refused}");
    }
    assert_eq!(crate::service::engines::tests::constructions(&engines.engines), (1, false));

    let publication = engines.state();
    let initial = Arc::clone(&*publication.borrow());
    assert!(matches!(initial.as_ref(), ConsensusMode::Aura));
    assert!(Arc::ptr_eq(&initial, &*engines.state().borrow()));

    let mut header = history::child(&genesis, genesis.state_root);
    header.digest.logs[0] = sp_runtime::DigestItem::PreRuntime(
        sp_consensus_babe::BABE_ENGINE_ID,
        PreDigest::SecondaryPlain(SecondaryPlainPreDigest {
            authority_index: 0,
            slot: 3_u64.into(),
        })
        .encode(),
    );
    header.digest.push(sp_runtime::DigestItem::Consensus(
        sp_consensus_babe::BABE_ENGINE_ID,
        sp_consensus_babe::ConsensusLog::NextEpochData(
            sp_consensus_babe::digests::NextEpochDescriptor {
                authorities: vec![(
                    sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED).public(),
                    1,
                )],
                randomness: [0; 32],
            },
        )
        .encode(),
    ));
    header.digest.push(sp_runtime::DigestItem::Seal(
        sp_consensus_babe::BABE_ENGINE_ID,
        sp_consensus_babe::AuthorityPair::from_seed(&generated::SEED)
            .sign(header.hash().as_ref())
            .encode(),
    ));
    let mut block =
        BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header.clone());
    block.body = Some(Vec::new());
    let verified = sc_consensus::Verifier::verify(engines, block).await.unwrap();
    assert!(Arc::ptr_eq(&initial, &*publication.borrow()));
    assert!(matches!(
        sc_consensus::BlockImport::import_block(engines, verified).await.unwrap(),
        ImportResult::Imported(_)
    ));
    let selected = Arc::clone(&*publication.borrow());
    assert!(matches!(selected.as_ref(), ConsensusMode::Babe(_)));
    assert_eq!(crate::service::engines::tests::cached(&engines.engines), 0);

    let before_import = babe_rpc::unchanged(&rpc, engines).await;
    assert_eq!(before_import["error"]["code"], serde_json::json!(9002));
    let received_header = history::child(&header, genesis.state_root);
    let mut source = sp_state_machine::new_in_mem::<sp_runtime::traits::BlakeTwo256>();
    source.insert(
        [(None, vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(generated::code()))])],
        sp_storage::StateVersion::V1,
    );
    let pool =
        shukuzo_store::execution::Pool::try_new(&store, received_header.clone(), 1 << 20).unwrap();
    pool.insert(
        &shukuzo_store::execution::Response::whole(source.backend_storage(), source.root())
            .unwrap(),
    )
    .unwrap();
    let completed = Arc::new(pool.complete().unwrap());
    let received = Arc::downgrade(&completed);
    let receiving = engines.receiving(shukuzo_store::prepare::Target::Received(completed));
    let mut refused = history::child(&received_header, genesis.state_root);
    refused.digest = header.digest.clone();
    let hash = refused.hash();
    let mut refused =
        BlockImportParams::new(sp_consensus::BlockOrigin::NetworkInitialSync, refused);
    refused.body = Some(Vec::new());
    refused.state_action = StateAction::ApplyChanges(sc_consensus::StorageChanges::Import(
        sc_consensus::ImportedState {
            block: hash,
            state: sp_state_machine::KeyValueStates(vec![sp_state_machine::KeyValueStorageLevel {
                state_root: Vec::new(),
                parent_storage_keys: Vec::new(),
                key_values: vec![(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
            }]),
        },
    ));
    let error = sc_consensus::BlockImport::import_block(&receiving, refused).await.unwrap_err();
    assert!(matches!(error, sp_consensus::Error::ClientImport(_)), "{error:?}");
    drop(receiving);
    assert_eq!(received.strong_count(), 0);
    assert!(Arc::ptr_eq(&selected, &*publication.borrow()));
    assert_eq!(babe_rpc::unchanged(&rpc, engines).await, before_import);
    let before = shukuzo_store::sync::testing::counts(&store).root_updates;
    assert!(Arc::ptr_eq(&selected, &*engines.state().borrow()));
    assert_eq!(crate::service::engines::tests::constructions(&engines.engines), (1, true));
    assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates - before, 0);

    drop(rpc);
    close(store, partial).await;

    let (store, partial) = opened(&config, &document, None);
    let rpc = babe_rpc::module(&partial, &store);
    assert_eq!(babe_rpc::unchanged(&rpc, &partial.parts.consensus).await, before_import);
    let publication = partial.parts.consensus.state();
    let selected = Arc::clone(&*publication.borrow());
    assert!(matches!(selected.as_ref(), ConsensusMode::Babe(_)));
    let before = shukuzo_store::sync::testing::counts(&store).root_updates;
    assert!(Arc::ptr_eq(&selected, &*partial.parts.consensus.state().borrow()));
    assert_eq!(
        crate::service::engines::tests::constructions(&partial.parts.consensus.engines),
        (0, true),
        "one startup construction, zero from reads"
    );
    assert_eq!(shukuzo_store::sync::testing::counts(&store).root_updates - before, 0);
    drop(rpc);
    close(store, partial).await;
}
