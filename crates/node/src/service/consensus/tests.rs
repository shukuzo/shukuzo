use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, mpsc};

use futures::FutureExt as _;
use parity_scale_codec::Encode as _;
use sc_cli::SubstrateCli as _;
use sc_client_api::AuxStore as _;
use sc_consensus::{
    BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult, StateAction,
};
use shukuzo_store::End;
use shukuzo_test_support::{generated, history, spec};
use shukuzo_test_utils::wait;
use sp_consensus_babe::digests::{PreDigest, SecondaryPlainPreDigest};
use sp_core::Pair as _;

use crate::service::consensus::{ConsensusRequest, Shutdown, Voter, Voting, spawn_voter};

mod babe_rpc;

/// A completed crossing has no SDK importer or voter left: closed request handles execute
/// nothing, and the set GRANDPA loads remains the declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crossed_consensus_has_zero_sdk_writers() {
    struct Importers {
        context: std::sync::Weak<crate::prepared::RuntimeCalls>,
        ended: Option<tokio::sync::oneshot::Sender<usize>>,
    }
    impl Drop for Importers {
        fn drop(&mut self) {
            if let Some(ended) = self.ended.take() {
                let _sent = ended.send(self.context.strong_count());
            }
        }
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        let directory = shukuzo_test_utils::directory::scratch();
        let genesis = generated::genesis();
        let first = history::child(&genesis, genesis.state_root);
        let second = history::child(&first, first.state_root);
        let third = history::child(&second, second.state_root);
        let mut origin = spec::fork(0, (genesis.hash(), 0));
        origin.authorities =
            vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED).public(), 1)];
        let mut declared = spec::fork(7, (second.hash(), 2));
        declared.authorities =
            vec![(sp_consensus_grandpa::AuthorityPair::from_seed(&[3; 32]).public(), 1)];
        let document = serde_json::to_vec(&spec::document(
            "generated",
            [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
            &[origin, declared],
        ))
        .unwrap();
        let path = directory.path().join("chain.json");
        std::fs::write(&path, &document).unwrap();
        let cli = crate::cli::Cli::try_from_iter([
            "shukuzo",
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
            "--sync=full",
        ])
        .unwrap();
        let crate::cli::Subcommand::Run(run) = &cli.command else {
            panic!("service command");
        };
        let config = cli.create_configuration(run, tokio::runtime::Handle::current()).unwrap();
        let (chain, storage) =
            crate::service::chain(&config, &document, None, run.store_params.blocks_per_file)
                .unwrap();
        std::fs::create_dir_all(
            std::path::Path::new(&crate::service::store_directory(&config.data_path))
                .parent()
                .unwrap(),
        )
        .unwrap();
        let store = shukuzo_store::Store::open(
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
        let (link, serving, imports, registration) = (
            partial.parts.link,
            partial.parts.serving,
            partial.parts.consensus,
            partial.parts.voter,
        );
        let mut engines = imports.clone();
        let context = imports.context.clone();
        assert!(context.strong_count() > 0);

        let writer = Arc::new(());
        let voter = Arc::downgrade(&writer);
        let writes = Arc::new(AtomicUsize::new(0));
        let written = Arc::clone(&writes);
        let client = Arc::clone(&partial.parts.client);
        let (began, started) = tokio::sync::oneshot::channel();
        let (ended, importers) = tokio::sync::oneshot::channel();
        let held = Importers { context: context.clone(), ended: Some(ended) };
        let shutdown = registration.start(
            &partial.task_manager.spawn_essential_handle(),
            async move {
                let _writer = writer;
                let _importers = held;
                client.insert_aux(&[(&b"crossing"[..], &b"before"[..])], &[]).unwrap();
                let _ = written.fetch_add(1, Ordering::SeqCst);
                began.send(()).unwrap();
                core::future::pending::<()>().await;
            }
            .boxed(),
        );
        started.await.unwrap();
        let incoming = |header| {
            let mut block =
                BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header);
            block.body = Some(Vec::new());
            block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
            block
        };
        let _ = imports.import_block(incoming(first)).await.unwrap();
        let _ = imports.import_block(incoming(second)).await.unwrap();
        assert!(matches!(store.ended(), Some(End::Crossed { set: 7, block: 2 })));
        assert!(
            importers.await.unwrap() > 0,
            "SDK importers keep voter-command senders until the voter drops"
        );
        assert_eq!(context.strong_count(), 0, "zero SDK preparation contexts");
        assert_eq!(voter.strong_count(), 0, "zero voter auxiliary writers");
        assert!(imports.requests.is_closed());
        assert!(imports.finality.is_closed());
        let before = store.root_updates();
        let closed = imports.import_block(incoming(third.clone())).await.unwrap_err();
        assert!(
            matches!(&closed, sp_consensus::Error::ClientImport(message)
                if message == "the live consensus importer has stopped"),
            "{closed:?}"
        );
        assert!(
            sc_consensus::JustificationImport::import_justification(
                &mut engines,
                third.hash(),
                third.number,
                (sp_consensus_grandpa::GRANDPA_ENGINE_ID, Vec::new()),
            )
            .await
            .is_err()
        );
        assert_eq!(store.root_updates() - before, 0);
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        assert_eq!(partial.parts.client.get_aux(b"crossing").unwrap(), Some(b"before".to_vec()));
        let bytes = partial
            .parts
            .client
            .get_aux(shukuzo_store::finality::record::GRANDPA_AUTHORITY_SET)
            .unwrap()
            .unwrap();
        assert_eq!(shukuzo_store::finality::record::grandpa_set(&bytes).unwrap().0, 7);
        drop((
            link,
            serving,
            imports,
            engines,
            partial.parts.client,
            partial.parts.backend,
            partial.parts.import_queue,
            partial.parts.keystore_container,
            partial.parts.transaction_pool,
        ));
        let registry = shutdown(partial.task_manager).await.unwrap();
        let _ = crate::cli::stop::wait(
            async { Ok(registry) },
            None,
            crate::cli::stop::tests::deadline(),
            &mut None,
        )
        .await
        .unwrap();
    })
    .await
    .expect("the crossing stops and drops every SDK writer");
}

/// A voter that finishes before its stop request yields an error to the crossing.
#[tokio::test]
async fn voter_completion_cannot_acknowledge_an_orderly_stop() {
    let (ended, stopped) = tokio::sync::oneshot::channel();
    let voting = Voting { future: Some(core::future::ready(()).boxed()), ended: Some(ended) };
    assert_eq!(voting.now_or_never(), Some(()));
    assert!(stopped.await.unwrap().is_err());
}

/// A voter registered after the consensus lifetime closes cannot execute an SDK write.
#[tokio::test]
async fn voter_registered_after_crossing_is_dropped_without_a_poll() {
    struct Dropped(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            if let Some(ended) = self.0.take() {
                let _sent = ended.send(());
            }
        }
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        let manager =
            sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let (register, registered) = tokio::sync::oneshot::channel();
        drop(registered);
        let (ended, dropped) = tokio::sync::oneshot::channel();
        let held = Dropped(Some(ended));
        let polls = Arc::new(AtomicUsize::new(0));
        let polled = Arc::clone(&polls);
        let stop = Voter { register }.start(
            &manager.spawn_essential_handle(),
            async move {
                let _held = held;
                let _ = polled.fetch_add(1, Ordering::SeqCst);
                core::future::pending::<()>().await;
            }
            .boxed(),
        );
        dropped.await.unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        let registry = stop(manager).await.unwrap();
        let _ = crate::cli::stop::wait(
            async { Ok(registry) },
            None,
            crate::cli::stop::tests::deadline(),
            &mut None,
        )
        .await
        .unwrap();
    })
    .await
    .expect("the closed consensus lifetime drops the unpolled voter");
}

/// The stop acknowledgement follows destruction of the SDK future, while its network is live.
#[tokio::test]
async fn voter_stop_drops_the_future_before_acknowledging() {
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let manager = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Dropped(Arc::clone(&dropped));
    let (began, started) = tokio::sync::oneshot::channel();
    let voter = async move {
        let _held = held;
        began.send(()).unwrap();
        core::future::pending::<()>().await;
    };
    let stop = spawn_voter(&manager.spawn_essential_handle(), voter.boxed());
    wait::completed("the voter starts", started).await.unwrap();
    let registry = wait::completed("the voter acknowledges its stop", stop(manager)).await.unwrap();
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
    let stop = spawn_voter(&manager.spawn_essential_handle(), voter.boxed());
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

/// A second signal may drop the wait while a voter poll is still running. Its shutdown request
/// owns the manager already, so the network cannot be cancelled before that poll and voter end.
#[tokio::test]
async fn voter_owns_the_manager_when_the_stop_wait_is_dropped() {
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
    let stop = spawn_voter(&manager.spawn_essential_handle(), voter.boxed());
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
    struct VoterDropped(Arc<AtomicBool>);
    impl Drop for VoterDropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let manager = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let dropped = Arc::new(AtomicBool::new(false));
    let held = VoterDropped(Arc::clone(&dropped));
    let (began, started) = tokio::sync::oneshot::channel();
    let voter = async move {
        let _held = held;
        began.send(()).unwrap();
        core::future::pending::<()>().await;
    };
    drop(spawn_voter(&manager.spawn_essential_handle(), voter.boxed()));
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
    let cli = crate::cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        path.to_str().unwrap(),
        "--base-path",
        directory.path().to_str().unwrap(),
        "--no-prometheus",
        "--sync=full",
    ])
    .unwrap();
    let crate::cli::Subcommand::Run(run) = &cli.command else {
        panic!("service command");
    };
    let config = cli.create_configuration(run, tokio::runtime::Handle::current()).unwrap();
    let (chain, storage) =
        crate::service::chain(&config, &document, None, run.store_params.blocks_per_file).unwrap();
    std::fs::create_dir_all(
        std::path::Path::new(&crate::service::store_directory(&config.data_path)).parent().unwrap(),
    )
    .unwrap();
    let store = shukuzo_store::Store::open(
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
    let partial = crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
    let rpc = babe_rpc::module(&partial, &store);
    let engines = &partial.parts.consensus;
    let absent = babe_rpc::unchanged(&rpc, engines).await;
    assert_eq!(absent["error"]["message"], serde_json::json!("Method not found"));
    let genesis = store.chain().genesis().clone();
    let stranger = sp_consensus_babe::AuthorityPair::from_seed(&[9; 32]);
    for slot in 1..=4_u64 {
        let mut header = history::child(&genesis, genesis.state_root);
        header.digest.push(sp_runtime::DigestItem::PreRuntime(
            sp_consensus_babe::BABE_ENGINE_ID,
            PreDigest::SecondaryPlain(SecondaryPlainPreDigest {
                authority_index: 0,
                slot: slot.into(),
            })
            .encode(),
        ));
        header.digest.push(sp_runtime::DigestItem::Seal(
            sp_consensus_babe::BABE_ENGINE_ID,
            stranger.sign(header.hash().as_ref()).encode(),
        ));
        let mut block = BlockImportParams::new(sp_consensus::BlockOrigin::NetworkBroadcast, header);
        block.body = Some(Vec::new());
        let refused = sc_consensus::Verifier::verify(engines, block).await.err().unwrap();
        assert!(refused.contains("Bad signature"), "slot {slot}: {refused}");
    }
    let (reply, result) = tokio::sync::oneshot::channel();
    engines.requests.send(ConsensusRequest::Babe(reply)).await.unwrap();
    assert_eq!(result.await.unwrap(), (1, false));

    let publication = engines.state();
    let initial = Arc::clone(&*publication.borrow());
    assert!(matches!(initial.as_ref(), crate::service::ConsensusMode::Aura));
    for _ in 0..100 {
        let reader = engines.state();
        assert!(Arc::ptr_eq(&initial, &*reader.borrow()));
    }

    let mut header = history::child(&genesis, genesis.state_root);
    header.digest.push(sp_runtime::DigestItem::PreRuntime(
        sp_consensus_babe::BABE_ENGINE_ID,
        PreDigest::SecondaryPlain(SecondaryPlainPreDigest {
            authority_index: 0,
            slot: 3_u64.into(),
        })
        .encode(),
    ));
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
    assert!(matches!(selected.as_ref(), crate::service::ConsensusMode::Babe(_)));

    let before_import = babe_rpc::unchanged(&rpc, engines).await;
    assert_eq!(before_import["error"]["code"], serde_json::json!(9002));
    let received_header = history::child(&header, genesis.state_root);
    let mut source = sp_state_machine::new_in_mem::<sp_runtime::traits::BlakeTwo256>();
    source.insert(
        [(None, vec![(sp_storage::well_known_keys::CODE.to_vec(), Some(generated::code()))])],
        sp_storage::StateVersion::V1,
    );
    let pool =
        shukuzo_store::execution::Pool::new(&store, received_header.clone(), 1 << 20).unwrap();
    pool.insert(
        &shukuzo_store::execution::Response::whole(source.backend_storage(), source.root())
            .unwrap(),
    )
    .unwrap();
    let completed = Arc::new(pool.complete().unwrap());
    let received = Arc::downgrade(&completed);
    let receiving = engines.receiving(completed);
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
    let before = store.root_updates();
    for _ in 0..100 {
        let reader = engines.state();
        assert!(Arc::ptr_eq(&selected, &*reader.borrow()));
    }
    let (reply, result) = tokio::sync::oneshot::channel();
    engines.requests.send(ConsensusRequest::Babe(reply)).await.unwrap();
    assert_eq!(result.await.unwrap(), (1, true));
    assert_eq!(store.root_updates() - before, 0);

    drop(rpc);
    let closed = store.closed();
    drop(store);
    drop((
        partial.parts.client,
        partial.parts.backend,
        partial.parts.import_queue,
        partial.parts.keystore_container,
        partial.parts.transaction_pool,
        (partial.parts.link, partial.parts.serving, partial.parts.consensus, partial.parts.voter),
    ));
    shukuzo_test_support::service::shutdown(partial.task_manager).await;
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;

    let (chain, storage) =
        crate::service::chain(&config, &document, None, run.store_params.blocks_per_file).unwrap();
    let store = shukuzo_store::Store::open(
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
    let partial = crate::service::new_partial(&config, Arc::clone(&store), storage, None).unwrap();
    let rpc = babe_rpc::module(&partial, &store);
    assert_eq!(babe_rpc::unchanged(&rpc, &partial.parts.consensus).await, before_import);
    let publication = partial.parts.consensus.state();
    let selected = Arc::clone(&*publication.borrow());
    assert!(matches!(selected.as_ref(), crate::service::ConsensusMode::Babe(_)));
    let before = store.root_updates();
    for _ in 0..100 {
        assert!(Arc::ptr_eq(&selected, &*partial.parts.consensus.state().borrow()));
    }
    let (reply, result) = tokio::sync::oneshot::channel();
    partial.parts.consensus.requests.send(ConsensusRequest::Babe(reply)).await.unwrap();
    assert_eq!(result.await.unwrap(), (0, true), "one startup construction, zero from reads");
    assert_eq!(store.root_updates() - before, 0);
    drop(rpc);
    drop(store);
    drop((
        partial.parts.client,
        partial.parts.backend,
        partial.parts.import_queue,
        partial.parts.keystore_container,
        partial.parts.transaction_pool,
        (partial.parts.link, partial.parts.serving, partial.parts.consensus, partial.parts.voter),
    ));
    shukuzo_test_support::service::shutdown(partial.task_manager).await;
}
