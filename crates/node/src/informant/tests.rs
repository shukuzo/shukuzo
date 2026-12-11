use core::assert_matches;
use core::num::NonZeroU32;
use core::time::Duration;
use std::io;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use futures::StreamExt as _;
use sc_consensus::ImportQueue as _;
use sc_network::config::{FullNetworkConfiguration, Params};
use sc_network::service::traits::{
    NetworkBackend, NetworkEventStream as _, NetworkStatus, PeerStore as _,
};
use sc_network::{Litep2pNetworkBackend, Multiaddr};
use sc_network_sync::service::network::NetworkServiceProvider;
use sc_network_sync::strategy::SyncingStrategy as _;
use sc_network_sync::types::BadPeer;
use sc_network_sync::{SyncState, SyncStatus, WarpSyncPhase};
use sc_service::{DefaultSyncingEngineConfig, TaskManager};
use shukuzo_core::block::Block;
use shukuzo_store::chain::Request;
use shukuzo_store::execution::Trust;
use shukuzo_store::{ErrorKind, Store, StoreError, metrics};
use shukuzo_test_support::{generated, history, spec};
use sp_blockchain::{HeaderBackend as _, Info};
use sp_consensus::block_validation::DefaultBlockAnnounceValidator;
use sp_core::H256;
use tokio::runtime::Handle;

use crate::cli::logging::tests::capture;
use crate::cli::pruning;
use crate::cli::pruning::Existence;
use crate::cli::stop::{Ended, Signals, until};
use crate::execution::state::Progress;
use crate::execution::worker;
use crate::informant::{Informant, Moment, Sample, Status};
use crate::service;
use crate::warp::Warping;

/// 2026-10-15 at `hour:minute:second` UTC.
fn at(hour: u64, minute: u64, second: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_792_022_400 + hour * 3600 + minute * 60 + second)
}

#[test]
fn stall_names_what_the_node_knows() {
    let listen: Vec<Multiaddr> = vec!["/ip4/0.0.0.0/tcp/30333".parse().unwrap()];
    let written = capture(|| {
        crate::informant::stalled(
            0,
            Some(at(10, 38, 57)),
            9_285_452,
            Some(at(10, 39, 2)),
            &[],
            &listen,
        );
    });
    assert_eq!(
        written,
        " WARN shukuzo::sync: Stalled seconds=60 peers=0 \
         last_peer_left=\"2026-10-15T10:38:57.000Z\" last_block=9285452 \
         last_block_at=\"2026-10-15T10:39:02.000Z\" external=\"none\" \
         listen=\"/ip4/0.0.0.0/tcp/30333\"\n"
    );
    let external: Vec<Multiaddr> = vec!["/ip4/203.0.113.7/tcp/30333".parse().unwrap()];
    let written = capture(|| {
        crate::informant::stalled(3, None, 9_285_452, None, &external, &listen);
    });
    assert_eq!(
        written,
        " WARN shukuzo::sync: Stalled seconds=60 peers=3 last_block=9285452 \
         external=\"/ip4/203.0.113.7/tcp/30333\" listen=\"/ip4/0.0.0.0/tcp/30333\"\n"
    );
}

#[test]
fn warp_never_reports_block_zero() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the clock its informant's rates read"
    )]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let informant = Informant::new(started);
    let info = Info::<Block> {
        best_hash: H256::zero(),
        best_number: 0,
        genesis_hash: H256::zero(),
        finalized_hash: H256::zero(),
        finalized_number: 0,
        finalized_state: None,
        number_leaves: 1,
        block_gap: None,
    };
    let sync = SyncStatus::<Block> {
        state: SyncState::Downloading { target: 9_285_380 },
        best_seen_block: Some(9_285_380),
        num_peers: 8,
        queued_blocks: 0,
        state_sync: None,
        warp_sync: None,
    };
    let (number, hash) = (9_285_380, H256::repeat_byte(7));
    for warp in [
        Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: 3 }),
        Warping::Proving(WarpSyncPhase::DownloadingWarpProofs),
        Warping::Proving(WarpSyncPhase::DownloadingTargetBlock),
        Warping::Unproven,
        Warping::Receiving { number, hash, progress: Progress { percent: 61, bytes: 1 << 30 } },
        Warping::Waiting { number, hash },
        Warping::Importing { number, hash },
    ] {
        let at = started + Duration::from_secs(100);
        let sample = Sample { at, best: info.best_number, inbound: 0, outbound: 0 };
        let observed = observation(
            &store,
            &Moment { instant: at, wall: SystemTime::UNIX_EPOCH },
            &Following { info: info.clone(), sync: sync.clone(), target: sync.best_seen_block },
            &Activity { major: true, warp: Some(&warp), waiting: None },
        );
        let written = capture(|| informant.status(&observed, &sample, None));
        assert!(written.starts_with(" INFO shukuzo::status: Status phase=\"warp\""), "{written:?}");
        if matches!(warp, Warping::Receiving { .. }) {
            assert!(carries(written.trim_end(), "bytes=1073741824"), "{written:?}");
            assert!(!written.contains(" done="), "{written:?}");
        }
        assert!(!written.contains(" best=") && !written.contains(" block="), "{written:?}");
        // reason: the percent is a key cursor's estimate, so no total or ETA follows from it.
        assert!(!written.contains(" target=") && !written.contains(" eta_ms="), "{written:?}");
    }
}

/// A warp target no connected peer serves is named once, with its block and hash, while the
/// warp waits; it is named again only for another wait.
#[test]
fn warp_waiting_names_its_target_once() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the clock its informant's rates read"
    )]
    let started = Instant::now();
    let mut informant = Informant::new(started);
    let waiting = Warping::Waiting { number: 9_285_380, hash: H256::repeat_byte(7) };
    let receiving = Warping::Receiving {
        number: 9_285_380,
        hash: H256::repeat_byte(7),
        progress: Progress::default(),
    };
    let mut named = 0;
    for warp in [&waiting, &waiting, &receiving, &waiting] {
        let written = capture(|| {
            informant.waited_for_warp(Some(warp));
        });
        if written.contains("phase=\"waiting for peers serving the target state\" block=9285380") {
            named += 1;
        }
    }
    assert_eq!(named, 2);
}

/// A warp with no listed peer left to ask for a proof says once that it waits for a peer that
/// proves finality from the checkpoint, and again only for another wait.
#[test]
fn warp_unproven_is_named_once_per_wait() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the clock its informant's rates read"
    )]
    let started = Instant::now();
    let mut informant = Informant::new(started);
    let proving = Warping::Proving(WarpSyncPhase::DownloadingWarpProofs);
    let mut named = 0;
    for warp in
        [&Warping::Unproven, &Warping::Unproven, &Warping::Unproven, &proving, &Warping::Unproven]
    {
        let written = capture(|| {
            informant.waited_for_warp(Some(warp));
        });
        if written.contains("waiting for a peer that proves finality from the checkpoint") {
            named += 1;
        }
    }
    assert_eq!(named, 2);
}

/// While no connected peer serves the block backfill needs next, the informant writes one line
/// naming it and the status line says backfill waits for it in place of its percent; once a peer
/// serves it, one line names the block and the wait, and the percent returns.
#[test]
fn backfill_waiting_names_its_block_until_served() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the clock its informant's rates read"
    )]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    let info = Info::<Block> {
        best_hash: H256::zero(),
        best_number: 9_285_410,
        genesis_hash: H256::zero(),
        finalized_hash: H256::zero(),
        finalized_number: 9_285_408,
        finalized_state: None,
        number_leaves: 1,
        block_gap: None,
    };
    let sync = SyncStatus::<Block> {
        state: SyncState::Idle,
        best_seen_block: Some(9_285_410),
        num_peers: 8,
        queued_blocks: 0,
        state_sync: None,
        warp_sync: None,
    };
    let sample = Sample { at: started, best: info.best_number, inbound: 0, outbound: 0 };
    let status = |informant: &Informant, peers: u32| {
        let mut peer_sync = sync.clone();
        peer_sync.num_peers = peers;
        let observed = observation(
            &store,
            &Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
            &Following { info: info.clone(), sync: peer_sync, target: sync.best_seen_block },
            &Activity {
                major: false,
                warp: None,
                waiting: informant.waiting.map(|(block, _)| block),
            },
        );
        capture(|| {
            informant.status(&observed, &sample, Some(41));
        })
    };
    let waiting = capture(|| {
        informant.waited(started, Some(5_119_999), 8);
        informant.waited(started + Duration::from_secs(1), Some(5_119_999), 8);
    });
    assert_eq!(waiting, " INFO shukuzo::sync: Backfill waiting=5119999 peers=8\n");
    assert_eq!(
        status(&informant, 8),
        " INFO shukuzo::status: Status phase=\"waiting\" best=9285410 finalized=9285408 peers=8 \
         waiting=5119999 reason=\"waiting for a peer serving block #5119999\"\n"
    );
    for peers in [0_u32, 3] {
        let reason = if peers == 0 {
            "no connected sync peers"
        } else {
            "waiting for a peer serving block #5119999"
        };
        assert_eq!(
            status(&informant, peers),
            format!(
                " INFO shukuzo::status: Status phase=\"waiting\" best=9285410 finalized=9285408 \
                 peers={peers} waiting=5119999 reason={reason:?}\n"
            )
        );
    }
    let mut disconnected = Informant::new(started);
    let disconnected = capture(|| disconnected.waited(started, Some(5_119_999), 0));
    assert_eq!(disconnected, " INFO shukuzo::sync: Backfill waiting=5119999 peers=0\n");
    let mut logged = Informant::new(started);
    assert_eq!(
        capture(|| {
            logged.waited(started, Some(5_119_999), 8);
            logged.waited(started + Duration::from_secs(252), None, 9);
        }),
        " INFO shukuzo::sync: Backfill waiting=5119999 peers=8\n \
         INFO shukuzo::sync: Backfill received=5119999 ms=252000\n"
    );
    let resumed = capture(|| {
        informant.waited(started + Duration::from_secs(252), None, 9);
        informant.waited(started + Duration::from_secs(253), None, 9);
    });
    assert_eq!(resumed, " INFO shukuzo::sync: Backfill received=5119999 ms=252000\n");
    assert!(
        status(&informant, 8).starts_with(
            " INFO shukuzo::status: Status phase=\"live\" best=9285410 finalized=9285408 \
             peers=8 backfill=41"
        ),
        "{}",
        status(&informant, 8)
    );
}

#[test]
fn backfill_counts_are_logged_without_rates() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the clock its informant's report interval reads"
    )]
    let started = Instant::now();
    let mut informant = Informant::new(started);
    let first = crate::backfill::Counts { bytes: 2048, refused: 1, requested: 7, held: 3 };
    let next = crate::backfill::Counts { bytes: 4096, refused: 2, requested: 8, held: 4 };
    let last = crate::backfill::Counts { bytes: 8192, refused: 3, requested: 9, held: 5 };
    let written = capture(|| {
        informant.counts(started, &crate::backfill::Counts::default());
        informant.counts(started, &first);
        informant.counts(started + Duration::from_secs(1), &first);
        informant.counts(started + Duration::from_secs(1), &next);
        informant.counts(started + crate::informant::PROGRESS, &next);
        informant.counts(started + 2 * crate::informant::PROGRESS, &last);
    });
    assert_eq!(
        written,
        "DEBUG shukuzo::sync: Backfill bytes=2048 refused=1 requested=7 held=3\n\
         DEBUG shukuzo::sync: Backfill bytes=4096 refused=2 requested=8 held=4\n\
         DEBUG shukuzo::sync: Backfill bytes=8192 refused=3 requested=9 held=5\n"
    );
    assert!(!written.contains("rate"));
}

/// The backend's closed event stream orders termination before the informant's next status read.
/// Its native error must end the existing client manager through supervision.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminated_network_backend_ends_the_node() {
    const ANSWER: Duration = Duration::from_secs(3);

    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let chain_path = directory.path().join("chain.json");
    std::fs::write(&chain_path, &document).unwrap();
    let (run, mut config) = crate::tests::configured(
        &document,
        &[
            "--chain",
            chain_path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--listen-addr=/ip4/127.0.0.1/tcp/0",
            "--rpc-port=0",
            "--no-prometheus",
        ],
    );
    config.network.sync_mode = sc_network::config::SyncMode::Full;
    let (chain, genesis) = service::chain(&config, &document, None, NonZeroU32::new(4096)).unwrap();
    let pruning = pruning::parse(run.pruning, Existence::New);
    let (store, _) = service::open(
        &config,
        chain,
        pruning,
        service::resources(crate::tests::pools(), shukuzo_store::SeedableRandomState::fixed()),
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    let node = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    let mut client_tasks = node.task_manager;
    let spawn = client_tasks.spawn_handle();
    let mut network_tasks = TaskManager::new(Handle::current(), None).unwrap();
    let mut net_config =
        FullNetworkConfiguration::<Block, H256, Litep2pNetworkBackend>::new(&config.network, None);
    let metrics = sc_network::NotificationMetrics::new(None);
    let provider = NetworkServiceProvider::new();
    let (sync, block_announce_config) = sc_service::build_default_syncing_engine::<
        _,
        _,
        Litep2pNetworkBackend,
    >(DefaultSyncingEngineConfig {
        role: config.role,
        protocol_id: config.protocol_id(),
        fork_id: config.chain_spec.fork_id(),
        net_config: &mut net_config,
        block_announce_validator: Box::new(DefaultBlockAnnounceValidator),
        network_service_handle: provider.handle(),
        warp_sync_config: None,
        client: Arc::clone(&node.parts.client),
        import_queue_service: node.parts.import_queue.service(),
        num_peers_hint: (config.network.default_peers_set.in_peers
            + config.network.default_peers_set.out_peers) as usize,
        spawn_handle: &spawn,
        metrics_registry: None,
        metrics: metrics.clone(),
    })
    .unwrap();
    let peer_store = net_config.take_peer_store();
    spawn.spawn("peer-store", None, peer_store.run());
    let backend_spawn = network_tasks.spawn_handle();
    let backend = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::new(Params {
        role: config.role,
        executor: Box::new(move |future| backend_spawn.spawn("libp2p-node", None, future)),
        network_config: net_config,
        protocol_id: config.protocol_id(),
        genesis_hash: node.parts.client.info().genesis_hash,
        fork_id: config.chain_spec.fork_id().map(ToOwned::to_owned),
        metrics_registry: None,
        block_announce_config,
        bitswap_config: None,
        notification_metrics: metrics,
    })
    .unwrap();
    let network = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::network_service(&backend);
    network_tasks.spawn_essential_handle().spawn_blocking(
        "network-worker",
        None,
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::run(backend),
    );
    spawn.spawn("network-service-provider", None, provider.run(Arc::new(network.clone())));
    let sync = Arc::new(sync);
    let importing = Arc::clone(&sync);
    let queue = node.parts.import_queue;
    spawn.spawn_blocking("import-queue", None, async move {
        queue.run(importing.as_ref()).await;
    });
    let phase = core::cell::Cell::new("network status");
    let status = shukuzo_test_utils::wait::value(
        "the network and syncing engine return their status",
        shukuzo_test_utils::process::PROGRESS,
        || format!("waiting for {}", phase.get()),
        async {
            tokio::select! {
                result = network_tasks.future() => format!("the network worker ended: {result:?}"),
                result = client_tasks.future() => format!("the node ended: {result:?}"),
            }
        },
        async {
            assert!(network.status().await.is_ok());
            phase.set("sync status");
            sync.status().await.unwrap()
        },
    )
    .await;
    let now = Moment::now();
    let mut informant = Informant::new(now.instant);
    let info = node.parts.client.info();
    for elapsed in [0, 60, 61] {
        let at = now.instant + Duration::from_secs(elapsed);
        let mut addresses = 0;
        let mut sync = status.clone();
        sync.num_peers = 0;
        informant.observed(
            &mut observation(
                &store,
                &Moment { instant: at, wall: now.wall + Duration::from_secs(elapsed) },
                &Following { info: info.clone(), sync, target: status.best_seen_block },
                &Activity { major: false, warp: None, waiting: None },
            ),
            || {
                addresses += 1;
                (Vec::new(), Vec::new())
            },
        );
        assert_eq!(addresses, usize::from(elapsed == 60));
    }
    let (returned, result) = futures::channel::oneshot::channel();
    let (published, mut latest) = tokio::sync::watch::channel(None);
    let mut first_status = latest.clone();
    let (executing, execution) = tokio::sync::watch::channel(Some(Arc::new(worker::Status {
        validated: Some(7),
        trust: Trust::Warp,
        paused: false,
        slots: crate::execution::Status {
            receiving: 1,
            running: 2,
            waiting: 3,
            refused: Vec::new(),
        },
    })));
    let events = network.event_stream("informant-termination-test");
    let informing_network = Arc::clone(&network);
    let informing_pool = Arc::clone(&node.parts.transaction_pool);
    spawn.spawn(
        "shukuzo-informant",
        None,
        service::supervised(Arc::downgrade(&store), "shukuzo-informant", async move {
            let mut informing = Box::pin(crate::informant::run(crate::informant::Params {
                started: now,
                client: node.parts.client,
                network: informing_network,
                transaction_pool: informing_pool,
                sync,
                announced: tokio::sync::watch::channel(None).1,
                disconnects: tokio::sync::watch::channel((0, None)).1,
                store,
                published,
                waiting: tokio::sync::watch::channel(None).1,
                counts: tokio::sync::watch::channel(crate::backfill::Counts::default()).1,
                warped: tokio::sync::watch::channel(None).1,
                execution,
                head_executing: tokio::sync::watch::channel(None).1,
            }));
            tokio::select! {
                changed = first_status.changed() => changed.unwrap(),
                result = &mut informing => panic!("informant ended before publishing status: {result:?}"),
            }
            events.for_each(async |_| {}).await;
            let result = informing.await;
            returned.send(result.is_err()).unwrap();
            result
        }),
    );
    tokio::time::timeout(ANSWER, latest.changed())
        .await
        .expect("the running informant must publish status")
        .unwrap();
    let observed = latest.borrow_and_update().as_ref().unwrap().clone();
    assert_eq!(observed.store.info, info);
    assert_eq!(observed.sync.num_peers, status.num_peers);
    assert_eq!(observed.execution.as_ref().unwrap().validated, Some(7));
    assert_eq!(observed.execution.as_ref().unwrap().slots.running, 2);
    let mut changed = observed.execution.as_ref().unwrap().as_ref().clone();
    changed.paused = true;
    let _ = executing.send_replace(Some(Arc::new(changed)));
    assert!(!observed.execution.as_ref().unwrap().paused);
    let signals = Signals::capture().unwrap();
    let backend_tasks = network_tasks.into_task_registry();
    let returned_error = tokio::time::timeout(ANSWER, result)
        .await
        .expect("the informant must observe network termination")
        .unwrap();
    assert_matches!(latest.has_changed(), Err(_));
    assert!(latest.borrow().is_some());
    let terminated = tokio::time::timeout(ANSWER, network.status()).await.unwrap().is_err();
    let ended = if returned_error {
        Some(
            tokio::time::timeout(ANSWER, until(&mut client_tasks, &node.parts.backend, &signals))
                .await
                .expect("the informant error must reach the stop route"),
        )
    } else {
        None
    };
    drop(network);
    drop(spawn);
    drop(node.parts.backend);
    drop(node.parts.keystore_container);
    drop(node.parts.transaction_pool);
    drop((node.parts.link, node.parts.serving, node.parts.consensus, node.parts.voter));
    let client_tasks = client_tasks.into_task_registry();
    for (name, tasks) in [("backend", &backend_tasks), ("client", &client_tasks)] {
        let running = match tokio::time::timeout(
            ANSWER,
            crate::cli::stop::wait(
                async { Ok(tasks.clone()) },
                None,
                crate::cli::stop::tests::deadline(),
                &mut None,
            ),
        )
        .await
        {
            Ok(running) => running.unwrap(),
            Err(error) => {
                let mut running: Vec<_> = tasks
                    .running_tasks()
                    .into_iter()
                    .map(|(task, count)| (task.name, task.group, count))
                    .collect();
                running.sort_unstable();
                panic!(
                    "the native owners must release the test store ({name}): {error}; {running:?}"
                );
            }
        };
        assert!(running.is_empty(), "{running:?}");
    }
    assert!(
        terminated,
        "network status after informant completion: returned_error={returned_error}, terminated={terminated}"
    );
    assert!(returned_error, "network termination must return an informant error");
    match ended.unwrap() {
        Ended::Failed(error) => {
            assert_eq!(shukuzo_core::error::report(&*error), "network backend terminated");
            let source = error.downcast_ref::<io::Error>().unwrap();
            assert_eq!(source.kind(), io::ErrorKind::Other);
            assert_eq!(source.to_string(), "network backend terminated");
        }
        Ended::Signal(signal) => panic!("unexpected stop signal: {signal}"),
        Ended::Crossed { set, block } => {
            panic!("unexpected crossing to set {set} at block {block}")
        }
    }
}

/// The informant's native task error preserves a store failure's exact message and typed cause
/// through supervision and the stop boundary.
#[tokio::test]
async fn store_failure_preserves_its_cause() {
    const ANSWER: Duration = Duration::from_secs(3);

    let source =
        StoreError::Read(io::Error::new(io::ErrorKind::PermissionDenied, "permission denied"));
    let expected = shukuzo_core::error::report(&source);
    let (_directory, store, _finalized) = crate::tests::closing_store();
    let mut manager = TaskManager::new(Handle::current(), None).unwrap();
    manager.spawn_handle().spawn(
        "shukuzo-informant",
        None,
        service::supervised(Arc::downgrade(&store), "shukuzo-informant", async move {
            Err::<(), StoreError>(source)
        }),
    );
    let signals = Signals::capture().unwrap();
    match tokio::time::timeout(ANSWER, until(&mut manager, &store, &signals)).await.unwrap() {
        Ended::Failed(error) => {
            assert_eq!(shukuzo_core::error::report(&*error), expected);
            assert_eq!(expected, "file read failed: permission denied");
            let stored = error.downcast_ref::<StoreError>().unwrap();
            assert_eq!(stored.kind(), ErrorKind::Backend);
            let StoreError::Read(cause) = stored else {
                panic!("the store cause must remain the read failure: {stored:?}");
            };
            assert_eq!(cause.kind(), io::ErrorKind::PermissionDenied);
        }
        Ended::Signal(signal) => panic!("unexpected stop signal: {signal}"),
        Ended::Crossed { set, block } => {
            panic!("unexpected crossing to set {set} at block {block}")
        }
    }
}

#[test]
#[expect(clippy::disallowed_methods, reason = "the test owns the commit and progress clock")]
fn block_backfill_progress_ignores_head_growth() {
    for (window, wanted) in [(None, 0), (NonZeroU32::new(5), 2)] {
        let started = Instant::now();
        let initial = crate::tests::chain(&[spec::small_genesis()]);
        let headers =
            history::chain(1, initial.genesis().hash(), [initial.genesis().state_root; 6]);
        let forks = [spec::fork(1, (headers[3].hash(), 4)), spec::fork(2, (headers[5].hash(), 6))];
        let (chain, storage) = Request::new(
            &spec::small(&forks),
            &shukuzo_test_support::runtime::executor(),
            NonZeroU32::new(32),
        )
        .unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain,
            Vec::new(),
            Some(shukuzo_store::pruning::Pruning { states: window, blocks: window }),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: crate::tests::pools(),
                budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
            },
            None,
            &crate::tests::RANDOMNESS,
        )
        .unwrap();
        let mut authorities = store.authority_set();
        let target = authorities.advance(&headers[3..4], None).unwrap().unwrap();
        let _ = store
            .bootstrap(
                shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1).map(Ok),
                &target,
                None,
            )
            .unwrap();
        let mut informant = Informant::new(started);
        assert_eq!(informant.backfill(started, &metrics::Status::capture(&store)), Some(0));
        let following = authorities.advance(&headers[4..], None).unwrap().unwrap();
        let fifth = following.parent(headers[4].clone()).unwrap();
        crate::tests::closing_commit(&store, &fifth).unwrap();
        crate::tests::closing_commit(&store, &following).unwrap();
        assert_eq!(
            informant.backfill(started + Duration::from_secs(1), &metrics::Status::capture(&store)),
            Some(0)
        );
        assert_eq!(store.window().start, wanted);
        let middle = (4 + wanted) / 2;
        let written = capture(|| {
            let _ = shukuzo_store::testing::record_ancestry(
                &store,
                (middle..4)
                    .rev()
                    .map(|number| (headers[number as usize - 1].clone(), Vec::new()))
                    .collect(),
            )
            .unwrap();
            assert_eq!(
                informant.backfill(
                    started + crate::informant::PROGRESS,
                    &metrics::Status::capture(&store)
                ),
                Some(50)
            );
            let _ = shukuzo_store::testing::record_ancestry(
                &store,
                (wanted.max(1)..middle)
                    .rev()
                    .map(|number| (headers[number as usize - 1].clone(), Vec::new()))
                    .collect(),
            )
            .unwrap();
            for tick in 2..=4 {
                assert_eq!(
                    informant.backfill(
                        started + tick * crate::informant::PROGRESS,
                        &metrics::Status::capture(&store)
                    ),
                    None
                );
            }
        });
        let completions: Vec<_> =
            written.lines().filter(|line| line.contains("Backfill percent=100 ")).collect();
        assert_eq!(completions.len(), 1, "{written}");
        assert!(completions[0].contains(&format!("from={wanted} to=4")), "{written}");
        let expected_rate = if wanted == 0 { "rate=0.03" } else { "rate=0.02" };
        assert!(carries(completions[0], expected_rate), "{written}");
        assert!(carries(completions[0], "eta_ms=0"), "{written}");
        assert_eq!(store.first_complete_block(), Some(4));
    }
}

/// A warp's steps are its progress: the stall is measured from the warp's end, so the first tick
/// after a warp longer than the stall names no stall, and a following phase without an import
/// for the stall's length names one, once.
#[test]
fn stall_counts_from_the_end_of_the_warp() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the clock its informant's stall time reads"
    )]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    let info = Info::<Block> {
        best_hash: H256::zero(),
        best_number: 0,
        genesis_hash: H256::zero(),
        finalized_hash: H256::zero(),
        finalized_number: 0,
        finalized_state: None,
        number_leaves: 1,
        block_gap: None,
    };
    let sync = SyncStatus::<Block> {
        state: SyncState::Idle,
        best_seen_block: None,
        num_peers: 0,
        queued_blocks: 0,
        state_sync: None,
        warp_sync: None,
    };
    let proving = Warping::Proving(WarpSyncPhase::DownloadingWarpProofs);
    let mut tick = |seconds: u64, warp: Option<&Warping>| {
        let at = started + Duration::from_secs(seconds);
        capture(|| {
            informant.observed(
                &mut observation(
                    &store,
                    &Moment { instant: at, wall: SystemTime::UNIX_EPOCH },
                    &Following {
                        info: info.clone(),
                        sync: sync.clone(),
                        target: sync.best_seen_block,
                    },
                    &Activity { major: false, warp, waiting: None },
                ),
                || (Vec::new(), Vec::new()),
            );
        })
    };
    let stalls = [
        (0, Some(&proving)),
        (173, Some(&proving)),
        (174, None),
        (233, None),
        (234, None),
        (300, None),
    ]
    .map(|(seconds, warp)| tick(seconds, warp).contains("Stalled"));
    assert_eq!(stalls, [false, false, false, false, true, false]);
}

fn import_client() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, service::Service) {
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
    let (chain, genesis) = service::chain(&config, &document, None, NonZeroU32::new(32)).unwrap();
    let store = Store::open(
        &directory.path().join("store"),
        chain,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::tests::pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
        },
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    let partial = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    (directory, store, partial)
}

/// What the client and the sync engine report on one tick.
struct Following {
    /// The client's chain info.
    info: Info<Block>,
    /// The sync engine's status.
    sync: SyncStatus<Block>,
    /// The highest block a peer announced.
    target: Option<u32>,
}

/// What the node does besides following the chain.
struct Activity<'warp> {
    /// Whether the sync engine is in a major sync.
    major: bool,
    /// The warp under way.
    warp: Option<&'warp Warping>,
    /// The block backfill waits for a peer to serve.
    waiting: Option<u32>,
}

fn following(best: u32, target: Option<u32>, peers: u32) -> Following {
    Following {
        info: Info {
            best_hash: H256::repeat_byte(1),
            best_number: best,
            genesis_hash: H256::zero(),
            finalized_hash: H256::repeat_byte(2),
            finalized_number: best - 2,
            finalized_state: None,
            number_leaves: 1,
            block_gap: None,
        },
        sync: SyncStatus {
            state: match target {
                Some(target) if target > best => SyncState::Downloading { target },
                Some(_) | None => SyncState::Idle,
            },
            best_seen_block: target,
            num_peers: peers,
            queued_blocks: 0,
            state_sync: None,
            warp_sync: None,
        },
        target,
    }
}

fn observation(
    store: &Store,
    at: &Moment,
    following: &Following,
    activity: &Activity<'_>,
) -> Status {
    let Following { info, sync, target } = following;
    let Activity { major, warp, waiting } = *activity;
    let mut sync = sync.clone();
    sync.state = if major {
        SyncState::Downloading {
            target: match target {
                Some(target) => *target,
                None => info.best_number,
            },
        }
    } else {
        SyncState::Idle
    };
    let network = NetworkStatus {
        num_connected_peers: sync.num_peers as usize,
        total_bytes_inbound: 0,
        total_bytes_outbound: 0,
    };
    Status {
        at: *at,
        started: *at,
        store: metrics::Status { info: info.clone(), ..metrics::Status::capture(store) },
        ready_transactions: 0,
        sync,
        network,
        warp: warp.cloned(),
        waiting,
        counts: crate::backfill::Counts::default(),
        execution: None,
        executing: None,
        announced: *target,
        disconnects: (0, None),
        rate: None,
        eta_ms: None,
    }
}

fn following_tick(
    informant: &mut Informant,
    store: &Store,
    at: Instant,
    sources: &Following,
    major: bool,
    waiting: Option<u32>,
) -> Vec<String> {
    capture(|| {
        informant.observed(
            &mut observation(
                store,
                &Moment { instant: at, wall: SystemTime::UNIX_EPOCH },
                sources,
                &Activity { major, warp: None, waiting },
            ),
            || (Vec::new(), Vec::new()),
        );
    })
    .lines()
    .map(String::from)
    .collect()
}

fn status(events: &[String]) -> &str {
    events.iter().find(|event| event.contains(": Status ")).unwrap()
}

/// Whether the line carries `field`, written `name=value`.
fn carries(line: &str, field: &str) -> bool {
    line.split(' ').any(|token| token == field)
}

#[test]
fn published_status_keeps_completed_owner_outputs() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the publication clock")]
    let started = Instant::now();
    let (_directory, store, next) = crate::tests::closing_store();
    let owners = Arc::strong_count(&store);
    let (published, latest) = tokio::sync::watch::channel(None);
    let first = Arc::new(Status {
        at: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        started: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        store: metrics::Status::capture(&store),
        ready_transactions: 3,
        sync: following(100, Some(200), 1).sync,
        network: NetworkStatus {
            num_connected_peers: 3,
            total_bytes_inbound: 4_096,
            total_bytes_outbound: 512,
        },
        warp: None,
        waiting: Some(17),
        counts: crate::backfill::Counts::default(),
        execution: None,
        executing: None,
        announced: Some(200),
        disconnects: (0, None),
        rate: None,
        eta_ms: None,
    });
    let _ = published.send_replace(Some(Arc::clone(&first)));
    let held = latest.borrow().as_ref().unwrap().clone();
    assert!(Arc::ptr_eq(&first, &held));
    assert_eq!(Arc::strong_count(&store), owners);

    crate::tests::closing_commit(&store, &next).unwrap();
    let counts = crate::backfill::Counts { bytes: 8_192, requested: 2, held: 1, refused: 0 };
    let second = Arc::new(Status {
        at: Moment { instant: started + Duration::from_secs(1), wall: SystemTime::UNIX_EPOCH },
        started: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        store: metrics::Status::capture(&store),
        ready_transactions: 5,
        sync: following(200, Some(200), 2).sync,
        network: NetworkStatus {
            num_connected_peers: 4,
            total_bytes_inbound: 8_192,
            total_bytes_outbound: 1_024,
        },
        warp: Some(Warping::Unproven),
        waiting: None,
        counts,
        execution: None,
        executing: None,
        announced: None,
        disconnects: (0, None),
        rate: None,
        eta_ms: None,
    });
    let _ = published.send_replace(Some(Arc::clone(&second)));
    let current = latest.borrow().as_ref().unwrap().clone();
    assert!(Arc::ptr_eq(&second, &current));
    assert_eq!(held.at.instant, started);
    assert_eq!(held.store.info.finalized_number, 0);
    assert_eq!(held.ready_transactions, 3);
    assert_eq!(held.sync.num_peers, 1);
    assert_eq!(held.target(), Some(200));
    assert_eq!(held.network.num_connected_peers, 3);
    assert_eq!(held.network.total_bytes_inbound, 4_096);
    assert_eq!(held.waiting, Some(17));
    assert!(held.warp.is_none());
    assert_eq!(held.counts, crate::backfill::Counts::default());
    assert_eq!(current.at.instant, started + Duration::from_secs(1));
    assert_eq!(current.store.info.finalized_number, 1);
    assert_eq!(current.ready_transactions, 5);
    assert_eq!(current.sync.num_peers, 2);
    assert_eq!(current.target(), None);
    assert_eq!(current.network.num_connected_peers, 4);
    assert_eq!(current.network.total_bytes_inbound, 8_192);
    assert_eq!(current.waiting, None);
    assert!(matches!(current.warp.as_ref(), Some(Warping::Unproven)));
    assert_eq!(current.counts, counts);
    assert_eq!(Arc::strong_count(&store), owners);
    drop(published);
    assert_matches!(latest.has_changed(), Err(_));
}

#[test]
fn execution_lines_project_completed_status() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the publication clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let (executing, execution) = tokio::sync::watch::channel(Some(Arc::new(worker::Status {
        validated: Some(17),
        trust: Trust::Warp,
        paused: false,
        slots: crate::execution::Status {
            receiving: 1,
            running: 2,
            waiting: 3,
            refused: Vec::new(),
        },
    })));
    let first = Status {
        at: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        started: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        store: metrics::Status::capture(&store),
        ready_transactions: 0,
        sync: following(100, None, 1).sync,
        network: NetworkStatus {
            num_connected_peers: 1,
            total_bytes_inbound: 0,
            total_bytes_outbound: 0,
        },
        warp: None,
        waiting: None,
        counts: crate::backfill::Counts::default(),
        execution: execution.borrow().clone(),
        executing: None,
        announced: None,
        disconnects: (0, None),
        rate: None,
        eta_ms: None,
    };
    let mut informant = Informant::new(first.at.instant);
    let render = |informant: &mut Informant, status: &Status| {
        capture(|| {
            informant.execution(status.execution.as_ref());
        })
    };
    assert_eq!(
        render(&mut informant, &first),
        "DEBUG shukuzo::sync: Execution validated=17 finality=\"warp\" receiving=1 running=2 \
         waiting=3 paused=false\n"
    );

    let next = Arc::new(worker::Status {
        validated: Some(32),
        trust: Trust::Fold { through: 32 },
        paused: true,
        slots: crate::execution::Status {
            receiving: 0,
            running: 1,
            waiting: 4,
            refused: vec![Arc::new(crate::execution::Refusal {
                span: crate::execution::Span::new(
                    store.chain(),
                    0,
                    store.chain().blocks_per_file() - 1,
                )
                .unwrap(),
                block: 19,
                cause: "state root mismatch".to_owned(),
            })],
        },
    });
    let _ = executing.send_replace(Some(Arc::clone(&next)));
    assert_eq!(render(&mut informant, &first), "");
    assert_eq!(first.execution.as_ref().unwrap().validated, Some(17));
    let second = Status {
        at: Moment { instant: started + Duration::from_secs(1), wall: SystemTime::UNIX_EPOCH },
        started: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        store: metrics::Status::capture(&store),
        ready_transactions: 0,
        sync: following(100, None, 1).sync,
        network: NetworkStatus {
            num_connected_peers: 1,
            total_bytes_inbound: 0,
            total_bytes_outbound: 0,
        },
        warp: None,
        waiting: None,
        counts: crate::backfill::Counts::default(),
        execution: execution.borrow().clone(),
        executing: None,
        announced: None,
        disconnects: (0, None),
        rate: None,
        eta_ms: None,
    };
    assert_eq!(
        render(&mut informant, &second),
        "DEBUG shukuzo::sync: Execution validated=32 finality=\"checked\" through=32 receiving=0 \
         running=1 waiting=4 paused=true\n"
    );
    assert_eq!(second.execution.as_ref().unwrap().slots.refused[0].block, 19);
    assert_eq!(render(&mut informant, &second), "");

    let mut counts = next.as_ref().clone();
    counts.slots.running = 0;
    let counts = Arc::new(counts);
    assert_eq!(
        capture(|| {
            informant.execution(Some(&counts));
        }),
        "DEBUG shukuzo::sync: Execution validated=32 finality=\"checked\" through=32 receiving=0 \
         running=0 waiting=4 paused=true\n"
    );
}

#[test]
fn sync_rate_follows_sampled_best_without_import_notifications() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the sampled progress clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    let best = 8_868_352;
    let target = Some(8_874_496);
    let _ =
        following_tick(&mut informant, &store, started, &following(best, target, 1), true, None);
    for (seconds, best, rate) in [(60, best + 70, "1.17"), (120, best + 210, "2.33")] {
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(seconds),
            &following(best, target, 1),
            true,
            None,
        );
        let status = status(&events);
        assert!(carries(status, "phase=\"sync\""), "{events:?}");
        assert!(carries(status, &format!("best={best}")), "{events:?}");
        assert!(carries(status, &format!("finalized={}", best - 2)), "{events:?}");
        assert!(carries(status, &format!("rate={rate}")), "{events:?}");
    }
}

#[test]
fn sync_heartbeat_rate_includes_blocks_between_ticks() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the sampled progress clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    let initial = 8_868_352;
    let target = 8_874_496;
    let mut best = initial;
    let mut capacity = None;
    for second in 0..=180 {
        if second > 0 && second <= 120 && (second - 1) % 6 == 0 {
            best += 7;
        }
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(second),
            &following(best, Some(target), 1),
            true,
            None,
        );
        let samples = &informant.catchup.as_ref().unwrap().samples;
        assert!(samples.len() <= crate::informant::RATE_SAMPLES);
        assert_eq!(samples.capacity(), *capacity.get_or_insert(samples.capacity()));
        if second > 0 && second % 60 == 0 {
            assert_eq!(samples.len(), crate::informant::RATE_SAMPLES);
            let line = status(&events);
            assert_eq!(best, initial + 70 * (second.min(120) / 60) as u32);
            assert!(carries(line, "phase=\"sync\""), "{events:?}");
            if second <= 120 {
                assert!(carries(line, "rate=1.17"), "at {second} seconds: {events:?}");
                assert!(
                    carries(line, &format!("eta_ms={}", u64::from(target - best) * 60_000 / 70)),
                    "at {second} seconds: {events:?}"
                );
            } else {
                assert!(carries(line, "rate=0.00"), "{events:?}");
                assert!(!line.contains(" eta_ms="), "{events:?}");
            }
        }
    }
}

#[test]
fn sampled_best_progress_prevents_an_import_stall() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the sampled progress clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    for (seconds, best, stalled) in [
        (0, 8_868_352, false),
        (30, 8_868_387, false),
        (60, 8_868_422, false),
        (90, 8_868_457, false),
        (149, 8_868_457, false),
        (150, 8_868_457, true),
        (210, 8_868_457, false),
    ] {
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(seconds),
            &following(best, Some(8_874_496), 1),
            true,
            None,
        );
        assert_eq!(
            events.iter().any(|event| event.contains(": Stalled ")),
            stalled,
            "at {seconds} seconds: {events:?}"
        );
    }
}

#[tokio::test]
async fn announced_sync_target_remains_visible_after_peer_disconnection() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the sync observation clock")]
    let started = Instant::now();
    let (_directory, store, partial) = import_client();
    let tasks = {
        let partial = partial;
        let mut informant = Informant::new(started);
        let best = 8_867_448;
        let target = 8_874_496;
        let provider = NetworkServiceProvider::new();
        let downloader = sc_network_sync::block_request_handler::BlockRequestHandler::<
            Block,
            service::Client,
        >::new::<Litep2pNetworkBackend>(
            provider.handle(),
            &sc_network::config::ProtocolId::from("status"),
            None,
            Arc::clone(&partial.parts.client),
            1,
        )
        .downloader;
        let requests = Arc::new(
            shukuzo_store::execution::Requests::open(
                Arc::clone(&store),
                service::STATE_REQUEST_CACHE_BYTES,
            )
            .unwrap(),
        );
        let downloader = crate::request::Downloader::new(downloader, Arc::clone(&store), requests);
        let sdk = sc_network_sync::strategy::chain_sync::ChainSync::new(
            sc_network_sync::strategy::chain_sync::ChainSyncMode::Full,
            Arc::clone(&partial.parts.client),
            5,
            64,
            "/state/2".into(),
            downloader.clone(),
            None,
            core::iter::empty(),
        )
        .unwrap();
        let mut strategy = crate::warp::Strategy::new(
            Box::new(sdk),
            Arc::clone(&store),
            downloader,
            crate::warp::Mode::Full,
        );
        let announced = strategy.announcements();
        let peer = sc_network::PeerId::random();
        let hash = H256::repeat_byte(9);
        strategy.add_peer(peer, hash, target);
        let initial = Following {
            info: following(best, None, 1).info,
            sync: strategy.status(),
            target: announced.borrow().map(|(_, height)| height),
        };
        let _ = following_tick(
            &mut informant,
            &store,
            started,
            &initial,
            strategy.is_major_syncing(),
            None,
        );
        strategy.remove_peer(&peer);
        assert_eq!(strategy.status().best_seen_block, None);
        assert!(!strategy.is_major_syncing());
        let disconnected = Following {
            info: following(best, None, 0).info,
            sync: strategy.status(),
            target: announced.borrow().map(|(_, height)| height),
        };
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(5),
            &disconnected,
            strategy.is_major_syncing(),
            None,
        );
        let line = status(&events);
        assert!(carries(line, "phase=\"sync\""), "{events:?}");
        assert!(carries(line, &format!("target={target}")), "{events:?}");
        assert!(carries(line, "remaining=7048"), "{events:?}");
        assert!(carries(line, "peers=0"), "{events:?}");
        assert!(line.contains("reason=\"no connected sync peers\""), "{events:?}");
        strategy.update_chain_info(&hash, target);
        strategy.add_peer(peer, store.chain().genesis_hash(), 0);
        assert_eq!(*announced.borrow(), Some((peer, target)));
        assert!(!strategy.is_major_syncing());
        let reached = Following {
            info: following(target, None, 1).info,
            sync: strategy.status(),
            target: announced.borrow().map(|(_, height)| height),
        };
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(10),
            &reached,
            strategy.is_major_syncing(),
            None,
        );
        assert!(carries(status(&events), "phase=\"live\""), "{events:?}");
        partial.task_manager
    };
    shukuzo_test_support::service::shutdown(tasks).await;
}

#[test]
fn local_reputation_disconnect_is_named_once_from_the_publication() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the publication clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let (reported, reports) = tokio::sync::watch::channel((0, None));
    let snapshot = |seconds| Status {
        at: Moment {
            instant: started + Duration::from_secs(seconds),
            wall: SystemTime::UNIX_EPOCH,
        },
        started: Moment { instant: started, wall: SystemTime::UNIX_EPOCH },
        store: metrics::Status::capture(&store),
        ready_transactions: 0,
        sync: following(2, None, 0).sync,
        network: NetworkStatus {
            num_connected_peers: 0,
            total_bytes_inbound: 0,
            total_bytes_outbound: 0,
        },
        warp: None,
        waiting: None,
        counts: crate::backfill::Counts::default(),
        execution: None,
        executing: None,
        announced: Some(17),
        disconnects: reports.borrow().clone(),
        rate: None,
        eta_ms: None,
    };
    let mut first = snapshot(0);
    let mut informant = Informant::new(first.at.instant);
    let render = |informant: &mut Informant, status: &mut Status| -> Vec<String> {
        capture(|| {
            informant.observed(status, || (Vec::new(), Vec::new()));
        })
        .lines()
        .map(String::from)
        .collect()
    };
    let before = render(&mut informant, &mut first);
    assert!(!before.iter().any(|event| event.contains(": Disconnecting ")));
    let peer = sc_network::PeerId::random();
    let _ = reported.send_replace((
        3,
        Some(BadPeer(peer, sc_network::ReputationChange::new_fatal("Genesis mismatch"))),
    ));
    let mut next = snapshot(5);
    assert_eq!(first.disconnects.0, 0);
    let events = render(&mut informant, &mut next);
    let warnings: Vec<_> =
        events.iter().filter(|event| event.contains(": Disconnecting ")).collect();
    assert_eq!(
        warnings,
        [&format!(
            "DEBUG shukuzo::network: Disconnecting reports=3 peer=\"{peer}\" \
             reason=\"Genesis mismatch\""
        )],
        "{events:?}"
    );
    assert!(carries(status(&events), "target=17"), "{events:?}");
    let mut later = snapshot(10);
    for events in [render(&mut informant, &mut next), render(&mut informant, &mut later)] {
        assert!(!events.iter().any(|event| event.contains(": Disconnecting ")), "{events:?}");
    }
}

#[tokio::test]
async fn ordinary_import_progress_receives_no_catchup_summary() {
    use sc_client_api::client::BlockImportNotification;

    #[expect(clippy::disallowed_methods, reason = "the test owns the sync observation clock")]
    let started = Instant::now();
    let (_directory, store, partial) = import_client();
    let tasks = {
        let partial = partial;
        let (unpinning, _unpins) = sc_utils::mpsc::tracing_unbounded("import-notifications", 1);
        let notification = |number, origin| {
            let header = history::header(number, H256::zero(), H256::zero());
            BlockImportNotification::new(
                header.hash(),
                origin,
                header,
                true,
                None,
                unpinning.clone(),
            )
        };
        for (major, last, notify) in
            [(false, 100, false), (true, 100, false), (true, 120, true), (true, 120, false)]
        {
            let mut informant = Informant::new(started);
            let _ = following_tick(
                &mut informant,
                &store,
                started,
                &following(100, Some(last + 1), 1),
                major,
                None,
            );
            let suppressed = capture(|| {
                if notify && !major {
                    for number in 101..=last {
                        informant.imported(
                            started,
                            &notification(number, sp_consensus::BlockOrigin::NetworkInitialSync),
                            &partial.parts.client,
                        );
                    }
                }
            });
            assert!(suppressed.is_empty(), "{suppressed}");
            let ordinary = capture(|| {
                informant.imported(
                    started + Duration::from_secs(1),
                    &notification(last + 1, sp_consensus::BlockOrigin::NetworkBroadcast),
                    &partial.parts.client,
                );
            });
            let mut events: Vec<String> = ordinary.lines().map(String::from).collect();
            events.extend(following_tick(
                &mut informant,
                &store,
                started + Duration::from_secs(2),
                &following(last + 1, None, 1),
                false,
                None,
            ));
            let imports: Vec<_> =
                events.iter().filter(|event| event.contains(": Imported ")).collect();
            assert_eq!(imports.len(), 1 + usize::from(last > 100), "{events:?}");
            if last > 100 {
                assert!(
                    imports[0].ends_with(&format!(
                        ": Imported blocks={} block={last} ms=1000",
                        last - 100
                    )),
                    "{events:?}"
                );
            }
            let ordinary = imports.last().unwrap();
            assert!(
                ordinary.contains(&format!(": Imported block={} hash=\"0x", last + 1)),
                "{events:?}"
            );
        }
        partial.task_manager
    };
    shukuzo_test_support::service::shutdown(tasks).await;
}

#[test]
fn catchup_summary_starts_at_major_sync() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the sync observation clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    for (seconds, best, major) in [(0, 100, false), (1, 101, true)] {
        let _ = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(seconds),
            &following(best, Some(103), 1),
            major,
            None,
        );
    }
    let events = following_tick(
        &mut informant,
        &store,
        started + Duration::from_secs(2),
        &following(103, None, 1),
        false,
        None,
    );
    let summary = events.iter().find(|event| event.contains(": Imported ")).unwrap();
    assert!(summary.contains(": Imported blocks=2 block=103 "), "{events:?}");
}

#[test]
fn status_names_the_missing_peer_or_unserved_block() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the peer wait observation clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    for (peers, waiting, reason) in [
        (0, None, "no connected sync peers"),
        (1, Some(8_867_447), "waiting for a peer serving block #8867447"),
    ] {
        let mut informant = Informant::new(started);
        let initial = following_tick(
            &mut informant,
            &store,
            started,
            &following(8_867_448, None, peers),
            false,
            waiting,
        );
        assert!(!initial.iter().any(|event| event.contains(": Status ")), "{initial:?}");
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(5),
            &following(8_867_448, None, peers),
            false,
            waiting,
        );
        let line = status(&events);
        assert!(!carries(line, "phase=\"live\""), "{events:?}");
        assert!(line.contains(&format!("reason={reason:?}")), "{events:?}");
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(10),
            &following(8_867_448, Some(8_867_448), 1),
            false,
            None,
        );
        assert!(carries(status(&events), "phase=\"live\""), "{events:?}");
    }
}

/// The status line names the store's hold as its reason at every interval, whichever hold it
/// is, with no separate line for the hold and no stall warning while it stands.
#[test]
fn status_names_the_stores_hold_at_every_interval() {
    let started = Moment::now().instant;
    let (_directory, store, _) = crate::tests::closing_store();
    let code = shukuzo_store::ImportHold::Code(shukuzo_store::Unsupported {
        block: 8_867_449,
        code: Arc::new(shukuzo_executor::Unpreparable::new(vec![String::from(
            "env:ext_probe_missing_version_1",
        )])),
    });
    let branch = shukuzo_store::ImportHold::Branch(shukuzo_store::BelowCommitted {
        block: 8_867_400,
        branch: 8_867_399,
        committed: 8_867_448,
    });
    for (hold, reason) in [
        (
            code,
            "block #8,867,449 runs code that needs host function env:ext_probe_missing_version_1, \
             which this Shukuzo lacks; a newer Shukuzo runs it",
        ),
        (
            branch,
            "#8,867,400 branches at #8,867,399 below committed #8,867,448; if the network \
             finalized that chain, sync into a new base path",
        ),
    ] {
        let mut informant = Informant::new(started);
        for (seconds, major) in
            [(0, false), (5, false), (60, false), (150, false), (210, true), (400, false)]
        {
            let mut observed = observation(
                &store,
                &Moment {
                    instant: started + Duration::from_secs(seconds),
                    wall: SystemTime::UNIX_EPOCH,
                },
                &following(8_867_448, Some(8_867_460), 3),
                &Activity { major, warp: None, waiting: None },
            );
            observed.store.held = Some(hold.clone());
            let events: Vec<String> = capture(|| {
                informant.observed(&mut observed, || (Vec::new(), Vec::new()));
            })
            .lines()
            .map(String::from)
            .collect();
            if seconds == 0 {
                assert!(
                    !events.iter().any(|event| event.contains(": Status ")),
                    "at 0 seconds: {events:?}"
                );
                continue;
            }
            let line = status(&events);
            assert!(!carries(line, "phase=\"live\""), "at {seconds} seconds: {events:?}");
            assert!(
                line.contains(&format!(" reason={reason:?}")),
                "at {seconds} seconds: {events:?}"
            );
            assert!(
                !events
                    .iter()
                    .any(|event| event.contains(": Stalled ") || event.contains(": Finality ")),
                "at {seconds} seconds: {events:?}"
            );
        }
    }
}

#[test]
fn sampled_best_progress_rearms_the_stall_warning() {
    #[expect(clippy::disallowed_methods, reason = "the test owns the sampled progress clock")]
    let started = Instant::now();
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    for (seconds, best, stalled) in [
        (0, 10, false),
        (59, 11, false),
        (60, 11, false),
        (118, 11, false),
        (119, 11, true),
        (120, 12, false),
        (179, 12, false),
        (180, 12, true),
        (240, 12, false),
    ] {
        let events = following_tick(
            &mut informant,
            &store,
            started + Duration::from_secs(seconds),
            &following(best, None, 1),
            false,
            None,
        );
        assert_eq!(
            events.iter().filter(|event| event.contains(": Stalled ")).count(),
            usize::from(stalled),
            "at {seconds} seconds: {events:?}"
        );
    }
}

#[test]
fn executing_block_suppresses_stall_and_shows_in_sync_status() {
    let started = Moment::now().instant;
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    let exec_start = started + Duration::from_secs(5);
    for (seconds, executing, expected_stalled) in [
        (0, None, false),
        (10, Some((101, exec_start)), false),
        (70, Some((101, exec_start)), false),
        (125, Some((101, exec_start)), false),
        (184, None, false),
        (185, None, true),
        (245, None, false),
    ] {
        let at = started + Duration::from_secs(seconds);
        let mut observed = observation(
            &store,
            &Moment { instant: at, wall: SystemTime::UNIX_EPOCH },
            &following(100, Some(200), 2),
            &Activity { major: true, warp: None, waiting: None },
        );
        observed.executing = executing;
        let events: Vec<String> = capture(|| {
            informant.observed(&mut observed, || (Vec::new(), Vec::new()));
        })
        .lines()
        .map(String::from)
        .collect();
        assert_eq!(
            events.iter().any(|event| event.contains(": Stalled ")),
            expected_stalled,
            "at {seconds} seconds: {events:?}"
        );
        if let Some(line) = events.iter().find(|event| event.contains(": Status ")) {
            assert!(carries(line, "finalized=98"), "{events:?}");
            match executing {
                Some((block, since)) => {
                    assert!(carries(line, &format!("executing={block}")), "{events:?}");
                    let elapsed = crate::informant::millis(at, since);
                    assert!(carries(line, &format!("executing_ms={elapsed}")), "{events:?}");
                }
                None => {
                    assert!(!line.contains(" executing="), "{events:?}");
                    assert!(!line.contains(" executing_ms="), "{events:?}");
                }
            }
        }
    }
}

#[test]
fn sub_unit_sync_rate_keeps_precision_and_raw_delta_eta() {
    let started = Moment::now().instant;
    let (_directory, store, _) = crate::tests::closing_store();
    let mut informant = Informant::new(started);
    let _ =
        following_tick(&mut informant, &store, started, &following(100, Some(201), 1), true, None);
    let events = following_tick(
        &mut informant,
        &store,
        started + Duration::from_secs(60),
        &following(101, Some(201), 1),
        true,
        None,
    );
    let line = status(&events);
    assert!(carries(line, "rate=0.02"), "{events:?}");
    assert!(carries(line, "eta_ms=6000000"), "{events:?}");
}
