use core::sync::atomic::{AtomicBool, AtomicUsize};
use core::time::Duration;
use std::sync::Arc;

use sc_cli::SubstrateCli as _;
use sc_client_api::HeaderBackend as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_test_support::{generated, history, justification};
use shukuzo_test_utils::wait;
use sp_core::Pair as _;

use crate::service::engines::{LiveEngines, historical_parts};

/// Completing a span records its final partial range before releasing its execution slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_worker_records_its_terminal_partial_range() {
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
    let mut headers = vec![store.chain().genesis().clone()];
    let signer = sp_consensus_aura::sr25519::AuthorityPair::from_seed(&generated::SEED);
    for number in 1u64..=2 {
        let mut header = history::child(headers.last().unwrap(), headers[0].state_root);
        header.digest.push(sp_runtime::DigestItem::PreRuntime(
            sp_consensus_aura::AURA_ENGINE_ID,
            parity_scale_codec::Encode::encode(&number),
        ));
        header.digest.push(sp_runtime::DigestItem::Seal(
            sp_consensus_aura::AURA_ENGINE_ID,
            parity_scale_codec::Encode::encode(&signer.sign(header.hash().as_bytes())),
        ));
        headers.push(header);
    }
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: headers[2].clone(),
            justification: justification::justification(&headers[2], &[signer], 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage.clone(), sp_storage::StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[2].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[..2].iter().rev().cloned().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
    let tasks = {
        let partial =
            crate::service::new_partial(&config, Arc::clone(&store), storage.clone(), None)
                .unwrap();
        let before = partial.parts.client.info();
        let code = storage.top[sp_storage::well_known_keys::CODE].clone();
        let spawn = partial.task_manager.spawn_handle();
        let offchain = sc_transaction_pool_api::OffchainTransactionPoolFactory::new(Arc::clone(
            &partial.parts.transaction_pool,
        ));
        let constructing = Arc::clone(&store);
        let client_config = crate::service::client_config(&config, store.chain());
        let metrics = config.prometheus_registry().cloned();
        #[expect(
            clippy::result_large_err,
            reason = "the execution factory uses the SDK service error"
        )]
        let make = move |backend: Arc<shukuzo_store::execution::Backend>| {
            let client = crate::service::execution(
                &client_config,
                metrics.as_ref(),
                &constructing,
                Arc::clone(&backend),
                Box::new(spawn.clone()),
            )?;
            historical_parts(
                &constructing,
                client,
                &backend,
                offchain.clone(),
                crate::service::EXECUTION_CACHE_BYTES,
            )
        };
        let network = shukuzo_test_support::network::peer(&store.chain().genesis_hash());
        let protocol = crate::execution::state::protocol(
            &sc_network::config::ProtocolId::from("execution-test"),
            &store.chain().genesis_hash(),
            None,
        );
        let (commands, _commands) = sc_utils::mpsc::tracing_unbounded("execution-test", 1);
        let sync = Arc::new(sc_network_sync::SyncingService::<shukuzo_core::block::Block>::new(
            commands,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
        ));
        let (events, peers) = futures::channel::mpsc::channel(1);
        let (_logging, written) =
            crate::cli::logging::tests::collecting(crate::cli::logging::Mode::Json);
        let (published, execution) = tokio::sync::watch::channel(None);
        let driver = crate::execution::worker(
            Arc::clone(&store),
            crate::execution::worker::Setup {
                slots: core::num::NonZeroUsize::new(1).unwrap(),
                genesis: Arc::new(storage),
                sync,
                clock: tokio::time::interval(Duration::from_secs(1)),
            },
            crate::execution::worker::Wire {
                network: Arc::clone(network.network()),
                protocol,
                parallel: 1,
                requests: Arc::new(
                    shukuzo_store::execution::Requests::open(
                        Arc::clone(&store),
                        crate::service::STATE_REQUEST_CACHE_BYTES,
                    )
                    .unwrap(),
                ),
            },
            peers,
            make,
            published,
        );
        tokio::pin!(driver);
        wait::value(
            "historical execution reports its validated boundary",
            shukuzo_test_utils::process::PROGRESS,
            &written,
            async {
                format!("execution worker ended before validation: {:?}", driver.as_mut().await)
            },
            futures::future::poll_fn(|_| {
                let events = written()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .collect::<Vec<_>>();
                assert!(!events.iter().any(|event| event["cause"].is_string()), "{}", written());
                if execution
                    .borrow()
                    .as_ref()
                    .is_some_and(|status| status.validated == Some(2) && status.slots.running == 0)
                {
                    core::task::Poll::Ready(())
                } else {
                    core::task::Poll::Pending
                }
            }),
        )
        .await;
        assert_eq!(store.validated().unwrap(), Some(2));
        assert!(store.capture().unwrap().records().any(
            |shukuzo_store::testing::RecordEntry { kind, from: _, record }| *kind
                == shukuzo_store::file::Kind::Chain(shukuzo_store::file::Chain::Merkle)
                && record.range == shukuzo_store::file::Range::Changes(1..=2)
        ));
        let state = partial.parts.client.state_at(headers[1].hash()).unwrap();
        assert_eq!(
            sp_state_machine::Backend::storage(&state, sp_storage::well_known_keys::CODE).unwrap(),
            Some(code)
        );
        drop(state);
        assert_eq!(partial.parts.client.info().best_hash, before.best_hash);
        assert_eq!(partial.parts.client.info().finalized_hash, before.finalized_hash);
        drop(events);
        wait::completed("the execution worker ends", driver).await.unwrap();
        partial.task_manager
    };
    shukuzo_test_support::service::shutdown(tasks).await;
}

impl LiveEngines {
    pub(crate) fn babe_snapshot(&self) -> (usize, bool) {
        (self.babe.built.lock().len(), self.babe.chain.get().is_some())
    }
}
