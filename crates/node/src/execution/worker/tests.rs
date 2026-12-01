use core::assert_matches;
use core::num::{NonZeroU32, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt as _;
use std::sync::{Arc, mpsc};

use clap::CommandFactory as _;
use futures::{SinkExt as _, StreamExt as _};
use sc_cli::SubstrateCli as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_consensus::{BlockCheckParams, BlockImport, BlockImportParams, ImportResult, Verifier};
use sc_network::service::traits::RequestResponseConfig as _;
use sc_network_sync::{SyncEvent, SyncingService};
use shukuzo_core::block::Block;
use shukuzo_test_support::{generated, history, justification};
use shukuzo_test_utils::wait;
use sp_blockchain::HeaderBackend as _;
use sp_core::Pair as _;
use sp_state_machine::backend::AsTrieBackend as _;
use sp_storage::StateVersion;
use tracing::instrument::WithSubscriber as _;

use crate::execution::state::tests::{answer, config, connect};
use crate::execution::worker::{Setup, Wire, ancestry, ancestry_from, serial, worker};
use crate::execution::{Connection, ExecutionError, Import, Scheduler, Span, Step};
use shukuzo_test_support::network::request_peer;

enum Never {}

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Never {
    async fn verify(
        &self,
        _: BlockImportParams<Block>,
    ) -> Result<BlockImportParams<Block>, String> {
        match *self {}
    }
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Never {
    type Error = sp_consensus::Error;

    async fn check_block(&self, _: BlockCheckParams<Block>) -> Result<ImportResult, Self::Error> {
        match *self {}
    }

    async fn import_block(&self, _: BlockImportParams<Block>) -> Result<ImportResult, Self::Error> {
        match *self {}
    }
}

#[derive(Clone)]
struct Verified(Import, Option<u32>);

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Verified {
    async fn verify(
        &self,
        mut block: BlockImportParams<Block>,
    ) -> Result<BlockImportParams<Block>, String> {
        block.state_action = sc_consensus::StateAction::Execute;
        if self.1 == Some(block.header.number) {
            return Err("bad authenticated seal".to_owned());
        }
        Ok(block)
    }
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Verified {
    type Error = sp_consensus::Error;
    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.0.check_block(block).await
    }
    async fn import_block(
        &self,
        block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.0.import_block(block).await
    }
}

#[derive(Clone)]
struct Joining(Import);

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Joining {
    async fn verify(
        &self,
        mut block: BlockImportParams<Block>,
    ) -> Result<BlockImportParams<Block>, String> {
        block.state_action = sc_consensus::StateAction::Execute;
        Ok(block)
    }
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Joining {
    type Error = sp_consensus::Error;
    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.0.check_block(block).await
    }
    async fn import_block(
        &self,
        block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        let last = block.header.number == 31;
        let result = self.0.import_block(block).await?;
        if last {
            println!("JOIN_READY");
            std::io::stdout().flush().unwrap();
            let (_hold, killed) = mpsc::sync_channel::<()>(0);
            wait::receive("the parent kills the joining child", &killed).unwrap();
            panic!("the parent did not kill the joining child");
        }
        Ok(result)
    }
}

#[derive(Clone)]
struct Executing(Import);

#[jsonrpsee::core::async_trait]
impl Verifier<Block> for Executing {
    async fn verify(
        &self,
        mut block: BlockImportParams<Block>,
    ) -> Result<BlockImportParams<Block>, String> {
        block.state_action = sc_consensus::StateAction::Execute;
        Ok(block)
    }
}

#[jsonrpsee::core::async_trait]
impl BlockImport<Block> for Executing {
    type Error = sp_consensus::Error;
    async fn check_block(
        &self,
        block: BlockCheckParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.0.check_block(block).await
    }
    async fn import_block(
        &self,
        block: BlockImportParams<Block>,
    ) -> Result<ImportResult, Self::Error> {
        self.0.import_block(block).await
    }
}

/// A held state response cannot stop status, head pause updates, peer changes or shutdown.
#[tokio::test]
async fn historical_reception_keeps_worker_events_live() {
    reception_keeps_worker_events_live(false).await;
}

/// A checked seed behind a sliding floor is retired before the worker receives at the floor.
#[tokio::test]
async fn pruned_scratch_does_not_stop_worker() {
    reception_keeps_worker_events_live(true).await;
}

async fn reception_keeps_worker_events_live(saved: bool) {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let (chain, storage) = shukuzo_store::chain::Request::new(
        &document,
        &crate::tests::executor(),
        NonZeroU32::new(32),
    )
    .unwrap();
    let store = shukuzo_store::Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(shukuzo_store::pruning::Pruning {
            states: NonZeroU32::new(if saved { 4 } else { 2 }),
            blocks: NonZeroU32::new(if saved { 4 } else { 2 }),
        }),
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
    let first = history::child(store.chain().genesis(), store.chain().genesis().state_root);
    let mut ancestors = vec![store.chain().genesis().clone(), first.clone()];
    if saved {
        for _ in 0..2 {
            let parent = ancestors.last().unwrap();
            ancestors.push(history::child(parent, parent.state_root));
        }
    }
    let parent = ancestors.last().unwrap();
    let target = history::child(parent, parent.state_root);
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification::justification(&target, &[signer], 1, 0),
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
        ancestors.into_iter().rev().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
    assert_eq!(store.window().start, 1);
    let scratch = if saved {
        let source = store.state().unwrap();
        let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            source.as_trie_backend(),
            usize::MAX,
            &[],
        )
        .unwrap();
        drop(source);
        let backend = shukuzo_store::execution::Backend::received(Arc::clone(&store), 1)
            .unwrap()
            .unwrap()
            .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
            .unwrap();
        let run = shukuzo_store::execution::Run::new(
            Arc::clone(&backend),
            crate::service::EXECUTION_CACHE_BYTES,
        )
        .unwrap();
        let path = backend.scratch_directory().unwrap();
        drop((run, backend));
        let header = history::child(&target, target.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, target.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        assert_eq!(store.window().start, 2);
        Some(path)
    } else {
        None
    };
    let genesis = store.chain().genesis_hash();
    let (old_config, old_requests) = config(genesis);
    let protocol = old_config.protocol_name().clone();
    let old = request_peer(&genesis, &[], old_config);
    let (new_config, new_requests) = config(genesis);
    let new = request_peer(&genesis, &[], new_config);
    let receiver = request_peer(&genesis, &[&old, &new], config(genesis).0);
    connect(&receiver, &old, &protocol, &old_requests).await;
    connect(&receiver, &new, &protocol, &new_requests).await;
    let major = Arc::new(AtomicBool::new(false));
    let (commands, _commands) = sc_utils::mpsc::tracing_unbounded("execution-test", 1);
    let sync = Arc::new(SyncingService::<Block>::new(
        commands,
        Arc::new(AtomicUsize::new(2)),
        Arc::clone(&major),
    ));
    let (mut events, peers) = futures::channel::mpsc::channel(4);
    let (noticed, acknowledged) = tokio::sync::oneshot::channel();
    let mut noticed = Some(noticed);
    let new_peer = new.network().local_peer_id();
    let peers = peers.inspect(move |event| {
        if matches!(event, SyncEvent::PeerConnected(peer) if *peer == new_peer) {
            noticed.take().expect("one connection").send(()).unwrap();
        }
    });
    events.send(SyncEvent::PeerConnected(old.network().local_peer_id())).await.unwrap();
    let (logging, written) =
        crate::cli::logging::tests::collecting(crate::cli::logging::Mode::Json);
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    drop(logging);
    #[expect(clippy::result_large_err, reason = "the execution factory uses the SDK service error")]
    let make = |_| -> Result<(Never, Import), sc_service::Error> { panic!("the response is held") };
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let (published, execution) = tokio::sync::watch::channel(None);
    let timeout = config(store.chain().genesis_hash()).0.request_timeout;
    let driver = worker(
        store,
        Setup {
            slots: NonZeroUsize::new(1).unwrap(),
            genesis: storage,
            sync,
            clock: tokio::time::interval(Duration::from_secs(1)),
        },
        Wire {
            network: Arc::clone(receiver.network()),
            protocol: (protocol, timeout),
            parallel: 1,
            requests,
        },
        peers,
        make,
        published,
    )
    .with_subscriber(dispatch);
    tokio::pin!(driver);
    let request = wait::value(
        "the old peer receives the execution worker's state request",
        shukuzo_test_utils::process::PROGRESS,
        || "no state request received".to_owned(),
        async { format!("execution worker ended: {:?}", driver.as_mut().await) },
        old_requests.recv(),
    )
    .await
    .unwrap();
    assert!(
        written().lines().all(|line| {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            event["message"] != "Execution" || event.get("paused").is_none()
        }),
        "periodic execution lines must come from published status: {}",
        written()
    );
    if let Some(scratch) = scratch {
        assert!(!scratch.exists(), "obsolete checked scratch was not retired");
    }
    let before_pause = execution.borrow().clone().unwrap();
    assert!(!before_pause.paused);
    tokio::time::pause();
    major.store(true, Ordering::Relaxed);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    wait::value(
        "the execution worker reports that it paused",
        Duration::from_secs(5),
        &written,
        async { format!("execution worker ended before pausing: {:?}", driver.as_mut().await) },
        futures::future::poll_fn(|_| {
            if execution.borrow().as_ref().is_some_and(|status| status.paused) {
                core::task::Poll::Ready(())
            } else {
                core::task::Poll::Pending
            }
        }),
    )
    .await;
    let status = execution.borrow().clone().unwrap();
    assert!(status.paused);
    assert_eq!(status.slots.receiving, 1);
    assert!(!before_pause.paused);
    assert!(!written().contains("\"paused\""), "{}", written());
    events.send(SyncEvent::PeerDisconnected(old.network().local_peer_id())).await.unwrap();
    events.send(SyncEvent::PeerConnected(new.network().local_peer_id())).await.unwrap();
    wait::value(
        "the execution worker observes the new peer",
        shukuzo_test_utils::process::PROGRESS,
        || "the new peer is not acknowledged".to_owned(),
        async {
            format!("execution worker ended before peer changes: {:?}", driver.as_mut().await)
        },
        acknowledged,
    )
    .await
    .unwrap();
    let payload = request.payload.clone();
    answer(request, Err(()));
    let request = wait::value(
        "the new peer receives the execution worker's state request",
        shukuzo_test_utils::process::PROGRESS,
        || "no state request received".to_owned(),
        async { format!("execution worker ended: {:?}", driver.as_mut().await) },
        new_requests.recv(),
    )
    .await
    .unwrap();
    assert_eq!(request.payload, payload);
    assert_matches!(old_requests.try_recv(), Err(async_channel::TryRecvError::Empty));
    drop(events);
    wait::completed("the execution worker ends", driver).await.unwrap();
    drop(request);
}

/// A failed spill write is a storage failure whose saved scratch waits for restart.
#[tokio::test]
async fn spill_write_failure_leaves_the_span_stopped() {
    failed_execution(true).await;
}

/// Refusing a later authenticated block leaves every earlier closed range readable.
#[tokio::test]
async fn execution_refusals_keep_closed_ranges() {
    failed_execution(false).await;
}

async fn failed_execution(spill_failure: bool) {
    let directory = shukuzo_test_utils::directory::scratch();
    let end = if spill_failure { 1 } else { 32 };
    let (store, backend, recording, headers, _tasks) = configured_execution(directory.path(), end);
    let spill = std::fs::read_dir(backend.scratch_directory().unwrap().join("spill"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    if spill_failure {
        std::fs::remove_dir(&spill).unwrap();
        std::fs::write(&spill, b"not a directory").unwrap();
    }
    let schedule = Scheduler::new(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: 0, end },
        Arc::clone(store.chain()),
    );
    schedule.available(&[[headers[0].clone(), headers[1].clone()]]);
    let run = schedule.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
    #[expect(clippy::result_large_err, reason = "the execution factory uses the SDK service error")]
    let make = move |_| -> Result<_, sc_service::Error> {
        Ok((
            Verified(recording.clone(), if !spill_failure { Some(end) } else { None }),
            recording.clone(),
        ))
    };
    let (_pause, paused) = tokio::sync::watch::channel(false);
    let result = serial(Arc::clone(&store), run, backend, Arc::new(make), paused).await;
    if spill_failure {
        assert!(
            matches!(result, Err(ExecutionError::Store(_))),
            "{result:?} {:?}",
            schedule.status()
        );
        assert_eq!(schedule.status().waiting, 1);
        assert_eq!(schedule.status().refused, []);
        assert!(schedule.reserve(Connection::Connected).is_none());
    } else {
        result.unwrap();
        assert_eq!(schedule.status().refused[0].block, end);
        assert_eq!(store.validated().unwrap(), Some(end - 1));
        assert!(
            store
                .capture()
                .unwrap()
                .records()
                .any(|shukuzo_store::testing::RecordEntry { kind: _, from: _, record }| record
                    .range
                    == shukuzo_store::file::Range::Changes(1..=end - 1))
        );
    }
}

/// A saved state whose BABE metadata does not decode is discarded before scheduling, client
/// construction and every state request, so its blocks execute again.
#[tokio::test]
async fn scratch_open_discards_malformed_babe_metadata() {
    let (_directory, store, source) = crate::execution::state::tests::starting();
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        &source,
        usize::MAX,
        &[],
    )
    .unwrap();
    let backend = shukuzo_store::execution::Backend::received(Arc::clone(&store), 0)
        .unwrap()
        .unwrap()
        .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
        .unwrap();
    backend.record_metadata(vec![0xFF], None);
    let counts = shukuzo_store::execution::Requests::open(
        Arc::clone(&store),
        crate::service::STATE_REQUEST_CACHE_BYTES,
    )
    .unwrap();
    let hash = store.chain().genesis_hash();
    assert!(counts.reserve(b"peer", 0, hash.as_bytes(), &[]).unwrap());
    drop(counts);
    let run = shukuzo_store::execution::Run::new(
        Arc::clone(&backend),
        crate::service::EXECUTION_CACHE_BYTES,
    )
    .unwrap();
    let directory = backend.scratch_directory().unwrap();
    drop((run, backend));
    let stored = crate::execution::worker::open_stored(&store).await.unwrap();
    assert!(stored.is_empty());
    assert!(!directory.exists(), "a checkpoint that fails its check is discarded");
    assert!(shukuzo_store::execution::Backend::stored(&store, 1 << 20).unwrap().stored.is_empty());
    let counts =
        shukuzo_store::execution::Requests::open(store, crate::service::STATE_REQUEST_CACHE_BYTES)
            .unwrap();
    assert_eq!(counts.count(b"peer", hash.as_bytes(), &[]).unwrap(), 1);
}

/// A historical block whose state holds code this binary cannot prepare refuses its range with
/// that fact, naming the first block the code runs and the host function, where the store keeps
/// the blocks without their state, as backfill below a warp target keeps them.
#[tokio::test]
async fn backfilled_block_on_code_this_binary_cannot_prepare_refuses_its_range() {
    let missing = wat::parse_str(
        r#"(module (import "env" "ext_probe_missing_version_1" (func)) (memory (export "memory") 2) (global (export "__heap_base") i32 (i32.const 1024)))"#,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, backend, recording, headers, _tasks) =
        backfilled_execution(directory.path(), &generated::before_babe(&missing), &missing);
    let schedule = Scheduler::new(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: 0, end: 31 },
        Arc::clone(store.chain()),
    );
    schedule.available(&[[headers[0].clone(), headers[1].clone()]]);
    let run = schedule.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
    #[expect(clippy::result_large_err, reason = "the execution factory uses the SDK service error")]
    let make = move |_| -> Result<_, sc_service::Error> {
        Ok((Verified(recording.clone(), None), recording.clone()))
    };
    let (_pause, paused) = tokio::sync::watch::channel(false);
    serial(Arc::clone(&store), run, backend, Arc::new(make), paused).await.unwrap();
    let status = schedule.status();
    assert_eq!(status.refused.len(), 1, "{status:?}");
    assert_eq!(status.refused[0].block, 1, "{status:?}");
    assert_eq!(
        status.refused[0].cause,
        "block #2 runs code that needs host function env:ext_probe_missing_version_1, which \
         this Shukuzo lacks; a newer Shukuzo runs it"
    );
}

/// A store over a genesis holding `code` that keeps blocks 0 to 31 without their state below the
/// warp target 32, as backfill keeps them, with an execution from genesis: block 1 installs
/// `installed`, and from block 2 each block's state holds the generated code.
fn backfilled_execution(
    directory: &std::path::Path,
    code: &[u8],
    installed: &[u8],
) -> (
    Arc<shukuzo_store::Store>,
    Arc<shukuzo_store::execution::Backend>,
    Import,
    Vec<shukuzo_core::block::Header>,
    sc_service::TaskManager,
) {
    let document =
        generated::document_holding(code, &[(generated::genesis_holding(code).hash(), 0)]);
    let (store, storage, config) = configured_store(directory, &document);
    let key = sp_storage::well_known_keys::CODE.to_vec();
    let root = |code: &[u8]| {
        <sp_runtime::traits::BlakeTwo256 as sp_runtime::traits::Hash>::trie_root(
            vec![(key.clone(), code.to_vec())],
            StateVersion::V1,
        )
    };
    let genesis = store.chain().genesis().clone();
    let mut headers = vec![history::child(&genesis, root(installed))];
    headers.insert(0, genesis);
    while headers.len() <= 32 {
        let parent = headers.last().unwrap();
        headers.push(history::child(parent, root(&generated::code())));
    }
    let target = headers[32].clone();
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification::justification(&target, &[signer], 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let state = sp_storage::Storage {
        top: std::collections::BTreeMap::from([(key.clone(), generated::code())]),
        children_default: std::collections::HashMap::new(),
    };
    let _ = operation.reset_storage(state, StateVersion::V1).unwrap();
    operation.set_block_data(target, Some(Vec::new()), None, None, NewBlockState::Final).unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[..32].iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
    execution_over(store, &storage, &config, headers)
}

fn configured_execution(
    directory: &std::path::Path,
    end: u32,
) -> (
    Arc<shukuzo_store::Store>,
    Arc<shukuzo_store::execution::Backend>,
    Import,
    Vec<shukuzo_core::block::Header>,
    sc_service::TaskManager,
) {
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let (store, storage, config) = configured_store(directory, &document);
    let genesis = store.chain().genesis().clone();
    let point =
        store.authority_set().advance(core::slice::from_ref(&genesis), None).unwrap().unwrap();
    let _ = store
        .bootstrap(
            shukuzo_store::genesis::rows(storage.clone(), StateVersion::V1).map(Ok),
            &point,
            None,
        )
        .unwrap();
    let mut headers = vec![genesis.clone()];
    let mut header = genesis.clone();
    for _ in 1..=end {
        let child = history::child(&header, genesis.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        if store.chain().is_file_range_end(child.number) {
            store.close_all().unwrap();
        }
        headers.push(child.clone());
        header = child;
    }
    execution_over(store, &storage, &config, headers)
}

/// A store at `directory` over the chain `document`, with its genesis storage and the node
/// configuration it opened with.
fn configured_store(
    directory: &std::path::Path,
    document: &[u8],
) -> (Arc<shukuzo_store::Store>, sp_storage::Storage, sc_service::Configuration) {
    let chain_spec = shukuzo_test_utils::directory::scratch();
    let path = chain_spec.path().join("chain.json");
    std::fs::write(&path, document).unwrap();
    let matches = crate::cli::Cli::setup_command(crate::cli::Cli::command())
        .try_get_matches_from([
            "shukuzo",
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.to_str().unwrap(),
            "--no-prometheus",
        ])
        .unwrap();
    let (cli, _) = crate::cli::parse(&matches).unwrap();
    let config = crate::cli::configuration(&cli, tokio::runtime::Handle::current()).unwrap();
    let (chain, storage) =
        crate::service::chain(&config, document, None, NonZeroU32::new(32)).unwrap();
    let store = shukuzo_store::Store::open(
        directory,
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
    (store, storage, config)
}

/// An execution from the genesis `storage` over `store`, whose blocks `headers` are.
fn execution_over(
    store: Arc<shukuzo_store::Store>,
    storage: &sp_storage::Storage,
    config: &sc_service::Configuration,
    headers: Vec<shukuzo_core::block::Header>,
) -> (
    Arc<shukuzo_store::Store>,
    Arc<shukuzo_store::execution::Backend>,
    Import,
    Vec<shukuzo_core::block::Header>,
    sc_service::TaskManager,
) {
    let backend = shukuzo_store::execution::Backend::genesis(Arc::clone(&store), storage).unwrap();
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let client = crate::service::execution(
        &crate::service::client_config(config, store.chain()),
        config.prometheus_registry(),
        &store,
        Arc::clone(&backend),
        Box::new(tasks.spawn_handle()),
    )
    .unwrap();
    let recording = Import::new(client, Arc::clone(&backend), Arc::clone(store.chain()));
    recording.initialize(crate::service::EXECUTION_CACHE_BYTES).unwrap();
    (store, backend, recording, headers, tasks)
}

/// The parent kills this process after the joining block records, before worker retirement.
#[expect(
    clippy::disallowed_methods,
    reason = "the parent passes the scratch directory to this test process through its environment"
)]
#[tokio::test]
async fn joining_scratch_process() {
    let Some(directory) = std::env::var_os("SHUKUZO_JOIN_CRASH") else {
        return;
    };
    let (store, backend, recording, headers, _tasks) =
        configured_execution(std::path::Path::new(&directory), 32);
    let source = store.state().unwrap();
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        source.as_trie_backend(),
        usize::MAX,
        &[],
    )
    .unwrap();
    drop(source);
    let upper = shukuzo_store::execution::Backend::received(Arc::clone(&store), 31)
        .unwrap()
        .unwrap()
        .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
        .unwrap();
    let _upper =
        shukuzo_store::execution::Run::new(upper, crate::service::EXECUTION_CACHE_BYTES).unwrap();
    let schedule = Scheduler::new(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: 0, end: 31 },
        Arc::clone(store.chain()),
    );
    schedule.available(&[[headers[0].clone(), headers[1].clone()]]);
    let run = schedule.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
    #[expect(clippy::result_large_err, reason = "the execution factory uses the SDK service error")]
    let make = move |_| -> Result<_, sc_service::Error> {
        Ok((Joining(recording.clone()), recording.clone()))
    };
    let (_pause, paused) = tokio::sync::watch::channel(false);
    serial(store, run, backend, Arc::new(make), paused).await.unwrap();
    panic!("the parent must kill the joining process");
}

/// Twenty kills between a joining record and cleanup need no operator or duplicate-end recovery.
#[test]
fn joining_scratch_survives_twenty_kills() {
    let directory = shukuzo_test_utils::directory::scratch();
    for restart in 0..20 {
        let path = directory.path().join(restart.to_string());
        std::fs::create_dir(&path).unwrap();
        let mut process = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "execution::worker::tests::joining_scratch_process", "--nocapture"])
            .env("SHUKUZO_JOIN_CRASH", &path)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        wait::stdout(
            &mut process,
            "the execution worker records its joined range",
            shukuzo_test_utils::process::PROGRESS,
            |line| line.contains("JOIN_READY"),
        );
        process.kill().unwrap();
        let status = wait::exit(&mut process, wait::STOP);
        assert!(!status.success());
        #[cfg(unix)]
        {
            assert_eq!(status.signal(), Some(9));
        }
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        let (chain, _) = shukuzo_store::chain::Request::new(
            &document,
            &crate::tests::executor(),
            NonZeroU32::new(32),
        )
        .unwrap();
        let store = shukuzo_store::Store::open(
            &path,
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
        let stored = shukuzo_store::execution::Backend::stored(
            &store,
            crate::service::EXECUTION_CACHE_BYTES,
        );
        assert!(
            stored.is_ok(),
            "ordinary kill {restart} needs operator action: {}",
            shukuzo_core::error::report(&stored.err().unwrap())
        );
        let kept = stored.unwrap();
        assert!(
            kept.discarded.is_empty(),
            "ordinary kill {restart} discarded {:?}",
            kept.discarded
        );
        let stored = kept.stored;
        let ends =
            stored.iter().map(|state| state.number()).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ends.len(), stored.len());
        assert_eq!(ends, std::collections::BTreeSet::from([0, 31]));
        for state in stored {
            assert!(state.restore().unwrap().backend().is_some());
        }
    }
}

/// An unserved extension saves its completed parent before executing the next block.
#[tokio::test]
async fn continued_execution_checkpoints_the_join_before_import() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, backend, recording, headers, tasks) = configured_execution(directory.path(), 32);
    recording.end(31).unwrap();
    for header in &headers[1..=31] {
        let mut block =
            BlockImportParams::new(sp_consensus::BlockOrigin::NetworkInitialSync, header.clone());
        block.body = Some(Vec::new());
        block.state_action = sc_consensus::StateAction::Execute;
        let _ = recording.import_block(block).await.unwrap();
    }
    assert_eq!(recording.range().run.parent(), 31);
    recording.end(63).unwrap();
    let mut block =
        BlockImportParams::new(sp_consensus::BlockOrigin::NetworkInitialSync, headers[32].clone());
    block.body = Some(Vec::new());
    block.state_action = sc_consensus::StateAction::Execute;
    let _ = recording.import_block(block).await.unwrap();
    drop((recording, backend, tasks));
    let saved =
        shukuzo_store::execution::Backend::stored(&store, crate::service::EXECUTION_CACHE_BYTES)
            .unwrap()
            .stored
            .pop()
            .unwrap();
    assert_eq!(saved.number(), 31, "the unserved extension lost its completed checkpoint");
    assert!(saved.restore().unwrap().backend().is_some());
}

#[tokio::test]
async fn failed_upper_execution_keeps_its_saved_end_separate() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, backend, recording, headers, tasks) = configured_execution(directory.path(), 63);
    let source = store.state().unwrap();
    let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
        source.as_trie_backend(),
        usize::MAX,
        &[],
    )
    .unwrap();
    drop(source);
    let upper = shukuzo_store::execution::Backend::received(Arc::clone(&store), 31)
        .unwrap()
        .unwrap()
        .position_nodes(&proof.into_memory_db::<sp_runtime::traits::BlakeTwo256>())
        .unwrap();
    drop(
        shukuzo_store::execution::Run::new(
            Arc::clone(&upper),
            crate::service::EXECUTION_CACHE_BYTES,
        )
        .unwrap(),
    );
    let mut upper = Some(upper);
    let schedule = Scheduler::new(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: 0, end: 63 },
        Arc::clone(store.chain()),
    );
    schedule.available(&[
        [headers[0].clone(), headers[1].clone()],
        [headers[31].clone(), headers[32].clone()],
    ]);
    let mut lower = schedule.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
    assert_eq!(lower.span().end(), 31);
    recording.end(31).unwrap();
    for header in &headers[1..=31] {
        let Step::Block(pending) = lower.next() else {
            panic!("the lower span ended before #31");
        };
        assert_eq!(pending.number(), header.number);
        let mut block =
            BlockImportParams::new(sp_consensus::BlockOrigin::NetworkInitialSync, header.clone());
        block.body = Some(Vec::new());
        block.state_action = sc_consensus::StateAction::Execute;
        let _ = recording.import_block(block).await.unwrap();
        lower = pending.progress(Duration::from_secs(1));
        if header.number == 1 {
            let run = schedule.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
            assert_eq!(run.span().parent(), 31);
            #[expect(
                clippy::result_large_err,
                reason = "the execution factory uses the SDK service error"
            )]
            let make = |_| -> Result<(Never, Import), sc_service::Error> {
                Err(sc_service::Error::Other("execution client stopped".to_owned()))
            };
            let (_pause, paused) = tokio::sync::watch::channel(false);
            let result =
                serial(Arc::clone(&store), run, upper.take().unwrap(), Arc::new(make), paused)
                    .await;
            assert!(matches!(result, Err(ExecutionError::Client(_))));
        }
    }
    let Step::Complete(complete) = lower.next() else {
        panic!("the lower span did not end at #31");
    };
    recording.finish().unwrap();
    if let Some(continued) = complete.recorded() {
        recording.end(continued.span().end()).unwrap();
    }
    drop((recording, backend, tasks));

    let saved =
        shukuzo_store::execution::Backend::stored(&store, crate::service::EXECUTION_CACHE_BYTES)
            .unwrap()
            .stored;
    let mut ends = saved.iter().map(|state| state.number()).collect::<Vec<_>>();
    ends.sort_unstable();
    assert_eq!(ends, [0, 31]);
    for state in saved {
        assert!(state.restore().unwrap().backend().is_some());
    }
}

/// A rising pruning window: the starting state requested at the window's first block arrives
/// after finality has raised the window past that block. The worker keeps the block, uses the one
/// reception, executes from it through the warp target, and state below the target then reads
/// through the validated prefix inside the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rising_window_executes_from_the_requested_starting_state() {
    // No file range end lies in [first, target): the window's first block is the only boundary.
    let _ = executes_window(26, 95, 12).await;
}

/// One slot executes a window of several file ranges from the window's first block and its one
/// starting state, never from a boundary above it; the validated prefix starts at that state's
/// block, which keeps the warp target's trust, and grows range by range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_slot_executes_the_window_from_its_first_block() {
    let validated = executes_window(100, 159, 0).await;
    assert!(validated.windows(2).all(|pair| pair[0] < pair[1]), "{validated:?}");
    // The starting state at the window's first block, #60, joins the prefix before any block
    // executes; every later end closes a file range.
    let ends = [60, 63, 95, 127, 159];
    for (seen, end) in validated.iter().enumerate() {
        assert!(
            ends.contains(end),
            "validated #{end} is neither the window's first block nor a range end {ends:?}; the \
             last three seen through it {:?}, all seen {validated:?}",
            &validated[seen.saturating_sub(2)..=seen]
        );
    }
    assert_eq!(validated.last(), Some(&159), "{validated:?}");
}

/// A window whose first block, #64, opens a file range executes from it: the window's own pair
/// #64-#65 and the range-end pair #63-#64 are two links, never one from #64 to the next range end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_opening_a_file_range_executes_from_its_first_block() {
    let validated = executes_window(96, 159, 0).await;
    assert_eq!(validated.last(), Some(&159), "{validated:?}");
}

/// Executes a pruning window of `window` blocks below the warp target `target_number` with one
/// slot, raising the window by `rise` blocks while its one starting state is outstanding; the
/// validated ends seen, in order.
async fn executes_window(window: u32, target_number: u32, rise: u32) -> Vec<u32> {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let chain_spec = shukuzo_test_utils::directory::scratch();
    let path = chain_spec.path().join("chain.json");
    std::fs::write(&path, &document).unwrap();
    let matches = crate::cli::Cli::setup_command(crate::cli::Cli::command())
        .try_get_matches_from([
            "shukuzo",
            "--chain",
            path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
        ])
        .unwrap();
    let (cli, _) = crate::cli::parse(&matches).unwrap();
    let service =
        Arc::new(crate::cli::configuration(&cli, tokio::runtime::Handle::current()).unwrap());
    let (chain, storage) =
        crate::service::chain(&service, &document, None, NonZeroU32::new(32)).unwrap();
    let store = shukuzo_store::Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(shukuzo_store::pruning::Pruning {
            states: NonZeroU32::new(window),
            blocks: NonZeroU32::new(window),
        }),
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
    let root = store.chain().genesis().state_root;
    let mut ancestors = vec![store.chain().genesis().clone()];
    while ancestors.len() < target_number as usize {
        let parent = ancestors.last().unwrap();
        ancestors.push(history::child(parent, root));
    }
    let target = history::child(ancestors.last().unwrap(), root);
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification::justification(&target, &[signer], 1, 0),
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
        ancestors.into_iter().rev().map(|header| (header, Vec::new())).collect(),
    )
    .unwrap();
    let first = store.window().start;
    assert_eq!(first, target_number - window + 1);
    assert_eq!(store.execution_target().unwrap(), Some(target_number));
    let state = |number: u32| {
        let hash = store.hash(number).unwrap().unwrap();
        sc_client_api::backend::Backend::state_at(
            &*store,
            hash,
            sc_client_api::backend::TrieCacheContext::Untrusted,
        )
        .is_ok()
    };
    let below = target_number - 3;
    assert!(!state(below), "state below W precedes its execution");
    let response = {
        let source = store.state().unwrap();
        let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            source.as_trie_backend(),
            usize::MAX,
            &[],
        )
        .unwrap();
        prost_sdk::Message::encode_to_vec(&sc_network_sync::StateResponse {
            proof: parity_scale_codec::Encode::encode(
                &proof.into_compact_proof::<sp_runtime::traits::BlakeTwo256>(root).unwrap(),
            ),
            entries: Vec::new(),
        })
    };
    let genesis = store.chain().genesis_hash();
    let (peer_config, peer_requests) = config(genesis);
    let protocol = peer_config.protocol_name().clone();
    let peer = request_peer(&genesis, &[], peer_config);
    let receiver = request_peer(&genesis, &[&peer], config(genesis).0);
    connect(&receiver, &peer, &protocol, &peer_requests).await;
    let (commands, _commands) = sc_utils::mpsc::tracing_unbounded("rising-window", 1);
    let sync = Arc::new(SyncingService::<Block>::new(
        commands,
        Arc::new(AtomicUsize::new(1)),
        Arc::new(AtomicBool::new(false)),
    ));
    let (mut events, peers) = futures::channel::mpsc::channel(4);
    events.send(SyncEvent::PeerConnected(peer.network().local_peer_id())).await.unwrap();
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let spawn = tasks.spawn_handle();
    let executing = Arc::clone(&store);
    #[expect(clippy::result_large_err, reason = "the execution factory uses the SDK service error")]
    let make =
        move |backend: Arc<shukuzo_store::execution::Backend>| -> Result<_, sc_service::Error> {
            let client = crate::service::execution(
                &crate::service::client_config(&service, executing.chain()),
                service.prometheus_registry(),
                &executing,
                Arc::clone(&backend),
                Box::new(spawn.clone()),
            )?;
            let recording = Import::new(client, backend, Arc::clone(executing.chain()));
            recording
                .initialize(crate::service::EXECUTION_CACHE_BYTES)
                .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
            Ok((Executing(recording.clone()), recording))
        };
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(
            Arc::clone(&store),
            crate::service::STATE_REQUEST_CACHE_BYTES,
        )
        .unwrap(),
    );
    let driver = worker(
        Arc::clone(&store),
        Setup {
            slots: NonZeroUsize::new(1).unwrap(),
            genesis: storage,
            sync,
            clock: tokio::time::interval(Duration::from_secs(1)),
        },
        Wire {
            network: Arc::clone(receiver.network()),
            protocol: (protocol, config(store.chain().genesis_hash()).0.request_timeout),
            parallel: 1,
            requests: Arc::clone(&requests),
        },
        peers,
        make,
        tokio::sync::watch::channel(None).0,
    );
    tokio::pin!(driver);
    let request = tokio::select! {
        request = peer_requests.recv() => request.unwrap(),
        result = &mut driver => panic!("worker ended before reception: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(120)) => {
            panic!("no starting state was requested at the window's first block #{first}")
        }
    };
    let requested =
        <sc_network_sync::StateRequest as prost_sdk::Message>::decode(request.payload.as_slice())
            .unwrap();
    let first_hash = store.hash(first).unwrap().unwrap();
    assert_eq!(requested.block, first_hash.as_bytes());
    // Finality raises the window past the requested block while its response is outstanding.
    let mut head = target.clone();
    for _ in 0..rise {
        let child = history::child(&head, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, head.hash()).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(child.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        head = child;
        if let Ok(result) = tokio::time::timeout(Duration::from_millis(50), &mut driver).await {
            panic!("worker ended while the window rose: {result:?}");
        }
    }
    let risen = store.window().start;
    assert_eq!(risen, first + rise);
    assert!(risen < below && below < target_number);
    let sender = peer.network().local_peer_id().to_bytes();
    assert_eq!(
        requests.count(&sender, first_hash.as_bytes(), &[]).unwrap(),
        1,
        "the window's rise forgot the outstanding request's count"
    );
    answer(request, Ok(response));
    let mut validated = Vec::new();
    let reached = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let now = store.validated().unwrap();
            if let Some(end) = now
                && validated.last() != Some(&end)
            {
                validated.push(end);
            }
            if now == Some(target_number) {
                break;
            }
            tokio::select! {
                request = peer_requests.recv() => {
                    let block = <sc_network_sync::StateRequest as prost_sdk::Message>::decode(
                        request.unwrap().payload.as_slice(),
                    )
                    .unwrap()
                    .block;
                    panic!(
                        "the window's rise discarded the reception at #{first} and requested {block:?}"
                    );
                }
                result = &mut driver => panic!("worker ended before validation: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "validated {:?}, not the warp target #{target_number}",
        store.validated().unwrap()
    );
    assert!(peer_requests.try_recv().is_err(), "one request served it");
    assert!(state(below), "state below W reads through the validated prefix");
    assert_eq!(
        state(risen - 1),
        risen > first,
        "state below the window is available only from the recorded starting state"
    );
    assert!(!state(first - 1), "state before the recorded starting state is unavailable");
    drop(events);
    wait::completed("the execution worker ends", driver).await.unwrap();
    drop(tasks);
    validated
}

/// Backfill recording the ancestry through genesis after a scan read the lowest block leaves the
/// next scan to read it, block 1 with it: the position a scan returns is the lowest block it read.
#[test]
fn a_scan_after_backfill_reads_the_ancestry_recorded_since() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = generated::document(&[(generated::genesis().hash(), 0)]);
    let (chain, storage) = shukuzo_store::chain::Request::new(
        &document,
        &crate::tests::executor(),
        NonZeroU32::new(32),
    )
    .unwrap();
    let store = shukuzo_store::Store::open(
        directory.path(),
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
    for _ in 0..3 {
        let parent = headers.last().unwrap();
        headers.push(history::child(parent, parent.state_root));
    }
    let target = headers[3].clone();
    let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    store
        .warp(&[shukuzo_store::finality::WarpSyncFragment {
            header: target.clone(),
            justification: justification::justification(&target, &[signer], 1, 0),
        }])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation.set_block_data(target, Some(Vec::new()), None, None, NewBlockState::Final).unwrap();
    store.commit_operation(operation).unwrap();
    let _ = shukuzo_store::testing::record_ancestry(&store, vec![(headers[2].clone(), Vec::new())])
        .unwrap();
    let lowest = store.lowest_block().unwrap().unwrap().number;
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        vec![(headers[1].clone(), Vec::new()), (headers[0].clone(), Vec::new())],
    )
    .unwrap();
    let (scanned, inspected) = ancestry_from(&store, lowest, None).unwrap();
    assert_eq!(store.lowest_block().unwrap().unwrap().number, 0);
    assert_eq!(inspected, Some(2));
    assert!(scanned.iter().flatten().all(|header| header.number > 1));
    let (scanned, inspected) = ancestry(&store, inspected).unwrap();
    assert_eq!(inspected, Some(0));
    assert!(scanned.iter().flatten().any(|header| header.number == 1));
    // A scan from the position it reached reads nothing again.
    assert_eq!(ancestry(&store, inspected).unwrap(), (Vec::new(), None));
}
