mod availability;

use core::num::NonZero;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use jsonrpsee::RpcModule;
use jsonrpsee::core::client::{TransportReceiverT as _, TransportSenderT as _};
use jsonrpsee::core::server::{ConnectionId, MethodCallback, MethodResponse, ResponsePayload};
use jsonrpsee::types::{ErrorObjectOwned, Id, Params};
use parity_scale_codec::Encode as _;
use sc_client_api::StorageProvider as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_rpc::utils::Subscription;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_api::chain::ChainApiServer as _;
use sc_rpc_api::child_state::ChildStateApiServer as _;
use sc_rpc_api::state::StateApiServer as _;
use sc_rpc_spec_v2::archive::ArchiveApiServer as _;
use shukuzo_test_support::spec;
use shukuzo_test_utils::{allocations, wait};
use sp_blockchain::HeaderBackend as _;
use sp_runtime::traits::Hash as _;
use sp_state_machine::Backend as _;
use substrate_prometheus_endpoint::Registry;
use tokio::sync::{mpsc, oneshot};

use crate::rpc::{ArchiveCallParams, ArchiveStorageDiffEvent, StorageDiffParams};

const ANSWER: Duration = Duration::from_secs(3);
const MAX_RESPONSE_BYTES: usize = 1 << 20;
const POOL_PERMITS: usize = 2;
const POOL: u32 = 4;
const MAXIMUM: usize = 16 << 10;
const ALLOCATED: u64 = 512 << 10;

#[test]
fn serving_width_follows_available_cpus() {
    let widths = [1, 2, 4, 5, 16, 32]
        .map(|cpus| crate::rpc::serving_width(NonZero::new(cpus).unwrap()).get());
    assert_eq!(widths, [2, 2, 2, 2, 8, 16]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_outer_receiver_releases_the_same_blocked_send() {
    let (accepted, mut sinks) = mpsc::channel(1);
    let mut module = RpcModule::new(());
    let _ = module
        .register_subscription("sub", "event", "unsub", move |_, pending, _, _| {
            let accepted = accepted.clone();
            async move {
                accepted.send(Subscription::from(pending.accept().await?)).await.unwrap();
                Ok::<(), jsonrpsee::core::StringError>(())
            }
        })
        .unwrap();
    let (_, events) = wait::completed(
        "the subscription request returns",
        module.raw_json_request(r#"{"jsonrpc":"2.0","method":"sub","id":1}"#, 1),
    )
    .await
    .unwrap();
    let sink = wait::completed("the subscription sink is accepted", sinks.recv()).await.unwrap();
    let (tx, rx) = mpsc::channel(crate::rpc::STORAGE_QUERY_BUF);
    let mut forward = tokio::spawn(crate::rpc::storage_diff_forward(sink, rx));
    let (blocked, pending) = oneshot::channel();
    let mut worker = tokio::task::spawn_blocking(move || {
        futures::executor::block_on(async move {
            for _ in 0..crate::rpc::STORAGE_QUERY_BUF + 2 {
                if tx.send(ArchiveStorageDiffEvent::StorageDiffDone).await.is_err() {
                    return false;
                }
            }
            let mut send = std::pin::pin!(tx.send(ArchiveStorageDiffEvent::StorageDiffDone));
            let was_pending =
                core::future::poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx).is_pending())).await;
            if !was_pending {
                return false;
            }
            blocked.send(()).unwrap();
            send.await.is_err()
        })
    });
    let witnessed = tokio::time::timeout(ANSWER, pending).await;
    let outer_full = events.len() == 1;
    drop(events);
    let joined = tokio::time::timeout(ANSWER, async {
        futures::future::join(&mut worker, &mut forward).await
    })
    .await;
    if joined.is_err() {
        forward.abort();
        if !forward.is_finished() {
            drop(tokio::time::timeout(ANSWER, &mut forward).await.unwrap());
        }
        if !worker.is_finished() {
            drop(tokio::time::timeout(ANSWER, &mut worker).await.unwrap());
        }
    }
    assert!(matches!(witnessed, Ok(Ok(()))), "the nineteenth send never became pending");
    assert!(outer_full, "the real outer consumer was not full");
    let (worker, forward) = joined.expect("the owned forwarder and producer must both finish");
    assert!(worker.unwrap(), "the same pending send must fail after outer close");
    forward.unwrap();
}

fn memo_key(method: &str, arguments: &[u8]) -> crate::rpc::memo::Key {
    crate::rpc::memo::Key {
        block: sp_core::H256::repeat_byte(7),
        method: method.to_owned(),
        arguments: arguments.to_vec(),
    }
}

fn memo_answer(bytes: &[u8]) -> bytes::Bytes {
    bytes.to_vec().into()
}

/// The JSON a runtime call's answer writes to its response.
fn rendered(answer: &bytes::Bytes) -> String {
    serde_json::to_string(&crate::rpc::Answered::Bytes(answer.clone())).unwrap()
}

fn memo(bytes: usize) -> Arc<crate::rpc::memo::Memo> {
    Arc::new(crate::rpc::memo::Memo::new(
        bytes,
        Arc::new(tokio::sync::Semaphore::new(4)),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ))
}

fn runtime_client()
-> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>, Arc<crate::service::Client>)
{
    let (directory, store, client, _) = runtime_client_at_fork();
    (directory, store, client)
}

/// [`runtime_client`] with block 1, its chain's configured hard fork, which the store finalizes
/// itself.
pub(crate) fn runtime_client_at_fork() -> (
    shukuzo_test_utils::directory::Scratch,
    Arc<shukuzo_store::Store>,
    Arc<crate::service::Client>,
    shukuzo_store::finality::Finalized,
) {
    let (_directory, store, finalized) = crate::tests::closing_store();
    let next = shukuzo_test_support::history::child(
        store.chain().genesis(),
        store.chain().genesis().state_root,
    );
    let forks = [spec::small_genesis(), spec::fork(1, (next.hash(), 1))];
    let (_, storage) = shukuzo_store::chain::Request::try_new(
        &spec::small(&forks),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let executor = store.chain().executor().clone();
    let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
        storage,
        false,
        Arc::clone(&store),
        executor.clone(),
    )
    .unwrap();
    let client = Arc::new(
        sc_service::client::new_with_backend(
            Arc::clone(&store),
            executor,
            genesis,
            Box::new(sp_core::testing::TaskExecutor::new()),
            None,
            None,
            sc_service::ClientConfig { no_genesis: true, ..Default::default() },
        )
        .unwrap(),
    );
    (_directory, store, client, finalized)
}

#[clippy::has_significant_drop]
pub(crate) struct RemoteFixture {
    pub client: Arc<crate::rpc::remote::client::RemoteClient>,
    pub pool: Arc<crate::rpc::remote::services::RemotePool>,
    pub system: Arc<crate::rpc::remote::services::RemoteSystem>,
    pub service_methods: Vec<&'static str>,
    pub boundary: crate::boundary::BoundaryClient,
    pub local_pool: Arc<crate::service::TransactionPool>,
    #[cfg(target_os = "linux")]
    pub store: Arc<shukuzo_store::Store>,
    #[cfg(target_os = "linux")]
    pub chain_events: Arc<crate::boundary::server::ChainEventLog>,
    boundary_pool: Arc<crate::boundary::BoundaryPool>,
    #[cfg(target_os = "linux")]
    shared_page: Arc<shukuzo_workers::shared_page::SharedPageWriter>,
    #[cfg(target_os = "linux")]
    wakeup: Option<crate::rpc::remote::client::WakeupThread>,
    server: Option<crate::boundary::server::Server>,
    bg_tasks: Vec<tokio::task::JoinHandle<()>>,
    owned_runtime: Option<tokio::runtime::Runtime>,
}

struct ServiceChannels {
    system_rpc_tx: Option<
        sc_utils::mpsc::TracingUnboundedSender<sc_rpc::system::Request<shukuzo_core::block::Block>>,
    >,
    manual_seal: Option<
        futures::channel::mpsc::Sender<sc_consensus_manual_seal::EngineCommand<sp_core::H256>>,
    >,
}

impl RemoteFixture {
    pub(crate) fn new(
        store: Arc<shukuzo_store::Store>,
        local_client: Arc<crate::service::Client>,
    ) -> Self {
        Self::with_parts(
            store,
            local_client,
            None,
            None,
            None,
            None,
            crate::boundary::UnsafeGate::Allow,
        )
    }

    pub(crate) fn with_parts(
        store: Arc<shukuzo_store::Store>,
        local_client: Arc<crate::service::Client>,
        local_pool: Option<Arc<crate::service::TransactionPool>>,
        keystore: Option<sp_keystore::KeystorePtr>,
        consensus: Option<
            tokio::sync::watch::Receiver<Arc<crate::service::consensus::ConsensusMode>>,
        >,
        system_rpc_tx: Option<
            sc_utils::mpsc::TracingUnboundedSender<
                sc_rpc::system::Request<shukuzo_core::block::Block>,
            >,
        >,
        unsafe_gate: crate::boundary::UnsafeGate,
    ) -> Self {
        Self::build(
            store,
            local_client,
            local_pool,
            keystore,
            consensus,
            ServiceChannels { system_rpc_tx, manual_seal: None },
            unsafe_gate,
        )
    }

    fn build(
        store: Arc<shukuzo_store::Store>,
        local_client: Arc<crate::service::Client>,
        local_pool: Option<Arc<crate::service::TransactionPool>>,
        keystore: Option<sp_keystore::KeystorePtr>,
        consensus: Option<
            tokio::sync::watch::Receiver<Arc<crate::service::consensus::ConsensusMode>>,
        >,
        channels: ServiceChannels,
        unsafe_gate: crate::boundary::UnsafeGate,
    ) -> Self {
        let ServiceChannels { system_rpc_tx, manual_seal } = channels;
        let (handle, owned_runtime) = match tokio::runtime::Handle::try_current() {
            Ok(handle) => (handle, None),
            Err(_) => {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                let handle = runtime.handle().clone();
                (handle, Some(runtime))
            }
        };
        let mut bg_tasks = Vec::new();
        let service_tasks = sc_service::TaskManager::new(handle.clone(), None).unwrap();
        let service_spawner: sc_rpc::SubscriptionTaskExecutor =
            Arc::new(service_tasks.spawn_handle());
        let local_pool = match local_pool {
            Some(pool) => pool,
            None => {
                let (tx_pool, worker) = crate::service::TransactionPool::try_new(
                    Arc::clone(&local_client),
                    Arc::clone(&store),
                    Arc::clone(&service_spawner),
                    None,
                    crate::pool::Limits::sdk(),
                    sc_service::Role::Full,
                )
                .unwrap();
                bg_tasks.push(handle.spawn(async move {
                    let _tasks_guard = service_tasks;
                    worker.run().await.unwrap();
                }));
                Arc::new(tx_pool)
            }
        };
        let pq_keys = crate::service::keystore::Keys::in_memory();
        let keystore =
            keystore.unwrap_or_else(|| Arc::<crate::service::keystore::Keys>::clone(&pq_keys));
        let pq_keys = Some(pq_keys);
        let consensus = consensus.unwrap_or_else(|| {
            let (_tx, rx) = tokio::sync::watch::channel(Arc::new(
                crate::service::consensus::ConsensusMode::Aura,
            ));
            rx
        });
        let (_status_tx, status) = tokio::sync::watch::channel(None);
        let info = store.info();
        let mut initial_flags = if info.finalized_state.is_some() {
            shukuzo_workers::shared_page::HAS_FINALIZED_STATE
        } else {
            0
        };
        if matches!(consensus.borrow().as_ref(), crate::service::consensus::ConsensusMode::Babe(_))
        {
            initial_flags |= shukuzo_workers::shared_page::IS_BABE;
        }
        let mut initial =
            shukuzo_workers::shared_page::Snapshot::initial(&info.genesis_hash.0, initial_flags);
        initial.best_hash = info.best_hash.0;
        initial.best_number = info.best_number;
        initial.finalized_hash = info.finalized_hash.0;
        initial.finalized_number = info.finalized_number;
        initial.number_leaves = u32::try_from(info.number_leaves).unwrap_or(u32::MAX);

        #[cfg(target_os = "linux")]
        let (shared_page, reader) = {
            let writer = Arc::new(
                shukuzo_workers::shared_page::SharedPageWriter::try_new(&initial).unwrap(),
            );
            local_pool.attach_shared_page(Arc::clone(&writer));
            let reader = Arc::new(writer.reader().unwrap());
            (writer, reader)
        };
        #[cfg(not(target_os = "linux"))]
        let reader =
            Arc::new(shukuzo_workers::shared_page::SharedPageReader::from_snapshot(&initial));

        let chain_events = Arc::new(crate::boundary::server::ChainEventLog::default());
        #[cfg(target_os = "linux")]
        let forms =
            Arc::new(crate::boundary::server::FormTracker::new(Some(Arc::clone(&shared_page))));
        #[cfg(not(target_os = "linux"))]
        let forms = Arc::new(crate::boundary::server::FormTracker::new(None));

        #[cfg(target_os = "linux")]
        let watched_consensus = consensus.clone();
        let methods = Arc::new(
            crate::boundary::server::build_service_methods(
                crate::boundary::server::ServiceMethods {
                    client: Arc::clone(&local_client),
                    store: Arc::clone(&store),
                    pool: Arc::clone(&local_pool),
                    keystore,
                    pq_keys,
                    system_rpc_tx,
                    status,
                    consensus,
                    manual_seal,
                    spawner: service_spawner,
                },
            )
            .unwrap(),
        );
        let service_methods: Vec<&'static str> = methods.method_names().collect();
        let services = Arc::new(crate::boundary::server::Services {
            store: Arc::clone(&store),
            pool: Arc::clone(&local_pool),
            chain_events: Arc::clone(&chain_events),
            forms,
            unsafe_gate,
            reads: crate::boundary::server::read_gate(NonZero::new(2).unwrap()),
            runtime: handle.clone(),
            methods,
            registry: None,
            flight: None,
        });

        let mut fast_n = Vec::new();
        let mut fast_c = Vec::new();
        let mut ctrl_n = Vec::new();
        let mut ctrl_c = Vec::new();
        for _ in 0..2 {
            let (node_end, client_end) = std::os::unix::net::UnixStream::pair().unwrap();
            fast_n.push(node_end);
            fast_c.push(client_end);
            let (node_end, client_end) = std::os::unix::net::UnixStream::pair().unwrap();
            ctrl_n.push(node_end);
            ctrl_c.push(client_end);
        }
        let server =
            crate::boundary::server::Server::spawn_lanes(fast_n, ctrl_n, Vec::new(), &services);

        let on_fatal: crate::boundary::OnFatal = Arc::new(|_| {});
        let boundary_pool = Arc::new(
            crate::boundary::BoundaryPool::try_new(
                fast_c,
                ctrl_c,
                Vec::new(),
                Arc::clone(&on_fatal),
            )
            .unwrap(),
        );
        let transport: Arc<dyn crate::boundary::BoundaryTransport> =
            Arc::<crate::boundary::BoundaryPool>::clone(&boundary_pool);
        let boundary = crate::boundary::BoundaryClient::new(transport);
        let backend = Arc::new(crate::rpc::remote::backend::RemoteBackend::new(
            boundary.clone(),
            Arc::clone(&reader),
        ));
        let form_store = Arc::clone(&store);
        let receive_form: crate::rpc::remote::executor::FormReceiver =
            Arc::new(move |code_hash, _file| {
                form_store.worker_form(code_hash).unwrap().wait(None).unwrap()
            });
        let executor = crate::rpc::remote::executor::RemoteCallExecutor::try_new(
            Arc::clone(&backend),
            receive_form,
        )
        .unwrap();
        let client = Arc::new(crate::rpc::remote::client::RemoteClient::new(
            backend,
            executor,
            Arc::clone(&reader),
        ));
        let pool = Arc::new(crate::rpc::remote::services::RemotePool::new(
            boundary.clone(),
            Arc::clone(&reader),
        ));
        let system = Arc::new(crate::rpc::remote::services::RemoteSystem::new(
            boundary.clone(),
            Arc::clone(&reader),
        ));

        #[cfg(target_os = "linux")]
        let wakeup = Some(
            client.spawn_wakeup_thread(Arc::clone(&pool), Arc::clone(&system), on_fatal).unwrap(),
        );

        #[cfg(target_os = "linux")]
        {
            let watched_store = Arc::clone(&store);
            let watched_events = Arc::clone(&chain_events);
            let watched_page = Arc::clone(&shared_page);
            let mut last_best = info.best_hash;
            bg_tasks.push(handle.spawn(async move {
                while let Ok(committed) = watched_store.changed() {
                    let info = watched_store.info();
                    let update = shukuzo_workers::shared_page::ChainUpdate {
                        seq: 0,
                        best_hash: info.best_hash.0,
                        best_number: info.best_number,
                        finalized_hash: info.finalized_hash.0,
                        finalized_number: info.finalized_number,
                        number_leaves: u32::try_from(info.number_leaves).unwrap_or(u32::MAX),
                        block_gap: info.block_gap.map(|gap| (gap.start, gap.end)),
                        has_finalized_state: info.finalized_state.is_some(),
                        is_babe: matches!(
                            watched_consensus.borrow().as_ref(),
                            crate::service::consensus::ConsensusMode::Babe(_)
                        ),
                    };
                    if info.best_hash != last_best {
                        last_best = info.best_hash;
                        let parent = watched_store
                            .blockchain()
                            .header(info.best_hash)
                            .ok()
                            .flatten()
                            .map(|header| header.parent_hash)
                            .unwrap_or_default();
                        let event = crate::boundary::wire::ChainEventKind::Imported(
                            crate::boundary::wire::BlockImportRecord {
                                hash: info.best_hash,
                                parent,
                                number: info.best_number,
                                origin: crate::boundary::wire::WireBlockOrigin::Own,
                                is_new_best: true,
                                is_major_syncing: false,
                            },
                        );
                        let _ = watched_events
                            .append_and_publish(event, Some((watched_page.as_ref(), &update)));
                    } else {
                        watched_events.publish_current(watched_page.as_ref(), &update);
                    }
                    if committed.await.is_err() {
                        break;
                    }
                }
            }));
        }

        Self {
            client,
            pool,
            system,
            service_methods,
            boundary,
            local_pool,
            #[cfg(target_os = "linux")]
            store,
            #[cfg(target_os = "linux")]
            chain_events,
            boundary_pool,
            #[cfg(target_os = "linux")]
            shared_page,
            #[cfg(target_os = "linux")]
            wakeup,
            server: Some(server),
            bg_tasks,
            owned_runtime,
        }
    }

    pub(crate) fn sync_consensus(&self, is_babe: bool) {
        #[cfg(target_os = "linux")]
        {
            let info = self.store.info();
            let update = shukuzo_workers::shared_page::ChainUpdate {
                seq: 0,
                best_hash: info.best_hash.0,
                best_number: info.best_number,
                finalized_hash: info.finalized_hash.0,
                finalized_number: info.finalized_number,
                number_leaves: u32::try_from(info.number_leaves).unwrap_or(u32::MAX),
                block_gap: info.block_gap.map(|gap| (gap.start, gap.end)),
                has_finalized_state: info.finalized_state.is_some(),
                is_babe,
            };
            self.chain_events.publish_current(self.shared_page.as_ref(), &update);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = is_babe;
    }

    pub(crate) fn calls(&self, memo: Arc<crate::rpc::memo::Memo>) -> crate::rpc::RuntimeCalls {
        crate::rpc::RuntimeCalls {
            client: Arc::clone(&self.client),
            memo,
            chain_spec_id: Arc::from("test"),
        }
    }

    pub(crate) fn sync_chain(&self) {
        self.sync_consensus(false);
    }

    pub(crate) fn publish_sync(
        &self,
        is_major_syncing: bool,
        is_listening: bool,
        connected_peers: u64,
    ) {
        #[cfg(target_os = "linux")]
        self.shared_page.publish_sync(shukuzo_workers::shared_page::SyncUpdate {
            is_major_syncing,
            is_listening,
            connected_peers,
        });
        #[cfg(not(target_os = "linux"))]
        let _ = (is_major_syncing, is_listening, connected_peers);
    }
}

impl Drop for RemoteFixture {
    fn drop(&mut self) {
        for task in self.bg_tasks.drain(..) {
            task.abort();
        }
        #[cfg(target_os = "linux")]
        drop(self.wakeup.take());
        self.boundary_pool.close_all();
        if let Some(server) = self.server.take() {
            server.join_blocking();
        }
        if let Some(runtime) = self.owned_runtime.take() {
            runtime.shutdown_background();
        }
    }
}

pub(crate) fn start_test_server(
    bound: crate::rpc::server::Bound,
    runtime: &tokio::runtime::Handle,
    module: RpcModule<()>,
    entries: crate::rpc::server::Entries,
    serving: Arc<tokio::sync::Semaphore>,
) -> (crate::rpc::server::Server, Arc<jsonrpsee::Methods>) {
    let (server, _failed) = crate::rpc::server::start_serving(
        bound,
        None,
        runtime,
        crate::rpc::RemoteRpc::from_parts(module, entries),
        None,
        serving,
        crate::sockets::FIRST_REQUEST,
    )
    .unwrap();
    let methods = Arc::clone(server.methods());
    (server, methods)
}

#[tokio::test]
async fn runtime_call_memo_matches_sdk_state_call() {
    let (_directory, store, client) = runtime_client();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let mut sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0
    .into_rpc()
    .remove_context();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
    let mut memo = crate::rpc::state_metadata_module(remote.calls(memo(1 << 20))).unwrap();
    let _ = memo.extensions_mut().insert(DenyUnsafe::No);
    for method in ["Core_version", "Metadata_metadata_versions"] {
        let request = serde_json::json!({
            "jsonrpc":"2.0", "id":1, "method":"state_call",
            "params":[method, "0x", store.chain().genesis_hash()]
        })
        .to_string();
        let expected =
            wait::completed("the JSON-RPC request returns", sdk.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0;
        for _ in 0..2 {
            let actual =
                wait::completed("the JSON-RPC request returns", memo.raw_json_request(&request, 1))
                    .await
                    .unwrap()
                    .0;
            assert_eq!(actual.as_bytes(), expected.as_bytes());
        }
    }
}

/// The same `state_call` at one finalized block, sent twice through the served method, executes
/// the runtime once: the second is answered by the memo, as both name the block by its hash.
#[tokio::test]
async fn state_call_repeated_at_a_block_executes_once() {
    let (_directory, store, client) = runtime_client();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let calls = remote.calls(memo(1 << 20));
    let executions = calls.memo.counts();
    let served = crate::rpc::state_metadata_module(calls).unwrap();
    let request = serde_json::json!({
        "jsonrpc":"2.0", "id":1, "method":"state_call",
        "params":["Core_version", "0x00", store.chain().genesis_hash()]
    })
    .to_string();
    let first =
        wait::completed("the JSON-RPC request returns", served.raw_json_request(&request, 1))
            .await
            .unwrap()
            .0;
    let second =
        wait::completed("the JSON-RPC request returns", served.raw_json_request(&request, 1))
            .await
            .unwrap()
            .0;
    assert_eq!(first, second);
    assert!(first.contains("\"result\":\"0x"), "{first}");
    assert_eq!(executions.counted(crate::probe::Site::Executed), 1);
}

fn records(mut seed: u64, count: usize) -> Vec<u8> {
    (0..count).map(|_| xorshift_next(&mut seed) as u8).collect()
}

/// Finalizes the child of `parent` writing nothing, as GRANDPA finalizes a block within its
/// justification period, and drains the generation its commit froze.
fn finalized_child(
    store: &shukuzo_store::Store,
    parent: &shukuzo_core::block::Header,
) -> shukuzo_core::block::Header {
    let header = shukuzo_test_support::history::child(parent, parent.state_root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    while store.close().unwrap().is_some() {}
    header
}

/// A runtime call below the kept history refuses with the executor's own state-discarded error
/// without a wasted preflight round-trip, while a call at a kept block answers and memoizes.
#[tokio::test]
async fn runtime_call_memo_refuses_below_the_kept_history() {
    let (_directory, store, client, below) = runtime_client_at_fork();
    shukuzo_store::testing::commit_empty(&store, &below).unwrap();
    while store.close().unwrap().is_some() {}
    let below = below.header().clone();
    let kept = finalized_child(&store, &below);
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let calls = remote.calls(memo(1 << 20));
    let extensions = jsonrpsee::Extensions::new();
    let (executor, served) = (&calls, &extensions);
    let call = |block: &shukuzo_core::block::Header| {
        let hash = block.hash();
        async move {
            executor
                .execute(served, "Core_version".to_owned(), sp_core::Bytes(Vec::new()), Some(&hash))
                .await
        }
    };
    let answer = wait::completed("the runtime call returns", call(&kept)).await.unwrap();
    assert_eq!(calls.memo.executions(), 1);
    store.record_first_kept_test(kept.number).unwrap();
    let refused = format!("no history is kept at block {}", below.number);
    let Err(fresh) = client.state_at(below.hash()) else {
        panic!("a State below the first kept block refuses")
    };
    assert!(fresh.to_string().contains(&refused), "{fresh}");
    let Err(crate::rpc::memo::Failure::Execution(error)) =
        wait::completed("the runtime call returns", call(&below)).await
    else {
        panic!("a call below the first kept block refuses")
    };
    assert!(error.to_string().contains(&refused), "{error}");
    assert_eq!(
        rendered(&wait::completed("the runtime call returns", call(&kept)).await.unwrap()),
        rendered(&answer)
    );
    assert_eq!(calls.memo.executions(), 1);
}

/// A reverted block refuses via the executor's unknown-block error.
#[tokio::test]
async fn runtime_call_memo_refuses_a_reverted_block() {
    let (_directory, store, client) = runtime_client();
    let parent = store.chain().genesis().clone();
    // reason: block 1 of the chain's configured hard fork would be crossed as it is imported,
    // so the reverted block is another child of genesis.
    let mut header = shukuzo_test_support::history::child(&parent, parent.state_root);
    header.digest.push(sp_runtime::DigestItem::Other(b"held".to_vec()));
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let calls = remote.calls(memo(1 << 20));
    let extensions = jsonrpsee::Extensions::new();
    let hash = header.hash();
    assert_eq!(store.revert(1, false).unwrap().0, 1);
    let Err(fresh) = client.state_at(header.hash()) else {
        panic!("a reverted block has no state")
    };
    let Err(crate::rpc::memo::Failure::Execution(error)) = wait::completed(
        "the runtime call returns",
        calls.execute(
            &extensions,
            "Core_version".to_owned(),
            sp_core::Bytes(Vec::new()),
            Some(&hash),
        ),
    )
    .await
    else {
        panic!("a reverted block refuses")
    };
    assert_eq!(error.to_string(), {
        match client.expect_block_number_from_id(&sp_runtime::generic::BlockId::Hash(header.hash()))
        {
            Ok(_) => fresh.to_string(),
            Err(unknown) => unknown.to_string(),
        }
    });
    assert_eq!(calls.memo.executions(), 0);
}

/// Oversize answers execute successfully, while kept key, answer and map bytes stay bounded.
#[tokio::test]
async fn runtime_call_memo_is_bounded() {
    let memo = memo(8192);
    for method in ["one", "two", "three"] {
        let _ = wait::completed(
            "the memoized runtime call returns",
            memo.call(memo_key(method, &[]), None, |_| Ok(memo_answer(&records(3, 1500)))),
        )
        .await
        .unwrap();
        assert!(memo.resident_bytes() <= 8192);
    }
    for _ in 0..2 {
        let _ = wait::completed(
            "the memoized runtime call returns",
            memo.call(memo_key("oversize", &[]), None, |_| Ok(memo_answer(&records(3, 8192)))),
        )
        .await
        .unwrap();
        assert!(memo.resident_bytes() <= 8192);
    }
}

#[test]
fn memo_hits_refuse_oversized_answers_without_copying() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (_directory, store, client) = runtime_client();
                let block = store.chain().genesis_hash();
                let pool = Arc::new(tokio::sync::Semaphore::new(1));
                let memo = Arc::new(crate::rpc::memo::Memo::new(
                    crate::rpc::memo::CALL_MEMO_BYTES,
                    Arc::clone(&pool),
                    Arc::new(tokio::sync::Semaphore::new(7)),
                    shukuzo_store::SeedableRandomState::fixed(),
                ));
                drop(
                    memo.call(crate::rpc::memo::Key {
                            block,
                            method: "large".to_owned(),
                            arguments: Vec::new(),
                        },
                        None,
                        |_| Ok(vec![7; 8 * MAX_RESPONSE_BYTES].into()),
                    )
                    .await
                    .unwrap(),
                );
                assert!(memo.resident_bytes() >= 8 * MAX_RESPONSE_BYTES);
                assert!(memo.resident_bytes() <= crate::rpc::memo::CALL_MEMO_BYTES);
                let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
                let module = crate::rpc::state_metadata_module(remote.calls(Arc::clone(&memo)))
                    .unwrap();
                let mut config = crate::rpc::server::tests::configuration();
                config.max_response_size = 1;
                let runtime = tokio::runtime::Handle::current();
                let (server, _methods) = start_test_server(
                    crate::rpc::server::bind(&config, NonZero::<usize>::MIN).unwrap(),
                    &runtime,
                    crate::rpc::answer::pool_exempt(module, &["state_call"]),
                    Vec::new(),
                    Arc::clone(&pool),
                );
                let address = server.listen_addrs()[0];
                let host = address.to_string();
                let request = bytes::Bytes::from(
                    serde_json::json!({
                        "jsonrpc": "2.0", "id": 1, "method": "state_call",
                        "params": ["large", "0x", block]
                    })
                    .to_string(),
                );
                let read = async || {
                    tokio::time::timeout(
                        Duration::from_secs(3),
                        crate::rpc::server::tests::http(
                            address,
                            http::Method::POST,
                            "/",
                            &host,
                            request.clone(),
                        ),
                    )
                    .await
                    .unwrap()
                };
                let held = Arc::clone(&pool).acquire_owned().await.unwrap();
                let first = read().await;
                let first: serde_json::Value = serde_json::from_slice(first.body()).unwrap();
                assert_eq!(
                    first["error"]["code"],
                    jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
                );
                let before = allocations::process().unwrap();
                let response = read().await;
                let allocated = allocations::process().unwrap().since(before).bytes;
                let response: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
                drop(held);
                let stopped = server.handle().clone();
                drop(server);
                tokio::time::timeout(Duration::from_secs(3), stopped.stopped()).await.unwrap();
                assert_eq!(
                    response["error"]["code"],
                    jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
                );
                assert_eq!(memo.executions(), 1);
                assert!(
                    allocated <= (4 * MAX_RESPONSE_BYTES) as u64,
                    "a refused hit allocated {allocated} bytes for an answer beyond {MAX_RESPONSE_BYTES}"
                );
            });
    });
}

pub(crate) fn clock() -> std::time::Instant {
    tokio::time::Instant::now().into_std()
}

pub(crate) fn simulation(
    calls: crate::rpc::RuntimeCalls,
    remote_pool: Arc<crate::rpc::remote::services::RemotePool>,
    serving: Arc<tokio::sync::Semaphore>,
    input: Arc<shukuzo_core::memory::Budget>,
) -> Arc<crate::rpc::eth::simulation::Simulation> {
    Arc::new(crate::rpc::eth::simulation::Simulation {
        calls,
        pool: remote_pool,
        serving,
        input,
        shield: Arc::new(stc_shield::MemoryShieldKeystore::new()),
        timestamp: || {
            sp_timestamp::InherentDataProvider::from_system_time().timestamp().as_millis()
        },
    })
}

#[tokio::test]
async fn ethereum_balance_keeps_a_valid_response_with_a_long_id() {
    let (_directory, store, client) = runtime_client();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        MAX_RESPONSE_BYTES,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let account = sp_core::H160::zero();
    let key = crate::rpc::memo::Key {
        block: store.chain().genesis_hash(),
        method: "EthereumRuntimeRPCApi_account_basic".to_owned(),
        arguments: account.encode(),
    };
    let _ = memo
        .call(key, None, |_| {
            Ok(memo_answer(&(sp_core::U256::zero(), sp_core::U256::zero()).encode()))
        })
        .await
        .unwrap();
    let mut config = crate::rpc::server::tests::configuration();
    config.max_request_size = 1;
    config.max_response_size = 1;
    let runtime = tokio::runtime::Handle::current();
    let bound = crate::rpc::server::bind(&config, NonZero::<usize>::MIN).unwrap();
    let module = crate::rpc::eth::module(
        &simulation(
            remote.calls(Arc::clone(&memo)),
            Arc::clone(&remote.pool),
            Arc::clone(&pool),
            Arc::clone(bound.input()),
        ),
        Arc::clone(&remote.system),
        "Shukuzo/1".into(),
        clock,
    )
    .unwrap();
    let (server, methods) = start_test_server(bound, &runtime, module, Vec::new(), pool);
    let id = "a".repeat(MAX_RESPONSE_BYTES - 128);
    let request = serde_json::json!({
        "jsonrpc": "2.0", "id": id, "method": "eth_getBalance",
        "params": [account, "latest"]
    })
    .to_string();
    let expected = MethodResponse::response(
        Id::Str(id.into()),
        ResponsePayload::success(sp_core::U256::zero()),
        MAX_RESPONSE_BYTES,
    );
    assert_eq!(request.len(), 1_048_564);
    assert!(expected.is_success());
    assert_eq!(expected.as_result().len(), 1_048_488);
    let address = server.listen_addrs()[0];
    let answer = tokio::time::timeout(
        Duration::from_secs(3),
        crate::rpc::server::tests::http(
            address,
            http::Method::POST,
            "/",
            &address.to_string(),
            bytes::Bytes::from(request),
        ),
    )
    .await
    .unwrap();
    let stopped = server.handle().clone();
    drop((server, methods));
    tokio::time::timeout(Duration::from_secs(3), stopped.stopped()).await.unwrap();
    let decoded: serde_json::Value = serde_json::from_slice(answer.body()).unwrap();
    assert!(
        answer.body().as_ref() == expected.as_result().as_bytes(),
        "a valid balance response was refused: {}",
        decoded["error"]
    );
    assert_eq!(memo.executions(), 1);
}

/// Dropping a producer queued before work lets one waiter take over with no leaked permit.
#[tokio::test]
async fn memo_abandoned_before_start_retries_once() {
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let occupied =
        wait::completed("the query acquires its pool permit", Arc::clone(&pool).acquire_owned())
            .await
            .unwrap();
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        8192,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let mut first =
        Box::pin(memo.call(memo_key("call", &[]), None, |_| panic!("abandoned work started")));
    assert!(futures::poll!(first.as_mut()).is_pending());
    let mut second = Box::pin(memo.call(memo_key("call", &[]), None, |_| Ok(memo_answer(&[1]))));
    assert!(futures::poll!(second.as_mut()).is_pending());
    drop(first);
    drop(occupied);
    assert_eq!(
        rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
        "\"0x01\""
    );
    assert_eq!(pool.available_permits(), 1);
}

fn assert_runtime_panic(error: tokio::task::JoinError) {
    assert!(error.is_panic(), "the memo caller did not panic: {error}");
    let Ok(runtime) = error.into_panic().downcast::<Arc<tokio::task::JoinError>>() else {
        panic!("the memo caller did not propagate the runtime task's panic payload");
    };
    assert!(runtime.is_panic(), "the runtime task did not panic: {runtime}");
    assert!(
        runtime.to_string().contains("runtime task panic"),
        "the memo caller propagated another panic: {runtime}"
    );
}

/// A panic after work starts is shared with current waiters rather than executed twice.
#[tokio::test]
async fn memo_started_panic_shared_once() {
    let memo = memo(8192);
    let (started, ready) = oneshot::channel();
    let (release, held) = std::sync::mpsc::sync_channel(1);
    let first = {
        let memo = Arc::clone(&memo);
        tokio::spawn(async move {
            wait::completed(
                "the memoized runtime call returns",
                memo.call(memo_key("panic", &[]), None, move |_| {
                    started.send(()).unwrap();
                    wait::receive("the runtime call is released", &held).unwrap();
                    panic!("runtime task panic")
                }),
            )
            .await
        })
    };
    wait::completed("the runtime call starts", ready).await.unwrap();
    let other = Arc::clone(&memo);
    let mut second = Box::pin(async move {
        wait::completed(
            "the memoized runtime call returns",
            other.call(memo_key("panic", &[]), None, |_| panic!("duplicate execution")),
        )
        .await
    });
    assert!(futures::poll!(second.as_mut()).is_pending());
    let second = tokio::spawn(second);
    release.send(()).unwrap();
    assert_runtime_panic(
        wait::completed("the first memo caller returns", first).await.unwrap_err(),
    );
    assert_runtime_panic(
        wait::completed("the second memo caller returns", second).await.unwrap_err(),
    );
}

/// The memo's gauge reads the payload its eviction counts at each gather: per answer the key's
/// size and owned bytes, the answer and its shared owner, through
/// insertion and the eviction of the least recently used answer; a dropped memo whose answers are
/// all released reports nothing.
#[tokio::test]
async fn memo_occupancy_follows_insertion_and_eviction() {
    let registry = Registry::new();
    let memo = memo(8192);
    crate::rpc::memo::occupancy(&registry, &memo).unwrap();
    let gathered = |registry: &Registry| -> Vec<(String, u64)> {
        registry
            .gather()
            .iter()
            .flat_map(|family| {
                family.get_metric().iter().map(|metric| {
                    let labels: Vec<_> = metric
                        .get_label()
                        .iter()
                        .map(|label| format!("{}={}", label.get_name(), label.get_value()))
                        .collect();
                    (
                        format!("{}{{{}}}", family.get_name(), labels.join(",")),
                        metric.get_gauge().get_value() as u64,
                    )
                })
            })
            .collect()
    };
    let series = |bytes| vec![("shukuzo_call_memo_bytes{}".to_owned(), bytes)];
    assert_eq!(gathered(&registry), series(0));
    // reason: 8192 bytes hold two raw answers, their keys, owners and map.
    let answer = |method: &str| {
        (size_of::<crate::rpc::memo::Key>()
            + method.len()
            + 3000
            + size_of::<bytes::Bytes>()
            + 10 * size_of::<usize>()) as u64
    };
    for method in ["hot", "cold"] {
        let _ = wait::completed(
            "the memoized runtime call returns",
            memo.call(memo_key(method, &[]), None, |_| Ok(memo_answer(&records(7, 3000)))),
        )
        .await
        .unwrap();
    }
    assert_eq!(gathered(&registry), series(answer("hot") + answer("cold")));
    let _ = wait::completed(
        "the memoized runtime call returns",
        memo.call(memo_key("hot", &[]), None, |_| panic!("hot answer missed")),
    )
    .await
    .unwrap();
    let _ = wait::completed(
        "the memoized runtime call returns",
        memo.call(memo_key("new", &[]), None, |_| Ok(memo_answer(&records(7, 3000)))),
    )
    .await
    .unwrap();
    assert_eq!(gathered(&registry), series(answer("hot") + answer("new")));
    drop(memo);
    assert_eq!(gathered(&registry), Vec::new());
}

/// The production replacement shares state/archive keys and refuses busy outside `MethodResult`.
#[tokio::test(start_paused = true)]
async fn memo_cross_rpc_single_flight() {
    let (_directory, store, client) = runtime_client();
    assert!(shukuzo_store::testing::archive_history_complete(&store).unwrap());
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let sdk =
        sc_rpc_spec_v2::archive::Archive::<shukuzo_store::Store, shukuzo_core::block::Block, _>::new(
            Arc::clone(&client),
            Arc::clone(&store),
            store.chain().genesis_hash(),
            Arc::new(sp_core::testing::TaskExecutor::new()),
        )
        .into_rpc()
        .remove_context();
    let served = crate::rpc::replaced(
        sdk.clone(),
        &remote.client,
        tasks.spawn_handle(),
        Arc::clone(&memo),
        Arc::from("test"),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let hash = store.chain().genesis_hash();
    let state = serde_json::json!({"jsonrpc":"2.0", "id":1, "method":"state_call", "params":["Core_version", "0x00", hash]}).to_string();
    let archive = serde_json::json!({"jsonrpc":"2.0", "id":2, "method":"archive_v1_call", "params":[hash,"Core_version","0x00"]}).to_string();
    let held =
        wait::completed("the query acquires its pool permit", Arc::clone(&pool).acquire_owned())
            .await
            .unwrap();
    let mut state_miss = Box::pin(served.raw_json_request(&state, 1));
    let mut archive_miss = Box::pin(served.raw_json_request(&archive, 1));
    assert!(futures::poll!(state_miss.as_mut()).is_pending());
    assert!(futures::poll!(archive_miss.as_mut()).is_pending());
    assert_eq!(memo.executions(), 0);
    drop(held);
    let (state_result, archive_result) = wait::completed(
        "both runtime call requests return",
        futures::future::join(state_miss, archive_miss),
    )
    .await;
    let state: serde_json::Value = serde_json::from_str(&state_result.unwrap().0).unwrap();
    let archive: serde_json::Value = serde_json::from_str(&archive_result.unwrap().0).unwrap();
    assert_eq!(archive["result"]["value"], state["result"]);
    assert_eq!(memo.executions(), 1, "concurrent cross-RPC misses must execute once");
    assert!(state.get("result").is_some(), "{state}");
    let held =
        wait::completed("the query acquires its pool permit", Arc::clone(&pool).acquire_owned())
            .await
            .unwrap();
    for params in [
        serde_json::json!([hash, "Core_version", ""]),
        serde_json::json!({"hash":hash,"function":"Core_version","call_parameters":""}),
    ] {
        let request =
            serde_json::json!({"jsonrpc":"2.0","id":1,"method":"archive_v1_call","params":params})
                .to_string();
        let expected =
            wait::completed("the JSON-RPC request returns", sdk.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0;
        let actual =
            wait::completed("the JSON-RPC request returns", served.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0;
        assert_eq!(actual, expected);
    }
    let request = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"archive_v1_call","params":[hash,"missing_method","0x"]}).to_string();
    let busy: serde_json::Value = serde_json::from_str(
        &wait::completed("the JSON-RPC request returns", served.raw_json_request(&request, 1))
            .await
            .unwrap()
            .0,
    )
    .unwrap();
    assert_eq!(busy["error"]["code"], -32009);
    assert!(busy.get("result").is_none());
    drop(held);
    for params in [
        serde_json::json!([hash, "missing_method", "0x"]),
        serde_json::json!([hash, "Core_version", "invalid hex"]),
    ] {
        let request =
            serde_json::json!({"jsonrpc":"2.0","id":1,"method":"archive_v1_call","params":params})
                .to_string();
        assert_eq!(
            wait::completed("the JSON-RPC request returns", served.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0,
            wait::completed("the JSON-RPC request returns", sdk.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0
        );
    }
    drop(served);
    drop(sdk);
    drop(tasks);
}

/// A dropped producer still queued in Tokio's blocking pool is replaced before execution starts.
#[test]
fn memo_abandoned_in_blocking_queue_retries_once() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (started, ready) = oneshot::channel();
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let occupied = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            wait::receive("the runtime call is released", &held).unwrap();
        });
        wait::completed("the runtime call starts", ready).await.unwrap();
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let memo = Arc::new(crate::rpc::memo::Memo::new(
            8192,
            Arc::clone(&pool),
            Arc::new(tokio::sync::Semaphore::new(7)),
            shukuzo_store::SeedableRandomState::fixed(),
        ));
        let mut first =
            Box::pin(memo.call(memo_key("queued", &[]), None, |_| {
                panic!("abandoned queued producer executed")
            }));
        assert!(futures::poll!(first.as_mut()).is_pending());
        let mut second =
            Box::pin(memo.call(memo_key("queued", &[]), None, |_| Ok(memo_answer(&[7]))));
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        release.send(()).unwrap();
        wait::completed("the occupied blocking worker stops", occupied).await.unwrap();
        assert_eq!(
            rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
            "\"0x07\""
        );
        assert_eq!(pool.available_permits(), 1);
    });
}

/// Cancelling the original caller after execution starts preserves its answer for current waiters.
#[tokio::test]
async fn memo_started_work_survives_caller_drop() {
    let memo = memo(8192);
    let (started, ready) = oneshot::channel();
    let (release, held) = std::sync::mpsc::sync_channel(1);
    let first = {
        let memo = Arc::clone(&memo);
        tokio::spawn(async move {
            wait::completed(
                "the memoized runtime call returns",
                memo.call(memo_key("detached", &[]), None, move |_| {
                    started.send(()).unwrap();
                    wait::receive("the runtime call is released", &held).unwrap();
                    Ok(memo_answer(&[8]))
                }),
            )
            .await
        })
    };
    wait::completed("the runtime call starts", ready).await.unwrap();
    let mut second = Box::pin(
        memo.call(memo_key("detached", &[]), None, |_| panic!("started work executed twice")),
    );
    assert!(futures::poll!(second.as_mut()).is_pending());
    first.abort();
    assert!(
        wait::completed("the first memo caller returns", first).await.unwrap_err().is_cancelled()
    );
    release.send(()).unwrap();
    assert_eq!(
        rendered(&wait::completed("the second memo caller returns", second).await.unwrap()),
        "\"0x08\""
    );
}

/// Outer control failures cannot become an archive runtime error result.
#[tokio::test(start_paused = true)]
async fn memo_busy_and_join_failure_are_outer_errors() {
    let pool = Arc::new(tokio::sync::Semaphore::new(0));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        8192,
        pool,
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let busy = wait::completed(
        "the memoized runtime call returns",
        memo.call(memo_key("busy", &[]), None, |_| panic!("refused work ran")),
    )
    .await
    .unwrap_err();
    assert_eq!(ErrorObjectOwned::from(crate::rpc::RpcError::Call(busy)).code(), -32009);
    let task = tokio::spawn(core::future::pending::<()>());
    task.abort();
    let joined = wait::completed("the memo task ends", task).await.unwrap_err();
    assert_eq!(
        ErrorObjectOwned::from(crate::rpc::RpcError::Call(crate::rpc::memo::Failure::Join(
            Arc::new(joined)
        )))
        .code(),
        -32603
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_resumes_and_sends_every_sdk_event() {
    let (_directory, store, client) = runtime_client();
    let previous = store.chain().genesis_hash();
    let mut parent = store.chain().genesis().clone();
    for number in 1..=2 {
        let changes = if number == 1 {
            Vec::new()
        } else {
            (0..64_u8).map(|index| (vec![b'z', index], Some(vec![index]))).collect::<Vec<_>>()
        };
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        let (root, transaction) = operation.state().unwrap().unwrap().storage_root(
            changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            sp_storage::StateVersion::V1,
        );
        let header = shukuzo_test_support::history::child(&parent, root);
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(changes, Vec::new()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        parent = header;
    }
    let hash = parent.hash();
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let connection = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let control = connection.clone();
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let diff = Arc::new(crate::rpc::StorageDiff {
        client: Arc::clone(&remote.client),
        executor: tasks.spawn_handle(),
    });
    let mut module = RpcModule::new(());
    let _ = module
        .register_subscription("sub", "event", "unsub", move |_, pending, _, ext| {
            let diff = Arc::clone(&diff);
            let connection = connection.clone();
            async move {
                let mut ext = ext;
                let _ = ext.insert(connection.acquire().await);
                let _ = ext.insert(connection);
                diff.subscribe(
                    pending,
                    &ext,
                    StorageDiffParams { hash, items: Vec::new(), previous_hash: Some(previous) },
                );
                Ok::<(), jsonrpsee::core::StringError>(())
            }
        })
        .unwrap();
    let (_, mut events) = wait::completed(
        "the subscription request returns",
        module.raw_json_request(r#"{"jsonrpc":"2.0","method":"sub","id":1}"#, 1),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while events.len() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let other = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let other = crate::rpc::answer::Response::new(1 << 20, &Id::Null, other).unwrap();
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let served = wait::completed(
        "the memoized runtime call returns",
        memo.call(
            memo_key("other_client", &[]),
            Some(crate::rpc::memo::Output::Json(&other)),
            |_| Ok(memo_answer(&[2])),
        ),
    )
    .await;
    assert!(served.is_ok(), "never-reading subscription pinned P and refused another client");
    drop(served);
    {
        // reason: observing a free slot races the producer's next continuation; queue the
        // competing admitted work so it owns the slot before the first event is consumed.
        let call = tokio::time::timeout(Duration::from_secs(3), control.acquire()).await.unwrap();
        assert_eq!(control.calls().available_permits(), 0);
        assert_eq!(pool.available_permits(), 0);
        let first =
            tokio::time::timeout(Duration::from_secs(3), events.recv()).await.unwrap().unwrap();
        drop(call);
        let mut sdk = sc_rpc_spec_v2::archive::Archive::<
            shukuzo_store::Store,
            shukuzo_core::block::Block,
            _,
        >::new(client, store, previous, Arc::new(tasks.spawn_handle()))
        .into_rpc();
        let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "archive_v1_storageDiff",
            "params": [hash, [], previous]
        })
        .to_string();
        let (_, mut expected) = sdk.raw_json_request(&request, 1).await.unwrap();
        let mut next = Some(first);
        for _ in 0..65 {
            let actual = match next.take() {
                Some(first) => first,
                None => tokio::time::timeout(Duration::from_secs(3), events.recv())
                    .await
                    .unwrap()
                    .expect("every change and the final event must arrive"),
            };
            let expected = tokio::time::timeout(Duration::from_secs(3), expected.recv())
                .await
                .unwrap()
                .unwrap();
            let actual: serde_json::Value = serde_json::from_str(&actual).unwrap();
            let expected: serde_json::Value = serde_json::from_str(&expected).unwrap();
            assert_eq!(actual["params"]["result"], expected["params"]["result"]);
        }
    }
    drop(events);
    drop(module);
    drop(tasks);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_closed_receiver_cancels_its_slot_wait() {
    let (_directory, store, client) = runtime_client();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let hash = store.chain().genesis_hash();
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let connection = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let call = connection.acquire().await;
    let (tx, rx) = mpsc::channel(1);
    let serving = connection.clone().subscription();
    let remote_client = Arc::clone(&remote.client);
    let mut worker = tokio::task::spawn_blocking(move || {
        crate::rpc::storage_diff(
            &remote_client,
            &hash,
            Some(&hash),
            Vec::new(),
            &tx,
            Some(serving),
        );
    });
    drop(rx);
    let finished = tokio::time::timeout(Duration::from_secs(3), &mut worker).await;
    drop(call);
    if finished.is_err() {
        tokio::time::timeout(Duration::from_secs(3), worker).await.unwrap().unwrap();
    }
    finished
        .expect(
            "a closed receiver must cancel reacquisition even while another call holds the slot",
        )
        .unwrap();
    assert_eq!(connection.calls().available_permits(), 1);
    assert_eq!(pool.available_permits(), 1);
}

#[tokio::test]
async fn memo_executes_a_large_answer_once() {
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::new(tokio::sync::Semaphore::new(1)),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let renders = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&renders);
    let answer = wait::completed(
        "the memoized runtime call returns",
        memo.call(memo_key("large", &[]), None, move |_| {
            let _ = counted.fetch_add(1, Ordering::Relaxed);
            Ok(memo_answer(&vec![7; 5_450_000]))
        }),
    )
    .await
    .unwrap();
    for _ in 0..4 {
        let counted = Arc::clone(&renders);
        let hit = wait::completed(
            "the memoized runtime call returns",
            memo.call(memo_key("large", &[]), None, move |_| {
                let _ = counted.fetch_add(1, Ordering::Relaxed);
                Ok(memo_answer(&vec![7; 5_450_000]))
            }),
        )
        .await
        .unwrap();
        assert_eq!(rendered(&answer), rendered(&hit));
    }
    assert_eq!(renders.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn memo_waiters_do_not_take_permits() {
    let pool = Arc::new(tokio::sync::Semaphore::new(2));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let producer = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let waiter = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let producer = crate::rpc::answer::Response::new(1 << 20, &Id::Null, producer).unwrap();
    let response = crate::rpc::answer::Response::new(1 << 20, &Id::Null, waiter.clone()).unwrap();
    let (started, ready) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    let first = {
        let memo = Arc::clone(&memo);
        tokio::spawn(async move {
            wait::completed(
                "the memoized runtime call returns",
                memo.call(
                    memo_key("wait", &[]),
                    Some(crate::rpc::memo::Output::Json(&producer)),
                    move |_| {
                        started.send(()).unwrap();
                        wait::receive("the memo caller is released", &blocked).unwrap();
                        Ok(memo_answer(&[1]))
                    },
                ),
            )
            .await
            .unwrap()
        })
    };
    wait::completed("the runtime call starts", ready).await.unwrap();
    let mut second = Box::pin(memo.call(
        memo_key("wait", &[]),
        Some(crate::rpc::memo::Output::Json(&response)),
        |_| panic!("waiter executed"),
    ));
    assert!(futures::poll!(second.as_mut()).is_pending());
    assert_eq!(waiter.calls().available_permits(), 1);
    assert_eq!(pool.available_permits(), 1);
    release.send(()).unwrap();
    assert_eq!(
        rendered(&wait::completed("the first memo caller returns", first).await.unwrap()),
        rendered(&wait::completed("the second memo caller returns", second).await.unwrap())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memo_waiters_apply_their_own_response_allowances() {
    let pool = Arc::new(tokio::sync::Semaphore::new(2));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        1 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let response = |maximum| {
        crate::rpc::answer::Response::new(
            maximum,
            &Id::Number(1),
            crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1),
        )
        .unwrap()
    };
    let small = response(1024);
    let large = response(16 << 10);
    let (started, ready) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    let first = {
        let memo = Arc::clone(&memo);
        let small = small.clone();
        tokio::spawn(async move {
            memo.call(
                memo_key("sized", &[]),
                Some(crate::rpc::memo::Output::Json(&small)),
                move |_| {
                    started.send(()).unwrap();
                    blocked.recv().unwrap();
                    Ok(memo_answer(&vec![7; 4096]))
                },
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(3), ready).await.unwrap().unwrap();
    let mut second = Box::pin(memo.call(
        memo_key("sized", &[]),
        Some(crate::rpc::memo::Output::Json(&large)),
        |_| panic!("a waiter must share the running call"),
    ));
    assert!(futures::poll!(second.as_mut()).is_pending());
    release.send(()).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(3), first).await.unwrap().unwrap();
    let Err(failure @ crate::rpc::memo::Failure::Exceeded { maximum: _ }) = first else {
        panic!("the small response allowance must refuse its answer")
    };
    assert_eq!(
        ErrorObjectOwned::from(crate::rpc::RpcError::Call(failure)).code(),
        jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
    );
    let answer = tokio::time::timeout(Duration::from_secs(3), second).await.unwrap().unwrap();
    assert_eq!(rendered(&answer), serde_json::to_string(&sp_core::Bytes(vec![7; 4096])).unwrap());
    let refused = memo
        .call(memo_key("sized", &[]), Some(crate::rpc::memo::Output::Json(&small)), |_| {
            panic!("a refused hit must remain cached")
        })
        .await;
    assert!(matches!(refused, Err(crate::rpc::memo::Failure::Exceeded { maximum: _ })));
    let hit = memo
        .call(memo_key("sized", &[]), Some(crate::rpc::memo::Output::Json(&large)), |_| {
            panic!("an affordable hit must remain cached")
        })
        .await
        .unwrap();
    assert_eq!(rendered(&hit), rendered(&answer));
    assert_eq!(memo.executions(), 1);
}

/// The archive envelope writes the memo's answer to the same call as `state_call` writes it.
#[tokio::test]
async fn archive_call_writes_the_memo_answer() {
    let (_directory, store, client) = runtime_client();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::new(tokio::sync::Semaphore::new(1)),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let rpc = remote.calls(memo);
    let hash = store.chain().genesis_hash();
    let ext = jsonrpsee::Extensions::new();
    let cached = wait::completed(
        "the runtime call returns",
        rpc.execute(&ext, "Core_version".into(), sp_core::Bytes(Vec::new()), Some(&hash)),
    )
    .await
    .unwrap();
    let result = wait::completed(
        "the archive call returns",
        rpc.archive_call(
            ext,
            ArchiveCallParams {
                hash,
                function: "Core_version".into(),
                call_parameters: "0x".into(),
            },
        ),
    )
    .await
    .unwrap();
    let crate::rpc::ArchiveCallResult::Ok(answer) = &result else { panic!("success") };
    assert!(answer.success);
    assert_eq!(rendered(&cached), serde_json::to_string(&answer.value).unwrap());
    assert_eq!(
        serde_json::to_string(&result).unwrap(),
        format!("{{\"success\":true,\"value\":{}}}", rendered(&cached))
    );
    assert_eq!(rpc.memo.executions(), 1);
}

/// The files under `directory`, at any depth.
fn files(directory: &std::path::Path) -> usize {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() { files(&entry.path()) } else { 1 }
        })
        .sum()
}

/// `state_getRuntimeVersion` at three blocks under one code, and with no block named, answers the
/// SDK's version and compiles nothing: neither the store's executor nor the client's writes
/// another compiled module, until the SDK's own read compiles the runtime in the client's. Every call
/// reads the one code the store holds for that hash, whose version it read once, and an unknown
/// block refuses with the SDK's error.
#[tokio::test]
async fn runtime_version_answers_without_compiling() {
    let executor = |compiled: &std::path::Path| {
        shukuzo_executor::Executor::try_new(
            sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
            core::num::NonZeroU32::new(4).unwrap(),
            core::num::NonZeroU32::new(4).unwrap(),
            Some(compiled),
        )
        .unwrap()
    };
    let (stored, compiled) =
        (shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch());
    let (store_executor, client_executor) = (executor(stored.path()), executor(compiled.path()));
    let (chain, storage) = shukuzo_store::chain::Request::try_new(
        &spec::small(&[spec::small_genesis()]),
        &store_executor,
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let genesis = store
        .authority_set()
        .advance(core::slice::from_ref(store.chain().genesis()), None)
        .unwrap()
        .unwrap();
    let rows = shukuzo_store::genesis::rows(storage.clone(), sp_storage::StateVersion::V1);
    shukuzo_store::testing::bootstrap(&store, rows, &genesis);
    let first = finalized_child(&store, store.chain().genesis());
    let second = finalized_child(&store, &first);
    let builder = sc_service::GenesisBlockBuilder::new_with_storage(
        storage,
        false,
        Arc::clone(&store),
        client_executor.clone(),
    )
    .unwrap();
    let client = Arc::new(
        sc_service::client::new_with_backend(
            Arc::clone(&store),
            client_executor,
            builder,
            Box::new(sp_core::testing::TaskExecutor::new()),
            None,
            None,
            sc_service::ClientConfig { no_genesis: true, ..Default::default() },
        )
        .unwrap(),
    );
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let entries = crate::rpc::point::entries(
        Arc::new(sc_rpc::chain::new_full(
            Arc::clone(&remote.client),
            Arc::new(sp_core::testing::TaskExecutor::new()),
        )),
        Arc::clone(&remote.client),
    );
    let entry = |method: &str, params: &str| {
        let Some((_, crate::rpc::server::Entry::Point(entry))) =
            entries.iter().find(|(name, _)| *name == method)
        else {
            panic!("{method} is a point entry")
        };
        let mut output = Vec::new();
        entry(Params::new(Some(params)), &mut output, usize::MAX)
            .map(|()| String::from_utf8(output).unwrap())
    };
    let blocks = [store.chain().genesis().hash(), first.hash(), second.hash()];
    // reason: genesis queues the worker form on the compiler thread.
    drop(store.worker_form(&store.chain().code().hash()).unwrap().wait(None).unwrap());
    let prepared = (files(stored.path()), files(compiled.path()));
    let mut answers = Vec::new();
    for method in ["state_getRuntimeVersion", "chain_getRuntimeVersion"] {
        for block in blocks {
            answers.push(entry(method, &format!("[\"{block:?}\"]")).unwrap());
        }
        answers.push(entry(method, "[]").unwrap());
    }
    assert_eq!(
        (files(stored.path()), files(compiled.path())),
        prepared,
        "a version read compiled the runtime"
    );
    let codes: Vec<_> = blocks
        .iter()
        .map(|block| {
            let selection = client
                .state_at(*block)
                .unwrap()
                .code(sp_core::traits::CallContext::Offchain)
                .unwrap();
            core::ptr::from_ref(selection.code()) as usize
        })
        .collect();
    assert!(codes.iter().all(|code| *code == codes[0]));
    let unknown = sp_core::H256::repeat_byte(0xEE);
    let refused = entry("state_getRuntimeVersion", &format!("[\"{unknown:?}\"]")).unwrap_err();
    let sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0;
    let expected = serde_json::to_string(&sdk.runtime_version(Some(blocks[0])).unwrap()).unwrap();
    assert!(answers.iter().all(|answer| *answer == expected), "{answers:?}");
    let sdk_refused = ErrorObjectOwned::from(sdk.runtime_version(Some(unknown)).unwrap_err());
    assert_eq!(ErrorObjectOwned::from(refused), sdk_refused);
    assert!(files(compiled.path()) > prepared.1, "the SDK's read compiles the runtime");
}

/// `code` with `version` in the `runtime_version` custom section that `sp_version` emits.
fn declaring(mut code: Vec<u8>, version: &sp_version::RuntimeVersion) -> Vec<u8> {
    let leb128 = |mut value: usize, bytes: &mut Vec<u8>| loop {
        let low = (value & 0x7F) as u8;
        value >>= 7;
        if value == 0 {
            bytes.push(low);
            break;
        }
        bytes.push(low | 0x80);
    };
    let name = b"runtime_version";
    let mut section = Vec::new();
    leb128(name.len(), &mut section);
    section.extend_from_slice(name);
    section.extend(version.encode());
    code.push(0);
    leb128(section.len(), &mut code);
    code.extend(section);
    code
}

/// A block sets code that declares its version in the embedded section. The point read and the
/// served methods answer the version the code declares, as the runtime's own upgrade check reads
/// it and as the SDK's read answers it. Code that declares a version but does not validate is
/// refused by the commit of the block that sets it, so no state holds it.
#[tokio::test]
async fn runtime_version_answers_the_declared_version() {
    let (_directory, store, client) = runtime_client();
    let version = sp_version::RuntimeVersion {
        spec_name: "declared".into(),
        impl_name: "declared".into(),
        spec_version: 7,
        ..Default::default()
    };
    let parent = store.chain().genesis().clone();
    let commit = |code: Vec<u8>| {
        let (root, _) = client.state_at(parent.hash()).unwrap().storage_root(
            core::iter::once((sp_core::storage::well_known_keys::CODE, Some(code.as_slice()))),
            sp_storage::StateVersion::V1,
        );
        let header = shukuzo_test_support::history::child(&parent, root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        operation
            .update_storage(
                vec![(sp_core::storage::well_known_keys::CODE.to_vec(), Some(code))],
                Vec::new(),
            )
            .unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).map(|()| header).map_err(Box::new)
    };
    let unvalidated = declaring(
        wat::parse_str(r#"(module (func (export "Core_version") (result i64) i32.add))"#).unwrap(),
        &version,
    );
    let refused = commit(unvalidated).unwrap_err();
    assert!(
        matches!(&*refused, sp_blockchain::Error::Backend(message)
            if message.contains("invalid wasm module: type mismatch: expected i32 but nothing on stack")),
        "{refused}"
    );
    assert_eq!(client.info().best_hash, parent.hash());
    let code = declaring(
        shukuzo_test_support::runtime::module(&[("Core_version", version.encode())]),
        &version,
    );
    // reason: the version the runtime's own upgrade check reads from the code (`set_code`).
    let declared = sc_executor::read_embedded_version(
        &sc_executor_common::runtime_blob::RuntimeBlob::new(&code).unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(declared.spec_version, 7);
    let header = commit(code).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let entries = crate::rpc::point::entries(
        Arc::new(sc_rpc::chain::new_full(
            Arc::clone(&remote.client),
            Arc::new(sp_core::testing::TaskExecutor::new()),
        )),
        Arc::clone(&remote.client),
    );
    let Some((_, crate::rpc::server::Entry::Point(entry))) =
        entries.iter().find(|(name, _)| *name == "state_getRuntimeVersion")
    else {
        panic!("the runtime version is a point entry")
    };
    let mut output = Vec::new();
    entry(Params::new(Some(&format!("[\"{:?}\"]", header.hash()))), &mut output, usize::MAX)
        .unwrap();
    assert_eq!(String::from_utf8(output).unwrap(), serde_json::to_string(&declared).unwrap());
    let sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0;
    assert_eq!(sdk.runtime_version(Some(header.hash())).unwrap(), declared);

    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let module = crate::rpc::replaced(
        sdk.into_rpc().remove_context(),
        &remote.client,
        tasks.spawn_handle(),
        memo(1 << 20),
        Arc::from("test"),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let config = crate::rpc::server::tests::configuration();
    let runtime = tokio::runtime::Handle::current();
    let (server, _methods) = start_test_server(
        crate::rpc::server::bind(&config, NonZero::<usize>::MIN).unwrap(),
        &runtime,
        module,
        entries,
        Arc::new(tokio::sync::Semaphore::new(2)),
    );
    let expected =
        MethodResponse::response(Id::Number(1), ResponsePayload::success(declared), 1 << 20)
            .into_result();
    let address = server.listen_addrs()[0];
    let host = address.to_string();
    let mut batch = Vec::new();
    for method in ["state_getRuntimeVersion", "chain_getRuntimeVersion"] {
        for params in [
            serde_json::json!([header.hash()]),
            serde_json::json!({"hash": header.hash()}),
            serde_json::json!([]),
            serde_json::json!({}),
        ] {
            let request = serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params
            });
            let response = tokio::time::timeout(
                Duration::from_secs(3),
                crate::rpc::server::tests::http(
                    address,
                    http::Method::POST,
                    "/",
                    &host,
                    bytes::Bytes::from(request.to_string()),
                ),
            )
            .await
            .unwrap();
            assert_eq!(response.body().as_ref(), expected.as_bytes(), "{request}");
            batch.push(request);
        }
    }
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        crate::rpc::server::tests::http(
            address,
            http::Method::POST,
            "/",
            &host,
            bytes::Bytes::from(serde_json::to_vec(&batch).unwrap()),
        ),
    )
    .await
    .unwrap();
    let expected = format!("[{}]", vec![expected; batch.len()].join(","));
    assert_eq!(response.body().as_ref(), expected.as_bytes());
    let stopped = server.handle().clone();
    drop(server);
    tokio::time::timeout(Duration::from_secs(3), stopped.stopped()).await.unwrap();
    drop(tasks);
}

/// Every SDK method the node replaces takes all of its SDK names with it: over the SDK's state,
/// chain and archive modules, each set of names the SDK registered for one handler is either all
/// still on that handler or all on the product's, so no alias such as `state_callAt` reaches the
/// SDK's `state_call` beside the memo and the serving bound. `state_callAt` with the serving pool
/// held is refused busy as `state_call` is, and once both answer, a repeat of either is a memo hit.
#[tokio::test(start_paused = true)]
async fn replaced_methods_take_their_sdk_aliases() {
    let (_directory, store, client) = runtime_client();
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let executor: sc_rpc::SubscriptionTaskExecutor =
        Arc::new(sp_core::testing::TaskExecutor::new());
    let mut sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::clone(&executor),
    )
    .0
    .into_rpc()
    .remove_context();
    sdk.merge(sc_rpc::chain::new_full(Arc::clone(&client), Arc::clone(&executor)).into_rpc())
        .unwrap();
    sdk.merge(
        sc_rpc_spec_v2::archive::Archive::<shukuzo_store::Store, shukuzo_core::block::Block, _>::new(
            Arc::clone(&client),
            Arc::clone(&store),
            store.chain().genesis_hash(),
            executor,
        )
        .into_rpc(),
    )
    .unwrap();
    assert!(sdk.method("state_callAt").is_some());
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let served = crate::rpc::replaced(
        sdk.clone(),
        &remote.client,
        tasks.spawn_handle(),
        Arc::clone(&memo),
        Arc::from("test"),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let mut names: BTreeMap<*const (), Vec<&str>> = BTreeMap::new();
    for name in sdk.method_names() {
        names.entry(crate::rpc::handler(sdk.method(name).unwrap())).or_default().push(name);
    }
    let mut replaced = 0;
    for (handler, names) in &names {
        let on_sdk: Vec<_> = names
            .iter()
            .map(|name| served.method(name).map(crate::rpc::handler) == Some(*handler))
            .collect();
        assert!(
            on_sdk.iter().all(|on| *on) || on_sdk.iter().all(|on| !on),
            "{names:?} are split between the SDK's handler and the product's"
        );
        replaced += usize::from(!on_sdk[0]);
    }
    assert!(replaced >= 8, "{replaced} SDK handlers replaced");
    let hash = store.chain().genesis_hash();
    let request = |method: &str| {
        serde_json::json!({"jsonrpc":"2.0", "id":1, "method":method, "params":["Core_version", "0x00", hash]})
            .to_string()
    };
    let answer = |text: String| serde_json::from_str::<serde_json::Value>(&text).unwrap();
    let held =
        wait::completed("the query acquires its pool permit", Arc::clone(&pool).acquire_owned())
            .await
            .unwrap();
    for method in ["state_call", "state_callAt"] {
        let refused = answer(
            wait::completed(
                &format!("{method} returns"),
                served.raw_json_request(&request(method), 1),
            )
            .await
            .unwrap()
            .0,
        );
        assert_eq!(refused["error"]["code"], -32009, "{method}: {refused}");
    }
    drop(held);
    assert_eq!(memo.executions(), 0);
    let first = answer(
        wait::completed(
            "state_callAt returns",
            served.raw_json_request(&request("state_callAt"), 1),
        )
        .await
        .unwrap()
        .0,
    );
    assert!(first.get("result").is_some(), "{first}");
    for method in ["state_call", "state_callAt"] {
        let again = answer(
            wait::completed(
                &format!("{method} returns"),
                served.raw_json_request(&request(method), 1),
            )
            .await
            .unwrap()
            .0,
        );
        assert_eq!(again["result"], first["result"]);
    }
    assert_eq!(memo.executions(), 1);
    drop(served);
    drop(sdk);
    drop(tasks);
}

/// Through the serving path, `state_callAt` is admitted as `state_call` is, by the memo's
/// handler both names reach: with one permit of the pool and one call of the connection free, a
/// cold call executes, its producer taking the only permits; with every permit held, a repeat
/// under either name is answered from the memo.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_call_alias_is_admitted_by_the_memo_handler() {
    let (_directory, store, client) = runtime_client();
    let pool = Arc::new(tokio::sync::Semaphore::new(POOL_PERMITS));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        64 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0;
    let served = crate::rpc::replaced(
        sc_rpc_api::state::StateApiServer::into_rpc(sdk).remove_context(),
        &remote.client,
        tasks.spawn_handle(),
        Arc::clone(&memo),
        Arc::from("test"),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let config = crate::rpc::server::tests::configuration();
    let runtime = tokio::runtime::Handle::current();
    let (server, _methods) = start_test_server(
        crate::rpc::server::bind(&config, NonZero::<usize>::MIN).unwrap(),
        &runtime,
        served,
        Vec::new(),
        Arc::clone(&pool),
    );
    let address = server.listen_addrs()[0];
    let host = address.to_string();
    let hash = store.chain().genesis_hash();
    let call = |method: &str| {
        let body = serde_json::json!({"jsonrpc":"2.0", "id":1, "method":method, "params":["Core_version", "0x00", hash]})
            .to_string();
        let host = host.clone();
        async move {
            let answer = crate::rpc::server::tests::http(
                address,
                http::Method::POST,
                "/",
                &host,
                bytes::Bytes::from(body),
            )
            .await;
            serde_json::from_slice::<serde_json::Value>(answer.body()).unwrap()
        }
    };
    let one =
        wait::completed("the query acquires its pool permit", Arc::clone(&pool).acquire_owned())
            .await
            .unwrap();
    let cold = call("state_callAt").await;
    assert!(cold.get("result").is_some(), "{cold}");
    assert_eq!(memo.executions(), 1);
    let every =
        wait::completed("the query acquires its pool permit", Arc::clone(&pool).acquire_owned())
            .await
            .unwrap();
    for method in ["state_callAt", "state_call"] {
        let hit = call(method).await;
        assert_eq!(hit["result"], cold["result"], "{method}: {hit}");
    }
    assert_eq!(memo.executions(), 1);
    drop((one, every));
    let stopped = server.handle().clone();
    drop(server);
    wait::completed("the RPC server stops", stopped.stopped()).await;
    drop(tasks);
}

/// Bittensor starts two commitment pages beside a runtime request on its WebSocket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bittensor_commitment_pages_can_wait_beside_a_runtime_call() {
    let (_directory, store, client) = runtime_client();
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let mut sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0
    .into_rpc()
    .remove_context();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
    let pool = Arc::new(tokio::sync::Semaphore::new(POOL as usize));
    let memo = Arc::new(crate::rpc::memo::Memo::new(
        1 << 20,
        Arc::clone(&pool),
        Arc::new(tokio::sync::Semaphore::new(7)),
        shukuzo_store::SeedableRandomState::fixed(),
    ));
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let served = crate::rpc::replaced(
        sdk.clone(),
        &remote.client,
        tasks.spawn_handle(),
        Arc::clone(&memo),
        Arc::from("test"),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let config = crate::rpc::server::tests::configuration();
    let runtime = tokio::runtime::Handle::current();
    let (server, _methods) = start_test_server(
        crate::rpc::server::bind(&config, NonZero::<usize>::MIN).unwrap(),
        &runtime,
        served,
        crate::rpc::keys::Keys::new(Arc::clone(&remote.client)).entries(),
        Arc::clone(&pool),
    );
    let hash = store.chain().genesis_hash();
    let mut expected = BTreeMap::new();
    let mut requests = Vec::new();
    for (id, method, params) in [
        // Empty input selects the code-only answer and needs no serving permit.
        (1_u64, "state_call", serde_json::json!(["Core_version", "0x00", hash])),
        (2, "state_getKeysPaged", serde_json::json!(["0x", 100, "0x", hash])),
        (3, "state_getKeysPaged", serde_json::json!(["0x3a", 100, "0x3a", hash])),
    ] {
        let request =
            serde_json::json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params})
                .to_string();
        let answer = sdk.raw_json_request(&request, 1).await.unwrap().0;
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert!(answer.get("result").is_some(), "{answer}");
        if method == "state_getKeysPaged" {
            assert!(!answer["result"].as_array().unwrap().is_empty(), "{request}");
        }
        assert!(expected.insert(id, answer).is_none());
        requests.push(request);
    }
    let blocked = Arc::clone(&pool).acquire_many_owned(POOL).await.unwrap();
    let (mut sender, mut receiver) =
        jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
            .build(format!("ws://{}", server.listen_addrs()[0]).parse().unwrap())
            .await
            .unwrap();
    // reason: the exempt unsubscription witnesses that the server read all three requests
    // while the pool was held. The before-limit test retains one additional rejected call.
    requests.push(
        serde_json::json!({
            "jsonrpc":"2.0", "id":4, "method":"state_unsubscribeStorage", "params":["absent"]
        })
        .to_string(),
    );
    for request in requests {
        sender.send(request).await.unwrap();
    }
    let jsonrpsee::core::client::ReceivedMessage::Text(marker) =
        wait::completed("the last request is read", receiver.receive()).await.unwrap()
    else {
        panic!("an unsubscription returns one JSON answer");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&marker).unwrap(),
        serde_json::json!({"jsonrpc":"2.0", "id":4, "result":false})
    );
    drop(blocked);
    let mut received = BTreeMap::new();
    for _ in 0..expected.len() {
        let jsonrpsee::core::client::ReceivedMessage::Text(answer) =
            wait::completed("an admitted request is answered", receiver.receive()).await.unwrap()
        else {
            panic!("the admitted request returns one JSON answer");
        };
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert!(received.insert(answer["id"].as_u64().unwrap(), answer).is_none());
    }
    assert_eq!(received, expected);
    assert_eq!(memo.executions(), 1);
    let stopped = server.handle().clone();
    drop((sender, receiver, server));
    wait::completed("the RPC server stops", stopped.stopped()).await;
    drop(tasks);
}

async fn queued_paged_read(cancelled: bool) {
    let (_directory, store, client) = runtime_client();
    let sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0
    .into_rpc();
    let params = serde_json::json!([null, 2, null, store.chain().genesis_hash()]);
    let request = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "state_getKeysPaged", "params": params
    })
    .to_string();
    let expected = sdk.raw_json_request(&request, 1).await.unwrap().0;
    let decoded: serde_json::Value = serde_json::from_str(&expected).unwrap();
    assert_eq!(decoded["result"].as_array().unwrap().len(), 2);
    let params = params.to_string();
    let starts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&starts);
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let keys = crate::rpc::keys::Keys::new(Arc::clone(&remote.client));
    let producer: Arc<crate::rpc::answer::Producer> =
        Arc::new(move |params, extensions, writer| {
            let _ = counted.fetch_add(1, Ordering::Relaxed);
            keys.write(crate::rpc::keys::Method::KeysPaged, params, extensions, writer)
        });
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let first = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let connection = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 1);
    let held = first.acquire().await;
    let read = async || {
        let permits = connection.acquire().await;
        let response = crate::rpc::answer::tests::response(1 << 20, &Id::Number(1));
        let mut extensions = jsonrpsee::Extensions::new();
        let _ = extensions.insert(permits);
        let _ = extensions.insert(response.clone());
        let answer = crate::rpc::answer::native(
            &producer,
            Id::Number(1),
            Params::new(Some(&params)).into_owned(),
            response,
            extensions,
        )
        .await?;
        Ok::<_, ErrorObjectOwned>(String::from_utf8(answer.into_bytes().to_vec()).unwrap())
    };
    let mut waiting = Box::pin(read());
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!(connection.calls().available_permits(), 0);
    tokio::time::advance(2 * crate::rpc::concurrency::TARGET).await;
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!(starts.load(Ordering::Relaxed), 0);
    if cancelled {
        drop(waiting);
        assert_eq!(connection.calls().available_permits(), 1);
        drop(held);
        assert_eq!(starts.load(Ordering::Relaxed), 0);
        assert_eq!(pool.available_permits(), 1);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), read()).await.unwrap().unwrap(),
            expected
        );
    } else {
        drop(held);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), waiting).await.unwrap().unwrap(),
            expected
        );
    }
    assert_eq!(starts.load(Ordering::Relaxed), 1);
    assert_eq!(connection.calls().available_permits(), 1);
    assert_eq!(pool.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn paged_reads_wait_for_their_turn_and_answer_as_the_sdk() {
    queued_paged_read(false).await;
}

#[tokio::test(start_paused = true)]
async fn cancelling_queued_paged_reads_starts_no_worker() {
    queued_paged_read(true).await;
}

#[tokio::test]
async fn storage_reads_answer_as_the_sdk() {
    let (_directory, store, client) = runtime_client();
    let child = sp_storage::ChildInfo::new_default(b"listed");
    let parent = store.chain().genesis();
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
    let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
        [(b"a".as_slice(), Some(b"main".as_slice()))].into_iter(),
        core::iter::once((&child, [(b"a".as_slice(), Some(b"child".as_slice()))].into_iter())),
        sp_storage::StateVersion::V1,
    );
    let header = shukuzo_test_support::history::child(parent, root);
    let hash = header.hash();
    operation.update_db_storage(transaction).unwrap();
    operation
        .update_storage(
            vec![(b"a".to_vec(), Some(b"main".to_vec()))],
            vec![(child.storage_key().to_vec(), vec![(b"a".to_vec(), Some(b"child".to_vec()))])],
        )
        .unwrap();
    operation.set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Best).unwrap();
    store.commit_operation(operation).unwrap();

    let remote = RemoteFixture::new(store, Arc::clone(&client));
    let executor = Arc::new(sp_core::testing::TaskExecutor::new());
    let (state, children) = sc_rpc::state::new_full::<
        shukuzo_store::Store,
        shukuzo_core::block::Block,
        _,
    >(client, executor.clone());
    let mut sdk = state.into_rpc().remove_context();
    sdk.merge(children.into_rpc()).unwrap();
    let (state, children) = sc_rpc::state::new_full::<
        crate::rpc::remote::backend::RemoteBackend,
        shukuzo_core::block::Block,
        _,
    >(Arc::clone(&remote.client), executor);
    let mut served = state.into_rpc().remove_context();
    served.merge(children.into_rpc()).unwrap();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
    let _ = served.extensions_mut().insert(DenyUnsafe::No);
    let child = child.prefixed_storage_key();
    for key in ["0x61", "0xff"] {
        let keys = [key, "0xff", "0x61"];
        for (method, named, positional) in [
            (
                "state_getStorageHash",
                serde_json::json!({"key":key,"hash":hash}),
                serde_json::json!([key]),
            ),
            (
                "state_getStorageSize",
                serde_json::json!({"key":key,"hash":hash}),
                serde_json::json!([key]),
            ),
            (
                "childstate_getStorage",
                serde_json::json!({"child_storage_key":child,"key":key,"hash":hash}),
                serde_json::json!([child, key]),
            ),
            (
                "childstate_getStorageEntries",
                serde_json::json!({"child_storage_key":child,"keys":keys,"hash":hash}),
                serde_json::json!([child, keys]),
            ),
        ] {
            for params in [named, positional] {
                let request =
                    serde_json::json!({"jsonrpc":"2.0","id":1,"method":method,"params":params})
                        .to_string();
                let expected =
                    wait::completed("SDK storage read", sdk.raw_json_request(&request, 1))
                        .await
                        .unwrap()
                        .0;
                let actual =
                    wait::completed("remote storage read", served.raw_json_request(&request, 1))
                        .await
                        .unwrap()
                        .0;
                assert!(expected.contains("\"result\":"), "{request}: {expected}");
                assert_eq!(actual, expected, "{request}");
            }
        }
    }
}

/// The key-enumeration methods answer as the SDK's handlers on every request a state can answer:
/// the same keys and pairs in the same order, for each prefix, exclusive start key and page
/// length, under each name and alias, and the same refusals of an unsafe call, a page over the
/// bound, a child key of no child type and an unknown block.
#[tokio::test]
async fn key_methods_answer_as_the_sdk() {
    let (_directory, store, client) = runtime_client();
    let (state, child) = sc_rpc::state::new_full::<
        shukuzo_store::Store,
        shukuzo_core::block::Block,
        _,
    >(Arc::clone(&client), Arc::new(sp_core::testing::TaskExecutor::new()));
    let mut sdk = state.into_rpc().remove_context();
    sdk.merge(child.into_rpc().remove_context()).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let ours = crate::rpc::keys::Keys::new(Arc::clone(&remote.client)).entries();
    let genesis = store.chain().genesis_hash();
    let hex = |bytes: &[u8]| format!("0x{}", hex::encode(bytes));
    let held: Vec<Vec<u8>> =
        { client.storage_keys(genesis, None, None).unwrap().map(|key| key.0).collect() };
    assert!(held.len() > 1, "{held:?}");
    let mut prefixes = vec![Vec::new(), vec![0xFF]];
    let mut starts = vec![None, Some(vec![0xFF])];
    for key in &held {
        prefixes.push(key[..1].to_vec());
        prefixes.push(key.clone());
        starts.push(Some(key.clone()));
        starts.push(Some(key[..key.len() - 1].to_vec()));
    }
    let mut requests = Vec::new();
    for prefix in &prefixes {
        let prefix = serde_json::json!(hex(prefix));
        for method in ["state_getKeys", "state_getPairs"] {
            requests.push((method, serde_json::json!([prefix, genesis])));
            requests.push((method, serde_json::json!([prefix])));
        }
        let child = serde_json::json!(hex(b":child_storage:default:absent"));
        requests.push(("childstate_getKeys", serde_json::json!([child, prefix, genesis])));
        for start in &starts {
            let start = start.as_deref().map(hex);
            for count in [0, 1, 2, 1000, 1001] {
                for method in ["state_getKeysPaged", "state_getKeysPagedAt"] {
                    requests.push((method, serde_json::json!([prefix, count, start, genesis])));
                }
                for method in ["childstate_getKeysPaged", "childstate_getKeysPagedAt"] {
                    requests
                        .push((method, serde_json::json!([child, prefix, count, start, genesis])));
                }
            }
        }
    }
    requests.push(("state_getKeysPaged", serde_json::json!([null, 3, null, genesis])));
    requests.push(("childstate_getKeys", serde_json::json!([hex(b"a"), "0x", genesis])));
    requests.push(("state_getKeys", serde_json::json!(["0x", sp_core::H256::repeat_byte(7)])));
    for method in ["state_getKeys", "state_getPairs"] {
        for params in [
            serde_json::json!({"prefix":"0x", "hash":genesis}),
            serde_json::json!({"prefix":"0x", "unused":true}),
            serde_json::json!({"hash":genesis}),
            serde_json::json!({"prefix":true}),
            serde_json::json!([]),
            serde_json::json!(["0x", genesis, 7]),
        ] {
            requests.push((method, params));
        }
    }
    for method in ["state_getKeysPaged", "state_getKeysPagedAt"] {
        for params in [
            serde_json::json!({"count":2}),
            serde_json::json!({"prefix":null, "count":2, "startKey":"0x61", "hash":genesis}),
            serde_json::json!({"count":2, "start_key":"0x61"}),
            serde_json::json!({"count":2, "start_key":"0x61", "startKey":"0x62"}),
            serde_json::json!({"count":"two"}),
            serde_json::json!({"prefix":"0x"}),
            serde_json::json!({"count":1001, "hash":sp_core::H256::repeat_byte(7)}),
            serde_json::json!([null, 0]),
            serde_json::json!([null, 1, null, genesis, 7]),
        ] {
            requests.push((method, params));
        }
    }
    let child = hex(b":child_storage:default:absent");
    for method in ["childstate_getKeys", "childstate_getKeysPaged", "childstate_getKeysPagedAt"] {
        for params in [
            serde_json::json!({"child_storage_key":child, "prefix":"0x", "count":2, "hash":genesis}),
            serde_json::json!({"childStorageKey":child, "prefix":"0x", "count":2, "startKey":"0x61"}),
            serde_json::json!({"child_storage_key":child, "childStorageKey":child, "prefix":"0x", "count":2}),
            serde_json::json!({"child_storage_key":true, "prefix":"0x", "count":2}),
            serde_json::json!({"prefix":"0x", "count":2}),
            serde_json::json!({"childStorageKey":child}),
        ] {
            requests.push((method, params));
        }
    }
    for deny in [DenyUnsafe::No, DenyUnsafe::Yes] {
        let _ = sdk.extensions_mut().insert(deny);
        for (method, params) in &requests {
            let request = serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params
            })
            .to_string();
            let expected =
                wait::completed("the key request returns", sdk.raw_json_request(&request, 1))
                    .await
                    .unwrap()
                    .0;
            let params = params.to_string();
            let actual = wait::completed(
                "the key request returns",
                served_key(&ours, method, &params, Id::Number(1), usize::MAX, deny),
            )
            .await;
            assert_eq!(actual.as_bytes(), expected.as_bytes(), "{request}");
        }
        for (method, params) in [
            ("state_getKeys", r#"{"prefix":"0x","prefix":"0x61"}"#),
            ("state_getKeysPaged", r#"{"count":1,"count":2}"#),
            (
                "childstate_getKeysPaged",
                r#"{"childStorageKey":"0x","count":2,"start_key":null,"startKey":null}"#,
            ),
        ] {
            let request =
                format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{params}}}"#);
            let expected = sdk.raw_json_request(&request, 1).await.unwrap().0;
            let actual = served_key(&ours, method, params, Id::Number(1), usize::MAX, deny).await;
            assert_eq!(actual.as_bytes(), expected.as_bytes(), "{request}");
        }
    }
}

/// `method`'s answer to `params` under `id`, written by its key entry through the native path
/// the server runs it on, as the response bytes.
async fn served_key(
    entries: &crate::rpc::server::Entries,
    method: &str,
    params: &str,
    id: Id<'static>,
    maximum: usize,
    deny: DenyUnsafe,
) -> String {
    let Some((_, crate::rpc::server::Entry::Native(producer))) =
        entries.iter().find(|(name, _)| *name == method)
    else {
        panic!("{method} is a native key entry")
    };
    let response = crate::rpc::answer::tests::response(maximum, &id);
    let mut extensions = jsonrpsee::Extensions::new();
    let _ = extensions.insert(deny);
    let _ = extensions.insert(response.clone());
    let answer = tokio::time::timeout(
        Duration::from_secs(3),
        crate::rpc::answer::native(
            producer,
            id,
            Params::new(Some(params)).into_owned(),
            response,
            extensions,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    String::from_utf8(answer.into_bytes().to_vec()).unwrap()
}

async fn bounded_enumeration(
    module: &RpcModule<()>,
    method: &str,
    params: &str,
    maximum: usize,
) -> MethodResponse {
    let id = Id::Str("keys\"\n".into());
    let mut extensions = jsonrpsee::Extensions::new();
    let _ = extensions.insert(DenyUnsafe::No);
    let _ = extensions.insert(crate::rpc::answer::tests::response(maximum, &id));
    let MethodCallback::Async(callback) = module.method(method).unwrap() else {
        panic!("enumeration runs as a blocking callback")
    };
    tokio::time::timeout(
        Duration::from_secs(3),
        callback(id, Params::new(Some(params)).into_owned(), ConnectionId(0), maximum, extensions),
    )
    .await
    .unwrap()
}

fn enumeration_refuses_before_collecting(method: &'static str) {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for count in [64_u32, 512] {
                    let (_directory, store, client) = runtime_client();
                    let rows: Vec<_> = (0..count)
                        .map(|number| {
                            let mut key = vec![0x81; 2048];
                            key[2044..].copy_from_slice(&number.to_be_bytes());
                            (key, Some(vec![7; 4096]))
                        })
                        .collect();
                    let child = sp_storage::ChildInfo::new_default(b"listed");
                    let parent = store.chain().genesis();
                    let (root, transaction) = client
                        .state_at(parent.hash())
                        .unwrap()
                        .full_storage_root(
                            rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            core::iter::once((
                                &child,
                                rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            )),
                            sp_storage::StateVersion::V1,
                        );
                    let header = shukuzo_test_support::history::child(parent, root);
                    let mut operation = store.begin_operation().unwrap();
                    store.begin_state_operation(&mut operation, parent.hash()).unwrap();
                    operation.update_db_storage(transaction).unwrap();
                    operation
                        .update_storage(
                            rows.clone(),
                            vec![(child.storage_key().to_vec(), rows.clone())],
                        )
                        .unwrap();
                    operation
                        .set_block_data(
                            header.clone(),
                            Some(Vec::new()),
                            None,
                            None,
                            NewBlockState::Best,
                        )
                        .unwrap();
                    store.commit_operation(operation).unwrap();
                    let (state, child_state) = sc_rpc::state::new_full::<
                        shukuzo_store::Store,
                        shukuzo_core::block::Block,
                        _,
                    >(
                        Arc::clone(&client),
                        Arc::new(sp_core::testing::TaskExecutor::new()),
                    );
                    let mut sdk = state.into_rpc().remove_context();
                    sdk.merge(child_state.into_rpc().remove_context()).unwrap();
                    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
                    let ours = crate::rpc::keys::Keys::new(Arc::clone(&remote.client)).entries();
                    let id = || Id::Str("keys\"\n".into());
                    let params = |prefix: &str| {
                        let mut params = Vec::new();
                        if method.starts_with("childstate_") {
                            params.push(serde_json::json!(format!(
                                "0x{}", hex::encode(child.prefixed_storage_key().as_slice())
                            )));
                        }
                        params.push(serde_json::json!(prefix));
                        if method.contains("Paged") {
                            params.extend([serde_json::json!(count), serde_json::Value::Null]);
                        }
                        params.push(serde_json::json!(header.hash()));
                        serde_json::to_string(&params).unwrap()
                    };
                    let one = params(&format!("0x{}", hex::encode(&rows[0].0)));
                    let expected = bounded_enumeration(&sdk, method, &one, MAXIMUM).await;
                    assert!(expected.is_success(), "{method}: {}", expected.as_result());
                    let actual =
                        served_key(&ours, method, &one, id(), MAXIMUM, DenyUnsafe::No).await;
                    assert_eq!(actual, expected.as_result(), "{method}");

                    let all = params("0x81");
                    let expected = bounded_enumeration(&sdk, method, &all, MAXIMUM).await;
                    let error: serde_json::Value = serde_json::from_str(expected.as_result()).unwrap();
                    assert_eq!(
                        error["error"]["code"],
                        jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE,
                        "{method}: {error}"
                    );
                    let before = allocations::process().unwrap();
                    let actual =
                        served_key(&ours, method, &all, id(), MAXIMUM, DenyUnsafe::No).await;
                    let allocated = allocations::process().unwrap().since(before).bytes;
                    assert_eq!(actual, expected.as_result(), "{method}");
                    assert!(
                        allocated <= ALLOCATED,
                        "{method}: {count} rows allocated {allocated} bytes before refusal; maximum is {ALLOCATED}"
                    );
                }
            });
    });
}

#[test]
fn enumeration_refuses_before_collecting_main_keys() {
    enumeration_refuses_before_collecting("state_getKeys");
}

#[test]
fn enumeration_refuses_before_collecting_pairs() {
    enumeration_refuses_before_collecting("state_getPairs");
}

#[test]
fn enumeration_refuses_before_collecting_paged_keys() {
    enumeration_refuses_before_collecting("state_getKeysPaged");
}

#[test]
fn enumeration_refuses_before_collecting_child_keys() {
    enumeration_refuses_before_collecting("childstate_getKeys");
}

#[test]
fn enumeration_refuses_before_collecting_child_paged_keys() {
    enumeration_refuses_before_collecting("childstate_getKeysPaged");
}

/// `state_getKeys` and `state_getPairs` answer the SDK's whole list. A read that fails partway
/// ends the store's iteration with its error (the store's
/// `a_failed_read_ends_key_and_pair_iteration_with_its_error`), which `Keys::write` returns as the
/// answer's error.
#[tokio::test]
async fn key_methods_answer_the_sdks_whole_list() {
    let (_directory, store, client) = runtime_client();
    let mut sdk = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0
    .into_rpc()
    .remove_context();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let ours = crate::rpc::keys::Keys::new(Arc::clone(&remote.client)).entries();
    let genesis = store.chain().genesis_hash();
    for method in ["state_getKeys", "state_getPairs"] {
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": method, "params": ["0x", genesis]
        })
        .to_string();
        let whole: serde_json::Value = serde_json::from_str(
            &wait::completed("the key request returns", sdk.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0,
        )
        .unwrap();
        assert!(!whole["result"].as_array().unwrap().is_empty(), "{method}");
        let params = serde_json::json!(["0x", genesis]).to_string();
        let answered: serde_json::Value = serde_json::from_str(
            &wait::completed(
                "the key request returns",
                served_key(&ours, method, &params, Id::Number(1), usize::MAX, DenyUnsafe::No),
            )
            .await,
        )
        .unwrap();
        assert_eq!(answered["result"], whole["result"], "{method}");
    }
}

/// A JSON-RPC endpoint whose bound listener cannot join the runtime serving it reports that task's
/// failure over the failure channel so the serving process exits and respawns cleanly.
#[test]
fn a_json_rpc_listener_that_cannot_register_reports_failure() {
    let bound = crate::rpc::server::bind(
        &crate::rpc::server::tests::configuration(),
        NonZero::<usize>::MIN,
    )
    .unwrap();
    // reason: a runtime without its IO driver refuses the listener's registration.
    let serving = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let (server, mut failed) = crate::rpc::server::start_serving(
        bound,
        None,
        serving.handle(),
        crate::rpc::RemoteRpc::from_parts(RpcModule::new(()), Vec::new()),
        None,
        Arc::new(tokio::sync::Semaphore::new(1)),
        crate::sockets::FIRST_REQUEST,
    )
    .unwrap();
    let error = serving.block_on(failed.recv()).expect("acceptor failure reported");
    assert_eq!(error.to_string(), "task `json-rpc` panicked");
    drop(server);
}

fn xorshift_next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn xorshift_bytes(state: &mut u64, max_len: usize) -> Vec<u8> {
    let len = usize::try_from(xorshift_next(state)).unwrap() % (max_len + 1);
    let mut output = Vec::with_capacity(len);
    for _ in 0..len {
        output.push((xorshift_next(state) % 4) as u8);
    }
    output
}

#[test]
fn query_prefixes_match_brute_force() {
    let items =
        ["0x7a01020300", "0x7a010203ff", "0x7a010203", "0x7a0102", "0x7a01", "0x7a"].map(|key| {
            crate::rpc::ArchiveStorageDiffItem {
                key: String::from(key),
                return_type: crate::rpc::ArchiveStorageDiffType::Value,
                child_trie_key: None,
            }
        });
    let tries = crate::rpc::queries(Vec::from(items)).unwrap();
    assert_eq!(tries.len(), 1);
    assert_eq!(tries[0].values, vec![vec![0x7A]]);
    assert_eq!(tries[0].hashes, Vec::<Vec<u8>>::new());

    let mut seed = 0x517C_C1B7_2722_0A95_u64;
    let mut sets: Vec<Vec<Vec<u8>>> = vec![
        Vec::new(),
        vec![Vec::new()],
        vec![vec![0x7A], vec![0x7A, 0x01], vec![0x7A, 0x02], vec![0x7A], vec![0x7A, 0x01, 0x03]],
        vec![vec![0x01], Vec::new(), vec![0x01, 0x02]],
    ];
    for _ in 0..200 {
        let count = usize::try_from(xorshift_next(&mut seed)).unwrap() % 24;
        let mut set = Vec::with_capacity(count);
        for _ in 0..count {
            set.push(xorshift_bytes(&mut seed, 5));
        }
        sets.push(set);
    }

    for prefixes in sets {
        let minimized = crate::rpc::minimal(prefixes.clone());
        for pair in minimized.windows(2) {
            assert!(pair[0] < pair[1], "minimal prefixes must be strictly sorted");
            assert!(
                !pair[1].starts_with(&pair[0]),
                "minimal prefixes must not shadow each other: {:?} vs {:?}",
                pair[0],
                pair[1]
            );
        }
        let mut probes: Vec<Vec<u8>> = vec![Vec::new(), vec![0], vec![3], vec![0x7A], vec![0xFF]];
        for prefix in &prefixes {
            probes.push(prefix.clone());
            let mut extended = prefix.clone();
            extended.push(0);
            probes.push(extended);
            if let Some((&last, head)) = prefix.split_last() {
                probes.push(head.to_vec());
                if last > 0 {
                    let mut before = head.to_vec();
                    before.push(last - 1);
                    probes.push(before);
                }
                if last < u8::MAX {
                    let mut after = head.to_vec();
                    after.push(last + 1);
                    probes.push(after);
                }
            }
        }
        for _ in 0..64 {
            probes.push(xorshift_bytes(&mut seed, 6));
        }
        for key in probes {
            let brute = prefixes.iter().any(|prefix| key.starts_with(prefix));
            assert_eq!(
                crate::rpc::covers(&minimized, &key),
                brute,
                "covers mismatch for key={key:?}, prefixes={prefixes:?}, minimal={minimized:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_matches_sdk_for_overlapping_items() {
    for finalized in [false, true] {
        let (_directory, store, client, fork) = runtime_client_at_fork();
        let genesis = store.chain().genesis().clone();
        let base = if finalized {
            shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
            fork.header().clone()
        } else {
            genesis.clone()
        };
        let child_id = b"c1".to_vec();
        let commit = |parent: &shukuzo_core::block::Header,
                      changes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
                      child_changes: Vec<(Vec<u8>, Option<Vec<u8>>)>| {
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, parent.hash()).unwrap();
            let info = sp_storage::ChildInfo::new_default(&child_id);
            let (root, transaction) = operation.state().unwrap().unwrap().full_storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                core::iter::once((
                    &info,
                    child_changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                )),
                sp_storage::StateVersion::V1,
            );
            let header = shukuzo_core::block::Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                state_root: root,
                extrinsics_root: sp_runtime::traits::BlakeTwo256::ordered_trie_root(
                    Vec::new(),
                    sp_storage::StateVersion::V0,
                ),
                digest: shukuzo_test_support::history::digest(u64::from(parent.number) + 1),
            };
            operation.update_db_storage(transaction).unwrap();
            operation.update_storage(changes, vec![(child_id.clone(), child_changes)]).unwrap();
            let state = if finalized { NewBlockState::Final } else { NewBlockState::Best };
            operation.set_block_data(header.clone(), Some(Vec::new()), None, None, state).unwrap();
            store.commit_operation(operation).unwrap();
            header
        };

        let first = commit(
            &base,
            vec![
                (vec![0x7A, 0x01, 0xAA], Some(vec![1, 1])),
                (vec![0x7A, 0x02, 0x03, 0xBB], Some(vec![2, 2])),
                (vec![0x7A, 0x02, 0x04], Some(vec![3, 3])),
                (vec![0x7A, 0x05], Some(vec![4, 4])),
                (vec![0x80, 0x01], Some(vec![5, 5])),
                (vec![0x80, 0x02], Some(vec![6, 6])),
            ],
            vec![
                (vec![0x10, 0x01], Some(vec![0xAA])),
                (vec![0x10, 0x02], Some(vec![0xBB])),
                (vec![0x20, 0x01], Some(vec![0xCC])),
            ],
        );
        let second = commit(
            &first,
            vec![
                (vec![0x7A, 0x01, 0xAA], Some(vec![1, 9])),
                (vec![0x7A, 0x01, 0xBB], Some(vec![7, 7])),
                (vec![0x7A, 0x02, 0x03, 0xBB], Some(vec![2, 2])),
                (vec![0x7A, 0x02, 0x03, 0xCC], Some(vec![8, 8])),
                (vec![0x7A, 0x02, 0x04], None),
                (vec![0x7A, 0x05], Some(vec![4, 4])),
                (vec![0x80, 0x01], Some(vec![5, 9])),
                (vec![0x80, 0x02], Some(vec![6, 6])),
                (vec![0x80, 0x03], Some(vec![9, 9])),
            ],
            vec![
                (vec![0x10, 0x01], Some(vec![0xDD])),
                (vec![0x10, 0x02], Some(vec![0xBB])),
                (vec![0x10, 0x03], Some(vec![0xEE])),
                (vec![0x20, 0x01], None),
            ],
        );

        let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
        let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
        let mut served = crate::rpc::storage_diff_module(crate::rpc::StorageDiff {
            client: Arc::clone(&remote.client),
            executor: tasks.spawn_handle(),
        })
        .unwrap();
        let _ = served.extensions_mut().insert(DenyUnsafe::No);
        let mut sdk = sc_rpc_spec_v2::archive::Archive::<
            shukuzo_store::Store,
            shukuzo_core::block::Block,
            _,
        >::new(
            Arc::clone(&client),
            Arc::clone(&store),
            genesis.hash(),
            Arc::new(tasks.spawn_handle()),
        )
        .into_rpc();
        let _ = sdk.extensions_mut().insert(DenyUnsafe::No);

        let query = serde_json::json!([
            {"key": "0x7a01", "returnType": "value"},
            {"key": "0x7a02", "returnType": "value"},
            {"key": "0x7a", "returnType": "value"},
            {"key": "0x7a", "returnType": "hash"},
            {"key": "0x7a0203", "returnType": "hash"},
            {"key": "", "returnType": "hash"},
            {"key": "0x10", "returnType": "value", "childTrieKey": "0x6331"},
            {"key": "0x1001", "returnType": "value", "childTrieKey": "0x6331"},
            {"key": "0x10", "returnType": "hash", "childTrieKey": "0x6331"},
            {"key": "0x20", "returnType": "hash", "childTrieKey": "0x6331"}
        ]);
        let request = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "archive_v1_storageDiff",
            "params": [second.hash(), query, first.hash()]
        })
        .to_string();

        let (_, mut actual_rx) = served.raw_json_request(&request, 64).await.unwrap();
        let (_, mut expected_rx) = sdk.raw_json_request(&request, 64).await.unwrap();

        let mut actual_events = Vec::new();
        while let Some(raw) =
            tokio::time::timeout(Duration::from_secs(3), actual_rx.recv()).await.unwrap()
        {
            let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
            let done = value["params"]["result"]["event"] == "storageDiffDone";
            actual_events.push(value["params"]["result"].clone());
            if done {
                break;
            }
        }
        let mut expected_events = Vec::new();
        while let Some(raw) =
            tokio::time::timeout(Duration::from_secs(3), expected_rx.recv()).await.unwrap()
        {
            let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
            let done = value["params"]["result"]["event"] == "storageDiffDone";
            expected_events.push(value["params"]["result"].clone());
            if done {
                break;
            }
        }
        assert_eq!(actual_events, expected_events, "finalized={finalized}");
        assert!(actual_events.len() > 10, "expected multiple diff events");
    }
}

#[test]
fn common_ancestor_answers_finalized_displaced_and_unfinalized() {
    let (_directory, store, client, fork) = runtime_client_at_fork();
    shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
    let commit =
        |parent: &shukuzo_core::block::Header, tag: Option<&[u8]>, state: NewBlockState| {
            let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
            if let Some(tag) = tag {
                header.digest.push(sp_runtime::DigestItem::Other(tag.to_vec()));
            }
            let mut operation = store.begin_operation().unwrap();
            store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
            operation.update_storage(Vec::new(), Vec::new()).unwrap();
            operation.set_block_data(header.clone(), Some(Vec::new()), None, None, state).unwrap();
            store.commit_operation(operation).unwrap();
            header
        };

    let mut canonical = vec![store.chain().genesis().clone(), fork.header().clone()];
    for _ in 2..=10 {
        let next = commit(canonical.last().unwrap(), None, NewBlockState::Final);
        canonical.push(next);
    }
    let displaced_11 = commit(&canonical[10], Some(b"displaced"), NewBlockState::Normal);
    let displaced_12 = commit(&displaced_11, Some(b"displaced"), NewBlockState::Normal);
    for _ in 11..=15 {
        let next = commit(canonical.last().unwrap(), None, NewBlockState::Final);
        canonical.push(next);
    }
    let unfin_16a = commit(&canonical[15], Some(b"fork-a"), NewBlockState::Best);
    let unfin_17a = commit(&unfin_16a, Some(b"fork-a"), NewBlockState::Best);
    let unfin_16b = commit(&canonical[15], Some(b"fork-b"), NewBlockState::Normal);
    let unfin_17b = commit(&unfin_16b, Some(b"fork-b"), NewBlockState::Normal);
    let unfin_17c = commit(&unfin_16a, Some(b"fork-c"), NewBlockState::Normal);

    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let ancestor = |left: sp_core::H256, right: sp_core::H256| {
        let core::ops::ControlFlow::Continue(found) =
            crate::rpc::common_ancestor(&remote.client, &left, &right, &|| false).unwrap()
        else {
            panic!("not cancelled")
        };
        found
    };

    assert_eq!(ancestor(canonical[15].hash(), canonical[1].hash()), Some(1));
    assert_eq!(ancestor(canonical[1].hash(), canonical[15].hash()), Some(1));
    assert_eq!(ancestor(canonical[15].hash(), displaced_12.hash()), Some(10));
    assert_eq!(ancestor(displaced_12.hash(), canonical[15].hash()), Some(10));
    assert_eq!(ancestor(displaced_12.hash(), displaced_11.hash()), Some(11));
    assert_eq!(ancestor(unfin_17a.hash(), unfin_17b.hash()), Some(15));
    assert_eq!(ancestor(unfin_17a.hash(), unfin_17c.hash()), Some(16));
    assert_eq!(ancestor(unfin_17a.hash(), canonical[1].hash()), Some(1));
    assert_eq!(ancestor(canonical[15].hash(), sp_core::H256::repeat_byte(0xFF)), None);
}

#[tokio::test]
async fn code_errors_match_sdk_without_replay() {
    let (_directory, store, client) = runtime_client();
    let parent = store.chain().genesis().clone();
    let (root, _) = client.state_at(parent.hash()).unwrap().storage_root(
        core::iter::once((sp_core::storage::well_known_keys::CODE, None)),
        sp_storage::StateVersion::V1,
    );
    let header = shukuzo_test_support::history::child(&parent, root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation
        .update_storage(vec![(sp_core::storage::well_known_keys::CODE.to_vec(), None)], Vec::new())
        .unwrap();
    operation
        .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let missing = header.hash();

    let sdk_state = sc_rpc::state::new_full::<shukuzo_store::Store, shukuzo_core::block::Block, _>(
        Arc::clone(&client),
        Arc::new(sp_core::testing::TaskExecutor::new()),
    )
    .0;
    let mut sdk = sdk_state.into_rpc().remove_context();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);

    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let mut served = crate::rpc::state_metadata_module(remote.calls(memo(1 << 20))).unwrap();
    let _ = served.extensions_mut().insert(DenyUnsafe::No);

    for request in [
        serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "state_getMetadata",
            "params": [missing]
        })
        .to_string(),
        serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "state_call",
            "params": ["Core_version", "0x", missing]
        })
        .to_string(),
        serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "state_call",
            "params": ["Core_version", "0x00", missing]
        })
        .to_string(),
    ] {
        let expected =
            wait::completed("SDK request", sdk.raw_json_request(&request, 1)).await.unwrap().0;
        let actual = wait::completed("served request", served.raw_json_request(&request, 1))
            .await
            .unwrap()
            .0;
        assert_eq!(actual.as_bytes(), expected.as_bytes(), "{request}");
        assert!(actual.contains("`:code` hash not found"), "{actual}");
    }

    let entries = crate::rpc::point::entries(
        Arc::new(sc_rpc::chain::new_full(
            Arc::clone(&remote.client),
            Arc::new(sp_core::testing::TaskExecutor::new()),
        )),
        Arc::clone(&remote.client),
    );
    let Some((_, crate::rpc::server::Entry::Point(version_point))) =
        entries.iter().find(|(name, _)| *name == "state_getRuntimeVersion")
    else {
        panic!("state_getRuntimeVersion is a point entry");
    };
    let mut output = Vec::new();
    let point_err =
        version_point(Params::new(Some(&format!("[\"{missing:?}\"]"))), &mut output, usize::MAX)
            .unwrap_err();
    let point_reply =
        MethodResponse::response(Id::Number(1), ResponsePayload::<()>::error(point_err), 1 << 20);
    let version_req = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "state_getRuntimeVersion",
        "params": [missing]
    })
    .to_string();
    let sdk_version =
        wait::completed("SDK version", sdk.raw_json_request(&version_req, 1)).await.unwrap().0;
    assert_eq!(point_reply.as_result().as_bytes(), sdk_version.as_bytes());
}

#[tokio::test]
async fn archive_body_matches_sdk() {
    let (_directory, store, client, fork) = runtime_client_at_fork();
    shukuzo_store::testing::commit_empty(&store, &fork).unwrap();
    let genesis = store.chain().genesis().clone();
    let extrinsics = vec![
        sp_runtime::OpaqueExtrinsic::from_bytes(&vec![1_u8, 2, 3, 4].encode()).unwrap(),
        sp_runtime::OpaqueExtrinsic::from_bytes(&vec![0xAA_u8, 0xBB].encode()).unwrap(),
    ];
    let mut header = shukuzo_test_support::history::child(fork.header(), fork.header().state_root);
    header.extrinsics_root = sp_runtime::traits::BlakeTwo256::ordered_trie_root(
        extrinsics.iter().map(parity_scale_codec::Encode::encode).collect(),
        sp_storage::StateVersion::V0,
    );
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(header.clone(), Some(extrinsics), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();

    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let remote = RemoteFixture::new(Arc::clone(&store), Arc::clone(&client));
    let mut served = crate::rpc::archive_body_module(crate::rpc::BlockReads {
        client: Arc::clone(&remote.client),
    })
    .unwrap();
    let _ = served.extensions_mut().insert(DenyUnsafe::No);
    let mut sdk = sc_rpc_spec_v2::archive::Archive::<
        shukuzo_store::Store,
        shukuzo_core::block::Block,
        _,
    >::new(
        Arc::clone(&client),
        Arc::clone(&store),
        genesis.hash(),
        Arc::new(tasks.spawn_handle()),
    )
    .into_rpc();
    let _ = sdk.extensions_mut().insert(DenyUnsafe::No);

    for hash in [header.hash(), sp_core::H256::repeat_byte(0xAA), genesis.hash()] {
        let request = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "archive_v1_body",
            "params": [hash]
        })
        .to_string();
        let expected = wait::completed("SDK archive_v1_body", sdk.raw_json_request(&request, 1))
            .await
            .unwrap()
            .0;
        let actual =
            wait::completed("served archive_v1_body", served.raw_json_request(&request, 1))
                .await
                .unwrap()
                .0;
        assert_eq!(actual.as_bytes(), expected.as_bytes(), "hash={hash:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_rpc_builds_complete_surface_with_bittensor_payment_eth_and_safety() {
    let (_directory, store, client, below) = runtime_client_at_fork();
    shukuzo_store::testing::commit_empty(&store, &below).unwrap();
    while store.close().unwrap().is_some() {}
    let genesis_header = below.header().clone();
    let child_header = finalized_child(&store, &genesis_header);
    let (system_rpc_tx, _system_rpc_rx) =
        sc_utils::mpsc::tracing_unbounded("test-remote-rpc-system", 8);
    let (manual_seal_tx, _manual_seal_rx) = futures::channel::mpsc::channel(8);
    let remote = RemoteFixture::build(
        Arc::clone(&store),
        Arc::clone(&client),
        None,
        None,
        None,
        ServiceChannels { system_rpc_tx: Some(system_rpc_tx), manual_seal: Some(manual_seal_tx) },
        crate::boundary::UnsafeGate::Deny,
    );
    let tasks = sc_service::TaskManager::new(tokio::runtime::Handle::current(), None).unwrap();
    let spawner = tasks.spawn_handle();
    let chain_spec: Box<dyn sc_service::ChainSpec> = Box::new(
        sc_service::GenericChainSpec::<sc_service::NoExtension>::builder(&[], None)
            .with_name("Test")
            .with_id("test")
            .with_chain_type(sc_service::ChainType::Development)
            .build(),
    );
    let assembled = crate::rpc::build(crate::rpc::RemoteRpcParams {
        client: Arc::clone(&remote.client),
        pool: Arc::clone(&remote.pool),
        system: Arc::clone(&remote.system),
        service_methods: &remote.service_methods,
        control_permits: Arc::new(tokio::sync::Semaphore::new(2)),
        spawner,
        serving: Arc::new(tokio::sync::Semaphore::new(2)),
        runtime_slots: Arc::new(tokio::sync::Semaphore::new(4)),
        input: crate::rpc::server::input().unwrap(),
        chain_spec,
        impl_name: String::from("shukuzo"),
        impl_version: String::from("0.1.0"),
        pruning: shukuzo_store::pruning::Pruning::default(),
        warp_sync_checkpoint_rpc: true,
        max_subs_per_conn: 16,
        clock,
        filter_seed: [7, 19],
        hasher: shukuzo_store::SeedableRandomState::fixed(),
        prometheus_registry: None,
    })
    .unwrap();
    let (mut module, entries) = assembled.into_parts();
    let _ = module.extensions_mut().insert(DenyUnsafe::No);
    remote.sync_consensus(true);

    // Query `rpc_methods` and verify full surface parity across Substrate, Archive, Frontier/Eth,
    // Payment, Bittensor (all 40 subtensor_* methods), custom control/status, and direct entries.
    let (raw, _) = module
        .raw_json_request(r#"{"jsonrpc":"2.0","id":1,"method":"rpc_methods","params":[]}"#, 1)
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let advertised: std::collections::BTreeSet<&str> = parsed["result"]["methods"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| name.as_str().unwrap())
        .collect();
    let entry_names: std::collections::BTreeSet<&str> =
        entries.iter().map(|(name, _)| *name).collect();

    assert!(!entry_names.is_empty(), "direct point/key entries must be present");
    for name in &entry_names {
        assert!(advertised.contains(name), "direct entry `{name}` missing from rpc_methods");
    }
    for required in [
        "system_health",
        "system_name",
        "system_version",
        "system_chain",
        "system_syncState",
        "system_addLogFilter",
        "system_resetLogFilter",
        "shukuzo_status",
        "chain_getBlock",
        "chain_getHeader",
        "chain_getBlockHash",
        "state_call",
        "state_getMetadata",
        "state_getRuntimeVersion",
        "state_getStorage",
        "state_getKeysPaged",
        "state_queryStorage",
        "state_queryStorageAt",
        "author_submitExtrinsic",
        "author_generatePqConsensusKeys",
        "grandpa_genRecoveryWarpSyncCheckpoint",
        "engine_createBlock",
        "engine_finalizeBlock",
        "archive_v1_body",
        "archive_v1_call",
        "archive_v1_storageDiff",
        "payment_queryInfo",
        "payment_queryFeeDetails",
        "eth_blockNumber",
        "eth_call",
        "eth_getBlockByHash",
        "eth_getBlockByNumber",
        "eth_getLogs",
        "eth_getTransactionReceipt",
        "eth_sendRawTransaction",
        "eth_syncing",
        "eth_subscribe",
        "net_listening",
        "net_peerCount",
        "web3_clientVersion",
        "debug_getBadBlocks",
    ] {
        assert!(advertised.contains(required), "missing required RPC method `{required}`");
    }
    for subtensor_method in crate::rpc::subtensor::names() {
        assert!(
            advertised.contains(subtensor_method),
            "missing Bittensor method `{subtensor_method}`"
        );
    }
    #[cfg(target_os = "linux")]
    assert!(advertised.contains("babe_epochAuthorship"), "missing babe_epochAuthorship");

    // Verify N-side UnsafeGate::Deny is propagated as UnsafeRpcError across boundary-backed methods.
    let genesis = genesis_header.hash();
    let child = child_header.hash();
    let state_unsafe =
        ErrorObjectOwned::from(sc_rpc_api::state::Error::from(sc_rpc_api::UnsafeRpcError)).code();
    let rpc_unsafe = ErrorObjectOwned::from(sc_rpc_api::UnsafeRpcError).code();
    for (request, expected_code) in [
        (
            serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "state_queryStorage",
                "params": [["0x01"], genesis, child]
            })
            .to_string(),
            state_unsafe,
        ),
        (
            serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "system_addReservedPeer",
                "params": ["/ip4/127.0.0.1/tcp/30333/p2p/12D3KooWTest"]
            })
            .to_string(),
            rpc_unsafe,
        ),
        (
            serde_json::json!({
                "jsonrpc": "2.0", "id": 1, "method": "author_generatePqConsensusKeys",
                "params": [null, "ml-dsa-65", format!("0x{}", hex::encode([0x11_u8; 32]))]
            })
            .to_string(),
            rpc_unsafe,
        ),
    ] {
        let (reply, _) = module.raw_json_request(&request, 1).await.unwrap();
        let value: serde_json::Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(
            value["error"]["code"], expected_code,
            "expected UnsafeRpcError for {request}, got {value}"
        );
    }
}
