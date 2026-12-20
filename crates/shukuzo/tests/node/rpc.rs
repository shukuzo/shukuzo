//! The node's JSON-RPC over `Store`: the SDK's set as `spawn_tasks` mounts it, under sc-cli's
//! configuration.

mod babe;
pub(crate) mod differential;
mod ethereum;
mod keystore;
mod payment;
#[path = "../../../../docs/types/read_proof.rs"]
mod read_proof_example;
mod subtensor;
mod system;

use core::net::SocketAddr;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use frame_metadata::RuntimeMetadataPrefixed;
use frame_metadata::v14::StorageEntryType;
use futures::FutureExt as _;
use jsonrpsee::client_transport::ws::WsTransportClientBuilder;
use jsonrpsee::core::client::{ClientBuilder, ClientT as _, SubscriptionClientT as _};
use jsonrpsee::types::{ErrorCode, ErrorObjectOwned};
use jsonrpsee::{RpcModule, rpc_params};
use parity_scale_codec::Encode;
use redb::{ReadableDatabase as _, ReadableTableMetadata as _, TableHandle as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_client_api::{CallExecutor as _, ExecutorProvider as _, Finalizer as _, HeaderBackend as _};
use sc_consensus::BlockImport as _;
use sc_rpc::SubscriptionTaskExecutor;
use sc_rpc_api::DenyUnsafe;
use sc_service::config::PrometheusConfig;
use sc_service::{ChainSpec, RpcHandlers, TaskManager};
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use shukuzo_node::{cli, service};
use shukuzo_store::Store;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Count;
use shukuzo_test_support::{generated, history, runtime};
use shukuzo_test_utils::wait;
use sp_core::traits::CallContext;
use sp_core::{H256, OpaqueMetadata, Pair as _};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, InMemoryBackend};
use sp_storage::{ChildInfo, StateVersion, well_known_keys};
use substrate_prometheus_endpoint::Registry;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tracing_log::log;

use crate::node;

/// The chain input whose genesis holds only the generated runtime, finalized from its first hard
/// fork `first`.
fn document(first: (H256, u32)) -> Vec<u8> {
    generated::document(&[first])
}

/// The generated chain finalized from genesis.
fn genesis() -> (H256, u32) {
    (generated::genesis().hash(), 0)
}

pub(crate) fn rpc_listeners(
    config: &sc_service::Configuration,
    run: &cli::Run,
) -> service::Listeners {
    service::reserve(config, run, core::num::NonZero::<usize>::MIN).unwrap()
}

fn socket_multiaddr(address: &SocketAddr) -> sc_network::Multiaddr {
    let mut multiaddr = sc_network::Multiaddr::empty();
    match address.ip() {
        core::net::IpAddr::V4(ip) => multiaddr.push(sc_network::multiaddr::Protocol::Ip4(ip)),
        core::net::IpAddr::V6(ip) => multiaddr.push(sc_network::multiaddr::Protocol::Ip6(ip)),
    }
    multiaddr.push(sc_network::multiaddr::Protocol::Tcp(address.port()));
    multiaddr
}

#[clippy::has_significant_drop]
struct ServingRpcInner {
    rpc: RpcHandlers,
    server: Option<shukuzo_node::rpc::server::Server>,
    prometheus: Option<tokio::task::JoinHandle<()>>,
    remote_client: Arc<shukuzo_node::rpc::remote::client::RemoteClient>,
    runtime_slots: Arc<tokio::sync::Semaphore>,
    shared_page_writer: Option<Arc<shukuzo_workers::shared_page::SharedPageWriter>>,
    #[cfg(target_os = "linux")]
    wakeup: Option<shukuzo_node::rpc::remote::client::WakeupThread>,
    boundary_pool: Arc<shukuzo_node::boundary::BoundaryPool>,
    boundary_server: Option<service::BoundaryServer>,
}

impl Drop for ServingRpcInner {
    fn drop(&mut self) {
        if let Some(task) = self.prometheus.take() {
            task.abort();
        }
        drop(self.server.take());
        #[cfg(target_os = "linux")]
        drop(self.wakeup.take());
        self.boundary_pool.close_all();
        if let Some(server) = self.boundary_server.take() {
            server.join_blocking();
        }
    }
}

#[derive(Clone)]
pub(crate) struct ServingRpc(Arc<ServingRpcInner>);

impl ServingRpc {
    pub(crate) fn remote_client(&self) -> &Arc<shukuzo_node::rpc::remote::client::RemoteClient> {
        &self.0.remote_client
    }

    pub(crate) fn runtime_slots(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.0.runtime_slots
    }

    pub(crate) fn sync_shared_page(&self, store: &Store) {
        if let Some(writer) = &self.0.shared_page_writer {
            let current = writer.snapshot();
            let info = sc_client_api::HeaderBackend::info(store);
            let gap = info.block_gap.map(|gap| (gap.start, gap.end));
            writer.publish_chain(&shukuzo_workers::shared_page::ChainUpdate {
                seq: current.chain_seq,
                best_hash: info.best_hash.0,
                best_number: info.best_number,
                finalized_hash: info.finalized_hash.0,
                finalized_number: info.finalized_number,
                has_finalized_state: info.finalized_state.is_some(),
                number_leaves: u32::try_from(info.number_leaves).unwrap_or(u32::MAX),
                block_gap: gap,
                is_babe: current.is_babe(),
            });
        }
    }
}

impl core::ops::Deref for ServingRpc {
    type Target = RpcHandlers;

    fn deref(&self) -> &Self::Target {
        &self.0.rpc
    }
}

pub(crate) fn start_serving_node(
    listeners: service::Listeners,
    config: sc_service::Configuration,
    run: &cli::Run,
    partial: service::Service,
    started: &service::Moment,
    sealing: Option<cli::Sealing>,
) -> (service::Started, ServingRpc) {
    start_serving_node_with_registry(listeners, config, run, partial, started, sealing, None)
}

fn start_serving_node_with_registry(
    listeners: service::Listeners,
    mut config: sc_service::Configuration,
    run: &cli::Run,
    partial: service::Service,
    started: &service::Moment,
    sealing: Option<cli::Sealing>,
    serving_registry: Option<&Registry>,
) -> (service::Started, ServingRpc) {
    let store = Arc::clone(&partial.parts.backend);
    let width = listeners.width();
    let id_provider = config.rpc.id_provider.take();
    let serving_config = shukuzo_node::rpc::server::ServingConfiguration::try_from_node(
        &config,
        run,
        &cli::Log { directives: Vec::new(), colored: false },
        &store,
        [7, 19],
        0,
    )
    .unwrap();
    let chain_spec = serving_config.chain_spec().unwrap();
    let runtime = config.tokio_handle.clone();
    let (serving_listeners, p2p_flag) = listeners.release();
    let shukuzo_node::rpc::ChildListeners {
        rpc: rpc_listeners,
        prometheus: prom_listener,
        registry: node_registry,
    } = serving_listeners.into_child_listeners();
    let (started, boundary) = service::start(p2p_flag, width, config, partial, started, sealing)
        .map_err(|failure| failure.error)
        .unwrap();

    let mut fast_n = Vec::new();
    let mut fast_c = Vec::new();
    let mut ctrl_n = Vec::new();
    let mut ctrl_c = Vec::new();
    for _ in 0..4 {
        let (node_end, client_end) = std::os::unix::net::UnixStream::pair().unwrap();
        fast_n.push(node_end);
        fast_c.push(client_end);
    }
    for _ in 0..2 {
        let (node_end, client_end) = std::os::unix::net::UnixStream::pair().unwrap();
        ctrl_n.push(node_end);
        ctrl_c.push(client_end);
    }
    let boundary_server = boundary.serve_lanes(fast_n, ctrl_n, Vec::new());

    let shared_page_writer = boundary.shared_page().cloned();
    #[cfg(target_os = "linux")]
    let shared_page = Arc::new(shared_page_writer.as_ref().unwrap().reader().unwrap());
    #[cfg(not(target_os = "linux"))]
    let shared_page = {
        let info = sc_client_api::HeaderBackend::info(store.as_ref());
        let mut snap = shukuzo_workers::shared_page::Snapshot::initial(&info.genesis_hash.0, 0);
        snap.best_hash = info.best_hash.0;
        snap.best_number = info.best_number;
        snap.finalized_hash = info.finalized_hash.0;
        snap.finalized_number = info.finalized_number;
        Arc::new(shukuzo_workers::shared_page::SharedPageReader::from_snapshot(&snap))
    };

    let on_fatal: shukuzo_node::boundary::OnFatal = Arc::new(|_| {});
    let boundary_pool = Arc::new(
        shukuzo_node::boundary::BoundaryPool::try_new(
            fast_c,
            ctrl_c,
            Vec::new(),
            Arc::clone(&on_fatal),
        )
        .unwrap(),
    );
    let transport: Arc<dyn shukuzo_node::boundary::BoundaryTransport> =
        Arc::<shukuzo_node::boundary::BoundaryPool>::clone(&boundary_pool);
    let client_boundary = shukuzo_node::boundary::BoundaryClient::new(transport);
    let backend = Arc::new(shukuzo_node::rpc::remote::backend::RemoteBackend::new(
        client_boundary.clone(),
        Arc::clone(&shared_page),
    ));
    let form_store = Arc::clone(&store);
    let receive_form: shukuzo_node::rpc::remote::executor::FormReceiver =
        Arc::new(move |code_hash, _file| {
            form_store.worker_form(code_hash).unwrap().wait(None).unwrap()
        });
    let executor = shukuzo_node::rpc::remote::executor::RemoteCallExecutor::try_new(
        Arc::clone(&backend),
        receive_form,
    )
    .unwrap();
    let remote_client = Arc::new(shukuzo_node::rpc::remote::client::RemoteClient::new(
        backend,
        executor,
        Arc::clone(&shared_page),
    ));
    let remote_pool = Arc::new(shukuzo_node::rpc::remote::services::RemotePool::new(
        client_boundary.clone(),
        Arc::clone(&shared_page),
    ));
    let remote_system = Arc::new(shukuzo_node::rpc::remote::services::RemoteSystem::new(
        client_boundary.clone(),
        shared_page,
    ));
    #[cfg(target_os = "linux")]
    let wakeup = Some(
        remote_client
            .spawn_wakeup_thread(Arc::clone(&remote_pool), Arc::clone(&remote_system), on_fatal)
            .unwrap(),
    );
    let spawner = started.task_manager.spawn_handle();
    let service_methods = boundary.static_service_methods();
    let control_permits = Arc::new(tokio::sync::Semaphore::new(2));
    let bound = shukuzo_node::rpc::server::try_from_listeners(
        &serving_config.rpc,
        rpc_listeners,
        core::num::NonZero::<usize>::MIN,
    )
    .unwrap();
    let serving = Arc::new(tokio::sync::Semaphore::new(bound.width().get()));
    let runtime_slots = Arc::new(tokio::sync::Semaphore::new(
        usize::try_from(serving_config.offchain_runtime_slots.get()).unwrap(),
    ));
    let input = Arc::clone(bound.input());
    let rpc_registry = serving_registry.or(node_registry.as_ref());
    let remote_rpc = shukuzo_node::rpc::build(shukuzo_node::rpc::RemoteRpcParams {
        client: Arc::clone(&remote_client),
        pool: remote_pool,
        system: remote_system,
        service_methods: &service_methods,
        control_permits,
        spawner,
        serving: Arc::clone(&serving),
        runtime_slots: Arc::clone(&runtime_slots),
        input,
        chain_spec,
        impl_name: serving_config.impl_name,
        impl_version: serving_config.impl_version,
        pruning: serving_config.pruning,
        warp_sync_checkpoint_rpc: serving_config.warp_sync_checkpoint_rpc,
        max_subs_per_conn: serving_config.rpc.max_subs_per_conn,
        clock: || tokio::time::Instant::now().into_std(),
        filter_seed: serving_config.filter_seed,
        hasher: shukuzo_store::SeedableRandomState::fixed(),
        prometheus_registry: rpc_registry,
    })
    .unwrap();
    let mut rpc_module = remote_rpc.module().clone();
    let _ = rpc_module.extensions_mut().insert(DenyUnsafe::No);
    let (server, _failed) = shukuzo_node::rpc::server::start_serving(
        bound,
        rpc_registry,
        &runtime,
        remote_rpc,
        id_provider,
        Arc::clone(&serving),
        shukuzo_node::sockets::FIRST_REQUEST,
    )
    .unwrap();
    let prometheus = prom_listener.map(|listener| {
        runtime.spawn(async move {
            let _ = shukuzo_node::rpc::server::prometheus::serve_remote(
                listener,
                Registry::new(),
                client_boundary,
                shukuzo_node::sockets::FIRST_REQUEST,
                serving,
            )
            .await;
        })
    });
    let listen_addrs: Vec<sc_network::Multiaddr> =
        server.listen_addrs().iter().map(socket_multiaddr).collect();
    let rpc = RpcHandlers::new(Arc::new(rpc_module), listen_addrs);
    (
        started,
        ServingRpc(Arc::new(ServingRpcInner {
            rpc,
            server: Some(server),
            prometheus,
            remote_client,
            runtime_slots,
            shared_page_writer,
            #[cfg(target_os = "linux")]
            wakeup,
            boundary_pool,
            boundary_server: Some(boundary_server),
        })),
    )
}

/// A started node, with the parts an SDK node's own JSON-RPC set is built over.
struct Node {
    chain_spec: Box<dyn ChainSpec>,
    rpc: ServingRpc,
    client: Arc<service::Client>,
    store: Arc<Store>,
    tasks: Arc<parking_lot::Mutex<TaskManager>>,
    ended: futures::future::Shared<futures::future::BoxFuture<'static, String>>,
    pool: Arc<service::TransactionPool>,
    consensus: service::consensus::Consensus,
}

/// A node over an empty store at `path`, started as the service starts it under the binary's
/// configuration from `args`, with its Prometheus metrics in `registry` where one is given.
fn start(path: &Path, first: (H256, u32), args: &[&str], registry: Option<Registry>) -> Node {
    let document = document(first);
    let (mut config, command) = node::configuration(&document, path, args, 32);
    config.prometheus_config = registry
        .map(|registry| PrometheusConfig { port: "127.0.0.1:0".parse().unwrap(), registry });
    configured(config, command, &document)
}

fn configured(config: sc_service::Configuration, command: node::Command, document: &[u8]) -> Node {
    let (store, genesis) = node::store(&config, &command, document).unwrap();
    configured_store(config, command.run(), store, genesis, &service::Moment::now())
}

fn configured_store(
    config: sc_service::Configuration,
    run: &cli::Run,
    store: Arc<Store>,
    genesis: shukuzo_store::genesis::Rooted,
    started: &service::Moment,
) -> Node {
    let partial = service::new_partial(&config, Arc::clone(&store), genesis).unwrap();
    let consensus = partial.parts.consensus.clone();
    let (client, pool) =
        (Arc::clone(&partial.parts.client), Arc::clone(&partial.parts.transaction_pool));
    let chain_spec = config.chain_spec.cloned_box();
    let (service::Started { task_manager: tasks, network: _, shutdown: _ }, rpc) =
        start_serving_node(rpc_listeners(&config, run), config, run, partial, started, None);
    let tasks = Arc::new(parking_lot::Mutex::new(tasks));
    let ended = {
        let tasks = Arc::clone(&tasks);
        let store = Arc::clone(&store);
        async move {
            tokio::select! {
                biased;
                failed = node::failed(&store) => failed,
                result = futures::future::poll_fn(|cx| tasks.lock().future().as_mut().poll(cx)) => {
                    format!("the RPC node's task manager ended: {result:?}")
                }
            }
        }
        .boxed()
        .shared()
    };
    Node { chain_spec, rpc, client, store, tasks, ended, pool, consensus }
}

impl Node {
    /// Drops the node's handles, whose transaction pool its background task serves until the
    /// last handle drops, then ends its tasks.
    async fn shutdown(self) {
        let Self { chain_spec: _, rpc, client, store, tasks, ended, pool, consensus } = self;
        drop(ended);
        let tasks = Arc::try_unwrap(tasks)
            .map_err(|_| "an RPC wait still owns the task manager")
            .unwrap()
            .into_inner();
        let closed = store.closed();
        drop((rpc, client, store, pool, consensus));
        shukuzo_test_support::service::shutdown(tasks).await;
        shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;
    }

    /// The local IPv4 address of the node's JSON-RPC server.
    fn address(&self) -> SocketAddr {
        let address = self.rpc.listen_addresses()[0].to_string();
        let parts = address.split('/').collect::<Vec<_>>();
        assert_eq!((parts[1], parts[3]), ("ip4", "tcp"), "{address}");
        format!("{}:{}", parts[2], parts[4]).parse().unwrap()
    }

    async fn wait<T>(&self, what: &str, event: impl Future<Output = T>) -> T {
        wait::value(
            what,
            shukuzo_test_utils::process::PROGRESS,
            || {
                let info = self.client.info();
                format!(
                    "RPC {}; best {}, finalized {}",
                    self.address(),
                    info.best_number,
                    info.finalized_number
                )
            },
            async { format!("{} while waiting until {what}", self.ended.clone().await) },
            event,
        )
        .await
    }

    /// The node's answer to calling `method` with `params`.
    async fn call(&self, method: &str, params: Value) -> Value {
        serde_json::from_slice(&self.served(method, params).await).unwrap()
    }

    /// The bytes of the node's served answer to calling `method` with `params`.
    async fn served(&self, method: &str, params: Value) -> Vec<u8> {
        self.wait(&format!("the HTTP answer to {method}"), async {
            let mut stream = self.send(method, params).await;
            let mut response = Vec::new();
            let _ = stream.read_to_end(&mut response).await.unwrap();
            let end = response.windows(4).position(|bytes| bytes == b"\r\n\r\n").unwrap();
            response.split_off(end + 4)
        })
        .await
    }

    /// The node's HTTP connection after sending it the call of `method` with `params`, the server
    /// asked to close it after its answer.
    async fn send(&self, method: &str, params: Value) -> TcpStream {
        self.wait(&format!("the HTTP connection for {method}"), async {
            let mut stream = TcpStream::connect(self.address()).await.unwrap();
            self.write(&mut stream, method, params, "close").await;
            stream
        })
        .await
    }

    /// Writes the call of `method` with `params` to `stream` under the `Connection` header
    /// `connection`.
    async fn write(&self, stream: &mut TcpStream, method: &str, params: Value, connection: &str) {
        self.wait(
            &format!("the HTTP request for {method} is written"),
            async {
                let request = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
                let body = serde_json::to_vec(&request).unwrap();
                let head = format!(
                    "POST / HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {connection}\r\n\r\n",
                    self.address(),
                    body.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            },
        )
        .await
    }

    /// The SDK's own JSON-RPC module over the node's client and store, as `gen_rpc_module` builds
    /// it under the pruning sc-cli parses from `flags`, its calls checked against `deny_unsafe`.
    fn sdk(&self, flags: &[&str], deny_unsafe: DenyUnsafe) -> RpcModule<()> {
        self.sdk_with_keystore(
            flags,
            deny_unsafe,
            sc_service::KeystoreContainer::new(&sc_service::config::KeystoreConfig::InMemory)
                .unwrap()
                .keystore(),
        )
    }

    fn sdk_with_keystore(
        &self,
        flags: &[&str],
        deny_unsafe: DenyUnsafe,
        keystore: sp_keystore::KeystorePtr,
    ) -> RpcModule<()> {
        let pruning = pruning(flags);
        #[expect(
            clippy::result_large_err,
            reason = "the SDK's own `sc_service::Error`, which an `rpc_builder` returns"
        )]
        let rpc_builder = |_: SubscriptionTaskExecutor| -> Result<_, sc_service::Error> {
            Ok(RpcModule::new(()))
        };
        let mut module = sc_service::gen_rpc_module(
            self.tasks.lock().spawn_handle(),
            Arc::clone(&self.client),
            Arc::clone(&self.pool),
            keystore,
            sc_utils::mpsc::tracing_unbounded("mpsc_system_rpc", 1).0,
            String::from(cli::NAME),
            String::from(cli::version()),
            self.chain_spec.as_ref(),
            &pruning.0,
            pruning.1,
            Arc::clone(&self.store),
            &rpc_builder,
            None,
        )
        .unwrap();
        let _ = module.extensions_mut().insert(deny_unsafe);
        module
    }

    /// Imports the child of `parent` with `changes` over `state`, its parent's state, as `new`.
    fn import(
        &self,
        parent: &Header,
        state: &mut InMemoryBackend<BlakeTwo256>,
        changes: Changes,
        new: NewBlockState,
    ) -> Header {
        self.import_body(parent, state, changes, new, Vec::new())
    }

    /// Imports the child of `parent` with `changes` over `state`, its parent's state, and `body`,
    /// as `new`.
    fn import_body(
        &self,
        parent: &Header,
        state: &mut InMemoryBackend<BlakeTwo256>,
        changes: Changes,
        new: NewBlockState,
        body: Vec<sp_runtime::OpaqueExtrinsic>,
    ) -> Header {
        self.import_block(
            parent,
            state,
            changes,
            new,
            body,
            history::digest(u64::from(parent.number) + 1),
        )
    }

    fn import_block(
        &self,
        parent: &Header,
        state: &mut InMemoryBackend<BlakeTwo256>,
        changes: Changes,
        new: NewBlockState,
        body: Vec<sp_runtime::OpaqueExtrinsic>,
        digest: sp_runtime::Digest,
    ) -> Header {
        self.attempt(parent, state, changes, new, body, digest).unwrap()
    }

    /// Imports the child of `parent` as `import_block` does, returning the store's refusal.
    fn attempt(
        &self,
        parent: &Header,
        state: &mut InMemoryBackend<BlakeTwo256>,
        changes: Changes,
        new: NewBlockState,
        body: Vec<sp_runtime::OpaqueExtrinsic>,
        digest: sp_runtime::Digest,
    ) -> Result<Header, Box<sp_blockchain::Error>> {
        let version = self.client.state_at(parent.hash()).unwrap().execution_version().unwrap().0;
        let (root, transaction) = state.full_storage_root(
            changes
                .iter()
                .filter(|(child, _)| child.is_none())
                .flat_map(|(_, rows)| rows)
                .map(|(key, value)| (key.as_slice(), value.as_deref())),
            changes.iter().filter_map(|(child, rows)| {
                child.as_ref().map(|child| {
                    (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                })
            }),
            version,
        );
        state.apply_transaction(root, transaction.clone());
        let mut header = history::child(parent, root);
        header.digest = digest;
        header.extrinsics_root = <BlakeTwo256 as sp_runtime::traits::Hash>::ordered_trie_root(
            body.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        );
        let (mut main, mut children) = (Vec::new(), Vec::new());
        for (child, writes) in changes {
            match child {
                Some(child) => children.push((child.storage_key().to_vec(), writes)),
                None => main.extend(writes),
            }
        }
        let mut operation = self.store.begin_operation().unwrap();
        self.store.begin_state_operation(&mut operation, parent.hash()).unwrap();
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(main, children).unwrap();
        operation.set_block_data(header.clone(), Some(body), None, None, new).unwrap();
        self.store.commit_operation(operation).map_err(Box::new)?;
        self.rpc.sync_shared_page(&self.store);
        Ok(header)
    }
}

/// The SDK's state and block pruning by which the node selects its JSON-RPC set over a new store
/// started with `flags`.
fn pruning(flags: &[&str]) -> (Option<sc_service::PruningMode>, sc_service::BlocksPruning) {
    let line = ["shukuzo"].iter().chain(flags).map(std::ffi::OsString::from).collect::<Vec<_>>();
    let cli::Command::Run(run) = cli::options::parse(&line).unwrap().command else {
        panic!("service command");
    };
    let request = cli::pruning::parse(run.pruning, cli::pruning::Existence::New);
    let kept = |count| match count {
        Count::All => None,
        Count::Last(blocks) => Some(blocks),
        Count::Stored => panic!("a new store states its pruning"),
    };
    let (states, blocks) = cli::pruning::sdk(&shukuzo_store::pruning::Pruning {
        states: kept(request.states),
        blocks: kept(request.blocks),
    });
    (Some(states), blocks)
}

/// A block's writes, by trie.
type Changes = Vec<(Option<ChildInfo>, Vec<(Vec<u8>, Option<Vec<u8>>)>)>;

/// Values written at keys, `None` deleting the key.
type Writes<'a> = &'a [(&'a [u8], Option<&'a [u8]>)];

/// The writes of `trie`, the main trie where it is `None`.
fn writes(trie: Option<&ChildInfo>, writes: Writes<'_>) -> Changes {
    vec![(
        trie.cloned(),
        writes.iter().map(|(key, value)| (key.to_vec(), value.map(<[u8]>::to_vec))).collect(),
    )]
}

/// The genesis state of the generated chain.
fn genesis_state() -> InMemoryBackend<BlakeTwo256> {
    InMemoryBackend::from((
        BTreeMap::from([(well_known_keys::CODE.to_vec(), generated::code())]),
        StateVersion::V1,
    ))
}

/// The state values the node has read, as its store times them.
fn reads(registry: &Registry) -> u64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.get_name().ends_with("shukuzo_state_read_seconds"))
        .flat_map(substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric)
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

/// The methods `substrate-frame-rpc-system` adds to the SDK's set, with their aliases.
const SYSTEM: [&str; 4] =
    ["account_nextIndex", "system_accountNextIndex", "system_dryRun", "system_dryRunAt"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_local_methods_match_sdk() {
    for (policy, flag) in
        [(DenyUnsafe::Yes, "--rpc-methods=safe"), (DenyUnsafe::No, "--rpc-methods=unsafe")]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let node = start(directory.path(), genesis(), &["--sync=full", flag], None);
        let mut sdk = node.sdk(&["--sync=full"], policy);
        for (method, params) in [
            ("author_hasKey", json!(["0x", "babe"])),
            ("author_hasKey", json!(["0x0102", "bad"])),
            ("author_hasSessionKeys", json!(["0x"])),
            ("author_hasSessionKeys", json!(["0x010203"])),
        ] {
            let request = json!({
                "jsonrpc": "2.0", "id": 1, "method": method, "params": params,
            })
            .to_string();
            let (expected_served, _) = sdk.raw_json_request(&request, 1).await.unwrap();
            let _ = sdk.extensions_mut().insert(DenyUnsafe::No);
            let (expected_direct, _) = sdk.raw_json_request(&request, 1).await.unwrap();
            let _ = sdk.extensions_mut().insert(policy);

            let served = node.call(method, params).await;
            assert_eq!(
                served,
                serde_json::from_str::<Value>(&expected_served).unwrap(),
                "{request}"
            );
            if matches!(policy, DenyUnsafe::No) {
                let (direct, _) = node.rpc.rpc_query(&request).await.unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&direct).unwrap(),
                    serde_json::from_str::<Value>(&expected_direct).unwrap(),
                    "{request}",
                );
            }
        }
        drop(sdk);
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_key_membership_opens_sdk_records_after_restart() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(genesis());
    let (config, _) = node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let path = config.data_path.join("keystore");
    drop(config);
    let public = vec![7; 32];
    let expected_path = directory.path().join("expected-keystore");
    for path in [path, expected_path.clone()] {
        let keystore =
            sc_service::KeystoreContainer::new(&sc_service::config::KeystoreConfig::Path {
                path,
                password: None,
            })
            .unwrap();
        keystore
            .keystore()
            .insert(sp_core::crypto::KeyTypeId(*b"test"), "//Alice", &public)
            .unwrap();
    }
    let expected = sc_service::KeystoreContainer::new(&sc_service::config::KeystoreConfig::Path {
        path: expected_path,
        password: None,
    })
    .unwrap();
    let expected = expected.keystore();

    for _ in 0..2 {
        let node =
            start(directory.path(), genesis(), &["--sync=full", "--rpc-methods=unsafe"], None);
        let sdk = node.sdk_with_keystore(&["--sync=full"], DenyUnsafe::No, Arc::clone(&expected));
        for (key, present) in [(public.clone(), true), (vec![8; 32], false)] {
            let params = json!([format!("0x{}", hex::encode(key)), "test"]);
            let request = json!({
                "jsonrpc": "2.0", "id": 1, "method": "author_hasKey", "params": params,
            })
            .to_string();
            let (answer, _) = sdk.raw_json_request(&request, 1).await.unwrap();
            let answer: Value = serde_json::from_str(&answer).unwrap();
            assert_eq!(answer["result"], json!(present));
            assert_eq!(node.call("author_hasKey", params).await, answer);
            let (local, _) = node.rpc.rpc_query(&request).await.unwrap();
            assert_eq!(serde_json::from_str::<Value>(&local).unwrap(), answer);
        }
        drop(sdk);
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_checkpoint_rpc_is_opt_in_on_safe_endpoints() {
    let method = "grandpa_genRecoveryWarpSyncCheckpoint";
    for enabled in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut flags = vec!["--sync=full", "--rpc-methods=safe"];
        if enabled {
            flags.push("--enable-warp-sync-checkpoint-rpc");
        }
        let node = start(directory.path(), genesis(), &flags, None);
        let methods = node.call("rpc_methods", json!([])).await;
        assert_eq!(
            methods["result"]["methods"].as_array().unwrap().contains(&json!(method)),
            enabled
        );
        let answer = node.call(method, json!([H256::repeat_byte(1)])).await;
        assert_eq!(answer["error"]["code"], if enabled { -32603 } else { -32601 });
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn babe_authorship_is_absent_in_aura() {
    let expected = serde_json::to_value(ErrorObjectOwned::from(ErrorCode::MethodNotFound)).unwrap();
    for policy in ["--rpc-methods=safe", "--rpc-methods=unsafe"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let node = start(directory.path(), genesis(), &["--sync=full", policy], None);
        for params in [json!([]), json!({})] {
            let answer = node.call("babe_epochAuthorship", params.clone()).await;
            assert_eq!(answer["error"], expected, "{policy}: {answer}");
            let request = json!({
                "jsonrpc": "2.0", "id": 1, "method": "babe_epochAuthorship", "params": params,
            })
            .to_string();
            let (answer, _) = node.rpc.rpc_query(&request).await.unwrap();
            assert_eq!(serde_json::from_str::<Value>(&answer).unwrap()["error"], expected);
        }
        let methods = node.call("rpc_methods", json!([])).await;
        assert!(
            methods["result"]["methods"]
                .as_array()
                .unwrap()
                .iter()
                .all(|method| method != "babe_epochAuthorship"),
            "{methods}"
        );
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_status_is_parameterless_without_prometheus() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path(), genesis(), &["--sync=full"], None);
    let status =
        tokio::time::timeout(wait::ANSWER, node.call("shukuzo_status", json!([]))).await.unwrap();
    let parameters = node.call("shukuzo_status", json!([0])).await;
    node.shutdown().await;
    assert_eq!(status["result"]["name"], "Shukuzo", "{status}");
    assert_eq!(status["result"]["best"], 0, "{status}");
    assert_eq!(status["result"]["finalized"], 0, "{status}");
    assert_eq!(status["result"]["history"], json!({ "from": 0, "to": 0, "gap": null }), "{status}");
    assert!(status["result"]["uptime_ms"].is_u64(), "{status}");
    assert_eq!(parameters["error"]["code"], -32602, "{parameters}");
}

struct Executing(tokio::sync::mpsc::Sender<std::sync::mpsc::SyncSender<()>>);

impl log::Log for Executing {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target() == "executing"
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            let (release, released) = std::sync::mpsc::sync_channel(1);
            self.0.try_send(release).unwrap();
            wait::receive("status and metrics sampled during execution", &released).unwrap();
        }
    }

    fn flush(&self) {}
}

fn executing_code() -> Vec<u8> {
    let version =
        runtime::version("executing", 1, 1, &[("Core", 5), ("Metadata", 1), ("GrandpaApi", 3)]);
    let authority: sp_consensus_grandpa::AuthorityId =
        sp_core::ed25519::Public::from_raw([1; 32]).into();
    let mut data = runtime::Segment::default();
    let version = data.put(&version.encode());
    let metadata = data.put(&runtime::empty_metadata().encode().encode());
    let authorities = data.put(&vec![(authority, 1_u64)].encode());
    let key = data.put(b"executing");
    let value = data.put(b"done");
    data.module(
        r#"(import "env" "ext_storage_set_version_1" (func $set (param i64 i64)))
        (import "env" "ext_storage_root_version_2" (func $root (param i32) (result i64)))
        (import "env" "ext_logging_log_version_1" (func $log (param i32 i64 i64)))"#,
        &format!(
            r#"(func (export "Core_version") (param i32 i32) (result i64) i64.const {version})
        (func (export "Metadata_metadata") (param i32 i32) (result i64) i64.const {metadata})
        (func (export "GrandpaApi_grandpa_authorities") (param i32 i32) (result i64) i64.const {authorities})
        (func (export "Core_execute_block") (param $input i32) (param $length i32) (result i64)
            (call $log (i32.const 2) (i64.const {key}) (i64.const {key}))
            (if (i32.eq (i32.load8_u offset=32 (local.get $input)) (i32.const 8))
                (then unreachable))
            (call $set (i64.const {key}) (i64.const {value}))
            (drop (call $root (i32.const 1)))
            i64.const 0)"#
        ),
    )
}

fn gauge_samples(registry: &Registry, name: &str) -> Vec<f64> {
    registry
        .gather()
        .iter()
        .filter(|family| family.get_name() == name)
        .flat_map(substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric)
        .map(|metric| metric.get_gauge().get_value())
        .collect()
}

async fn poll_status<F: Fn(&Value) -> bool>(node: &Node, predicate: F) -> Value {
    tokio::time::timeout(wait::ANSWER, async {
        loop {
            let reply = node.call("shukuzo_status", json!([])).await;
            if predicate(&reply["result"]) {
                break reply["result"].clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap()
}

#[test]
fn executing_head_block_appears_in_status_cli_and_metrics_while_running() {
    // The fixture's Wasm log call stops execution. Its logger belongs to the whole process.
    shukuzo_test_utils::process::alone(|| {
        let (entering, mut entered) = tokio::sync::mpsc::channel(1);
        log::set_boxed_logger(Box::new(Executing(entering))).unwrap();
        log::set_max_level(log::LevelFilter::Info);
        node::run(async {
            let code = executing_code();
            let directory = shukuzo_test_utils::directory::scratch();
            let now = service::Moment::now();
            let started = service::Moment {
                instant: now.instant - Duration::from_secs(5),
                wall: std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            };
            let root = BlakeTwo256::trie_root(
                vec![(Vec::from(well_known_keys::CODE), code.clone())],
                StateVersion::V1,
            );
            let genesis = history::header(0, H256::zero(), root);
            let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
                "executing",
                [(Vec::from(well_known_keys::CODE), code.clone())],
                &[shukuzo_test_support::spec::fork(0, (genesis.hash(), 0))],
            ))
            .unwrap();
            let (mut config, command) =
                node::configuration(&document, directory.path(), &["--sync=full"], 32);
            let registry = Registry::new();
            config.prometheus_config = Some(PrometheusConfig {
                port: "127.0.0.1:0".parse().unwrap(),
                registry: registry.clone(),
            });
            let (store, storage) = node::store(&config, &command, &document).unwrap();
            let node = configured_store(config, command.run(), store, storage, &started);

            let idle = poll_status(&node, |result| result["executing"].is_null()).await;
            assert_eq!(idle["best"], 0, "{idle}");
            assert_eq!(
                gauge_samples(&registry, "shukuzo_executing_block_seconds"),
                Vec::<f64>::new()
            );

            let state_root = BlakeTwo256::trie_root(
                vec![
                    (Vec::from(well_known_keys::CODE), code),
                    (Vec::from(b"executing".as_slice()), Vec::from(b"done".as_slice())),
                ],
                StateVersion::V1,
            );
            for number in [1, 2] {
                let header = history::header(number, node.client.info().best_hash, state_root);
                let importer = node.consensus.clone();
                let importing = tokio::task::spawn_blocking(move || {
                    let mut params = sc_consensus::BlockImportParams::new(
                        sp_consensus::BlockOrigin::NetworkBroadcast,
                        header,
                    );
                    params.body = Some(Vec::new());
                    params.state_action = sc_consensus::StateAction::Execute;
                    params.fork_choice = Some(sc_consensus::ForkChoiceStrategy::LongestChain);
                    tokio::runtime::Handle::current().block_on(importer.import_block(params))
                });
                let release =
                    tokio::time::timeout(wait::ANSWER, entered.recv()).await.unwrap().unwrap();
                let first = poll_status(&node, |result| result["executing"].is_object()).await;
                assert_eq!(first["executing"]["block"], number, "{first}");
                let first_elapsed = first["executing"]["elapsed_ms"].as_u64().unwrap();
                let first_uptime = first["uptime_ms"].as_u64().unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
                let second = node.call("shukuzo_status", json!([])).await["result"].clone();
                assert_eq!(second["executing"]["block"], number, "{second}");
                assert!(
                    second["executing"]["elapsed_ms"].as_u64().unwrap() > first_elapsed,
                    "{second}"
                );
                assert!(second["uptime_ms"].as_u64().unwrap() > first_uptime, "{second}");

                let samples = gauge_samples(&registry, "shukuzo_executing_block_seconds");
                assert_eq!(samples.len(), 1, "{samples:?}");
                assert!(samples[0] > 0.0, "{samples:?}");
                assert_eq!(
                    gauge_samples(&registry, "substrate_process_start_time_seconds"),
                    [1_700_000_000.0]
                );

                let parsed = cli::options::parse(&[
                    std::ffi::OsString::from("shukuzo"),
                    std::ffi::OsString::from("status"),
                    std::ffi::OsString::from("--connect"),
                    std::ffi::OsString::from(format!("http://{}", node.address())),
                ])
                .unwrap();
                let cli::Command::Status(status_command) = parsed.command else {
                    panic!("status command")
                };
                let rendered = status_command.run().await.unwrap();
                let active = format!("Active    executing #{number} (");
                assert!(rendered.lines().any(|line| line.starts_with(&active)), "{rendered}");

                release.send(()).unwrap();
                let result = tokio::time::timeout(wait::ANSWER, importing).await.unwrap().unwrap();
                if number == 1 {
                    let imported = result.unwrap();
                    assert!(
                        matches!(imported, sc_consensus::ImportResult::Imported(_)),
                        "{imported:?}"
                    );
                } else {
                    let _ = result.unwrap_err();
                }
                let after = poll_status(&node, |result| {
                    result["best"] == 1 && result["executing"].is_null()
                })
                .await;
                assert!(after["executing"].is_null(), "{after}");
                assert_eq!(
                    gauge_samples(&registry, "shukuzo_executing_block_seconds"),
                    Vec::<f64>::new()
                );
            }
            node.shutdown().await;
        });
    });
}

#[tokio::test]
async fn metrics_keep_the_published_status_while_the_store_advances() {
    let directory = shukuzo_test_utils::directory::scratch();
    let registry = Registry::new();
    let node = start(directory.path(), genesis(), &["--sync=full"], Some(registry.clone()));
    assert!(registry.gather().iter().any(|family| family.get_name() == "substrate_node_roles"));
    let observation = node.call("shukuzo_status", json!([])).await["result"].clone();

    // The current-thread publisher cannot replace the observation before this scrape:
    // importing and closing below do not yield to it.
    let mut state = genesis_state();
    let mut header = node.store.chain().genesis().clone();
    for _ in 0..node.store.chain().blocks_per_file() {
        header = node.import(
            &header,
            &mut state,
            writes(None, &[(b"new", Some(b"value"))]),
            NewBlockState::Final,
        );
    }
    node.store.close_all().unwrap();
    let advanced = shukuzo_store::metrics::Status::capture(&node.store);
    let families = registry.gather();
    node.shutdown().await;

    assert_eq!(observation["best"], 0);
    assert_eq!(observation["drained"], 0);
    assert_eq!(advanced.info.best_number, header.number);
    assert_eq!(advanced.info.finalized_number, header.number);
    assert!(advanced.drained > 0);
    assert!(header.number > 0);
    for (family, status, published) in [
        ("shukuzo_block_height", "drained", &observation["drained"]),
        ("substrate_block_height", "best", &observation["best"]),
        ("substrate_block_height", "finalized", &observation["finalized"]),
        ("substrate_block_height", "sync_target", &observation["best"]),
        ("shukuzo_block_height", "applied", &observation["applied"]),
        // The status reply leaves out the first kept state: a full sync keeps it from genesis.
        ("shukuzo_block_height", "first_kept", &json!(0)),
    ] {
        let samples = families
            .iter()
            .filter(|metric| metric.get_name() == family)
            .flat_map(substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric)
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "status" && label.get_value() == status)
            })
            .map(|metric| metric.get_gauge().get_value())
            .collect::<Vec<_>>();
        assert_eq!(
            samples,
            vec![published.as_f64().unwrap()],
            "{family}{{status={status}}} must use the published observation"
        );
    }
}

#[tokio::test]
async fn node_and_serving_prometheus_registries_are_disjoint() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = document(genesis());
    let (mut config, command) =
        node::configuration(&document, directory.path(), &["--sync=full"], 32);
    let node_registry = Registry::new();
    config.prometheus_config = Some(PrometheusConfig {
        port: "127.0.0.1:0".parse().unwrap(),
        registry: node_registry.clone(),
    });
    let (store, genesis_rooted) = node::store(&config, &command, &document).unwrap();
    let partial = service::new_partial(&config, Arc::clone(&store), genesis_rooted).unwrap();
    let serving_registry = Registry::new();
    let _flight_metrics = shukuzo_sql::flight::Metrics::register(&serving_registry).unwrap();
    let run = command.run();
    let (started, rpc) = start_serving_node_with_registry(
        rpc_listeners(&config, run),
        config,
        run,
        partial,
        &service::Moment::now(),
        None,
        Some(&serving_registry),
    );
    let call = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "state_call",
        "params": ["AuraApi_slot_duration", "0x"],
    })
    .to_string();
    let (answer, _) = rpc.rpc_query(&call).await.unwrap();
    assert!(answer.contains("\"result\""), "{answer}");

    let node_families: BTreeSet<String> =
        node_registry.gather().into_iter().map(|family| String::from(family.get_name())).collect();
    let serving_families: BTreeSet<String> = serving_registry
        .gather()
        .into_iter()
        .map(|family| String::from(family.get_name()))
        .collect();
    let closed = store.closed();
    drop((rpc, store, started.network, started.shutdown));
    shukuzo_test_support::service::shutdown(started.task_manager).await;
    shukuzo_test_support::service::closed(move |timeout| closed.wait(timeout)).await;

    assert!(node_families.contains("shukuzo_cache_bytes"), "{node_families:?}");
    assert!(node_families.contains("substrate_node_roles"), "{node_families:?}");
    assert!(serving_families.contains("shukuzo_call_memo_bytes"), "{serving_families:?}");
    assert!(serving_families.contains("shukuzo_flight_call_seconds"), "{serving_families:?}");
    let overlap: Vec<&String> = node_families.intersection(&serving_families).collect();
    assert!(
        overlap.is_empty(),
        "node and serving registries must be disjoint; overlap={overlap:?}"
    );
}

struct Sync;

#[jsonrpsee::core::async_trait]
impl sc_network::NetworkStatusProvider for Sync {
    async fn status(&self) -> Result<sc_network::NetworkStatus, ()> {
        Err(())
    }

    async fn network_state(&self) -> Result<sc_network::network_state::NetworkState, ()> {
        Err(())
    }
}

#[jsonrpsee::core::async_trait]
impl sc_network_sync::SyncStatusProvider<shukuzo_core::block::Block> for Sync {
    async fn status(&self) -> Result<sc_network_sync::SyncStatus<shukuzo_core::block::Block>, ()> {
        Ok(sc_network_sync::SyncStatus {
            state: sc_network_sync::SyncState::Idle,
            best_seen_block: None,
            num_peers: 0,
            queued_blocks: 0,
            state_sync: None,
            warp_sync: None,
        })
    }
}

#[tokio::test]
async fn status_metrics_preserve_sdk_descriptors_and_global_registrations() {
    let registry = || {
        Registry::new_custom(
            None,
            Some(std::collections::HashMap::from([("chain".to_owned(), "status".to_owned())])),
        )
        .unwrap()
    };
    let sdk_registry = registry();
    // reason: the binary names a node by its peer ID as it starts; an in-process node is
    // unnamed.
    let sdk = sc_service::MetricsService::with_prometheus(
        None,
        &sdk_registry,
        sc_service::config::Role::Full,
        "",
        cli::version(),
    )
    .unwrap();
    let native_registry = registry();
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path(), genesis(), &["--sync=full"], Some(native_registry.clone()));
    let _observation = node.call("shukuzo_status", json!([])).await;
    let mut sampling =
        Box::pin(sdk.run(Arc::clone(&node.client), Arc::clone(&node.pool), Sync, Sync));
    node.wait(
        "the SDK's first height samples",
        futures::future::poll_fn(|cx| {
            assert!(sampling.as_mut().poll(cx).is_pending());
            if sdk_registry.gather().iter().any(|family| {
                family.get_name() == "substrate_block_height" && family.get_metric().len() == 3
            }) {
                core::task::Poll::Ready(())
            } else {
                core::task::Poll::Pending
            }
        }),
    )
    .await;
    drop(sampling);
    let actual = native_registry.gather();
    node.shutdown().await;
    let expected = sdk_registry.gather();

    for name in [
        "substrate_build_info",
        "substrate_node_roles",
        "substrate_block_height",
        "substrate_process_start_time_seconds",
        "substrate_number_leaves",
        "substrate_ready_transactions_number",
        "substrate_tokio_threads_total",
        "substrate_tokio_threads_alive",
        "substrate_unbounded_channel_len",
        "substrate_unbounded_channel_size",
    ] {
        let expected = expected.iter().find(|family| family.get_name() == name).unwrap();
        let actual = actual.iter().find(|family| family.get_name() == name).unwrap();
        assert_eq!(actual.get_help(), expected.get_help(), "{name}");
        assert_eq!(actual.get_field_type(), expected.get_field_type(), "{name}");
        if matches!(
            name,
            "substrate_build_info" | "substrate_node_roles" | "substrate_block_height"
        ) {
            assert_eq!(actual.get_metric(), expected.get_metric(), "{name}");
        }
        let labels = |family: &substrate_prometheus_endpoint::prometheus::proto::MetricFamily| {
            family
                .get_metric()
                .iter()
                .map(|metric| {
                    assert_eq!(
                        metric
                            .get_label()
                            .iter()
                            .filter(|label| label.get_name() == "chain")
                            .count(),
                        1,
                        "{name} must carry chain once"
                    );
                    metric
                        .get_label()
                        .iter()
                        .map(|label| label.get_name().to_owned())
                        .collect::<BTreeSet<_>>()
                })
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(labels(actual), labels(expected), "{name}");
    }
    for name in ["substrate_database_cache_bytes", "substrate_state_cache_bytes"] {
        assert!(
            actual.iter().all(|family| family.get_name() != name),
            "{name} has no backend usage measurement"
        );
    }
}

/// The node serves exactly the set an SDK node mounts through `gen_rpc_module` under the same
/// sc-cli pruning flags, from which the store's pruning is parsed too, with `rpc_methods`,
/// `substrate-frame-rpc-system`, `shukuzo_status`, and the Ethereum manifest's served methods
/// added: `archive_v1` under `--state-pruning archive-canonical` over
/// a genesis first hard fork, as on an SDK archive node; not without pruning flags, over a genesis
/// first hard fork or a later one, nor under `--state-pruning N`, as an SDK node without archive
/// state pruning leaves it out. Both payment queries and the Subtensor queries
/// are served. Unsafe methods follow sc-cli's
/// `--rpc-methods`, the replaced `state_queryStorage` refusing as the SDK's refuses and the
/// replaced `state_queryStorageAt` answering as the SDK's safe method answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_methods_match_sdk_and_served_ethereum_methods() {
    let document = include_str!("../../../../docs/OPERATING.md");
    let section = document.split("\n## Discover methods\n").nth(1).unwrap();
    let request: Value =
        serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
            .unwrap();
    let manifest: Value =
        serde_json::from_str(include_str!("../../../../vectors/ethereum/manifest.json")).unwrap();
    let ethereum = manifest["methods"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|method| method["served"] == true)
        .map(|method| method["method"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let later = (H256::repeat_byte(1), 3);
    for (first, flags, archive) in [
        (genesis(), &["--sync=full", "--state-pruning=archive-canonical"][..], true),
        (genesis(), &["--sync=full"][..], false),
        (later, &["--sync=warp"][..], false),
        (genesis(), &["--sync=full", "--state-pruning=16"][..], false),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let args = flags.iter().copied().chain(["--rpc-methods=safe"]).collect::<Vec<_>>();
        let node = start(directory.path(), first, &args, None);
        let served = node
            .call(request["method"].as_str().unwrap(), request["params"].clone())
            .await["result"]["methods"]
            .as_array()
            .unwrap()
            .iter()
            .map(|method| method.as_str().unwrap().to_owned())
            .collect::<BTreeSet<_>>();

        let sdk_methods = node.sdk(flags, DenyUnsafe::Yes);
        for name in
            ["author_hasKey", "author_insertKey", "author_rotateKeys", "author_hasSessionKeys"]
        {
            assert!(served.contains(name), "{name}: {served:?}");
        }
        assert!(served.contains("author_submitExtrinsic"));
        let expected = sdk_methods
            .method_names()
            .chain(["rpc_methods"])
            .chain(["shukuzo_status", "author_generatePqConsensusKeys"])
            .chain(["payment_queryInfo", "payment_queryFeeDetails"])
            .chain(SYSTEM)
            .chain(subtensor::method_names())
            .map(str::to_owned)
            .chain(ethereum.iter().cloned())
            .collect::<BTreeSet<_>>();
        assert_eq!(served, expected);
        assert_eq!(served.contains("archive_v1_call"), archive);
        assert!(served.contains("payment_queryInfo"));
        assert!(served.contains("payment_queryFeeDetails"));
        for method in [
            "subnetInfo_getSubnetEmissionWeights",
            "offchain_localStorageGet",
            "offchain_localStorageSet",
            "offchain_localStorageClear",
        ]
        .into_iter()
        .chain(
            manifest["methods"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|method| method["served"] != true)
                .map(|method| method["method"].as_str().unwrap()),
        ) {
            assert!(!served.contains(method), "{method}");
            assert_eq!(node.call(method, json!([])).await["error"]["code"], -32601);
        }

        let refused = node.call("system_dryRun", json!(["0x00"])).await;
        assert_eq!(
            refused["error"],
            serde_json::to_value(ErrorObjectOwned::from(sc_rpc_api::UnsafeRpcError)).unwrap(),
        );
        let params = json!([[], node.client.info().genesis_hash]);
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": "state_queryStorage", "params": params});
        let (refused_by_sdk, _) = node
            .wait(
                "the SDK JSON-RPC response",
                sdk_methods.raw_json_request(&request.to_string(), 1),
            )
            .await
            .unwrap();
        assert_eq!(
            node.call("state_queryStorage", params.clone()).await,
            serde_json::from_str::<Value>(&refused_by_sdk).unwrap(),
        );
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": "state_queryStorageAt", "params": params});
        let (answered_by_sdk, _) = node
            .wait(
                "the SDK JSON-RPC response",
                sdk_methods.raw_json_request(&request.to_string(), 1),
            )
            .await
            .unwrap();
        let answered = node.call("state_queryStorageAt", params).await;
        assert!(answered.get("result").is_some(), "{answered}");
        assert_eq!(answered, serde_json::from_str::<Value>(&answered_by_sdk).unwrap());
        drop(sdk_methods);
        node.shutdown().await;
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path(), genesis(), &["--sync=full"], None);
    let answer = node.call("rpc_methods", json!([])).await;
    let served = answer["result"]["methods"]
        .as_array()
        .unwrap()
        .iter()
        .map(|method| method.as_str().unwrap())
        .filter(|method| {
            ["eth_", "debug_", "net_", "web3_"].iter().any(|prefix| method.starts_with(prefix))
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(served, ethereum.iter().map(String::as_str).collect());
    assert!(!served.contains("eth_getProof"));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_memory_answers_every_listed_method() {
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(
        directory.path(),
        genesis(),
        &["--sync=full", "--state-pruning=archive-canonical"],
        None,
    );
    let (listed, _) = node
        .wait(
            "in-memory rpc_methods answers",
            node.rpc.rpc_query(r#"{"jsonrpc":"2.0","id":1,"method":"rpc_methods","params":[]}"#),
        )
        .await
        .unwrap();
    let listed: Value = serde_json::from_str(&listed).unwrap();
    let methods: Vec<&str> = listed["result"]["methods"]
        .as_array()
        .unwrap()
        .iter()
        .map(|method| method.as_str().unwrap())
        .collect();
    assert_ne!(methods, Vec::<&str>::new());
    let unique: BTreeSet<&str> = methods.iter().copied().collect();
    assert_eq!(unique.len(), methods.len());

    let mut missing = Vec::new();
    for &method in &methods {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": []}).to_string();
        let (answer, _events) = node
            .wait(&format!("in-memory {method} answers"), node.rpc.rpc_query(&request))
            .await
            .unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        let code = answer.get("error").and_then(|error| error.get("code")).and_then(Value::as_i64);
        if code == Some(i64::from(ErrorCode::MethodNotFound.code())) {
            missing.push(method);
        }
    }
    let archive = async |node: &Node| {
        assert_eq!(node.store.pruning().states, None);
        let answer = node.call("rpc_methods", json!([])).await;
        assert!(
            answer["result"]["methods"].as_array().unwrap().contains(&json!("archive_v1_call"))
        );
    };
    archive(&node).await;
    node.shutdown().await;
    let reopened = start(directory.path(), genesis(), &["--sync=full"], None);
    archive(&reopened).await;
    reopened.shutdown().await;
    assert_eq!(missing, Vec::<&str>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documented_rpc_read_proof_checks_a_trusted_root() {
    let document = include_str!("../../../../docs/OPERATING.md");
    let section = document.split("\n## Verify an RPC read proof\n").nth(1).unwrap();
    let mut request: Value =
        serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
            .unwrap();
    let header = generated::genesis();
    assert_eq!(request["params"][1], "BLOCK_HASH");
    request["params"][1] = format!("{:#x}", header.hash()).into();
    let keys = request["params"][0]
        .as_array()
        .unwrap()
        .iter()
        .map(|key| hex::decode(key.as_str().unwrap().strip_prefix("0x").unwrap()).unwrap())
        .collect::<Vec<_>>();
    let directory = shukuzo_test_utils::directory::scratch();
    let node = start(directory.path(), genesis(), &["--sync=full"], None);
    let response = node.call(request["method"].as_str().unwrap(), request["params"].clone()).await;
    let proof: sc_rpc_api::state::ReadProof<H256> =
        serde_json::from_value(response["result"].clone()).unwrap();
    assert_eq!(proof.at, header.hash());
    let values = read_proof_example::verify(&header, proof.clone(), &keys).unwrap();
    assert_eq!(
        values,
        std::collections::HashMap::from([
            (well_known_keys::CODE.to_vec(), Some(generated::code())),
            (vec![0], None),
        ])
    );
    let mut another_block = proof.clone();
    another_block.at = H256::repeat_byte(1);
    let _ = read_proof_example::verify(&header, another_block, &keys).unwrap_err();
    let mut another_root = header.clone();
    another_root.state_root = H256::repeat_byte(7);
    let mut changed = proof.clone();
    changed.at = another_root.hash();
    let _ = read_proof_example::verify(&another_root, changed, &keys).unwrap_err();
    let mut incomplete = proof;
    incomplete.proof.clear();
    let _ = read_proof_example::verify(&header, incomplete, &keys).unwrap_err();
    node.shutdown().await;
}

/// `state_queryStorage` answers every call byte for byte as the SDK's own implementation answers it
/// over the same store: the first block's value of every key, absent ones as `null` and a repeated
/// key once; later blocks' changes in value bytes, a write of an equal value and an unchanged block
/// reporting nothing; the best block where `to` is omitted, and named parameters; the SDK's error
/// for a first block whose state is pruned, while an empty key list reads no state and answers
/// `[]`; and its range errors for reversed blocks, blocks on different forks, an unknown block and
/// an unparsable key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_storage_answers_as_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=4"];
    let node = start(directory.path(), genesis(), &flags, None);
    let sdk = node.sdk(&flags, DenyUnsafe::No);
    let (first, long, absent) = (b"first".as_slice(), [7; 40], b"absent".as_slice());
    let mut state = genesis_state();
    let mut blocks = vec![generated::genesis()];
    let point = b"point".as_slice();
    let chain: [Writes<'_>; 8] = [
        &[(first, Some(b"a".as_slice())), (long.as_slice(), Some(&[1; 64][..]))][..],
        &[(first, Some(b"b"))],
        &[],
        &[(long.as_slice(), Some(&[2; 64]))],
        &[(first, Some(b"b"))],
        &[(first, None)],
        &[(first, Some(b"c")), (point, Some(b"parent"))],
        &[(point, Some(b"final"))],
    ];
    for changes in chain {
        let parent = blocks.last().unwrap().clone();
        blocks.push(node.import(&parent, &mut state, writes(None, changes), NewBlockState::Best));
    }
    let hash = |number: usize| blocks[number].hash();
    node.client.finalize_block(hash(8), None, true).unwrap();
    let fork = node.import(
        &blocks[8],
        &mut state.clone(),
        writes(None, &[(first, Some(b"d"))]),
        NewBlockState::Normal,
    );
    let best = node.import(
        &blocks[8],
        &mut state,
        writes(None, &[(absent, Some(b"e")), (point, Some(b"best"))]),
        NewBlockState::Best,
    );
    let key = |key: &[u8]| format!("0x{}", hex::encode(key));
    let unknown = H256::repeat_byte(9);
    for params in [
        json!([[key(first), key(first), key(&long), key(absent)], hash(5), best.hash()]),
        json!([[key(first), key(&long)], hash(5)]),
        json!([[key(&long), key(first)], hash(8), hash(8)]),
        json!({"keys": [key(first)], "block": hash(5), "hash": best.hash()}),
        json!([[key(first)], hash(2), hash(8)]),
        json!([[], hash(2), hash(8)]),
        json!([[], unknown, hash(8)]),
        json!([[], hash(5), unknown]),
        json!([[], hash(8), hash(5)]),
        json!([[], fork.hash(), best.hash()]),
        json!([[key(first)], hash(8), hash(5)]),
        json!([[key(first)], fork.hash(), best.hash()]),
        json!([[key(first)], unknown, hash(8)]),
        json!([[key(first)], hash(5), unknown]),
        json!([["0xzz"], hash(5)]),
    ] {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": "state_queryStorage", "params": params})
                .to_string();
        let (answer, _) =
            node.wait("the node JSON-RPC response", node.rpc.rpc_query(&request)).await.unwrap();
        let (expected, _) = node
            .wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1))
            .await
            .unwrap();
        assert_eq!(answer, expected, "{params}");
    }
    let (answer, _) = node.wait("the node JSON-RPC response", node
        .rpc
        .rpc_query(
            &json!({"jsonrpc": "2.0", "id": 1, "method": "state_queryStorage", "params": [[key(first)], hash(5), best.hash()]})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&answer).unwrap()["result"],
        json!([
            {"block": hash(5), "changes": [[key(first), "0x62"]]},
            {"block": hash(6), "changes": [[key(first), null]]},
            {"block": hash(7), "changes": [[key(first), "0x63"]]},
        ]),
    );
    assert_eq!(node.client.info().best_hash, best.hash());
    let mut calls = Vec::new();
    for at in [hash(8), hash(7), hash(6), hash(5), hash(1), hash(0), best.hash(), unknown] {
        calls.push(("chain_getHeader", json!([at])));
        calls.push(("state_getStorage", json!([key(first), at])));
        calls.push(("state_getStorage", json!([key(b"missing"), at])));
    }
    calls.extend([
        ("chain_getHeader", json!([])),
        ("chain_getHeader", json!([null])),
        ("chain_getHeader", json!({"hash": hash(5)})),
        ("chain_getHeader", json!(["0xzz"])),
        ("chain_getHeader", json!([5])),
        ("chain_getBlockHash", json!([])),
        ("chain_getBlockHash", json!([null])),
        ("chain_getBlockHash", json!([0])),
        ("chain_getBlockHash", json!([6])),
        ("chain_getBlockHash", json!(["0x5"])),
        ("chain_getBlockHash", json!([[0, "0x7", 8, 100]])),
        ("chain_getBlockHash", json!([[0, "0x9", 10, 100]])),
        ("chain_getBlockHash", json!([[]])),
        ("chain_getBlockHash", json!([[1, 4_294_967_296_u64]])),
        ("chain_getBlockHash", json!([100])),
        ("chain_getBlockHash", json!([4_294_967_296_u64])),
        ("chain_getBlockHash", json!([-1])),
        ("chain_getBlockHash", json!(["0xzz"])),
        ("chain_getBlockHash", json!({"hash": 3})),
        ("chain_getHead", json!([2])),
        ("state_getStorage", json!([key(point), hash(7)])),
        ("state_getStorage", json!([key(point), hash(8)])),
        ("state_getStorage", json!([key(point), best.hash()])),
        ("state_getStorage", json!([key(point)])),
        ("state_getStorage", json!([key(point), null])),
        ("state_getStorage", json!([key(absent), hash(8)])),
        ("state_getStorage", json!([key(absent), best.hash()])),
        ("state_getStorage", json!([key(absent)])),
        ("state_getStorage", json!([key(absent), null])),
        ("state_getStorage", json!([key(first)])),
        ("state_getStorage", json!([key(first), null])),
        ("state_getStorage", json!({"key": key(first), "hash": hash(5)})),
        ("state_getStorage", json!(["0xzz", hash(6)])),
        ("state_getStorage", json!([key(first), "0xzz"])),
        ("state_getStorage", json!([])),
        ("state_getStorageAt", json!([key(first), hash(4)])),
        ("state_getStorageAt", json!([key(first), hash(7)])),
    ]);
    for (method, params) in calls {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
        let answer = node.served(method, params.clone()).await;
        let (expected, _) = node
            .wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1))
            .await
            .unwrap();
        assert_eq!(answer, expected.as_bytes(), "{method} {params}");
    }
    drop(sdk);
    node.shutdown().await;
}

/// `chain_getBlock` and `archive_v1_body` answer every call byte for byte as the SDK's
/// `FullChain::block` (`substrate/client/rpc/src/chain/chain_full.rs:69-71`) and
/// `Archive::archive_v1_body` (`substrate/client/rpc-spec-v2/src/archive/archive.rs:120-131`)
/// answer it over the same store: genesis, finalized and unfinalized blocks with empty bodies and
/// with bodies of several extrinsics, one of them longer than a one-byte length prefix holds, the
/// best block where the hash is omitted, an unknown block and an unparsable hash; then the same
/// blocks again once finality has moved two file ranges past them and their bodies are read from
/// closed files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_bodies_match_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=archive-canonical"];
    let node = start(directory.path(), genesis(), &flags, None);
    assert!(shukuzo_store::testing::archive_history_complete(&node.store).unwrap());
    let sdk = node.sdk(&flags, DenyUnsafe::No);
    let extrinsic =
        |bytes: Vec<u8>| sp_runtime::OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap();
    let mut state = genesis_state();
    let mut blocks = vec![generated::genesis()];
    let bodies = [
        vec![extrinsic(vec![1; 3])],
        Vec::new(),
        vec![extrinsic(vec![2; 70]), extrinsic(Vec::new()), extrinsic(vec![3; 20_000])],
        vec![extrinsic(vec![4; 64])],
    ];
    for (index, body) in bodies.into_iter().enumerate() {
        let parent = blocks.last().unwrap().clone();
        let new = match index {
            3 => NewBlockState::Best,
            _ => NewBlockState::Final,
        };
        blocks.push(node.import_body(&parent, &mut state, writes(None, &[]), new, body));
    }
    let unknown = H256::repeat_byte(9);
    let compare = async |blocks: &[Header]| {
        for (method, params) in blocks
            .iter()
            .flat_map(|block| {
                [
                    ("chain_getBlock", json!([block.hash()])),
                    ("archive_v1_body", json!([block.hash()])),
                ]
            })
            .chain([
                ("chain_getBlock", json!([])),
                ("chain_getBlock", json!([null])),
                ("chain_getBlock", json!([unknown])),
                ("chain_getBlock", json!(["0x12"])),
                ("archive_v1_body", json!([unknown])),
                ("archive_v1_body", json!(["0x12"])),
                ("archive_v1_body", json!([])),
            ])
        {
            let request =
                json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
            let (answer, _) = node
                .wait("the node JSON-RPC response", node.rpc.rpc_query(&request))
                .await
                .unwrap();
            let (expected, _) = node
                .wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1))
                .await
                .unwrap();
            assert_eq!(answer, expected, "{method} {params}");
        }
    };
    compare(&blocks).await;
    let blocks_per_file = node.store.chain().blocks_per_file();
    node.client.finalize_block(blocks.last().unwrap().hash(), None, true).unwrap();
    for number in 0..2 * blocks_per_file {
        let parent = blocks.last().unwrap().clone();
        let body = vec![extrinsic(number.to_le_bytes().to_vec())];
        blocks.push(node.import_body(
            &parent,
            &mut state,
            writes(None, &[]),
            NewBlockState::Final,
            body,
        ));
    }
    {
        let _closing = node.store.import_lock().upgradable_read();
        while node.store.close().unwrap().is_some() {}
    }
    assert_eq!(node.store.unclosed().unwrap(), None);
    assert!(
        node.store.boundary().unwrap().is_none_or(|next| *next.start() > blocks_per_file),
        "the first file range is closed",
    );
    compare(&blocks).await;
    drop(sdk);
    node.shutdown().await;
}

/// `state_queryStorageAt` answers every call byte for byte as the SDK's
/// `FullState::query_storage_at` (`substrate/client/rpc/src/state/state_full.rs:350-357`) answers
/// it over the same store: present and absent keys, a repeated key once, no keys, the best block
/// where `at` is omitted, named parameters, a pruned state, an unknown block and an unparsable
/// key. The node reads every key from one state of the block, where the SDK takes one per key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_storage_at_matches_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=4"];
    let node = start(directory.path(), genesis(), &flags, None);
    let sdk = node.sdk(&flags, DenyUnsafe::No);
    let (first, long, absent) = (b"first".as_slice(), [7; 40], b"absent".as_slice());
    let mut state = genesis_state();
    let mut blocks = vec![generated::genesis()];
    let chain: [Writes<'_>; 6] = [
        &[(first, Some(b"a".as_slice())), (long.as_slice(), Some(&[1; 64][..]))][..],
        &[(first, Some(b"b"))],
        &[],
        &[(long.as_slice(), Some(&[2; 64]))],
        &[(first, None)],
        &[],
    ];
    for changes in chain {
        let parent = blocks.last().unwrap().clone();
        blocks.push(node.import(&parent, &mut state, writes(None, changes), NewBlockState::Best));
    }
    let hash = |number: usize| blocks[number].hash();
    node.client.finalize_block(hash(6), None, true).unwrap();
    let best = node.import(
        &blocks[6],
        &mut state,
        writes(None, &[(absent, Some(b"e"))]),
        NewBlockState::Best,
    );
    assert_eq!(node.client.info().best_hash, best.hash());
    let key = |key: &[u8]| format!("0x{}", hex::encode(key));
    let unknown = H256::repeat_byte(9);
    let request = |params: Value| {
        json!({"jsonrpc": "2.0", "id": 1, "method": "state_queryStorageAt", "params": params})
            .to_string()
    };
    for params in [
        json!([[key(first), key(first), key(&long), key(absent)], hash(4)]),
        json!([[key(&long), key(first)], hash(5)]),
        json!([[key(absent), key(first)]]),
        json!([[key(absent)], null]),
        json!({"keys": [key(first)], "at": hash(4)}),
        json!([[], hash(4)]),
        json!([[], hash(1)]),
        json!([[key(first)], hash(1)]),
        json!([[], unknown]),
        json!([[key(first)], unknown]),
        json!([["0xzz"], hash(4)]),
    ] {
        let request = request(params.clone());
        let (answer, _) =
            node.wait("the node JSON-RPC response", node.rpc.rpc_query(&request)).await.unwrap();
        let (expected, _) = node
            .wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1))
            .await
            .unwrap();
        assert_eq!(answer, expected, "{params}");
    }
    let request = request(json!([[key(first), key(first), key(&long), key(absent)], hash(4)]));
    let before = shukuzo_store::sync::testing::counts(&node.store).states(&hash(4));
    let (answer, _) =
        node.wait("the node JSON-RPC response", node.rpc.rpc_query(&request)).await.unwrap();
    let read = shukuzo_store::sync::testing::counts(&node.store).states(&hash(4));
    assert_eq!(
        serde_json::from_str::<Value>(&answer).unwrap()["result"],
        json!([{"block": hash(4), "changes": [
            [key(first), "0x62"],
            [key(&long), key(&[2; 64])],
            [key(absent), null],
        ]}]),
    );
    assert_eq!(
        read - before,
        0,
        "finalized state reads use the flat value path without constructing a state trie"
    );
    let _ =
        node.wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1)).await.unwrap();
    assert_eq!(
        shukuzo_store::sync::testing::counts(&node.store).states(&hash(4)) - read,
        4,
        "the SDK takes one state per key"
    );
    drop(sdk);
    node.shutdown().await;
}

/// Waits until the node has read more state values than `before`.
async fn started(node: &Node, idle: usize, registry: &Registry, before: u64) {
    until(
        "the query reads a state value",
        || reads(registry),
        |reads| *reads > before,
        node.ended.clone(),
    )
    .await;
    assert!(
        Arc::strong_count(node.rpc.remote_client()) > idle,
        "the active blocking query did not retain its client"
    );
}

/// The blocking call releases its owned client before the remaining-work assertion.
async fn stopped(
    node: &Node,
    idle: usize,
    registry: &Registry,
    before: u64,
    total: u64,
    connection: &str,
) {
    until(
        "the query releases its client",
        || Arc::strong_count(node.rpc.remote_client()),
        |owners| *owners == idle,
        node.ended.clone(),
    )
    .await;
    let consumed = reads(registry) - before;
    assert!(
        consumed < total / 2,
        "{connection}: {consumed} of {total} values read after the connection closed"
    );
}

/// A real loopback WebSocket using the pinned public no-TLS transport and client.
async fn websocket(node: &Node) -> jsonrpsee::core::client::Client {
    node.wait("the WebSocket handshake", async {
        let (sender, receiver) = WsTransportClientBuilder::default()
            .build(format!("ws://{}", node.address()).parse().unwrap())
            .await
            .unwrap();
        ClientBuilder::default()
            .request_timeout(Duration::from_secs(10))
            .build_with_tokio(sender, receiver)
    })
    .await
}

/// The JSON body of the next HTTP response on `stream`, which stays open.
async fn answer(node: &Node, stream: &mut TcpStream) -> Value {
    let mut response = Vec::new();
    let received = core::cell::Cell::new(0_usize);
    wait::value(
        "the next HTTP response",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} header bytes received", received.get()),
        async {
            format!("{} while waiting until the next HTTP response", node.ended.clone().await)
        },
        async {
            let mut byte = [0];
            while !response.ends_with(b"\r\n\r\n") {
                let _ = stream.read_exact(&mut byte).await.unwrap();
                response.push(byte[0]);
                received.set(response.len());
            }
            let head = String::from_utf8(response).unwrap().to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut body = vec![0; length];
            let _ = stream.read_exact(&mut body).await.unwrap();
            serde_json::from_slice(&body).unwrap()
        },
    )
    .await
}

/// A WebSocket session on `node`, refused where the server's connection limit is reached.
async fn session(
    node: &Node,
) -> Result<jsonrpsee::core::client::Client, jsonrpsee::client_transport::ws::WsHandshakeError> {
    node.wait("the WebSocket session handshake", async {
        let (sender, receiver) = WsTransportClientBuilder::default()
            .build(format!("ws://{}", node.address()).parse().unwrap())
            .await?;
        Ok(ClientBuilder::default().build_with_tokio(sender, receiver))
    })
    .await
}

/// The server holds the connection limit its configuration states: a node accepts 100 WebSocket
/// sessions and refuses the 101st under the default limit of 100, accepts 150 and refuses the
/// 151st under `--rpc-max-connections=150`, and refuses the sixth under `--rpc-max-connections=5`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_limits_apply() {
    for configured_limit in [None, Some(150), Some(5)] {
        let limit = configured_limit.unwrap_or(cli::RPC_MAX_CONNECTIONS);
        let directory = shukuzo_test_utils::directory::scratch();
        let document = document(genesis());
        let flag = configured_limit.map(|value| format!("--rpc-max-connections={value}"));
        let mut arguments = vec!["--sync=full"];
        if let Some(flag) = flag.as_deref() {
            arguments.push(flag);
        }
        let (config, command) = node::configuration(&document, directory.path(), &arguments, 32);
        let node = configured(config, command, &document);
        let mut held = Vec::new();
        for number in 1..=limit {
            match session(&node).await {
                Ok(session) => held.push(session),
                Err(error) => panic!("limit {limit}: session {number}: {error}"),
            }
        }
        assert!(session(&node).await.is_err(), "limit {limit}: session {} accepted", limit + 1);
        drop(held);
        node.shutdown().await;
    }
}

/// Distinct absent keys keep cancellation work authentic after request-key deduplication.
const KEYS: usize = 200_000;
const PARK: Duration = Duration::from_secs(30);

/// Park the real query's next State read until its native transport close is observed.
async fn park_query(
    store: Arc<Store>,
) -> (std::sync::mpsc::SyncSender<()>, tokio::task::JoinHandle<()>) {
    let (parked, acquired) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::sync_channel(1);
    let parking = tokio::task::spawn_blocking(move || {
        let guard = match store.files_lock().try_write_for(PARK) {
            Some(guard) => guard,
            None => panic!("the real files lock did not park the range worker"),
        };
        parked.send(()).unwrap();
        let released = released.recv_timeout(PARK);
        drop(guard);
        assert!(
            released.is_ok(),
            "the parked worker was not released before the bounded cleanup deadline"
        );
    });
    tokio::time::timeout(PARK, acquired).await.unwrap().unwrap();
    (release, parking)
}

/// A `state_queryStorage` call whose HTTP connection the client closes mid-call stops reading state
/// values within bounded owner steps: hyper finds the connection closed, drops the request
/// future, and the dropped call stops its blocking work. This holds for a connection closed whole,
/// one whose writing half is shut, and a kept-alive connection that answered a call before; the
/// unchanged range still requires one initial read per distinct key. A client that stops waiting
/// but leaves its connection open sends no signal, so that call completes and answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_connections_stop_state_queries() {
    let directory = shukuzo_test_utils::directory::scratch();
    let registry = Registry::new();
    let document = document(genesis());
    let (mut config, command) =
        node::configuration(&document, directory.path(), &["--sync=full"], 64);
    config.prometheus_config =
        Some(PrometheusConfig { port: "127.0.0.1:0".parse().unwrap(), registry: registry.clone() });
    let node = configured(config, command, &document);
    let mut state = genesis_state();
    let head = node.import(&generated::genesis(), &mut state, Vec::new(), NewBlockState::Best);
    assert_eq!(head.number, 1);
    node.client.finalize_block(head.hash(), None, true).unwrap();
    let params = json!([
        (0..KEYS as u32).map(|key| format!("0x6b6b{key:08x}")).collect::<Vec<_>>(),
        node.client.info().genesis_hash,
        head.hash()
    ]);
    let total = KEYS as u64;
    let idle = Arc::strong_count(node.rpc.remote_client());

    let before = reads(&registry);
    let closed = node.send("state_queryStorage", params.clone()).await;
    started(&node, idle, &registry, before).await;
    drop(closed);
    stopped(&node, idle, &registry, before, total, "closed").await;

    for keep_alive in [false, true] {
        let mut half = TcpStream::connect(node.address()).await.unwrap();
        if keep_alive {
            node.write(
                &mut half,
                "state_queryStorage",
                json!([[], node.client.info().genesis_hash]),
                "keep-alive",
            )
            .await;
            assert_eq!(answer(&node, &mut half).await["result"], json!([]));
        }
        let before = reads(&registry);
        node.write(
            &mut half,
            "state_queryStorage",
            params.clone(),
            if keep_alive { "keep-alive" } else { "close" },
        )
        .await;
        started(&node, idle, &registry, before).await;
        let (release, parking) = park_query(Arc::clone(&node.store)).await;
        half.shutdown().await.unwrap();
        let observed = tokio::time::timeout(PARK, half.read(&mut [0])).await;
        let completed = reads(&registry);
        let released = release.send(());
        parking.await.unwrap();
        released.unwrap();
        assert_eq!(
            observed.unwrap().unwrap(),
            0,
            "the native HTTP transport must close while its query is parked"
        );
        stopped(&node, idle, &registry, before, total, "half closed").await;
        assert!(
            reads(&registry) - completed <= 1,
            "the closed HTTP worker completed more than one State read after native EOF; keep_alive={keep_alive}"
        );
    }

    let mut kept = TcpStream::connect(node.address()).await.unwrap();
    let first = json!([[], node.client.info().genesis_hash]);
    node.write(&mut kept, "state_queryStorage", first, "keep-alive").await;
    assert_eq!(answer(&node, &mut kept).await["result"], json!([]));
    let before = reads(&registry);
    node.write(&mut kept, "state_queryStorage", params.clone(), "keep-alive").await;
    started(&node, idle, &registry, before).await;
    drop(kept);
    stopped(&node, idle, &registry, before, total, "kept alive").await;

    let before = reads(&registry);
    let mut open = node.send("state_queryStorage", params.clone()).await;
    let response = answer(&node, &mut open).await;
    let result = response["result"].as_array().unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0]["block"], json!(node.client.info().genesis_hash));
    let changes = result[0]["changes"].as_array().unwrap();
    assert_eq!(changes.len(), KEYS);
    for (number, change) in changes.iter().enumerate() {
        assert_eq!(change, &json!([format!("0x6b6b{number:08x}"), null]));
    }
    assert_eq!(reads(&registry) - before, total, "one initial state read per distinct key");
    let from = node.client.info().genesis_hash;
    let other = websocket(&node).await;
    let connection = websocket(&node).await;
    let before = reads(&registry);
    let mut request = Box::pin(connection.request::<Value, _>(
        "state_queryStorage",
        rpc_params![params[0].clone(), from, head.hash()],
    ));
    tokio::select! {
        _ = &mut request => panic!("the WebSocket query completed before its close witness"),
        _ = started(&node, idle, &registry, before) => {}
    }
    let empty: Value =
        other.request("state_queryStorage", rpc_params![Vec::<String>::new(), from]).await.unwrap();
    assert_eq!(empty, json!([]));
    assert!(
        Arc::strong_count(node.rpc.remote_client()) > idle,
        "a completed call on another connection must not stop the active query"
    );
    let health: Value = other.request("system_health", rpc_params![]).await.unwrap();
    assert!(health.is_object());
    assert_eq!(node.client.info().finalized_hash, head.hash());
    assert_ne!(from, head.hash());
    let closed_sessions = || {
        registry
            .gather()
            .iter()
            .filter(|family| family.get_name() == "substrate_rpc_sessions_closed")
            .flat_map(substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric)
            .map(|metric| metric.get_counter().get_value())
            .sum::<f64>()
    };
    let (release, parking) = park_query(Arc::clone(&node.store)).await;
    let active = Arc::strong_count(node.rpc.remote_client()) > idle;
    let sessions_before = closed_sessions();
    drop(request);
    drop(connection);
    until(
        "the closed WebSocket session is counted",
        closed_sessions,
        |closed| *closed > sessions_before,
        node.ended.clone(),
    )
    .await;
    let completed = reads(&registry);
    let released = release.send(());
    parking.await.unwrap();
    released.unwrap();
    assert!(active, "the parked query must retain its actual Client before transport close");
    stopped(&node, idle, &registry, before, total, "WebSocket transport close").await;
    assert!(
        reads(&registry) - completed <= 1,
        "the closed worker completed more than one State read after native close observation"
    );
    let surviving: Value = other
        .request("state_queryStorage", rpc_params![vec!["0x6b6bffffffff"], from, head.hash()])
        .await
        .unwrap();
    assert_eq!(
        surviving,
        json!([{"block": from, "changes": [["0x6b6bffffffff", null]]}]),
        "another real connection survives its peer's close"
    );
    drop(other);

    let connection = websocket(&node).await;
    let before = reads(&registry);
    let mut request = Box::pin(connection.request::<Value, _>(
        "state_queryStorage",
        rpc_params![params[0].clone(), from, head.hash()],
    ));
    tokio::select! {
        _ = &mut request => panic!("the WebSocket query completed before its local-timeout witness"),
        _ = started(&node, idle, &registry, before) => {}
    }
    match tokio::time::timeout(Duration::ZERO, request).await {
        Err(_) => {}
        Ok(_) => panic!("the long request completed before its local timeout"),
    }
    assert!(connection.is_connected(), "a local timeout must leave transport open");
    until(
        "the query releases its client",
        || Arc::strong_count(node.rpc.remote_client()),
        |owners| *owners == idle,
        node.ended.clone(),
    )
    .await;
    let empty: Value = connection
        .request("state_queryStorage", rpc_params![Vec::<String>::new(), from])
        .await
        .unwrap();
    assert_eq!(empty, json!([]));
    assert_eq!(
        reads(&registry) - before,
        total,
        "dropping one request future does not cancel live-session work"
    );
    let health: Value = connection.request("system_health", rpc_params![]).await.unwrap();
    assert!(health.is_object());
    drop(connection);

    let before = reads(&registry);
    let pending_http = node.send("state_queryStorage", params).await;
    started(&node, idle, &registry, before).await;
    let Node { chain_spec: _, rpc, client, store, tasks, ended, pool, consensus } = node;
    drop((rpc, pool, ended, consensus));
    let tasks = Arc::try_unwrap(tasks)
        .map_err(|_| "an RPC wait still owns the task manager")
        .unwrap()
        .into_inner();
    let shutdown = tokio::spawn(shukuzo_test_support::service::shutdown(tasks));
    until(
        "RPC shutdown releases its client",
        || Arc::strong_count(&client),
        |owners| *owners == 1,
        core::future::pending(),
    )
    .await;
    assert!(
        reads(&registry) - before < total / 2,
        "server shutdown must not wait for the full range"
    );
    drop(pending_http);
    shutdown.await.unwrap();
    drop((client, store));
}

/// The events of the storage diff subscription `request` makes on `module`, through its done or
/// error event, each notification's result alone, as its subscription id is the server's choice.
async fn diff_events(node: &Node, module: &RpcModule<()>, request: &str) -> Vec<Value> {
    let last = core::cell::RefCell::new(Value::Null);
    let result = wait::value(
        "the storage diff subscription's done or error event",
        shukuzo_test_utils::process::PROGRESS,
        || format!("last event: {}", last.borrow()),
        node.ended.clone(),
        tokio::time::timeout(wait::ANSWER, async {
            let (response, mut notifications) =
                module.raw_json_request(request, 1024).await.unwrap();
            // reason: an in-memory subscription's id is a number, a served one's a string.
            let id = &serde_json::from_str::<Value>(&response).unwrap()["result"];
            assert!(id.is_u64() || id.is_string(), "{response}");
            let mut events = Vec::new();
            loop {
                let notification = notifications
                    .recv()
                    .await
                    .expect("storage diff subscription ended before its done or error event");
                let event =
                    serde_json::from_str::<Value>(&notification).unwrap()["params"]["result"]
                        .clone();
                let done =
                    matches!(event["event"].as_str(), Some("storageDiffDone" | "storageDiffError"));
                let _ = last.replace(event.clone());
                events.push(event);
                if done {
                    return events;
                }
            }
        }),
    )
    .await;
    // reason: the timeout drops the subscription before its failure is reported.
    match result {
        Ok(events) => events,
        Err(error) => panic!(
            "storage diff subscription exceeded its deadline: {error}; last event: {}",
            last.borrow()
        ),
    }
}

/// `archive_v1_storageDiff` sends every subscription the events the SDK's own implementation sends
/// over the same store, from the two endpoint states and only the requested keys' prefixes:
/// added, modified and deleted main and child items as values, hashes or both, absent
/// items reporting nothing, duplicate and prefixed items merged, forward and backward pairs, a fork
/// and a later `previousHash`, equal endpoints and an equal write reporting nothing; and the SDK's
/// error events for a block without a header, an unknown or pruned endpoint and an unparsable key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_answers_as_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=archive-canonical"];
    let registry = Registry::new();
    let node = start(directory.path(), genesis(), &flags, Some(registry.clone()));
    let sdk = node.sdk(&flags, DenyUnsafe::No);
    let child = ChildInfo::new_default(b"c");
    let mut state = genesis_state();
    let genesis = generated::genesis();
    let mut first = writes(
        None,
        &[
            (b"k1", Some(b"a")),
            (&[107; 40], Some(&[1; 64])),
            (b"k4", Some(b"z")),
            (b"form", Some(&[8; 64])),
        ],
    );
    first.extend(writes(Some(&child), &[(b"x", Some(b"1")), (b"y", Some(b"2"))]));
    let b1 = node.import(&genesis, &mut state, first, NewBlockState::Best);
    let at_b1 = state.clone();
    let mut second = writes(None, &[(b"k1", Some(b"b")), (&[107; 40], None), (b"k5", Some(b"n"))]);
    second.extend(writes(Some(&child), &[(b"x", Some(b"3")), (b"y", None), (b"w", Some(b"4"))]));
    let b2 = node.import(&b1, &mut state, second, NewBlockState::Best);
    let b3 =
        node.import(&b2, &mut state, writes(None, &[(b"k1", Some(b"b"))]), NewBlockState::Best);
    let noop = json!({"jsonrpc":"2.0","id":1,"method":"archive_v1_storageDiff","params":[b3.hash(),[],b2.hash()]}).to_string();
    let expected = diff_events(&node, &sdk, &noop).await;
    assert_eq!(diff_events(&node, &node.rpc.handle(), &noop).await, expected);
    let before = reads(&registry);
    assert_eq!(diff_events(&node, &node.rpc.handle(), &noop).await, expected);
    assert_eq!(reads(&registry) - before, 0, "a complete no-op transition read endpoint values");
    let fork = node.import(
        &b1,
        &mut at_b1.clone(),
        writes(None, &[(b"k1", Some(b"f"))]),
        NewBlockState::Normal,
    );
    let b4 = node.import(
        &b3,
        &mut state,
        writes(Some(&child), &[(b"x", None), (b"w", None)]),
        NewBlockState::Best,
    );
    let b5 = node.import(
        &b4,
        &mut state,
        writes(Some(&child), &[(b"x", Some(b"9"))]),
        NewBlockState::Best,
    );
    let code_v0 = runtime::module(&[(
        "Core_version",
        runtime::version("diff-form", 2, 0, &[("Core", 5)]).encode(),
    )]);
    let b6 = node.import(
        &b5,
        &mut state,
        writes(None, &[(well_known_keys::CODE, Some(&code_v0))]),
        NewBlockState::Best,
    );
    let b7 = node.import(
        &b6,
        &mut state,
        writes(None, &[(b"form", Some(&[8; 64]))]),
        NewBlockState::Best,
    );
    assert_ne!(b6.state_root, b7.state_root, "the rewritten value changed its trie representation");
    assert_eq!(
        node.client.state_at(b6.hash()).unwrap().storage(b"form").unwrap(),
        node.client.state_at(b7.hash()).unwrap().storage(b"form").unwrap()
    );
    let candidate_keys = |current: &Header,
                          previous: &Header,
                          common,
                          child: Option<&ChildInfo>| {
        let state = node.client.state_at(current.hash()).unwrap();
        let previous = node.client.state_at(previous.hash()).unwrap();
        let core::ops::ControlFlow::Continue(Some(candidates)) =
            state.transition_keys(&previous, common, &|| false).unwrap()
        else {
            panic!("complete held transitions were not selected")
        };
        let mut keys = Vec::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            match candidates.next(child, &[], after.as_deref(), &|| false).unwrap() {
                core::ops::ControlFlow::Continue(Some(key)) => {
                    assert!(after.as_ref().is_none_or(|previous| *previous < key));
                    keys.push(key.clone());
                    after = Some(key);
                }
                core::ops::ControlFlow::Continue(None) => break,
                core::ops::ControlFlow::Break(()) => panic!("uncancelled candidate read stopped"),
            }
        }
        keys
    };
    assert_eq!(candidate_keys(&b7, &b6, 6, None), vec![b"form".to_vec()]);
    assert_eq!(candidate_keys(&b3, &b2, 2, None), Vec::<Vec<u8>>::new());
    assert_eq!(candidate_keys(&b2, &b2, 2, None), Vec::<Vec<u8>>::new());
    assert_eq!(
        candidate_keys(&b2, &b1, 1, Some(&child)),
        vec![b"w".to_vec(), b"x".to_vec(), b"y".to_vec()]
    );
    assert_eq!(
        candidate_keys(&fork, &b2, 1, Some(&child)),
        vec![b"w".to_vec(), b"x".to_vec(), b"y".to_vec()]
    );
    assert_eq!(candidate_keys(&b5, &b3, 3, Some(&child)), vec![b"w".to_vec(), b"x".to_vec()]);
    let item = |key: &str, kind: &str| json!({"key": key, "returnType": kind});
    let child_item =
        |key: &str, kind: &str| json!({"key": key, "returnType": kind, "childTrieKey": "0x63"});
    let unknown = H256::repeat_byte(9);
    let cases = |fork_pruned: bool| {
        let mut cases = vec![
            json!([b2.hash(), [], null]),
            json!([b2.hash(), [item("0x6b", "value"), item("0x6b31", "hash")], b1.hash()]),
            json!([
                b2.hash(),
                [child_item("", "value"), child_item("0x77", "hash"), item("0x", "hash")],
                b1.hash()
            ]),
            json!([
                b2.hash(),
                [
                    item("0x6b", "value"),
                    item("0x6b31", "value"),
                    item("0x6b", "value"),
                    item("0x00", "value")
                ],
                b1.hash()
            ]),
            json!([b1.hash(), [item("0x", "value"), child_item("0x", "value")], b2.hash()]),
            json!([b1.hash(), [], b3.hash()]),
            json!([fork.hash(), [], b2.hash()]),
            json!([b2.hash(), [], b2.hash()]),
            json!([b3.hash(), [], null]),
            json!([b5.hash(), [child_item("0x", "value"), child_item("0x", "hash")], b3.hash()]),
            json!([b3.hash(), [child_item("0x", "value")], b5.hash()]),
            json!([b4.hash(), [child_item("0x", "value")], b5.hash()]),
            json!([
                b7.hash(),
                [item("0x666f726d", "value"), item("0x666f726d", "hash")],
                b6.hash()
            ]),
            json!([b6.hash(), [item("0x666f726d", "hash")], b7.hash()]),
            json!([unknown, [], null]),
            json!([unknown, [], unknown]),
            json!([b2.hash(), [], unknown]),
            json!([b2.hash(), [item("0xzz", "value")], b1.hash()]),
        ];
        if fork_pruned {
            cases = vec![
                json!([fork.hash(), [], b2.hash()]),
                json!([b2.hash(), [], fork.hash()]),
                json!([fork.hash(), [], fork.hash()]),
            ];
        }
        cases
    };
    for fork_pruned in [false, true] {
        if fork_pruned {
            node.client.finalize_block(b5.hash(), None, true).unwrap();
        }
        for params in cases(fork_pruned) {
            let request = json!({"jsonrpc": "2.0", "id": 1, "method": "archive_v1_storageDiff", "params": params})
                .to_string();
            let served = diff_events(&node, &node.rpc.handle(), &request).await;
            assert_eq!(served, diff_events(&node, &sdk, &request).await, "{params}");
            if params == json!([b2.hash(), [], null]) {
                assert_eq!(served.len(), 5, "{served:?}");
            }
        }
    }
    drop(sdk);
    node.shutdown().await;
}

/// A runtime named as the generated chain's at `spec_version` whose Metadata API is version 1,
/// returning `legacy`, or version 2, typed by `selected` at metadata version 14 and returning
/// `legacy` where it exports `Metadata_metadata`.
fn metadata_runtime(
    spec_version: u32,
    selected: Option<RuntimeMetadataPrefixed>,
    legacy: Option<RuntimeMetadataPrefixed>,
) -> Vec<u8> {
    let api = if selected.is_some() { 2 } else { 1 };
    let mut exports = vec![(
        "Core_version",
        runtime::version("generated", spec_version, 1, &[("Core", 5), ("Metadata", api)]).encode(),
    )];
    if let Some(selected) = selected {
        exports.push(("Metadata_metadata_versions", vec![14_u32].encode()));
        exports.push((
            "Metadata_metadata_at_version",
            Some(OpaqueMetadata::new(selected.encode())).encode(),
        ));
    }
    if let Some(legacy) = legacy {
        exports.push(("Metadata_metadata", legacy.encode().encode()));
    }
    runtime::module(&exports)
}

/// Metadata of the one pallet `name`, which tells runtimes apart.
fn named_metadata(name: &'static str) -> RuntimeMetadataPrefixed {
    runtime::storage_metadata(
        (name, 0),
        name,
        "Value",
        StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    )
}

type StorageChange<'a> = (&'a [u8], Option<&'a [u8]>);

/// `state_getMetadata` answers every call byte for byte as the SDK's own implementation answers it
/// over the same store, again when its result is already serialized: at genesis, before and after
/// an upgrade and at the best block where `hash` is omitted or null, a Metadata API 2 runtime's
/// legacy result rather than its typed one, an upgrade on an unfinalized fork, a finalized and
/// an unfinalized block; and the SDK's errors for a state without `:code`, an unknown block and an
/// unparsable hash. A runtime without `Metadata_metadata` is the store's fault, which the call
/// reports in the store's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_answers_as_the_sdk() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full"];
    let node = start(directory.path(), genesis(), &flags, None);
    let sdk = node.sdk(&flags, DenyUnsafe::No);
    let typed = metadata_runtime(2, None, Some(named_metadata("Typed")));
    let versioned =
        metadata_runtime(3, Some(named_metadata("Selected")), Some(named_metadata("Legacy")));
    let unexported = metadata_runtime(4, Some(named_metadata("Selected")), None);
    let mut state = genesis_state();
    let mut blocks = vec![generated::genesis()];
    let chain: [&[StorageChange<'_>]; 6] = [
        &[(b"first", Some(b"a"))],
        &[(well_known_keys::CODE, Some(&typed))],
        &[(b"first", Some(b"b"))],
        &[(well_known_keys::CODE, Some(&versioned))],
        &[(well_known_keys::CODE, Some(&unexported))],
        &[(well_known_keys::CODE, None)],
    ];
    for changes in chain {
        let parent = blocks.last().unwrap().clone();
        blocks.push(node.import(&parent, &mut state, writes(None, changes), NewBlockState::Best));
    }
    let hash = |number: usize| blocks[number].hash();
    node.client.finalize_block(hash(3), None, true).unwrap();
    let fork_state = &mut InMemoryBackend::from((
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), typed.clone()),
            (b"first".to_vec(), b"b".to_vec()),
        ]),
        StateVersion::V1,
    ));
    let explicit = node.import(
        &blocks[3],
        &mut fork_state.clone(),
        writes(None, &[(well_known_keys::HEAP_PAGES, Some(&65536_u64.encode()))]),
        NewBlockState::Normal,
    );
    let malformed = node.import(
        &blocks[3],
        &mut fork_state.clone(),
        writes(None, &[(well_known_keys::HEAP_PAGES, Some(b"bad"))]),
        NewBlockState::Normal,
    );
    let _ = node.client.state_at(explicit.hash()).unwrap();
    let _ = node.client.state_at(malformed.hash()).unwrap();
    let fork = node.import(
        &blocks[3],
        fork_state,
        writes(None, &[(well_known_keys::CODE, Some(&versioned))]),
        NewBlockState::Normal,
    );
    let unknown = H256::repeat_byte(9);
    for params in [
        json!([explicit.hash()]),
        json!([hash(3)]),
        json!([explicit.hash()]),
        json!([malformed.hash()]),
        json!([hash(0)]),
        json!([hash(1)]),
        json!([hash(2)]),
        json!([hash(3)]),
        json!([hash(4)]),
        json!({"hash": hash(2)}),
        json!([fork.hash()]),
        json!([hash(6)]),
        json!([]),
        json!([null]),
        json!([unknown]),
        json!(["0xzz"]),
    ] {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": "state_getMetadata", "params": params})
                .to_string();
        let (expected, _) = node
            .wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1))
            .await
            .unwrap();
        if params == json!([explicit.hash()]) || params == json!([malformed.hash()]) {
            assert_eq!(
                serde_json::from_str::<Value>(&expected).unwrap().get("error").is_some(),
                params == json!([explicit.hash()]),
                "{params}: {expected}"
            );
        }
        for _ in 0..2 {
            let (answer, _) = node
                .wait("the node JSON-RPC response", node.rpc.rpc_query(&request))
                .await
                .unwrap();
            assert_eq!(answer, expected, "{params}");
        }
    }
    // reason: the SDK's call answers wherever the store's path does not, so each block's result is
    // also required of the store's path itself.
    let stored = |at: H256| {
        node.client
            .state_at(at)
            .unwrap()
            .code(CallContext::Offchain)
            .and_then(|selection| selection.code().serialized_metadata())
            .map(|serialized| serialized.get().to_owned())
    };
    let bytes = |name| format!("\"0x{}\"", hex::encode(named_metadata(name).encode()));
    let empty = format!("\"0x{}\"", hex::encode(runtime::empty_metadata().encode()));
    for (at, expected) in [
        (hash(0), empty.clone()),
        (hash(1), empty),
        (hash(2), bytes("Typed")),
        (hash(3), bytes("Typed")),
        (hash(4), bytes("Legacy")),
        (fork.hash(), bytes("Legacy")),
    ] {
        assert_eq!(stored(at).unwrap(), expected, "{at}");
    }
    let _ = stored(hash(5)).unwrap_err();
    let _ = stored(hash(6)).unwrap_err();
    let request =
        json!({"jsonrpc": "2.0", "id": 1, "method": "state_getMetadata", "params": [hash(5)]})
            .to_string();
    let (answer, _) =
        node.wait("the node JSON-RPC response", node.rpc.rpc_query(&request)).await.unwrap();
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert!(answer.get("result").is_none(), "{answer}");
    let message = answer["error"]["message"].as_str().unwrap();
    assert!(message.contains("Metadata_metadata"), "{answer}");
    drop(sdk);
    node.shutdown().await;
}

/// Canonical metadata calls keep their exact SDK answers, including missing exports and
/// arguments rejected by the selected code. Successful raw calls persist without requiring
/// typed metadata.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_state_call() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full"];
    let node = start(directory.path(), genesis(), &flags, None);
    let sdk = node.sdk(&flags, DenyUnsafe::No);
    let mut state = genesis_state();
    let runtime = sp_version::embed::embed_runtime_version(
        &metadata_runtime(2, Some(named_metadata("Selected")), None),
        runtime::version("generated", 3, 1, &[("Core", 5), ("Metadata", 2)]),
    )
    .unwrap();
    let block = node.import(
        &generated::genesis(),
        &mut state,
        writes(None, &[(well_known_keys::CODE, Some(&runtime))]),
        NewBlockState::Final,
    );
    let mut heap_state = state.clone();
    let explicit_heap = node.import(
        &block,
        &mut heap_state,
        writes(None, &[(well_known_keys::HEAP_PAGES, Some(&65536_u64.encode()))]),
        NewBlockState::Normal,
    );
    let malformed_heap = node.import(
        &block,
        &mut state.clone(),
        writes(None, &[(well_known_keys::HEAP_PAGES, Some(b"bad"))]),
        NewBlockState::Normal,
    );
    let trapping = sp_version::embed::embed_runtime_version(
        &runtime::trapping(),
        runtime::version("generated", 4, 1, &[("Core", 5)]),
    )
    .unwrap();
    let blob = wat::parse_str(
        r#"(module
        (import "env" "missing_host_function" (func))
        (memory (export "memory") 2)
        (global (export "__heap_base") i32 (i32.const 65536))
        (func (export "Core_version") (param i32 i32) (result i64) i64.const 0))"#,
    )
    .unwrap();
    let version = runtime::version("invalid", 1, 1, &[("Core", 5)]);
    let invalid_instantiation = sp_version::embed::embed_runtime_version(&blob, version).unwrap();
    let faulty = [Some(trapping), None].map(|code| {
        node.import(
            &block,
            &mut state,
            writes(None, &[(well_known_keys::CODE, code.as_deref())]),
            NewBlockState::Normal,
        )
    });
    // reason: code this binary cannot prepare enters no store, so the block setting it is
    // refused where it enters, and no state of it is asked.
    for (code, expected) in [
        (runtime::trapping(), "runtime call failed: Error calling api function: Unknown version"),
        (
            runtime::module(&[("Core_version", vec![0])]),
            "runtime call failed: failed to decode \"Core_version\" result using old runtime version",
        ),
        (
            invalid_instantiation,
            "code that needs host function env:missing_host_function, which this Shukuzo lacks; a newer Shukuzo runs it",
        ),
    ] {
        let refused = node
            .attempt(
                &block,
                &mut state.clone(),
                writes(None, &[(well_known_keys::CODE, Some(&code))]),
                NewBlockState::Normal,
                Vec::new(),
                sp_runtime::Digest::default(),
            )
            .unwrap_err();
        assert!(
            matches!(&*refused, sp_blockchain::Error::Backend(message) if message == expected),
            "{refused:?}"
        );
    }
    let code = node
        .client
        .state_at(block.hash())
        .unwrap()
        .code(CallContext::Offchain)
        .unwrap()
        .code()
        .hash();
    let cold = json!({"jsonrpc": "2.0", "id": 1, "method": "state_call", "params": ["Core_version", "0x", explicit_heap.hash()]}).to_string();
    let (expected, _) =
        node.wait("the SDK JSON-RPC response", sdk.raw_json_request(&cold, 1)).await.unwrap();
    assert!(
        serde_json::from_str::<Value>(&expected).unwrap().get("result").is_none(),
        "{expected}"
    );
    let (actual, _) =
        node.wait("the node JSON-RPC response", node.rpc.rpc_query(&cold)).await.unwrap();
    assert_eq!(actual, expected, "explicit heap before any raw response is memoized");
    for at in [
        generated::genesis().hash(),
        block.hash(),
        explicit_heap.hash(),
        malformed_heap.hash(),
        H256::repeat_byte(9),
    ]
    .into_iter()
    .chain(faulty.iter().map(sp_runtime::generic::Header::hash))
    {
        for method in [
            "Core_version",
            "Metadata_metadata",
            "Metadata_metadata_versions",
            "Metadata_metadata_at_version",
        ] {
            for data in ["0x", "0x0f000000", "0xffffffff", "0x01", "0x0f00000000"] {
                let request = json!({"jsonrpc": "2.0", "id": 1, "method": "state_call", "params": [method, data, at]}).to_string();
                let (expected, _) = node
                    .wait("the SDK JSON-RPC response", sdk.raw_json_request(&request, 1))
                    .await
                    .unwrap();
                for _ in 0..2 {
                    let (answer, _) = node
                        .wait("the node JSON-RPC response", node.rpc.rpc_query(&request))
                        .await
                        .unwrap();
                    if answer != expected {
                        let actual: Value = serde_json::from_str(&answer).unwrap();
                        let sdk_value: Value = serde_json::from_str(&expected).unwrap();
                        assert_eq!(
                            actual["error"]["code"], sdk_value["error"]["code"],
                            "{method} {data} {at}: {answer} != {expected}"
                        );
                        let input = hex::decode(data.strip_prefix("0x").unwrap()).unwrap();
                        let exec_error = sc_client_api::CallExecutor::call(
                            sc_client_api::ExecutorProvider::executor(
                                node.rpc.remote_client().as_ref(),
                            ),
                            at,
                            method,
                            &input,
                            CallContext::Offchain,
                        )
                        .unwrap_err();
                        assert_eq!(
                            actual["error"]["message"],
                            json!(format!("Client error: {exec_error}")),
                            "{method} {data} {at}: {answer}"
                        );
                    }
                }
            }
        }
    }
    let persisted_request = json!({"jsonrpc": "2.0", "id": 1, "method": "state_call", "params": ["Core_version", "0x", block.hash()]}).to_string();
    let expected = node
        .wait("the SDK JSON-RPC response", sdk.raw_json_request(&persisted_request, 1))
        .await
        .unwrap()
        .0;
    drop(sdk);
    node.shutdown().await;
    let document = document(genesis());
    let (config, _) = node::configuration(&document, directory.path(), &flags, 32);
    let db = redb::Database::open(service::store_directory(&config.data_path).join("store.redb"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let table = read.open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes")).unwrap();
    assert!(table.get(code).unwrap().is_some(), "state_call must persist its raw facts");
    drop(table);
    drop(read);
    drop(db);
    let node = start(directory.path(), genesis(), &flags, None);
    let actual = node
        .wait("the node JSON-RPC response", node.rpc.rpc_query(&persisted_request))
        .await
        .unwrap()
        .0;
    assert_eq!(actual, expected);
    node.shutdown().await;
}

/// `state_getMetadata` answers a fault of the store's record as an error, and the SDK's call does
/// not execute the runtime in its place: a record of the runtime in `runtimes` that no longer
/// decodes fails the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_surfaces_store_errors() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full"];
    let typed = metadata_runtime(2, None, Some(named_metadata("Typed")));
    let request = |block: H256| {
        json!({"jsonrpc": "2.0", "id": 1, "method": "state_getMetadata", "params": [block]})
            .to_string()
    };
    let node = start(directory.path(), genesis(), &flags, None);
    let mut state = genesis_state();
    let upgraded = node.import(
        &generated::genesis(),
        &mut state,
        writes(None, &[(well_known_keys::CODE, Some(&typed))]),
        NewBlockState::Final,
    );
    // reason: the best block runs the generated code again, so the node starts without reading
    // the damaged record.
    let _ = node.import(
        &upgraded,
        &mut state,
        writes(None, &[(well_known_keys::CODE, Some(&generated::code()))]),
        NewBlockState::Final,
    );
    let (answer, _) = node
        .wait("the node JSON-RPC response", node.rpc.rpc_query(&request(upgraded.hash())))
        .await
        .unwrap();
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(
        answer["result"],
        json!(format!("0x{}", hex::encode(named_metadata("Typed").encode()))),
        "{answer}"
    );
    let code = node
        .client
        .state_at(upgraded.hash())
        .unwrap()
        .code(CallContext::Offchain)
        .unwrap()
        .code()
        .hash();
    let closed = Arc::downgrade(&node.store);
    node.shutdown().await;
    assert!(closed.upgrade().is_none(), "shutdown left a task holding Store");

    let document = document(genesis());
    let (config, _) = node::configuration(&document, directory.path(), &flags, 32);
    let db = redb::Database::open(service::store_directory(&config.data_path).join("store.redb"))
        .unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes"))
        .unwrap()
        .insert(code, b"damaged".as_slice())
        .unwrap();
    write.commit().unwrap();
    drop(db);

    let node = start(directory.path(), genesis(), &flags, None);
    for request in [request(upgraded.hash()), json!({"jsonrpc": "2.0", "id": 1, "method": "state_call", "params": ["Core_version", "0x", upgraded.hash()]}).to_string()] {
        let (answer, _) = node.wait("the node JSON-RPC response", node.rpc.rpc_query(&request)).await.unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        assert!(answer.get("result").is_none(), "{answer}");
        let message = answer["error"]["message"].as_str().unwrap();
        assert!(
            message.contains("SCALE value does not decode") && !message.contains("hash not found"),
            "{answer}"
        );
    }
    node.shutdown().await;
}

async fn until<T: core::fmt::Debug>(
    what: &str,
    read: impl Fn() -> T,
    ready: impl Fn(&T) -> bool,
    failed: impl Future<Output = String>,
) {
    wait::eventually(
        what,
        shukuzo_test_utils::process::PROGRESS,
        || format!("{:?}", read()),
        failed,
        // reason: query metrics, Arc counts and channel length have no change notification.
        async || ready(&read()),
    )
    .await;
}

/// The keys of each block measuring the storage diff's blocking work.
const DIFF_KEYS: u32 = 100_000;

/// An `archive_v1_storageDiff` subscription's blocking worker ends within one bounded step once
/// its subscription closes, as its clone of the client shows: during a scan of equal values,
/// which sends nothing, and while blocked on a full channel behind a consumer that stopped
/// reading. The SDK's worker scans to its end in the first case and waits forever in the second,
/// its receiver still borrowed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_workers_end_with_their_subscriptions() {
    let directory = shukuzo_test_utils::directory::scratch();
    let registry = Registry::new();
    let node = start(
        directory.path(),
        genesis(),
        &["--sync=full", "--state-pruning=archive-canonical"],
        Some(registry.clone()),
    );
    let mut state = genesis_state();
    let written = |value: u8| {
        vec![(
            None,
            (0..DIFF_KEYS)
                .map(|key| {
                    let mut full = vec![0x33; 32];
                    full[31] = (key % 256) as u8;
                    full.extend_from_slice(&key.to_be_bytes());
                    (full, Some(vec![value]))
                })
                .collect(),
        )]
    };
    let b1 = node.import(&generated::genesis(), &mut state, written(1), NewBlockState::Best);
    let b2 = node.import(&b1, &mut state, written(2), NewBlockState::Best);
    let b3 = node.import(&b2, &mut state, written(1), NewBlockState::Best);
    let idle = Arc::strong_count(node.rpc.remote_client());
    let request = |hash: H256, previous: H256| {
        json!({"jsonrpc": "2.0", "id": 1, "method": "archive_v1_storageDiff", "params": [hash, [], previous]})
            .to_string()
    };

    let before = reads(&registry);
    let (_, events) = node
        .wait("the node JSON-RPC response", node.rpc.rpc_query(&request(b3.hash(), b1.hash())))
        .await
        .unwrap();
    until(
        "the subscription reads a state value",
        || reads(&registry),
        |reads| *reads > before,
        node.ended.clone(),
    )
    .await;
    drop(events);
    until(
        "the query releases its client",
        || Arc::strong_count(node.rpc.remote_client()),
        |owners| *owners == idle,
        node.ended.clone(),
    )
    .await;
    assert!(reads(&registry) - before < u64::from(DIFF_KEYS));

    let (_, events) = node
        .wait(
            "the node JSON-RPC response",
            node.rpc.handle().raw_json_request(&request(b2.hash(), b1.hash()), 1),
        )
        .await
        .unwrap();
    until(
        "the query retains its client",
        || Arc::strong_count(node.rpc.remote_client()),
        |owners| *owners > idle,
        node.ended.clone(),
    )
    .await;
    until(
        "the subscription fills its outer channel",
        || events.len(),
        |events| *events == 1,
        node.ended.clone(),
    )
    .await;
    drop(events);
    until(
        "the query releases its client",
        || Arc::strong_count(node.rpc.remote_client()),
        |owners| *owners == idle,
        node.ended.clone(),
    )
    .await;
    // reason: keeping events until after the worker ends distinguishes transport close from
    // dropping a subscription, which the upstream client turns into an unsubscribe request.
    for unsubscribe in [false, true] {
        let (sender, receiver) = WsTransportClientBuilder::default()
            .build(format!("ws://{}", node.address()).parse().unwrap())
            .await
            .unwrap();
        let connection = ClientBuilder::default()
            .request_timeout(Duration::from_secs(10))
            .build_with_tokio(sender, receiver);
        let before = reads(&registry);
        let events = connection
            .subscribe::<Value, _>(
                "archive_v1_storageDiff",
                rpc_params![b3.hash(), Vec::<Value>::new(), b1.hash()],
                "archive_v1_storageDiff_stopStorageDiff",
            )
            .await
            .unwrap();
        started(&node, idle, &registry, before).await;
        if unsubscribe {
            tokio::time::timeout(Duration::from_secs(10), events.unsubscribe())
                .await
                .unwrap()
                .unwrap();
            stopped(
                &node,
                idle,
                &registry,
                before,
                2 * u64::from(DIFF_KEYS),
                "WebSocket unsubscribe",
            )
            .await;
            let health: Value = connection.request("system_health", rpc_params![]).await.unwrap();
            assert!(health.is_object(), "unsubscription must leave the connection usable");
            drop(connection);
        } else {
            drop(connection);
            stopped(
                &node,
                idle,
                &registry,
                before,
                2 * u64::from(DIFF_KEYS),
                "WebSocket connection close with subscription retained",
            )
            .await;
            drop(events);
        }
    }
    node.shutdown().await;
}

/// Installs a warp target whose state equals the generated genesis state.
fn install_warp_target(path: &Path, flags: &[&str], head: &Header) -> Arc<Store> {
    let document = document(genesis());
    let (config, command) = node::configuration(&document, path, flags, 32);
    let (store, storage) = node::store(&config, &command, &document).unwrap();
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let fragment = shukuzo_store::finality::WarpSyncFragment {
        header: head.clone(),
        justification: shukuzo_test_support::justification::justification(head, &[key], 1, 0),
    };
    store.warp(&[fragment]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    assert_eq!(
        operation.reset_storage(storage.into_storage(), StateVersion::V1).unwrap(),
        head.state_root
    );
    operation
        .set_block_data(head.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    store
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn genesis_block_is_served_below_the_warp_body_window() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=archive-canonical", "--blocks-pruning=1"];
    let genesis_header = generated::genesis();
    let parent = history::child(&genesis_header, genesis_header.state_root);
    let target = history::child(&parent, parent.state_root);
    let store = install_warp_target(directory.path(), &flags, &target);
    assert_eq!(store.lowest_block().unwrap().unwrap(), target);
    assert_eq!(store.window().bodies, target.number);
    drop(store);

    let node = start(directory.path(), genesis(), &flags, None);
    let block = node.call("chain_getBlock", json!([genesis_header.hash()])).await;
    assert_eq!(block["result"]["block"]["header"], json!(genesis_header), "{block}");
    assert_eq!(block["result"]["block"]["extrinsics"], json!([]), "{block}");
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_methods_stay_mounted_with_a_history_gap() {
    let source_directory = shukuzo_test_utils::directory::scratch();
    let source = start(
        source_directory.path(),
        genesis(),
        &["--sync=full", "--state-pruning=archive-canonical"],
        None,
    );
    let mut state = genesis_state();
    let mut head = generated::genesis();
    for _ in 0..3 {
        head = source.import(&head, &mut state, Vec::new(), NewBlockState::Final);
    }
    source.shutdown().await;

    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=archive-canonical"];
    let store = install_warp_target(directory.path(), &flags, &head);
    assert_eq!(store.lowest_block().unwrap().unwrap().number, 3);
    assert_eq!(store.window().start, 0);
    assert!(!shukuzo_store::testing::archive_history_complete(&store).unwrap());
    drop(store);

    let node = start(directory.path(), genesis(), &flags, None);
    assert_eq!(node.client.info().best_number, 3);
    assert!(!shukuzo_store::testing::archive_history_complete(&node.store).unwrap());
    let sdk = node.sdk(&flags, DenyUnsafe::Yes);
    assert!(sdk.method("archive_v1_storageDiff").is_some());
    assert_eq!(
        archive_methods(&node).await,
        sdk.method_names()
            .filter(|name| name.starts_with("archive_v1_"))
            .map(str::to_owned)
            .collect::<BTreeSet<_>>(),
    );
    for (method, params) in [
        ("archive_v1_body", json!([head.hash()])),
        ("archive_v1_header", json!([head.hash()])),
        ("archive_v1_call", json!([head.hash(), "Core_version", "0x"])),
        ("archive_v1_call", json!([generated::genesis().hash(), "Core_version", "0x"])),
    ] {
        let request =
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
        let (expected, _) = sdk.raw_json_request(&request, 1).await.unwrap();
        let (actual, _) = node.rpc.rpc_query(&request).await.unwrap();
        assert_eq!(actual.as_bytes(), expected.as_bytes(), "{request}");
    }
    drop(sdk);
    node.shutdown().await;
}

async fn archive_methods(node: &Node) -> BTreeSet<String> {
    node.call("rpc_methods", json!([])).await["result"]["methods"]
        .as_array()
        .unwrap()
        .iter()
        .map(|method| method.as_str().unwrap())
        .filter(|method| method.starts_with("archive_v1_"))
        .map(str::to_owned)
        .collect()
}

const BLOCKS_PER_FILE: u32 = 32;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gap_bodies_close_without_state_peers_and_serve_rpc() {
    let directory = shukuzo_test_utils::directory::scratch();
    let flags = ["--sync=full", "--state-pruning=archive-canonical"];
    let document = document(genesis());
    let (config, command) = node::configuration(&document, directory.path(), &flags, 32);
    let path = service::store_directory(&config.data_path).join("store.redb");
    let rows = || {
        let db = redb::Database::open(&path).unwrap();
        let read = db.begin_read().unwrap();
        read.list_tables()
            .unwrap()
            .filter(|table| ["blocks", "bodies"].contains(&table.name()))
            .map(|table| {
                let name = table.name().to_owned();
                let table = read.open_untyped_table(table).unwrap();
                (name, (table.len().unwrap(), table.stats().unwrap().stored_bytes()))
            })
            .collect::<BTreeMap<_, _>>()
    };
    let body = vec![sp_runtime::OpaqueExtrinsic::from_bytes(&vec![7_u8; 64].encode()).unwrap()];
    let root =
        BlakeTwo256::ordered_trie_root(body.iter().map(Encode::encode).collect(), StateVersion::V0);
    let mut headers = vec![generated::genesis()];
    for number in 1..=BLOCKS_PER_FILE {
        let parent = headers.last().unwrap();
        let mut header = history::child(parent, parent.state_root);
        if number < BLOCKS_PER_FILE {
            header.extrinsics_root = root;
        }
        headers.push(header);
    }
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let head = headers.last().unwrap();
    let (store, storage) = node::store(&config, &command, &document).unwrap();
    assert_eq!(config.network.boot_nodes, []);
    {
        let _import = store.import_lock().write();
        store
            .warp(&[shukuzo_store::finality::WarpSyncFragment {
                header: head.clone(),
                justification: shukuzo_test_support::justification::justification(
                    head,
                    core::slice::from_ref(&key),
                    1,
                    0,
                ),
            }])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        assert_eq!(
            operation.reset_storage(storage.into_storage(), StateVersion::V1).unwrap(),
            head.state_root
        );
        operation
            .set_block_data(head.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
    }
    assert_eq!(
        shukuzo_store::testing::record_ancestry(
            &store,
            headers[1..BLOCKS_PER_FILE as usize]
                .iter()
                .rev()
                .map(|header| { (header.clone(), body.iter().map(Encode::encode).collect(),) })
                .collect()
        )
        .unwrap(),
        headers[0]
    );
    assert!(matches!(
        store.settle_justifications(1, &[]).unwrap(),
        shukuzo_store::Settlement::Settled(_)
    ));
    drop(store);
    let before = rows();
    assert_eq!(
        before["bodies"].0, 1,
        "range publication leaves only the warp target's empty body row"
    );
    let (store, _) = node::store(&config, &command, &document).unwrap();
    assert!(shukuzo_store::testing::close_gap_blocks(&store, 0..=BLOCKS_PER_FILE - 1).unwrap());
    let files = store.files(None, 0, BLOCKS_PER_FILE).unwrap();
    assert!(
        files.iter().any(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| *kind
            == Kind::Storage(file::Storage::Changes(Entry::Extrinsics))),
        "a complete body range must close before any state peer arrives"
    );
    let packed: u64 = files
        .iter()
        .filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| {
            matches!(
                kind,
                Kind::Chain(file::Chain::Block)
                    | Kind::Storage(file::Storage::Changes(Entry::Extrinsics))
            )
        })
        .map(|shukuzo_store::testing::KeptFile { kind: _, from: _, file }| file.bytes())
        .sum();
    assert!(packed > 0);
    for number in [1, BLOCKS_PER_FILE - 1] {
        assert!(!store.have_state_at(headers[number as usize].hash(), number));
        let availability = store.availability(number..=number, store.head().unwrap().0).unwrap();
        assert_eq!(availability.as_slice().iter().next().unwrap().at, number);
        assert!(availability.as_slice().iter().all(
            |shukuzo_store::availability::Row { available, at: _, absent: _ }| {
                available.contains(&Entry::Extrinsics)
            }
        ));
    }
    drop(store);
    let after = rows();
    assert_eq!(after["bodies"].0, 1, "closed bodies must not remain in gap rows");
    assert_eq!(after["blocks"].0, 1, "only the warp target's row remains");
    assert_eq!(before, after, "reopening and closing do not rewrite the published range");

    let node = start(directory.path(), genesis(), &flags, None);
    for number in [1, BLOCKS_PER_FILE - 1] {
        let header = &headers[number as usize];
        let response = node.call("chain_getBlock", json!([header.hash()])).await;
        assert_eq!(response["result"]["block"]["header"], json!(header));
        assert_eq!(response["result"]["block"]["extrinsics"], json!(body));
        let response = node
            .call(
                "state_getStorage",
                json!([format!("0x{}", hex::encode(well_known_keys::CODE)), header.hash()]),
            )
            .await;
        assert!(
            response["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&format!("State already discarded for {:?}", header.hash())),
            "{response}"
        );
    }
    node.shutdown().await;
}

/// One history compares the store with the pinned SDK across a chain-spec substitute's selection
/// boundary, and again after a reopen that derives no fact twice.
#[test]
fn executed_runtime_facts_match_sdk_and_reopen() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let directory = shukuzo_test_utils::directory::scratch();
                let specifications = [
                    ("generated", 1, Some(6000_u64.encode()), "Original", "aura_node_matrix_Original"),
                    ("substitute", 1, Some(9000_u64.encode()), "Substitute", "aura_node_matrix_Substitute"),
                ];
                let blobs = specifications
                    .each_ref()
                    .map(|(name, version, answer, metadata, target)| {
                        generated::aura_facts(
                            (name, *version),
                            answer.clone(),
                            named_metadata(metadata),
                            target,
                            None,
                        )
                    });
                // The calls of `AuraApi_slot_duration` that entered the export, which each fixture
                // logs under its own target; `Metadata_metadata` logs none.
                let aura_calls = || {
                    specifications
                        .iter()
                        .map(|(_, _, _, _, target)| shukuzo_test_support::levels::logged_calls(target))
                        .sum::<usize>()
                };
                let hashes = blobs
                    .each_ref()
                    .map(|blob| sp_crypto_hashing::blake2_256(blob));
                let (genesis, document) = crate::sync::aura_input(vec![(well_known_keys::CODE.to_vec(), blobs[0].clone())]);
                let mut document: Value = serde_json::from_slice(&document).unwrap();
                document["codeSubstitutes"] = json!({"2": format!("0x{}", hex::encode(&blobs[1]))});
                let document = serde_json::to_vec(&document).unwrap();
                let canonical = [0, 0, 1, 1, 0];
                let phases = [("canonical", canonical), ("reopened", canonical)];
                let mut blocks = vec![genesis];
                let mut prepared = BTreeSet::new();
                let mut table = Vec::new();
                for (phase, expected) in phases {
                    let before = aura_calls();
                    let mut new_facts = 0;
                    let (config, command) = node::configuration(
                        &document,
                        &directory.path().join("node"),
                        &["--sync=full"],
                        32,
                    );
                    let database = service::store_directory(&config.data_path).join("store.redb");
                    let node = configured(config, command, &document);
                    if blocks.len() == 1 {
                        let mut state = InMemoryBackend::from((
                            BTreeMap::from([(well_known_keys::CODE.to_vec(), blobs[0].clone())]),
                            StateVersion::V1,
                        ));
                        for _ in 0..3 {
                            blocks.push(node.import(
                                blocks.last().unwrap(),
                                &mut state,
                                Vec::new(),
                                NewBlockState::Best,
                            ));
                        }
                    }
                    let revisited = if phase == "canonical" {
                        let mut state = InMemoryBackend::from((
                            BTreeMap::from([(well_known_keys::CODE.to_vec(), blobs[0].clone())]),
                            StateVersion::V1,
                        ));
                        node.import(
                            &blocks[0],
                            &mut state,
                            writes(None, &[(b"fork", Some(b"shorter"))]),
                            NewBlockState::Normal,
                        )
                    } else {
                        blocks[1].clone()
                    };
                    for (header, selected_index) in
                        [&blocks[0], &blocks[1], &blocks[2], &blocks[3], &revisited]
                            .into_iter()
                            .zip(expected)
                    {
                        let point = header.number;
                        let hash = header.hash();
                        let selected = node
                            .client
                            .state_at(hash)
                            .unwrap()
                            .code(CallContext::Offchain)
                            .unwrap();
                        let metadata = selected.code().metadata().unwrap();
                        let duration = selected.code().aura_slot_duration().unwrap().as_millis();
                        new_facts += usize::from(prepared.insert(hashes[selected_index]));
                        let sdk = |method| {
                            node.client
                                .executor()
                                .call(hash, method, &[], CallContext::Offchain)
                                .unwrap()
                        };
                        let sdk_duration = shukuzo_core::scale::decode_all::<sp_consensus_aura::SlotDuration>(
                            &sdk("AuraApi_slot_duration"),
                        )
                        .unwrap()
                        .as_millis();
                        let sdk_metadata =
                            shukuzo_core::scale::decode_all::<OpaqueMetadata>(&sdk("Metadata_metadata"))
                                .unwrap();
                        let version_bytes = sdk("Core_version");
                        let sdk_version =
                            shukuzo_core::scale::decode_all::<sp_version::RuntimeVersion>(&version_bytes)
                                .unwrap();
                        let call = json!({"jsonrpc":"2.0","id":1,"method":"state_call","params":["Core_version","0x",hash]}).to_string();
                        let (call, _) = node.wait("the node JSON-RPC response", node.rpc.rpc_query(&call)).await.unwrap();
                        let call: Value = serde_json::from_str(&call).unwrap();
                        let metadata_call = json!({"jsonrpc":"2.0","id":1,"method":"state_call","params":["Metadata_metadata","0x",hash]}).to_string();
                        let (metadata_call, _) = node.wait("the node JSON-RPC response", node.rpc.rpc_query(&metadata_call)).await.unwrap();
                        let metadata_call: Value = serde_json::from_str(&metadata_call).unwrap();
                        let request =
                            json!({"jsonrpc":"2.0", "id":1, "method":"state_getMetadata", "params":[hash]})
                                .to_string();
                        let (rpc, _) = node.wait("the node JSON-RPC response", node.rpc.rpc_query(&request)).await.unwrap();
                        let rpc: Value = serde_json::from_str(&rpc).unwrap();
                        let raw = node
                            .client
                            .state_at(hash)
                            .unwrap()
                            .storage_hash(well_known_keys::CODE)
                            .unwrap();
                        let expected_metadata =
                            named_metadata(specifications[selected_index].3).encode();
                        let pass = selected.code().hash() == hashes[selected_index]
                            && metadata.original().encode() == expected_metadata
                            && sdk_metadata.as_slice() == expected_metadata.as_slice()
                            && duration == sdk_duration
                            && specifications[selected_index].2.as_deref()
                                == Some(duration.to_le_bytes().as_slice())
                            && selected.code().version() == &sdk_version
                            && call["result"] == json!(format!("0x{}", hex::encode(&version_bytes)))
                            && rpc["result"]
                                == json!(format!("0x{}", hex::encode(sdk_metadata.as_slice())))
                            && metadata_call["result"]
                                == json!(format!("0x{}", hex::encode(sdk_metadata.encode())))
                            && raw == Some(H256::from(hashes[0]));
                        table.push(json!({"phase":phase,"parent":point,"parent_hash":hash,"shorter_fork":phase == "canonical" && hash == revisited.hash(),"expected_code":specifications[selected_index].3,"selected_hash":hex::encode(selected.code().hash()),"expected_hash":hex::encode(hashes[selected_index]),"expected_duration_bytes":specifications[selected_index].2,"store_ms":duration,"sdk_ms":sdk_duration,"pass":pass}));
                    }
                    if phase == "canonical" {
                        node.client
                            .finalize_block(blocks[3].hash(), None, true)
                            .unwrap();
                    }
                    let sql = crate::setup::SqlServer::start(Arc::clone(&node.store), 1 << 30, None).await;
                    let (_, batches) = sql
                        .execute(
                            None,
                            "SELECT code_hash FROM runtimes WHERE 3 BETWEEN first_block AND last_block",
                        )
                        .await
                        .unwrap();
                    drop(sql);
                    let sql_hashes = batches
                        .iter()
                        .flat_map(|batch| {
                            let column = batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
                                .unwrap();
                            (0..batch.num_rows())
                                .map(|row| column.value(row).to_vec())
                                .collect::<Vec<_>>()
                        })
                        .collect::<Vec<_>>();
                    table.push(json!({"phase":phase,"sql_expected_hash":hex::encode(hashes[expected[2]]),"sql_observed_hashes":sql_hashes.iter().map(hex::encode).collect::<Vec<_>>(),"pass":sql_hashes == vec![hashes[expected[2]].to_vec()]}));
                    let charged = aura_calls() - before;
                    // The five SDK controls execute the Aura API once each; all other calls are
                    // cold Code facts.
                    let expected_calls = new_facts + expected.len();
                    table.push(json!({"phase":phase,"new_executed_hashes":new_facts,"sdk_controls":expected.len(),"expected_calls":expected_calls,"observed_calls":charged,"pass":charged == expected_calls}));
                    node.shutdown().await;
                    let db = redb::Database::open(database).unwrap();
                    let read = db.begin_read().unwrap();
                    let rows = read
                        .open_table(redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes"))
                        .unwrap();
                    for hash in &prepared {
                        table.push(json!({"phase":phase,"persisted_hash":hex::encode(hash),"pass":rows.get(hash).unwrap().is_some()}));
                    }
                }
                eprintln!(
                    "runtime differential table: {}",
                    serde_json::to_string_pretty(&table).unwrap()
                );
                assert!(
                    table.iter().all(|row| row["pass"] == true),
                    "{}",
                    serde_json::to_string_pretty(&table).unwrap()
                );
            })
    })
}
