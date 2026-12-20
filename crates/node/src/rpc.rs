//! The node's JSON-RPC surface.
//!
//! The node's JSON-RPC: the SDK's `spawn_tasks` (`substrate/client/service/src/builder.rs:467-659`)
//! serving the module `gen_rpc_module` builds over the store, with `state_queryStorage` and
//! `state_queryStorageAt` answered by `QueryStorage`, `archive_v1_storageDiff` by `StorageDiff`
//! and `state_getMetadata` by `RuntimeCalls` under the same names. The pinned `spawn_tasks`
//! generates and serves its module itself, taking only extra methods, and `RpcModule::merge`
//! refuses a method the module holds, so the module is generated and its methods replaced here.
//! The point reads and key enumerations are the server's entries (`point`, `keys`), withdrawn
//! from the module. Public jsonrpsee serving carries native session close into
//! ordinary range workers under the SDK endpoint policy.

pub(crate) mod answer;
pub(crate) mod babe;
pub(crate) mod concurrency;
mod eth;
pub(crate) mod keys;
pub(crate) mod memo;
mod payment;
pub(crate) mod point;
pub(crate) mod pq_author;
pub mod remote;
pub mod server;
mod subtensor;

use core::borrow::Borrow;
use core::num::NonZero;
use core::ops::ControlFlow;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use futures::FutureExt as _;
use jsonrpsee::core::server::{DisconnectError, MethodCallback};
use jsonrpsee::core::{BoxError, RegisterMethodError};
use jsonrpsee::types::{ErrorCode, ErrorObjectOwned, Params, ParamsSequence};
use jsonrpsee::{Extensions, PendingSubscriptionSink, RpcModule, SubscriptionCloseResponse};
use parity_scale_codec::Encode as _;
use sc_client_api::{AuxStore as _, ExecutorProvider as _, HeaderBackend as _};
use sc_network::multiaddr::Protocol;
use sc_rpc::utils::Subscription;
use sc_rpc_api::author::AuthorApiServer as _;
use sc_rpc_api::state::Error;
use sc_rpc_api::{DenyUnsafe, chain};
use sc_rpc_spec_v2::archive;
use sc_service::config::{Multiaddr, PrometheusConfig};
use sc_service::{RpcHandlers, SpawnTaskHandle, SpawnTasksParams};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::MemoryError;
use shukuzo_executor::Executor;
use shukuzo_store::code::Selection;
use shukuzo_store::finality::{self, record};
use shukuzo_store::{BlockTrie, Store};
use sp_api::{ApiExt as _, ProvideRuntimeApi as _};
use sp_blockchain::{CachedHeaderMetadata, HeaderMetadata as _};
use sp_consensus_grandpa::{GrandpaApi as _, PqGrandpaConsensusApi};
use sp_core::H256;
use sp_core::crypto::AccountId32;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_core::traits::{CallContext, RuntimeCode, SpawnNamed, WrappedRuntimeCode};
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, IterArgs, OverlayedChanges, StateMachine};
use sp_storage::ChildInfo;
use substrate_frame_rpc_system::SystemApiServer as _;
use tokio::sync::{mpsc, oneshot};

use crate::service::consensus::ConsensusMode;
use crate::service::{Client, TransactionPool};

/// Even on one CPU, each server starts at least two workers.
const MIN_WORKERS: NonZero<usize> = NonZero::new(2).unwrap();

pub(crate) fn serving_width(cpus: NonZero<usize>) -> NonZero<usize> {
    NonZero::new(cpus.get() / 2).unwrap_or(MIN_WORKERS).max(MIN_WORKERS)
}

/// Reasons a JSON-RPC call of the node's own fails. Each answers the client once, as the error
/// object that [`ErrorObjectOwned::from`] renders with the SDK's code and message.
#[derive(Debug)]
pub(crate) enum RpcError {
    /// Unwinds native answer construction so its worker releases the partial answer and serving
    /// permits before the caller writes the busy reply.
    AnswerTimeout,
    /// `babe_epochAuthorship` failed; the inner error says why.
    Babe(babe::BabeError),
    /// The serving pool or the connection holds no room for the call.
    Busy,
    /// A memoized runtime call failed.
    Call(memo::Failure),
    /// A chain method's failure, rendered as the SDK's chain API renders it.
    Chain(chain::error::Error),
    /// The answer's workspace could not be charged to the serving budget.
    ChargeAnswer(MemoryError),
    /// A value of the answer does not serialize to JSON.
    Encode(serde_json::Error),
    /// An Ethereum method failed; the inner error says why.
    Eth(eth::EthError),
    /// The answer is longer than the response limit `maximum`.
    Exceeded {
        /// The response limit, in bytes.
        maximum: usize,
    },
    /// A batch's answer is longer than the response limit `maximum`.
    ExceededBatch {
        /// The response limit, in bytes.
        maximum: usize,
    },
    /// A value's JSON length could not be measured.
    Measure(serde_json::Error),
    /// An unsubscription is called on a connection without subscriptions.
    NoSubscriptions,
    /// A payment query failed; the inner error says why.
    Payment(payment::PaymentError),
    /// The connection's call rate is over the SDK's limit.
    RateLimited,
    /// The SDK's own refusal, rendered as the SDK rendered it.
    Refuse(Box<ErrorObjectOwned>),
    /// A state method's failure, rendered as the SDK's state API renders it.
    State(Box<Error>),
    /// A Subtensor method failed; the inner error says why.
    Subtensor(subtensor::SubtensorError),
    /// The blocking task that answers the call failed.
    Task(tokio::task::JoinError),
    /// An unsafe method is called where the policy denies it.
    Unsafe(sc_rpc_api::UnsafeRpcError),
}

impl From<RpcError> for ErrorObjectOwned {
    fn from(failure: RpcError) -> Self {
        match failure {
            RpcError::Babe(source) => Self::from(source),
            RpcError::AnswerTimeout | RpcError::Busy => Self::from(ErrorCode::ServerIsBusy),
            RpcError::Call(source) => call_object(source),
            RpcError::Chain(source) => Self::from(source),
            RpcError::ChargeAnswer(source) => {
                let source = shukuzo_store::StoreError::from(source);
                Self::owned(-32603, format!("{source}"), None::<()>)
            }
            RpcError::Encode(source) => {
                // reason: the SDK answers a value that does not serialize with the bare internal error.
                drop(source);
                Self::from(ErrorCode::InternalError)
            }
            RpcError::Eth(source) => Self::from(source),
            RpcError::Exceeded { maximum } => Self::owned(
                jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE,
                jsonrpsee::types::error::OVERSIZED_RESPONSE_MSG,
                Some(format!("{}{maximum}", answer::EXCEEDED_DATA_PREFIX)),
            ),
            RpcError::ExceededBatch { maximum } => {
                jsonrpsee::types::error::reject_too_big_batch_response(maximum)
            }
            RpcError::Measure(source) => Self::owned(-32603, format!("{source}"), None::<()>),
            RpcError::NoSubscriptions => Self::from(ErrorCode::InternalError),
            RpcError::Payment(source) => Self::from(source),
            RpcError::RateLimited => Self::owned(-32999, "RPC rate limit exceeded", None::<()>),
            RpcError::Refuse(object) => *object,
            RpcError::State(source) => Self::from(*source),
            RpcError::Subtensor(source) => Self::from(source),
            RpcError::Task(source) => Self::owned(-32603, format!("{source}"), None::<()>),
            RpcError::Unsafe(source) => Self::from(source),
        }
    }
}

/// A memoized call's failure as the SDK's `state_call` answers it.
fn call_object(failure: memo::Failure) -> ErrorObjectOwned {
    match failure {
        memo::Failure::Execution(source) => ErrorObjectOwned::from(Error::Client(Box::new(source))),
        memo::Failure::Busy => ErrorObjectOwned::from(RpcError::Busy),
        memo::Failure::Exceeded { maximum } => {
            ErrorObjectOwned::from(RpcError::Exceeded { maximum })
        }
        memo::Failure::Join(source) => {
            ErrorObjectOwned::owned(-32603, format!("{source}"), None::<()>)
        }
    }
}

impl From<MemoryError> for RpcError {
    fn from(source: MemoryError) -> Self {
        Self::ChargeAnswer(source)
    }
}

impl From<babe::BabeError> for RpcError {
    fn from(source: babe::BabeError) -> Self {
        Self::Babe(source)
    }
}

impl From<memo::Failure> for RpcError {
    fn from(source: memo::Failure) -> Self {
        Self::Call(source)
    }
}

impl From<chain::error::Error> for RpcError {
    fn from(source: chain::error::Error) -> Self {
        Self::Chain(source)
    }
}

impl From<eth::EthError> for RpcError {
    fn from(source: eth::EthError) -> Self {
        Self::Eth(source)
    }
}

impl From<payment::PaymentError> for RpcError {
    fn from(source: payment::PaymentError) -> Self {
        Self::Payment(source)
    }
}

impl From<subtensor::SubtensorError> for RpcError {
    fn from(source: subtensor::SubtensorError) -> Self {
        Self::Subtensor(source)
    }
}

impl From<sc_rpc_api::UnsafeRpcError> for RpcError {
    fn from(source: sc_rpc_api::UnsafeRpcError) -> Self {
        Self::Unsafe(source)
    }
}

impl From<tokio::task::JoinError> for RpcError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self::Task(source)
    }
}

impl From<Box<ErrorObjectOwned>> for RpcError {
    fn from(source: Box<ErrorObjectOwned>) -> Self {
        Self::Refuse(source)
    }
}

impl From<Box<Error>> for RpcError {
    fn from(source: Box<Error>) -> Self {
        Self::State(source)
    }
}

/// JSON-RPC and Prometheus queue connections while the store opens.
///
/// P2P sockets stay bound without listening until [`Listeners::release`], when litep2p binds
/// the addresses itself (`sc-network` `litep2p/mod.rs:281-338`).
pub struct Listeners {
    serving: Serving,
    p2p: Option<(&'static str, Vec<crate::listener::Socket>)>,
}

/// The JSON-RPC listeners and Prometheus endpoint the node serves on.
pub(crate) struct Serving {
    rpc: server::Bound,
    warp_sync_checkpoint_rpc: bool,
    prometheus: Option<(std::net::TcpListener, substrate_prometheus_endpoint::Registry)>,
    clock: fn() -> Instant,
    filter_seed: [u64; 2],
}

impl Listeners {
    /// How many workers each server starts.
    pub const fn width(&self) -> NonZero<usize> {
        self.serving.rpc.width()
    }

    /// The bound metrics address, including the assigned port when zero was requested.
    pub fn metrics_address(&self) -> std::io::Result<Option<core::net::SocketAddr>> {
        self.serving.prometheus.as_ref().map(|(listener, _)| listener.local_addr()).transpose()
    }

    pub(crate) fn p2p_flag(&self) -> Option<&'static str> {
        self.p2p.as_ref().map(|(flag, _)| *flag)
    }

    /// Closes the P2P sockets as the network is built, so litep2p binds their addresses. Another
    /// process that takes one in between is refused by the node's check after the network starts.
    pub(crate) fn release(self) -> Serving {
        let Self { serving, p2p } = self;
        drop(p2p);
        serving
    }
}

/// Starts listening for JSON-RPC and Prometheus and reserves the P2P addresses before the store opens.
pub fn reserve(
    config: &sc_service::Configuration,
    run: &crate::cli::Run,
    clock: fn() -> Instant,
    filter_seed: [u64; 2],
    cpus: NonZero<usize>,
) -> Result<Listeners, BoxError> {
    let rpc = server::bind(&config.rpc, cpus)?;
    let prometheus = match &config.prometheus_config {
        Some(PrometheusConfig { port, registry }) => {
            crate::listener::available(server::prometheus::bind(port), run.ports.prometheus)?
                .map(|listener| (listener, registry.clone()))
        }
        None => None,
    };
    let by_port = run.listen.is_empty();
    let flag = if by_port { "--port" } else { "--listen-addr" };
    let sockets = p2p(&config.network.listen_addresses, flag).map(|sockets| (flag, sockets));
    let p2p =
        if by_port { crate::listener::available(sockets, run.ports.p2p)? } else { Some(sockets?) };
    let warp_sync_checkpoint_rpc = run.warp_sync_checkpoint_rpc.is_some();
    Ok(Listeners {
        serving: Serving { rpc, warp_sync_checkpoint_rpc, prometheus, clock, filter_seed },
        p2p,
    })
}

/// The sockets of the P2P listen addresses, bound without the `SO_REUSEPORT` litep2p sets on its
/// own (`litep2p-0.9.5` `transport/common/listener.rs:266-270`), so a port another node listens on
/// is detected. An IPv6 address the host has no interface for is left out, as litep2p leaves it out
/// and as the Flight SQL pair leaves it out.
fn p2p(addresses: &[Multiaddr], flag: &str) -> std::io::Result<Vec<crate::listener::Socket>> {
    let mut bound = Vec::new();
    for address in addresses.iter().filter_map(crate::listener::socket) {
        let presence = if address.is_ipv4() {
            crate::listener::Presence::Required
        } else {
            crate::listener::Presence::Optional
        };
        bound.extend(crate::listener::p2p(flag, &address, presence)?);
    }
    Ok(bound)
}

/// `sc_service::spawn_tasks` serving the SDK's module with `replaced`'s methods; the SDK's info
/// lines naming the best block and the host's sysinfo are not written and sc-informant is not
/// started, as no SDK info line is under the node's filter and Shukuzo's informant reads
/// sc-informant's sources. Telemetry is not started: `new_full` passes no telemetry, so nothing
/// gathers the host's sysinfo or connects to the endpoints a chain spec lists.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which `spawn_tasks` returns"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the SDK's `SpawnTasksParams` carries the transaction handler's controller, whose crate the node does not depend on, so its fields are taken apart and spawned from in this one scope"
)]
pub(crate) fn spawn_tasks<TRpc: Send + Sync + 'static>(
    params: SpawnTasksParams<'_, Block, Client, TransactionPool, TRpc, Store>,
    listeners: Serving,
    status: &tokio::sync::watch::Receiver<Option<Arc<crate::informant::Status>>>,
    consensus: &tokio::sync::watch::Receiver<Arc<ConsensusMode>>,
    sync_transitions: Arc<crate::warp::syncing::Syncing>,
) -> Result<RpcHandlers, sc_service::Error> {
    let SpawnTasksParams {
        mut config,
        task_manager,
        client,
        backend,
        keystore,
        transaction_pool,
        rpc_builder,
        network,
        system_rpc_tx,
        tx_handler_controller,
        sync_service,
        telemetry: _,
    } = params;
    let spawn_handle: &dyn SpawnNamed = &task_manager.spawn_handle();
    spawn_handle.spawn(
        "on-transaction-imported",
        Some("transaction-pool"),
        sc_service::propagate_transaction_notifications(
            Arc::clone(&transaction_pool),
            tx_handler_controller,
            None,
        )
        .boxed(),
    );
    let hasher = *backend.hasher();
    let serving = Arc::new(tokio::sync::Semaphore::new(listeners.rpc.width().get()));
    if let Some((listener, registry)) = listeners.prometheus {
        crate::informant::metrics::register(
            &registry,
            status.clone(),
            config.role,
            &config.network.node_name,
            &config.impl_version,
        )?;
        spawn_handle.spawn(
            "prometheus-endpoint",
            None,
            crate::service::supervised(
                Arc::downgrade(&backend),
                "prometheus-endpoint",
                server::prometheus::serve(
                    listener,
                    registry,
                    crate::sockets::FIRST_REQUEST,
                    Arc::clone(&serving),
                ),
            )
            .boxed(),
        );
    }
    let id_provider = config.rpc.id_provider.take();
    // reason: the transaction methods' metrics register once, before the servers start, for both
    // the served and the in-memory module.
    let transaction_metrics = config
        .prometheus_registry()
        .map(sc_rpc_spec_v2::transaction::TransactionMetrics::new)
        .transpose()?;
    let runtime_slots =
        Arc::new(tokio::sync::Semaphore::new(backend.chain().executor().offchain_limit()));
    let memo = Arc::new(memo::Memo::new(
        memo::CALL_MEMO_BYTES,
        Arc::clone(&serving),
        Arc::clone(&runtime_slots),
        hasher,
    ));
    if let Some(registry) = config.prometheus_registry() {
        memo::occupancy(registry, &memo)?;
    }
    // reason: the store's pruning, not the command line's, is what it keeps, so an existing store
    // started without pruning flags selects the SDK's JSON-RPC set by its own.
    let (state_pruning, blocks_pruning) = crate::cli::pruning::sdk(backend.pruning());
    let state_pruning = Some(state_pruning);
    let babe = babe::module(
        Arc::clone(&client),
        Arc::clone(&backend),
        Arc::clone(&keystore),
        consensus.clone(),
        Arc::clone(&serving),
        Arc::clone(&runtime_slots),
    );
    let mut module = replaced(
        sc_service::gen_rpc_module(
            task_manager.spawn_handle(),
            Arc::clone(&client),
            Arc::clone(&transaction_pool),
            Arc::<dyn sp_keystore::Keystore>::clone(&keystore),
            system_rpc_tx.clone(),
            config.impl_name.clone(),
            config.impl_version.clone(),
            config.chain_spec.as_ref(),
            &state_pruning,
            blocks_pruning,
            Arc::clone(&backend),
            &*rpc_builder,
            transaction_metrics.clone(),
        )?,
        &client,
        &backend,
        task_manager.spawn_handle(),
        Arc::clone(&memo),
    )?;
    module
        .merge(crate::informant::rpc::module(status.clone()).map_err(application)?)
        .map_err(application)?;
    replace(
        &mut module,
        blocking_runtime_methods(
            Arc::clone(&client),
            Arc::clone(&transaction_pool),
            Arc::<dyn sp_keystore::Keystore>::clone(&keystore),
            Arc::new(task_manager.spawn_handle()),
            Arc::clone(&serving),
            Arc::clone(&runtime_slots),
        )
        .map_err(application)?,
    )
    .map_err(application)?;
    // reason: these async status/control methods query the network actor or status watch without
    // touching the store, proof generator or runtime executor, so they never queue behind heavy
    // calls in the node-wide serving pool.
    module = answer::pool_exempt(
        module,
        &[
            "shukuzo_status",
            "system_health",
            "system_localPeerId",
            "system_localListenAddresses",
            "system_peers",
            "system_unstable_networkState",
            "system_addReservedPeer",
            "system_removeReservedPeer",
            "system_reservedPeers",
            "system_nodeRoles",
            "system_syncState",
        ],
    );
    let calls = RuntimeCalls {
        client: Arc::clone(&client),
        memo: Arc::clone(&memo),
        store: Arc::clone(&backend),
    };
    if listeners.warp_sync_checkpoint_rpc {
        let recovery = calls.clone();
        let _ = module
            .register_blocking_method("grandpa_genRecoveryWarpSyncCheckpoint", move |args, _, _| {
                recovery.checkpoint(&args.one().map_err(Box::new)?)
            })
            .map_err(application)?;
    }
    module
        .merge(
            eth::submit::module(calls.clone(), Arc::clone(&transaction_pool))
                .map_err(application)?,
        )
        .map_err(application)?;
    let internal_filters = eth::filters::Owner {
        maximum: usize::try_from(config.rpc.max_subs_per_conn)
            .expect("the node subscription limit fits usize"),
        budget: server::input().map_err(application)?,
    };
    let subscriptions = eth::subscriptions::module(
        calls.clone(),
        Arc::clone(&transaction_pool),
        Arc::new(task_manager.spawn_handle()),
        Arc::clone(&sync_service),
        sync_transitions,
        internal_filters.clone(),
        listeners.clock,
    )
    .map_err(application)?;
    replace(&mut module, subscriptions).map_err(application)?;
    let filters = eth::filters::module(
        calls.clone(),
        Arc::clone(&transaction_pool),
        Arc::new(task_manager.spawn_handle()),
        internal_filters.clone(),
        listeners.clock,
        listeners.filter_seed,
    )
    .map_err(application)?;
    replace(&mut module, filters).map_err(application)?;
    let ethereum = eth::module(
        &Arc::new(eth::simulation::Simulation {
            calls,
            pool: Arc::clone(&transaction_pool),
            serving: Arc::clone(&serving),
            input: Arc::clone(listeners.rpc.input()),
            shield: Arc::new(stc_shield::MemoryShieldKeystore::new()),
            timestamp: || {
                sp_timestamp::InherentDataProvider::from_system_time().timestamp().as_millis()
            },
        }),
        Arc::clone(&network),
        Arc::clone(&sync_service),
        format!("{}/{}", config.impl_name, config.impl_version),
        listeners.clock,
    )
    .map_err(application)?;
    replace(&mut module, ethereum).map_err(application)?;
    module.merge(babe).map_err(application)?;
    let spawner: sc_rpc::SubscriptionTaskExecutor = Arc::new(task_manager.spawn_handle());
    let mut entries = point::entries(
        Arc::new(sc_rpc::chain::new_full(Arc::clone(&client), spawner)),
        Arc::clone(&client),
        Arc::clone(&backend),
    );
    entries.extend(keys::Keys::new(Arc::clone(&client)).entries());
    discovery(&mut module, entries.iter().map(|(name, _)| *name), consensus.clone())
        .map_err(application)?;
    let mut in_memory = module.clone();
    for (name, _) in &entries {
        let _ = module.remove_method(name);
    }
    let (server, methods) = server::start(
        &Arc::downgrade(&backend),
        listeners.rpc,
        config.prometheus_registry(),
        &config.tokio_handle,
        module,
        entries,
        id_provider,
        serving,
        crate::sockets::FIRST_REQUEST,
    )
    .map_err(sc_service::Error::Application)?;
    let listen_addresses = server.listen_addrs().iter().map(listen_address).collect();
    let _ = in_memory.extensions_mut().remove::<answer::PoolExempt>();
    let _ = in_memory.extensions_mut().insert(internal_filters);
    let _ = in_memory.extensions_mut().insert(DenyUnsafe::No);
    let handlers = RpcHandlers::new(Arc::new(in_memory), listen_addresses);
    task_manager.keep_alive((config.base_path, server, methods));
    Ok(handlers)
}

/// The multiaddress of a socket address a server listens on.
fn listen_address(address: &core::net::SocketAddr) -> Multiaddr {
    let mut multiaddr = Multiaddr::from(address.ip());
    multiaddr.push(Protocol::Tcp(address.port()));
    multiaddr
}

/// `cause` as the SDK's application error.
fn application<Cause: core::error::Error + Send + Sync + 'static>(
    cause: Cause,
) -> sc_service::Error {
    sc_service::Error::Application(Box::new(cause))
}

/// `rpc_methods`, listing the module's methods and the server's `entries`.
fn discovery<Entries: Iterator<Item = &'static str>>(
    module: &mut RpcModule<()>,
    entries: Entries,
    consensus: tokio::sync::watch::Receiver<Arc<ConsensusMode>>,
) -> Result<(), RegisterMethodError> {
    let mut names: Vec<_> = module.method_names().chain(entries).collect();
    names.push("rpc_methods");
    names.sort_unstable();
    names.dedup();
    let _ = module.register_method("rpc_methods", move |_, _, _| {
        let selected = Arc::clone(&*consensus.borrow());
        let babe = matches!(selected.as_ref(), ConsensusMode::Babe(_));
        let methods: Vec<_> =
            names.iter().copied().filter(|name| *name != "babe_epochAuthorship" || babe).collect();
        serde_json::json!({"methods": methods})
    })?;
    Ok(())
}

/// The SDK's `module` with `state_queryStorage` and `state_queryStorageAt` answered by
/// `QueryStorage` over `client`, `state_getMetadata` and `state_call` by `RuntimeCalls`.
/// The SDK's `archive_v1` methods stay mounted, their `archive_v1_storageDiff` answered by
/// `StorageDiff`, whose subscriptions `executor` runs. Each operation reads the history the
/// store holds. Each replaced method takes its SDK aliases with it (`replace`).
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which `gen_rpc_module` returns"
)]
fn replaced(
    mut module: RpcModule<()>,
    client: &Arc<Client>,
    store: &Arc<Store>,
    executor: SpawnTaskHandle,
    memo: Arc<memo::Memo>,
) -> Result<RpcModule<()>, sc_service::Error> {
    let bodies = BlockReads { client: Arc::clone(client), store: Arc::clone(store) };
    let calls = RuntimeCalls { client: Arc::clone(client), memo, store: Arc::clone(store) };
    let replacements = [
        query_storage_module(QueryStorage { client: Arc::clone(client), store: Arc::clone(store) })
            .map_err(application)?,
        kept_block_module(bodies.clone()).map_err(application)?,
        answer::pool_exempt(
            state_metadata_module(calls.clone()).map_err(application)?,
            &["state_call"],
        ),
        answer::pool_exempt(
            payment::register(calls.clone()).map_err(application)?,
            &["payment_queryInfo", "payment_queryFeeDetails"],
        ),
        answer::pool_exempt(
            subtensor::register(calls.clone()).map_err(application)?,
            &subtensor::names().collect::<Vec<_>>(),
        ),
    ];
    for served in replacements {
        replace(&mut module, served).map_err(application)?;
    }
    if module.method("archive_v1_storageDiff").is_none() {
        return Ok(module);
    }
    let archive_replacements = [
        archive_body_module(bodies).map_err(application)?,
        answer::pool_exempt(archive_call_module(calls).map_err(application)?, &["archive_v1_call"]),
        storage_diff_module(StorageDiff { client: Arc::clone(client), executor })
            .map_err(application)?,
    ];
    for served in archive_replacements {
        replace(&mut module, served).map_err(application)?;
    }
    Ok(module)
}

/// Takes from `module` every name `replacement` names, together with every other name the SDK
/// registered for the same handler, and answers them by `replacement`: an alias, such as
/// `state_callAt` for `state_call`, reaches the product's method under its own name, so no
/// alias the SDK declares is left on the SDK's handler.
pub(crate) fn replace(
    module: &mut RpcModule<()>,
    mut replacement: RpcModule<()>,
) -> Result<(), RegisterMethodError> {
    let names: Vec<_> = replacement.method_names().collect();
    let mut pool_exempt = match replacement.extensions_mut().remove::<answer::PoolExempt>() {
        Some(pool_exempt) => pool_exempt,
        None => answer::PoolExempt::default(),
    };
    for name in names {
        let Some(replaced) = module.method(name).map(handler) else { continue };
        let aliases: Vec<_> = module
            .method_names()
            .filter(|alias| module.method(alias).map(handler) == Some(replaced))
            .collect();
        for alias in aliases {
            let _ = module.remove_method(alias);
            if let Some(kept) = module.extensions_mut().get_mut::<answer::PoolExempt>() {
                let _ = kept.0.remove(alias);
            }
            if replacement.method(alias).is_some() {
                continue;
            }
            replacement.register_alias(alias, name)?;
            if pool_exempt.0.contains(name) {
                let _ = pool_exempt.0.insert(alias);
            }
        }
    }
    module.merge(replacement)?;
    module.extensions_mut().get_or_insert_default::<answer::PoolExempt>().0.extend(pool_exempt.0);
    Ok(())
}

#[derive(Deserialize)]
struct AccountParams {
    account: AccountId32,
}

#[derive(Deserialize)]
struct DryRunParams {
    extrinsic: sp_core::Bytes,
    at: Option<H256>,
}

#[derive(Deserialize)]
struct SessionKeysParams {
    session_keys: sp_core::Bytes,
}

#[derive(Deserialize)]
struct RemoveExtrinsicParams {
    bytes_or_hash: Vec<sc_rpc_api::author::hash::ExtrinsicOrHash<H256>>,
}

struct BlockingRuntime {
    system: substrate_frame_rpc_system::System<TransactionPool, Client, Block>,
    author: sc_rpc::author::Author<TransactionPool, Client>,
    serving: Arc<tokio::sync::Semaphore>,
    runtime: Arc<tokio::sync::Semaphore>,
}

impl BlockingRuntime {
    async fn run<T: Send + 'static, F: FnOnce(&Self) -> Result<T, RpcError> + Send + 'static>(
        self: &Arc<Self>,
        ext: &Extensions,
        work: F,
    ) -> Result<T, RpcError> {
        let permits = concurrency::admit_runtime(ext, &self.serving, &self.runtime).await;
        let context = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _permits_guard = permits;
            work(&context)
        })
        .await
        .map_err(RpcError::Task)?
    }

    fn register_system(module: &mut RpcModule<Self>) -> Result<(), RegisterMethodError> {
        let _ = module.register_async_method(
            "system_accountNextIndex",
            async |params, context, ext| {
                let AccountParams { account } = parameters(&params, |sequence| {
                    Ok(AccountParams { account: sequence.next().map_err(Box::new)? })
                })
                .map_err(RpcError::Refuse)?;
                context
                    .run(&ext, move |runtime| {
                        // reason: `System::nonce` has no `.await` points; it executes `account_nonce` inline.
                        futures::executor::block_on(runtime.system.nonce(account))
                            .map_err(|error| RpcError::Refuse(Box::new(error)))
                    })
                    .await
            },
        )?;
        module.register_alias("account_nextIndex", "system_accountNextIndex")?;
        let _ = module.register_async_method("system_dryRun", async |params, context, ext| {
            let DryRunParams { extrinsic, at } = parameters(&params, |sequence| {
                Ok(DryRunParams {
                    extrinsic: sequence.next().map_err(Box::new)?,
                    at: sequence.optional_next().map_err(Box::new)?,
                })
            })
            .map_err(RpcError::Refuse)?;
            let ext_for_work = ext.clone();
            context
                .run(&ext, move |runtime| {
                    // reason: `System::dry_run` has no `.await` points; it executes `apply_extrinsic` inline.
                    futures::executor::block_on(runtime.system.dry_run(
                        &ext_for_work,
                        extrinsic,
                        at,
                    ))
                    .map_err(|error| RpcError::Refuse(Box::new(error)))
                })
                .await
        })?;
        module.register_alias("system_dryRunAt", "system_dryRun")?;
        Ok(())
    }

    fn register_author(module: &mut RpcModule<Self>) -> Result<(), RegisterMethodError> {
        let _ = module.register_async_method("author_rotateKeys", async |_, context, ext| {
            let ext_for_work = ext.clone();
            context
                .run(&ext, move |runtime| {
                    runtime
                        .author
                        .rotate_keys(&ext_for_work)
                        .map_err(|error| RpcError::Refuse(Box::new(ErrorObjectOwned::from(error))))
                })
                .await
        })?;
        let _ = module.register_async_method(
            "author_hasSessionKeys",
            async |params, context, ext| {
                let SessionKeysParams { session_keys } = parameters(&params, |sequence| {
                    Ok(SessionKeysParams { session_keys: sequence.next().map_err(Box::new)? })
                })
                .map_err(RpcError::Refuse)?;
                let ext_for_work = ext.clone();
                context
                    .run(&ext, move |runtime| {
                        runtime.author.has_session_keys(&ext_for_work, session_keys).map_err(
                            |error| RpcError::Refuse(Box::new(ErrorObjectOwned::from(error))),
                        )
                    })
                    .await
            },
        )?;
        let _ =
            module.register_blocking_method("author_removeExtrinsic", |params, context, ext| {
                let RemoveExtrinsicParams { bytes_or_hash } = parameters(&params, |sequence| {
                    Ok(RemoveExtrinsicParams { bytes_or_hash: sequence.next().map_err(Box::new)? })
                })
                .map_err(RpcError::Refuse)?;
                context
                    .author
                    .remove_extrinsic(&ext, bytes_or_hash)
                    .map_err(|error| RpcError::Refuse(Box::new(ErrorObjectOwned::from(error))))
            })?;
        Ok(())
    }
}

/// SDK methods that call the runtime or block on the transaction pool worker directly on the
/// caller's thread (`system_accountNextIndex`, `system_dryRun`, `author_rotateKeys`,
/// `author_hasSessionKeys`, `author_removeExtrinsic`): the four runtime-calling methods are
/// pool-exempt async methods that acquire an off-chain runtime slot before a serving-pool permit
/// and run on a blocking thread, while `author_removeExtrinsic` uses normal pool admission on a
/// blocking thread.
fn blocking_runtime_methods(
    client: Arc<Client>,
    pool: Arc<TransactionPool>,
    keystore: sp_keystore::KeystorePtr,
    spawner: sc_rpc::SubscriptionTaskExecutor,
    serving: Arc<tokio::sync::Semaphore>,
    runtime: Arc<tokio::sync::Semaphore>,
) -> Result<RpcModule<()>, RegisterMethodError> {
    let context = BlockingRuntime {
        system: substrate_frame_rpc_system::System::new(Arc::clone(&client), Arc::clone(&pool)),
        author: sc_rpc::author::Author::new(client, pool, keystore, spawner),
        serving,
        runtime,
    };
    let mut module = RpcModule::new(context);
    BlockingRuntime::register_system(&mut module)?;
    BlockingRuntime::register_author(&mut module)?;
    let pool_exempt: Vec<_> =
        module.method_names().filter(|name| *name != "author_removeExtrinsic").collect();
    Ok(answer::pool_exempt(module.remove_context(), &pool_exempt))
}

/// The address of the handler a method name reaches: names registered as aliases of one
/// method share it.
pub(crate) fn handler(callback: &MethodCallback) -> *const () {
    match callback {
        MethodCallback::Sync(handler) => Arc::as_ptr(handler).cast(),
        MethodCallback::Async(handler) => Arc::as_ptr(handler).cast(),
        MethodCallback::Subscription(handler) => Arc::as_ptr(handler).cast(),
        MethodCallback::Unsubscription(handler) => Arc::as_ptr(handler).cast(),
    }
}

/// `params` read as the server code that jsonrpsee's `rpc` attribute generates reads them, which
/// is how the SDK's methods read theirs: an object into `Named` by the parameters' names,
/// anything else in order by `positional`, each trailing `Option` parameter optional.
fn parameters<
    'params,
    Named: Deserialize<'params>,
    F: FnOnce(&mut ParamsSequence<'params>) -> Result<Named, Box<ErrorObjectOwned>>,
>(
    params: &'params Params<'params>,
    positional: F,
) -> Result<Named, Box<ErrorObjectOwned>> {
    if params.is_object() {
        return params.parse().map_err(Box::new);
    }
    positional(&mut params.sequence())
}

#[derive(Deserialize)]
struct HashParams {
    hash: Option<H256>,
}

/// A block as `sp_runtime::generic::SignedBlock` serializes it, its extrinsics written as hex of
/// their encodings, which are slices of the body the store keeps as the network encodes it: no
/// extrinsic is decoded or encoded again to answer.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SignedBlock {
    block: KeptBlock,
    justifications: Option<sp_runtime::Justifications>,
}

/// `sp_runtime::generic::Block`'s serialization.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct KeptBlock {
    header: Header,
    extrinsics: Vec<Hex<Vec<u8>>>,
}

/// Bytes as `sp_core::Bytes` serializes them, the hex written straight into the answer.
#[derive(Clone)]
pub(crate) struct Hex<B>(pub B);

const _: () = assert!(
    size_of::<Hex<Vec<u8>>>() == size_of::<Vec<u8>>(),
    "a hex extrinsic occupies only its byte vector"
);

impl<B: AsRef<[u8]>> Serialize for Hex<B> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        memo::serialize_hex(self.0.as_ref(), serializer)
    }
}

/// The block methods answered from the kept body.
#[derive(Clone)]
struct BlockReads {
    client: Arc<Client>,
    store: Arc<Store>,
}

impl BlockReads {
    /// The block `hash` as the SDK client's `BlockBackend::block` reads it
    /// (`substrate/client/service/src/client/client.rs:1953-1959`): header, body and
    /// justifications, each read, and a block only where header and body are kept.
    fn read(&self, hash: &H256) -> Result<Option<SignedBlock>, RpcError> {
        let header = self.client.header(*hash).map_err(read_block)?;
        let extrinsics = self
            .store
            .extrinsics(hash, |extrinsic| Hex(Vec::from(extrinsic)))
            .map_err(|error| read_block(sp_blockchain::Error::from(error)))?;
        let justifications = sc_client_api::BlockBackend::justifications(&*self.client, *hash)
            .map_err(read_block)?;
        let (Some(header), Some(extrinsics)) = (header, extrinsics) else { return Ok(None) };
        Ok(Some(SignedBlock { block: KeptBlock { header, extrinsics }, justifications }))
    }
}

/// `ChainApi::block` (`substrate/client/rpc-api/src/chain/mod.rs:33-35`).
fn kept_block_module(context: BlockReads) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_blocking_method("chain_getBlock", |params, bodies, _| {
        let hash = parameters(&params, |sequence| {
            Ok(HashParams { hash: sequence.optional_next().map_err(Box::new)? })
        })?
        .hash;
        // reason: the SDK's full chain reads the best block where the call names none
        // (`substrate/client/rpc/src/chain/chain_full.rs:69-71`) and renders a client error as
        // its own (`substrate/client/rpc/src/chain/mod.rs`, `client_err`).
        let hash = match hash {
            Some(hash) => hash,
            None => bodies.client.info().best_hash,
        };
        bodies.read(&hash)
    })?;
    Ok(module.remove_context())
}

/// A failed read of `chain_getBlock`, as the SDK's chain API reports it.
fn read_block(error: sp_blockchain::Error) -> RpcError {
    RpcError::Chain(chain::error::Error::Client(Box::new(error)))
}

#[derive(Deserialize)]
struct ArchiveBodyParams {
    hash: H256,
}

/// `ArchiveApi::archive_v1_body` (`substrate/client/rpc-spec-v2/src/archive/api.rs:42-43`).
fn archive_body_module(context: BlockReads) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_method("archive_v1_body", |params, bodies, _| {
        let hash = parameters(&params, |sequence| {
            Ok(ArchiveBodyParams { hash: sequence.next().map_err(Box::new)? })
        })?
        .hash;
        // reason: the SDK's archive answers null for an absent block and for any failed
        // read alike (`substrate/client/rpc-spec-v2/src/archive/archive.rs:120-131`), and
        // the store writes a body only with its header.
        let Ok(extrinsics) = bodies.store.extrinsics(&hash, |extrinsic| Hex(Vec::from(extrinsic)))
        else {
            return Ok(None);
        };
        Ok::<_, RpcError>(extrinsics)
    })?;
    Ok(module.remove_context())
}

#[derive(Clone, Serialize)]
pub(crate) struct ArchiveCallSuccess {
    success: bool,
    value: Answered,
}

/// A `state_call` answer: a code-only fact as the store keeps it rendered, or a runtime call's
/// SCALE bytes written as the `0x` hex string `sp_core::Bytes` serializes.
#[derive(Clone)]
pub(crate) enum Answered {
    Fact(Arc<RawValue>),
    Bytes(bytes::Bytes),
}

impl Serialize for Answered {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Fact(rendered) => rendered.serialize(serializer),
            Self::Bytes(bytes) => memo::serialize_hex(bytes, serializer),
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(untagged)]
pub(crate) enum ArchiveCallResult {
    Ok(ArchiveCallSuccess),
    Err(archive::MethodResult),
}

#[derive(Deserialize)]
struct ArchiveCallParams {
    hash: H256,
    function: String,
    #[serde(alias = "callParameters")]
    call_parameters: String,
}

fn archive_call_module(context: RuntimeCalls) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_async_method("archive_v1_call", async |params, calls, ext| {
        let named = parameters(&params, |sequence| {
            Ok(ArchiveCallParams {
                hash: sequence.next().map_err(Box::new)?,
                function: sequence.next().map_err(Box::new)?,
                call_parameters: sequence.next().map_err(Box::new)?,
            })
        })?;
        calls.archive_call(ext, named).await
    })?;
    Ok(module.remove_context())
}

/// `state_getMetadata` over the client's states.
#[derive(Clone)]
struct RuntimeCalls {
    client: Arc<Client>,
    memo: Arc<memo::Memo>,
    /// The native history and executor shared by this client's reads.
    store: Arc<Store>,
}

/// A block's state captured once for a request of several runtime calls, so that each answers
/// from the same state while finality, a revert or a drain moves the store on.
struct Captured {
    block: H256,
    state: Arc<BlockTrie>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct Recovery {
    chain_spec_id: String,
    genesis_hash: H256,
    grandpa_warp_sync_checkpoint: Checkpoint,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct Checkpoint {
    finalized_block_header: Hex<Vec<u8>>,
    grandpa_authority_set: Hex<Vec<u8>>,
    finalized_justification: Hex<Vec<u8>>,
}

fn checkpoint_error<E: core::fmt::Display>(error: E) -> RpcError {
    RpcError::Refuse(Box::new(ErrorObjectOwned::owned(-32603, format!("{error}"), None::<()>)))
}

impl RuntimeCalls {
    fn checkpoint(&self, hash: &H256) -> Result<Recovery, RpcError> {
        let Some(header) = self.client.header(*hash).map_err(checkpoint_error)? else {
            return Err(checkpoint_error("unknown recovery checkpoint header"));
        };
        let number = header.number;
        let info = self.client.info();
        if number > info.finalized_number
            || self.client.hash(number).map_err(checkpoint_error)? != Some(*hash)
        {
            return Err(checkpoint_error(
                "recovery checkpoint is outside the finalized canonical chain",
            ));
        }
        let proofs = sc_client_api::BlockBackend::justifications(&*self.client, *hash)
            .map_err(checkpoint_error)?;
        let Some(proof) =
            proofs.and_then(|all| all.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID))
        else {
            return Err(checkpoint_error(
                "select a finalized block with a retained GRANDPA justification",
            ));
        };
        let Some(bytes) =
            self.store.get_aux(record::GRANDPA_AUTHORITY_SET).map_err(checkpoint_error)?
        else {
            return Err(checkpoint_error(shukuzo_store::StoreError::MissingRecord));
        };
        let record = record::Record::read(&bytes).map_err(checkpoint_error)?;
        let (id, voters) = match record.authority_set_changes.iter().find(|(_, end)| *end >= number)
        {
            Some(&(id, _)) if id != record.set_id => {
                let voters = self.historical_voters(hash).map_err(|error| {
                    checkpoint_error(format!(
                        "archive state at #{number} is required for GRANDPA set {id}: {error}"
                    ))
                })?;
                (id, voters)
            }
            _ => (record.set_id, record.current_authorities),
        };
        finality::verify_recovery(&header, id, &voters, &proof).map_err(checkpoint_error)?;
        Ok(Recovery {
            chain_spec_id: String::from(self.store.chain().id()),
            genesis_hash: info.genesis_hash,
            grandpa_warp_sync_checkpoint: Checkpoint {
                finalized_block_header: Hex(header.encode()),
                grandpa_authority_set: Hex((id, voters).encode()),
                finalized_justification: Hex(proof),
            },
        })
    }

    fn historical_voters(
        &self,
        hash: &H256,
    ) -> Result<sp_consensus_grandpa::AuthorityList, Box<sp_api::ApiError>> {
        let api = self.client.runtime_api();
        if api.has_api_with::<dyn PqGrandpaConsensusApi<Block>, _>(*hash, |version| {
            version >= crate::service::keystore::ROSTER_VERSION
        })? {
            return Ok(api.pq_grandpa_authorities(*hash)?);
        }
        let legacy = api.grandpa_authorities(*hash)?;
        Ok(legacy
            .into_iter()
            .map(|(id, weight)| (sp_consensus_grandpa::AuthorityId::from(id), weight))
            .collect())
    }

    async fn archive_call(
        &self,
        mut ext: Extensions,
        named: ArchiveCallParams,
    ) -> Result<ArchiveCallResult, RpcError> {
        let ArchiveCallParams { hash, function, call_parameters } = named;
        let input = if call_parameters.is_empty() {
            sp_core::Bytes(Vec::new())
        } else {
            let Ok(decoded) = array_bytes::hex2bytes(&call_parameters) else {
                return Err(RpcError::Refuse(Box::new(ErrorObjectOwned::from(
                    archive::error::Error::InvalidParam(call_parameters),
                ))));
            };
            sp_core::Bytes(decoded)
        };
        let state = match self.capture(Some(&hash)) {
            Ok((_, state)) => state,
            Err(memo::Failure::Execution(error)) => {
                return Ok(ArchiveCallResult::Err(archive::MethodResult::err(format!("{error}"))));
            }
            Err(error) => return Err(RpcError::Call(error)),
        };
        if let Some(response) = ext.get::<answer::Response>() {
            let empty =
                ArchiveCallSuccess { success: true, value: Answered::Bytes(bytes::Bytes::new()) };
            let response = response.nested(answer::length(&empty)? - b"\"0x\"".len());
            let _ = ext.insert(response);
        }
        match self
            .respond(ext.get::<answer::Response>(), function, input, &hash, move || state)
            .await
        {
            Ok(value) => Ok(ArchiveCallResult::Ok(ArchiveCallSuccess { success: true, value })),
            Err(memo::Failure::Execution(error)) => {
                Ok(ArchiveCallResult::Err(archive::MethodResult::err(format!("{error}"))))
            }
            Err(error) => Err(RpcError::Call(error)),
        }
    }

    async fn execute(
        &self,
        ext: &Extensions,
        method: String,
        input: sp_core::Bytes,
        hash: Option<&H256>,
    ) -> Result<bytes::Bytes, memo::Failure> {
        let (block, state) = self.capture(hash)?;
        self.execute_bytes(
            ext.get::<answer::Response>().map(memo::Output::Scale),
            method,
            input,
            &block,
            move || state,
        )
        .await
    }

    /// `method` answered from `captured`, the state its request holds for all of its calls.
    async fn execute_at(
        &self,
        ext: &Extensions,
        method: String,
        input: sp_core::Bytes,
        captured: &Captured,
    ) -> Result<bytes::Bytes, memo::Failure> {
        let output = match ext.get::<Arc<concurrency::Subscription>>() {
            Some(subscription) => Some(memo::Output::Subscription(subscription)),
            None => ext.get::<answer::Response>().map(memo::Output::Scale),
        };
        self.execute_bytes(output, method, input, &captured.block, || Arc::clone(&captured.state))
            .await
    }

    /// The state of block `hash`, or of the best block, held for a request's several calls.
    fn captured(&self, hash: Option<&H256>) -> Result<Captured, memo::Failure> {
        let (block, state) = self.capture(hash)?;
        Ok(Captured { block, state: Arc::new(state) })
    }

    /// The state of block `hash`, or of the best block. The memo answers by block hash, so a
    /// block whose state a removal, a revert or a finality on another branch released refuses
    /// here as a fresh call does, its number resolved first as the SDK's call executor resolves
    /// it (`call_executor.rs` `call`).
    fn capture(&self, hash: Option<&H256>) -> Result<(H256, BlockTrie), memo::Failure> {
        let block = match hash {
            Some(hash) => *hash,
            None => self.client.info().best_hash,
        };
        match self.client.state_at(block) {
            Ok(state) => Ok((block, state)),
            Err(error) => {
                let refused = match self
                    .client
                    .expect_block_number_from_id(&sp_runtime::generic::BlockId::Hash(block))
                {
                    Ok(_) => error,
                    Err(unknown) => unknown,
                };
                Err(memo::Failure::Execution(Arc::new(refused)))
            }
        }
    }

    /// `method` at block `at` for a JSON answer: a code-only fact from the code `state` selects,
    /// any other call through the memo.
    async fn respond<State: Borrow<BlockTrie> + Send + 'static, F: FnOnce() -> State + Send>(
        &self,
        response: Option<&answer::Response>,
        method: String,
        input: sp_core::Bytes,
        at: &H256,
        state: F,
    ) -> Result<Answered, memo::Failure> {
        let Some(call) = shukuzo_store::runtime::Call::parse(&method, &input) else {
            return self
                .execute_bytes(response.map(memo::Output::Json), method, input, at, state)
                .await
                .map(Answered::Bytes);
        };
        let state = state();
        let fact = tokio::task::spawn_blocking(move || fact(state.borrow(), call))
            .await
            .map_err(|error| memo::Failure::Join(Arc::new(error)))?
            .map_err(|error| memo::Failure::Execution(Arc::from(error)))?;
        if let Some(response) = response {
            if !response.fits(fact.get().len()) {
                return Err(memo::Failure::Exceeded { maximum: response.maximum() });
            }
            response.connection().ready().await;
        }
        Ok(Answered::Fact(fact))
    }

    /// A kept answer leaves its request's state in place. The elected producer takes that
    /// state into the blocking execution only after it has its permits.
    async fn execute_bytes<
        State: Borrow<BlockTrie> + Send + 'static,
        F: FnOnce() -> State + Send,
    >(
        &self,
        response: Option<memo::Output<'_>>,
        method: String,
        input: sp_core::Bytes,
        at: &H256,
        state: F,
    ) -> Result<bytes::Bytes, memo::Failure> {
        let block = *at;
        self.memo
            .answer(memo::Key { block, method, arguments: input.0 }, response, || {
                let state = state();
                let client = Arc::clone(&self.client);
                let executor = self.store.chain().executor().clone();
                move |key: &memo::Key| answer(&client, &executor, state.borrow(), key)
            })
            .await
    }

    /// The SDK's `FullState::metadata` (`substrate/client/rpc/src/state/state_full.rs:315-323`) at
    /// `hash`, or the best block: the store's serialized result for the code it selects at that
    /// state, as the SDK's call executor selects it. A state without `:code` answers the SDK's
    /// error; every other fault of the store is the call's error.
    fn metadata(&self, hash: Option<&H256>) -> Result<Arc<RawValue>, RpcError> {
        let block = match hash {
            Some(hash) => *hash,
            None => self.client.info().best_hash,
        };
        let state = self.client.state_at(block).map_err(client_error)?;
        state
            .execution_code(CallContext::Offchain)
            .and_then(|selection| selection.code().serialized_metadata())
            .map_err(|fault| client_error(code_error(fault)))
    }
}

/// The SDK's error for a code the store refused: its runtime-code and version errors
/// (`backend.rs:426-433`, `code_provider.rs:153-163`), any other fault as the store's.
pub(crate) fn code_error(fault: shukuzo_store::StoreError) -> sp_blockchain::Error {
    if matches!(fault, shukuzo_store::StoreError::MissingCodeEntry { block: _ }) {
        sp_blockchain::Error::RuntimeCode("`:code` hash not found")
    } else if let shukuzo_store::StoreError::CallRuntime(error) = fault {
        sp_blockchain::Error::VersionInvalid(format!("{error}"))
    } else if let shukuzo_store::StoreError::Unpreparable(code) = fault {
        sp_blockchain::Error::VersionInvalid(format!(
            "{}",
            shukuzo_executor::Failure::Unpreparable(code).sdk()
        ))
    } else {
        sp_blockchain::Error::from(fault)
    }
}

#[derive(Deserialize)]
struct CallParams {
    name: String,
    bytes: sp_core::Bytes,
    hash: Option<H256>,
}

/// The code-only fact `call` of the code the store selects over `state`, which that code keeps.
fn fact(
    state: &BlockTrie,
    call: shukuzo_store::runtime::Call,
) -> Result<Arc<RawValue>, Box<sp_blockchain::Error>> {
    let selection =
        state.execution_code(CallContext::Offchain).map_err(|fault| Box::new(code_error(fault)))?;
    selection.code().serialized_call(call).map_err(|error| Box::new(code_error(error)))
}

/// `key`'s call executed over `state` with the code the store selects there.
fn answer(
    client: &Client,
    executor: &Executor,
    state: &BlockTrie,
    key: &memo::Key,
) -> Result<bytes::Bytes, Box<sp_blockchain::Error>> {
    let selection =
        state.execution_code(CallContext::Offchain).map_err(|fault| Box::new(code_error(fault)))?;
    call_at(
        client,
        executor,
        state,
        &selection,
        &(&key.method, &key.arguments),
        &mut OverlayedChanges::default(),
    )
    .map(|bytes| bytes::Bytes::from(bytes.into_boxed_slice()))
}

/// A call over `state`, the block's `selection` was made at, as the SDK's call executor executes
/// it (`substrate/client/service/src/client/call_executor.rs:95-128`) with the code `selection`
/// holds in place of its code provider's, which the store selects as that provider does.
fn call_at(
    client: &Client,
    executor: &Executor,
    state: &BlockTrie,
    selection: &Selection,
    call: &(&str, &[u8]),
    changes: &mut OverlayedChanges<BlakeTwo256>,
) -> Result<Vec<u8>, Box<sp_blockchain::Error>> {
    let &(method, input) = call;
    let (number, block) = selection.at();
    let code = selection.code();
    // reason: an offchain call runs with the executor's own heap; only an onchain one reads
    // `:heappages`.
    let runtime_code = RuntimeCode {
        code_fetcher: &WrappedRuntimeCode(Cow::Borrowed(code.blob())),
        hash: Vec::from(code.hash()),
        heap_pages: None,
    };
    let mut extensions = client.execution_extensions().extensions(block, number);
    StateMachine::new(
        state,
        changes,
        executor,
        method,
        input,
        &mut extensions,
        &runtime_code,
        CallContext::Offchain,
    )
    .set_parent_hash(block)
    .execute()
    .map_err(|error| Box::new(sp_blockchain::Error::from(error)))
}

/// The SDK's metadata, runtime-version and runtime-call parameters and errors.
fn state_metadata_module(context: RuntimeCalls) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_blocking_method("state_getMetadata", |params, calls, _| {
        let hash = parameters(&params, |sequence| {
            Ok(HashParams { hash: sequence.optional_next().map_err(Box::new)? })
        })?
        .hash;
        calls.metadata(hash.as_ref())
    })?;
    let _ = module.register_async_method("state_call", async |params, calls, ext| {
        let named = parameters(&params, |sequence| {
            Ok(CallParams {
                name: sequence.next().map_err(Box::new)?,
                bytes: sequence.next().map_err(Box::new)?,
                hash: sequence.optional_next().map_err(Box::new)?,
            })
        })?;
        let (block, state) = calls.capture(named.hash.as_ref()).map_err(RpcError::Call)?;
        calls
            .respond(ext.get::<answer::Response>(), named.name, named.bytes, &block, move || state)
            .await
            .map_err(RpcError::Call)
    })?;
    Ok(module.remove_context())
}

/// The SDK's `Error::Client` over `error` as the runtime API's call reports it
/// (`substrate/primitives/blockchain/src/error.rs:194-202`).
fn client_error(error: sp_blockchain::Error) -> RpcError {
    state_error(Error::Client(Box::new(sp_api::ApiError::from(error))))
}

/// A state method's `error`, answered as the SDK's state API renders it.
fn state_error(error: Error) -> RpcError {
    RpcError::State(Box::new(error))
}

/// `state_queryStorage` and `state_queryStorageAt` over the client's states.
struct QueryStorage {
    client: Arc<Client>,
    store: Arc<Store>,
}

#[derive(Deserialize)]
struct QueryStorageParams {
    keys: Vec<StorageKey>,
    block: H256,
    hash: Option<H256>,
}

#[derive(Deserialize)]
struct QueryStorageAtParams {
    keys: Vec<StorageKey>,
    at: Option<H256>,
}

/// `StateApi::query_storage` and `StateApi::query_storage_at`
/// (`substrate/client/rpc-api/src/state/mod.rs:98-114`), answered asynchronously: the SDK's
/// blocking registration runs to its end whatever happens to the call. `state_queryStorageAt` is
/// the SDK's `FullState::query_storage_at` (`substrate/client/rpc/src/state/state_full.rs:350-357`),
/// a safe method (`substrate/client/rpc/src/state/mod.rs:293-299`): `query_storage` from `at`, or
/// the best block, to itself, which reads every key from one state.
fn query_storage_module(context: QueryStorage) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_async_method("state_queryStorage", async |params, storage, ext| {
        let named = parameters(&params, |sequence| {
            Ok(QueryStorageParams {
                keys: sequence.next().map_err(Box::new)?,
                block: sequence.next().map_err(Box::new)?,
                hash: sequence.optional_next().map_err(Box::new)?,
            })
        })?;
        sc_rpc_api::check_if_safe(&ext).map_err(|error| state_error(Error::from(error)))?;
        storage.changes(&ext, named.keys, named.block, named.hash).await
    })?;
    let _ =
        module.register_async_method("state_queryStorageAt", async |params, storage, ext| {
            let named = parameters(&params, |sequence| {
                Ok(QueryStorageAtParams {
                    keys: sequence.next().map_err(Box::new)?,
                    at: sequence.optional_next().map_err(Box::new)?,
                })
            })?;
            let at = match named.at {
                Some(at) => at,
                None => storage.client.info().best_hash,
            };
            storage.changes(&ext, named.keys, at, Some(at)).await
        })?;
    Ok(module.remove_context())
}

impl QueryStorage {
    /// `query_storage` on a blocking worker. The serving connection owns this call's future:
    /// its close or the server's stop drops the future and with it `alive`, whose closing stops
    /// the worker.
    #[expect(
        clippy::large_types_passed_by_value,
        reason = "the blocking worker owns both hashes for its whole run, so a borrow could not move into it"
    )]
    async fn changes(
        &self,
        ext: &Extensions,
        keys: Vec<StorageKey>,
        from: H256,
        to: Option<H256>,
    ) -> Result<Vec<StorageChangeSet<H256>>, RpcError> {
        let client = Arc::clone(&self.client);
        let store = Arc::clone(&self.store);
        let (stopped, alive) = oneshot::channel::<()>();
        let permits = ext.get::<concurrency::Permits>().cloned();
        let changes = crate::blocking::run(move || {
            let _permits_guard = permits;
            query_storage(&client, &store, &stopped, &from, to.as_ref(), &keys)
        })
        .await;
        drop(alive);
        changes.map_err(|error| state_error(Error::Client(Box::new(error))))?
    }
}

/// The SDK's `FullState::query_storage` (`substrate/client/rpc/src/state/state_full.rs:91-168`):
/// the header walk from `to`, or the best block, back to `from`, then each block's value of every
/// key, a block's changes being the keys whose value differs from the previous block's, the first
/// block reporting every key. State availability is checked in block order before each key's
/// bounded transition stream is consumed; byte-equal writes are dropped immediately. Unknown
/// transition knowledge uses the SDK value walk. Cancellation discards the pending answer.
fn query_storage(
    client: &Client,
    store: &Store,
    stopped: &oneshot::Sender<()>,
    from: &H256,
    to: Option<&H256>,
    keys: &[StorageKey],
) -> Result<Vec<StorageChangeSet<H256>>, RpcError> {
    let Some(Walk { from: from_meta, to: to_meta, hashes }) =
        block_walk(client, stopped, from, to)?
    else {
        return Ok(Vec::new());
    };
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let Some(Endpoints { first, last: last_state }) = endpoint_states(store, stopped, &hashes)?
    else {
        return Ok(Vec::new());
    };
    let last_state = match &last_state {
        Some(state) => state,
        None => &first,
    };
    let mut changes = BTreeMap::<u32, StorageChangeSet<H256>>::new();
    let mut seen = HashSet::with_hasher(*store.hasher());
    for key in keys {
        if cancelled(stopped) {
            return Ok(Vec::new());
        }
        if !seen.insert(key) {
            continue;
        }
        let mut previous = first.storage(&key.0).map_err(store_state_error)?.map(StorageData);
        record_change(&mut changes, from_meta.number, from, key, previous.clone());
        if from_meta.number == to_meta.number {
            continue;
        }
        let versions = match last_state
            .storage_changes(None, &key.0, from_meta.number + 1..=to_meta.number, || {
                cancelled(stopped)
            })
            .map_err(store_state_error)?
        {
            ControlFlow::Break(_) => {
                return query_storage_values(store, stopped, &hashes, keys);
            }
            ControlFlow::Continue(None) => return Ok(Vec::new()),
            ControlFlow::Continue(Some(versions)) => versions,
        };
        for version in versions {
            let (number, value) = version.map_err(store_state_error)?;
            if cancelled(stopped) {
                return Ok(Vec::new());
            }
            if value.as_deref() != previous.as_ref().map(|data| data.0.as_slice()) {
                let value = value.as_ref().map(|bytes| StorageData(bytes.clone()));
                let offset = usize::try_from(number - from_meta.number)
                    .expect("a block offset of the walk fits in usize");
                let block = *hashes.get(offset).expect("a version lies inside the walked blocks");
                record_change(&mut changes, number, &block, key, value.clone());
                previous = value;
            }
        }
    }
    if cancelled(stopped) {
        return Ok(Vec::new());
    }
    Ok(changes.into_values().collect())
}

/// The metadata of the two ends of a walk and the hashes of the blocks between them.
struct Walk {
    from: CachedHeaderMetadata<Block>,
    to: CachedHeaderMetadata<Block>,
    hashes: Vec<H256>,
}

/// The metadata of `from` and `to`, or the best block, and the hashes of the blocks between them,
/// oldest first; `None` once `stopped` closes.
fn block_walk(
    client: &Client,
    stopped: &oneshot::Sender<()>,
    from: &H256,
    to: Option<&H256>,
) -> Result<Option<Walk>, RpcError> {
    let to = match to {
        Some(to) => *to,
        None => client.info().best_hash,
    };
    let from_meta =
        client.header_metadata(*from).map_err(|error| invalid_block(from, &to, &error))?;
    let to_meta = client.header_metadata(to).map_err(|error| invalid_block(from, &to, &error))?;
    if from_meta.number > to_meta.number {
        return Err(invalid_block_range(
            &from_meta,
            &to_meta,
            String::from("from number > to number"),
        ));
    }
    let mut hashes = vec![to_meta.hash];
    let mut last = to_meta.clone();
    // Bound: each parent lowers the height by one until the start height or cancellation.
    while last.number > from_meta.number {
        if cancelled(stopped) {
            return Ok(None);
        }
        let header = client
            .header_metadata(last.parent)
            .map_err(|error| invalid_block_range(&last, &to_meta, format!("{error}")))?;
        hashes.push(header.hash);
        last = header;
    }
    if last.hash != from_meta.hash {
        return Err(invalid_block_range(
            &from_meta,
            &to_meta,
            String::from("from and to are on different forks"),
        ));
    }
    hashes.reverse();
    Ok(Some(Walk { from: from_meta, to: to_meta, hashes }))
}

/// The states of the first and, when there is more than one block, the last block of a walk.
struct Endpoints {
    first: BlockTrie,
    last: Option<BlockTrie>,
}

/// The state of the first of `hashes` and, when there is more than one, of the last; `None` once
/// `stopped` closes. Every block's state is opened in walk order, as the SDK's `query_storage`
/// opens each, so the first unavailable state is the one refused; only the two ends are kept.
fn endpoint_states(
    store: &Store,
    stopped: &oneshot::Sender<()>,
    hashes: &[H256],
) -> Result<Option<Endpoints>, RpcError> {
    // reason: the walk's consecutive closed blocks share one header reader, dropped with the call.
    let mut headers = store.headers();
    let mut first = None;
    let mut last_state = None;
    for &hash in hashes {
        if cancelled(stopped) {
            return Ok(None);
        }
        let state =
            headers.state(&hash).map_err(|error| store_error(sp_blockchain::Error::from(error)))?;
        if first.is_none() {
            first = Some(state);
        } else {
            last_state = Some(state);
        }
    }
    // reason: a validated inclusive header walk contains its first block.
    let first = first.expect("the header walk is nonempty");
    Ok(Some(Endpoints { first, last: last_state }))
}

/// Notes in `changes`, under the block `number`, that `key` holds `value` there.
fn record_change(
    changes: &mut BTreeMap<u32, StorageChangeSet<H256>>,
    number: u32,
    block: &H256,
    key: &StorageKey,
    value: Option<StorageData>,
) {
    changes
        .entry(number)
        .or_insert(StorageChangeSet { block: *block, changes: Vec::new() })
        .changes
        .push((key.clone(), value));
}

/// Whether the call's future was dropped and its worker must stop.
fn cancelled(stopped: &oneshot::Sender<()>) -> bool {
    stopped.is_closed()
}

/// The SDK's `Error::Client` over `error` as the store reports it.
fn store_error(error: sp_blockchain::Error) -> RpcError {
    state_error(Error::Client(Box::new(error)))
}

/// The SDK's `Error::Client` over a state read's `error`.
fn store_state_error(error: shukuzo_store::StoreError) -> RpcError {
    store_error(sp_blockchain::Error::from_state(Box::new(error)))
}

/// The SDK's `Error::InvalidBlockRange` for a header of `from` or `to` that `error` refuses.
fn invalid_block(from: &H256, to: &H256, error: &sp_blockchain::Error) -> RpcError {
    state_error(Error::InvalidBlockRange {
        from: format!("{from:?}"),
        to: format!("{:?}", Some(to)),
        details: format!("{error}"),
    })
}

/// The SDK value walk when authenticated transition sources do not cover the range.
fn query_storage_values(
    store: &Store,
    stopped: &oneshot::Sender<()>,
    hashes: &[H256],
    keys: &[StorageKey],
) -> Result<Vec<StorageChangeSet<H256>>, RpcError> {
    let mut changes = Vec::new();
    let mut last_values = HashMap::with_hasher(*store.hasher());
    let mut headers = store.headers();
    for &hash in hashes {
        let state =
            headers.state(&hash).map_err(|error| store_error(sp_blockchain::Error::from(error)))?;
        let mut block_changes = StorageChangeSet { block: hash, changes: Vec::new() };
        for key in keys {
            if cancelled(stopped) {
                return Ok(Vec::new());
            }
            let data = state.storage(&key.0).map_err(store_state_error)?.map(StorageData);
            let changed = match last_values.get(key) {
                Some(previous) => data != *previous,
                None => true,
            };
            if changed {
                block_changes.changes.push((key.clone(), data.clone()));
            }
            let _ = last_values.insert(key.clone(), data);
        }
        if !block_changes.changes.is_empty() {
            changes.push(block_changes);
        }
    }
    if cancelled(stopped) {
        return Ok(Vec::new());
    }
    Ok(changes)
}

/// The SDK's `invalid_block_range` (`state_full.rs:637-645`).
fn invalid_block_range(
    from: &CachedHeaderMetadata<Block>,
    to: &CachedHeaderMetadata<Block>,
    details: String,
) -> RpcError {
    state_error(Error::InvalidBlockRange { from: block_label(from), to: block_label(to), details })
}

/// A block's number and hash, as the SDK writes them in a range error.
fn block_label(header: &CachedHeaderMetadata<Block>) -> String {
    format!("{} ({:?})", header.number, header.hash)
}

/// `archive_v1_storageDiff` over the client's two endpoint states, each taken once before any
/// key is compared.
struct StorageDiff {
    client: Arc<Client>,
    executor: SpawnTaskHandle,
}

#[derive(Deserialize)]
struct StorageDiffParams {
    hash: H256,
    items: Vec<ArchiveStorageDiffItem>,
    #[serde(alias = "previousHash")]
    previous_hash: Option<H256>,
}

/// The SDK's `archive_v1_storageDiff` declaration
/// (`substrate/client/rpc-spec-v2/src/archive/api.rs:115-132`).
fn storage_diff_module(context: StorageDiff) -> Result<RpcModule<()>, RegisterMethodError> {
    let mut module = RpcModule::new(context);
    let _ = module.register_subscription_raw(
        "archive_v1_storageDiff",
        "archive_v1_storageDiffEvent",
        "archive_v1_storageDiff_stopStorageDiff",
        |params, pending, diff, ext| {
            let parsed = parameters(&params, |sequence| {
                Ok(StorageDiffParams {
                    hash: sequence.next().map_err(Box::new)?,
                    items: sequence.next().map_err(Box::new)?,
                    previous_hash: sequence.optional_next().map_err(Box::new)?,
                })
            });
            match parsed {
                Ok(named) => diff.subscribe(pending, ext, named),
                // reason: the refusal is sent from a task of its own, as jsonrpsee's subscription
                // registration sends it, since this registration answers synchronously.
                Err(error) => drop(tokio::spawn(pending.reject(*error))),
            }
            SubscriptionCloseResponse::None
        },
    )?;
    Ok(module.remove_context())
}

impl StorageDiff {
    fn subscribe(
        &self,
        subscription_sink: PendingSubscriptionSink,
        ext: &Extensions,
        named: StorageDiffParams,
    ) {
        let StorageDiffParams { hash, items, previous_hash } = named;
        let client = Arc::clone(&self.client);
        let admission = ext
            .get::<concurrency::Connection>()
            .cloned()
            .map(concurrency::Connection::subscription);
        let diff = async move {
            let Ok(sink) = subscription_sink.accept().await.map(Subscription::from) else { return };
            let previous_hash = match previous_hash {
                Some(previous_hash) => previous_hash,
                None => {
                    let header = {
                        let _guard = match &admission {
                            Some(admission) => Some(admission.admit().await),
                            None => None,
                        };
                        client.header(hash)
                    };
                    match header {
                        Ok(Some(header)) => header.parent_hash,
                        Ok(None) | Err(_) => {
                            let message = format!("Block header is not present: {hash}");
                            #[expect(
                                clippy::let_underscore_must_use,
                                reason = "a closed subscription receives no event, as the SDK's sends none"
                            )]
                            let _: Result<(), DisconnectError> =
                                sink.send(&ArchiveStorageDiffEvent::err(message)).await;
                            return;
                        }
                    }
                }
            };
            let (tx, rx) = mpsc::channel(STORAGE_QUERY_BUF);
            let worker = crate::blocking::run(move || {
                storage_diff(&client, &hash, &previous_hash, items, &tx, admission);
            });
            let forward = storage_diff_forward(sink, rx);
            let (joined, ()) = futures::future::join(worker, forward).await;
            #[expect(
                clippy::let_underscore_must_use,
                reason = "only runtime shutdown fails the join, and the subscription is gone with it"
            )]
            let _: Result<(), tokio::task::JoinError> = joined;
        };
        self.executor.spawn("substrate-rpc-subscription", Some("rpc"), diff.boxed());
    }
}

/// Forwards the worker's events until the subscription or the worker ends; returning drops `rx`,
/// whose closing stops the worker.
async fn storage_diff_forward(sink: Subscription, mut rx: mpsc::Receiver<ArchiveStorageDiffEvent>) {
    // Bound: forward one event at a time until the worker or subscription closes.
    loop {
        tokio::select! {
            () = sink.closed() => return,
            event = rx.recv() => {
                let Some(event) = event else { return };
                if sink.send(&event).await.is_err() {
                    return;
                }
            }
        }
    }
}

/// The SDK's `STORAGE_QUERY_BUF` (`archive.rs:64`).
const STORAGE_QUERY_BUF: usize = 16;

/// The SDK's `ArchiveStorageDiff::handle_trie_queries` (`archive_storage.rs:202-347`) over the
/// states of `hash` and `previous_hash`, taken first, which return the SDK's error for an unknown
/// or pruned block. Each trie's keys are merged from both states' ordered iteration of only the
/// requested keys' prefixes, which the SDK merges from their whole tries and then filters, so the
/// keys and their order are the SDK's. The scan returns at its first key after `tx` closes, or at
/// its first failed send.
fn storage_diff(
    client: &Client,
    hash: &H256,
    previous_hash: &H256,
    items: Vec<ArchiveStorageDiffItem>,
    tx: &mpsc::Sender<ArchiveStorageDiffEvent>,
    admission: Option<concurrency::Subscription>,
) {
    let mut events = Events { tx, admission, permits: None };
    if !events.admit() {
        return;
    }
    let tries = match queries(items) {
        Ok(tries) => tries,
        Err(error) => {
            let _ = events.send(ArchiveStorageDiffEvent::err(format!("{error}")));
            return;
        }
    };
    let state = match client.state_at(*hash) {
        Ok(state) => state,
        Err(error) => {
            let _ = events.send(ArchiveStorageDiffEvent::err(format!("{error}")));
            return;
        }
    };
    let previous = match client.state_at(*previous_hash) {
        Ok(previous) => previous,
        Err(error) => {
            let _ = events.send(ArchiveStorageDiffEvent::err(format!("{error}")));
            return;
        }
    };
    let common = match common_ancestor(client, hash, previous_hash, &|| tx.is_closed()) {
        Ok(ControlFlow::Continue(common)) => common,
        Ok(ControlFlow::Break(())) => return,
        Err(error) => {
            let _ = events.send(ArchiveStorageDiffEvent::err(diff_message(&error)));
            return;
        }
    };
    let candidates = match common {
        Some(common) => match state.transition_keys(&previous, common, &|| tx.is_closed()) {
            Ok(ControlFlow::Continue(candidates)) => candidates,
            Ok(ControlFlow::Break(())) => return,
            Err(error) => {
                if !tx.is_closed() {
                    let _ = events.send(ArchiveStorageDiffEvent::err(format!("{error}")));
                }
                return;
            }
        },
        None => None,
    };
    for query in &tries {
        match trie_diff(&state, &previous, candidates.as_ref(), query, &mut events) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                if !tx.is_closed() {
                    let _ = events.send(ArchiveStorageDiffEvent::err(diff_message(&error)));
                }
                return;
            }
        }
    }
    if !tx.is_closed() {
        let _ = events.send(ArchiveStorageDiffEvent::StorageDiffDone);
    }
}

/// Where a diff's events go. Subscription permits are held while the worker computes, and not while
/// it waits for room in the channel.
struct Events<'diff> {
    tx: &'diff mpsc::Sender<ArchiveStorageDiffEvent>,
    admission: Option<concurrency::Subscription>,
    permits: Option<concurrency::Permits>,
}

impl Events<'_> {
    fn admit(&mut self) -> bool {
        let Some(admission) = &self.admission else { return !self.tx.is_closed() };
        let resumed = tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                work = admission.admit() => Some(work),
                () = self.tx.closed() => None,
            }
        });
        let Some(work) = resumed else { return false };
        self.permits = Some(work);
        true
    }

    /// Sends `event` and waits for the connection to resume; `false` once the call is stopped or
    /// the connection is gone.
    fn send(&mut self, event: ArchiveStorageDiffEvent) -> bool {
        drop(self.permits.take());
        if self.tx.blocking_send(event).is_err() || self.tx.is_closed() {
            return false;
        }
        self.admit()
    }
}

/// Whether `header` is on the canonical chain at its own height, cached in `known`.
fn canonical(
    client: &Client,
    header: &CachedHeaderMetadata<Block>,
    known: &mut Option<bool>,
) -> Result<bool, DiffError> {
    if let Some(known) = *known {
        return Ok(known);
    }
    let on_chain = client
        .hash(header.number)
        .map(|found| found == Some(header.hash))
        .map_err(|error| DiffError::State(Box::new(error)))?;
    *known = Some(on_chain);
    Ok(on_chain)
}

/// Finds the common parent through the client's public headers without keeping path history.
fn common_ancestor(
    client: &Client,
    hash: &H256,
    previous: &H256,
    cancelled: &dyn Fn() -> bool,
) -> Result<ControlFlow<(), Option<u32>>, DiffError> {
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    let mut current = match client.header_metadata(*hash) {
        Ok(header) => header,
        Err(sp_blockchain::Error::UnknownBlock(_)) => return Ok(ControlFlow::Continue(None)),
        Err(error) => return Err(DiffError::State(Box::new(error))),
    };
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    let mut earlier = match client.header_metadata(*previous) {
        Ok(header) => header,
        Err(sp_blockchain::Error::UnknownBlock(_)) => return Ok(ControlFlow::Continue(None)),
        Err(error) => return Err(DiffError::State(Box::new(error))),
    };
    let finalized = client.info().finalized_number;
    let (mut current_ok, mut earlier_ok) = (None, None);
    // Bound: lower one height per parent until a common ancestor, missing header or cancellation.
    while current.hash != earlier.hash {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        let (header, known) = if current.number.max(earlier.number) <= finalized {
            // reason: finality only grows, so two canonical headers at or below it share
            // the lower height directly; a displaced branch walks only itself until canonical.
            let current_canonical = canonical(client, &current, &mut current_ok)?;
            let earlier_canonical = canonical(client, &earlier, &mut earlier_ok)?;
            if current_canonical && earlier_canonical {
                return Ok(ControlFlow::Continue(Some(current.number.min(earlier.number))));
            }
            if !current_canonical && (earlier_canonical || current.number >= earlier.number) {
                (&mut current, &mut current_ok)
            } else {
                (&mut earlier, &mut earlier_ok)
            }
        } else if current.number >= earlier.number {
            (&mut current, &mut current_ok)
        } else {
            (&mut earlier, &mut earlier_ok)
        };
        *header = match client.header_metadata(header.parent) {
            Ok(parent) => parent,
            Err(sp_blockchain::Error::UnknownBlock(_)) => {
                return Ok(ControlFlow::Continue(None));
            }
            Err(error) => return Err(DiffError::State(Box::new(error))),
        };
        *known = None;
    }
    Ok(ControlFlow::Continue(Some(current.number)))
}

/// One trie's query: for each return type, its prefixes sorted, none a prefix of another.
struct Query {
    child: Option<ChildInfo>,
    /// The child trie key as the first item naming this trie spelled it, echoed in events.
    child_string: Option<String>,
    values: Vec<Vec<u8>>,
    hashes: Vec<Vec<u8>>,
}

/// Sorts `prefixes` and drops each one a kept prefix covers; sorted order puts a prefix
/// before every key it covers.
fn minimal<Prefix: AsRef<[u8]> + Ord>(mut prefixes: Vec<Prefix>) -> Vec<Prefix> {
    prefixes.sort_unstable();
    prefixes.dedup_by(|later, kept| later.as_ref().starts_with(kept.as_ref()));
    prefixes
}

/// Whether a prefix in `prefixes` covers `key`: only the greatest prefix not above `key` can.
fn covers(prefixes: &[Vec<u8>], key: &[u8]) -> bool {
    let index = prefixes.partition_point(|prefix| prefix.as_slice() <= key);
    index
        .checked_sub(1)
        .and_then(|at| prefixes.get(at))
        .is_some_and(|prefix| key.starts_with(prefix))
}

/// The SDK's `handle_trie_queries_inner` (`archive_storage.rs:202-288`) for one trie's `query`;
/// `false` once the call is stopped or a send fails.
fn trie_diff(
    state: &BlockTrie,
    previous: &BlockTrie,
    candidates: Option<&shukuzo_store::TransitionKeys<'_>>,
    query: &Query,
    events: &mut Events<'_>,
) -> Result<bool, DiffError> {
    let mut scan = Vec::with_capacity(query.values.len() + query.hashes.len());
    for prefix in &query.values {
        scan.push(prefix.as_slice());
    }
    for prefix in &query.hashes {
        scan.push(prefix.as_slice());
    }
    let mut diff = TrieDiff { state, previous, query, tx: events.tx, events };
    for prefix in minimal(scan) {
        let completed = match candidates {
            Some(candidates) => diff.walk_candidates(candidates, prefix)?,
            None => diff.merged(prefix)?,
        };
        if !completed {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Reasons a trie's diff stops with an error event.
#[derive(Debug)]
enum DiffError {
    /// The candidate keys of the transitions could not be read.
    Candidates(shukuzo_store::StoreError),
    /// A state read failed, rendered as the SDK renders it.
    State(Box<sp_blockchain::Error>),
}

/// The inner error's message as sent in a storage diff event.
fn diff_message(error: &DiffError) -> String {
    match error {
        DiffError::Candidates(source) => format!("{source}"),
        DiffError::State(source) => format!("{source}"),
    }
}

/// The error of a state read, as the SDK renders it.
fn failed(error: shukuzo_store::StoreError) -> DiffError {
    DiffError::State(Box::new(sp_blockchain::Error::from_state(Box::new(error))))
}

/// Which states may hold the key being diffed.
#[derive(Clone, Copy)]
enum Sides {
    /// Listed only in the target state by the merged scan.
    Current,
    /// Listed only in the previous state by the merged scan.
    Earlier,
    /// May exist in either state: a transition candidate or listed in both states.
    Both,
}

/// One trie's two states and the query that selects its keys.
struct TrieDiff<'diff, 'events> {
    state: &'diff BlockTrie,
    previous: &'diff BlockTrie,
    query: &'diff Query,
    /// The diff's channel, whose closing stops the scan.
    tx: &'diff mpsc::Sender<ArchiveStorageDiffEvent>,
    events: &'diff mut Events<'events>,
}

impl TrieDiff<'_, '_> {
    /// The keys `candidates` names under `prefix`; `false` once the channel closes or a send fails.
    fn walk_candidates(
        &mut self,
        candidates: &shukuzo_store::TransitionKeys<'_>,
        prefix: &[u8],
    ) -> Result<bool, DiffError> {
        let mut after = None;
        // Bound: each key advances `after` until the prefix ends or the receiver closes.
        loop {
            let next = candidates
                .next(self.query.child.as_ref(), prefix, after.as_deref(), &|| self.tx.is_closed())
                .map_err(DiffError::Candidates)?;
            let key = match next {
                ControlFlow::Break(()) => return Ok(false),
                ControlFlow::Continue(Some(key)) => key,
                ControlFlow::Continue(None) => return Ok(true),
            };
            if !self.emit(&key, Sides::Both)? {
                return Ok(false);
            }
            after = Some(key);
        }
    }

    /// Sends the change of `key`, reading only `sides`; `false` once the channel closes or a send
    /// fails.
    fn emit(&mut self, key: &[u8], sides: Sides) -> Result<bool, DiffError> {
        let (want_value, want_hash) =
            (covers(&self.query.values, key), covers(&self.query.hashes, key));
        if !want_value && !want_hash {
            return Ok(true);
        }
        let child = self.query.child.as_ref();
        if want_value {
            let ControlFlow::Continue(changed) =
                self.compare(sides, |trie| raw_value(trie, key, child))?
            else {
                return Ok(false);
            };
            let Some((operation, value)) = changed else { return Ok(true) };
            let result = StorageResultType::Value(sc_rpc_spec_v2::hex_string(&value));
            return Ok(self.send_result(key, operation, result)
                && (!want_hash
                    || self.send_result(
                        key,
                        operation,
                        StorageResultType::Hash(sc_rpc_spec_v2::hex_string(
                            &BlakeTwo256::hash(&value).as_ref(),
                        )),
                    )));
        }
        let ControlFlow::Continue(changed) =
            self.compare(sides, |trie| raw_hash(trie, key, child))?
        else {
            return Ok(false);
        };
        let Some((operation, hash)) = changed else { return Ok(true) };
        let result = StorageResultType::Hash(sc_rpc_spec_v2::hex_string(&hash.as_ref()));
        Ok(self.send_result(key, operation, result))
    }

    /// Compares one raw field across `sides`; `Break(())` on close, `Continue(None)` when
    /// unchanged, or the operation and value to send.
    fn compare<Value: PartialEq, F: Fn(&BlockTrie) -> Result<Option<Value>, DiffError>>(
        &self,
        sides: Sides,
        read: F,
    ) -> Result<ControlFlow<(), Option<(ArchiveStorageDiffOperationType, Value)>>, DiffError> {
        let (current, earlier) = match sides {
            Sides::Current => (read(self.state)?, None),
            Sides::Earlier => (None, read(self.previous)?),
            Sides::Both => {
                let current = read(self.state)?;
                if self.tx.is_closed() {
                    return Ok(ControlFlow::Break(()));
                }
                (current, read(self.previous)?)
            }
        };
        let changed = match (current, earlier) {
            (Some(value), None) => Some((ArchiveStorageDiffOperationType::Added, value)),
            (None, Some(earlier)) => Some((ArchiveStorageDiffOperationType::Deleted, earlier)),
            (Some(value), Some(earlier)) if value != earlier => {
                Some((ArchiveStorageDiffOperationType::Modified, value))
            }
            (Some(_), Some(_)) | (None, None) => None,
        };
        Ok(ControlFlow::Continue(changed))
    }

    fn send_result(
        &mut self,
        key: &[u8],
        operation: ArchiveStorageDiffOperationType,
        result: StorageResultType,
    ) -> bool {
        let event = ArchiveStorageDiffEvent::StorageDiff(ArchiveStorageDiffResult {
            key: sc_rpc_spec_v2::hex_string(&key),
            result,
            operation_type: operation,
            child_trie_key: self.query.child_string.clone(),
        });
        !self.tx.is_closed() && self.events.send(event)
    }

    /// The keys under `prefix` merged from both states; `false` once the channel closes or a send
    /// fails.
    fn merged(&mut self, prefix: &[u8]) -> Result<bool, DiffError> {
        let (mut current, mut earlier) = (
            keys(self.state, prefix, self.query.child.clone()).map_err(failed)?,
            keys(self.previous, prefix, self.query.child.clone()).map_err(failed)?,
        );
        let (mut current_key, mut earlier_key) = (
            current.next().transpose().map_err(failed)?,
            earlier.next().transpose().map_err(failed)?,
        );
        // Bound: consume at least one key until both iterators end or the receiver closes.
        loop {
            if self.tx.is_closed() {
                return Ok(false);
            }
            let (sides, key) = match (current_key.take(), earlier_key.take()) {
                (Some(added), Some(deleted)) if added < deleted => {
                    earlier_key = Some(deleted);
                    current_key = current.next().transpose().map_err(failed)?;
                    (Sides::Current, added)
                }
                (Some(added), Some(deleted)) if added > deleted => {
                    current_key = Some(added);
                    earlier_key = earlier.next().transpose().map_err(failed)?;
                    (Sides::Earlier, deleted)
                }
                (Some(key), Some(_)) => {
                    current_key = current.next().transpose().map_err(failed)?;
                    earlier_key = earlier.next().transpose().map_err(failed)?;
                    (Sides::Both, key)
                }
                (Some(added), None) => {
                    current_key = current.next().transpose().map_err(failed)?;
                    (Sides::Current, added)
                }
                (None, Some(deleted)) => {
                    earlier_key = earlier.next().transpose().map_err(failed)?;
                    (Sides::Earlier, deleted)
                }
                (None, None) => return Ok(true),
            };
            if !self.emit(&key, sides)? {
                return Ok(false);
            }
        }
    }
}

/// The keys of `state` under `prefix` in `child`, or the main trie, in key order.
fn keys(
    state: &BlockTrie,
    prefix: &[u8],
    child: Option<ChildInfo>,
) -> Result<
    impl Iterator<Item = Result<Vec<u8>, shukuzo_store::StoreError>>,
    shukuzo_store::StoreError,
> {
    let mut args = IterArgs::default();
    args.prefix = Some(prefix);
    args.child_info = child;
    state.keys(args)
}

/// The raw value of `key` at `state`, or `None` where the key holds none.
fn raw_value(
    state: &BlockTrie,
    key: &[u8],
    child: Option<&ChildInfo>,
) -> Result<Option<Vec<u8>>, DiffError> {
    let read = match child {
        Some(child) => state.child_storage(child, key),
        None => state.storage(key),
    };
    read.map_err(failed)
}

/// The raw hash of the value of `key` at `state`, or `None` where the key holds none.
fn raw_hash(
    state: &BlockTrie,
    key: &[u8],
    child: Option<&ChildInfo>,
) -> Result<Option<H256>, DiffError> {
    let read = match child {
        Some(child) => state.child_storage_hash(child, key),
        None => state.storage_hash(key),
    };
    read.map_err(failed)
}

/// The SDK's `parse_hex_param` (`archive_storage.rs:30-37`).
fn parse_hex_param(param: &str) -> Result<Vec<u8>, archive::error::Error> {
    if param.is_empty() {
        return Ok(Vec::new());
    }
    let Ok(bytes) = array_bytes::hex2bytes(param) else {
        return Err(archive::error::Error::InvalidParam(String::from(param)));
    };
    Ok(bytes)
}

/// Parses `items` in order into one canonical [`Query`] per trie: the main trie first, then child
/// tries in `ChildInfo` order. An empty request covers the main trie as values.
fn queries(items: Vec<ArchiveStorageDiffItem>) -> Result<Vec<Query>, archive::error::Error> {
    if items.is_empty() {
        return Ok(vec![Query {
            child: None,
            child_string: None,
            values: vec![Vec::new()],
            hashes: Vec::new(),
        }]);
    }
    let mut by_trie = BTreeMap::new();
    for item in items {
        let key = parse_hex_param(&item.key)?;
        let child = match item.child_trie_key.as_deref() {
            Some(raw) => Some(ChildInfo::new_default_from_vec(parse_hex_param(raw)?)),
            None => None,
        };
        let (_, values, hashes) =
            by_trie.entry(child).or_insert((item.child_trie_key, Vec::new(), Vec::new()));
        match item.return_type {
            ArchiveStorageDiffType::Value => values.push(key),
            ArchiveStorageDiffType::Hash => hashes.push(key),
        }
    }
    let mut ordered = Vec::with_capacity(by_trie.len());
    for (child, (child_string, values, hashes)) in by_trie {
        ordered.push(Query {
            child,
            child_string,
            values: minimal(values),
            hashes: minimal(hashes),
        });
    }
    Ok(ordered)
}

/// The SDK's `ArchiveStorageDiffItem<String>`
/// (`substrate/client/rpc-spec-v2/src/common/events.rs:178-190`), whose module is private; its name
/// is the one serde's errors print.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArchiveStorageDiffItem {
    key: String,
    return_type: ArchiveStorageDiffType,
    #[serde(default)]
    child_trie_key: Option<String>,
}

const _: () = assert!(
    size_of::<ArchiveStorageDiffItem>() == 2 * size_of::<String>() + size_of::<usize>(),
    "an item is its key, its child trie key in the niche of `Option`, and its return type padded to a word",
);

/// The SDK's `ArchiveStorageDiffType` (`events.rs:168-176`).
#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum ArchiveStorageDiffType {
    Value,
    Hash,
}

/// The SDK's `ArchiveStorageDiffEvent` (`events.rs:231-246`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(tag = "event")]
#[expect(
    clippy::enum_variant_names,
    reason = "the SDK's variant names, which its serde attributes turn into the wire's event names"
)]
enum ArchiveStorageDiffEvent {
    StorageDiff(ArchiveStorageDiffResult),
    StorageDiffError(ArchiveStorageMethodErr),
    StorageDiffDone,
}

impl ArchiveStorageDiffEvent {
    fn err(error: String) -> Self {
        Self::StorageDiffError(ArchiveStorageMethodErr { error })
    }
}

/// The SDK's `ArchiveStorageMethodErr` (`events.rs:159-165`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ArchiveStorageMethodErr {
    error: String,
}

/// The SDK's `ArchiveStorageDiffResult` (`events.rs:212-228`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ArchiveStorageDiffResult {
    key: String,
    #[serde(flatten)]
    result: StorageResultType,
    #[serde(rename = "type")]
    operation_type: ArchiveStorageDiffOperationType,
    #[serde(skip_serializing_if = "Option::is_none")]
    child_trie_key: Option<String>,
}

/// The SDK's `StorageResultType` (`events.rs:87-97`), without the closest-descendant merkle value
/// a storage diff never reports.
#[derive(PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum StorageResultType {
    Value(String),
    Hash(String),
}

/// The SDK's `ArchiveStorageDiffOperationType` (`events.rs:200-210`).
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
enum ArchiveStorageDiffOperationType {
    Added,
    Modified,
    Deleted,
}

#[cfg(test)]
mod tests;
