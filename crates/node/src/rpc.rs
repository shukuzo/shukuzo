//! Serving-process JSON-RPC surface assembled over the boundary socket.
//!
//! One concrete serving pipeline builds the SDK's `gen_rpc_module` over `RemoteClient`,
//! `RemoteBackend`, and `RemotePool`, replaces `state_queryStorage`/`state_queryStorageAt`,
//! `chain_getBlock`, `state_getMetadata`, `state_call`, `payment_*`, Subtensor's runtime API
//! methods, `archive_v1_*`, Ethereum/Frontier methods, and `system_health`, and forwards
//! node-owned service methods discovered from bootstrap over `ServiceCall`. Point reads (`point`)
//! and key enumerations (`keys`) are withdrawn from the module and dispatched directly by the
//! JSON-RPC server.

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
pub mod serving;
mod subscriptions;
mod subtensor;

use core::num::NonZero;
use core::ops::ControlFlow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use futures::FutureExt as _;
use jsonrpsee::core::server::MethodCallback;
use jsonrpsee::core::{BoxError, RegisterMethodError};
use jsonrpsee::types::{ErrorCode, ErrorObjectOwned, Params, ParamsSequence};
use jsonrpsee::{Extensions, PendingSubscriptionSink, RpcModule, SubscriptionCloseResponse};
use parity_scale_codec::Encode as _;
use sc_client_api::backend::TrieCacheContext;
use sc_client_api::{Backend as _, CallExecutor as _, ExecutorProvider as _, HeaderBackend as _};
use sc_rpc::utils::Subscription;
use sc_rpc_api::author::AuthorApiServer as _;
use sc_rpc_api::chain;
use sc_rpc_api::state::Error;
use sc_rpc_spec_v2::archive;
use sc_service::config::{Multiaddr, PrometheusConfig};
use sc_service::{ChainSpec, SpawnTaskHandle};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::{Budget, MemoryError};
use shukuzo_store::finality::{self, record};
use shukuzo_store::frame::FrameError;
use shukuzo_workers::shared_page::SharedPageReader;
use sp_api::{ApiExt as _, ProvideRuntimeApi as _};
use sp_blockchain::{CachedHeaderMetadata, HeaderMetadata as _};
use sp_consensus_grandpa::{GrandpaApi as _, PqGrandpaConsensusApi};
use sp_core::H256;
use sp_core::crypto::AccountId32;
use sp_core::storage::{StorageChangeSet, StorageData, StorageKey};
use sp_core::traits::CallContext;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, IterArgs, StorageIterator as _};
use sp_storage::ChildInfo;
use substrate_frame_rpc_system::SystemApiServer as _;
use substrate_prometheus_endpoint::Registry;
use tokio::sync::{mpsc, oneshot};

use crate::boundary::wire::{
    BodyRawRequest, ServiceCallReply, ServiceCallRequest, StorageChangesRequest,
    TransitionKeysRequest, WireError,
};
use crate::boundary::{BoundaryClient, BoundaryError};
use crate::rpc::remote::backend::{RemoteStorageIter, RemoteTrie};
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::remote::services::{RemotePool, RemoteSystem};

/// Even on one CPU, each server starts at least two workers.
const MIN_WORKERS: NonZero<usize> = NonZero::new(2).unwrap();

pub(crate) fn serving_width(cpus: NonZero<usize>) -> NonZero<usize> {
    cpus.max(MIN_WORKERS)
}

/// Reasons a JSON-RPC call of the serving surface fails. Each answers the client once, as the error
/// object that [`ErrorObjectOwned::from`] renders with the SDK's code and message.
#[derive(Debug)]
pub(crate) enum RpcError {
    /// Unwinds native answer construction so its worker releases the partial answer and serving
    /// permits before the caller writes the busy reply.
    AnswerTimeout,
    /// A boundary IPC to the node failed.
    Boundary(Box<BoundaryError>),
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

fn internal<E: core::fmt::Display>(source: E) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(ErrorCode::InternalError.code(), format!("{source}"), None::<()>)
}

impl From<RpcError> for ErrorObjectOwned {
    fn from(failure: RpcError) -> Self {
        match failure {
            RpcError::Boundary(source) => internal(source),
            RpcError::AnswerTimeout | RpcError::Busy => Self::from(ErrorCode::ServerIsBusy),
            RpcError::Call(source) => call_object(source),
            RpcError::Chain(source) => Self::from(source),
            RpcError::ChargeAnswer(source) => internal(shukuzo_store::StoreError::from(source)),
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
            RpcError::Measure(source) => internal(source),
            RpcError::NoSubscriptions => Self::from(ErrorCode::InternalError),
            RpcError::Payment(source) => Self::from(source),
            RpcError::RateLimited => Self::owned(-32999, "RPC rate limit exceeded", None::<()>),
            RpcError::Refuse(object) => *object,
            RpcError::State(source) => Self::from(*source),
            RpcError::Subtensor(source) => Self::from(source),
            RpcError::Task(source) => internal(source),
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
        memo::Failure::Join(source) => internal(source),
    }
}

impl From<MemoryError> for RpcError {
    fn from(source: MemoryError) -> Self {
        Self::ChargeAnswer(source)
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

/// The JSON-RPC listeners and Prometheus endpoint retained by the node and passed to the serving child.
pub struct Serving {
    rpc: server::Bound,
    prometheus: Option<(std::net::TcpListener, Registry)>,
}

/// Raw TCP listeners handed to the serving child alongside the node's Prometheus registry.
pub struct ChildListeners {
    /// Bound JSON-RPC TCP listeners.
    pub rpc: Vec<std::net::TcpListener>,
    /// Bound Prometheus TCP listener, when metrics are enabled.
    pub prometheus: Option<std::net::TcpListener>,
    /// Node Prometheus registry paired with the Prometheus listener.
    pub registry: Option<Registry>,
}

impl Serving {
    /// Bound JSON-RPC socket addresses, including assigned ephemeral ports.
    pub fn rpc_addresses(&self) -> &[core::net::SocketAddr] {
        self.rpc.addresses()
    }

    /// Consumes the bound listeners, yielding raw TCP listeners for the serving child and the
    /// Prometheus registry that stays inside the node.
    pub fn into_child_listeners(self) -> ChildListeners {
        let rpc = self.rpc.into_listeners();
        let (prometheus, registry) = match self.prometheus {
            Some((listener, registry)) => (Some(listener), Some(registry)),
            None => (None, None),
        };
        ChildListeners { rpc, prometheus, registry }
    }
}

impl Listeners {
    /// How many workers each server starts.
    pub const fn width(&self) -> NonZero<usize> {
        self.serving.rpc.width()
    }

    /// Bound JSON-RPC socket addresses, including assigned ephemeral ports.
    pub fn rpc_addresses(&self) -> &[core::net::SocketAddr] {
        self.serving.rpc.addresses()
    }

    /// The bound metrics address, including the assigned port when zero was requested.
    pub fn metrics_address(&self) -> std::io::Result<Option<core::net::SocketAddr>> {
        self.serving.prometheus.as_ref().map(|(listener, _)| listener.local_addr()).transpose()
    }

    /// Closes the P2P sockets as the network is built, so litep2p binds their addresses, and
    /// returns the retained client listeners together with the P2P CLI flag (if bound).
    pub fn release(self) -> (Serving, Option<&'static str>) {
        let Self { serving, p2p } = self;
        let flag = p2p.as_ref().map(|(flag, _)| *flag);
        drop(p2p);
        (serving, flag)
    }
}

/// Starts listening for JSON-RPC and Prometheus and reserves the P2P addresses before the store opens.
pub fn reserve(
    config: &sc_service::Configuration,
    run: &crate::cli::Run,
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
    Ok(Listeners { serving: Serving { rpc, prometheus }, p2p })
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

/// Complete serving-process JSON-RPC assembly: method table, direct entries, and per-process hasher.
pub struct RemoteRpc {
    module: RpcModule<()>,
    entries: server::Entries,
    hasher: shukuzo_store::SeedableRandomState,
}

impl RemoteRpc {
    pub(crate) const fn new(
        module: RpcModule<()>,
        entries: server::Entries,
        hasher: shukuzo_store::SeedableRandomState,
    ) -> Self {
        Self { module, entries, hasher }
    }

    /// Borrows the complete method table before `server::start_serving` strips entry-backed methods.
    pub const fn module(&self) -> &RpcModule<()> {
        &self.module
    }

    /// Consumes the assembled serving-process JSON-RPC module, direct entries, and hasher.
    pub(crate) fn into_parts(
        self,
    ) -> (RpcModule<()>, server::Entries, shukuzo_store::SeedableRandomState) {
        (self.module, self.entries, self.hasher)
    }
}

/// Inputs needed to assemble the serving-process JSON-RPC surface.
pub struct RemoteRpcParams<'registry, 'methods> {
    /// Serving-process remote client backed by `RemoteBackend` and `RemoteCallExecutor`.
    pub client: Arc<RemoteClient>,
    /// Serving-process transaction pool forwarding over the boundary.
    pub pool: Arc<RemotePool>,
    /// Serving-process system reader backed by the shared page and `system_syncState`.
    pub system: Arc<RemoteSystem>,
    /// Node-owned service method names received at bootstrap and forwarded over `ServiceCall`.
    pub service_methods: &'methods [&'static str],
    /// Concurrency semaphore bounding forwarded service calls on the control lane.
    pub control_permits: Arc<tokio::sync::Semaphore>,
    /// Task spawner for RPC subscriptions and background filter expiration.
    pub spawner: SpawnTaskHandle,
    /// Serving-pool concurrency semaphore shared with the HTTP/WS server.
    pub serving: Arc<tokio::sync::Semaphore>,
    /// Off-chain runtime-call concurrency semaphore.
    pub runtime_slots: Arc<tokio::sync::Semaphore>,
    /// Input memory budget shared by the server and Ethereum override/filter state.
    pub input: Arc<Budget>,
    /// Minimal chain specification carrying name, id, type, and properties.
    pub chain_spec: Box<dyn ChainSpec>,
    /// Client implementation name (`system_name` / `web3_clientVersion`).
    pub impl_name: String,
    /// Client implementation version (`system_version` / `web3_clientVersion`).
    pub impl_version: String,
    /// Persisted store pruning policy (determines `archive_v1_*` mounting via `cli::pruning::sdk`).
    pub pruning: shukuzo_store::pruning::Pruning,
    /// Whether `grandpa_genRecoveryWarpSyncCheckpoint` is enabled.
    pub warp_sync_checkpoint_rpc: bool,
    /// Per-connection subscription / filter quota (`--rpc-max-subscriptions-per-connection`).
    pub max_subs_per_conn: u32,
    /// Monotonic clock source for Ethereum log query and filter deadlines.
    pub clock: fn() -> Instant,
    /// Per-process seed obfuscating Ethereum filter identifiers.
    pub filter_seed: [u64; 2],
    /// Byte budget for retained runtime call memo answers.
    pub call_memo_bytes: usize,
    /// Memo table hash state.
    pub hasher: shukuzo_store::SeedableRandomState,
    /// Optional local serving-process Prometheus registry for RPC memo/transaction metrics.
    pub prometheus_registry: Option<&'registry Registry>,
}

/// Assembles the complete serving-process JSON-RPC module and native/point dispatch entries.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which `gen_rpc_module` returns"
)]
#[expect(
    clippy::too_many_lines,
    reason = "assembles the complete JSON-RPC surface from one flat parameter bundle"
)]
pub fn build(params: RemoteRpcParams<'_, '_>) -> Result<RemoteRpc, sc_service::Error> {
    let RemoteRpcParams {
        client,
        pool,
        system,
        service_methods,
        control_permits,
        spawner,
        serving,
        runtime_slots,
        input,
        chain_spec,
        impl_name,
        impl_version,
        pruning,
        warp_sync_checkpoint_rpc,
        max_subs_per_conn,
        clock,
        filter_seed,
        call_memo_bytes,
        hasher,
        prometheus_registry,
    } = params;

    let transaction_metrics = prometheus_registry
        .map(sc_rpc_spec_v2::transaction::TransactionMetrics::new)
        .transpose()?;
    let memo = Arc::new(memo::Memo::new(
        call_memo_bytes,
        Arc::clone(&serving),
        Arc::clone(&runtime_slots),
        hasher,
    ));
    if let Some(registry) = prometheus_registry {
        memo::occupancy(registry, &memo)?;
    }

    let (state_pruning, blocks_pruning) = crate::cli::pruning::sdk(&pruning);
    let state_pruning = Some(state_pruning);
    let backend = Arc::clone(client.backend());
    let chain_spec_id: Arc<str> = Arc::from(chain_spec.id());
    let keystore_ptr: sp_keystore::KeystorePtr =
        sc_service::KeystoreContainer::new(&sc_service::config::KeystoreConfig::InMemory)?
            .keystore();
    let (system_rpc_tx, _dropped_system_rx) =
        sc_utils::mpsc::tracing_unbounded("serving_system_rpc", 1);

    let mut module = replaced(
        sc_service::gen_rpc_module(
            spawner.clone(),
            Arc::clone(&client),
            Arc::clone(&pool),
            Arc::clone(&keystore_ptr),
            system_rpc_tx,
            impl_name.clone(),
            impl_version.clone(),
            chain_spec.as_ref(),
            &state_pruning,
            blocks_pruning,
            backend,
            &|_| Ok(RpcModule::new(())),
            transaction_metrics,
        )?,
        &client,
        spawner.clone(),
        Arc::clone(&memo),
        Arc::clone(&chain_spec_id),
        hasher,
    )?;

    let mut health = RpcModule::new(Arc::clone(&system));
    let _ = health
        .register_method("system_health", |_, service, _| {
            Ok::<sc_rpc::system::Health, ErrorObjectOwned>(service.health())
        })
        .map_err(application)?;
    replace(&mut module, answer::pool_exempt(health.remove_context(), &["system_health"]))
        .map_err(application)?;
    module = answer::pool_exempt(module, &["system_addLogFilter", "system_resetLogFilter"]);

    replace(
        &mut module,
        blocking_runtime_methods(
            Arc::clone(&client),
            Arc::clone(&pool),
            keystore_ptr,
            Arc::new(spawner.clone()),
            Arc::clone(&serving),
            Arc::clone(&runtime_slots),
        )
        .map_err(application)?,
    )
    .map_err(application)?;

    register_service_forwarders(
        &mut module,
        service_methods,
        client.backend().boundary(),
        &control_permits,
    )
    .map_err(application)?;

    let calls = RuntimeCalls { client: Arc::clone(&client), memo, chain_spec_id };
    if warp_sync_checkpoint_rpc {
        let recovery = calls.clone();
        let _ = module
            .register_blocking_method("grandpa_genRecoveryWarpSyncCheckpoint", move |args, _, _| {
                recovery.checkpoint(&args.one().map_err(Box::new)?)
            })
            .map_err(application)?;
    }

    module
        .merge(eth::submit::module(calls.clone(), Arc::clone(&pool)).map_err(application)?)
        .map_err(application)?;

    let internal_filters = eth::filters::Owner {
        maximum: usize::try_from(max_subs_per_conn).expect("subscription limit fits usize"),
        budget: Arc::clone(&input),
    };
    let subscriptions = eth::subscriptions::module(
        calls.clone(),
        Arc::clone(&pool),
        Arc::clone(&system),
        internal_filters.clone(),
        clock,
    )
    .map_err(application)?;
    replace(&mut module, subscriptions).map_err(application)?;

    let filters = eth::filters::module(
        calls.clone(),
        Arc::clone(&pool),
        Arc::new(spawner),
        internal_filters,
        clock,
        filter_seed,
    )
    .map_err(application)?;
    replace(&mut module, filters).map_err(application)?;

    let ethereum = eth::module(
        &Arc::new(eth::simulation::Simulation {
            calls,
            pool: Arc::clone(&pool),
            serving,
            input,
            shield: Arc::new(stc_shield::MemoryShieldKeystore::new()),
            timestamp: || {
                sp_timestamp::InherentDataProvider::from_system_time().timestamp().as_millis()
            },
        }),
        system,
        format!("{impl_name}/{impl_version}"),
        clock,
    )
    .map_err(application)?;
    replace(&mut module, ethereum).map_err(application)?;

    let native_subscriptions = subscriptions::module(Arc::clone(&client)).map_err(application)?;
    replace(&mut module, native_subscriptions).map_err(application)?;

    let mut entries = point::entries(Arc::clone(&client));
    entries.extend(keys::Keys::new(Arc::clone(&client)).entries());
    discovery(&mut module, entries.iter().map(|(name, _)| *name), Arc::clone(client.shared_page()))
        .map_err(application)?;
    Ok(RemoteRpc::new(module, entries, hasher))
}

struct ForwardError(Box<ErrorObjectOwned>);

impl ForwardError {
    fn rpc(error: RpcError) -> Self {
        Self(Box::new(ErrorObjectOwned::from(error)))
    }
}

impl From<ForwardError> for ErrorObjectOwned {
    fn from(error: ForwardError) -> Self {
        *error.0
    }
}

async fn forward_service_call(
    client: BoundaryClient,
    permits: Arc<tokio::sync::Semaphore>,
    request: ServiceCallRequest,
) -> Result<Box<RawValue>, ForwardError> {
    let permit = concurrency::owned_permit(&permits).await;
    let reply = crate::blocking::run(move || {
        let _permit_guard = permit;
        client.call(request)
    })
    .await
    .map_err(|error| ForwardError::rpc(RpcError::Task(error)))?
    .map_err(|error| ForwardError::rpc(RpcError::Boundary(Box::new(error))))?;
    match reply {
        ServiceCallReply::Result(raw) => {
            RawValue::from_string(raw).map_err(|error| ForwardError::rpc(RpcError::Encode(error)))
        }
        ServiceCallReply::Error { code, message, data } => {
            let data = data
                .map(RawValue::from_string)
                .transpose()
                .map_err(|error| ForwardError::rpc(RpcError::Encode(error)))?;
            Err(ForwardError(Box::new(ErrorObjectOwned::owned(code, message, data))))
        }
    }
}

pub(crate) fn register_service_forwarders(
    module: &mut RpcModule<()>,
    service_methods: &[&'static str],
    boundary: &BoundaryClient,
    control_permits: &Arc<tokio::sync::Semaphore>,
) -> Result<(), RegisterMethodError> {
    let mut forwarders = RpcModule::new(());
    for &name in service_methods {
        let client = boundary.clone();
        let permits = Arc::clone(control_permits);
        let _ = forwarders.register_async_method(name, move |params, _, ext| {
            let deny_unsafe = matches!(
                ext.get::<sc_rpc_api::DenyUnsafe>().copied().unwrap_or(sc_rpc_api::DenyUnsafe::Yes),
                sc_rpc_api::DenyUnsafe::Yes
            );
            let max_response = u32::try_from(
                ext.get::<answer::Response>()
                    .map(answer::Response::maximum)
                    .unwrap_or(crate::boundary::CALL_BYTES),
            )
            .unwrap_or(u32::MAX);
            let request = ServiceCallRequest {
                method: String::from(name),
                params: params.as_str().map(String::from),
                deny_unsafe,
                max_response,
            };
            forward_service_call(client.clone(), Arc::clone(&permits), request)
        })?;
    }
    replace(module, answer::pool_exempt(forwarders, service_methods))
}

/// `cause` as the SDK's application error.
pub(crate) fn application<Cause: core::error::Error + Send + Sync + 'static>(
    cause: Cause,
) -> sc_service::Error {
    sc_service::Error::Application(Box::new(cause))
}

/// `rpc_methods`, listing the module's methods and the server's `entries`.
fn discovery<Entries: Iterator<Item = &'static str>>(
    module: &mut RpcModule<()>,
    entries: Entries,
    shared_page: Arc<SharedPageReader>,
) -> Result<(), RegisterMethodError> {
    let mut names: Vec<_> = module.method_names().chain(entries).collect();
    names.push("rpc_methods");
    names.sort_unstable();
    names.dedup();
    let _ = module.register_method("rpc_methods", move |_, _, _| {
        let babe = shared_page.snapshot().is_babe();
        let methods: Vec<_> =
            names.iter().copied().filter(|name| *name != "babe_epochAuthorship" || babe).collect();
        serde_json::json!({"methods": methods})
    })?;
    Ok(())
}

/// Replaces SDK handlers with our memoized, streaming, and domain-specific implementations.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which `gen_rpc_module` returns"
)]
fn replaced(
    mut module: RpcModule<()>,
    client: &Arc<RemoteClient>,
    executor: SpawnTaskHandle,
    memo: Arc<memo::Memo>,
    chain_spec_id: Arc<str>,
    hasher: shukuzo_store::SeedableRandomState,
) -> Result<RpcModule<()>, sc_service::Error> {
    let bodies = BlockReads::new(Arc::clone(client));
    let calls = RuntimeCalls { client: Arc::clone(client), memo, chain_spec_id };
    let replacements = [
        query_storage_module(QueryStorage { client: Arc::clone(client), hasher })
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

fn take_pool_exempt(module: &mut RpcModule<()>) -> answer::PoolExempt {
    match module.extensions_mut().remove::<answer::PoolExempt>() {
        Some(pool_exempt) => pool_exempt,
        None => answer::PoolExempt::default(),
    }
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
    let mut pool_exempt = take_pool_exempt(&mut replacement);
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
struct RemoveExtrinsicParams {
    bytes_or_hash: Vec<sc_rpc_api::author::hash::ExtrinsicOrHash<H256>>,
}

struct BlockingRuntime {
    system: substrate_frame_rpc_system::System<RemotePool, RemoteClient, Block>,
    author: sc_rpc::author::Author<RemotePool, RemoteClient>,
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
        crate::blocking::run(move || {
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
/// caller's thread (`system_accountNextIndex`, `system_dryRun`, `author_removeExtrinsic`): the
/// runtime-calling methods are pool-exempt async methods that acquire an off-chain runtime slot
/// before a serving-pool permit and run on a blocking thread, while `author_removeExtrinsic` uses
/// normal pool admission on a blocking thread.
fn blocking_runtime_methods(
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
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
/// their encodings, which are slices of the body the node keeps as the network encodes it: no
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

/// The block methods answered from raw extrinsics over the boundary.
#[derive(Clone)]
pub(crate) struct BlockReads {
    client: Arc<RemoteClient>,
}

impl BlockReads {
    pub(crate) const fn new(client: Arc<RemoteClient>) -> Self {
        Self { client }
    }

    /// The block `hash` as the SDK client's `BlockBackend::block` reads it:
    /// short-circuits on a missing header or body without issuing wasted follow-up IPCs.
    pub(crate) fn read(&self, hash: &H256) -> Result<Option<SignedBlock>, RpcError> {
        let Some(header) = self.client.header(*hash).map_err(read_block)? else { return Ok(None) };
        let Some(extrinsics) = self.raw_extrinsics(hash)? else { return Ok(None) };
        let justifications = sc_client_api::BlockBackend::justifications(&*self.client, *hash)
            .map_err(read_block)?;
        Ok(Some(SignedBlock { block: KeptBlock { header, extrinsics }, justifications }))
    }

    fn raw_extrinsics(&self, hash: &H256) -> Result<Option<Vec<Hex<Vec<u8>>>>, RpcError> {
        let raw = self
            .client
            .backend()
            .boundary()
            .call(BodyRawRequest { block: *hash })
            .map_err(|error| read_block(error.into_blockchain_error()))?;
        Ok(raw.map(|extrinsics| extrinsics.into_iter().map(Hex).collect()))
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
    let _ = module.register_blocking_method("archive_v1_body", |params, bodies, _| {
        let hash = parameters(&params, |sequence| {
            Ok(ArchiveBodyParams { hash: sequence.next().map_err(Box::new)? })
        })?
        .hash;
        bodies.raw_extrinsics(&hash)
    })?;
    Ok(module.remove_context())
}

#[derive(Clone, Serialize)]
pub(crate) struct ArchiveCallSuccess {
    success: bool,
    value: Answered,
}

/// A `state_call` answer: SCALE bytes written as the `0x` hex string `sp_core::Bytes` serializes.
#[derive(Clone, Serialize)]
#[serde(untagged)]
pub(crate) enum Answered {
    Bytes(#[serde(serialize_with = "memo::serialize_hex")] bytes::Bytes),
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

/// Runtime call dispatch, memoization, and boundary read offloading over `RemoteClient`.
#[derive(Clone)]
pub(crate) struct RuntimeCalls {
    pub client: Arc<RemoteClient>,
    pub memo: Arc<memo::Memo>,
    pub chain_spec_id: Arc<str>,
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
    RpcError::Refuse(Box::new(internal(error)))
}

impl RuntimeCalls {
    /// Offloads a blocking boundary read onto Tokio's blocking pool so async workers never block.
    pub(crate) async fn read<
        T: Send + 'static,
        F: FnOnce(Self) -> Result<T, RpcError> + Send + 'static,
    >(
        &self,
        work: F,
    ) -> Result<T, RpcError> {
        let calls = self.clone();
        crate::blocking::run(move || work(calls)).await.map_err(RpcError::Task)?
    }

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
        let Some(bytes) = sc_client_api::AuxStore::get_aux(
            self.client.backend().as_ref(),
            record::GRANDPA_AUTHORITY_SET,
        )
        .map_err(checkpoint_error)?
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
            chain_spec_id: String::from(&*self.chain_spec_id),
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
        if let Some(response) = ext.get::<answer::Response>() {
            let empty =
                ArchiveCallSuccess { success: true, value: Answered::Bytes(bytes::Bytes::new()) };
            let response = response.nested(answer::length(&empty)? - b"\"0x\"".len());
            let _ = ext.insert(response);
        }
        match self.respond(ext.get::<answer::Response>(), function, input, &hash).await {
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
        let block = match hash {
            Some(hash) => *hash,
            None => self.client.info().best_hash,
        };
        self.execute_at(ext, method, input, &block).await
    }

    /// `method` answered at `block` with subscription or response admission.
    async fn execute_at(
        &self,
        ext: &Extensions,
        method: String,
        input: sp_core::Bytes,
        block: &H256,
    ) -> Result<bytes::Bytes, memo::Failure> {
        let output = match ext.get::<Arc<concurrency::Subscription>>() {
            Some(subscription) => memo::Output::Subscription(subscription),
            None => ext
                .get::<answer::Response>()
                .map(memo::Output::Scale)
                .unwrap_or(memo::Output::Direct),
        };
        self.execute_bytes(output, method, input, block).await
    }

    /// `method` at block `at` for a JSON answer through the memo.
    async fn respond(
        &self,
        response: Option<&answer::Response>,
        method: String,
        input: sp_core::Bytes,
        at: &H256,
    ) -> Result<Answered, memo::Failure> {
        let output = response.map(memo::Output::Json).unwrap_or(memo::Output::Direct);
        self.execute_bytes(output, method, input, at).await.map(Answered::Bytes)
    }

    /// Executes `method` at `at` through the bounded call memo; misses resolve state once inside
    /// the executor with zero preflight IPC, and hits verify the block has not been pruned or
    /// reverted since memoization.
    async fn execute_bytes(
        &self,
        response: memo::Output<'_>,
        method: String,
        input: sp_core::Bytes,
        at: &H256,
    ) -> Result<bytes::Bytes, memo::Failure> {
        let block = *at;
        let key = memo::Key { block, method, arguments: input.0 };
        let verify = async {
            if self.client.backend().is_state_live(&block) {
                return Ok(());
            }
            let client = Arc::clone(&self.client);
            crate::blocking::run(move || {
                client.executor().runtime_version(block).map(|_| ()).map_err(Box::new)
            })
            .await
            .map_err(|error| memo::Failure::Join(Arc::new(error)))?
            .map_err(|error| memo::Failure::Execution(Arc::from(error)))
        };
        self.memo
            .answer(key, response, verify, || {
                let client = Arc::clone(&self.client);
                move |entry: &memo::Key| {
                    client
                        .executor()
                        .call(entry.block, &entry.method, &entry.arguments, CallContext::Offchain)
                        .map(|bytes| bytes::Bytes::from(bytes.into_boxed_slice()))
                        .map_err(Box::new)
                }
            })
            .await
    }

    /// `state_getMetadata` at `hash`, or the best block, cached per `code_hash`.
    fn metadata(&self, hash: Option<&H256>) -> Result<Arc<RawValue>, RpcError> {
        let block = match hash {
            Some(hash) => *hash,
            None => self.client.info().best_hash,
        };
        self.client.executor().serialized_metadata(&block).map_err(|error| client_error(*error))
    }
}

#[derive(Deserialize)]
struct CallParams {
    name: String,
    bytes: sp_core::Bytes,
    hash: Option<H256>,
}

/// The SDK's metadata and runtime-call parameters and errors.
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
        let block = match named.hash {
            Some(hash) => hash,
            None => calls.client.info().best_hash,
        };
        calls
            .respond(ext.get::<answer::Response>(), named.name, named.bytes, &block)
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

/// `state_queryStorage` and `state_queryStorageAt` over `RemoteClient`.
struct QueryStorage {
    client: Arc<RemoteClient>,
    hasher: shukuzo_store::SeedableRandomState,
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

/// `StateApi::query_storage` and `StateApi::query_storage_at`, answered asynchronously on the
/// blocking pool with cancellation propagation.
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
        let hasher = self.hasher;
        let (stopped, alive) = oneshot::channel::<()>();
        let permits = ext.get::<concurrency::Permits>().cloned();
        let changes = crate::blocking::run(move || {
            let _permits_guard = permits;
            query_storage(&client, hasher, &stopped, &from, to.as_ref(), &keys)
        })
        .await;
        drop(alive);
        changes.map_err(|error| state_error(Error::Client(Box::new(error))))?
    }
}

/// `state_queryStorage` over the boundary: header walk from `to` back to `from`, `StateGet` at
/// `from`, and paged `StorageChanges` at `to` without per-block preflight `HaveState` IPCs.
/// Uncovered transition ranges fall back to the SDK value walk.
fn query_storage(
    client: &RemoteClient,
    hasher: shukuzo_store::SeedableRandomState,
    stopped: &oneshot::Sender<()>,
    from: &H256,
    to: Option<&H256>,
    keys: &[StorageKey],
) -> Result<Vec<StorageChangeSet<H256>>, RpcError> {
    let Some(walk) = block_walk(client, stopped, from, to)? else { return Ok(Vec::new()) };
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    if walk.hashes.len() == 1 {
        return query_storage_values(client, hasher, stopped, &walk.hashes, keys);
    }
    let mut changes = BTreeMap::<u32, StorageChangeSet<H256>>::new();
    let mut seen = HashSet::with_hasher(hasher);
    for key in keys {
        if stopped.is_closed() {
            return Ok(Vec::new());
        }
        if !seen.insert(key) {
            continue;
        }
        if !query_key_changes(client, stopped, &walk, from, key, &mut changes)? {
            return query_storage_values(client, hasher, stopped, &walk.hashes, keys);
        }
    }
    if stopped.is_closed() {
        return Ok(Vec::new());
    }
    Ok(changes.into_values().collect())
}

/// Fetches initial value at `from` and paged transitions for one key; returns `false` when the
/// node's transition history does not cover the range and the caller must fall back to value walk.
fn query_key_changes(
    client: &RemoteClient,
    stopped: &oneshot::Sender<()>,
    walk: &Walk,
    from: &H256,
    key: &StorageKey,
    changes: &mut BTreeMap<u32, StorageChangeSet<H256>>,
) -> Result<bool, RpcError> {
    let boundary = client.backend().boundary();
    let mut previous = client
        .backend()
        .storage_sync(from, None, &key.0)
        .map_err(|error| match error {
            remote::cache::FlightError::Boundary(inner) => boundary_state_error(&inner),
            remote::cache::FlightError::Aborted => store_error(error.into_blockchain_error()),
        })?
        .map(|bytes| StorageData(Vec::from(bytes.as_ref())));
    record_change(changes, walk.from.number, from, key, previous.clone());
    let mut cursor = None;
    // Bound: each `has_more` page strictly advances `cursor` within `from+1..=to`.
    loop {
        if stopped.is_closed() {
            return Ok(true);
        }
        let Some(reply) = boundary
            .call(StorageChangesRequest {
                child: None,
                key: key.0.clone(),
                after_number: walk.from.number,
                to: walk.to.hash,
                cursor,
            })
            .map_err(|error| boundary_state_error(&error))?
        else {
            return Ok(false);
        };
        let last_number = reply.entries.last().map(|(number, _)| *number);
        apply_storage_change_page(stopped, walk, key, reply.entries, &mut previous, changes);
        if !reply.has_more {
            return Ok(true);
        }
        match last_number {
            Some(next) if cursor.is_none_or(|previous_cursor| next > previous_cursor) => {
                cursor = Some(next);
            }
            _ => {
                return Err(store_error(
                    BoundaryError::Frame(FrameError::Malformed).into_blockchain_error(),
                ));
            }
        }
    }
}

fn apply_storage_change_page(
    stopped: &oneshot::Sender<()>,
    walk: &Walk,
    key: &StorageKey,
    entries: Vec<(u32, Option<Vec<u8>>)>,
    previous: &mut Option<StorageData>,
    changes: &mut BTreeMap<u32, StorageChangeSet<H256>>,
) {
    for (number, value) in entries {
        if stopped.is_closed() {
            return;
        }
        if value.as_deref() == previous.as_ref().map(|data| data.0.as_slice()) {
            continue;
        }
        let value = value.map(StorageData);
        let offset = usize::try_from(number - walk.from.number)
            .expect("a block offset of the walk fits in usize");
        let block = *walk.hashes.get(offset).expect("a version lies inside the walked blocks");
        record_change(changes, number, &block, key, value.clone());
        *previous = value;
    }
}

fn boundary_state_error(error: &BoundaryError) -> RpcError {
    match error {
        BoundaryError::Remote(WireError::UnsafeDenied) => {
            state_error(Error::from(sc_rpc_api::UnsafeRpcError))
        }
        BoundaryError::Frame(_)
        | BoundaryError::ReadOnly
        | BoundaryError::Remote(_)
        | BoundaryError::Unsupported => store_error(error.to_blockchain_error()),
    }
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
    client: &RemoteClient,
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
        if stopped.is_closed() {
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

/// The SDK's `Error::Client` over `error`.
fn store_error(error: sp_blockchain::Error) -> RpcError {
    state_error(Error::Client(Box::new(error)))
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
    client: &RemoteClient,
    hasher: shukuzo_store::SeedableRandomState,
    stopped: &oneshot::Sender<()>,
    hashes: &[H256],
    keys: &[StorageKey],
) -> Result<Vec<StorageChangeSet<H256>>, RpcError> {
    let mut unique = Vec::with_capacity(keys.len());
    let mut seen = HashSet::with_hasher(hasher);
    for key in keys {
        if seen.insert(key) {
            unique.push(key.clone());
        }
    }
    let mut changes = Vec::new();
    let mut last_values = HashMap::with_hasher(hasher);
    for &hash in hashes {
        if stopped.is_closed() {
            return Ok(Vec::new());
        }
        let Some(values) = client
            .backend()
            .storage_batch_sync(&hash, None, &unique, &|| stopped.is_closed())
            .map_err(|error| boundary_state_error(&error))?
        else {
            return Ok(Vec::new());
        };
        let mut block_changes = StorageChangeSet { block: hash, changes: Vec::new() };
        // reason: `storage_batch_sync` returns one value per requested key in order.
        for (key, raw) in unique.iter().zip(values) {
            if hashes.len() > 1 && last_values.get(key) == Some(&raw) {
                continue;
            }
            if hashes.len() > 1 {
                let _ = last_values.insert(key, raw.clone());
            }
            let data = raw.map(|bytes| StorageData(Vec::from(bytes.as_ref())));
            block_changes.changes.push((key.clone(), data));
        }
        if !block_changes.changes.is_empty() {
            changes.push(block_changes);
        }
    }
    if stopped.is_closed() {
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

/// `archive_v1_storageDiff` over `RemoteClient` and `TransitionKeys`.
struct StorageDiff {
    client: Arc<RemoteClient>,
    executor: SpawnTaskHandle,
}

#[derive(Deserialize)]
struct StorageDiffParams {
    hash: H256,
    items: Vec<ArchiveStorageDiffItem>,
    #[serde(alias = "previousHash")]
    previous_hash: Option<H256>,
}

/// The SDK's `archive_v1_storageDiff` declaration.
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
        let client = Arc::clone(&self.client);
        let admission = ext
            .get::<concurrency::Connection>()
            .cloned()
            .map(concurrency::Connection::subscription);
        let diff = async move {
            let Ok(sink) = subscription_sink.accept().await.map(Subscription::from) else { return };
            let (tx, rx) = mpsc::channel(STORAGE_QUERY_BUF);
            let worker = run_storage_diff(client, named, tx, admission);
            let forward = storage_diff_forward(sink, rx);
            let ((), ()) = futures::future::join(worker, forward).await;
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

/// Maximum unchanged keys inspected inside one `blocking::run` step before yielding the thread.
const DIFF_KEYS_PER_STEP: usize = 256;

type DiffSender = mpsc::Sender<ArchiveStorageDiffEvent>;

async fn diff_read<T: Send + 'static, F: FnOnce(&DiffSender) -> T + Send + 'static>(
    tx: &DiffSender,
    admission: Option<&concurrency::Subscription>,
    read: F,
) -> Option<T> {
    let permits = match admission {
        Some(admission) => tokio::select! {
            work = admission.admit() => Some(work),
            () = tx.closed() => return None,
        },
        None => None,
    };
    let sender = tx.clone();
    let Ok(result) = crate::blocking::run(move || {
        let _permits_guard = permits;
        if sender.is_closed() {
            return None;
        }
        Some(read(&sender))
    })
    .await
    else {
        return None;
    };
    result
}

/// Release blocking capacity before waiting for a slow subscriber.
async fn run_storage_diff(
    client: Arc<RemoteClient>,
    params: StorageDiffParams,
    tx: DiffSender,
    admission: Option<concurrency::Subscription>,
) {
    let open =
        diff_read(&tx, admission.as_ref(), move |tx| DiffCursor::open(client, params, tx)).await;
    let mut cursor = match open {
        Some(Ok(Some(cursor))) => cursor,
        Some(Err(error)) => {
            drop(tx.send(ArchiveStorageDiffEvent::StorageDiffError(error)).await);
            return;
        }
        Some(Ok(None)) | None => return,
    };
    // Bound: each step advances the scan or sends its terminal event.
    loop {
        let Ok(slot) = tx.reserve().await else { return };
        let Some((next, batch)) = diff_read(&tx, admission.as_ref(), move |tx| {
            // One key may emit both a value and a hash, followed by a terminal event.
            let mut batch = Vec::with_capacity(STORAGE_QUERY_BUF + 2);
            match cursor.step(tx, &mut batch) {
                Ok(ControlFlow::Continue(())) => return (Some(cursor), batch),
                Ok(ControlFlow::Break(())) => batch.push(ArchiveStorageDiffEvent::StorageDiffDone),
                Err(error) => batch.push(ArchiveStorageDiffEvent::StorageDiffError(
                    ArchiveStorageMethodErr::new(error),
                )),
            }
            (None, batch)
        })
        .await
        else {
            return;
        };
        let mut events = batch.into_iter();
        if let Some(first) = events.next() {
            slot.send(first);
        }
        for event in events {
            if tx.send(event).await.is_err() {
                return;
            }
        }
        let Some(next) = next else { return };
        cursor = next;
    }
}

const _: () = assert!(
    size_of::<ArchiveStorageDiffEvent>() <= 256,
    "ArchiveStorageDiffEvent stays bounded in diff queues"
);

struct MergedScan {
    current: RemoteStorageIter,
    earlier: RemoteStorageIter,
    current_key: Option<Vec<u8>>,
    earlier_key: Option<Vec<u8>>,
}

const _: () = assert!(
    size_of::<MergedScan>() <= 512,
    "MergedScan stays bounded when boxed inside ActiveScan"
);

struct CandidateScan {
    prefix: Vec<u8>,
    child: Option<Vec<u8>>,
    cursor: Option<Vec<u8>>,
    buffered: VecDeque<Vec<u8>>,
    exhausted: bool,
}

const _: () = assert!(
    size_of::<CandidateScan>() <= 256,
    "CandidateScan stays bounded when boxed inside ActiveScan"
);

enum ActiveScan {
    Candidates(Box<CandidateScan>),
    Merged(Box<MergedScan>),
}

struct DiffCursor {
    client: Arc<RemoteClient>,
    state: RemoteTrie,
    previous: RemoteTrie,
    range: DiffRange,
    tries: Vec<Query>,
    scans: VecDeque<(usize, Vec<u8>)>,
    active: Option<(usize, ActiveScan)>,
}

const _: () = assert!(
    size_of::<DiffCursor>() <= 2 * size_of::<RemoteTrie>() + 512,
    "DiffCursor stays bounded between blocking steps"
);

impl DiffCursor {
    fn open(
        client: Arc<RemoteClient>,
        params: StorageDiffParams,
        tx: &DiffSender,
    ) -> Result<Option<Box<Self>>, ArchiveStorageMethodErr> {
        let StorageDiffParams { hash, items, previous_hash } = params;
        let previous_hash = match previous_hash {
            Some(previous) => previous,
            None => match client.header(hash) {
                Ok(Some(header)) => header.parent_hash,
                Ok(None) | Err(_) => {
                    return Err(ArchiveStorageMethodErr {
                        error: format!("Block header is not present: {hash}"),
                    });
                }
            },
        };
        let tries = queries(items).map_err(ArchiveStorageMethodErr::new)?;
        let state = client
            .backend()
            .state_at(hash, TrieCacheContext::Untrusted)
            .map_err(ArchiveStorageMethodErr::new)?;
        let previous = client
            .backend()
            .state_at(previous_hash, TrieCacheContext::Untrusted)
            .map_err(ArchiveStorageMethodErr::new)?;
        let ControlFlow::Continue(common) =
            common_ancestor(&client, &hash, &previous_hash, &|| tx.is_closed())
                .map_err(ArchiveStorageMethodErr::new)?
        else {
            return Ok(None);
        };
        let range = DiffRange { current: hash, previous: previous_hash, common };
        let mut scans = VecDeque::new();
        for (index, query) in tries.iter().enumerate() {
            let prefixes = query.values.iter().chain(&query.hashes).collect();
            scans.extend(minimal(prefixes).into_iter().map(|prefix| (index, prefix.clone())));
        }
        Ok(Some(Box::new(Self { client, state, previous, range, tries, scans, active: None })))
    }

    fn step(
        &mut self,
        tx: &DiffSender,
        batch: &mut Vec<ArchiveStorageDiffEvent>,
    ) -> Result<ControlFlow<()>, Box<sp_blockchain::Error>> {
        for _ in 0..DIFF_KEYS_PER_STEP {
            if tx.is_closed() {
                return Ok(ControlFlow::Break(()));
            }
            if batch.len() >= STORAGE_QUERY_BUF {
                break;
            }
            if self.active.is_none() {
                let Some((index, prefix)) = self.scans.pop_front() else {
                    return Ok(ControlFlow::Break(()));
                };
                let query = self.tries.get(index).expect("scan belongs to a query");
                let scan = match self.range.common {
                    Some(_) => ActiveScan::Candidates(Box::new(CandidateScan {
                        prefix,
                        child: query.child.as_ref().map(|info| Vec::from(info.storage_key())),
                        cursor: None,
                        buffered: VecDeque::new(),
                        exhausted: false,
                    })),
                    None => self.open_merged(&prefix, query.child.clone())?,
                };
                self.active = Some((index, scan));
            }
            let (index, scan) = self.active.as_mut().expect("a scan was opened");
            let query = self.tries.get(*index).expect("scan belongs to a query");
            let next = match scan {
                ActiveScan::Candidates(scan) if scan.buffered.is_empty() && !scan.exhausted => {
                    let common = self.range.common.expect("candidate scans have a common ancestor");
                    if let Some(prefix) =
                        refill_candidates(&self.client, &self.range, common, scan)?
                    {
                        let current = *index;
                        self.active =
                            Some((current, self.open_merged(&prefix, query.child.clone())?));
                    }
                    continue;
                }
                ActiveScan::Candidates(scan) => {
                    scan.buffered.pop_front().map(|key| (key, Sides::Both))
                }
                ActiveScan::Merged(scan) => next_merged_key(&self.state, &self.previous, scan)?,
            };
            let Some((key, sides)) = next else {
                self.active = None;
                continue;
            };
            if !self.emit_key(query, &key, sides, tx, batch)? {
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn open_merged(
        &self,
        prefix: &[u8],
        child: Option<ChildInfo>,
    ) -> Result<ActiveScan, Box<sp_blockchain::Error>> {
        let mut current = open_iter(&self.state, prefix, child.clone())?;
        let mut earlier = open_iter(&self.previous, prefix, child)?;
        let current_key = current.next_key(&self.state).transpose().map_err(Box::new)?;
        let earlier_key = earlier.next_key(&self.previous).transpose().map_err(Box::new)?;
        Ok(ActiveScan::Merged(Box::new(MergedScan { current, earlier, current_key, earlier_key })))
    }

    fn emit_key(
        &self,
        query: &Query,
        key: &[u8],
        sides: Sides,
        tx: &DiffSender,
        batch: &mut Vec<ArchiveStorageDiffEvent>,
    ) -> Result<bool, Box<sp_blockchain::Error>> {
        let (want_value, want_hash) = (covers(&query.values, key), covers(&query.hashes, key));
        if !want_value && !want_hash {
            return Ok(true);
        }
        let child = query.child.as_ref();
        if want_value {
            let ControlFlow::Continue(changed) =
                compare_states(&self.state, &self.previous, tx, sides, |trie| {
                    raw_value(trie, key, child)
                })?
            else {
                return Ok(false);
            };
            let Some((operation, value)) = changed else { return Ok(true) };
            let result = StorageResultType::Value(sc_rpc_spec_v2::hex_string(&value));
            batch.push(query.event(key, operation, result));
            if want_hash {
                let hash_result = StorageResultType::Hash(sc_rpc_spec_v2::hex_string(
                    &BlakeTwo256::hash(&value).as_ref(),
                ));
                batch.push(query.event(key, operation, hash_result));
            }
            return Ok(true);
        }
        let ControlFlow::Continue(changed) =
            compare_states(&self.state, &self.previous, tx, sides, |trie| {
                raw_hash(trie, key, child)
            })?
        else {
            return Ok(false);
        };
        let Some((operation, hash)) = changed else { return Ok(true) };
        let result = StorageResultType::Hash(sc_rpc_spec_v2::hex_string(&hash.as_ref()));
        batch.push(query.event(key, operation, result));
        Ok(true)
    }
}

fn refill_candidates(
    client: &RemoteClient,
    range: &DiffRange,
    common: u32,
    scan: &mut CandidateScan,
) -> Result<Option<Vec<u8>>, Box<sp_blockchain::Error>> {
    let reply = client
        .backend()
        .boundary()
        .call(TransitionKeysRequest {
            from: range.previous,
            to: range.current,
            ancestor: common,
            child: scan.child.clone(),
            prefix: scan.prefix.clone(),
            cursor: scan.cursor.clone(),
        })
        .map_err(|error| Box::new(error.into_blockchain_error()))?;
    let Some(reply) = reply else { return Ok(Some(scan.prefix.clone())) };
    let last_key = reply.keys.last().cloned();
    scan.buffered.extend(reply.keys);
    if !reply.has_more {
        scan.exhausted = true;
        return Ok(None);
    }
    match last_key {
        Some(next) if scan.cursor.as_ref().is_none_or(|previous| next > *previous) => {
            scan.cursor = Some(next);
            Ok(None)
        }
        _ => Err(Box::new(BoundaryError::Frame(FrameError::Malformed).into_blockchain_error())),
    }
}

fn next_merged_key(
    state: &RemoteTrie,
    previous: &RemoteTrie,
    merged: &mut MergedScan,
) -> Result<Option<(Vec<u8>, Sides)>, Box<sp_blockchain::Error>> {
    let next = match (merged.current_key.take(), merged.earlier_key.take()) {
        (Some(added), Some(deleted)) if added < deleted => {
            merged.earlier_key = Some(deleted);
            merged.current_key = merged.current.next_key(state).transpose().map_err(Box::new)?;
            Some((added, Sides::Current))
        }
        (Some(added), Some(deleted)) if added > deleted => {
            merged.current_key = Some(added);
            merged.earlier_key = merged.earlier.next_key(previous).transpose().map_err(Box::new)?;
            Some((deleted, Sides::Earlier))
        }
        (Some(key), Some(_)) => {
            merged.current_key = merged.current.next_key(state).transpose().map_err(Box::new)?;
            merged.earlier_key = merged.earlier.next_key(previous).transpose().map_err(Box::new)?;
            Some((key, Sides::Both))
        }
        (Some(added), None) => {
            merged.current_key = merged.current.next_key(state).transpose().map_err(Box::new)?;
            Some((added, Sides::Current))
        }
        (None, Some(deleted)) => {
            merged.earlier_key = merged.earlier.next_key(previous).transpose().map_err(Box::new)?;
            Some((deleted, Sides::Earlier))
        }
        (None, None) => None,
    };
    Ok(next)
}

fn open_iter(
    state: &RemoteTrie,
    prefix: &[u8],
    child: Option<ChildInfo>,
) -> Result<RemoteStorageIter, Box<sp_blockchain::Error>> {
    let mut args = IterArgs::default();
    args.prefix = Some(prefix);
    args.child_info = child;
    state.raw_iter(args).map_err(Box::new)
}

fn compare_states<
    Value: PartialEq,
    F: Fn(&RemoteTrie) -> Result<Option<Value>, Box<sp_blockchain::Error>>,
>(
    state: &RemoteTrie,
    previous: &RemoteTrie,
    tx: &mpsc::Sender<ArchiveStorageDiffEvent>,
    sides: Sides,
    read: F,
) -> Result<DiffCompare<Value>, Box<sp_blockchain::Error>> {
    let (current, earlier) = match sides {
        Sides::Current => (read(state)?, None),
        Sides::Earlier => (None, read(previous)?),
        Sides::Both => {
            let current = read(state)?;
            if tx.is_closed() {
                return Ok(ControlFlow::Break(()));
            }
            (current, read(previous)?)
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

/// Whether `header` is on the canonical chain at its own height, cached in `known`.
fn canonical(
    client: &RemoteClient,
    header: &CachedHeaderMetadata<Block>,
    known: &mut Option<bool>,
) -> Result<bool, Box<sp_blockchain::Error>> {
    if let Some(known) = *known {
        return Ok(known);
    }
    let on_chain =
        client.hash(header.number).map(|found| found == Some(header.hash)).map_err(Box::new)?;
    *known = Some(on_chain);
    Ok(on_chain)
}

/// Finds the common parent through the client's public headers without keeping path history.
fn common_ancestor(
    client: &RemoteClient,
    hash: &H256,
    previous: &H256,
    cancelled: &dyn Fn() -> bool,
) -> Result<ControlFlow<(), Option<u32>>, Box<sp_blockchain::Error>> {
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    let mut current = match client.header_metadata(*hash) {
        Ok(header) => header,
        Err(sp_blockchain::Error::UnknownBlock(_)) => return Ok(ControlFlow::Continue(None)),
        Err(error) => return Err(Box::new(error)),
    };
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    let mut earlier = match client.header_metadata(*previous) {
        Ok(header) => header,
        Err(sp_blockchain::Error::UnknownBlock(_)) => return Ok(ControlFlow::Continue(None)),
        Err(error) => return Err(Box::new(error)),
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
            Err(error) => return Err(Box::new(error)),
        };
        *known = None;
    }
    Ok(ControlFlow::Continue(Some(current.number)))
}

#[derive(Clone, Copy)]
struct DiffRange {
    current: H256,
    previous: H256,
    common: Option<u32>,
}

/// One trie's query: for each return type, its prefixes sorted, none a prefix of another.
struct Query {
    child: Option<ChildInfo>,
    /// The child trie key as the first item naming this trie spelled it, echoed in events.
    child_string: Option<String>,
    values: Vec<Vec<u8>>,
    hashes: Vec<Vec<u8>>,
}

const _: () = assert!(size_of::<Query>() <= 128, "Query stays compact inside DiffCursor::tries");

impl Query {
    fn event(
        &self,
        key: &[u8],
        operation_type: ArchiveStorageDiffOperationType,
        result: StorageResultType,
    ) -> ArchiveStorageDiffEvent {
        ArchiveStorageDiffEvent::StorageDiff(ArchiveStorageDiffResult {
            key: sc_rpc_spec_v2::hex_string(&key),
            result,
            operation_type,
            child_trie_key: self.child_string.clone(),
        })
    }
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

/// Result of comparing one storage key across the two diffed states.
type DiffCompare<Value> = ControlFlow<(), Option<(ArchiveStorageDiffOperationType, Value)>>;

/// The raw value of `key` at `state`, or `None` where the key holds none.
fn raw_value(
    state: &RemoteTrie,
    key: &[u8],
    child: Option<&ChildInfo>,
) -> Result<Option<Vec<u8>>, Box<sp_blockchain::Error>> {
    match child {
        Some(child) => state.child_storage(child, key).map_err(Box::new),
        None => state.storage(key).map_err(Box::new),
    }
}

/// The raw hash of the value of `key` at `state`, or `None` where the key holds none.
fn raw_hash(
    state: &RemoteTrie,
    key: &[u8],
    child: Option<&ChildInfo>,
) -> Result<Option<H256>, Box<sp_blockchain::Error>> {
    match child {
        Some(child) => state.child_storage_hash(child, key).map_err(Box::new),
        None => state.storage_hash(key).map_err(Box::new),
    }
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

/// The SDK's `ArchiveStorageDiffItem<String>`.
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

/// The SDK's `ArchiveStorageMethodErr` (`events.rs:159-165`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ArchiveStorageMethodErr {
    error: String,
}

impl ArchiveStorageMethodErr {
    fn new<E: core::fmt::Display>(error: E) -> Self {
        Self { error: format!("{error}") }
    }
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
pub(crate) mod tests;
