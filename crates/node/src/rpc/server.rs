//! Shukuzo's JSON-RPC server over the SDK's method table.
//!
//! One acceptor per listener hands each connection to the serving thread with the fewest, where
//! one task reads, answers and writes it. It answers as `sc-rpc-server`'s `start_server` does.

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::num::{NonZero, NonZeroU32};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Weak};

use forwarded_header_value::ForwardedStanza;
use futures::FutureExt as _;
use jsonrpsee::Methods;
use jsonrpsee::core::BoxError;
use jsonrpsee::core::traits::IdProvider;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_server::{IpNetwork, SubscriptionIdProvider};
use sc_service::config::{RpcBatchRequestConfig, RpcConfiguration};
use sc_service::{ChainSpec, ChainType, GenericChainSpec, NoExtension, Properties};
use shukuzo_core::memory::Budget;
use shukuzo_store::StoreError;
use substrate_prometheus_endpoint::Registry;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};

use crate::listener::{self, Presence};

mod call;
mod connection;
mod envelope;
mod framing;
mod idle;
mod input;
mod metrics;
pub mod prometheus;
mod websocket;

/// Stack size of each JSON-RPC serving thread, bounded so serving-child grants account for it once.
pub const RPC_THREAD_STACK_BYTES: usize = 2 << 20;

const MEGABYTE: u32 = 1024 * 1024;
const ID_LENGTH: usize = size_of::<u128>();
/// The byte length of a subscription identifier formatted by `EthereumIds`.
pub(crate) const SUBSCRIPTION_ID_BYTES: usize = 2 + 2 * ID_LENGTH;
/// One node's JSON-RPC input allowance for transport and request-local Ethereum overrides.
const INPUT_BYTES: usize = 512 << 20;
const ACCEPT_BACKLOG: usize = 1024;
/// One node's JSON-RPC answer allowance, independent of request input and socket counts.
const ANSWER_BYTES: usize = 1 << 30;

pub(crate) fn input() -> Result<Arc<Budget>, StoreError> {
    Budget::try_new(INPUT_BYTES).map(Arc::new).map_err(StoreError::from)
}

fn answers() -> Result<Arc<Budget>, StoreError> {
    Budget::try_new(ANSWER_BYTES).map(Arc::new).map_err(StoreError::from)
}

/// What the connections of one listener answer from, fixed at start.
pub(crate) struct Endpoint {
    /// The bound port, which the host filter admits.
    port: u16,
    /// The SDK filters hosts only where CORS lists origins.
    hosts: bool,
    cors: Cors,
    deny_unsafe: DenyUnsafe,
    max_body: usize,
    max_response: usize,
    batch: RpcBatchRequestConfig,
    max_subscriptions: u32,
    message_buffer: usize,
    /// The listener's sockets: `--rpc-max-connections` open, each holding its place from accept
    /// to close; a socket that sends nothing closes at its deadline.
    sockets: crate::sockets::Sockets,
    idle: idle::Idle,
    rate_limit: Option<NonZeroU32>,
    trust_proxy_headers: bool,
    whitelist: Vec<IpNetwork>,
}

/// tower-http's CORS policy: the listed origins, or every origin (`--rpc-cors all`).
pub(crate) enum Cors {
    Listed(Vec<http::HeaderValue>),
    Any,
}

/// Which CORS headers an answer carries.
#[derive(Clone, Copy)]
enum CorsHeaders {
    /// A preflight's own answer.
    Preflight,
    /// The headers appended to an answer that passed through the layer.
    Appended,
}

/// The proxy header whose first address `first_address` reads.
#[derive(Clone, Copy)]
enum ProxyHeader {
    Forwarded,
    ForwardedFor,
}

/// What every listener's connections share.
pub(crate) struct Shared {
    pool: Arc<Semaphore>,
    /// Retained for the server's lifetime; transport allocation attaches to this same root.
    input: Arc<Budget>,
    answers: Arc<Budget>,
    answer_slots: Arc<Semaphore>,
    pool_exempt: Arc<crate::rpc::answer::PoolExempt>,
    ids: Arc<dyn IdProvider>,
    node: tokio::runtime::Handle,
    /// The next `ConnectionId`.
    #[expect(
        clippy::disallowed_types,
        reason = "every serving thread draws its connection ids from the one counter"
    )]
    connections: AtomicUsize,
    metrics: Option<Arc<metrics::Metrics>>,
    entries: Arc<Entries>,
}

/// Gives a socket test access to a connection's accounting and a read boundary.
fn observe_subscription(calls: &call::Calls) {
    cfg_select! {
        test => tests::observe_subscription(calls),
        _ => {
            let _ = calls;
        }
    }
}

pub(crate) type CachedPoint = Arc<crate::rpc::point::Point>;

/// A method the node answers below the method table.
pub(crate) enum Entry {
    /// Cache-backed point lookup: inline on hit, asynchronously deferred via single-flight on miss.
    CachedPoint(CachedPoint),
    /// A key enumeration, written on the blocking pool through the answer budget.
    Native(Arc<crate::rpc::answer::Producer>),
}

/// The node's entries by method name, an alias under its own name, consulted before the method
/// table, which names none of them.
pub(crate) type Entries = Vec<(&'static str, Entry)>;

impl Endpoint {
    fn try_new(
        config: &RpcConfiguration,
        address: &SocketAddr,
        sockets: crate::sockets::Sockets,
        hasher: shukuzo_store::SeedableRandomState,
    ) -> Result<Arc<Self>, BoxError> {
        let cors = match &config.cors {
            Some(origins) => Cors::Listed(
                origins
                    .iter()
                    .map(|origin| http::HeaderValue::try_from(origin.as_str()))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            None => Cors::Any,
        };
        Ok(Arc::new(Self {
            port: address.port(),
            hosts: matches!(cors, Cors::Listed(_)),
            cors,
            deny_unsafe: sc_rpc_server::utils::deny_unsafe(address, &config.methods),
            max_body: widen(config.max_request_size.saturating_mul(MEGABYTE)),
            max_response: widen(config.max_response_size.saturating_mul(MEGABYTE)),
            batch: config.batch_config,
            max_subscriptions: config.max_subs_per_conn,
            message_buffer: widen(config.message_buffer_capacity),
            sockets,
            idle: idle::Idle::new(hasher),
            rate_limit: config.rate_limit,
            trust_proxy_headers: config.rate_limit_trust_proxy_headers,
            whitelist: config.rate_limit_whitelisted_ips.clone(),
        }))
    }

    /// Whether the SDK's host list (`utils.rs:194-208`) holds `authority`.
    fn allows(&self, authority: &connection::Authority) -> bool {
        ["localhost", "127.0.0.1", "[::1]"].contains(&authority.host.as_str())
            && authority.port == connection::Port::Fixed(self.port)
    }

    /// Whether a WebSocket handshake stating `head`'s origin may upgrade: every origin where
    /// CORS allows all, else a listed one or none. CORS headers bind only a browser's reading of
    /// an HTTP answer, never a WebSocket, so the SDK's server, whose CORS layer only adds headers,
    /// lets any page a browser shows open a session; a native client states no origin.
    fn upgrades(&self, head: &framing::Head) -> bool {
        match &self.cors {
            Cors::Any => true,
            Cors::Listed(origins) => {
                head.origin.as_ref().is_none_or(|origin| origins.contains(origin))
            }
        }
    }

    /// The headers tower-http's CORS layer adds (0.5.2 `cors/mod.rs`): a preflight's own answer,
    /// or the ones appended to an answer that passed through it.
    fn cors(&self, head: &framing::Head, buffer: &mut Vec<u8>, headers: CorsHeaders) {
        let origin = match &self.cors {
            Cors::Any => Some(&b"*"[..]),
            Cors::Listed(origins) => head
                .origin
                .as_ref()
                .filter(|origin| origins.contains(origin))
                .map(http::HeaderValue::as_bytes),
        };
        let any = matches!(self.cors, Cors::Any);
        match headers {
            CorsHeaders::Preflight => {
                if let Some(origin) = origin {
                    framing::header(buffer, "access-control-allow-origin", origin);
                }
                buffer.extend_from_slice(connection::VARY);
                if any {
                    buffer.extend_from_slice(
                        b"access-control-allow-methods: *\r\naccess-control-allow-headers: *\r\n",
                    );
                }
            }
            CorsHeaders::Appended => {
                buffer.extend_from_slice(connection::VARY);
                if let Some(origin) = origin {
                    framing::header(buffer, "access-control-allow-origin", origin);
                }
                if any {
                    buffer.extend_from_slice(b"access-control-expose-headers: *\r\n");
                }
            }
        }
    }

    /// At the limit, an arrival waits for a place only after claiming a connection to close.
    /// Only the listener takes places, so the first place freed admits the arrival.
    async fn replace(
        &self,
        address: &IpAddr,
        stopping: &mut watch::Receiver<bool>,
    ) -> Option<crate::sockets::Socket> {
        if !self.idle.close_oldest(&address.to_canonical()) {
            return None;
        }
        tokio::select! {
            biased;
            _ = stopping.wait_for(|stopped| *stopped) => None,
            () = self.sockets.freed() => self.sockets.admit(),
        }
    }

    fn input_limit(&self) -> usize {
        self.max_body + framing::HEAD_BYTES
    }

    /// The SDK's rate limiter of a request or session from `peer`, unless its address, or the
    /// trusted proxy headers' address, is whitelisted (`sc-rpc-server` `lib.rs:205-242`).
    fn limiter(&self, head: &framing::Head, peer: &SocketAddr) -> Option<metrics::Limiter> {
        let limit = self.rate_limit?;
        let proxy = if self.trust_proxy_headers { proxy_address(head) } else { None };
        let address = match proxy {
            Some(address) => address,
            None => peer.ip(),
        };
        if self.whitelist.iter().any(|network| network.contains(address)) {
            return None;
        }
        Some(metrics::Limiter::per_minute(limit))
    }
}

/// `sc-rpc-server`'s `get_proxy_ip`: `Forwarded`, then `X-Forwarded-For`, then `X-Real-Ip`.
fn proxy_address(head: &framing::Head) -> Option<IpAddr> {
    if let Some(address) = first_address(head.forwarded.as_ref(), ProxyHeader::Forwarded) {
        return Some(address);
    }
    if let Some(address) = first_address(head.forwarded_for.as_ref(), ProxyHeader::ForwardedFor) {
        return Some(address);
    }
    head.real_ip.as_ref()?.to_str().ok()?.parse::<IpAddr>().ok()
}

/// The first address a `Forwarded` or `X-Forwarded-For` header lists; a header with a stanza
/// that does not parse has none.
#[expect(
    clippy::disallowed_methods,
    reason = "sc-rpc-server's get_proxy_ip treats a header that is not text as an absent proxy address"
)]
fn first_address(value: Option<&http::HeaderValue>, header: ProxyHeader) -> Option<IpAddr> {
    let text = value?.to_str().ok()?;
    let mut first = None;
    for stanza in text.trim().split(',').map(str::trim).filter(|stanza| !stanza.is_empty()) {
        let address = match header {
            ProxyHeader::Forwarded => match stanza.parse::<ForwardedStanza>() {
                Ok(parsed) => parsed.forwarded_for_ip(),
                Err(_) => return None,
            },
            ProxyHeader::ForwardedFor => match stanza.parse::<IpAddr>() {
                Ok(address) => Some(address),
                Err(_) => return None,
            },
        };
        if first.is_none() {
            first = address;
        }
    }
    first
}

/// The running server: its addresses and live method table, stopped when dropped.
#[clippy::has_significant_drop]
pub struct Server {
    addresses: Vec<SocketAddr>,
    stop: Stopped,
    methods: Arc<Methods>,
}

/// Waits for a stopped server's acceptors, serving threads and connections to end.
#[derive(Clone)]
pub(crate) struct Stopped(Arc<watch::Sender<bool>>);

impl Server {
    /// Bound socket addresses currently served by this server.
    #[must_use]
    pub fn listen_addrs(&self) -> &[SocketAddr] {
        &self.addresses
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.stop.0.send_replace(true);
    }
}

/// A connection the acceptor hands to a serving thread.
struct Accepted {
    stream: TcpStream,
    peer: SocketAddr,
    socket: crate::sockets::Socket,
    endpoint: Arc<Endpoint>,
    methods: Arc<Methods>,
    open: connection::Open,
}

/// One serving thread: where its connections arrive and how many it has open.
struct Thread {
    sender: mpsc::Sender<Accepted>,
    #[expect(
        clippy::disallowed_types,
        reason = "the acceptor and the serving thread both move the thread's open count"
    )]
    open: Arc<AtomicUsize>,
}

/// The node's bound RPC endpoints and the one input allowance they share with the method table.
pub struct Bound {
    width: NonZero<usize>,
    addresses: Vec<SocketAddr>,
    listeners: Vec<std::net::TcpListener>,
    config: RpcConfiguration,
    input: Arc<Budget>,
}

impl Bound {
    /// Number of dedicated JSON-RPC serving threads started for these bound listeners.
    #[must_use]
    pub const fn width(&self) -> NonZero<usize> {
        self.width
    }

    /// Bound socket addresses for every reserved endpoint, including assigned ephemeral ports.
    #[must_use]
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// Input memory allowance shared between the JSON-RPC server and Ethereum request overrides.
    #[must_use]
    pub fn input(&self) -> &Arc<Budget> {
        &self.input
    }

    /// Consumes the bound wrapper, returning its underlying TCP listeners for inheritance.
    #[must_use]
    pub fn into_listeners(self) -> Vec<std::net::TcpListener> {
        self.listeners
    }
}

mod wire_config;

/// Static node configuration encoded into the serving-child bootstrap payload so `N` remains the
/// single home of every RPC, chain-identity, and runtime policy parameter.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct ServingConfiguration {
    /// Operator-configured JSON-RPC listener limits and CORS/unsafe policies.
    #[serde(with = "wire_config::Rpc")]
    pub rpc: RpcConfiguration,
    /// Client implementation name (`system_name` and `web3_clientVersion`).
    pub impl_name: String,
    /// Client implementation version (`system_version` and `web3_clientVersion`).
    pub impl_version: String,
    /// Chain specification identifier (`chain_spec.id()`).
    pub chain_id: String,
    /// Chain specification display name (`system_chain`).
    pub chain_name: String,
    /// Chain type (`system_chainType`).
    pub chain_type: ChainType,
    /// JSON-encoded chain properties map (`system_properties`).
    pub chain_properties: Vec<u8>,
    /// Persisted store pruning policy (`cli::pruning::sdk` derives the SDK pruning modes).
    #[serde(with = "wire_config::History")]
    pub pruning: shukuzo_store::pruning::Pruning,
    /// Whether `grandpa_genRecoveryWarpSyncCheckpoint` is mounted.
    pub warp_sync_checkpoint_rpc: bool,
    /// Method names answered directly by N's service table and forwarded by S.
    pub service_methods: Vec<String>,
    /// Maximum concurrent off-chain runtime calls allowed in the serving child, bounded by the
    /// serving stack budget.
    pub offchain_runtime_slots: NonZeroU32,
    /// Resolved memory limit shared with the SQL workers.
    pub query_memory: usize,
    /// Per-process seed obfuscating Ethereum filter identifiers.
    pub filter_seed: [u64; 2],
    /// Per-process seed for the memo hash table.
    pub hasher_seed: u64,
    /// Explicit `--log` directives forwarded to the serving child's tracing filter.
    pub log_directives: Vec<String>,
    /// Whether ANSI colors are enabled when stderr is a terminal and `NO_COLOR` is unset.
    pub log_colored: bool,
}

impl ServingConfiguration {
    /// Captures the node's static RPC, chain-identity, pruning, and runtime policy settings for
    /// delivery to the serving child.
    pub fn try_from_node(
        config: &sc_service::Configuration,
        run: &crate::cli::Run,
        log: &crate::cli::Log,
        store: &shukuzo_store::Store,
        query_memory: usize,
        filter_seed: [u64; 2],
        hasher_seed: u64,
    ) -> Result<Self, BoxError> {
        let chain_properties = serde_json::to_vec(&config.chain_spec.properties())?;
        let pruning = store.pruning().clone();
        let raw_slots = u32::try_from(config.executor.max_runtime_instances)
            .expect("configured runtime instance count fits in u32");
        let offchain_runtime_slots =
            NonZeroU32::new(raw_slots).expect("configured runtime instance count is non-zero");
        let log_directives =
            log.directives.iter().map(|directive| format!("{directive}")).collect();
        Ok(Self {
            rpc: policy(&config.rpc),
            impl_name: config.impl_name.clone(),
            impl_version: config.impl_version.clone(),
            chain_id: String::from(config.chain_spec.id()),
            chain_name: String::from(config.chain_spec.name()),
            chain_type: config.chain_spec.chain_type(),
            chain_properties,
            pruning,
            warp_sync_checkpoint_rpc: run.warp_sync_checkpoint_rpc.is_some(),
            service_methods: Vec::new(),
            offchain_runtime_slots,
            query_memory,
            filter_seed,
            hasher_seed,
            log_directives,
            log_colored: log.colored,
        })
    }

    /// Decodes the node's bootstrap serving configuration inside the serving child.
    pub fn decode(bytes: &[u8]) -> Result<Self, BoxError> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Retained runtime call results may use an eighth of the query budget.
    #[must_use]
    pub fn call_memo_bytes(&self) -> usize {
        (self.query_memory / 8).clamp(64 << 20, 2 << 30)
    }

    /// Serving-side read cache may use a sixteenth of the query budget.
    #[must_use]
    pub fn read_cache_bytes(&self) -> usize {
        (self.query_memory / 16).clamp(16 << 20, 512 << 20)
    }

    /// Serializes the serving child's bootstrap payload.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("the bootstrap contains only JSON values and string keys")
    }

    /// Reconstructs the node's logging configuration for the serving child.
    pub fn log(&self) -> Result<crate::cli::Log, BoxError> {
        let mut directives = Vec::with_capacity(self.log_directives.len());
        for directive in &self.log_directives {
            directives.push(directive.parse()?);
        }
        Ok(crate::cli::Log { directives, colored: self.log_colored })
    }

    /// Reconstructs a lightweight `ChainSpec` carrying only chain identity and properties without
    /// genesis storage bytes.
    pub fn chain_spec(&self) -> Result<Box<dyn ChainSpec>, BoxError> {
        let properties: Properties = serde_json::from_slice(&self.chain_properties)?;
        Ok(Box::new(
            GenericChainSpec::<NoExtension>::builder(&[], None)
                .with_name(&self.chain_name)
                .with_id(&self.chain_id)
                .with_chain_type(self.chain_type.clone())
                .with_properties(properties)
                .build(),
        ))
    }
}

/// Listeners travel as file descriptors. Only their common policy goes to the child.
fn policy(config: &RpcConfiguration) -> RpcConfiguration {
    RpcConfiguration {
        addr: None,
        methods: config.methods,
        max_connections: config.max_connections,
        cors: config.cors.clone(),
        max_request_size: config.max_request_size,
        max_response_size: config.max_response_size,
        id_provider: None,
        max_subs_per_conn: config.max_subs_per_conn,
        port: config.port,
        message_buffer_capacity: config.message_buffer_capacity,
        batch_config: config.batch_config,
        rate_limit: config.rate_limit,
        rate_limit_whitelisted_ips: config.rate_limit_whitelisted_ips.clone(),
        rate_limit_trust_proxy_headers: config.rate_limit_trust_proxy_headers,
    }
}

/// Reserves `config`'s addresses, or sc-rpc-server's localhost pair at its port where it states
/// none (`lib.rs:130-140`), each through `listener::bind`: an optional address the host has no
/// interface for is left out, and any other refusal names the listener and its address. Every
/// endpoint serves with `config`'s own limits, which are the node's one statement of them.
pub(crate) fn bind(config: &RpcConfiguration, cpus: NonZero<usize>) -> Result<Bound, BoxError> {
    let addresses: Vec<(SocketAddr, bool)> = match &config.addr {
        Some(endpoints) => {
            endpoints.iter().map(|endpoint| (endpoint.listen_addr, endpoint.is_optional)).collect()
        }
        None => vec![
            (SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), config.port), false),
            (SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), config.port), true),
        ],
    };
    let mut listeners = Vec::with_capacity(addresses.len());
    for (listen_addr, is_optional) in addresses {
        let presence = if is_optional { Presence::Optional } else { Presence::Required };
        let Some(listener) = listener::bind("JSON-RPC", "--rpc-port", &listen_addr, presence)?
        else {
            tracing::debug!(target: "rpc", "Optional RPC address {listen_addr} unavailable");
            continue;
        };
        listeners.push(listener);
    }
    try_from_listeners(config, listeners, cpus)
}

/// Adopts already-bound TCP listeners inherited by the serving process under `config`'s limits.
pub fn try_from_listeners(
    config: &RpcConfiguration,
    listeners: Vec<std::net::TcpListener>,
    cpus: NonZero<usize>,
) -> Result<Bound, BoxError> {
    if listeners.is_empty() {
        // plainstyle-allow(io-error-constructor): a bind variant would change the boxed `AddrNotAvailable`.
        return Err(BoxError::from(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "No listen address was successfully bound",
        )));
    }
    let width = crate::rpc::serving_width(cpus);
    let addresses: Result<Vec<_>, _> =
        listeners.iter().map(std::net::TcpListener::local_addr).collect();
    Ok(Bound { width, addresses: addresses?, listeners, config: policy(config), input: input()? })
}

/// Starts serving `bound` endpoints over the assembled serving-process JSON-RPC surface, reporting
/// any acceptor failure over the returned channel so a serving process can exit and respawn cleanly.
pub fn start_serving(
    bound: Bound,
    registry: Option<&Registry>,
    runtime: &tokio::runtime::Handle,
    rpc: crate::rpc::RemoteRpc,
    id_provider: Option<Box<dyn SubscriptionIdProvider>>,
    serving: Arc<Semaphore>,
    first_request: Duration,
) -> Result<(Server, mpsc::Receiver<BoxError>), BoxError> {
    let Bound { width, addresses, listeners, config, input } = bound;
    let (mut module, entries, hasher) = rpc.into_parts();
    let maximum = widen(config.max_request_size) * widen(MEGABYTE) + framing::HEAD_BYTES;
    if input::websocket_completion(maximum) > INPUT_BYTES {
        // plainstyle-allow(io-error-constructor): a configuration variant would change the boxed `InvalidInput`.
        return Err(BoxError::from(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "RPC request completion allowance for WebSocket input exceeds the node's 536870912-byte input ceiling",
        )));
    }
    let pool_exempt = crate::rpc::take_pool_exempt(&mut module);
    for (name, _) in &entries {
        let _ = module.remove_method(name);
    }
    let methods = Arc::new(Methods::from(module));
    let metrics = match registry {
        Some(registry) => Some(Arc::new(metrics::Metrics::try_new(
            registry,
            methods.method_names().chain(entries.iter().map(|(name, _)| *name)),
        )?)),
        None => None,
    };
    let ids: Arc<dyn IdProvider> = match id_provider {
        Some(provider) => Arc::<dyn SubscriptionIdProvider>::from(provider),
        None => Arc::new(EthereumIds),
    };
    #[expect(clippy::disallowed_types, reason = "the counter that `Shared::connections` declares")]
    let connections = AtomicUsize::new(0);
    let shared = Arc::new(Shared {
        pool: serving,
        input,
        answers: answers()?,
        answer_slots: Arc::new(Semaphore::new(answer_slots(&config)?.get())),
        pool_exempt: Arc::new(pool_exempt),
        ids,
        node: runtime.clone(),
        connections,
        metrics,
        entries: Arc::new(entries),
    });
    let (stop, stopping) = watch::channel(false);
    let maximum_connections = widen(config.max_connections);
    let threads = spawn_threads(width, &shared, &stopping)?;
    let (failed_tx, failed_rx) = mpsc::channel(listeners.len());
    let server = Server { addresses, stop: Stopped(Arc::new(stop)), methods };
    // reason: each address came from the listener at the same index.
    for (listener, address) in listeners.into_iter().zip(server.listen_addrs()) {
        let endpoint = Endpoint::try_new(
            &config,
            address,
            crate::sockets::Sockets::new(maximum_connections, first_request),
            hasher,
        )?;
        serve_endpoint(
            &shared,
            &server.methods,
            &threads,
            &stopping,
            &failed_tx,
            listener,
            endpoint,
        );
    }
    Ok((server, failed_rx))
}

/// The largest answer, in whole MiB, whose completion for requests of up to `request` MiB takes no
/// more than a third of the shared answer allowance, so two such completions still leave a third
/// for held bytes and small credits: the answer limit `answer_slots` checks, the same on every machine.
pub(crate) fn answer_megabytes(request: u32) -> u32 {
    let largest = ANSWER_BYTES / widen(MEGABYTE);
    (request..=u32::try_from(largest).expect("the allowance in MiB fits u32"))
        .rev()
        .find(|&megabytes| fits(megabytes, request))
        .unwrap_or(request)
}

/// Whether the completion of answers of up to `megabytes` MiB to requests of up to `request` MiB
/// takes no more than a third of the shared answer allowance.
fn fits(megabytes: u32, request: u32) -> bool {
    crate::rpc::answer::Request::allowance(
        widen(megabytes) * widen(MEGABYTE),
        widen(request) * widen(MEGABYTE),
        crate::rpc::answer::Rendering::Sdk,
    ) <= ANSWER_BYTES / 3
}

/// The requests the shared answer allowance covers at once, each with its small answer credit,
/// beside the largest answer's completion; a request beyond them waits for a slot.
fn answer_slots(config: &RpcConfiguration) -> Result<NonZero<usize>, BoxError> {
    let completion = crate::rpc::answer::Request::allowance(
        widen(config.max_response_size) * widen(MEGABYTE),
        widen(config.max_request_size) * widen(MEGABYTE),
        crate::rpc::answer::Rendering::Sdk,
    );
    let slots = ANSWER_BYTES.saturating_sub(completion) / crate::rpc::answer::SMALL_BYTES;
    let Some(slots) = NonZero::new(slots) else {
        return Err(BoxError::from(
            "JSON-RPC answer memory: --rpc-max-request-size and --rpc-max-response-size exceed the shared answer allowance",
        ));
    };
    Ok(slots)
}

/// Starts the serving threads, each with the connections it is handed over a channel.
fn spawn_threads(
    width: NonZero<usize>,
    shared: &Arc<Shared>,
    stopping: &watch::Receiver<bool>,
) -> Result<Arc<[Thread]>, BoxError> {
    let mut threads = Vec::with_capacity(width.get());
    for index in 0..width.get() {
        let (sender, receiver) = mpsc::channel(ACCEPT_BACKLOG);
        #[expect(clippy::disallowed_types, reason = "the count that `Thread::open` declares")]
        let open = Arc::new(AtomicUsize::new(0));
        threads.push(Thread { sender, open: Arc::clone(&open) });
        let worker = tokio::runtime::Builder::new_current_thread().enable_time().build()?;
        let shared = Arc::clone(shared);
        let stopping = stopping.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "each serving thread polls its assigned connections and their deadlines"
        )]
        let _ = std::thread::Builder::new()
            .name(format!("shukuzo-rpc-{index}"))
            .stack_size(RPC_THREAD_STACK_BYTES)
            .spawn(move || serve(&worker, receiver, &shared, &stopping))?;
    }
    Ok(Arc::<[Thread]>::from(threads))
}

/// Spawns the acceptor of one bound endpoint, reporting any failure or panic on `failed`.
fn serve_endpoint(
    shared: &Shared,
    methods: &Arc<Methods>,
    threads: &Arc<[Thread]>,
    stopping: &watch::Receiver<bool>,
    failed: &mpsc::Sender<BoxError>,
    listener: std::net::TcpListener,
    endpoint: Arc<Endpoint>,
) {
    let task = accept(
        listener,
        endpoint,
        Arc::downgrade(methods),
        Arc::clone(threads),
        shared.metrics.clone(),
        stopping.clone(),
    );
    let failed = failed.clone();
    drop(shared.node.spawn(async move {
        let ended = {
            let caught = core::panic::AssertUnwindSafe(task).catch_unwind();
            futures::pin_mut!(caught);
            futures::future::poll_fn(|cx| {
                let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
                caught.as_mut().poll(cx)
            })
            .await
        };
        let error: BoxError = match ended {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error,
            Err(_) => BoxError::from("task `json-rpc` panicked"),
        };
        // reason: the server may already be stopping with the failure receiver dropped.
        drop(failed.try_send(error));
    }));
}

fn widen(value: u32) -> usize {
    usize::try_from(value).expect("a usize holds thirty-two bits")
}

/// Frontier's identifier format for every subscription on the server.
#[derive(Debug)]
struct EthereumIds;

impl IdProvider for EthereumIds {
    fn next_id(&self) -> jsonrpsee::types::SubscriptionId<'static> {
        let bytes = rand::random::<u128>().to_le_bytes();
        jsonrpsee::types::SubscriptionId::from(format!(
            "0x{:0width$x}",
            u128::from_be_bytes(bytes),
            width = 2 * ID_LENGTH,
        ))
    }
}

/// Accepts connections until the server stops or its methods are dropped, each handed to the
/// serving thread with the fewest open.
#[expect(
    clippy::disallowed_types,
    reason = "an endpoint that outlives the method table must not keep the table alive"
)]
async fn accept(
    listener: std::net::TcpListener,
    endpoint: Arc<Endpoint>,
    methods: Weak<Methods>,
    threads: Arc<[Thread]>,
    metrics: Option<Arc<metrics::Metrics>>,
    mut stopping: watch::Receiver<bool>,
) -> Result<(), BoxError> {
    let listener = TcpListener::from_std(listener)?;
    // Bound: one socket per accept until stop, loss of methods or a closed receiver.
    loop {
        let (stream, peer) = tokio::select! {
            _ = stopping.wait_for(|stopped| *stopped) => break,
            accepted = listener::accept(&listener) => accepted,
        };
        let Some(methods) = methods.upgrade() else { break };
        let socket = match endpoint.sockets.admit() {
            Some(socket) => socket,
            None => match endpoint.replace(&peer.ip(), &mut stopping).await {
                Some(socket) => socket,
                None => {
                    if let Some(metrics) = &metrics
                        && !*stopping.borrow()
                    {
                        metrics.connection_rejected();
                    }
                    continue;
                }
            },
        };
        // reason: `start` spawns at least one serving thread; the open counts only balance load,
        // so no other memory depends on them.
        let thread = threads
            .iter()
            .min_by_key(|thread| thread.open.load(Ordering::Relaxed))
            .expect("start spawns at least one serving thread");
        let accepted = Accepted {
            stream,
            peer,
            socket,
            endpoint: Arc::clone(&endpoint),
            methods,
            open: connection::Open::new(&thread.open),
        };
        let Ok(()) = thread.sender.send(accepted).await else {
            return Err(BoxError::from("JSON-RPC worker stopped"));
        };
    }
    Ok(())
}

/// Polls the thread's connections and timers. The sockets stay registered with the node runtime.
fn serve(
    runtime: &tokio::runtime::Runtime,
    mut receiver: mpsc::Receiver<Accepted>,
    shared: &Arc<Shared>,
    stopping: &watch::Receiver<bool>,
) {
    let local = tokio::task::LocalSet::new();
    local.block_on(runtime, async {
        let mut stop = stopping.clone();
        // Bound: one connection per message until stop or the last sender drops.
        loop {
            let accepted = tokio::select! {
                _ = stop.wait_for(|stopped| *stopped) => break,
                accepted = receiver.recv() => match accepted {
                    Some(accepted) => accepted,
                    None => break,
                },
            };
            // reason: a socket that refuses no-delay still serves, as jsonrpsee serves it.
            accepted.stream.set_nodelay(true).unwrap_or(());
            drop(tokio::task::spawn_local(
                connection::Connection {
                    read: input::Buffer::default(),
                    output: connection::Output::default(),
                    endpoint: accepted.endpoint,
                    shared: Arc::clone(shared),
                    methods: accepted.methods,
                    peer: accepted.peer,
                    stop: stopping.clone(),
                    parking: idle::Parking::default(),
                    socket: accepted.socket,
                    stream: accepted.stream,
                    open: accepted.open,
                }
                .serve(),
            ));
        }
    });
    runtime.block_on(local);
}

#[cfg(test)]
pub(crate) mod tests;
