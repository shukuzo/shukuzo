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
use parking_lot::Mutex;
use sc_rpc_api::DenyUnsafe;
use sc_rpc_server::{IpNetwork, SubscriptionIdProvider};
use sc_service::config::{RpcBatchRequestConfig, RpcConfiguration};
use sc_service::{ChainSpec, ChainType, GenericChainSpec, NoExtension, Properties};
use shukuzo_core::memory::{Budget, Small};
use shukuzo_store::StoreError;
use shukuzo_workers::budget::{self, Serving};
use substrate_prometheus_endpoint::Registry;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use crate::cast;
use crate::listener::{self, Presence};
use crate::rpc::concurrency::Pool;
use crate::rpc::remote::client::RemoteClient;
use crate::rpc::subscriptions::Feed;

pub(crate) mod call;
mod connection;
mod envelope;
mod framing;
pub(crate) mod input;
pub(crate) mod metrics;
pub(crate) mod outlet;
pub mod prometheus;
mod websocket;

const MEGABYTE: u32 = 1024 * 1024;
const ID_LENGTH: usize = size_of::<u128>();
/// The byte length of a subscription identifier formatted by `EthereumIds`.
pub(crate) const SUBSCRIPTION_ID_BYTES: usize = 2 + 2 * ID_LENGTH;
const ACCEPT_BACKLOG: usize = 1024;
/// Default query memory used to size standalone test/fallback budgets when no pool-backed root is injected.
pub(crate) const DEFAULT_QUERY_MEMORY: usize = 1 << 30;
/// Reference response allowance ceiling used solely to derive the fixed 56 MiB response limit.
const RESPONSE_CEILING_BYTES: usize = 1 << 30;
/// Threshold for small requests and answers that may draw from `SMALL_RESERVE_BYTES` (covers
/// fresh HTTP header credit, small completions, `system_health`, and `/health`).
pub const SMALL_CREDIT_BYTES: usize = 64 << 10;
/// What an owner whose bytes last as long as a connection counts as holding already, so that none
/// of them come from `SMALL_RESERVE_BYTES`.
pub(crate) const LASTING: usize = SMALL_CREDIT_BYTES;

/// Small-request reserve parameters applied to the serving process's root `Budget`.
#[must_use]
pub const fn small_reserve() -> Small {
    Small { most: SMALL_CREDIT_BYTES, reserve: budget::SMALL_RESERVE_BYTES }
}

/// Builds a standalone root `Budget` of `limit` bytes with the `SMALL_RESERVE_BYTES` slice
/// reserved for small requests (`system_health` / `/health`).
pub fn root_budget(limit: usize) -> Result<Arc<Budget>, StoreError> {
    let budget = Budget::try_new(limit)?;
    let budget = if limit > budget::SMALL_RESERVE_BYTES {
        budget.with_small(small_reserve())?
    } else {
        budget
    };
    Ok(Arc::new(budget))
}

/// The part of a root that requests may hold: `limit` bytes, or the largest request that `config`
/// allows beside the small ones' reserve.
pub fn input_budget(config: &RpcConfiguration, limit: usize) -> Result<Arc<Budget>, StoreError> {
    let largest = largest_input(config);
    root_budget(limit.max(largest.saturating_add(budget::SMALL_RESERVE_BYTES)))
}

/// The root and the part of it requests may hold, so that a client that sends one slowly leaves
/// the others room for an answer.
#[derive(Debug)]
pub(crate) struct Budgets {
    pub root: Arc<Budget>,
    pub inputs: Arc<Budget>,
}

/// Builds a bounded Ethereum filter budget backed by `root` through non-blocking growth so
/// filter state is capped at `FILTER_BUDGET_BYTES` and accounted in the serving root budget.
pub(crate) fn filter_budget(root: &Arc<Budget>) -> Result<Arc<Budget>, StoreError> {
    let held = Arc::new(Mutex::new(root.try_charge(0)?));
    let limit = crate::rpc::eth::filters::FILTER_BUDGET_BYTES.min(root.limit());
    let budget = Budget::with_reservation(limit, move |bytes| {
        let mut guard = held.lock();
        let current = guard.bytes();
        if bytes <= current {
            guard.shrink(current - bytes);
            Ok(())
        } else {
            guard.try_grow(bytes - current)
        }
    })?;
    Ok(Arc::new(budget))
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
    rate_limit: Option<NonZeroU32>,
    trust_proxy_headers: bool,
    whitelist: Vec<IpNetwork>,
}

/// Browser origins permitted by `--rpc-cors` on JSON-RPC and Flight SQL listeners.
#[derive(Debug, Clone)]
pub enum Cors {
    /// Only origins matching one of these entries (a trailing `:*` matches any port).
    Listed(Arc<[http::HeaderValue]>),
    /// Every origin (`--rpc-cors all`, `--dev`, or external default).
    Any,
}

impl Cors {
    /// Parses an `--rpc-cors` origin list (`None` permits every origin).
    pub fn try_new(origins: Option<&[String]>) -> Result<Self, http::header::InvalidHeaderValue> {
        match origins {
            Some(origins) => origins
                .iter()
                .map(|origin| http::HeaderValue::try_from(origin.as_str()))
                .collect::<Result<Vec<_>, _>>()
                .map(|listed| Self::Listed(Arc::from(listed))),
            None => Ok(Self::Any),
        }
    }

    /// Whether `origin` is permitted by this policy.
    pub fn permits(&self, origin: &http::HeaderValue) -> bool {
        match self {
            Self::Any => true,
            Self::Listed(allowed) => {
                allowed.iter().any(|pattern| matches_origin(pattern.as_bytes(), origin.as_bytes()))
            }
        }
    }

    /// The `access-control-allow-origin` value for `origin`, if present and permitted.
    pub fn allow(&self, origin: Option<&http::HeaderValue>) -> Option<http::HeaderValue> {
        let origin = origin?;
        match self {
            Self::Any => Some(http::HeaderValue::from_static("*")),
            Self::Listed(_) => {
                if self.permits(origin) {
                    Some(origin.clone())
                } else {
                    None
                }
            }
        }
    }
}

fn matches_origin(pattern: &[u8], origin: &[u8]) -> bool {
    if pattern == origin {
        return true;
    }
    let Some(prefix) = pattern.strip_suffix(b":*") else { return false };
    if origin == prefix {
        return true;
    }
    let Some(port) = origin.strip_prefix(prefix).and_then(|rest| rest.strip_prefix(b":")) else {
        return false;
    };
    !port.is_empty()
        && port.iter().all(u8::is_ascii_digit)
        && core::str::from_utf8(port)
            .ok()
            .and_then(|digits| digits.parse::<core::num::NonZeroU16>().ok())
            .is_some()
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
    /// The permits of `pool`, held or free.
    width: usize,
    pool: Arc<Pool>,
    /// Single root budget shared by request input, responses, and notification queues.
    budget: Budgets,
    /// Dedicated bounded budget for Ethereum filters and `eth_subscribe("logs")`, backed by `budget`.
    eth_filters: Arc<Budget>,
    /// Shared socket permit pool and idle-eviction table across JSON-RPC IPv4/IPv6 and Flight SQL.
    sockets: Arc<crate::sockets::Sockets>,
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
    /// Subscribes the connection to a feed.
    Follow { client: Arc<RemoteClient>, feed: Feed },
    /// Ends one of the connection's subscriptions to a feed.
    Unfollow(Feed),
}

/// The node's entries by method name, an alias under its own name, consulted before the method
/// table, which names none of them.
pub(crate) type Entries = Vec<(&'static str, Entry)>;

impl Endpoint {
    fn try_new(config: &RpcConfiguration, address: &SocketAddr) -> Result<Arc<Self>, BoxError> {
        let cors = Cors::try_new(config.cors.as_deref())?;
        Ok(Arc::new(Self {
            port: address.port(),
            hosts: matches!(cors, Cors::Listed(_)),
            cors,
            deny_unsafe: sc_rpc_server::utils::deny_unsafe(address, &config.methods),
            max_body: max_body_bytes(config.max_request_size),
            max_response: max_body_bytes(config.max_response_size),
            batch: config.batch_config,
            max_subscriptions: config.max_subs_per_conn,
            message_buffer: cast::widen_u32_to_usize(config.message_buffer_capacity),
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
        head.origin.as_ref().is_none_or(|origin| self.cors.permits(origin))
    }

    /// The headers tower-http's CORS layer adds (0.5.2 `cors/mod.rs`): a preflight's own answer,
    /// or the ones appended to an answer that passed through it.
    fn cors(&self, head: &framing::Head, buffer: &mut Vec<u8>, headers: CorsHeaders) {
        let origin = match &self.cors {
            Cors::Any => Some(&b"*"[..]),
            Cors::Listed(_) => head
                .origin
                .as_ref()
                .filter(|origin| self.cors.permits(origin))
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

    fn input_limit(&self) -> usize {
        self.max_body + framing::HEAD_BYTES
    }

    /// Whether a request or session from `peer` is rate limited: not where its address, or the
    /// trusted proxy headers' address, is whitelisted (`sc-rpc-server` `lib.rs:205-242`).
    fn limits(&self, head: &framing::Head, peer: &SocketAddr) -> bool {
        let proxy = if self.trust_proxy_headers { proxy_address(head) } else { None };
        let address = match proxy {
            Some(address) => address,
            None => peer.ip(),
        };
        !self.whitelist.iter().any(|network| network.contains(address))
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
    stream: std::net::TcpStream,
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

/// The node's bound RPC endpoints and the one root memory budget they share with the method table.
pub struct Bound {
    width: NonZero<usize>,
    addresses: Vec<SocketAddr>,
    listeners: Vec<std::net::TcpListener>,
    config: RpcConfiguration,
    budget: Arc<Budget>,
    /// The part of `budget` requests may hold.
    inputs: Arc<Budget>,
    sockets: Option<Arc<crate::sockets::Sockets>>,
}

impl Bound {
    /// Bound socket addresses for every reserved endpoint, including assigned ephemeral ports.
    #[must_use]
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// Root memory budget shared between the JSON-RPC server and Ethereum request overrides.
    #[must_use]
    pub fn budget(&self) -> &Arc<Budget> {
        &self.budget
    }

    /// Injects the serving process's pool-backed root `Budget` shared across JSON-RPC and Flight
    /// SQL, and the part of it that the requests of both may hold.
    #[must_use]
    pub fn with_budget(mut self, budget: Arc<Budget>, inputs: Arc<Budget>) -> Self {
        self.budget = budget;
        self.inputs = inputs;
        self
    }

    /// Injects the shared `Sockets` connection cap across JSON-RPC IPv4/IPv6 and Flight SQL listeners.
    #[must_use]
    pub fn with_sockets(mut self, sockets: Arc<crate::sockets::Sockets>) -> Self {
        self.sockets = Some(sockets);
        self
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
    /// Whether a caller refused unsafe methods may ask `state_queryStorage`.
    pub query_storage_rpc: bool,
    /// Method names answered directly by N's service table and forwarded by S.
    pub service_methods: Vec<String>,
    /// Maximum concurrent off-chain runtime calls allowed in the serving child, bounded by the
    /// serving stack budget.
    pub offchain_runtime_slots: NonZeroU32,
    /// The time that the chain gives a block, if it gives one.
    pub block_time: Option<Duration>,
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
            query_storage_rpc: run.query_storage_rpc.is_some(),
            service_methods: Vec::new(),
            offchain_runtime_slots,
            block_time: store.block_time()?,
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
    let serving = Serving::of(cpus, DEFAULT_QUERY_MEMORY);
    let budget = root_budget(serving.budget_bytes())?;
    Ok(Bound {
        width,
        addresses: addresses?,
        listeners,
        config: policy(config),
        budget,
        inputs: input_budget(config, serving.input_bytes())?,
        sockets: None,
    })
}

/// Bound JSON-RPC server whose threads, metrics, and endpoints are initialized and ready to start
/// accepting connections without failing.
pub struct PreparedServer {
    shared: Arc<Shared>,
    threads: Arc<[Thread]>,
    stopping: watch::Receiver<bool>,
    failed_tx: mpsc::Sender<BoxError>,
    failed_rx: mpsc::Receiver<BoxError>,
    server: Server,
    endpoints: Vec<(std::net::TcpListener, Arc<Endpoint>)>,
}

impl PreparedServer {
    /// Spawns the acceptor task for every prepared listener and returns the running server.
    pub fn start(self) -> (Server, mpsc::Receiver<BoxError>) {
        let Self { shared, threads, stopping, failed_tx, failed_rx, server, endpoints } = self;
        for (listener, endpoint) in endpoints {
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
        (server, failed_rx)
    }
}

#[derive(Debug)]
struct InputBudgetError {
    large_limit: usize,
}

impl core::fmt::Display for InputBudgetError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "RPC request completion allowance for WebSocket input exceeds the {}-byte working budget",
            self.large_limit
        )
    }
}

impl core::error::Error for InputBudgetError {}

fn max_body_bytes(megabytes: u32) -> usize {
    cast::widen_u32_to_usize(megabytes.saturating_mul(MEGABYTE))
}

/// The credit of the largest request.
fn largest_input(config: &RpcConfiguration) -> usize {
    let maximum = max_body_bytes(config.max_request_size).saturating_add(framing::HEAD_BYTES);
    input::websocket_completion(maximum)
}

/// Checks that `budget` can hold the largest request.
fn check_input(config: &RpcConfiguration, budget: &Budget) -> Result<(), BoxError> {
    let large_limit = if budget.limit() > budget::SMALL_RESERVE_BYTES {
        budget.limit() - budget::SMALL_RESERVE_BYTES
    } else {
        budget.limit()
    };
    if largest_input(config) > large_limit {
        return Err(BoxError::from(InputBudgetError { large_limit }));
    }
    Ok(())
}

/// Initializes serving-process JSON-RPC threads, metrics, and endpoints without spawning accept
/// loops yet, so callers can complete readiness handshakes before accepting client connections.
pub fn prepare_serving(
    bound: Bound,
    registry: Option<&Registry>,
    runtime: &tokio::runtime::Handle,
    rpc: crate::rpc::RemoteRpc,
    id_provider: Option<Box<dyn SubscriptionIdProvider>>,
    serving: Arc<Pool>,
    first_request: Duration,
) -> Result<PreparedServer, BoxError> {
    let Bound { width, addresses, listeners, config, budget, inputs, sockets } = bound;
    let (mut module, entries, hasher) = rpc.into_parts();
    check_input(&config, &budget)?;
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
    let maximum_connections = cast::widen_u32_to_usize(config.max_connections);
    let sockets = match sockets {
        Some(shared) => shared,
        None => crate::sockets::Sockets::shared_seeded(maximum_connections, first_request, hasher),
    };
    let eth_filters = filter_budget(&budget)?;
    #[expect(clippy::disallowed_types, reason = "the counter that `Shared::connections` declares")]
    let connections = AtomicUsize::new(0);
    let shared = Arc::new(Shared {
        width: serving.calls().available_permits(),
        pool: serving,
        budget: Budgets { root: budget, inputs },
        eth_filters,
        sockets,
        pool_exempt: Arc::new(pool_exempt),
        ids,
        node: runtime.clone(),
        connections,
        metrics,
        entries: Arc::new(entries),
    });
    let (stop, stopping) = watch::channel(false);
    let threads = spawn_threads(width, &shared, &stopping)?;
    let (failed_tx, failed_rx) = mpsc::channel(listeners.len());
    let server = Server { addresses, stop: Stopped(Arc::new(stop)), methods };
    let mut endpoints = Vec::with_capacity(listeners.len());
    // reason: each address came from the listener at the same index.
    for (listener, address) in listeners.into_iter().zip(server.listen_addrs()) {
        let endpoint = Endpoint::try_new(&config, address)?;
        endpoints.push((listener, endpoint));
    }
    Ok(PreparedServer { shared, threads, stopping, failed_tx, failed_rx, server, endpoints })
}

/// The largest answer, in whole MiB, whose SDK completion for requests of up to `request` MiB
/// fits within a third of `RESPONSE_CEILING_BYTES` (`1 GiB`), giving the fixed per-answer response
/// limit (`56 MiB` at `15 MiB` requests), the same on every machine.
pub(crate) fn answer_megabytes(request: u32) -> u32 {
    let largest = RESPONSE_CEILING_BYTES / cast::widen_u32_to_usize(MEGABYTE);
    (request..=u32::try_from(largest).expect("the allowance in MiB fits u32"))
        .rev()
        .find(|&megabytes| fits(megabytes, request))
        .unwrap_or(request)
}

/// Whether the SDK completion of answers of up to `megabytes` MiB to requests of up to `request`
/// MiB fits within a third of `RESPONSE_CEILING_BYTES`.
fn fits(megabytes: u32, request: u32) -> bool {
    crate::rpc::answer::Request::allowance(
        cast::widen_u32_to_usize(megabytes) * cast::widen_u32_to_usize(MEGABYTE),
        cast::widen_u32_to_usize(request) * cast::widen_u32_to_usize(MEGABYTE),
        crate::rpc::answer::Rendering::Sdk,
    ) <= RESPONSE_CEILING_BYTES / 3
}

/// Starts the serving threads, each with the connections it is handed over a channel.
fn spawn_threads(
    width: NonZero<usize>,
    shared: &Arc<Shared>,
    stopping: &watch::Receiver<bool>,
) -> Result<Arc<[Thread]>, BoxError> {
    let mut threads = Vec::with_capacity(width.get());
    let nice = shukuzo_platform::process::thread_nice()?;
    for index in 0..width.get() {
        let (sender, receiver) = mpsc::channel(ACCEPT_BACKLOG);
        #[expect(clippy::disallowed_types, reason = "the count that `Thread::open` declares")]
        let open = Arc::new(AtomicUsize::new(0));
        threads.push(Thread { sender, open: Arc::clone(&open) });
        let worker = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        let shared = Arc::clone(shared);
        let stopping = stopping.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "each serving thread polls its assigned connections and their deadlines"
        )]
        let _ = std::thread::Builder::new()
            .name(format!("shukuzo-rpc-{index}"))
            .stack_size(budget::THREAD_STACK_BYTES)
            .spawn(move || {
                // reason: only on Linux does a thread start with the nice value of its starter.
                shukuzo_platform::process::renice_thread(nice)
                    .expect("a thread can keep its priority");
                serve(&worker, receiver, &shared, &stopping);
            })?;
    }
    Ok(Arc::<[Thread]>::from(threads))
}

/// Spawns the acceptor of one bound endpoint, reporting any failure or panic on `failed`.
fn serve_endpoint(
    shared: &Arc<Shared>,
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
        Arc::clone(shared),
        Arc::downgrade(methods),
        Arc::clone(threads),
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

/// Frontier's identifier format for every subscription on the server.
#[derive(Debug)]
struct EthereumIds;

impl IdProvider for EthereumIds {
    fn next_id(&self) -> jsonrpsee::types::SubscriptionId<'static> {
        jsonrpsee::types::SubscriptionId::from(format!(
            "0x{:0width$x}",
            rand::random::<u128>(),
            width = 2 * ID_LENGTH,
        ))
    }
}

impl Shared {
    pub(crate) async fn replace(
        &self,
        address: &IpAddr,
        stopping: &mut watch::Receiver<bool>,
    ) -> Option<crate::sockets::Socket> {
        tokio::select! {
            biased;
            _ = stopping.wait_for(|stopped| *stopped) => None,
            socket = self.sockets.admit_or_replace(address) => socket,
        }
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
    shared: Arc<Shared>,
    methods: Weak<Methods>,
    threads: Arc<[Thread]>,
    mut stopping: watch::Receiver<bool>,
) -> Result<(), BoxError> {
    let listener = TcpListener::from_std(listener)?;
    // Bound: one socket per accept until stop, loss of methods or a closed receiver.
    loop {
        let (stream, peer) = tokio::select! {
            _ = stopping.wait_for(|stopped| *stopped) => break,
            accepted = listener::accept_with(
                &listener,
                listener::SendCap::Lowat(listener::SOCKET_BUFFER_BYTES),
            ) => accepted,
        };
        let Some(methods) = methods.upgrade() else { break };
        let socket = match shared.sockets.admit() {
            Some(socket) => socket,
            None => match shared.replace(&peer.ip(), &mut stopping).await {
                Some(socket) => socket,
                None => {
                    if let Some(metrics) = &shared.metrics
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
        // The thread that serves the socket polls it.
        let Ok(stream) = stream.into_std() else { continue };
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

/// Polls the thread's connections, their sockets and timers.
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
            let Ok(stream) = TcpStream::from_std(accepted.stream) else { continue };
            drop(tokio::task::spawn_local(
                connection::Connection {
                    read: input::Buffer::default(),
                    output: connection::Output::new(&shared.budget.root),
                    endpoint: accepted.endpoint,
                    shared: Arc::clone(shared),
                    methods: accepted.methods,
                    peer: accepted.peer,
                    stop: stopping.clone(),
                    parking: crate::sockets::idle::Parking::default(),
                    socket: accepted.socket,
                    stream,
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
