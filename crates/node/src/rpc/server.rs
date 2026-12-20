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
use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use sc_rpc_api::DenyUnsafe;
use sc_rpc_server::{IpNetwork, RpcEndpoint, SubscriptionIdProvider};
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

/// A point read: it parses its params and writes its JSON result to the output up to the
/// buffer length limit, or refuses the call with an error.
pub(crate) type Point = Arc<
    dyn Fn(jsonrpsee::types::Params<'_>, &mut Vec<u8>, usize) -> Result<(), crate::rpc::RpcError>
        + Send
        + Sync,
>;

/// A method the node answers below the method table.
pub(crate) enum Entry {
    /// One lookup, answered where the call arrives; a list of block numbers runs on the blocking
    /// pool.
    Point(Point),
    /// A key enumeration, written on the blocking pool through the answer budget.
    Native(Arc<crate::rpc::answer::Producer>),
}

/// The node's entries by method name, an alias under its own name, consulted before the method
/// table, which names none of them.
pub(crate) type Entries = Vec<(&'static str, Entry)>;

impl Endpoint {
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

    /// Live method table served by this server.
    #[must_use]
    pub fn methods(&self) -> &Arc<Methods> {
        &self.methods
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
    endpoints: Vec<EndpointListener>,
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
        self.endpoints.into_iter().map(|item| item.listener).collect()
    }
}

const RPC_METHODS_AUTO: u8 = 0;
const RPC_METHODS_SAFE: u8 = 1;
const RPC_METHODS_UNSAFE: u8 = 2;

const BATCH_DISABLED: u8 = 0;
const BATCH_BOUNDED: u8 = 1;
const BATCH_UNBOUNDED: u8 = 2;

const CHAIN_TYPE_DEVELOPMENT: u8 = 0;
const CHAIN_TYPE_LOCAL: u8 = 1;
const CHAIN_TYPE_LIVE: u8 = 2;
const CHAIN_TYPE_CUSTOM: u8 = 3;

const SERVING_FLAG_TRUST_PROXY_HEADERS: u8 = 1 << 0;
const SERVING_FLAG_ARCHIVE: u8 = 1 << 1;
const SERVING_FLAG_WARP_SYNC_CHECKPOINT_RPC: u8 = 1 << 2;
const SERVING_FLAG_MANUAL_SEAL: u8 = 1 << 3;
const SERVING_FLAG_LOG_COLORED: u8 = 1 << 4;

/// ANSI color policy forwarded from the node's logging configuration into the serving child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogColor {
    /// Emit ANSI escape sequences when stderr is a terminal and `NO_COLOR` is unset.
    Colored,
    /// Emit plain text without ANSI escape sequences.
    Plain,
}

#[derive(Decode, Encode)]
struct WireServingConfiguration {
    methods: u8,
    max_connections: u32,
    cors: Option<Vec<String>>,
    max_request_size: u32,
    max_response_size: u32,
    max_subs_per_conn: u32,
    port: u16,
    message_buffer_capacity: u32,
    batch_mode: u8,
    batch_limit: u32,
    rate_limit: Option<u32>,
    rate_limit_whitelisted_ips: Vec<String>,
    flags: u8,
    impl_name: String,
    impl_version: String,
    chain_id: String,
    chain_name: String,
    chain_type_tag: u8,
    chain_type_custom: Option<String>,
    chain_properties: Vec<u8>,
    offchain_runtime_slots: u32,
    filter_seed: [u64; 2],
    hasher_seed: u64,
    log_directives: Vec<String>,
}

/// Static node configuration encoded into the serving-child bootstrap payload so `N` remains the
/// single home of every RPC, chain-identity, and runtime policy parameter.
#[derive(Debug)]
pub struct ServingConfiguration {
    /// Operator-configured JSON-RPC listener limits and CORS/unsafe policies.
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
    /// Whether archive state and blocks are retained (enables `archive_v1_*`).
    pub is_archive: bool,
    /// Whether `grandpa_genRecoveryWarpSyncCheckpoint` is mounted.
    pub warp_sync_checkpoint_rpc: bool,
    /// Whether `--sealing` manual-seal RPC methods are mounted.
    pub manual_seal: bool,
    /// Maximum concurrent off-chain runtime calls (`executor.max_runtime_instances`).
    pub offchain_runtime_slots: u32,
    /// Per-process seed obfuscating Ethereum filter identifiers.
    pub filter_seed: [u64; 2],
    /// Per-process seed for the memo hash table.
    pub hasher_seed: u64,
    /// Explicit `--log` directives forwarded to the serving child's tracing filter.
    pub log_directives: Vec<String>,
    /// ANSI color policy forwarded to the serving child's tracing formatter.
    pub log_color: LogColor,
}

impl ServingConfiguration {
    /// Captures the node's static RPC, chain-identity, pruning, and runtime policy settings for
    /// delivery to the serving child.
    pub fn try_from_node(
        config: &sc_service::Configuration,
        run: &crate::cli::Run,
        log: &crate::cli::Log,
        store: &shukuzo_store::Store,
        filter_seed: [u64; 2],
        hasher_seed: u64,
    ) -> Result<Self, BoxError> {
        let chain_properties = serde_json::to_vec(&config.chain_spec.properties())?;
        let pruning = store.pruning();
        let is_archive = pruning.states.is_none() && pruning.blocks.is_none();
        let offchain_runtime_slots =
            u32::try_from(config.executor.max_runtime_instances).unwrap_or(1);
        let log_directives =
            log.directives.iter().map(|directive| format!("{directive}")).collect();
        let log_color = if log.colored { LogColor::Colored } else { LogColor::Plain };
        Ok(Self {
            rpc: RpcConfiguration {
                addr: None,
                methods: config.rpc.methods,
                max_connections: config.rpc.max_connections,
                cors: config.rpc.cors.clone(),
                max_request_size: config.rpc.max_request_size,
                max_response_size: config.rpc.max_response_size,
                id_provider: None,
                max_subs_per_conn: config.rpc.max_subs_per_conn,
                port: config.rpc.port,
                message_buffer_capacity: config.rpc.message_buffer_capacity,
                batch_config: config.rpc.batch_config,
                rate_limit: config.rpc.rate_limit,
                rate_limit_whitelisted_ips: config.rpc.rate_limit_whitelisted_ips.clone(),
                rate_limit_trust_proxy_headers: config.rpc.rate_limit_trust_proxy_headers,
            },
            impl_name: config.impl_name.clone(),
            impl_version: config.impl_version.clone(),
            chain_id: String::from(config.chain_spec.id()),
            chain_name: String::from(config.chain_spec.name()),
            chain_type: config.chain_spec.chain_type(),
            chain_properties,
            is_archive,
            warp_sync_checkpoint_rpc: run.warp_sync_checkpoint_rpc.is_some(),
            manual_seal: run.sealing.is_some(),
            offchain_runtime_slots,
            filter_seed,
            hasher_seed,
            log_directives,
            log_color,
        })
    }

    /// Decodes the node's bootstrap serving configuration inside the serving child.
    pub fn decode(mut bytes: &[u8]) -> Result<Self, BoxError> {
        let wire = WireServingConfiguration::decode_all(&mut bytes)?;
        let rpc = decode_rpc_configuration(&wire)?;
        let chain_type = decode_chain_type(wire.chain_type_tag, wire.chain_type_custom)?;
        let log_color = if (wire.flags & SERVING_FLAG_LOG_COLORED) != 0 {
            LogColor::Colored
        } else {
            LogColor::Plain
        };
        Ok(Self {
            rpc,
            impl_name: wire.impl_name,
            impl_version: wire.impl_version,
            chain_id: wire.chain_id,
            chain_name: wire.chain_name,
            chain_type,
            chain_properties: wire.chain_properties,
            is_archive: (wire.flags & SERVING_FLAG_ARCHIVE) != 0,
            warp_sync_checkpoint_rpc: (wire.flags & SERVING_FLAG_WARP_SYNC_CHECKPOINT_RPC) != 0,
            manual_seal: (wire.flags & SERVING_FLAG_MANUAL_SEAL) != 0,
            offchain_runtime_slots: wire.offchain_runtime_slots,
            filter_seed: wire.filter_seed,
            hasher_seed: wire.hasher_seed,
            log_directives: wire.log_directives,
            log_color,
        })
    }

    /// Serializes this bootstrap configuration for delivery over the serving-child bootstrap pipe.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let methods = match self.rpc.methods {
            sc_service::config::RpcMethods::Auto => RPC_METHODS_AUTO,
            sc_service::config::RpcMethods::Safe => RPC_METHODS_SAFE,
            sc_service::config::RpcMethods::Unsafe => RPC_METHODS_UNSAFE,
        };
        let (batch_mode, batch_limit) = match self.rpc.batch_config {
            RpcBatchRequestConfig::Disabled => (BATCH_DISABLED, 0),
            RpcBatchRequestConfig::Limit(limit) => (BATCH_BOUNDED, limit),
            RpcBatchRequestConfig::Unlimited => (BATCH_UNBOUNDED, 0),
        };
        let (chain_type_tag, chain_type_custom) = match &self.chain_type {
            ChainType::Development => (CHAIN_TYPE_DEVELOPMENT, None),
            ChainType::Local => (CHAIN_TYPE_LOCAL, None),
            ChainType::Live => (CHAIN_TYPE_LIVE, None),
            ChainType::Custom(name) => (CHAIN_TYPE_CUSTOM, Some(name.clone())),
        };
        let mut flags: u8 = 0;
        if self.rpc.rate_limit_trust_proxy_headers {
            flags |= SERVING_FLAG_TRUST_PROXY_HEADERS;
        }
        if self.is_archive {
            flags |= SERVING_FLAG_ARCHIVE;
        }
        if self.warp_sync_checkpoint_rpc {
            flags |= SERVING_FLAG_WARP_SYNC_CHECKPOINT_RPC;
        }
        if self.manual_seal {
            flags |= SERVING_FLAG_MANUAL_SEAL;
        }
        if matches!(self.log_color, LogColor::Colored) {
            flags |= SERVING_FLAG_LOG_COLORED;
        }
        WireServingConfiguration {
            methods,
            max_connections: self.rpc.max_connections,
            cors: self.rpc.cors.clone(),
            max_request_size: self.rpc.max_request_size,
            max_response_size: self.rpc.max_response_size,
            max_subs_per_conn: self.rpc.max_subs_per_conn,
            port: self.rpc.port,
            message_buffer_capacity: self.rpc.message_buffer_capacity,
            batch_mode,
            batch_limit,
            rate_limit: self.rpc.rate_limit.map(NonZeroU32::get),
            rate_limit_whitelisted_ips: self
                .rpc
                .rate_limit_whitelisted_ips
                .iter()
                .map(|network| format!("{network}"))
                .collect(),
            flags,
            impl_name: self.impl_name.clone(),
            impl_version: self.impl_version.clone(),
            chain_id: self.chain_id.clone(),
            chain_name: self.chain_name.clone(),
            chain_type_tag,
            chain_type_custom,
            chain_properties: self.chain_properties.clone(),
            offchain_runtime_slots: self.offchain_runtime_slots,
            filter_seed: self.filter_seed,
            hasher_seed: self.hasher_seed,
            log_directives: self.log_directives.clone(),
        }
        .encode()
    }

    /// Reconstructs the node's logging configuration for the serving child.
    pub fn log(&self) -> Result<crate::cli::Log, BoxError> {
        let mut directives = Vec::with_capacity(self.log_directives.len());
        for directive in &self.log_directives {
            directives.push(directive.parse()?);
        }
        Ok(crate::cli::Log { directives, colored: matches!(self.log_color, LogColor::Colored) })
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

fn decode_rpc_configuration(wire: &WireServingConfiguration) -> Result<RpcConfiguration, BoxError> {
    let methods = match wire.methods {
        RPC_METHODS_AUTO => sc_service::config::RpcMethods::Auto,
        RPC_METHODS_SAFE => sc_service::config::RpcMethods::Safe,
        RPC_METHODS_UNSAFE => sc_service::config::RpcMethods::Unsafe,
        _ => {
            return Err(BoxError::from(parity_scale_codec::Error::from("invalid RPC methods tag")));
        }
    };
    let batch_config = match wire.batch_mode {
        BATCH_DISABLED => RpcBatchRequestConfig::Disabled,
        BATCH_BOUNDED => RpcBatchRequestConfig::Limit(wire.batch_limit),
        BATCH_UNBOUNDED => RpcBatchRequestConfig::Unlimited,
        _ => {
            return Err(BoxError::from(parity_scale_codec::Error::from("invalid RPC batch tag")));
        }
    };
    let rate_limit = match wire.rate_limit {
        Some(limit) => {
            let Some(nonzero) = NonZeroU32::new(limit) else {
                return Err(BoxError::from(parity_scale_codec::Error::from("zero RPC rate limit")));
            };
            Some(nonzero)
        }
        None => None,
    };
    let mut whitelist = Vec::with_capacity(wire.rate_limit_whitelisted_ips.len());
    for entry in &wire.rate_limit_whitelisted_ips {
        whitelist.push(entry.parse::<IpNetwork>()?);
    }
    Ok(RpcConfiguration {
        addr: None,
        methods,
        max_connections: wire.max_connections,
        cors: wire.cors.clone(),
        max_request_size: wire.max_request_size,
        max_response_size: wire.max_response_size,
        id_provider: None,
        max_subs_per_conn: wire.max_subs_per_conn,
        port: wire.port,
        message_buffer_capacity: wire.message_buffer_capacity,
        batch_config,
        rate_limit,
        rate_limit_whitelisted_ips: whitelist,
        rate_limit_trust_proxy_headers: (wire.flags & SERVING_FLAG_TRUST_PROXY_HEADERS) != 0,
    })
}

fn decode_chain_type(tag: u8, custom: Option<String>) -> Result<ChainType, BoxError> {
    match tag {
        CHAIN_TYPE_DEVELOPMENT => Ok(ChainType::Development),
        CHAIN_TYPE_LOCAL => Ok(ChainType::Local),
        CHAIN_TYPE_LIVE => Ok(ChainType::Live),
        CHAIN_TYPE_CUSTOM => {
            let Some(name) = custom else {
                return Err(BoxError::from(parity_scale_codec::Error::from(
                    "missing custom chain type name",
                )));
            };
            Ok(ChainType::Custom(name))
        }
        _ => Err(BoxError::from(parity_scale_codec::Error::from("invalid chain type tag"))),
    }
}

/// One JSON-RPC endpoint and its listener.
struct EndpointListener {
    endpoint: RpcEndpoint,
    listener: std::net::TcpListener,
    address: SocketAddr,
}

const _: () = assert!(
    size_of::<EndpointListener>()
        == (size_of::<RpcEndpoint>()
            + size_of::<std::net::TcpListener>()
            + size_of::<SocketAddr>())
        .next_multiple_of(align_of::<EndpointListener>()),
    "the endpoint, socket and address fill EndpointListener up to alignment padding"
);

fn endpoint_for(config: &RpcConfiguration, listen_addr: &SocketAddr) -> RpcEndpoint {
    RpcEndpoint {
        listen_addr: *listen_addr,
        is_optional: false,
        retry_random_port: false,
        batch_config: config.batch_config,
        max_connections: config.max_connections,
        max_payload_in_mb: config.max_request_size,
        max_payload_out_mb: config.max_response_size,
        max_subscriptions_per_connection: config.max_subs_per_conn,
        max_buffer_capacity_per_connection: config.message_buffer_capacity,
        rate_limit: config.rate_limit,
        rate_limit_trust_proxy_headers: config.rate_limit_trust_proxy_headers,
        rate_limit_whitelisted_ips: config.rate_limit_whitelisted_ips.clone(),
        cors: config.cors.clone(),
        rpc_methods: config.methods,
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
    let mut bound = Vec::with_capacity(listeners.len());
    let mut addresses = Vec::with_capacity(listeners.len());
    for listener in listeners {
        let address = listener.local_addr()?;
        let endpoint = endpoint_for(config, &address);
        addresses.push(address);
        bound.push(EndpointListener { endpoint, listener, address });
    }
    if bound.is_empty() {
        // plainstyle-allow(io-error-constructor): a bind variant would change the boxed `AddrNotAvailable`.
        return Err(BoxError::from(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "No listen address was successfully bound",
        )));
    }
    let width = crate::rpc::serving_width(cpus);
    Ok(Bound { width, addresses, endpoints: bound, input: input()? })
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
    let Bound { width, addresses: _, endpoints, input } = bound;
    let (mut module, entries) = rpc.into_parts();
    for listener in &endpoints {
        let maximum =
            widen(listener.endpoint.max_payload_in_mb) * widen(MEGABYTE) + framing::HEAD_BYTES;
        if input::websocket_completion(maximum) > INPUT_BYTES {
            // plainstyle-allow(io-error-constructor): a configuration variant would change the boxed `InvalidInput`.
            return Err(BoxError::from(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "RPC request completion allowance for WebSocket input exceeds the node's 536870912-byte input ceiling",
            )));
        }
    }
    let pool_exempt = match module.extensions_mut().remove::<crate::rpc::answer::PoolExempt>() {
        Some(pool_exempt) => pool_exempt,
        None => crate::rpc::answer::PoolExempt::default(),
    };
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
        answer_slots: Arc::new(Semaphore::new(answer_slots(&endpoints))),
        pool_exempt: Arc::new(pool_exempt),
        ids,
        node: runtime.clone(),
        connections,
        metrics,
        entries: Arc::new(entries),
    });
    let (stop, stopping) = watch::channel(false);
    let threads = spawn_threads(width, &endpoints, &shared, &stopping)?;
    let (failed_tx, failed_rx) = mpsc::channel(endpoints.len().max(1));
    let mut addresses = Vec::with_capacity(endpoints.len());
    for item in endpoints {
        addresses.push(item.address);
        let maximum = widen(item.endpoint.max_connections);
        let sockets = crate::sockets::Sockets::new(maximum, first_request);
        serve_endpoint(&shared, &methods, &threads, &stopping, &failed_tx, item, sockets)?;
    }
    Ok((Server { addresses, stop: Stopped(Arc::new(stop)), methods }, failed_rx))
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
fn answer_slots(bound: &[EndpointListener]) -> usize {
    let completion = bound
        .iter()
        .map(|bound| {
            crate::rpc::answer::Request::allowance(
                widen(bound.endpoint.max_payload_out_mb) * widen(MEGABYTE),
                widen(bound.endpoint.max_payload_in_mb) * widen(MEGABYTE),
                crate::rpc::answer::Rendering::Sdk,
            )
        })
        .max()
        .expect("at least one bound JSON-RPC endpoint");
    let slots = ANSWER_BYTES.saturating_sub(completion) / crate::rpc::answer::SMALL_BYTES;
    assert!(
        slots > 0,
        "JSON-RPC answer memory: --rpc-max-request-size and --rpc-max-response-size exceed the shared answer allowance"
    );
    slots
}

/// Starts the serving threads, each with the connections it is handed over a channel.
fn spawn_threads(
    width: NonZero<usize>,
    bound: &[EndpointListener],
    shared: &Arc<Shared>,
    stopping: &watch::Receiver<bool>,
) -> Result<Arc<[Thread]>, BoxError> {
    let mut threads = Vec::with_capacity(width.get());
    let backlog =
        bound.iter().map(|bound| widen(bound.endpoint.max_connections)).sum::<usize>().max(1);
    for index in 0..width.get() {
        let (sender, receiver) = mpsc::channel(backlog);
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
    item: EndpointListener,
    sockets: crate::sockets::Sockets,
) -> Result<(), BoxError> {
    let EndpointListener { endpoint, listener, address } = item;
    let cors = match endpoint.cors {
        Some(origins) => Cors::Listed(
            origins.into_iter().map(http::HeaderValue::try_from).collect::<Result<Vec<_>, _>>()?,
        ),
        None => Cors::Any,
    };
    let endpoint = Arc::new(Endpoint {
        port: address.port(),
        hosts: matches!(cors, Cors::Listed(_)),
        cors,
        deny_unsafe: sc_rpc_server::utils::deny_unsafe(&address, &endpoint.rpc_methods),
        max_body: widen(endpoint.max_payload_in_mb.saturating_mul(MEGABYTE)),
        max_response: widen(endpoint.max_payload_out_mb.saturating_mul(MEGABYTE)),
        batch: endpoint.batch_config,
        max_subscriptions: endpoint.max_subscriptions_per_connection,
        message_buffer: widen(endpoint.max_buffer_capacity_per_connection),
        sockets,
        idle: idle::Idle::default(),
        rate_limit: endpoint.rate_limit,
        trust_proxy_headers: endpoint.rate_limit_trust_proxy_headers,
        whitelist: endpoint.rate_limit_whitelisted_ips,
    });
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
            Ok(Err(error)) => BoxError::from(error),
            Err(_) => BoxError::from("task `json-rpc` panicked"),
        };
        // reason: the server may already be stopping with the failure receiver dropped.
        drop(failed.try_send(error));
    }));
    Ok(())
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
) -> std::io::Result<()> {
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
        if thread.sender.send(accepted).await.is_err() {
            break;
        }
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
