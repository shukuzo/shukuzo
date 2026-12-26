//! The command line: the node's options, the Substrate node options the node decides itself, and
//! the commands that read a store or a running node.
//!
//! A bare `shukuzo` follows Finney from its built-in chain spec. An option exists only for what
//! the node cannot know: the chain, where data and the keystore live, how much history to keep,
//! how it syncs, who may connect and at what rate, ports, peers, the peer key and what to log.
//! Every other Substrate node option is accepted with its values, which are never read, and named
//! once at start, or refused with what to do (`options::DECIDED`).

pub mod logging;
pub mod maintenance;
pub mod options;
pub mod output;
pub mod proof;
pub mod pruning;
pub mod query;
pub mod status;
pub mod stop;

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::num::{NonZeroU32, NonZeroUsize};
use core::{error, fmt};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Read as _;
use std::path::PathBuf;

use sc_chain_spec::GetExtension;
use sc_network::config::{
    MultiaddrWithPeerId, NetworkBackendType, NetworkConfiguration, NodeKeyConfig,
    NonReservedPeerMode, Secret, SetConfig, SyncMode, TransportConfig,
};
use sc_network::multiaddr::Protocol;
use sc_service::config::{
    BasePath, DatabaseSource, ExecutorConfiguration, IpNetwork, KeystoreConfig, Multiaddr,
    OffchainWorkerConfig, PrometheusConfig, RpcBatchRequestConfig, RpcConfiguration, RpcEndpoint,
    RpcMethods, TelemetryEndpoints, WasmExecutionMethod, WasmtimeInstantiationStrategy,
};
use sc_service::{
    BlocksPruning, ChainSpec, ChainType, Configuration, GenericChainSpec, NoExtension, Properties,
    Role, TracingReceiver, TransactionPoolOptions,
};
use shukuzo_core::block::Block;
use shukuzo_core::merkle::Entry;
use shukuzo_store::chain::input::Input;
use sp_core::crypto::{SecretString, Zeroize as _};
use sp_core::storage::Storage;
use sp_runtime::BuildStorage;
use sp_runtime::generic::BlockId;
use tracing_subscriber::filter::Directive;

/// Finney's raw chain spec, Subtensor's `chainspecs/raw_spec_finney.json`, zstd-compressed, the
/// default without `--chain` or `--dev`.
#[expect(
    clippy::large_include_file,
    reason = "Finney is the chain a bare command follows, and its raw spec holds its genesis state"
)]
const FINNEY: &[u8] = include_bytes!("../../../vectors/chain/finney/source.json.zst");

/// The test network's raw chain spec, zstd-compressed: Subtensor's
/// `chainspecs/raw_spec_testfinney.json` with an id of its own, so both networks fit under one base
/// path, and a `grandpaWarpSyncCheckpoint` at block 5,534,451.
const TEST_FINNEY: &[u8] = include_bytes!("../../../vectors/chain/test-finney/source.json.zst");

/// The standard runtime shared by the pinned development and local specs.
#[expect(clippy::large_include_file, reason = "the local presets share one embedded runtime")]
const LOCAL_RUNTIME: &[u8] = include_bytes!("../../../vectors/chain/local/runtime.wasm");

/// The largest keystore password file read, in bytes.
const MAX_PASSWORD_BYTES: u64 = 64 << 10;

/// The exit status of a command line the node does not take, as the SDK's parser exits.
pub const USAGE: u8 = 2;

/// `check-store`'s exit status where redb found damage and repaired it: apart from a clean pass's
/// 0, a failure's 1, a usage error's 2 and an interrupted command's 130.
pub const REPAIRED: u8 = 3;

/// Default number of client connections on a host with room for them.
pub const RPC_MAX_CONNECTIONS: u32 = shukuzo_workers::budget::MOST_CONNECTIONS;

/// Default number of subscriptions per JSON-RPC connection.
pub const RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION: u32 = 10_000;

/// The largest JSON-RPC request, in MiB: the SDK's default (sc-cli `RPC_DEFAULT_MAX_REQUEST_SIZE_MB`).
pub const RPC_MAX_REQUEST_MEGABYTES: u32 = 15;

/// The messages each JSON-RPC connection buffers: the SDK's default (sc-cli
/// `RPC_DEFAULT_MESSAGE_CAPACITY_PER_CONN`).
const RPC_MESSAGE_BUFFER: u32 = 64;

/// The blocks a block request asks for, and the most it may ask.
///
/// It is the SDK block request handler's crate-private `MAX_BLOCKS_IN_RESPONSE`
/// (`block_request_handler.rs:61`), which it applies to any request asking for more.
pub const MAX_BLOCKS_PER_REQUEST: u32 = 128;

/// The default ports: the SDK's peer-to-peer, JSON-RPC and Prometheus ports, and Flight SQL's.
const P2P_PORT: u16 = 30333;
pub(crate) const RPC_PORT: u16 = 9944;
const PROMETHEUS_PORT: u16 = 9615;
pub const FLIGHT_PORT: u16 = 8815;

/// A local HTTP URI for `port` on `127.0.0.1`.
pub(crate) fn localhost_uri(port: u16) -> url::Url {
    url::Url::parse(&format!("http://127.0.0.1:{port}")).expect("a localhost port URI parses")
}

/// The SDK's peer slots (`network_params.rs:97-120`): outgoing, incoming full and incoming light
/// peers, and the peers asked for an announced block.
const OUT_PEERS: u32 = 8;
const IN_PEERS: u32 = 32;
const IN_PEERS_LIGHT: u32 = 100;
const PARALLEL_DOWNLOADS: u32 = 5;

/// The SDK's Kademlia replication factor (`network_params.rs:146`).
const KADEMLIA_REPLICATION: NonZeroUsize = NonZeroUsize::new(20).unwrap();

/// The SDK's database cache, in MiB, which the configuration states and the store does not read.
const SDK_DATABASE_CACHE: usize = 1024;

/// Concurrent runtime calls admitted across all runtimes, matching sc-cli's default per-runtime
/// count (`RuntimeParams`, 8), with one slot reserved for on-chain work.
const HEAD_INSTANCES: usize = 8;
/// Linked runtimes kept by the executor: the head's, and the other side of an upgrade.
const RUNTIME_CACHE: u8 = 2;

/// The data directory's names for the peer key and the keystore, as the SDK's node names them.
const NETWORK_DIRECTORY: &str = "network";
const NODE_KEY_FILE: &str = "secret_ed25519";
const KEYSTORE_DIRECTORY: &str = "keystore";

/// The browser origins a localhost listener allows: the SDK's defaults (`rpc_params.rs:200-215`).
const LOCAL_ORIGINS: [&str; 5] = [
    "http://localhost:*",
    "http://127.0.0.1:*",
    "https://localhost:*",
    "https://127.0.0.1:*",
    "https://polkadot.js.org",
];

/// One parsed command line.
#[derive(Debug)]
pub struct Cli {
    pub command: Command,
    pub log: Log,
    /// The Substrate node options given whose answer the node decides itself, once each, in the
    /// order given.
    pub decided: Vec<&'static str>,
}

/// What a command line asks for.
#[derive(Debug)]
pub enum Command {
    /// Run the node.
    Run(Box<Run>),
    /// A spec, key or database operation on the selected chain.
    Maintain { location: Location, action: maintenance::Action },
    /// Run SQL against the running node or a stopped store.
    Query(query::Query),
    /// Write a state proof.
    Prove(proof::Prove),
    /// Verify a state proof.
    Verify(proof::Verify),
    /// Print the running node's chain and store.
    Status(status::Status),
    /// Check a stopped store's databases.
    CheckStore(Location),
    /// Print this usage text.
    Help(&'static str),
    /// Print the version.
    Version,
}

/// What the node logs: `--log` directives and terminal colour, which every command takes.
#[derive(Debug)]
pub struct Log {
    pub directives: Vec<Directive>,
    pub colored: bool,
}

/// The chain a command follows or reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Chain {
    /// Finney, from the spec built into the binary.
    Finney,
    /// Bittensor's test network, from the spec built into the binary.
    TestFinney,
    Dev,
    Local,
    /// The chain spec in this file.
    File(PathBuf),
}

/// Where a node keeps its data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Directory {
    /// The platform's data directory for `shukuzo`.
    Default,
    /// This directory.
    Path(PathBuf),
    /// A new temporary directory, removed when the node stops.
    Temporary,
}

/// A stopped store: its chain and base path.
#[derive(Debug, Clone)]
pub struct Location {
    pub chain: Chain,
    pub base: Option<PathBuf>,
}

/// The interfaces a server listens on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interfaces {
    /// Localhost alone.
    Localhost,
    /// Every interface.
    All,
}

/// Which peers the node connects to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Peers {
    /// Any peer it finds.
    Any,
    /// Its reserved peers alone.
    Reserved,
}

/// Whether the node serves Prometheus metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metrics {
    Served,
    Off,
}

/// The node's peer key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeKey {
    /// The key file in the chain's `network` directory, created when absent.
    Default,
    /// This key file, created when absent.
    File(PathBuf),
    /// This hex-encoded ed25519 secret.
    Secret(String),
}

/// Allowed JSON-RPC browser origins (`--rpc-cors`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cors {
    /// Every origin (`all` or `*`).
    All,
    /// These listed origins.
    Listed(Vec<String>),
}

/// JSON-RPC rate limiting: per-connection calls per minute, exempted networks and proxy trust.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimit {
    pub calls_per_minute: Option<NonZeroU32>,
    pub whitelisted_ips: Vec<IpNetwork>,
    pub trust_proxy_headers: bool,
}

/// The keystore password (`--password` or `--password-filename`).
pub enum Password {
    /// No password.
    None,
    /// A password given on the command line.
    Given(SecretString),
    /// A file holding the password.
    File(PathBuf),
}

impl fmt::Debug for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Password(<redacted>)")
    }
}

/// The node's keystore location and password.
#[derive(Debug)]
pub struct Keystore {
    pub path: Option<PathBuf>,
    pub password: Password,
}

/// The block trigger selected instead of Aura.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sealing {
    Manual,
    Instant,
    Interval(core::num::NonZeroU64),
}

/// Only JSON-RPC requires its default port to be free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ports {
    pub p2p: Option<u16>,
    pub rpc: u16,
    pub flight: Option<u16>,
    pub prometheus: Option<u16>,
}

/// Whether the node runs the GRANDPA finality voter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grandpa {
    Enabled,
    Disabled,
}

/// Which addresses Kademlia DHT discovery admits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discovery {
    Global,
    Local,
}

/// The service command: what the node cannot know about where and how it follows the chain.
#[derive(Debug)]
pub struct Run {
    pub chain: Chain,
    pub base: Directory,
    pub pruning: pruning::Retention,
    /// Who may read the chain from this node: JSON-RPC and Flight SQL.
    pub rpc: Interfaces,
    pub rpc_methods: RpcMethods,
    /// `--rpc-max-connections`; without it the memory plan sizes the limit.
    pub rpc_max_connections: Option<NonZeroU32>,
    pub rpc_max_subscriptions_per_connection: u32,
    pub warp_sync_checkpoint_rpc: Option<()>,
    pub query_storage_rpc: Option<()>,
    pub cors: Option<Cors>,
    pub rate_limit: RateLimit,
    /// Who may read the node's metrics.
    pub prometheus: Interfaces,
    pub metrics: Metrics,
    pub ports: Ports,
    /// Peer-to-peer listen addresses in place of `ports.p2p`'s.
    pub listen: Vec<Multiaddr>,
    pub public: Vec<Multiaddr>,
    pub bootnodes: Vec<MultiaddrWithPeerId>,
    pub reserved: Vec<MultiaddrWithPeerId>,
    pub peers: Peers,
    pub node_key: NodeKey,
    pub keystore: Keystore,
    pub sync: Option<SyncMode>,
    pub validator: bool,
    pub dev_key: Option<&'static str>,
    pub grandpa: Grandpa,
    pub force_authoring: bool,
    pub sealing: Option<(Sealing, String)>,
    pub name: Option<String>,
    pub discovery: Discovery,
    pub mdns: bool,
    pub offchain_worker: Option<bool>,
    pub query_memory: Option<usize>,
}

impl Run {
    /// A bare command's: Finney, the default data directory and ports, the SDK's retention.
    pub const DEFAULT: Self = Self {
        chain: Chain::Finney,
        base: Directory::Default,
        pruning: pruning::Retention { states: None, blocks: None },
        rpc: Interfaces::Localhost,
        rpc_methods: RpcMethods::Auto,
        rpc_max_connections: None,
        rpc_max_subscriptions_per_connection: RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION,
        warp_sync_checkpoint_rpc: None,
        query_storage_rpc: None,
        cors: None,
        rate_limit: RateLimit {
            calls_per_minute: None,
            whitelisted_ips: Vec::new(),
            trust_proxy_headers: false,
        },
        prometheus: Interfaces::Localhost,
        metrics: Metrics::Served,
        ports: Ports { p2p: None, rpc: RPC_PORT, flight: None, prometheus: None },
        listen: Vec::new(),
        public: Vec::new(),
        bootnodes: Vec::new(),
        reserved: Vec::new(),
        peers: Peers::Any,
        node_key: NodeKey::Default,
        keystore: Keystore { path: None, password: Password::None },
        sync: None,
        validator: false,
        dev_key: None,
        grandpa: Grandpa::Enabled,
        force_authoring: false,
        sealing: None,
        name: None,
        discovery: Discovery::Global,
        mdns: true,
        offchain_worker: None,
        query_memory: None,
    };

    /// Sealing and development keys both imply authoring.
    pub const fn role(&self) -> Role {
        if self.validator || self.dev_key.is_some() || self.sealing.is_some() {
            Role::Authority
        } else {
            Role::Full
        }
    }

    /// The network configuration and genesis read from the same spec.
    pub fn load(
        &self,
        handle: tokio::runtime::Handle,
        wasm: Option<&std::ffi::OsStr>,
    ) -> Result<(Configuration, Input), ConfigurationError> {
        let document = self.chain.document(wasm)?;
        let client =
            document.client().map_err(|error| ConfigurationError::Input(Box::new(error)))?;
        let config = configuration(self, chain_spec(&client)?, handle)?;
        Ok((config, document))
    }
}

impl Location {
    /// Resolves the stopped store without decoding its genesis.
    pub fn data_path(&self) -> Result<PathBuf, ConfigurationError> {
        let reader = std::io::BufReader::new(self.chain.source()?);
        let Identity { id } = serde_json::from_reader(reader).map_err(|error| {
            ConfigurationError::Input(Box::new(shukuzo_store::StoreError::ParseChainSpec(error)))
        })?;
        let base = base_path(self.base.as_ref());
        let data = base.config_dir(&id);
        crate::service::data_path(base.path(), &data)
            .map_err(|source| ConfigurationError::DataPath { path: data.clone(), source })?;
        Ok(data)
    }

    /// The service command over this store, serving nothing: the configuration a command that
    /// reads or fills a stopped store opens it with.
    pub fn run(&self) -> Run {
        Run {
            chain: self.chain.clone(),
            base: match &self.base {
                Some(path) => Directory::Path(path.clone()),
                None => Directory::Default,
            },
            metrics: Metrics::Off,
            ..Run::DEFAULT
        }
    }
}

/// The worker threads of the process's Tokio runtime. The network, sync, and JSON-RPC's accept and
/// socket readiness run there; a synchronous wait on a worker goes through `block_in_place`.
const NODE_WORKERS: usize = 2;

/// The process's Tokio runtime on `NODE_WORKERS` workers, counting its threads in the SDK's thread
/// metrics, as sc-cli builds it (`runner.rs:28-39`).
///
/// # Errors
///
/// The operating system's refusal of a thread or the I/O driver.
pub fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(NODE_WORKERS)
        .on_thread_start(|| {
            sc_utils::metrics::TOKIO_THREADS_ALIVE.inc();
            sc_utils::metrics::TOKIO_THREADS_TOTAL.inc();
        })
        .on_thread_stop(|| sc_utils::metrics::TOKIO_THREADS_ALIVE.dec())
        .enable_all()
        .build()
}

/// `check-store`'s word and exit status for what redb's integrity check found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Integrity {
    /// The check passed.
    Passed,
    /// The check found damage and repaired it.
    Repaired,
}

impl Integrity {
    /// The word and exit status of a check with this result.
    pub fn report(self) -> (&'static str, std::process::ExitCode) {
        match self {
            Self::Passed => ("ok", std::process::ExitCode::SUCCESS),
            Self::Repaired => ("repaired", std::process::ExitCode::from(REPAIRED)),
        }
    }
}

/// The name the node reports itself by.
pub const NAME: &str = "Shukuzo";

/// The version the binary reports.
pub fn version() -> &'static str {
    #[expect(
        clippy::disallowed_macros,
        reason = "the version the binary reports is the package version, which only the manifest states"
    )]
    let version = env!("CARGO_PKG_VERSION");
    version
}

/// Why a chain or a node's configuration was not made.
#[derive(Debug)]
pub enum ConfigurationError {
    /// The chain spec does not parse.
    ChainSpec(String),
    /// The data directory was rejected.
    DataPath {
        /// The data directory.
        path: PathBuf,
        /// What the operating system returned.
        source: std::io::Error,
    },
    /// Invalid genesis or client data.
    Input(Box<shukuzo_store::StoreError>),
    /// `--node-key` is not a 32-byte hex ed25519 secret.
    NodeKey(String),
    /// The chain spec file was not read.
    ReadChain {
        /// The chain file.
        path: PathBuf,
        /// What the operating system returned.
        source: std::io::Error,
    },
    /// The keystore password file was not read.
    ReadPassword {
        /// The password file.
        path: PathBuf,
        /// What the operating system returned.
        source: std::io::Error,
    },
    /// The supplied runtime file was not read.
    ReadRuntime {
        /// The runtime file.
        path: PathBuf,
        /// What the operating system returned.
        source: std::io::Error,
    },
    /// The secret URI file was not read.
    ReadSecret {
        /// The secret file.
        path: PathBuf,
        /// What the operating system returned.
        source: std::io::Error,
    },
    /// The supplied runtime exceeds the code blob bound.
    RuntimeTooLong(PathBuf),
    /// The temporary base path was not made.
    Temporary(std::io::Error),
}

impl fmt::Display for ConfigurationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RuntimeTooLong(path) => {
                write!(f, "runtime {} exceeds {MAX_RUNTIME_BYTES} bytes", path.display())
            }
            Self::DataPath { path, source: _ } => write!(f, "data path {}", path.display()),
            Self::Input(error) => fmt::Display::fmt(error, f),
            Self::ChainSpec(reason) => write!(f, "chain spec: {reason}"),
            Self::NodeKey(reason) => write!(f, "--node-key: {reason}"),
            Self::ReadChain { path, source } if source.kind() == std::io::ErrorKind::NotFound => {
                write!(f, "--chain {}: no such file", path.display())
            }
            Self::ReadChain { path, source: _ } => write!(f, "read chain {}", path.display()),
            Self::ReadPassword { path, source: _ } => write!(f, "read password {}", path.display()),
            Self::ReadRuntime { path, source: _ } => write!(f, "read runtime {}", path.display()),
            Self::ReadSecret { path, source: _ } => write!(f, "read secret {}", path.display()),
            Self::Temporary(_) => f.write_str("create the temporary base path"),
        }
    }
}

impl error::Error for ConfigurationError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::DataPath { path: _, source }
            | Self::ReadChain { path: _, source }
            | Self::ReadPassword { path: _, source }
            | Self::ReadRuntime { path: _, source }
            | Self::ReadSecret { path: _, source }
            | Self::Temporary(source) => Some(source),
            Self::Input(error) => error::Error::source(&**error),
            Self::ChainSpec(_) | Self::NodeKey(_) | Self::RuntimeTooLong(_) => None,
        }
    }
}

#[derive(serde::Deserialize)]
struct Identity {
    id: String,
}

impl Chain {
    /// Loads the network fields and genesis, reading a file through a bounded buffer.
    pub fn document(&self, runtime: Option<&std::ffi::OsStr>) -> Result<Input, ConfigurationError> {
        let source = self.source()?;
        if matches!(self, Self::File(_) | Self::Finney | Self::TestFinney) {
            return Input::read(source).map_err(|error| ConfigurationError::Input(Box::new(error)));
        }
        let wasm = match runtime {
            Some(path) => read_runtime(std::path::Path::new(path))?,
            None => Vec::from(LOCAL_RUNTIME),
        };
        Input::preset(source, wasm).map_err(|error| ConfigurationError::Input(Box::new(error)))
    }

    fn source(&self) -> Result<Box<dyn std::io::Read>, ConfigurationError> {
        Ok(match self {
            Self::Dev => {
                Box::new(include_bytes!("../../../vectors/chain/local/dev.json").as_slice())
            }
            Self::Local => {
                Box::new(include_bytes!("../../../vectors/chain/local/local.json").as_slice())
            }
            Self::Finney => {
                Box::new(zstd::Decoder::new(FINNEY).expect("the built-in Finney spec is zstd"))
            }
            Self::TestFinney => {
                Box::new(zstd::Decoder::new(TEST_FINNEY).expect("the built-in test spec is zstd"))
            }
            Self::File(path) => {
                Box::new(std::fs::File::open(path).map_err(|source| {
                    ConfigurationError::ReadChain { path: path.clone(), source }
                })?)
            }
        })
    }
}

/// The SDK's decompressed code blob bound.
const MAX_RUNTIME_BYTES: u64 = 50 << 20;

fn read_runtime(path: &std::path::Path) -> Result<Vec<u8>, ConfigurationError> {
    let mut wasm = Vec::new();
    let _ = std::fs::File::open(path)
        .and_then(|file| file.take(MAX_RUNTIME_BYTES + 1).read_to_end(&mut wasm))
        .map_err(|source| ConfigurationError::ReadRuntime { path: PathBuf::from(path), source })?;
    if wasm.len() > usize::try_from(MAX_RUNTIME_BYTES).expect("the code bound fits in usize") {
        return Err(ConfigurationError::RuntimeTooLong(PathBuf::from(path)));
    }
    Ok(wasm)
}

/// The SDK's client fields. The store builds genesis from the same input.
pub fn chain_spec(document: &[u8]) -> Result<Box<dyn ChainSpec>, ConfigurationError> {
    let mut spec = GenericChainSpec::<NoExtension>::from_json_bytes(Vec::from(document))
        .map_err(ConfigurationError::ChainSpec)?;
    ChainSpec::set_storage(&mut spec, Storage::default());
    Ok(Box::new(RawSpec(spec)))
}

/// The chain spec the service reads names, network settings and properties from. The store builds
/// genesis storage from the spec itself, so this spec builds none and writes no JSON: the SDK
/// spec's own builder would link its runtime genesis builder and with it a second Wasm engine.
#[derive(Clone)]
struct RawSpec(GenericChainSpec<NoExtension>);

impl ChainSpec for RawSpec {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn id(&self) -> &str {
        self.0.id()
    }

    fn chain_type(&self) -> ChainType {
        ChainSpec::chain_type(&self.0)
    }

    fn boot_nodes(&self) -> &[MultiaddrWithPeerId] {
        self.0.boot_nodes()
    }

    fn telemetry_endpoints(&self) -> &Option<TelemetryEndpoints> {
        self.0.telemetry_endpoints()
    }

    fn protocol_id(&self) -> Option<&str> {
        self.0.protocol_id()
    }

    fn fork_id(&self) -> Option<&str> {
        self.0.fork_id()
    }

    fn properties(&self) -> Properties {
        self.0.properties()
    }

    fn extensions(&self) -> &dyn GetExtension {
        self.0.extensions()
    }

    fn extensions_mut(&mut self) -> &mut dyn GetExtension {
        self.0.extensions_mut()
    }

    fn add_boot_node(&mut self, addr: MultiaddrWithPeerId) {
        self.0.add_boot_node(addr);
    }

    // plainstyle-allow(erased-error): `ChainSpec::as_json` fixes the error type as `String`.
    fn as_json(&self, _: bool) -> Result<String, String> {
        Err(String::from("the client spec excludes genesis"))
    }

    fn as_storage_builder(&self) -> &dyn BuildStorage {
        self
    }

    fn cloned_box(&self) -> Box<dyn ChainSpec> {
        Box::new(self.clone())
    }

    // plainstyle-allow(accessor-prefix): the method name is fixed by the ChainSpec trait
    fn set_storage(&mut self, storage: Storage) {
        ChainSpec::set_storage(&mut self.0, storage);
    }

    fn code_substitutes(&self) -> BTreeMap<String, Vec<u8>> {
        ChainSpec::code_substitutes(&self.0)
    }
}

impl BuildStorage for RawSpec {
    // plainstyle-allow(erased-error): `BuildStorage::assimilate_storage` fixes the error type as `String`.
    fn assimilate_storage(&self, _: &mut Storage) -> Result<(), String> {
        Err(String::from("the store builds genesis storage"))
    }
}

/// The base path `base` names: the platform's data directory for `shukuzo` where it names none,
/// whatever the binary's file is called, so a renamed binary opens the same store.
pub fn base_path(base: Option<&PathBuf>) -> BasePath {
    match base {
        Some(path) => BasePath::new(path.clone()),
        None => BasePath::from_project("", "", "shukuzo"),
    }
}

/// The node's configuration of `run` over the chain `spec`.
///
/// Every value the command line does not state is the node's own: the SDK's peer slots and
/// transport, warp sync for a live chain and full sync for a local or development
/// one (`service::new_full` follows in full over a store holding finalized state), the configured
/// JSON-RPC connection limit, answers of at most the fixed response size, and the SDK's runtime
/// limits.
pub fn configuration(
    run: &Run,
    spec: Box<dyn ChainSpec>,
    handle: tokio::runtime::Handle,
) -> Result<Configuration, ConfigurationError> {
    let base_path = match &run.base {
        Directory::Default => base_path(None),
        Directory::Path(path) => BasePath::new(path.clone()),
        Directory::Temporary => BasePath::new_temp_dir().map_err(ConfigurationError::Temporary)?,
    };
    let data_path = base_path.config_dir(spec.id());
    let network = network(run, &*spec, &data_path)?;
    let (path, password) = keystore(&run.keystore, || Ok(data_path.join(KEYSTORE_DIRECTORY)))?;
    let keystore = KeystoreConfig::Path { path, password };
    let rpc = rpc(run);
    let prometheus_config = match run.metrics {
        Metrics::Off => None,
        Metrics::Served => Some(PrometheusConfig::new_with_default_registry(
            SocketAddr::new(
                IpAddr::from(address(run.prometheus).0),
                run.ports.prometheus.unwrap_or(PROMETHEUS_PORT),
            ),
            String::from(spec.id()),
        )),
    };
    Ok(Configuration {
        impl_name: String::from(NAME),
        impl_version: String::from(version()),
        role: run.role(),
        tokio_handle: handle,
        transaction_pool: TransactionPoolOptions::default(),
        network,
        keystore,
        database: DatabaseSource::Auto {
            paritydb_path: crate::service::store_directory(&data_path),
            rocksdb_path: crate::service::store_directory(&data_path),
            cache_size: SDK_DATABASE_CACHE,
        },
        trie_cache_maximum_size: None,
        warm_up_trie_cache: None,
        state_pruning: None,
        blocks_pruning: BlocksPruning::KeepFinalized,
        chain_spec: spec,
        executor: ExecutorConfiguration {
            wasm_method: WasmExecutionMethod::Compiled {
                instantiation_strategy: WasmtimeInstantiationStrategy::PoolingCopyOnWrite,
            },
            default_heap_pages: None,
            max_runtime_instances: HEAD_INSTANCES,
            runtime_cache_size: RUNTIME_CACHE,
        },
        wasm_runtime_overrides: None,
        rpc,
        prometheus_config,
        telemetry_endpoints: None,
        offchain_worker: OffchainWorkerConfig {
            enabled: match run.offchain_worker {
                Some(enabled) => enabled,
                None => run.role().is_authority(),
            },
            indexing_enabled: false,
        },
        force_authoring: run.force_authoring,
        disable_grandpa: matches!(run.grandpa, Grandpa::Disabled) || run.sealing.is_some(),
        dev_key_seed: run.dev_key.map(|key| format!("//{key}")),
        tracing_targets: None,
        tracing_receiver: TracingReceiver::Log,
        announce_block: true,
        data_path,
        base_path,
    })
}

/// The keystore path and password of `keystore`, reading `--password-filename` whole when given.
fn keystore<F: FnOnce() -> Result<PathBuf, ConfigurationError>>(
    keystore: &Keystore,
    default: F,
) -> Result<(PathBuf, Option<SecretString>), ConfigurationError> {
    let path = match &keystore.path {
        Some(path) => path.clone(),
        None => default()?,
    };
    let password = match &keystore.password {
        Password::None => None,
        Password::Given(secret) => Some(secret.clone()),
        Password::File(file) => Some(read_password(file)?),
    };
    Ok((path, password))
}

/// Reads a keystore password file whole, untrimmed, within `MAX_PASSWORD_BYTES`.
fn read_password(path: &std::path::Path) -> Result<SecretString, ConfigurationError> {
    read_secret_file(path, "password file", |path, source| ConfigurationError::ReadPassword {
        path,
        source,
    })
}

/// Reads a secret URI file whole, untrimmed, within `MAX_PASSWORD_BYTES`.
pub(crate) fn read_secret(path: &std::path::Path) -> Result<SecretString, ConfigurationError> {
    read_secret_file(path, "secret file", |path, source| ConfigurationError::ReadSecret {
        path,
        source,
    })
}

fn read_secret_file(
    path: &std::path::Path,
    label: &str,
    wrap: fn(PathBuf, std::io::Error) -> ConfigurationError,
) -> Result<SecretString, ConfigurationError> {
    let mut text = String::new();
    let mut file = std::fs::File::open(path)
        .map_err(|source| wrap(PathBuf::from(path), source))?
        .take(MAX_PASSWORD_BYTES + 1);
    let _ = file.read_to_string(&mut text).map_err(|source| wrap(PathBuf::from(path), source))?;
    if file.limit() == 0 {
        return Err(wrap(
            PathBuf::from(path),
            // plainstyle-allow(io-error-constructor): `ConfigurationError` carries an `io::Error` source on these variants
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{label} is longer than {MAX_PASSWORD_BYTES} bytes"),
            ),
        ));
    }
    Ok(SecretString::new(text))
}

/// The IPv4 and IPv6 addresses `interfaces` names.
pub fn address(interfaces: Interfaces) -> (Ipv4Addr, Ipv6Addr) {
    match interfaces {
        Interfaces::Localhost => (Ipv4Addr::LOCALHOST, Ipv6Addr::LOCALHOST),
        Interfaces::All => (Ipv4Addr::UNSPECIFIED, Ipv6Addr::UNSPECIFIED),
    }
}

/// The SDK's discovery and listen defaults (`network_params.rs:192-283`).
fn network(
    run: &Run,
    spec: &dyn ChainSpec,
    data_path: &std::path::Path,
) -> Result<NetworkConfiguration, ConfigurationError> {
    let directory = data_path.join(NETWORK_DIRECTORY);
    let node_key = match &run.node_key {
        NodeKey::Default => NodeKeyConfig::Ed25519(Secret::File(directory.join(NODE_KEY_FILE))),
        NodeKey::File(path) => NodeKeyConfig::Ed25519(Secret::File(path.clone())),
        NodeKey::Secret(hex) => NodeKeyConfig::Ed25519(Secret::Input(secret(hex)?)),
    };
    let mut listen_addresses = run.listen.clone();
    if listen_addresses.is_empty() {
        let port = run.ports.p2p.unwrap_or(P2P_PORT);
        for ip in [Protocol::Ip6(Ipv6Addr::UNSPECIFIED), Protocol::Ip4(Ipv4Addr::UNSPECIFIED)] {
            let mut address = Multiaddr::empty().with(ip).with(Protocol::Tcp(port));
            if !run.role().is_authority() {
                address.push(Protocol::Ws(Cow::Borrowed("/")));
            }
            listen_addresses.push(address);
        }
    }
    // Subtensor's spec of the public test network calls itself a development chain.
    let local = run.chain != Chain::TestFinney
        && matches!(spec.chain_type(), ChainType::Local | ChainType::Development);
    let mut boot_nodes = Vec::from(spec.boot_nodes());
    boot_nodes.extend(run.bootnodes.iter().cloned());
    Ok(NetworkConfiguration {
        boot_nodes,
        net_config_path: Some(directory),
        default_peers_set: SetConfig {
            in_peers: IN_PEERS + IN_PEERS_LIGHT,
            out_peers: OUT_PEERS,
            reserved_nodes: run.reserved.clone(),
            non_reserved_mode: match run.peers {
                Peers::Any => NonReservedPeerMode::Accept,
                Peers::Reserved => NonReservedPeerMode::Deny,
            },
        },
        default_peers_set_num_full: IN_PEERS + OUT_PEERS,
        listen_addresses,
        public_addresses: run.public.clone(),
        node_key,
        node_name: match &run.name {
            Some(name) => name.clone(),
            None => String::from(run.dev_key.unwrap_or("")),
        },
        client_version: format!("{NAME}/v{}", version()),
        transport: TransportConfig::Normal { enable_mdns: run.mdns, allow_private_ip: true },
        max_parallel_downloads: PARALLEL_DOWNLOADS,
        max_blocks_per_request: MAX_BLOCKS_PER_REQUEST,
        min_peers_to_start_warp_sync: None,
        enable_dht_random_walk: run.peers == Peers::Any,
        allow_non_globals_in_dht: local || matches!(run.discovery, Discovery::Local),
        kademlia_disjoint_query_paths: false,
        kademlia_replication_factor: KADEMLIA_REPLICATION,
        ipfs_server: false,
        sync_mode: run.sync.unwrap_or(if local { SyncMode::Full } else { SyncMode::Warp }),
        network_backend: NetworkBackendType::Litep2p,
    })
}

/// The ed25519 secret of `--node-key`, 32 bytes as hex with or without `0x`, as the SDK reads it.
fn secret(hex: &str) -> Result<sc_network::config::ed25519::SecretKey, ConfigurationError> {
    let mut bytes = [0_u8; SECRET_BYTES];
    hex::decode_to_slice(hex.strip_prefix("0x").unwrap_or(hex), &mut bytes)
        .map_err(|error| ConfigurationError::NodeKey(format!("{error}")))?;
    let key = sc_network::config::ed25519::SecretKey::try_from_bytes(&mut bytes)
        .map_err(|error| ConfigurationError::NodeKey(format!("{error}")));
    bytes.zeroize();
    key
}

/// The bytes of an ed25519 secret key.
const SECRET_BYTES: usize = 32;

/// JSON-RPC on `run.ports.rpc` at localhost, or every interface: a localhost listener runs unsafe
/// methods and allows the SDK's local browser origins by default, an external one runs the safe
/// set for any origin; `--rpc-methods`, `--rpc-cors` and the rate-limit options override those.
fn rpc(run: &Run) -> RpcConfiguration {
    let cors = match &run.cors {
        Some(Cors::All) => None,
        Some(Cors::Listed(origins)) => Some(origins.clone()),
        None => match run.rpc {
            Interfaces::Localhost => Some(Vec::from(LOCAL_ORIGINS.map(String::from))),
            Interfaces::All => None,
        },
    };
    let (ipv4, ipv6) = address(run.rpc);
    let port = run.ports.rpc;
    let max_connections =
        run.rpc_max_connections.map(NonZeroU32::get).unwrap_or(RPC_MAX_CONNECTIONS);
    let max_response_size = crate::rpc::server::answer_megabytes(RPC_MAX_REQUEST_MEGABYTES);
    let first = RpcEndpoint {
        listen_addr: SocketAddr::new(IpAddr::from(ipv4), port),
        batch_config: RpcBatchRequestConfig::Unlimited,
        max_connections,
        max_payload_in_mb: RPC_MAX_REQUEST_MEGABYTES,
        max_payload_out_mb: max_response_size,
        max_subscriptions_per_connection: run.rpc_max_subscriptions_per_connection,
        max_buffer_capacity_per_connection: RPC_MESSAGE_BUFFER,
        rpc_methods: run.rpc_methods,
        rate_limit: run.rate_limit.calls_per_minute,
        rate_limit_trust_proxy_headers: run.rate_limit.trust_proxy_headers,
        rate_limit_whitelisted_ips: run.rate_limit.whitelisted_ips.clone(),
        cors: cors.clone(),
        retry_random_port: false,
        is_optional: false,
    };
    // The IPv6 listener is optional: where its address cannot be bound, IPv4 serves alone.
    let mut second = first.clone();
    second.listen_addr = SocketAddr::new(IpAddr::from(ipv6), port);
    second.is_optional = true;
    RpcConfiguration {
        addr: Some(vec![first, second]),
        methods: run.rpc_methods,
        max_connections,
        cors,
        max_request_size: RPC_MAX_REQUEST_MEGABYTES,
        max_response_size,
        id_provider: None,
        max_subs_per_conn: run.rpc_max_subscriptions_per_connection,
        port,
        message_buffer_capacity: RPC_MESSAGE_BUFFER,
        batch_config: RpcBatchRequestConfig::Unlimited,
        rate_limit: run.rate_limit.calls_per_minute,
        rate_limit_whitelisted_ips: run.rate_limit.whitelisted_ips.clone(),
        rate_limit_trust_proxy_headers: run.rate_limit.trust_proxy_headers,
    }
}

/// The output of `query`: a table on standard output, or rows in a file format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Plain text with aligned columns.
    Table,
    /// A JSON array of rows.
    Json,
    /// Comma-separated values.
    Csv,
    /// A Parquet file.
    Parquet,
}

impl Format {
    /// The format `text` names.
    pub fn named(text: &str) -> Option<Self> {
        Some(match text {
            "table" => Self::Table,
            "json" => Self::Json,
            "csv" => Self::Csv,
            "parquet" => Self::Parquet,
            _ => return None,
        })
    }
}

/// A command-line value the node does not read.
#[derive(Debug)]
pub enum ArgumentError {
    /// A block is neither a number nor a 32-byte hash.
    Block,
    /// An entry is neither `Pallet.Entry`, a child key nor a type path.
    Entry,
    /// Bytes are not hexadecimal.
    Hex(hex::FromHexError),
    /// A `Pallet.Entry` names an empty part or more than two.
    Item,
    /// Bytes lack their `0x` prefix.
    Prefix,
}

impl fmt::Display for ArgumentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Prefix => f.write_str("bytes require a 0x prefix"),
            Self::Hex(source) => fmt::Display::fmt(source, f),
            Self::Item => f.write_str("expected Pallet.Entry"),
            Self::Entry => f.write_str(
                "expected Pallet.Entry, a 0x-prefixed child key or a complete type path",
            ),
            Self::Block => f.write_str("expected a block number or 0x-prefixed 32-byte hash"),
        }
    }
}

impl error::Error for ArgumentError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Hex(source) => error::Error::source(source),
            Self::Prefix | Self::Item | Self::Entry | Self::Block => None,
        }
    }
}

pub(crate) fn bytes(input: &str) -> Result<Vec<u8>, ArgumentError> {
    hex::decode(input.strip_prefix("0x").ok_or(ArgumentError::Prefix)?).map_err(ArgumentError::Hex)
}

pub(crate) fn entry(input: &str) -> Result<Entry, ArgumentError> {
    if input.starts_with("0x") {
        return Ok(Entry::Child(bytes(input)?.into_boxed_slice()));
    }
    if let Some((prefix, entry)) = input.split_once('.') {
        if prefix.is_empty() || entry.is_empty() || entry.contains('.') {
            return Err(ArgumentError::Item);
        }
        // reason: FRAME prefixes an item's keys with `twox128(pallet) ++ twox128(item)`, the
        // pallet's construct_runtime name and the item's storage prefix, in every runtime.
        return Ok(Entry::Main(
            Entry::of(&frame_decode::storage::encode_storage_key_prefix(prefix, entry))
                .into_owned(),
        ));
    }
    let Some(path) = shukuzo_core::identifier::type_path(input) else {
        return Err(ArgumentError::Entry);
    };
    Ok(Entry::Index(path))
}

/// Parses a block number or hash.
pub fn block(input: &str) -> Result<BlockId<Block>, ArgumentError> {
    shukuzo_core::identifier::block_id(input).ok_or(ArgumentError::Block)
}

#[cfg(test)]
mod tests;
