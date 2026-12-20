//! Subtensor's service over `Store`, in the SDK template's two steps.
//!
//! `new_partial` assembles the client, transaction pool and import queue, replacing only the
//! `sc_client_db`-typed body of `sc_service::new_full_parts_with_genesis_builder`, and `new_full`
//! the network, GRANDPA's voter and the SDK's node tasks and JSON-RPC. The module follows
//! Subtensor's `node/src/service.rs`.

#![expect(
    clippy::pub_use,
    reason = "`pool`, `prepared`, `rpc` and `engines` have their external interface at the service path, which main, the benches and the integration tests use"
)]

use core::num::NonZeroU32;
use core::time::Duration;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use engines::Engines;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt as _, StreamExt as _};
use parking_lot::Mutex;
use sc_client_api::backend::Backend as _;
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_client_api::{BlockchainEvents as _, HeaderBackend as _};
use sc_consensus::{BasicQueue, ImportQueue as _, LongestChain};
use sc_consensus_grandpa::{GrandpaParams, LinkHalf, SharedVoterState, VotingRulesBuilder};
use sc_consensus_manual_seal::rpc::{ManualSeal, ManualSealApiServer as _};
use sc_executor::error::WasmError;
use sc_network::config::{
    FullNetworkConfiguration, NetworkConfiguration, NodeKeyConfig, Secret, ed25519,
};
use sc_network::service::traits::{NetworkService, RequestResponseConfig as _};
use sc_network::{
    Litep2pNetworkBackend, NetworkBackend, NetworkBlock as _, NetworkPeers as _,
    NetworkStateInfo as _,
};
use sc_network_sync::SyncEventStream as _;
use sc_network_sync::block_request_handler::BlockRequestHandler;
use sc_network_sync::engine::SyncingEngine;
use sc_network_sync::service::network::NetworkServiceProvider;
use sc_network_sync::strategy::warp::{WarpSync, WarpSyncProvider};
use sc_service::config::{ExecutorConfiguration, SyncMode};
use sc_service::{
    BuildGenesisBlock, BuildNetworkAdvancedParams, ClientConfig, Configuration, KeystoreContainer,
    LocalCallExecutor, RpcHandlers, SpawnEssentialTaskHandle, SpawnTaskHandle, SpawnTasksParams,
    TaskManager, WarpSyncConfig,
};
use sc_transaction_pool_api::OffchainTransactionPoolFactory;
use shukuzo_core::block::Block;
use shukuzo_executor::Executor;
use shukuzo_store::chain::{Chain, Persisted, Request};
use shukuzo_store::genesis::Rooted;
use shukuzo_store::{End, Randomness, SeedableRandomState, Store};
use shukuzo_workers::shared_page::{ChainUpdate, SharedPageWriter, Snapshot, SyncUpdate};
use sp_consensus::SyncOracle as _;
use sp_consensus::block_validation::DefaultBlockAnnounceValidator;
use sp_core::H256;
use sp_core::traits::{SpawnEssentialNamed, SpawnNamed};
use substrate_prometheus_endpoint::PrometheusError;
use substrate_prometheus_endpoint::prometheus::HistogramTimer;

pub use crate::informant::Moment;
pub use crate::pool::TransactionPool;
pub use crate::pool::validation::Valid;
pub use crate::prepared::{HeadExecuting, Import};
pub use crate::rpc::{Listeners, reserve};
use crate::service::consensus::{Consensus, Shutdown};
use crate::service::proof::WarpProvider;

mod authoring;
pub mod consensus;
pub(crate) mod engines;
pub(crate) mod keystore;
mod proof;
mod sealing;

pub type ClientOf<B, E> =
    sc_service::client::Client<B, LocalCallExecutor<Block, B, E>, Block, runtime_apis::RuntimeApi>;

pub type Client = ClientOf<Store, Executor>;

/// Runs `task`, one of the node's own tasks, as an ordinary task that ends `store` with its failure.
///
/// The node cannot run without the task, and the SDK's essential-task wrapper logs any end as a
/// failure without its cause (`substrate/client/service/src/task_manager/mod.rs:281-284`). Its error, or its panic named
/// `name`, ends `store` (`Store::end`), so every wait on the store and the node's stop return it;
/// after an orderly stop has begun, its error is the stop's fallout, which the store keeps out.
#[expect(
    clippy::disallowed_methods,
    reason = "the task's error is generic over what converts to a boxed error, and callers pass many error types"
)]
#[expect(
    clippy::disallowed_types,
    reason = "a task that outlives its store must not keep the store open"
)]
pub async fn supervised<
    E: Into<Box<dyn core::error::Error + Send + Sync>>,
    F: Future<Output = Result<(), E>>,
>(
    store: std::sync::Weak<Store>,
    name: &'static str,
    task: F,
) {
    let ended = {
        let caught = core::panic::AssertUnwindSafe(task).catch_unwind();
        futures::pin_mut!(caught);
        futures::future::poll_fn(|cx| {
            // reason: the SDK hook otherwise exits before CatchUnwind can receive the panic.
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            caught.as_mut().poll(cx)
        })
        .await
    };
    let error: Arc<dyn core::error::Error + Send + Sync> = match ended {
        Ok(Ok(())) => return,
        Ok(Err(error)) => Arc::from(error.into()),
        // reason: the panic hook has written the panic's message; the payload is `dyn Any`.
        Err(_) => Arc::from(Box::<dyn core::error::Error + Send + Sync>::from(format!(
            "task `{name}` panicked"
        ))),
    };
    // reason: a store already dropped belongs to a node already stopping.
    if let Some(store) = store.upgrade() {
        let _ = store.end(End::Failed(error));
    }
}

/// What the GRANDPA voter takes from the import queue's block import.
pub type GrandpaLinkHalf = LinkHalf<Block, Client, LongestChain<Store, Block>>;

/// The task lifetime and components assembled for one node.
pub struct Service {
    pub task_manager: TaskManager,
    pub parts: Parts,
}

/// The SDK components consumed when the node starts.
pub struct Parts {
    pub client: Arc<Client>,
    pub backend: Arc<Store>,
    pub keystore_container: KeystoreContainer,
    pub import_queue: BasicQueue<Block>,
    pub transaction_pool: Arc<TransactionPool>,
    pub link: GrandpaLinkHalf,
    pub consensus: Consensus,
    pub head_executing: HeadExecuting,
    /// How the node receives the chain.
    pub start: crate::history::Start,
}

type StartupTasks = Mutex<Vec<Arc<Shared<BoxFuture<'static, ()>>>>>;

#[derive(Clone)]
struct Startup {
    spawn: SpawnTaskHandle,
    essential: SpawnEssentialTaskHandle,
    #[expect(
        clippy::disallowed_types,
        reason = "the queued startup futures belong to the task manager, and a spawn handle must not keep them alive"
    )]
    tasks: std::sync::Weak<StartupTasks>,
}

impl Startup {
    fn new(manager: &mut TaskManager, tasks: Arc<StartupTasks>) -> Self {
        let startup = Self {
            spawn: manager.spawn_handle(),
            essential: manager.spawn_essential_handle(),
            tasks: Arc::downgrade(&tasks),
        };
        // reason: the SDK registers only started tasks; queued startup futures belong to the manager.
        manager.keep_alive(tasks);
        startup
    }

    fn own(&self, future: BoxFuture<'static, ()>) -> BoxFuture<'static, ()> {
        let future = Arc::new(future.shared());
        let queued = Arc::downgrade(&future);
        if let Some(tasks) = self.tasks.upgrade() {
            tasks.lock().push(future);
        }
        async move {
            if let Some(kept) = queued.upgrade() {
                kept.as_ref().clone().await;
            }
        }
        .boxed()
    }
}

impl SpawnNamed for Startup {
    fn spawn(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        self.spawn.spawn(name, group, self.own(future));
    }

    fn spawn_blocking(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        self.spawn.spawn_blocking(name, group, self.own(future));
    }
}

impl SpawnEssentialNamed for Startup {
    fn spawn_essential(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        self.essential.spawn(name, group, self.own(future));
    }

    fn spawn_essential_blocking(
        &self,
        name: &'static str,
        group: Option<&'static str>,
        future: BoxFuture<'static, ()>,
    ) {
        self.essential.spawn_blocking(name, group, self.own(future));
    }
}

/// Subtensor's default heap pages, which its node sets in place of the configured ones
/// (`node/src/command.rs:369`), an executor default of the one native pin.
pub const HEAP_PAGES: u32 = 60_000;

/// The store splits one 256 MiB budget among its page, trie node, native file and value caches.
pub const CACHE_BYTES: u64 =
    crate::cast::widen_usize_to_u64(crate::backfill::MAX_HELD_JUSTIFICATION_BYTES);

pub const STATE_REQUEST_CACHE_BYTES: usize = 1 << 20;

/// The bytes the RPC runtime-call memo may own, as its owner `rpc::memo` sets them.
pub const CALL_MEMO_BYTES: usize = crate::rpc::memo::CALL_MEMO_BYTES;

/// Wasmtime compilation and BLS share one Rayon pool to stay within one CPU budget.
pub fn global_pool(cpus: core::num::NonZero<usize>) -> Result<(), std::io::Error> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(cpus.get())
        .build_global()
        // plainstyle-allow(io-error-constructor): a pool enum changes the public result type.
        .map_err(std::io::Error::other)
}

/// GRANDPA imports a block's justification, and its voter persists one, only every this many
/// blocks, or when the block enacts a set change, as Subtensor's node does
/// (`node/src/service.rs:46-48,662`).
pub const GRANDPA_JUSTIFICATION_PERIOD: u32 = 512;

/// The chain input `document` under `config`, its chain typed by the process's one executor with
/// the inputs `stored` that its store keeps.
///
/// The client built over a store of that chain executes on this executor. The caller supplies the
/// SDK cache path for execution; offline readers leave it absent so a missing store creates
/// nothing.
pub fn chain(
    config: &Configuration,
    document: shukuzo_store::chain::input::Input,
    cache_path: Option<&Path>,
    blocks_per_file: Option<NonZeroU32>,
    stored: Option<&Persisted>,
) -> Result<(Request, Rooted), shukuzo_store::StoreError> {
    let _chain_guard = phase(config, "chain")?;
    Request::try_from_input(
        document,
        &executor(&config.executor, cache_path)?,
        blocks_per_file,
        stored,
    )
}

/// One observation of the cold-start phase `phase`, from now to the timer's drop, in `config`'s
/// registry where it has one; each phase runs once per process, so it registers its own member of
/// the family.
fn phase(config: &Configuration, phase: &str) -> Result<Option<HistogramTimer>, PrometheusError> {
    let Some(registry) = config.prometheus_registry() else { return Ok(None) };
    Ok(Some(
        substrate_prometheus_endpoint::register(shukuzo_store::metrics::phase(phase)?, registry)?
            .start_timer(),
    ))
}

/// Shukuzo's executor for sc-cli's runtime settings, with `HEAP_PAGES`: `max_runtime_instances`
/// calls at once and `runtime_cache_size` runtimes kept.
pub(crate) fn executor(
    config: &ExecutorConfiguration,
    cache_path: Option<&Path>,
) -> Result<Executor, WasmError> {
    let Ok(instances) = u32::try_from(config.max_runtime_instances) else {
        return Err(refused(config));
    };
    let (Some(instances), Some(runtimes)) =
        (NonZeroU32::new(instances), NonZeroU32::new(u32::from(config.runtime_cache_size)))
    else {
        return Err(refused(config));
    };
    Executor::try_new(HEAP_PAGES, instances, runtimes, cache_path)
}

/// The error of an executor setting outside 1 to `u32::MAX`.
fn refused(config: &ExecutorConfiguration) -> WasmError {
    WasmError::Other(format!(
        "the executor runs {} calls at once and keeps {} runtimes; each must be 1 to u32::MAX",
        config.max_runtime_instances, config.runtime_cache_size
    ))
}

/// The store under the chain's data path: `chains/<chain spec id>/store` under the base path, the
/// directory sc-cli's `BasePath::config_dir` gives a node's data, beside the SDK's `db`.
pub fn store_directory(data: &Path) -> PathBuf {
    data.join("store")
}

/// Checks, without making anything, that the data path `data` descends from the operator's base
/// path `base` by plain names, and that each of its levels that exists is a directory.
///
/// A command that may create the store runs it before admission, so that a data path no start can
/// use is refused by its own path before anything is made.
///
/// # Errors
///
/// Returns the data path that is not under the base path, or the level that is not a directory or
/// cannot be inspected, with the cause.
pub fn data_path(base: &Path, data: &Path) -> Result<(), std::io::Error> {
    for level in levels(base, data)? {
        if !existing_directory(&level)? {
            break;
        }
    }
    Ok(())
}

/// Makes each missing directory from the operator's base path `base` down to `data`, where the
/// store is created, and synchronizes every one of them through `sync`.
///
/// It runs on each start of a command that may create the store, and runs `data_path` before it
/// makes or synchronizes anything. A missing base path is made in its parent, which is then
/// synchronized; an existing base path's parent is left alone, since the node need not own it. A
/// level that is a link to a directory is followed, each missing level is made one at a time from
/// the base path down by its plain name, and each level is synchronized by that name.
///
/// # Errors
///
/// Returns the path that could not be inspected or made, with the cause.
pub fn data_directories(
    base: &Path,
    data: &Path,
    effects: shukuzo_store::sync::Effects,
) -> Result<(), std::io::Error> {
    data_path(base, data)?;
    let levels = levels(base, data)?;
    for (depth, level) in levels.iter().enumerate() {
        if existing_directory(level)? {
            continue;
        }
        std::fs::DirBuilder::new().create(level).map_err(|cause| at(level, &cause))?;
        // reason: each level below the base path is held by its parent's synchronization below.
        if depth == 0 {
            let parent = match level.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent,
                Some(_) | None => Path::new("."),
            };
            shukuzo_store::sync::directory(effects, parent);
        }
    }
    for level in &levels {
        shukuzo_store::sync::directory(effects, level);
    }
    Ok(())
}

/// The base path `base` and each level of the data path `data` below it, in order, each spelled
/// by its components, so that a trailing separator or `.` on no level hides a link's name; refused
/// unless `data` descends from `base` by plain names alone.
fn levels(base: &Path, data: &Path) -> Result<Vec<PathBuf>, std::io::Error> {
    let Some(below) = data.strip_prefix(base).ok().filter(|below| {
        below.components().all(|component| matches!(component, std::path::Component::Normal(_)))
    }) else {
        // plainstyle-allow(io-error-constructor): a path enum still needs InvalidInput and both paths.
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} is not under the base path {}", data.display(), base.display()),
        ));
    };
    let mut level: PathBuf = base.components().collect();
    let mut levels = vec![level.clone()];
    for component in below.components() {
        level.push(component);
        levels.push(level.clone());
    }
    Ok(levels)
}

/// The node's store resources with its cache and descriptor budgets.
pub fn resources(
    effects: shukuzo_store::sync::Effects,
    hasher: SeedableRandomState,
) -> shukuzo_store::Resources {
    shukuzo_store::Resources {
        hasher,
        effects,
        budgets: shukuzo_store::Budgets { cache_bytes: CACHE_BYTES },
    }
}

/// Whether a directory is at `path`, following a link; a missing name is none, and any other
/// entry, a link to nothing among them, is refused by its path.
fn existing_directory(path: &Path) -> Result<bool, std::io::Error> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(not_a_directory(path)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => absent(path),
        Err(error) => Err(at(path, &error)),
    }
}

/// Whether no entry at all is at `path`, whose target the following query found missing: a link
/// there leads nowhere and is refused by its path.
fn absent(path: &Path) -> Result<bool, std::io::Error> {
    match std::fs::symlink_metadata(path) {
        // plainstyle-allow(io-error-constructor): a link enum still needs NotFound and the link path.
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("{} is a link whose target is missing", path.display()),
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(at(path, &error)),
    }
}

/// The error `error` at `path`, naming the path.
fn at(path: &Path, error: &std::io::Error) -> std::io::Error {
    // plainstyle-allow(io-error-constructor): the OS error alone loses the path.
    std::io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// The refusal of `path`, which is not a directory where the node keeps its data.
fn not_a_directory(path: &Path) -> std::io::Error {
    // plainstyle-allow(io-error-constructor): a path enum still needs NotADirectory and the path.
    std::io::Error::new(
        std::io::ErrorKind::NotADirectory,
        format!("{} is not a directory", path.display()),
    )
}

/// Why the service's store or its peer key was not opened.
#[derive(Debug)]
pub enum OpenError {
    /// A file or directory the node keeps was refused.
    Io(std::io::Error),
    /// The store refused to open.
    Store(Box<shukuzo_store::StoreError>),
}

impl core::fmt::Display for OpenError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(source) => core::fmt::Display::fmt(source, f),
            Self::Store(source) => core::fmt::Display::fmt(source, f),
        }
    }
}

impl core::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(source) => source.source(),
            Self::Store(source) => source.source(),
        }
    }
}

impl From<std::io::Error> for OpenError {
    fn from(source: std::io::Error) -> Self {
        Self::Io(source)
    }
}

impl From<shukuzo_store::StoreError> for OpenError {
    fn from(source: shukuzo_store::StoreError) -> Self {
        Self::Store(Box::new(source))
    }
}

/// Node inputs validated before any directory is made or the store opens.
pub struct Inputs {
    existing_key: Option<NodeKeyConfig>,
}

/// Reads the existing peer key and checks the keystore path without creating any directory.
///
/// # Errors
///
/// Returns the first input error from the node key or keystore path.
pub fn inputs(config: &Configuration) -> Result<Inputs, std::io::Error> {
    let existing_key = existing_node_key(&config.network.node_key)?;
    let _ = keystore::location(config)?;
    Ok(Inputs { existing_key })
}

/// The service's store of `chain` under `config` and its resolved network key.
///
/// A new store of a live chain warps, and one of a local or development chain, whose few peers
/// may not reach the SDK's warp minimum, syncs in full from genesis unless its first hard fork is
/// a later block; a store holding finalized state syncs on in full, as the SDK switches warp to
/// full over a synced database (`warp.rs:240-244`).
/// An archive warp-syncs as a window does: the SDK refuses warp sync only for a client that
/// `requires_full_sync` (`builder.rs:1418-1424`), which the store never does, since it executes
/// every block it backfills behind the warp target.
pub fn open(
    config: &Configuration,
    chain: Request,
    pruning: shukuzo_store::pruning::Request,
    resources: shukuzo_store::Resources,
    randomness: &Randomness,
) -> Result<(Arc<Store>, NodeKeyConfig), OpenError> {
    data_path(config.base_path.path(), &config.data_path)?;
    let directory = store_directory(&config.data_path);
    let admission = Store::admit_to_create(&directory, CACHE_BYTES)?;
    let inputs = inputs(config)?;
    data_directories(
        config.base_path.path(),
        &config.data_path.join("executor"),
        resources.effects,
    )?;
    open_admitted(config, admission, inputs, chain, pruning, resources, randomness)
}

/// Opens the store under its admission lock after its inputs and data directories are prepared.
/// Generates a missing peer identity only after the store opens.
pub fn open_admitted(
    config: &Configuration,
    admission: shukuzo_store::Admission,
    inputs: Inputs,
    chain: Request,
    pruning: shukuzo_store::pruning::Request,
    resources: shukuzo_store::Resources,
    randomness: &Randomness,
) -> Result<(Arc<Store>, NodeKeyConfig), OpenError> {
    let mut opening = admission
        .accept(chain, pruning, resources, config.prometheus_registry(), randomness)?
        .opening()?;
    // Bound: Loading and at most one unfinished close precede readiness or failure.
    let store = loop {
        match opening {
            shukuzo_store::Opening::Ready(store) => break store,
            shukuzo_store::Opening::Work(work) => {
                crate::cli::logging::event::Settling::announce(work.step());
                opening = work.run()?;
            }
        }
    };
    let key = match inputs.existing_key {
        Some(key) => key,
        None => {
            let key = config.network.node_key.clone().into_keypair()?;
            NodeKeyConfig::Ed25519(Secret::Input(key.secret()))
        }
    };
    Ok((store, key))
}

/// Gives `network` its resolved peer `key` and uses its peer ID for an unnamed node.
///
/// # Errors
///
/// A key that does not decode.
pub fn identify(
    network: &mut NetworkConfiguration,
    key: NodeKeyConfig,
) -> Result<(), std::io::Error> {
    if network.node_name.is_empty() {
        let peer = key.clone().into_keypair()?.public().to_peer_id();
        network.node_name = format!("{peer}");
    }
    network.node_key = key;
    Ok(())
}

const KEY_BYTES: usize = 32;
const HEX_BYTES: usize = 2 * KEY_BYTES;
/// Read an existing SDK node key without creating one where the path is absent.
///
/// # Errors
///
/// Returns the key file's read error, an unresolved link at its name, or a key that does not
/// decode.
pub fn existing_node_key(config: &NodeKeyConfig) -> Result<Option<NodeKeyConfig>, std::io::Error> {
    let NodeKeyConfig::Ed25519(Secret::File(path)) = config else { return Ok(None) };
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // reason: an unresolved link already occupies the name and prevents SDK generation.
            return match std::fs::symlink_metadata(path) {
                // plainstyle-allow(io-error-constructor): an enum still needs conversion to AlreadyExists.
                Ok(_) => Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists)),
                Err(metadata) if metadata.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(metadata) => Err(metadata),
            };
        }
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::with_capacity(HEX_BYTES + 1);
    let limit = u64::try_from(HEX_BYTES + 1).expect("the key file bound fits in u64");
    let _ = file.take(limit).read_to_end(&mut bytes)?;
    let mut raw = [0; KEY_BYTES];
    let key = if bytes.len() == HEX_BYTES && hex::decode_to_slice(&bytes, &mut raw).is_ok() {
        raw.as_mut_slice()
    } else {
        bytes.as_mut_slice()
    };
    let result = ed25519::SecretKey::try_from_bytes(key);
    bytes.fill(0);
    raw.fill(0);
    let secret =
        // plainstyle-allow(io-error-constructor): an enum would rewrap the decoder in InvalidData.
        result.map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    Ok(Some(NodeKeyConfig::Ed25519(Secret::Input(secret))))
}

struct Genesis {
    store: Arc<Store>,
    storage: Rooted,
    commit: bool,
}

impl BuildGenesisBlock<Block> for Genesis {
    type BlockImportOperation = shukuzo_store::BlockImportOperation;

    fn build_genesis_block(self) -> sp_blockchain::Result<(Block, Self::BlockImportOperation)> {
        let chain = self.store.chain();
        let mut operation = self.store.begin_operation()?;
        if self.storage.version() != chain.code().version().state_version()
            || self.storage.root() != chain.genesis().state_root
        {
            return Err(sp_blockchain::Error::InvalidStateRoot);
        }
        if self.commit {
            operation.install_state(self.storage);
        }
        Ok((Block { header: chain.genesis().clone(), extrinsics: Vec::new() }, operation))
    }
}

#[expect(clippy::result_large_err, reason = "The service uses the SDK error type.")]
fn client<
    B: sc_client_api::Backend<Block> + 'static,
    G: BuildGenesisBlock<Block, BlockImportOperation = B::BlockImportOperation>,
>(
    config: &Configuration,
    store: &Store,
    backend: Arc<B>,
    genesis: G,
    spawn: Box<dyn SpawnNamed>,
) -> Result<Arc<ClientOf<B, Executor>>, sc_service::Error> {
    let chain = store.chain();
    let wasm = chain.executor().clone();
    let client_config = client_config(config, chain);
    let extensions = ExecutionExtensions::new(None, Arc::new(wasm.clone()));
    let call_executor =
        LocalCallExecutor::new(Arc::clone(&backend), wasm, client_config.clone(), extensions)?;
    Ok(Arc::new(sc_service::client::Client::new(
        backend,
        call_executor,
        spawn,
        genesis,
        chain.fork_blocks().clone(),
        chain.bad_blocks().clone(),
        config.prometheus_registry().cloned(),
        None,
        client_config,
    )?))
}

/// The SDK client settings `config` selects for a client of `chain`.
pub fn client_config(config: &Configuration, chain: &Chain) -> ClientConfig<Block> {
    ClientConfig {
        offchain_worker_enabled: config.offchain_worker.enabled,
        offchain_indexing_api: config.offchain_worker.indexing_enabled,
        wasm_runtime_overrides: None,
        no_genesis: config.no_genesis(),
        wasm_runtime_substitutes: chain
            .substitutes()
            .values()
            .map(|(number, code)| (*number, Vec::from(code.blob())))
            .collect(),
        enable_import_proof_recording: false,
    }
}

/// Subtensor's `new_partial` over `store`, whose chain `chain(config, ..)` typed with its genesis
/// storage `genesis`.
///
/// Assembles the client with the chain input's fork blocks, bad blocks and code
/// substitutes, which reuses the chain's derived genesis header and version while checking the
/// supplied storage root before importing it, committing its state where the start
/// (`history::start`) receives the chain from genesis;
/// then the transaction pool within the SDK's default limits (`pool::Limits`) and the
/// import queue, Aura and BABE over GRANDPA's `block_import` selected by each header's pre-runtime
/// digest (`node/src/consensus/hybrid_import_queue.rs`). The Prometheus registry reaches the task
/// manager, client, pool and queue as the SDK's `new_full_parts` passes it; no telemetry worker
/// runs, so no part reports to the endpoints a chain spec lists. The pool's import and finality
/// subscriptions exist before either importer is returned.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which Subtensor's `new_partial` returns"
)]
pub fn new_partial(
    config: &Configuration,
    store: Arc<Store>,
    genesis: Rooted,
) -> Result<Service, sc_service::Error> {
    let _client_guard = phase(config, "client")?;
    {
        // reason: a hard fork is crossed only here, before any SDK writer exists; the run that
        // imports it ends there (`End::Crossed`), and GRANDPA reads the declared set only once
        // the store has crossed it.
        let _import_guard = store.import_lock().write();
        store
            .cross()
            .map_err(|error| sc_service::Error::Other(shukuzo_core::error::report(&error)))?;
    }
    let keystore_container = keystore::prepare(config)
        .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    let mut task_manager =
        TaskManager::new(config.tokio_handle.clone(), config.prometheus_registry())?;
    // Keep the pin receiver with the importers, separate from the queue that owns them.
    let pinning = Arc::default();
    let client_tasks = Startup::new(&mut task_manager, Arc::clone(&pinning));
    let start = crate::history::start(config.network.sync_mode, &store, &config.data_path)
        .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    let client = client(
        config,
        &store,
        Arc::clone(&store),
        Genesis { store: Arc::clone(&store), storage: genesis, commit: start.genesis() },
        Box::new(client_tasks),
    )?;
    let select_chain = LongestChain::new(Arc::clone(&store));
    let startup = Startup::new(&mut task_manager, Arc::default());
    let transaction_pool = build_pool(config, &client, &store, &startup)?;
    // The store writes GRANDPA's authority set when it is created, so GRANDPA loads it and
    // never asks the client for genesis authorities.
    let (grandpa, link) = sc_consensus_grandpa::block_import(
        Arc::clone(&client),
        GRANDPA_JUSTIFICATION_PERIOD,
        &client,
        select_chain.clone(),
        None,
        None,
    )?;
    let (prepared, head_executing) = Import::try_new(
        client_config(config, store.chain()),
        &store,
        Arc::clone(&client),
        grandpa.clone(),
    )?;
    let engines = engines::live(&client, &store, select_chain, prepared, &transaction_pool);
    let consensus = Consensus::try_new(Arc::clone(&store), engines, grandpa, pinning)
        .map_err(engines::client_error)?;
    let import_queue = BasicQueue::new(
        consensus.clone(),
        Box::new(consensus.clone()),
        Some(Box::new(consensus.clone())),
        &startup,
        config.prometheus_registry(),
    );
    Ok(Service {
        task_manager,
        parts: Parts {
            client,
            backend: store,
            keystore_container,
            import_queue,
            transaction_pool,
            link,
            consensus,
            head_executing,
            start,
        },
    })
}

/// The transaction pool over `client` within the limits `params` state, served by one startup
/// task and maintained from the client's import and finality notifications by another.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which `new_partial` returns"
)]
fn build_pool(
    config: &Configuration,
    client: &Arc<Client>,
    store: &Arc<Store>,
    startup: &Startup,
) -> Result<Arc<TransactionPool>, sc_service::Error> {
    let limits = crate::pool::Limits::sdk();
    // reason: `Startup` keeps every future it spawns for the task manager, and the pool spawns
    // one validation per transaction and block.
    let validations: Arc<dyn SpawnNamed> = Arc::new(startup.spawn.clone());
    let (handle, worker) = TransactionPool::try_new(
        Arc::clone(client),
        Arc::clone(store),
        validations,
        config.prometheus_registry(),
        limits,
        config.role,
    )
    .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    let transaction_pool = Arc::new(handle);
    startup.spawn(
        "transaction-pool",
        Some("transaction-pool"),
        supervised(Arc::downgrade(store), "transaction-pool", async move {
            worker.run().await;
            Ok::<(), core::convert::Infallible>(())
        })
        .boxed(),
    );
    let imports = sc_client_api::BlockchainEvents::import_notification_stream(&**client);
    let finalized = sc_client_api::BlockchainEvents::finality_notification_stream(&**client);
    let pool = Arc::clone(&transaction_pool);
    startup.spawn(
        "txpool-notifications",
        Some("transaction-pool"),
        async move {
            // reason: the SDK conversion excludes imports that do not change best.
            let imports = imports
                .filter_map(|notification| {
                    futures::future::ready(
                        sc_transaction_pool_api::ChainEvent::try_from(notification).ok(),
                    )
                })
                .fuse();
            let finality = finalized.map(sc_transaction_pool_api::ChainEvent::from).fuse();
            let mut events = futures::stream::select(imports, finality);
            // Bound: consume one event per pass until both import and finality streams end.
            while let Some(event) = events.next().await {
                sc_transaction_pool_api::MaintainedTransactionPool::maintain(&*pool, event).await;
            }
        }
        .boxed(),
    );
    Ok(transaction_pool)
}

fn voter_keystore(
    config: &Configuration,
    keys: &sp_keystore::KeystorePtr,
) -> Option<sp_keystore::KeystorePtr> {
    if config.role.is_authority() && !config.disable_grandpa {
        Some(Arc::clone(keys))
    } else {
        None
    }
}

/// Subtensor's `new_full` (`node/src/service.rs:330-760`) with the Shukuzo store and import queue:
/// `build_network` with GRANDPA's notification protocol, SDK block requests and a warp-sync
/// provider over the chain input's hard forks; `spawn_tasks` with the SDK's JSON-RPC set,
/// `rpc` replacing `state_queryStorage` and `state_queryStorageAt`, and
/// `substrate-frame-rpc-system` merged, as Subtensor's `create_full` merges it
/// (`node/src/rpc.rs:143`), under `config.rpc`'s servers, limits and unsafe-method policy; then
/// GRANDPA's voter, with the authority keystore when voting. The closing, warp, block-backfill
/// and informant tasks end the store with their errors (`Store::end`). The store's pruning
/// selects the SDK's JSON-RPC set.
enum RpcMode {
    Boundary { p2p_flag: Option<&'static str>, read_width: core::num::NonZeroUsize },
    Legacy(Box<Listeners>),
}

struct Full {
    network: Arc<dyn NetworkService>,
    rpc: Option<RpcHandlers>,
    shutdown: Shutdown,
    boundary: Boundary,
}

#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which Subtensor's `new_full` returns"
)]
#[expect(
    clippy::too_many_lines,
    reason = "`build_network_advanced` returns the transaction handler's controller, whose crate the node does not depend on, so its type cannot be named and the network build, the tasks that follow it and `spawn_tasks` that takes the controller stay in one scope"
)]
fn new_full(
    rpc_mode: RpcMode,
    mut config: Configuration,
    parts: Parts,
    task_manager: &mut TaskManager,
    process_start: &Moment,
    sealing: Option<crate::cli::Sealing>,
) -> Result<Full, sc_service::Error> {
    let Parts {
        client,
        backend: store,
        keystore_container,
        import_queue,
        transaction_pool,
        link,
        consensus: engines,
        head_executing,
        start,
    } = parts;
    let keys = keystore::authorities(&config, &client, keystore_container)?;
    let keystore: sp_keystore::KeystorePtr = Arc::<keystore::Keys>::clone(&keys);
    let consensus = engines.state();
    let _network_guard = phase(&config, "network")?;
    let registry = config.prometheus_registry().cloned();
    let spawn: &dyn SpawnNamed = &task_manager.spawn_handle();
    let essential: &dyn SpawnEssentialNamed = &task_manager.spawn_essential_handle();
    let p2p_flag = match &rpc_mode {
        RpcMode::Boundary { p2p_flag, read_width: _ } => *p2p_flag,
        RpcMode::Legacy(listeners) => listeners.p2p_flag(),
    };
    if p2p_flag.is_none() {
        config.network.listen_addresses.clear();
    }
    let mut net_config = FullNetworkConfiguration::<_, _, Litep2pNetworkBackend>::new(
        &config.network,
        registry.clone(),
    );
    // reason: the node drives SDK warp sync itself and streams its target's state; SDK sync
    // follows in full, which it also does over a store holding finalized state
    // (`warp.rs:240-244`).
    let warping = start.warping();
    net_config.network_config.sync_mode = SyncMode::Full;
    let metrics =
        <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::register_notification_metrics(
            registry.as_ref(),
        );
    let protocol_name = sc_consensus_grandpa::protocol_standard_name(
        &client.info().genesis_hash,
        &config.chain_spec,
    );
    let (grandpa_protocol_config, notification_service) =
        sc_consensus_grandpa::grandpa_peers_set_config::<Block, Litep2pNetworkBackend>(
            protocol_name.clone(),
            metrics.clone(),
            net_config.peer_store_handle(),
        );
    if sealing.is_none() {
        net_config.add_notification_protocol(grandpa_protocol_config);
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the node's clock times warp proof verification from the network's start for its Warp line"
    )]
    let started = std::time::Instant::now();
    let warp_sync_provider: Arc<dyn WarpSyncProvider<Block>> = Arc::new(WarpProvider::new(
        Arc::clone(&store),
        link.shared_authority_set().clone(),
        started,
    ));
    // reason: the public engine configuration supplies sync's block-announce name, so
    // failed backfill requests disconnect through the same protocol as sync (cacb431
    // engine.rs:995-1036), without reconstructing its private name.
    let provider = NetworkServiceProvider::new();
    let peers = &config.network.default_peers_set;
    let peer_places = usize::try_from(peers.in_peers).expect("a u32 fits in usize")
        + usize::try_from(peers.out_peers).expect("a u32 fits in usize");
    let parallel =
        usize::try_from(config.network.max_parallel_downloads).expect("a u32 fits in usize");
    let relay = BlockRequestHandler::<Block, Client>::new::<Litep2pNetworkBackend>(
        provider.handle(),
        &config.protocol_id(),
        config.chain_spec.fork_id(),
        Arc::clone(&client),
        peer_places,
    );
    // reason: one request-count database serves SDK block sync, the startup warp and every
    // state reception and backfill request.
    let requests = Arc::new(
        shukuzo_store::execution::Requests::open(Arc::clone(&store), STATE_REQUEST_CACHE_BYTES)
            .map_err(|error| sc_service::Error::Application(Box::new(error)))?,
    );
    let downloader = crate::request::Downloader::new(
        Arc::clone(&relay.downloader),
        Arc::clone(&store),
        Arc::clone(&requests),
    );
    let block_timeout = relay.request_response_config.request_timeout;
    net_config.add_request_response_protocol(relay.request_response_config);
    spawn.spawn(
        "block-request-handler",
        Some("networking"),
        async move {
            let mut server = relay.server;
            server.run().await;
        }
        .boxed(),
    );
    let history =
        crate::history::protocol(&store.chain().genesis_hash(), config.chain_spec.fork_id());
    let (history_config, history_requests) = crate::history::config(history.clone(), peer_places);
    net_config.add_request_response_protocol(history_config);
    // reason: an answer reads its file bytes from disk.
    spawn.spawn_blocking(
        "history-request-handler",
        Some("networking"),
        crate::history::serve(Arc::clone(&store), history_requests).boxed(),
    );
    if let Some(ranges) = store.history_files() {
        let blocks_per_file = store.chain().blocks_per_file();
        crate::cli::logging::event::Serving::History {
            from: ranges.start() * blocks_per_file,
            to: ranges.end() * blocks_per_file + (blocks_per_file - 1),
        }
        .emit();
    }
    let strategy = sc_service::build_polkadot_syncing_strategy(
        config.protocol_id(),
        config.chain_spec.fork_id(),
        &mut net_config,
        Some(WarpSyncConfig::WithProvider(Arc::clone(&warp_sync_provider))),
        Arc::<crate::request::Downloader>::clone(&downloader),
        Arc::clone(&client),
        &task_manager.spawn_handle(),
        registry.as_ref(),
    )?;
    let mode = if warping { crate::warp::Mode::Warp } else { crate::warp::Mode::Full };
    let strategy =
        crate::warp::Strategy::new(strategy, Arc::clone(&store), Arc::clone(&downloader), mode);
    let sync_transitions = strategy.sync_transitions();
    let announced = strategy.announcements();
    let disconnects = strategy.reputation_disconnects();
    let warp_handle = provider.handle();
    let (engine, sync_service, block_announce_config) = SyncingEngine::new(
        sc_network::config::Roles::from(&config.role),
        Arc::clone(&client),
        registry.as_ref(),
        metrics.clone(),
        &net_config,
        config.protocol_id(),
        config.chain_spec.fork_id(),
        Box::new(DefaultBlockAnnounceValidator),
        Box::new(strategy),
        provider.handle(),
        import_queue.service(),
        net_config.peer_store_handle(),
    )?;
    let block_announce_protocol = block_announce_config.protocol_name().clone();
    // reason: the engine's `tokio::select!` polls its command channel with `select_next_some`,
    // which panics once the channel has ended (`sc-network-sync` `engine.rs:540-561`). The other
    // handles drop with the tasks a stop ends, the voter's first, and one may be the last while an
    // engine poll is under way; the engine's own handle keeps its channel open until its future
    // drops.
    let commands = sync_service.clone();
    let (syncing, mut stopping) = tokio::sync::watch::channel(());
    spawn.spawn_blocking(
        "syncing",
        None,
        async move {
            tokio::select! {
                biased;
                Ok(()) = stopping.changed() => (),
                () = engine.run() => (),
            }
            drop(commands);
            drop(stopping);
        }
        .boxed(),
    );
    // reason: backfill asks for as many blocks per request as the head's sync does.
    let blocks_per_request = config.network.max_blocks_per_request;
    let backfill_start = store.lowest_number();
    let (backfill_waiting, waiting) = tokio::sync::watch::channel(None);
    let (backfill_counts, counts) = tokio::sync::watch::channel(crate::backfill::Counts::default());
    let read_width = match &rpc_mode {
        RpcMode::Boundary { p2p_flag: _, read_width } => *read_width,
        RpcMode::Legacy(listeners) => listeners.width(),
    };
    let reads = crate::boundary::server::read_gate(read_width);
    let unsafe_gate = crate::boundary::server::unsafe_gate_for(&config.rpc);
    let peer_policy = if net_config.network_config.boot_nodes.is_empty() {
        PeerPolicy::Standalone
    } else {
        PeerPolicy::ExpectPeers
    };
    let legacy_listeners = match rpc_mode {
        RpcMode::Boundary { p2p_flag: _, read_width: _ } => None,
        RpcMode::Legacy(listeners) => Some(listeners.release()),
    };
    let (network, system_rpc_tx, tx_handler_controller, sync_service) =
        sc_service::build_network_advanced(BuildNetworkAdvancedParams {
            role: config.role,
            protocol_id: config.protocol_id(),
            fork_id: config.chain_spec.fork_id(),
            ipfs_server: config.network.ipfs_server,
            announce_block: config.announce_block,
            net_config,
            client: Arc::clone(&client),
            transaction_pool: Arc::clone(&transaction_pool),
            spawn_handle: task_manager.spawn_handle(),
            import_queue,
            sync_service,
            block_announce_config,
            network_service_provider: provider,
            metrics_registry: registry.as_ref(),
            metrics,
        })?;
    let (manual, seal_commands) = match sealing {
        Some(choice) => {
            let (sender, receiver) = sealing::commands();
            (Some(sender), Some((choice, receiver)))
        }
        None => (None, None),
    };
    let trigger = if config.role.is_authority() {
        let authoring = authoring::Authoring {
            config: &config,
            client: &client,
            store: &store,
            pool: &transaction_pool,
            consensus: &engines,
            spawn: task_manager.spawn_handle(),
        };
        if config.offchain_worker.enabled {
            let key = sp_core::crypto::KeyTypeId(*b"drnd");
            if keystore.sr25519_public_keys(key).is_empty() {
                let _ = keystore
                    .sr25519_generate_new(key, None)
                    .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
            }
            let workers = sc_offchain::OffchainWorkers::new(sc_offchain::OffchainWorkerOptions {
                runtime_api_provider: Arc::clone(&client),
                keystore: Some(Arc::clone(&keystore)),
                offchain_db: None::<sc_offchain::NoOffchainStorage>,
                transaction_pool: Some(OffchainTransactionPoolFactory::new(Arc::clone(
                    &transaction_pool,
                ))),
                network_provider: Arc::new(Arc::clone(&network)),
                is_validator: true,
                enable_http_requests: true,
                custom_extensions: |_| Vec::new(),
            })?;
            essential.spawn_essential(
                "offchain-workers-runner",
                None,
                workers.run(Arc::clone(&client), task_manager.spawn_handle()).boxed(),
            );
        }
        Some(match seal_commands {
            Some((choice, receiver)) => {
                sealing::seal(&authoring, choice, receiver, sp_timestamp::Timestamp::current())?
            }
            None => authoring.aura(Arc::clone(&sync_service), Arc::clone(&keystore))?,
        })
    } else {
        None
    };
    // reason: a warping store holds no history from genesis when it starts.
    if !warping {
        crate::history::provide(&store, &*network, &history)
            .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    }
    // reason: the client notifies no import of initial sync (SDK `client.rs:589-593`), so the SDK
    // network future (`lib.rs:223-228`) leaves sync's handshake at its first best block; sync
    // announces each best block a store commit moves to here.
    let (announcing, best) = (Arc::clone(&sync_service), Arc::clone(&store));
    spawn.spawn(
        "best-block",
        Some("networking"),
        supervised(Arc::downgrade(&store), "best-block", async move {
            let mut last = best.info().best_hash;
            // Bound: await one commit per pass until `changed` or the wait reports the store's end.
            while let Ok(committed) = best.changed() {
                let info = best.info();
                if info.best_hash != last {
                    last = info.best_hash;
                    announcing.new_best_block_imported(info.best_hash, info.best_number);
                }
                if committed.await.is_err() {
                    break;
                }
            }
            Ok::<(), core::convert::Infallible>(())
        })
        .boxed(),
    );
    // reason: litep2p drops a listen address it cannot bind and starts without it
    // (`litep2p-0.9.5` `transport/common/listener.rs:271`).
    let requested = &config.network.listen_addresses;
    if let Some(flag) = p2p_flag
        && !requested.is_empty()
        && network.listen_addresses().is_empty()
    {
        let addresses: Vec<String> = requested.iter().map(|address| format!("{address}")).collect();
        return Err(sc_service::Error::Other(format!(
            "bind the P2P listener at {}; free it or set another with {flag}",
            addresses.join(", ")
        )));
    }
    let state_protocol = crate::execution::state::protocol(
        &config.protocol_id(),
        &store.chain().genesis_hash(),
        config.chain_spec.fork_id(),
    );
    let (warp_status, warped) = tokio::sync::watch::channel(None);
    let warp_protocol = {
        let (sender, _requests) = async_channel::bounded(1);
        sc_network_sync::warp_request_handler::generate_request_response_config::<
            _,
            Block,
            Litep2pNetworkBackend,
        >(
            config.protocol_id(), store.chain().genesis_hash(), config.chain_spec.fork_id(), sender
        )
        .protocol_name()
        .clone()
    };
    if warping {
        let (begin, checkpoint) = store.chain().warp_start();
        let (set_id, authorities) = match checkpoint {
            Some(checkpoint) => (checkpoint.set_id, checkpoint.authorities.clone()),
            // reason: as SDK warp sync starts from genesis (`warp.rs:323-336`).
            None => (0, warp_sync_provider.current_authorities()),
        };
        let proving = crate::warp::Proving {
            provider: warp_sync_provider,
            begin,
            set_id,
            authorities,
            protocol: warp_protocol.clone(),
            required: config
                .network
                .min_peers_to_start_warp_sync
                .unwrap_or(MIN_PEERS_TO_START_WARP_SYNC),
        };
        let (sdk_client, sdk_downloader) = (Arc::clone(&client), Arc::clone(&downloader));
        let warp_network = crate::warp::Network {
            sync: Arc::clone(&sync_service),
            handle: warp_handle,
            announce: block_announce_protocol.clone(),
            service: Arc::clone(&network),
            state: state_protocol,
            parallel,
            requests: Arc::clone(&requests),
            blocks: Arc::clone(&downloader),
            history: history.clone(),
            fetch: (blocks_per_request, block_timeout),
        };
        spawn.spawn(
            "warp",
            Some("networking"),
            supervised(
                Arc::downgrade(&store),
                "warp",
                crate::warp::warp(
                    Arc::clone(&store),
                    proving,
                    move |target| {
                        WarpSync::new(
                            sdk_client,
                            WarpSyncConfig::WithTarget(target),
                            Some(warp_protocol),
                            sdk_downloader,
                            None,
                        )
                    },
                    engines,
                    warp_network,
                    (start, config.data_path.clone()),
                    warp_status,
                ),
            )
            .boxed(),
        );
    }
    // reason: the blocks below the store's lowest authenticated block come newest first from the
    // peers sync is connected to, each response kept once the store authenticates it.
    spawn.spawn(
        "block-backfill",
        Some("networking"),
        supervised(Arc::downgrade(&store), "block-backfill", {
            let reporting = Arc::clone(&network);
            let disconnecting = Arc::clone(&network);
            let sync = Arc::clone(&sync_service);
            crate::backfill::backfill(
                Arc::clone(&store),
                downloader,
                move || sync.event_stream("block-backfill"),
                crate::backfill::Watches { waiting: backfill_waiting, counts: backfill_counts },
                crate::backfill::Limits {
                    blocks_per_request,
                    justifications: crate::backfill::MAX_HELD_JUSTIFICATIONS,
                    timeout: block_timeout,
                },
                crate::backfill::Handlers {
                    report: move |peer, change| reporting.report_peer(peer, change),
                    disconnect: move |peer| {
                        disconnecting.disconnect_peer(peer, block_announce_protocol.clone())
                    },
                },
            )
        })
        .boxed(),
    );
    let (name, role) = (config.network.node_name.clone(), config.role);
    let pq_keys = Arc::clone(&keys);
    let boundary_manual = manual.clone();
    let informant_trigger = match sealing {
        Some(crate::cli::Sealing::Manual | crate::cli::Sealing::Instant) => {
            crate::informant::Trigger::OnDemand
        }
        Some(crate::cli::Sealing::Interval(period)) => {
            crate::informant::Trigger::Timed(Duration::from_millis(period.get()))
        }
        None if config.force_authoring && role.is_authority() => {
            let info = client.info();
            let selected;
            let code = if info.finalized_state.is_none() {
                store.chain().code().as_ref()
            } else {
                selected = client
                    .state_at(info.best_hash)?
                    .execution_code(sp_core::traits::CallContext::Offchain)
                    .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
                selected.code()
            };
            if code.version().api_version(&sp_core::hashing::blake2_64(b"AuraApi")).is_some() {
                let duration = code
                    .aura_slot_duration()
                    .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
                crate::informant::Trigger::Timed(Duration::from_millis(duration.as_millis()))
            } else {
                crate::informant::Trigger::Peers
            }
        }
        None => crate::informant::Trigger::Peers,
    };
    let (published, status) = tokio::sync::watch::channel(None);
    spawn.spawn(
        "shukuzo-informant",
        None,
        supervised(
            Arc::downgrade(&store),
            "shukuzo-informant",
            crate::informant::run(crate::informant::Params {
                trigger: informant_trigger,
                started: *process_start,
                client: Arc::clone(&client),
                network: Arc::clone(&network),
                transaction_pool: Arc::clone(&transaction_pool),
                sync: Arc::clone(&sync_service),
                announced,
                disconnects,
                store: Arc::clone(&store),
                published,
                backfill_start,
                waiting,
                counts,
                warped,
                head_executing,
            }),
        )
        .boxed(),
    );
    let shared_page =
        create_shared_page(&client, &consensus, &sync_service, &*network, peer_policy)?;
    let chain_events = Arc::new(crate::boundary::server::ChainEventLog::default());
    let forms = Arc::new(crate::boundary::server::FormTracker::new(shared_page.clone()));
    spawn_shared_page_chain(
        spawn,
        &client,
        &store,
        &sync_service,
        &consensus,
        Arc::clone(&chain_events),
        shared_page.clone(),
    );
    if let Some(writer) = &shared_page {
        transaction_pool.attach_shared_page(Arc::clone(writer));
        spawn_shared_page_sync(
            spawn,
            &store,
            &sync_transitions,
            &sync_service,
            &network,
            Arc::clone(writer),
        );
    }
    let boundary = Boundary {
        services: Arc::new(crate::boundary::server::Services {
            store: Arc::clone(&store),
            pool: Arc::clone(&transaction_pool),
            chain_events,
            forms,
            keystore: Arc::clone(&keystore),
            pq_keys: Some(pq_keys),
            unsafe_gate,
            reads,
            runtime: config.tokio_handle.clone(),
            system_rpc_tx: Some(system_rpc_tx.clone()),
            status: status.clone(),
            consensus: consensus.clone(),
            manual_seal: boundary_manual,
            registry: registry.clone(),
            flight: None,
        }),
        shared_page,
    };
    let voter_keys = voter_keystore(&config, &keystore);
    let rpc = match legacy_listeners {
        None => {
            spawn.spawn(
                "on-transaction-imported",
                Some("transaction-pool"),
                sc_service::propagate_transaction_notifications(
                    Arc::clone(&transaction_pool),
                    tx_handler_controller,
                    None,
                )
                .boxed(),
            );
            if let Some(prometheus) = config.prometheus_registry() {
                crate::informant::metrics::register(
                    prometheus,
                    status,
                    config.role,
                    &config.network.node_name,
                    &config.impl_version,
                )?;
            }
            task_manager.keep_alive(config.base_path);
            None
        }
        Some(listeners) => {
            let rpc_builder = Box::new(move |_| {
                let mut module = jsonrpsee::RpcModule::new(());
                crate::rpc::pq_author::register(&mut module, Arc::clone(&keys))?;
                if let Some(sink) = &manual {
                    module
                        .merge(ManualSeal::new(sink.clone()).into_rpc())
                        .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
                }
                Ok(module)
            });
            Some(crate::rpc::spawn_tasks(
                SpawnTasksParams {
                    config,
                    client,
                    backend: Arc::clone(&store),
                    task_manager,
                    keystore: Arc::clone(&keystore),
                    transaction_pool: Arc::clone(&transaction_pool),
                    rpc_builder,
                    network: Arc::clone(&network),
                    system_rpc_tx,
                    tx_handler_controller,
                    sync_service: Arc::clone(&sync_service),
                    telemetry: None,
                },
                listeners,
                &status,
                &consensus,
                sync_transitions,
            )?)
        }
    };
    let voter = if sealing.is_some() {
        core::future::pending().boxed()
    } else {
        sc_consensus_grandpa::run_grandpa_voter(GrandpaParams {
            config: sc_consensus_grandpa::Config {
                gossip_duration: GOSSIP_DURATION,
                justification_generation_period: GRANDPA_JUSTIFICATION_PERIOD,
                name: Some(name),
                observer_enabled: false,
                keystore: voter_keys,
                local_role: role,
                telemetry: None,
                protocol_name,
            },
            link,
            network: Arc::clone(&network),
            sync: sync_service,
            notification_service,
            voting_rule: VotingRulesBuilder::default().build(),
            prometheus_registry: registry,
            shared_voter_state: SharedVoterState::empty(),
            telemetry: None,
            offchain_tx_pool_factory: OffchainTransactionPoolFactory::new(transaction_pool),
        })?
        .boxed()
    };
    let shutdown = consensus::spawn_voter(essential, trigger, voter, syncing);
    // reason: a commit ending a file range waits for closing; the listener is registered
    // before closing probes, so neither an import nor a completed drain can lose its wake.
    spawn_closing(task_manager, store);
    Ok(Full { network, rpc, shutdown, boundary })
}

/// The peers SDK warp sync waits for when none are configured, its crate-private default
/// (cacb431 `network/sync/src/strategy/warp.rs:49`).
const MIN_PEERS_TO_START_WARP_SYNC: usize = 3;

/// The time GRANDPA expects a message to take to gossip across the network, as Subtensor's node
/// sets it.
const GOSSIP_DURATION: Duration = Duration::from_millis(333);

fn spawn_closing(task_manager: &mut TaskManager, store: Arc<Store>) {
    let closing = closing(Arc::downgrade(&store));
    // reason: the SDK registers a task only when it starts; a queued worker must not own Store.
    task_manager.keep_alive(crate::closing::guard(move |error| {
        let _ = store.end(End::Failed(Arc::new(error)));
    }));
    // reason: closing ends the store with its own failure, so its task is an ordinary one: the
    // SDK's essential-task wrapper would log its end without the cause first.
    task_manager.spawn_handle().spawn_blocking("closing", None, closing.boxed());
}

#[expect(
    clippy::disallowed_types,
    reason = "the closing worker must not keep the store open once the node drops it"
)]
fn closing(store: std::sync::Weak<Store>) -> impl Future<Output = ()> {
    let mut stopped = crate::closing::guard({
        let store = std::sync::Weak::<Store>::clone(&store);
        move |error| {
            if let Some(store) = store.upgrade() {
                let _ = store.end(End::Failed(Arc::new(error)));
            }
        }
    });
    async move {
        let Some(store) = store.upgrade() else { return };
        // Bound: close and await one commit per pass until closing fails or the store ends.
        loop {
            // reason: a wait's error is an end the store already holds.
            let Ok(committed) = store.changed() else { break };
            // reason: `Store::close` records its own failure; the pruning after each closing
            // fails as this worker.
            if let Err(error) = store.close_all() {
                let _ = store.end(End::Failed(Arc::new(error)));
                break;
            }
            if committed.await.is_err() {
                break;
            }
        }
        let _ = stopped.0.take();
    }
}

/// `new_full` on litep2p, the SDK's default network backend (`NetworkBackendType`).
///
/// Subtensor's `build_full` selects it unless `--network-backend libp2p` names the other
/// (`node/src/service.rs:701-731`). The shutdown function takes the manager on a stop; its
/// returned future waits for the voter and then the sync engine to drop before cancelling the
/// network. A failed start returns the manager with its error, so the failure is reported before
/// its tasks end.
/// `reserve` starts listening for JSON-RPC and Prometheus before the store opens.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which Subtensor's `new_full` returns"
)]
pub fn start(
    listeners: Listeners,
    config: Configuration,
    service: Service,
    process_start: &Moment,
    sealing: Option<crate::cli::Sealing>,
) -> Result<Started, StartFailure> {
    let Service { mut task_manager, parts } = service;
    let started = new_full(
        RpcMode::Legacy(Box::new(listeners)),
        config,
        parts,
        &mut task_manager,
        process_start,
        sealing,
    );
    match started {
        Ok(Full { network, rpc, shutdown, boundary: _ }) => Ok(Started {
            task_manager,
            network,
            rpc: rpc.expect("legacy start always spawns RpcHandlers"),
            shutdown,
        }),
        Err(error) => Err(StartFailure { error, task_manager }),
    }
}

/// Starts the node in boundary mode without opening any client RPC or Prometheus sockets in the
/// node process, returning the node task handles and the stateless boundary context.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which Subtensor's `new_full` returns"
)]
pub fn start_with_boundary(
    p2p_flag: Option<&'static str>,
    read_width: core::num::NonZeroUsize,
    config: Configuration,
    service: Service,
    process_start: &Moment,
    sealing: Option<crate::cli::Sealing>,
) -> Result<(StartedBoundary, Boundary), StartFailure> {
    let Service { mut task_manager, parts } = service;
    let started = new_full(
        RpcMode::Boundary { p2p_flag, read_width },
        config,
        parts,
        &mut task_manager,
        process_start,
        sealing,
    );
    match started {
        Ok(Full { network, rpc: _, shutdown, boundary }) => {
            Ok((StartedBoundary { task_manager, network, shutdown }, boundary))
        }
        Err(error) => Err(StartFailure { error, task_manager }),
    }
}

/// Started boundary-mode node handles holding no client RPC or Prometheus sockets.
pub struct StartedBoundary {
    pub task_manager: TaskManager,
    pub network: Arc<dyn NetworkService>,
    pub shutdown: Shutdown,
}

/// Node-side boundary services and shared status page publisher wired to a started node.
pub struct Boundary {
    services: Arc<crate::boundary::server::Services>,
    shared_page: Option<Arc<SharedPageWriter>>,
}

/// Handle owning the spawned boundary socket handler tasks.
#[derive(Debug)]
pub struct BoundaryServer(crate::boundary::server::Server);

impl BoundaryServer {
    /// Waits for every spawned boundary handler task to exit after peer sockets close.
    pub async fn join(self) {
        self.0.join().await;
    }
}

impl Boundary {
    /// Linux shared status page writer (`None` on platforms without `memfd`/`eventfd`).
    pub fn shared_page(&self) -> Option<&Arc<SharedPageWriter>> {
        self.shared_page.as_ref()
    }

    /// Spawns blocking handlers for `fast` and `control` sockets and pure async Tokio tasks for
    /// `flight` sockets.
    pub fn serve_lanes(
        &self,
        fast: Vec<std::os::unix::net::UnixStream>,
        control: Vec<std::os::unix::net::UnixStream>,
        flight: Vec<std::os::unix::net::UnixStream>,
    ) -> BoundaryServer {
        BoundaryServer(crate::boundary::server::Server::spawn_lanes(
            fast,
            control,
            flight,
            &self.services,
        ))
    }

    /// Attaches a `shukuzo_workers::pool::Pool` to back `FlightExec` on the Flight lane.
    pub fn with_flight_pool<K: PartialEq + Send + Sync + 'static>(
        self,
        pool: Arc<shukuzo_workers::pool::Pool<K>>,
    ) -> Self {
        let store = Arc::clone(&self.services.store);
        let bridge = crate::boundary::server::flight_pool_bridge(store, pool);
        let services = Arc::new(self.services.with_flight(bridge));
        Self { services, shared_page: self.shared_page }
    }
}

fn chain_update(
    client: &Client,
    consensus: &tokio::sync::watch::Receiver<Arc<consensus::ConsensusMode>>,
) -> ChainUpdate {
    let info = client.info();
    ChainUpdate {
        seq: 0,
        best_hash: info.best_hash.0,
        best_number: info.best_number,
        finalized_hash: info.finalized_hash.0,
        finalized_number: info.finalized_number,
        number_leaves: u32::try_from(info.number_leaves).unwrap_or(u32::MAX),
        block_gap: info.block_gap.map(|gap| (gap.start, gap.end)),
        has_finalized_state: info.finalized_state.is_some(),
        is_babe: matches!(consensus.borrow().as_ref(), consensus::ConsensusMode::Babe(_)),
    }
}

#[derive(Clone, Copy)]
enum PeerPolicy {
    Standalone,
    ExpectPeers,
}

#[expect(
    clippy::result_large_err,
    reason = "the service helper propagates `sc_service::Error` into `new_full`"
)]
fn create_shared_page(
    client: &Client,
    consensus: &tokio::sync::watch::Receiver<Arc<consensus::ConsensusMode>>,
    sync_service: &sc_network_sync::SyncingService<Block>,
    network: &dyn NetworkService,
    peer_policy: PeerPolicy,
) -> Result<Option<Arc<SharedPageWriter>>, sc_service::Error> {
    let info = client.info();
    let mut flags: u32 = 0;
    if sync_service.is_major_syncing() {
        flags |= shukuzo_workers::shared_page::IS_MAJOR_SYNCING;
    }
    if matches!(consensus.borrow().as_ref(), consensus::ConsensusMode::Babe(_)) {
        flags |= shukuzo_workers::shared_page::IS_BABE;
    }
    if info.finalized_state.is_some() {
        flags |= shukuzo_workers::shared_page::HAS_FINALIZED_STATE;
    }
    if !network.listen_addresses().is_empty() {
        flags |= shukuzo_workers::shared_page::IS_LISTENING;
    }
    if matches!(peer_policy, PeerPolicy::ExpectPeers) {
        flags |= shukuzo_workers::shared_page::SHOULD_HAVE_PEERS;
    }
    if info.block_gap.is_some() {
        flags |= shukuzo_workers::shared_page::HAS_BLOCK_GAP;
    }
    let mut initial = Snapshot::initial(&info.genesis_hash.0, flags);
    initial.best_hash = info.best_hash.0;
    initial.best_number = info.best_number;
    initial.finalized_hash = info.finalized_hash.0;
    initial.finalized_number = info.finalized_number;
    if let Some(gap) = info.block_gap {
        initial.block_gap_start = gap.start;
        initial.block_gap_end = gap.end;
    }
    initial.number_leaves = u32::try_from(info.number_leaves).unwrap_or(u32::MAX);
    initial.connected_peers = u64::try_from(network.sync_num_connected()).unwrap_or(u64::MAX);
    open_shared_page(&initial)
        .map_err(|error| sc_service::Error::Other(format!("create shared status page: {error}")))
}

fn open_shared_page(
    initial: &Snapshot,
) -> Result<Option<Arc<SharedPageWriter>>, rustix::io::Errno> {
    cfg_select! {
        target_os = "linux" => {
            SharedPageWriter::try_new(initial).map(|writer| Some(Arc::new(writer)))
        }
        _ => {
            match SharedPageWriter::try_new(initial) {
                Ok(writer) => Ok(Some(Arc::new(writer))),
                Err(rustix::io::Errno::NOSYS) => Ok(None),
                Err(error) => Err(error),
            }
        }
    }
}

fn record_import_event(
    import: &sc_client_api::BlockImportNotification<Block>,
    client: &Client,
    sync_service: &sc_network_sync::SyncingService<Block>,
    consensus: &tokio::sync::watch::Receiver<Arc<consensus::ConsensusMode>>,
    chain_events: &crate::boundary::server::ChainEventLog,
    writer: Option<&SharedPageWriter>,
) {
    let event =
        crate::boundary::wire::ChainEventKind::Imported(crate::boundary::wire::BlockImportRecord {
            hash: import.hash,
            parent: import.header.parent_hash,
            number: import.header.number,
            origin: crate::boundary::wire::WireBlockOrigin::from(import.origin),
            is_new_best: import.is_new_best,
            is_major_syncing: sync_service.is_major_syncing(),
        });
    let publish = writer.map(|page| (page, chain_update(client, consensus)));
    let _ = chain_events
        .append_and_publish(event, publish.as_ref().map(|(page, update)| (*page, update)));
}

fn record_finality_event(
    finalized: &sc_client_api::FinalityNotification<Block>,
    client: &Client,
    consensus: &tokio::sync::watch::Receiver<Arc<consensus::ConsensusMode>>,
    chain_events: &crate::boundary::server::ChainEventLog,
    writer: Option<&SharedPageWriter>,
) {
    let event = crate::boundary::wire::ChainEventKind::Finalized {
        hash: finalized.hash,
        number: finalized.header.number,
        stale_heads: Vec::from(finalized.stale_heads.as_ref()),
    };
    let publish = writer.map(|page| (page, chain_update(client, consensus)));
    let _ = chain_events
        .append_and_publish(event, publish.as_ref().map(|(page, update)| (*page, update)));
}

fn spawn_shared_page_chain(
    spawn: &dyn SpawnNamed,
    client: &Arc<Client>,
    store: &Arc<Store>,
    sync_service: &Arc<sc_network_sync::SyncingService<Block>>,
    consensus: &tokio::sync::watch::Receiver<Arc<consensus::ConsensusMode>>,
    chain_events: Arc<crate::boundary::server::ChainEventLog>,
    writer: Option<Arc<SharedPageWriter>>,
) {
    let mut imports = client.import_notification_stream().fuse();
    let mut finality = client.finality_notification_stream().fuse();
    let client = Arc::clone(client);
    let watched_store = Arc::clone(store);
    let sync_service = Arc::clone(sync_service);
    let mut consensus = consensus.clone();
    spawn.spawn(
        "shared-page-chain",
        None,
        supervised(Arc::downgrade(store), "shared-page-chain", async move {
            let mut committed = watched_store.changed().ok();
            // Bound: appends one chain event per import or finalization and publishes chain
            // snapshots until the notification streams close.
            loop {
                tokio::select! {
                    import = imports.next() => {
                        let Some(import) = import else { break };
                        record_import_event(&import, &client, &sync_service, &consensus, &chain_events, writer.as_deref());
                    }
                    finalized = finality.next() => {
                        let Some(finalized) = finalized else { break };
                        record_finality_event(&finalized, &client, &consensus, &chain_events, writer.as_deref());
                    }
                    changed = consensus.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        if let Some(page) = &writer {
                            let update = chain_update(&client, &consensus);
                            chain_events.publish_current(page, &update);
                        }
                    }
                    changed = async {
                        match &mut committed {
                            Some(wait) => wait.await,
                            None => core::future::pending().await,
                        }
                    } => {
                        if changed.is_err() {
                            committed = None;
                            continue;
                        }
                        if let Some(page) = &writer {
                            let update = chain_update(&client, &consensus);
                            chain_events.publish_current(page, &update);
                        }
                        committed = watched_store.changed().ok();
                    }
                }
            }
            Ok::<(), core::convert::Infallible>(())
        })
        .boxed(),
    );
}

fn spawn_shared_page_sync(
    spawn: &dyn SpawnNamed,
    store: &Arc<Store>,
    sync_transitions: &Arc<crate::warp::syncing::Syncing>,
    sync_service: &Arc<sc_network_sync::SyncingService<Block>>,
    network: &Arc<dyn NetworkService>,
    writer: Arc<SharedPageWriter>,
) {
    let (mut is_major_syncing, mut transitions) = sync_transitions.subscribe();
    let mut is_listening = !network.listen_addresses().is_empty();
    let mut connected_peers = u64::try_from(network.sync_num_connected()).unwrap_or(u64::MAX);
    let mut events = sync_service.event_stream("shared-page-sync").fuse();
    let sync_service = Arc::clone(sync_service);
    let network = Arc::clone(network);
    spawn.spawn(
        "shared-page-sync",
        None,
        supervised(Arc::downgrade(store), "shared-page-sync", async move {
            writer.publish_sync(SyncUpdate { is_major_syncing, is_listening, connected_peers });
            // Bound: publishes one sync update whenever major-sync, peer count, or listen status
            // changes until sync streams close.
            loop {
                tokio::select! {
                    transition = transitions.recv() => {
                        match transition {
                            Ok(next) => is_major_syncing = next,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                is_major_syncing = sync_service.is_major_syncing();
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                        is_listening = !network.listen_addresses().is_empty();
                        connected_peers =
                            u64::try_from(network.sync_num_connected()).unwrap_or(u64::MAX);
                        writer.publish_sync(SyncUpdate {
                            is_major_syncing,
                            is_listening,
                            connected_peers,
                        });
                    }
                    event = events.next() => {
                        if event.is_none() {
                            break;
                        }
                        let next_major = sync_service.is_major_syncing();
                        let next_listening = !network.listen_addresses().is_empty();
                        let next_peers =
                            u64::try_from(network.sync_num_connected()).unwrap_or(u64::MAX);
                        if next_major != is_major_syncing
                            || next_listening != is_listening
                            || next_peers != connected_peers
                        {
                            is_major_syncing = next_major;
                            is_listening = next_listening;
                            connected_peers = next_peers;
                            writer.publish_sync(SyncUpdate {
                                is_major_syncing,
                                is_listening,
                                connected_peers,
                            });
                        }
                    }
                }
            }
            Ok::<(), core::convert::Infallible>(())
        })
        .boxed(),
    );
}

/// A started node's tasks, network, JSON-RPC handlers and shutdown.
pub struct Started {
    pub task_manager: TaskManager,
    pub network: Arc<dyn NetworkService>,
    pub rpc: RpcHandlers,
    pub shutdown: Shutdown,
}

/// A failed start's error, with the tasks the start had begun.
pub struct StartFailure {
    pub error: sc_service::Error,
    pub task_manager: TaskManager,
}

pub(crate) type GrandpaBlockImport =
    sc_consensus_grandpa::GrandpaBlockImport<Store, Block, Client, LongestChain<Store, Block>>;

#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "the SDK macro's expansion uses `RefCell`, `Into` and `transmute`"
)]
#[expect(
    clippy::result_large_err,
    reason = "`sp_api::impl_runtime_apis!` fixes the signature of the closures it expands to"
)]
pub mod runtime_apis;

#[cfg(test)]
mod tests;
