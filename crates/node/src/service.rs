//! Subtensor's service over `Store`, in the SDK template's two steps.
//!
//! `new_partial` assembles the client, transaction pool and import queue, replacing only the
//! `sc_client_db`-typed body of `sc_service::new_full_parts_with_genesis_builder`, and `new_full`
//! the network, GRANDPA's voter and the SDK's node tasks and JSON-RPC. The module follows
//! Subtensor's `node/src/service.rs`.

#![expect(
    clippy::pub_use,
    reason = "`pool`, `prepared`, `rpc`, `consensus`, `engines` and `runtime_apis` have their external interface at the service path, which main, the benches and the integration tests use"
)]

/// P, the available parallelism: JSON-RPC serves on P threads, and its throughput, fairness and
/// lag are stated against P. CPU availability is runtime-dependent, so the constant selects the
/// upstream function.
#[expect(
    clippy::disallowed_methods,
    reason = "the one definition of P that every command, the serving limit and the tests share"
)]
#[expect(
    clippy::min_ident_chars,
    reason = "the serving limits, their fairness and lag are stated against P, and every command spells it"
)]
pub(crate) const P: fn() -> std::io::Result<core::num::NonZeroUsize> =
    std::thread::available_parallelism;

pub use crate::pool::TransactionPool;
pub use crate::pool::validation::Valid;
pub use crate::prepared::Import;
pub use crate::rpc::concurrency::TARGET;
pub use crate::rpc::{Listeners, listen};
pub use consensus::{Consensus, ConsensusMode, GRANDPA_VOTER, Shutdown, Voter};
pub use engines::Engines;

use core::num::NonZeroU32;
use core::time::Duration;
use std::borrow::Cow;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::future::{BoxFuture, Shared};
use futures::{FutureExt as _, StreamExt as _};
use parking_lot::Mutex;
use rayon::ThreadPool;
use sc_client_api::HeaderBackend as _;
use sc_client_api::backend::{Backend as _, TrieCacheContext};
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_consensus::{BasicQueue, ImportQueue as _, LongestChain};
use sc_consensus_grandpa::{GrandpaParams, LinkHalf, SharedVoterState, VotingRulesBuilder};
use sc_executor::RuntimeVersionOf as _;
use sc_executor::error::WasmError;
use sc_executor_common::runtime_blob::RuntimeBlob;
use sc_network::config::{FullNetworkConfiguration, NodeKeyConfig, Secret, ed25519};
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
use shukuzo_executor::{Executor, create_cache_directory};
use shukuzo_sql::session::control::PlanningWorker;
use shukuzo_store::chain::{Chain, Request};
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::{End, Randomness, SeedableRandomState, Store};
use sp_consensus::block_validation::DefaultBlockAnnounceValidator;
use sp_core::H256;
use sp_core::crypto::AccountId32;
use sp_core::traits::{
    FetchRuntimeCode as _, RuntimeCode, SpawnEssentialNamed, SpawnNamed, WrappedRuntimeCode,
};
use sp_storage::Storage;
use substrate_frame_rpc_system::{System, SystemApiServer};
use substrate_prometheus_endpoint::PrometheusError;
use substrate_prometheus_endpoint::prometheus::HistogramTimer;

use crate::service::engines::{client_error, historical_parts};
use crate::service::proof::WarpProvider;

pub(crate) mod consensus;
pub(crate) mod engines;
mod proof;
mod proven;

pub type ClientOf<B, E> =
    sc_service::client::Client<B, LocalCallExecutor<Block, B, E>, Block, RuntimeApi>;

pub type Client = ClientOf<Store, Executor<HostFunctions>>;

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
    pub genesis: Arc<Storage>,
    pub keystore_container: KeystoreContainer,
    pub import_queue: BasicQueue<Block>,
    pub transaction_pool: Arc<TransactionPool>,
    pub link: GrandpaLinkHalf,
    pub serving: Arc<tokio::sync::Semaphore>,
    pub consensus: Consensus,
    pub voter: Voter,
}

type StartupTask = Arc<Shared<BoxFuture<'static, ()>>>;

#[derive(Clone)]
struct Startup {
    spawn: SpawnTaskHandle,
    essential: SpawnEssentialTaskHandle,
    #[expect(
        clippy::disallowed_types,
        reason = "the queued startup futures belong to the task manager, and a spawn handle must not keep them alive"
    )]
    tasks: std::sync::Weak<Mutex<Vec<StartupTask>>>,
}

impl Startup {
    fn new(manager: &mut TaskManager) -> Self {
        let tasks = Arc::new(Mutex::new(Vec::new()));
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

/// The bytes each store cache and each assembled receive resource may own; one receive budget
/// spans its proof and entry files.
pub const CACHE_BYTES: u64 = 256 << 20;

pub const EXECUTION_CACHE_BYTES: usize = 4 << 20;
pub const STATE_REQUEST_CACHE_BYTES: usize = 1 << 20;

/// The bytes the RPC runtime-call memo may own, as its owner `rpc::memo` sets them.
pub const CALL_MEMO_BYTES: usize = crate::rpc::memo::CALL_MEMO_BYTES;

/// Provisional managed kept descriptors beside the store's pool threads; native workload selection
/// remains unmeasured.
pub const OPEN_FILES: NonZeroU32 = NonZeroU32::new(1024).unwrap();

/// Closing tasks one store runs at once, the closing pool's width on larger machines; it bounds
/// simultaneous workspaces, not throughput.
pub const CLOSING_WORKERS: usize = 8;

/// Each planning worker's stack. At P workers the process reserves 8 P MiB of stack address space.
pub const PLANNING_STACK_BYTES: usize = 8 << 20;

/// The process's SQL planning pool, at available parallelism, separate from async serving and
/// native source workers. Jobs retain their resources until they end, including after cancellation.
pub fn planning_worker() -> Result<PlanningWorker, std::io::Error> {
    let pool = planning_pool()?;
    Ok(PlanningWorker::new(move |job| pool.spawn(job)))
}

fn planning_pool() -> Result<Arc<ThreadPool>, std::io::Error> {
    pool("sql-plan", P()?.get(), Some(PLANNING_STACK_BYTES))
}

/// The state and closing pools one node process gives its store.
///
/// Their threads are named `state-{i}` and `closing-{i}`, within Linux's 15-byte thread name, so a
/// thread listing, a sampler or a panic message attributes their work.
pub fn pools() -> Result<shukuzo_store::Pools, std::io::Error> {
    let parallelism = P()?.get();
    Ok(shukuzo_store::Pools {
        state: pool("state", parallelism, None)?,
        closing: pool("closing", parallelism.min(CLOSING_WORKERS), None)?,
        sync: shukuzo_store::sync::issue,
    })
}

/// A pool of `threads` threads named `{role}-{i}`, each with `stack` bytes of stack where given.
fn pool(
    role: &'static str,
    threads: usize,
    stack: Option<usize>,
) -> Result<Arc<ThreadPool>, std::io::Error> {
    let builder = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(move |index| format!("{role}-{index}"));
    let builder = match stack {
        Some(bytes) => builder.stack_size(bytes),
        None => builder,
    };
    builder.build().map(Arc::new).map_err(std::io::Error::other)
}

/// Builds rayon's global pool once, at the machine's available parallelism.
///
/// The binary owns it: wasmtime's parallel compilation reaches it from any thread outside a pool
/// (`rayon-core-1.13.0/src/registry.rs:162,324-334`), which would otherwise build it lazily.
pub fn global_pool() -> Result<(), std::io::Error> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(P()?.get())
        .build_global()
        .map_err(std::io::Error::other)
}

/// GRANDPA imports a block's justification, and its voter persists one, only every this many
/// blocks, or when the block enacts a set change, as Subtensor's node does
/// (`node/src/service.rs:46-48,662`).
pub const GRANDPA_JUSTIFICATION_PERIOD: u32 = 512;

/// The chain input `document` under `config`, its chain typed by the process's one executor.
///
/// The client built over a store of that chain executes on this executor. The caller supplies the
/// SDK cache path for execution; offline readers leave it absent so a missing store creates
/// nothing.
pub fn chain(
    config: &Configuration,
    document: &[u8],
    cache_path: Option<&Path>,
    blocks_per_file: Option<NonZeroU32>,
) -> Result<(Request, Storage), shukuzo_store::StoreError> {
    let _chain_guard = phase(
        config,
        "shukuzo_start_chain_time",
        "Time [s] of typing the chain input by its runtime at start",
    )?;
    Request::new(document, &executor(&config.executor, cache_path)?, blocks_per_file)
}

/// One observation of the cold-start phase `name`, from now to the timer's drop, in `config`'s
/// registry where it has one; each phase runs once per process, so it registers its own.
fn phase(
    config: &Configuration,
    name: &str,
    help: &str,
) -> Result<Option<HistogramTimer>, PrometheusError> {
    config
        .prometheus_registry()
        .map(|registry| {
            shukuzo_store::metrics::histogram(registry, name, help).map(|phase| phase.start_timer())
        })
        .transpose()
}

/// Shukuzo's executor for sc-cli's runtime settings, with `HEAP_PAGES`: `max_runtime_instances`
/// calls at once (`execution::instances`) and `runtime_cache_size` runtimes kept.
fn executor(
    config: &ExecutorConfiguration,
    cache_path: Option<&Path>,
) -> Result<Executor<HostFunctions>, WasmError> {
    let Ok(instances) = u32::try_from(config.max_runtime_instances) else {
        return Err(refused(config));
    };
    let (Some(instances), Some(runtimes)) =
        (NonZeroU32::new(instances), NonZeroU32::new(u32::from(config.runtime_cache_size)))
    else {
        return Err(refused(config));
    };
    Executor::new(HEAP_PAGES, instances, runtimes, cache_path)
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
    sync: shukuzo_store::sync::Synchronize,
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
            shukuzo_store::sync::directory(sync, parent);
        }
    }
    for level in &levels {
        shukuzo_store::sync::directory(sync, level);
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
    pools: shukuzo_store::Pools,
    hasher: SeedableRandomState,
) -> shukuzo_store::Resources {
    shukuzo_store::Resources {
        hasher,
        pools,
        budgets: shukuzo_store::Budgets { cache_bytes: CACHE_BYTES, open_files: OPEN_FILES },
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
    std::io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// The refusal of `path`, which is not a directory where the node keeps its data.
fn not_a_directory(path: &Path) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::NotADirectory,
        format!("{} is not a directory", path.display()),
    )
}

/// Reads the fixed operator inputs the Store and SDK select at startup.
#[expect(
    clippy::disallowed_methods,
    reason = "the operator sets the size of each runtime blob in their own directory, and the store validates each as a runtime"
)]
pub fn overrides(path: Option<&Path>) -> Result<Vec<Vec<u8>>, std::io::Error> {
    let mut blobs = Vec::new();
    if let Some(path) = path {
        for entry in std::fs::read_dir(path)? {
            let file = entry?.path();
            if file.extension().is_some_and(|extension| extension == "wasm") {
                blobs.push(std::fs::read(file)?);
            }
        }
    }
    Ok(blobs)
}

/// The service's store of `chain` under `config` and its resolved network key.
///
/// Any mode but warp is refused where the
/// chain's first hard fork is not genesis and the store holds no state at or after it, since
/// GRANDPA's set enters with that hard fork's state import and SDK GRANDPA cannot follow finality
/// from genesis there. A store holding that state syncs on in full sync under either mode, as the
/// SDK switches warp to full over a synced database (`warp.rs:240-244`).
///
/// An archive warp-syncs as a window does: the SDK refuses warp sync only for a client that
/// `requires_full_sync` (`builder.rs:1418-1424`), which the store never does, since it executes
/// every block it backfills behind the warp target.
#[expect(
    clippy::result_large_err,
    reason = "sc-cli's own `sc_cli::Error`, whose application errors render as themselves on the operator's Error line"
)]
pub fn open(
    config: &Configuration,
    chain: Request,
    pruning: shukuzo_store::pruning::Request,
    resources: shukuzo_store::Resources,
    randomness: &Randomness,
) -> Result<(Arc<Store>, NodeKeyConfig), sc_cli::Error> {
    data_path(config.base_path.path(), &config.data_path)?;
    let directory = store_directory(&config.data_path);
    let admission = Store::admit_to_create(&directory, CACHE_BYTES).map_err(stored)?;
    open_admitted(config, admission, chain, pruning, resources, randomness)
}

/// Open the store under its admission lock. Read an existing identity before writable open,
/// and generate a missing identity only after the store opens.
#[expect(
    clippy::result_large_err,
    reason = "sc-cli's own error preserves the native Store and SDK key error displays"
)]
pub fn open_admitted(
    config: &Configuration,
    admission: shukuzo_store::Admission,
    chain: Request,
    pruning: shukuzo_store::pruning::Request,
    resources: shukuzo_store::Resources,
    randomness: &Randomness,
) -> Result<(Arc<Store>, NodeKeyConfig), sc_cli::Error> {
    let sync = config.network.sync_mode;
    let (hash, number) = chain.first_hard_fork();
    let full = number != 0 && !sync.is_warp();
    let existing = admission.exists();
    // reason: only a store that published a head can hold the first hard fork's state.
    if full && !admission.has_head().map_err(stored)? {
        return Err(unwarped(number, &hash));
    }
    let existing_key = existing_node_key(&config.network.node_key)?;
    let overrides = overrides(config.wasm_runtime_overrides.as_deref())?;
    let _ = crate::rpc::keystore::location(config)?;
    let _ = existing_directory(&config.data_path.join("executor"))?;
    let sync_with = resources.pools.sync;
    let registry = config.prometheus_registry();
    let accepted = admission
        .accept(chain, overrides, pruning, resources, registry, randomness)
        .map_err(stored)?;
    // reason: a refused start makes nothing, so the directories a new store needs are made after
    // every refusal the node and the store decide from their inputs.
    data_directories(config.base_path.path(), &config.data_path, sync_with)?;
    let mut opening = accepted.opening().map_err(stored)?;
    let store = loop {
        match opening {
            shukuzo_store::Opening::Ready(store) => break store,
            shukuzo_store::Opening::Work(work) => {
                crate::cli::logging::event::Settling::announce(work.step());
                opening = work.run().map_err(stored)?;
            }
        }
    };
    if !existing {
        let _ = create_cache_directory(&config.data_path.join("executor"))
            .map_err(|error| stored(shukuzo_store::StoreError::from(error)))?;
    }
    let key = match existing_key {
        Some(key) => key,
        None => {
            let key = config.network.node_key.clone().into_keypair()?;
            NodeKeyConfig::Ed25519(Secret::Input(key.secret()))
        }
    };
    Ok((store, key))
}

/// Read an existing SDK node key without creating one where the path is absent.
///
/// # Errors
///
/// Returns the key file's read error, an unresolved link at its name, or a key that does not
/// decode.
pub fn existing_node_key(config: &NodeKeyConfig) -> Result<Option<NodeKeyConfig>, std::io::Error> {
    const KEY_BYTES: usize = 32;
    const HEX_BYTES: usize = 2 * KEY_BYTES;
    let NodeKeyConfig::Ed25519(Secret::File(path)) = config else { return Ok(None) };
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // reason: an unresolved link already occupies the name and prevents SDK generation.
            return match std::fs::symlink_metadata(path) {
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
        result.map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    Ok(Some(NodeKeyConfig::Ed25519(Secret::Input(secret))))
}

/// The error of a store the service cannot open.
fn stored(error: shukuzo_store::StoreError) -> sc_cli::Error {
    sc_cli::Error::Application(Box::new(error))
}

/// The refusal of full sync where GRANDPA cannot follow finality from genesis.
fn unwarped(number: u32, hash: &H256) -> sc_cli::Error {
    sc_cli::Error::Application(Box::<dyn core::error::Error + Send + Sync>::from(format!(
        "--sync full follows GRANDPA from genesis, but the chain's first hard fork is block {number} {hash:?} and the store holds no state from it; start with --sync warp"
    )))
}

struct Genesis {
    store: Arc<Store>,
    storage: Arc<Storage>,
    commit: bool,
}

impl BuildGenesisBlock<Block> for Genesis {
    type BlockImportOperation = shukuzo_store::BlockImportOperation;

    fn build_genesis_block(self) -> sp_blockchain::Result<(Block, Self::BlockImportOperation)> {
        use sc_client_api::backend::BlockImportOperation as _;
        let chain = self.store.chain();
        let mut operation = self.store.begin_operation()?;
        let root = operation.set_genesis_state(
            Arc::unwrap_or_clone(self.storage),
            self.commit,
            chain.code().version().state_version(),
        )?;
        if root != chain.genesis().state_root {
            return Err(sp_blockchain::Error::InvalidStateRoot);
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
) -> Result<Arc<ClientOf<B, Executor<HostFunctions>>>, sc_service::Error> {
    let chain = store.chain();
    let wasm = chain.executor().for_state_machine();
    client_with(
        client_config(config, chain),
        config.prometheus_registry().cloned(),
        store,
        backend,
        genesis,
        spawn,
        &wasm,
    )
}

/// The SDK client settings `config` selects for a client of `chain`.
pub fn client_config(config: &Configuration, chain: &Chain) -> ClientConfig<Block> {
    ClientConfig {
        offchain_worker_enabled: config.offchain_worker.enabled,
        offchain_indexing_api: config.offchain_worker.indexing_enabled,
        wasm_runtime_overrides: config.wasm_runtime_overrides.clone(),
        no_genesis: config.no_genesis(),
        wasm_runtime_substitutes: chain
            .substitutes()
            .values()
            .map(|(number, code)| (*number, Vec::from(code.blob())))
            .collect(),
        enable_import_proof_recording: false,
    }
}

#[expect(clippy::result_large_err, reason = "The service uses the SDK error type.")]
fn client_with<
    B: sc_client_api::Backend<Block> + 'static,
    G: BuildGenesisBlock<Block, BlockImportOperation = B::BlockImportOperation>,
    E: sp_core::traits::CodeExecutor + sc_executor::RuntimeVersionOf,
>(
    client_config: ClientConfig<Block>,
    metrics: Option<substrate_prometheus_endpoint::Registry>,
    store: &Store,
    backend: Arc<B>,
    genesis: G,
    spawn: Box<dyn SpawnNamed>,
    executor: &E,
) -> Result<Arc<ClientOf<B, E>>, sc_service::Error> {
    let chain = store.chain();
    let extensions = ExecutionExtensions::new(None, Arc::new(executor.clone()));
    let call_executor = LocalCallExecutor::new(
        Arc::clone(&backend),
        executor.clone(),
        client_config.clone(),
        extensions,
    )?;
    Ok(Arc::new(sc_service::client::Client::new(
        backend,
        call_executor,
        spawn,
        genesis,
        chain.fork_blocks().clone(),
        chain.bad_blocks().clone(),
        metrics,
        None,
        client_config,
    )?))
}

/// An SDK client whose backend owns only this execution's unfinished state, under the node's
/// `client_config` and `metrics` registry.
#[expect(clippy::result_large_err, reason = "The service uses the SDK error type.")]
pub fn execution(
    client_config: &ClientConfig<Block>,
    metrics: Option<&substrate_prometheus_endpoint::Registry>,
    store: &Store,
    backend: Arc<shukuzo_store::execution::Backend>,
    spawn: Box<dyn SpawnNamed>,
) -> Result<
    Arc<ClientOf<shukuzo_store::execution::Backend, crate::execution::executor::Executor>>,
    sc_service::Error,
> {
    let genesis = sc_service::GenesisBlockBuilder::new_with_storage(
        Storage::default(),
        false,
        Arc::clone(&backend),
        store.chain().executor().clone(),
    )?;
    let executor = crate::execution::executor::Executor::new(
        store.chain().executor().clone(),
        backend.errors(),
    );
    client_with(client_config.clone(), metrics.cloned(), store, backend, genesis, spawn, &executor)
}

/// The live queue's verifier over an independent historical importer, with the importer's failure
/// record and progress.
pub struct Historical {
    pub verifier: Engines<
        shukuzo_store::execution::Backend,
        crate::execution::Import,
        crate::execution::executor::Executor,
    >,
    pub failure: crate::execution::Failure,
    pub progress: Arc<crate::execution::Progress>,
}

/// Uses the live queue's verifier with an independent historical importer.
#[expect(clippy::result_large_err, reason = "The service uses the SDK error type.")]
pub fn historical(
    store: &Arc<Store>,
    client: Arc<ClientOf<shukuzo_store::execution::Backend, crate::execution::executor::Executor>>,
    backend: &Arc<shukuzo_store::execution::Backend>,
    offchain_tx_pool_factory: OffchainTransactionPoolFactory<Block>,
    cache: usize,
) -> Result<Historical, sc_service::Error> {
    let (verifier, recording) =
        historical_parts(store, client, backend, offchain_tx_pool_factory, cache)?;
    let progress = recording.progress();
    Ok(Historical { verifier, failure: Arc::clone(recording.failure()), progress })
}

/// Subtensor's `new_partial` over `store`, whose chain `chain(config, ..)` typed with its genesis
/// storage `genesis`.
///
/// Assembles the client with the chain input's fork blocks, bad blocks and code
/// substitutes, which reuses the chain's derived genesis header and version while checking the
/// supplied storage root before importing it, committing its state unless `config.no_genesis()`;
/// then the transaction pool within the limits `pool` states (`--pool-limit`, `--pool-kbytes`,
/// `--tx-ban-seconds`; `None` is sc-cli's defaults) and the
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
    genesis: Storage,
    pool: Option<&sc_cli::TransactionPoolParams>,
) -> Result<Service, sc_service::Error> {
    let _client_guard = phase(
        config,
        "shukuzo_start_client_time",
        "Time [s] of assembling the client, transaction pool and import queue at start",
    )?;
    let _ = store
        .continue_live()
        .map_err(|error| sc_service::Error::Other(shukuzo_core::error::report(&error)))?;
    let keystore_container = crate::rpc::keystore::prepare(config)
        .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    let mut task_manager =
        TaskManager::new(config.tokio_handle.clone(), config.prometheus_registry())?;
    let startup = Startup::new(&mut task_manager);
    let genesis = Arc::new(genesis);
    let client = client(
        config,
        &store,
        Arc::clone(&store),
        Genesis {
            store: Arc::clone(&store),
            storage: Arc::clone(&genesis),
            commit: !config.no_genesis(),
        },
        Box::new(startup.clone()),
    )?;
    let select_chain = LongestChain::new(Arc::clone(&store));
    let transaction_pool = build_pool(config, &client, &store, &startup, pool)?;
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
    let prepared = Import::new(
        client_config(config, store.chain()),
        &store,
        Arc::clone(&client),
        grandpa.clone(),
    )?;
    let engines = engines::live(&client, &store, select_chain, prepared, &transaction_pool);
    let (consensus, voter) =
        consensus::start(&startup, &store, engines, grandpa).map_err(client_error)?;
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
            genesis,
            keystore_container,
            import_queue,
            transaction_pool,
            link,
            serving: Arc::new(tokio::sync::Semaphore::new(P()?.get())),
            consensus,
            voter,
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
    params: Option<&sc_cli::TransactionPoolParams>,
) -> Result<Arc<TransactionPool>, sc_service::Error> {
    let limits = crate::pool::Limits::new(params)
        .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    // reason: `Startup` keeps every future it spawns for the task manager, and the pool spawns
    // one validation per transaction and block.
    let validations: Arc<dyn SpawnNamed> = Arc::new(startup.spawn.clone());
    let (handle, worker) = TransactionPool::new(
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
            while let Some(event) = events.next().await {
                sc_transaction_pool_api::MaintainedTransactionPool::maintain(&*pool, event).await;
            }
        }
        .boxed(),
    );
    Ok(transaction_pool)
}

/// Subtensor's `new_full` (`node/src/service.rs:330-697`) for a node that authors nothing:
/// `build_network` with GRANDPA's notification protocol, SDK block requests and a warp-sync
/// provider over the chain input's hard forks; `spawn_tasks` with the SDK's JSON-RPC set,
/// `rpc` replacing `state_queryStorage` and `state_queryStorageAt`, and
/// `substrate-frame-rpc-system` merged, as Subtensor's `create_full` merges it
/// (`node/src/rpc.rs:143`), under `config.rpc`'s servers, limits and unsafe-method policy; then
/// GRANDPA's voter without a keystore. The closing, warp, history-execution, block-backfill and informant
/// tasks end the store with their errors (`Store::end`). The store's pruning selects the SDK's JSON-RPC set.
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which Subtensor's `new_full` returns"
)]
#[expect(
    clippy::too_many_lines,
    reason = "`build_network_advanced` returns the transaction handler's controller, whose crate the node does not depend on, so its type cannot be named and the network build, the tasks that follow it and `spawn_tasks` that takes the controller stay in one scope"
)]
fn new_full(
    listeners: Listeners,
    config: Configuration,
    parts: Parts,
    task_manager: &mut TaskManager,
    history_executions: Option<core::num::NonZeroUsize>,
) -> Result<(Arc<dyn NetworkService>, RpcHandlers, Shutdown), sc_service::Error> {
    let Parts {
        client,
        backend: store,
        genesis,
        keystore_container,
        import_queue,
        transaction_pool,
        link,
        serving,
        consensus: engines,
        voter: registration,
    } = parts;
    let consensus = engines.state();
    let _network_guard = phase(
        &config,
        "shukuzo_start_network_time",
        "Time [s] of starting the network, JSON-RPC, GRANDPA's voter and the node's tasks at start",
    )?;
    let registry = config.prometheus_registry().cloned();
    let spawn: &dyn SpawnNamed = &task_manager.spawn_handle();
    let essential: &dyn SpawnEssentialNamed = &task_manager.spawn_essential_handle();
    let mut net_config = FullNetworkConfiguration::<_, _, Litep2pNetworkBackend>::new(
        &config.network,
        registry.clone(),
    );
    // reason: the node drives SDK warp sync itself and streams its target's state; SDK sync
    // follows in full, which it also does over a store holding finalized state
    // (`warp.rs:240-244`).
    let warping = config.network.sync_mode.is_warp() && client.info().finalized_state.is_none();
    let warm = config.wasm_runtime_overrides.is_none();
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
    net_config.add_notification_protocol(grandpa_protocol_config);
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
    // historical reception and backfill request.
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
    spawn.spawn_blocking(
        "syncing",
        None,
        async move {
            engine.run().await;
            drop(commands);
        }
        .boxed(),
    );
    // reason: backfill asks for as many blocks per request as the head's sync does.
    let blocks_per_request = config.network.max_blocks_per_request;
    let (backfill_waiting, waiting) = tokio::sync::watch::channel(None);
    let (backfill_counts, counts) = tokio::sync::watch::channel(crate::backfill::Counts::default());
    let listeners = listeners.release();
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
    // reason: the client notifies no import of initial sync (SDK `client.rs:589-593`), so the SDK
    // network future (`lib.rs:223-228`) leaves sync's handshake at its first best block; live
    // consensus publishes each best block an import moves to, and sync announces it here.
    let mut best = engines.best();
    let announcing = Arc::clone(&sync_service);
    spawn.spawn(
        "best-block",
        Some("networking"),
        supervised(Arc::downgrade(&store), "best-block", async move {
            while best.changed().await.is_ok() {
                let (hash, number) = *best.borrow_and_update();
                announcing.new_best_block_imported(hash, number);
            }
            Ok::<(), core::convert::Infallible>(())
        })
        .boxed(),
    );
    // reason: litep2p drops a listen address it cannot bind and starts without it
    // (`litep2p-0.9.5` `transport/common/listener.rs:271`), which would leave the node without
    // peers for ever.
    let requested = &config.network.listen_addresses;
    if !requested.is_empty() && network.listen_addresses().is_empty() {
        let addresses: Vec<String> = requested.iter().map(|address| format!("{address}")).collect();
        return Err(sc_service::Error::Other(format!(
            "bind the P2P listener at {}",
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
    spawn.spawn(
        "proven",
        Some("networking"),
        supervised(
            Arc::downgrade(&store),
            "proven",
            proven::prove(
                Arc::clone(&store),
                proven::Peers::new(
                    warp_handle.clone(),
                    warp_protocol.clone(),
                    Arc::clone(&downloader),
                    engines.clone(),
                    blocks_per_request,
                ),
                announced.clone(),
            ),
        )
        .boxed(),
    );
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
            state: state_protocol.clone(),
            parallel,
            requests: Arc::clone(&requests),
            blocks: Arc::clone(&downloader),
        };
        let warm_spawn = task_manager.spawn_handle();
        let warm_store = Arc::clone(&store);
        spawn.spawn(
            "warp",
            Some("networking"),
            supervised(Arc::downgrade(&store), "warp", async move {
                crate::warp::warp(
                    Arc::clone(&warm_store),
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
                    warp_status,
                )
                .await?;
                if warm {
                    spawn_runtime_warmup(&warm_spawn, &warm_store);
                }
                Ok::<(), crate::warp::WarpError>(())
            })
            .boxed(),
        );
    }
    let (executing, execution) = tokio::sync::watch::channel(None);
    if let Some(slots) = history_executions {
        let protocol = state_protocol;
        let client_config = client_config(&config, store.chain());
        let client_metrics = registry.clone();
        let constructing = Arc::clone(&store);
        let spawning = task_manager.spawn_handle();
        let offchain = OffchainTransactionPoolFactory::new(Arc::clone(&transaction_pool));
        spawn.spawn(
            "history-executions",
            Some("networking"),
            supervised(
                Arc::downgrade(&store),
                "history-executions",
                crate::execution::worker(
                    Arc::clone(&store),
                    crate::execution::worker::Setup {
                        slots,
                        genesis,
                        sync: Arc::clone(&sync_service),
                        clock: tokio::time::interval(Duration::from_secs(1)),
                    },
                    crate::execution::worker::Wire {
                        network: Arc::clone(&network),
                        protocol,
                        parallel,
                        requests: Arc::clone(&requests),
                    },
                    sync_service.event_stream("history-executions"),
                    move |backend: Arc<shukuzo_store::execution::Backend>| {
                        let execution_client = self::execution(
                            &client_config,
                            client_metrics.as_ref(),
                            &constructing,
                            Arc::clone(&backend),
                            Box::new(spawning.clone()),
                        )?;
                        historical_parts(
                            &constructing,
                            execution_client,
                            &backend,
                            offchain.clone(),
                            EXECUTION_CACHE_BYTES,
                        )
                    },
                    executing,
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
    let rpc_builder = {
        let (client, transaction_pool) = (Arc::clone(&client), Arc::clone(&transaction_pool));
        Box::new(move |_| {
            Ok(SystemApiServer::<H256, AccountId32, u32>::into_rpc(System::new(
                Arc::clone(&client),
                Arc::clone(&transaction_pool),
            )))
        })
    };
    let (published, status) = tokio::sync::watch::channel(None);
    spawn.spawn(
        "shukuzo-informant",
        None,
        supervised(
            Arc::downgrade(&store),
            "shukuzo-informant",
            crate::informant::run(crate::informant::Params {
                client: Arc::clone(&client),
                network: Arc::clone(&network),
                transaction_pool: Arc::clone(&transaction_pool),
                sync: Arc::clone(&sync_service),
                announced,
                disconnects,
                store: Arc::clone(&store),
                published,
                waiting,
                counts,
                warped,
                execution,
            }),
        )
        .boxed(),
    );
    let rpc = crate::rpc::spawn_tasks(
        SpawnTasksParams {
            config,
            client,
            backend: Arc::clone(&store),
            task_manager,
            keystore: keystore_container.keystore(),
            transaction_pool: Arc::clone(&transaction_pool),
            rpc_builder,
            network: Arc::clone(&network),
            system_rpc_tx,
            tx_handler_controller,
            sync_service: Arc::clone(&sync_service),
            telemetry: None,
        },
        listeners,
        serving,
        &status,
        &consensus,
        sync_transitions,
    )?;
    let voter = sc_consensus_grandpa::run_grandpa_voter(GrandpaParams {
        config: sc_consensus_grandpa::Config {
            gossip_duration: GOSSIP_DURATION,
            justification_generation_period: GRANDPA_JUSTIFICATION_PERIOD,
            name: Some(name),
            observer_enabled: false,
            keystore: None,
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
    })?;
    let shutdown = registration.start(essential, voter.boxed());
    if !warping && warm {
        spawn_runtime_warmup(&task_manager.spawn_handle(), &store);
    }
    // reason: a commit ending a file range waits for closing; the listener is registered
    // before closing probes, so neither an import nor a completed drain can lose its wake.
    spawn_closing(task_manager, store);
    Ok((network, rpc, shutdown))
}

/// The peers SDK warp sync waits for when none are configured, its crate-private default
/// (cacb431 `network/sync/src/strategy/warp.rs:49`).
const MIN_PEERS_TO_START_WARP_SYNC: usize = 3;

/// The time GRANDPA expects a message to take to gossip across the network, as Subtensor's node
/// sets it.
const GOSSIP_DURATION: Duration = Duration::from_millis(333);

/// The head block runtime inputs copied out of the store before compilation starts.
struct WarmRuntime {
    executor: Executor<HostFunctions>,
    code: Vec<u8>,
    hash: Vec<u8>,
    heap_pages: Option<u64>,
}

/// Prepares the head block runtime in the background so it overlaps peer connection and block
/// download without holding the store open during compilation.
fn spawn_runtime_warmup(spawn: &SpawnTaskHandle, store: &Arc<Store>) {
    let info = store.info();
    if info.finalized_state.is_none() || info.best_number == 0 {
        return;
    }
    let weak_store = Arc::downgrade(store);
    spawn.spawn_blocking(
        "runtime-warmup",
        None,
        async move {
            runtime_warmup(&weak_store);
        }
        .boxed(),
    );
}

#[expect(
    clippy::disallowed_types,
    reason = "the warmup worker must not keep the store open if the node stops before reading the head"
)]
fn runtime_warmup(weak_store: &std::sync::Weak<Store>) {
    let target = weak_store.upgrade().and_then(|owned| {
        let extracted = head_runtime(&owned);
        drop(owned);
        extracted
    });
    if let Some(target) = target {
        warm_runtime(target);
    }
}

fn head_runtime(store: &Store) -> Option<WarmRuntime> {
    let info = store.info();
    if info.finalized_state.is_none() || info.best_number == 0 {
        return None;
    }
    let Ok(state) = store.state_at(info.best_hash, TrieCacheContext::Untrusted) else {
        return None;
    };
    let state_code = sp_state_machine::backend::BackendRuntimeCode::new(&state);
    let Ok(runtime_code) = state_code.runtime_code() else {
        return None;
    };
    let code = runtime_code.fetch_runtime_code()?.into_owned();
    if substituted(store, info.best_number, &code) {
        return None;
    }
    Some(WarmRuntime {
        executor: store.chain().executor().clone(),
        code,
        hash: runtime_code.hash,
        heap_pages: runtime_code.heap_pages,
    })
}

fn substituted(store: &Store, number: u32, code: &[u8]) -> bool {
    if store.chain().substitutes().is_empty() {
        return false;
    }
    let Ok(blob) = RuntimeBlob::uncompress_if_needed(code) else {
        return false;
    };
    let Ok(Some(version)) = sc_executor::read_embedded_version(&blob) else {
        return false;
    };
    store.chain().substitutes().get(&version.spec_version).is_some_and(|(from, _)| number >= *from)
}

fn warm_runtime(target: WarmRuntime) {
    let WarmRuntime { executor, code, hash, heap_pages } = target;
    let fetcher = WrappedRuntimeCode(Cow::Borrowed(code.as_slice()));
    let runtime_code = RuntimeCode { code_fetcher: &fetcher, hash, heap_pages };
    let mut externalities = sp_state_machine::BasicExternalities::new_empty();
    if let Err(error) = executor.runtime_version(&mut externalities, &runtime_code) {
        tracing::debug!(target: "wasm-runtime", error = %error, "Head runtime warmup skipped");
    }
}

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
        loop {
            // reason: a wait's error is an end the store already holds.
            let Ok(committed) = store.changed() else { break };
            // reason: `Store::close` records its own failure; the pruning after each closing
            // fails as this worker.
            if let Err(error) = crate::closing::close_all(&store) {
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
/// returned future waits for the voter to drop before the network tasks are cancelled. A failed
/// start returns the manager with its error, so the failure is reported before its tasks end.
/// JSON-RPC and Prometheus serve on `listeners`, bound before the store opened (`listen`).
#[expect(
    clippy::result_large_err,
    reason = "the SDK's own `sc_service::Error`, which Subtensor's `new_full` returns"
)]
pub fn start(
    listeners: Listeners,
    config: Configuration,
    service: Service,
    history_executions: Option<core::num::NonZeroUsize>,
) -> Result<Started, StartFailure> {
    let Service { mut task_manager, parts } = service;
    let started = new_full(listeners, config, parts, &mut task_manager, history_executions);
    match started {
        Ok((network, rpc, shutdown)) => Ok(Started { task_manager, network, rpc, shutdown }),
        Err(error) => Err(StartFailure { error, task_manager }),
    }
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

pub use runtime_apis::{RUNTIME_API_VERSIONS, Runtime, RuntimeApi};

#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "the SDK macro's expansion uses `RefCell`, `Into` and `transmute`"
)]
#[expect(
    clippy::result_large_err,
    reason = "`sp_api::impl_runtime_apis!` fixes the signature of the closures it expands to"
)]
mod runtime_apis;

#[cfg(test)]
mod tests;
