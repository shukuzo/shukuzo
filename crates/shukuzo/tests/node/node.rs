//! The binary's configuration and store of an in-process node.

use core::num::{NonZeroU32, NonZeroUsize};
use core::pin::Pin;
use futures::FutureExt as _;
use rayon::ThreadPoolBuilder;
use sc_network::config::SyncMode;
use sc_service::config::RpcMethods;
use sc_service::{Configuration, RpcHandlers, TaskManager};
use shukuzo_node::{cli, service};
use shukuzo_store::Store;
use sp_storage::Storage;
use std::ffi::OsString;
use std::path::Path;
use std::sync::Arc;
use tokio::runtime::Handle;

pub(crate) fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(shukuzo_test_utils::wait::completed("the node test completes", test));
}

/// The parallelism an in-process node's configuration is derived for.
const PARALLELISM: NonZeroUsize = NonZeroUsize::new(4).unwrap();

/// A service command line as the binary parses it, and the file range length of its store.
pub(crate) struct Command {
    pub run: cli::Run,
    pub blocks_per_file: NonZeroU32,
}

impl Command {
    pub(crate) fn run(&self) -> &cli::Run {
        &self.run
    }
}

/// The binary's configuration of a node at the base path `path` over the chain `document`, written
/// to `path/chain.json`, spawning on the current Tokio runtime: the service command line of these
/// flags then `args`. Peers bind an ephemeral loopback TCP port, JSON-RPC listens on an ephemeral
/// local port, and neither Prometheus nor mDNS runs. Its bootnodes are the `--bootnodes` of `args`
/// alone: the node adds the chain spec's, and a live chain's would
/// connect a test to its public network. Tests on one machine run nodes of the same generated
/// chain at once, so a node's address reaches only the nodes its test hands it: no mDNS announces
/// it, its DHT drops the loopback addresses peers report of themselves and so holds only the
/// bootnodes and reserved peers the test names and the addresses those peers return, and a
/// dialler verifies the peer id it names.
/// Warp sync starts with one peer, the most a test's network holds, which no flag states.
///
/// The node decides its sync mode and JSON-RPC method set itself, so the binary reads no option
/// for either; here `--sync=full` or `--sync=warp` sets the in-process node's sync mode and
/// `--rpc-methods=safe` or `--rpc-methods=unsafe` its method set, which a test states directly.
/// The store's file range length is `blocks_per_file`, the library's own input.
pub(crate) fn configuration(
    document: &[u8],
    path: &Path,
    args: &[&str],
    blocks_per_file: u32,
) -> (Configuration, Command) {
    std::fs::create_dir_all(path).unwrap();
    let chain = path.join("chain.json");
    std::fs::write(&chain, document).unwrap();
    let mut line: Vec<OsString> = vec![
        OsString::from("shukuzo"),
        OsString::from("--chain"),
        chain.into_os_string(),
        OsString::from("--base-path"),
        path.as_os_str().to_os_string(),
        OsString::from("--listen-addr=/ip4/127.0.0.1/tcp/0"),
        OsString::from("--rpc-port=0"),
        OsString::from("--no-prometheus"),
    ];
    let (mut sync, mut methods) = (None, None);
    for arg in args {
        match *arg {
            "--sync=full" => sync = Some(SyncMode::Full),
            "--sync=warp" => sync = Some(SyncMode::Warp),
            "--rpc-methods=safe" => methods = Some(RpcMethods::Safe),
            "--rpc-methods=unsafe" => methods = Some(RpcMethods::Unsafe),
            other => line.push(OsString::from(other)),
        }
    }
    let cli::Command::Run(run) = cli::options::parse(&line).unwrap().command else {
        panic!("service command")
    };
    let mut config = cli::configuration(
        &run,
        cli::chain_spec(document).unwrap(),
        PARALLELISM,
        Handle::current(),
    )
    .unwrap();
    config.network.boot_nodes = run.bootnodes.clone();
    config.network.min_peers_to_start_warp_sync = Some(1);
    if let Some(sync) = sync {
        config.network.sync_mode = sync;
    }
    if let Some(methods) = methods {
        config.rpc.methods = methods;
    }
    let blocks_per_file = NonZeroU32::new(blocks_per_file).unwrap();
    (config, Command { run, blocks_per_file })
}

/// The store of the node `config` configures over `document`, opened as the service opens it with
/// the pruning `command` requests, on `threads` threads, and the chain's genesis storage. Its
/// executor compiles through the build directory's cache, as a node caches under its base path.
pub(crate) fn store(
    config: &Configuration,
    command: &Command,
    document: &[u8],
    threads: usize,
) -> Result<(Arc<Store>, Storage), Box<dyn core::error::Error + Send + Sync>> {
    let (chain, genesis) = service::chain(
        config,
        document,
        Some(&shukuzo_test_support::runtime::executor_cache()),
        Some(command.blocks_per_file),
    )?;
    let path = service::store_directory(&config.data_path);
    let admission = Store::admit_to_create(&path, service::CACHE_BYTES)?;
    let existence = if admission.exists() {
        cli::pruning::Existence::Existing
    } else {
        cli::pruning::Existence::New
    };
    let pruning = cli::pruning::parse(command.run().pruning, existence);
    let inputs = service::inputs(config)?;
    service::data_directories(
        config.base_path.path(),
        &config.data_path.join("executor"),
        shukuzo_store::sync::testing::observed,
    )?;
    let (store, _) = service::open_admitted(
        config,
        admission,
        inputs,
        chain,
        pruning,
        service::resources(
            shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(threads).build()?),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(threads).build()?),
                effects: shukuzo_store::sync::testing::observed,
            },
            shukuzo_store::SeedableRandomState::fixed(),
        ),
        &crate::RANDOMNESS,
    )?;
    Ok((store, genesis))
}

/// The file range length is a store input, so chain inputs differing only in it share the SDK chain
/// identity.
#[test]
fn blocks_per_file_keeps_sdk_chain_identity() {
    let document =
        shukuzo_test_support::spec::small(&[shukuzo_test_support::spec::small_genesis()]);
    let chain = |length| {
        shukuzo_store::chain::Request::new(
            &document,
            &crate::support::executor(),
            Some(NonZeroU32::new(length).unwrap()),
        )
        .unwrap()
        .0
    };
    let small = chain(32);
    let large = chain(4096);
    assert_eq!(small.identity(0), large.identity(0));
}

/// The chain a node holds, which a stalled wait reports.
pub(crate) type Chain =
    Arc<dyn sp_blockchain::HeaderBackend<shukuzo_core::block::Block> + Send + Sync>;

/// Where a node stands, read when a wait has stalled.
pub(crate) type Standing = Box<dyn Fn() -> String + Send + Sync>;

/// Reads `chain`'s best and finalized blocks each time it is called.
pub(crate) fn standing(chain: &Chain) -> Standing {
    let chain = Arc::clone(chain);
    Box::new(move || {
        let info = chain.info();
        format!("best {}, finalized {}", info.best_number, info.finalized_number)
    })
}

/// A started node's task manager, its store, which holds its Shukuzo tasks' first failure, and
/// its chain: the node has died once either of the first two reports.
pub(crate) struct Running {
    pub tasks: TaskManager,
    store: Arc<Store>,
    chain: Chain,
}

impl Running {
    /// Starts `service` under `config` as the binary starts it, on the listeners `config` names.
    pub(crate) fn start(
        config: Configuration,
        service: service::Service,
    ) -> (Self, Arc<dyn sc_network::service::traits::NetworkService>, RpcHandlers, service::Shutdown)
    {
        let chain: Chain = service.parts.client.clone();
        let store = Arc::clone(&service.parts.backend);
        let service::Started { task_manager: tasks, network, rpc, shutdown } = service::start(
            crate::rpc::rpc_listeners(&config),
            config,
            service,
            None,
            &service::Moment::now(),
        )
        .map_err(|failure| failure.error)
        .unwrap();
        (Self { tasks, store, chain }, network, rpc, shutdown)
    }

    /// Ends the node's tasks as `shukuzo_test_support::service::shutdown` ends them.
    pub(crate) async fn stop(self) {
        shukuzo_test_support::service::shutdown(self.tasks).await;
    }
}

/// An SDK node's task manager, chain and any separately observed network task.
pub(crate) struct Sdk {
    pub tasks: TaskManager,
    chain: Chain,
    ended: Option<tokio::sync::oneshot::Receiver<String>>,
}

impl Sdk {
    pub(crate) fn new(tasks: TaskManager, chain: Chain) -> Self {
        Self { tasks, chain, ended: None }
    }

    pub(crate) fn with_task(mut self, ended: tokio::sync::oneshot::Receiver<String>) -> Self {
        assert!(self.ended.is_none(), "the SDK task already has a watcher");
        self.ended = Some(ended);
        self
    }
}

/// Runs a test SDK task under its manager, retaining its terminal result and panic's cause for
/// the waits that depend on it. Ordinary SDK tasks otherwise end without failing the manager.
pub(crate) fn watch_task(
    tasks: &TaskManager,
    name: &'static str,
    task: impl Future<Output = ()> + Send + 'static,
) -> tokio::sync::oneshot::Receiver<String> {
    let (ended, observed) = tokio::sync::oneshot::channel();
    tasks.spawn_handle().spawn_blocking(name, None, async move {
        let result = core::panic::AssertUnwindSafe(task).catch_unwind().await;
        let cause = match result {
            Ok(()) => format!("SDK task `{name}` returned"),
            Err(panic) => {
                let message = match panic.downcast_ref::<String>() {
                    Some(message) => message.as_str(),
                    None => match panic.downcast_ref::<&str>() {
                        Some(message) => message,
                        None => "a non-text panic payload",
                    },
                };
                format!("SDK task `{name}` panicked: {message}")
            }
        };
        let _sent = ended.send(cause);
    });
    observed
}

/// What ends a node: a running node's task failures and SDK essential tasks, or the essential
/// tasks of a task manager that runs no Shukuzo task.
pub(crate) trait Mortal {
    /// Completes once the node has died, with how.
    fn died(&mut self) -> Pin<Box<dyn Future<Output = String> + Send + '_>>;

    /// Where the node stands at each call, for a wait that has stalled.
    fn standing(&self) -> Standing;
}

impl Mortal for TaskManager {
    fn died(&mut self) -> Pin<Box<dyn Future<Output = String> + Send + '_>> {
        // reason: the manager's future ends when an essential task ends or a child's does; its exit
        // signal fires only when the manager drops, which the borrow rules out.
        Box::pin(async move { format!("an essential task ended ({:?})", self.future().await) })
    }

    fn standing(&self) -> Standing {
        Box::new(|| "a task manager without a chain".to_owned())
    }
}

impl Mortal for Sdk {
    fn died(&mut self) -> Pin<Box<dyn Future<Output = String> + Send + '_>> {
        let tasks = &mut self.tasks;
        let Some(ended) = &mut self.ended else {
            return tasks.died();
        };
        Box::pin(async move {
            tokio::select! {
                biased;
                cause = ended => match cause {
                    Ok(cause) => cause,
                    Err(error) => format!("the SDK task observer ended: {error}"),
                },
                cause = tasks.died() => cause,
            }
        })
    }

    fn standing(&self) -> Standing {
        standing(&self.chain)
    }
}

impl<T: Send + core::fmt::Debug> Mortal for tokio::task::JoinHandle<T> {
    fn died(&mut self) -> Pin<Box<dyn Future<Output = String> + Send + '_>> {
        Box::pin(async move { format!("its task ended ({:?})", self.await) })
    }

    fn standing(&self) -> Standing {
        Box::new(|| "a task without a chain".to_owned())
    }
}

impl Mortal for Running {
    fn standing(&self) -> Standing {
        standing(&self.chain)
    }

    fn died(&mut self) -> Pin<Box<dyn Future<Output = String> + Send + '_>> {
        let Self { tasks, store, chain: _ } = self;
        Box::pin(async move {
            tokio::select! {
                died = tasks.died() => died,
                failed = failed(store) => failed,
            }
        })
    }
}

pub(crate) async fn failed(store: &Store) -> String {
    shukuzo_store::testing::failed(store).await
}

/// Runs `event` to its end, the thing a test waits for, while every node in `nodes`, named, lives:
/// one dying first fails the test, naming the node and `what`. A wait names each node whose life
/// `event` depends on, its own and the peers it reaches, so a dead node fails it at once rather
/// than leaving it waiting. An event still pending at `wait::START` fails with node standings.
pub(crate) async fn alive<T>(
    what: &str,
    nodes: &mut [(&str, &mut dyn Mortal)],
    event: impl Future<Output = T>,
) -> T {
    watched(&mut std::io::stderr(), what, shukuzo_test_utils::wait::START, nodes, event).await
}

const STALLED: core::time::Duration = core::time::Duration::from_secs(60);

/// Writes the thread, condition and node standings after `STALLED`, then fails at `limit`
/// if the event still has not completed. Direct standard-error writes
/// keep the diagnostic visible before a test ends.
async fn watched<T>(
    log: &mut (dyn std::io::Write + Send),
    what: &str,
    limit: core::time::Duration,
    nodes: &mut [(&str, &mut dyn Mortal)],
    event: impl Future<Output = T>,
) -> T {
    assert!(!nodes.is_empty(), "the wait until {what} names no node");
    let standings: Vec<(String, Standing)> =
        nodes.iter().map(|(name, node)| ((*name).to_owned(), node.standing())).collect();
    let thread = std::thread::current().name().map(str::to_owned);
    let describe = || {
        standings
            .iter()
            .map(|(name, standing)| format!("`{name}` {}", standing()))
            .collect::<Vec<_>>()
            .join("; ")
    };
    let stalled = async {
        tokio::time::sleep(STALLED).await;
        writeln!(log, "stalled: thread {thread:?} waits until {what}; {}", describe()).unwrap();
        core::future::pending::<core::convert::Infallible>().await
    };
    let died = futures::future::select_all(
        nodes.iter_mut().map(|(name, node)| Box::pin(async move { (*name, node.died().await) })),
    );
    shukuzo_test_utils::wait::value(
        what,
        limit,
        describe,
        async {
            let ((name, how), ..) = died.await;
            format!("node `{name}` died while waiting until {what}: {how}")
        },
        async {
            tokio::select! {
                biased;
                value = event => value,
                never = stalled => match never {},
            }
        },
    )
    .await
}

/// Polls `ready`, whose owner exposes no awaitable value, while the named nodes live.
pub(crate) async fn holds(
    what: &str,
    nodes: &mut [(&str, &mut dyn Mortal)],
    mut ready: impl AsyncFnMut() -> bool,
) {
    watched(&mut std::io::stderr(), what, shukuzo_test_utils::process::PROGRESS, nodes, async {
        while !ready().await {
            tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
        }
    })
    .await;
}
