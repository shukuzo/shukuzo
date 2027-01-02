//! The `shukuzo` command: runs a node, and queries, proves and checks what a node keeps.

#![forbid(unsafe_code)]

mod allocator;
mod output;
mod shell;

use core::net::SocketAddr;
use core::time::Duration;
use core::{error, fmt};
use std::ffi::{OsStr, OsString};
use std::io::{self, IsTerminal as _, Stderr, Stdout, Write as _};
use std::os::fd::AsFd as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{RecordBatch, RecordBatchIterator};
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::{FutureExt as _, TryStreamExt as _};
use rustyline::DefaultEditor;
use rustyline::error::ReadlineError;
use sc_client_api::HeaderBackend as _;
use sc_service::Configuration;
use shukuzo_allocator::Mapping;
use shukuzo_core::block::Block;
use shukuzo_node::blocking;
use shukuzo_node::cli::logging::{LoggingError, event};
use shukuzo_node::cli::output::OutputError;
use shukuzo_node::cli::proof::ProofError;
use shukuzo_node::cli::pruning::Existence;
use shukuzo_node::cli::query::Query;
use shukuzo_node::cli::status::StatusError;
use shukuzo_node::cli::{self, Command, ConfigurationError, Format, stop};
use shukuzo_node::listener::{self, Presence};
use shukuzo_node::rpc::serving;
use shukuzo_node::service::{self, OpenError};
use shukuzo_sql::flight;
use shukuzo_sql::sqlparser::tokenizer::TokenizerError;
use shukuzo_store::frame::ReadGate;
use shukuzo_store::{SeedableRandomState, Store, StoreError};
use shukuzo_wasm_form::PeerWeight;
use shukuzo_workers::budget::BudgetError;
use shukuzo_workers::pool::{self, Limits, Pool, Running, Started};
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinError;
use tonic::codegen::http::uri::InvalidUri;
use tonic::transport::{Channel, ClientTlsConfig};

/// Bytes drawn once when invoking a command that can create a store.
const ENTROPY_BYTES: usize = 32;

/// Reasons a command fails.
#[derive(Debug)]
enum CommandError {
    /// The chain or the node's configuration was not made.
    Configuration(ConfigurationError),
    /// No node answered at the Flight SQL address.
    Connect {
        /// The host and port the connection tried.
        address: Box<str>,
    },
    /// The shell's line editor failed.
    Edit(ReadlineError),
    /// The Flight SQL server refused the query or a result.
    Flight(FlightError),
    /// SIGINT stopped the shell's statement.
    Interrupted,
    /// The Flight SQL URI does not parse.
    InvalidUri(InvalidUri),
    /// The operating system refused an operation.
    Io(io::Error),
    /// A blocking task did not complete.
    Join(JoinError),
    /// A node listener could not be bound.
    Listen(Box<dyn error::Error + Send + Sync>),
    /// The event stream was not installed or not narrowed.
    Logging(LoggingError),
    /// A statement of the shell does not tokenize.
    MalformedStatement(TokenizerError),
    /// A Flight endpoint carries no ticket.
    MissingTicket,
    /// The service's store or its peer key was not opened.
    Open(OpenError),
    /// The output was not written.
    Output(OutputError),
    /// The proof was not written or not verified.
    Proof(ProofError),
    /// The query memory budget could not be determined from host limits.
    QueryMemory(BudgetError),
    /// No TLS connection to the Flight SQL address was made.
    Secure {
        /// The host and port the connection tried.
        address: Box<str>,
        /// What refused it: the name, the connection or the certificate.
        source: tonic::transport::Error,
    },
    /// The SDK service was not built or started.
    Service(Box<sc_service::Error>),
    /// The running node's status was not read.
    Status(StatusError),
    /// The store refused an operation.
    Store(Box<StoreError>),
    /// A Flight endpoint redirects to another location.
    UnsupportedRedirect,
    /// The batches were not read or written.
    Write(ArrowError),
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(source) => fmt::Display::fmt(source, f),
            Self::Connect { address } => write!(
                f,
                "no node answers at {address}. Start the node, or name another with --connect."
            ),
            Self::Edit(source) => fmt::Display::fmt(source, f),
            // reason: the client builds a status from its broken connection with that failure as
            // its source; a status the node sent has none.
            Self::Flight(FlightError::Tonic(status))
                if error::Error::source(&**status).is_some() =>
            {
                f.write_str("the node closed the connection before the answer ended.")
            }
            Self::Flight(FlightError::Tonic(status)) => f.write_str(status.message()),
            Self::Flight(source) => fmt::Display::fmt(source, f),
            Self::InvalidUri(source) => fmt::Display::fmt(source, f),
            Self::Io(source) => fmt::Display::fmt(source, f),
            Self::Join(source) => fmt::Display::fmt(source, f),
            Self::Listen(source) => fmt::Display::fmt(source, f),
            Self::Logging(source) => fmt::Display::fmt(source, f),
            Self::MalformedStatement(source) => fmt::Display::fmt(source, f),
            Self::Interrupted => f.write_str("the statement was stopped"),
            Self::MissingTicket => f.write_str("Flight endpoint has no ticket"),
            Self::Open(source) => fmt::Display::fmt(source, f),
            Self::Output(source) => fmt::Display::fmt(source, f),
            Self::Proof(source) => fmt::Display::fmt(source, f),
            Self::QueryMemory(source) => fmt::Display::fmt(source, f),
            Self::Secure { address, source: _ } => {
                write!(f, "no secure connection to {address}")
            }
            Self::Service(source) => fmt::Display::fmt(source, f),
            Self::Status(source) => fmt::Display::fmt(source, f),
            Self::Store(source) => fmt::Display::fmt(source, f),
            Self::UnsupportedRedirect => f.write_str("Flight endpoint redirects are not supported"),
            // reason: an error carried through a batch reader is the failure itself.
            Self::Write(ArrowError::ExternalError(carried)) => fmt::Display::fmt(carried, f),
            Self::Write(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl error::Error for CommandError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Configuration(source) => error::Error::source(source),
            Self::Edit(source) => error::Error::source(source),
            // reason: a status's text is the whole failure, the node's refusal or the closed
            // connection; the other refusals have no cause.
            Self::Flight(FlightError::Tonic(_))
            | Self::Connect { address: _ }
            | Self::Interrupted
            | Self::MissingTicket
            | Self::UnsupportedRedirect => None,
            Self::Flight(source) => error::Error::source(source),
            Self::InvalidUri(source) => error::Error::source(source),
            Self::Io(source) => error::Error::source(source),
            Self::Join(source) => error::Error::source(source),
            Self::Listen(source) => error::Error::source(&**source),
            Self::Logging(source) => error::Error::source(source),
            Self::MalformedStatement(source) => error::Error::source(source),
            Self::Open(source) => error::Error::source(source),
            Self::Output(source) => error::Error::source(source),
            Self::Proof(source) => error::Error::source(source),
            Self::QueryMemory(source) => error::Error::source(source),
            Self::Secure { address: _, source } => Some(source),
            Self::Service(source) => error::Error::source(&**source),
            Self::Status(source) => error::Error::source(source),
            Self::Store(source) => error::Error::source(&**source),
            Self::Write(ArrowError::ExternalError(carried)) => carried.source(),
            Self::Write(source) => error::Error::source(source),
        }
    }
}

impl From<ConfigurationError> for CommandError {
    fn from(source: ConfigurationError) -> Self {
        Self::Configuration(source)
    }
}

impl From<OpenError> for CommandError {
    fn from(source: OpenError) -> Self {
        Self::Open(source)
    }
}

impl From<ReadlineError> for CommandError {
    fn from(source: ReadlineError) -> Self {
        Self::Edit(source)
    }
}

impl From<FlightError> for CommandError {
    fn from(source: FlightError) -> Self {
        Self::Flight(source)
    }
}

impl From<InvalidUri> for CommandError {
    fn from(source: InvalidUri) -> Self {
        Self::InvalidUri(source)
    }
}

impl From<io::Error> for CommandError {
    fn from(source: io::Error) -> Self {
        Self::Io(source)
    }
}

impl From<JoinError> for CommandError {
    fn from(source: JoinError) -> Self {
        Self::Join(source)
    }
}

impl From<Box<dyn error::Error + Send + Sync>> for CommandError {
    fn from(source: Box<dyn error::Error + Send + Sync>) -> Self {
        Self::Listen(source)
    }
}

impl From<LoggingError> for CommandError {
    fn from(source: LoggingError) -> Self {
        Self::Logging(source)
    }
}

impl From<TokenizerError> for CommandError {
    fn from(source: TokenizerError) -> Self {
        Self::MalformedStatement(source)
    }
}

impl From<OutputError> for CommandError {
    fn from(source: OutputError) -> Self {
        Self::Output(source)
    }
}

impl From<ProofError> for CommandError {
    fn from(source: ProofError) -> Self {
        Self::Proof(source)
    }
}

impl From<BudgetError> for CommandError {
    fn from(source: BudgetError) -> Self {
        Self::QueryMemory(source)
    }
}

impl From<sc_service::Error> for CommandError {
    fn from(source: sc_service::Error) -> Self {
        Self::Service(Box::new(source))
    }
}

impl From<StatusError> for CommandError {
    fn from(source: StatusError) -> Self {
        Self::Status(source)
    }
}

impl From<StoreError> for CommandError {
    fn from(source: StoreError) -> Self {
        Self::Store(Box::new(source))
    }
}

fn maybe_serve() -> Option<ExitCode> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the process role before CLI startup"
    )]
    if std::env::var_os(shukuzo_workers::serve::SOCKET).is_some_and(|fd| fd == "0") {
        return Some(enter_serving_child());
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the process role before CLI startup"
    )]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some_and(|fd| fd == "0") {
        return Some(enter_zygote_child());
    }
    None
}

fn enter_zygote_child() -> ExitCode {
    match shukuzo_workers::zygote::run(shukuzo_sql::worker::load, shukuzo_sql::worker::serve) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report_child_error("query zygote", &shukuzo_core::error::report(&error));
            ExitCode::FAILURE
        }
    }
}

fn enter_serving_child() -> ExitCode {
    match shukuzo_workers::serve::run(|inherited, ready| {
        let receive_form = ready.form_receiver();
        serve_inherited(inherited, receive_form, || ready.signal())
    })
    .map_err(ServingError::from)
    .and_then(|outcome| outcome)
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report_child_error("serving child", &shukuzo_core::error::report(&error));
            ExitCode::FAILURE
        }
    }
}

fn report_child_error(role: &str, message: &str) {
    #[expect(
        clippy::disallowed_methods,
        reason = "the child process inherits the node's standard error"
    )]
    let mut stderr = io::stderr();
    // reason: there is no logger or other error channel before startup completes.
    writeln!(stderr, "{role}: {message}").unwrap_or(());
}

fn main() -> ExitCode {
    if let Some(code) = maybe_serve() {
        return code;
    }
    let started = service::Moment::now();
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the arguments and opens the standard streams once and passes them down"
    )]
    let (arguments, mut stdout, mut stderr) =
        (std::env::args_os().collect::<Vec<_>>(), io::stdout(), io::stderr());
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the process environment once and passes it down"
    )]
    let environment = Environment {
        rust_log: std::env::var_os("RUST_LOG"),
        no_color: std::env::var_os("NO_COLOR"),
        input: io::stdin(),
        wasm: std::env::var_os("SUBTENSOR_LOCALNET_RUNTIME_WASM"),
    };
    let report = match run(&started, &arguments, &environment, &mut stdout, &mut stderr) {
        Ok(code) => return code,
        Err(error) => shukuzo_core::error::report(&error),
    };
    // reason: an error before the logger is installed, such as its own refused directive, has no
    // event stream to reach.
    if tracing::dispatcher::has_been_set() {
        event::Ending::Failed { error: &report, status: 1 }.emit();
    } else {
        // reason: standard error is the last channel; a failed write has nowhere to be reported.
        writeln!(stderr, "{report}").unwrap_or(());
    }
    ExitCode::FAILURE
}

/// Keepalive long enough that fixed serving blocking threads are never retired and respawned.
const SERVING_THREAD_KEEP_ALIVE: Duration = Duration::from_secs(365 * 24 * 3600);

/// Errors raised while assembling or running the isolated serving child process.
#[derive(Debug)]
enum ServingError {
    Allocation,
    Boundary(shukuzo_node::boundary::BoundaryError),
    BoundaryFatal,
    Io(io::Error),
    Server(Box<dyn error::Error + Send + Sync>),
    ServerEnded(&'static str),
    SharedPage { detail: &'static str, errno: Option<i32> },
}

impl fmt::Display for ServingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation => f.write_str("query memory refused serving thread stack grant"),
            Self::Boundary(source) => fmt::Display::fmt(source, f),
            Self::BoundaryFatal => f.write_str("boundary transport failed; exiting for respawn"),
            Self::Io(source) => fmt::Display::fmt(source, f),
            Self::Server(source) => fmt::Display::fmt(source, f),
            Self::ServerEnded(name) => write!(f, "{name} serving ended unexpectedly"),
            Self::SharedPage { detail, errno: None } => f.write_str(detail),
            Self::SharedPage { detail, errno: Some(errno) } => {
                write!(f, "{detail} (errno {errno})")
            }
        }
    }
}

impl error::Error for ServingError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Boundary(source) => error::Error::source(source),
            Self::Io(source) => error::Error::source(source),
            Self::Server(source) => error::Error::source(&**source),
            Self::Allocation
            | Self::BoundaryFatal
            | Self::ServerEnded(_)
            | Self::SharedPage { detail: _, errno: _ } => None,
        }
    }
}

impl From<shukuzo_node::boundary::BoundaryError> for ServingError {
    fn from(source: shukuzo_node::boundary::BoundaryError) -> Self {
        Self::Boundary(source)
    }
}

impl From<io::Error> for ServingError {
    fn from(source: io::Error) -> Self {
        Self::Io(source)
    }
}

fn open_shared_page(
    descriptors: Option<(std::os::fd::OwnedFd, std::os::fd::OwnedFd)>,
) -> Result<Arc<shukuzo_workers::shared_page::SharedPageReader>, ServingError> {
    let Some((page, wakeup)) = descriptors else {
        return Err(ServingError::SharedPage {
            detail: "missing shared status page descriptors",
            errno: None,
        });
    };
    let reader = shukuzo_workers::shared_page::SharedPageReader::try_from_fds(page.as_fd(), wakeup)
        .map_err(|error| ServingError::SharedPage {
            detail: "failed to map shared status page",
            errno: error.raw_os_error(),
        })?;
    Ok(Arc::new(reader))
}

fn prewarm_blocking_pool(
    runtime: &tokio::runtime::Runtime,
    count: usize,
) -> Result<(), ServingError> {
    runtime.block_on(async move {
        let mut entered = Vec::with_capacity(count);
        let mut releases = Vec::with_capacity(count);
        let mut handles = Vec::with_capacity(count);
        for _ in 0..count {
            let (ready_tx, ready_rx) = oneshot::channel();
            let (go_tx, go_rx) = oneshot::channel();
            entered.push(ready_rx);
            releases.push(go_tx);
            handles.push(tokio::task::spawn_blocking(move || {
                // reason: pre-warm cancellation drops the readiness receiver and exits cleanly.
                ready_tx.send(()).unwrap_or(());
                // reason: releasing or dropping the gate unblocks this pre-warm thread.
                go_rx.blocking_recv().unwrap_or(());
            }));
        }
        for ready_rx in entered {
            ready_rx.await.map_err(|error| ServingError::Server(Box::new(error)))?;
        }
        for go_tx in releases {
            // reason: a pre-warm thread may have already exited on runtime cancellation.
            go_tx.send(()).unwrap_or(());
        }
        for handle in handles {
            handle.await.map_err(|error| ServingError::Server(Box::new(error)))?;
        }
        Ok(())
    })
}

struct ServingRuntimeBudget {
    lanes: shukuzo_node::boundary::LaneCounts,
    blocking_threads: usize,
    runtime_permits: core::num::NonZero<usize>,
}

fn serving_runtime(budget: &ServingRuntimeBudget) -> Result<tokio::runtime::Runtime, ServingError> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    let nice = shukuzo_platform::process::thread_nice()?;
    let _ = builder
        .on_thread_start(move || shukuzo_platform::process::keep_nice(nice))
        .worker_threads(budget.lanes.fast.get())
        .max_blocking_threads(budget.blocking_threads)
        .thread_keep_alive(SERVING_THREAD_KEEP_ALIVE);
    let runtime = builder
        .thread_name("shukuzo-serve")
        .thread_stack_size(shukuzo_workers::budget::THREAD_STACK_BYTES)
        .enable_all()
        .build()?;
    prewarm_blocking_pool(&runtime, budget.blocking_threads)?;
    Ok(runtime)
}

struct FlightServing {
    listeners: Vec<TcpListener>,
    server: flight::Server,
    cors: shukuzo_node::rpc::server::Cors,
}

/// Owned serving-child resources declared in teardown drop order.
#[clippy::has_significant_drop]
struct ServingChild {
    rpc_prepared: Option<serving::Prepared<()>>,
    flight: Option<FlightServing>,
    prometheus: Option<std::net::TcpListener>,
    task_manager: sc_service::TaskManager,
    wakeup: Option<shukuzo_node::rpc::remote::client::WakeupThread>,
    services: serving::Services,
    serving: Arc<shukuzo_node::rpc::concurrency::Pool>,
    registry: substrate_prometheus_endpoint::Registry,
    boundary: shukuzo_node::boundary::BoundaryClient,
    sockets: Arc<shukuzo_node::sockets::Sockets>,
    memory: Arc<shukuzo_core::memory::Budget>,
}

impl Drop for ServingChild {
    fn drop(&mut self) {
        self.memory.stop_grower();
    }
}

struct PreparedServing {
    budget: ServingRuntimeBudget,
    runtime: tokio::runtime::Runtime,
    child: ServingChild,
    /// The part of the child's memory that requests may hold.
    inputs: Arc<shukuzo_core::memory::Budget>,
}

impl PreparedServing {
    fn teardown(self) {
        let Self { budget: _, runtime, child, inputs: _ } = self;
        runtime.block_on(async move {
            drop(child);
        });
        runtime.shutdown_background();
    }

    fn prepare_rpc(
        &mut self,
        bound: shukuzo_node::rpc::server::Bound,
        mut config: shukuzo_node::rpc::server::ServingConfiguration,
        chain_spec: Box<dyn sc_service::ChainSpec>,
        call_memo_bytes: usize,
    ) -> Result<(), ServingError> {
        let rpc_stack_grant = self
            .budget
            .lanes
            .control
            .get()
            .checked_mul(shukuzo_workers::budget::THREAD_BYTES)
            .ok_or(ServingError::Allocation)?;
        let methods = leak_service_methods(core::mem::take(&mut config.service_methods));
        let endpoint = serving::Endpoint {
            bound,
            registry: Some(&self.child.registry),
            runtime: self.runtime.handle(),
            tasks: &self.child.task_manager,
            methods: &methods,
            control_permits: self.budget.lanes.control.get(),
            serving: Arc::clone(&self.child.serving),
            runtime_slots: Arc::new(tokio::sync::Semaphore::new(self.budget.runtime_permits.get())),
            chain_spec,
            config,
            call_memo_bytes,
            id_provider: None,
        };
        let prepared = shukuzo_allocator::try_granted(&Mapping::Memory(rpc_stack_grant), || {
            self.child.services.prepare(endpoint, |_| ())
        })
        .ok_or(ServingError::Allocation)?
        .map_err(ServingError::Server)?;
        self.child.rpc_prepared = Some(prepared);
        Ok(())
    }

    fn spawn_servers(&mut self) -> tokio::task::JoinSet<ServingError> {
        let mut servers = tokio::task::JoinSet::new();
        if let Some(FlightServing { listeners, server, cors }) = self.child.flight.take() {
            let sockets = Arc::clone(&self.child.sockets);
            let budget = Arc::clone(&self.child.memory);
            let inputs = Arc::clone(&self.inputs);
            let _ = servers.spawn_on(
                async move {
                    shukuzo_flight::flight::serve_shared(
                        listeners,
                        server,
                        shukuzo_node::sockets::FIRST_REQUEST,
                        sockets,
                        budget,
                        inputs,
                        cors,
                    )
                    .await;
                    ServingError::ServerEnded("Flight SQL")
                },
                self.runtime.handle(),
            );
        }
        if let Some(listener) = self.child.prometheus.take() {
            let registry = self.child.registry.clone();
            let boundary = self.child.boundary.clone();
            let budget = Arc::clone(&self.child.memory);
            let serving = Arc::clone(&self.child.serving);
            let _ = servers.spawn_on(
                async move {
                    match shukuzo_node::rpc::server::prometheus::serve_remote(
                        listener,
                        registry,
                        boundary,
                        budget,
                        shukuzo_node::sockets::FIRST_REQUEST,
                        serving,
                    )
                    .await
                    {
                        Ok(()) => ServingError::ServerEnded("Prometheus"),
                        Err(error) => ServingError::Server(error),
                    }
                },
                self.runtime.handle(),
            );
        }
        servers
    }

    fn drive(
        mut self,
        mut fatal_rx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), ServingError> {
        let (rpc_server, mut rpc_failed) = match self.child.rpc_prepared.take() {
            Some(prepared) => {
                let started = prepared.start();
                (Some(started.server), Some(started.failed))
            }
            None => (None, None),
        };
        let mut servers = self.spawn_servers();
        let Self { budget: _, runtime, mut child, inputs: _ } = self;
        let outcome = runtime.block_on(async move {
            let result = tokio::select! {
                _ = fatal_rx.wait_for(|failed| *failed) => Err(ServingError::BoundaryFatal),
                Some(error) = next_rpc_failure(&mut rpc_failed) => {
                    Err(ServingError::Server(error))
                }
                Some(ended) = servers.join_next(), if !servers.is_empty() => {
                    match ended {
                        Ok(error) => Err(error),
                        Err(error) => Err(ServingError::Server(Box::new(error))),
                    }
                }
                ended = child.task_manager.future() => match ended {
                    Ok(()) => Err(ServingError::BoundaryFatal),
                    Err(error) => Err(ServingError::Server(Box::new(error))),
                },
            };
            drop(rpc_failed);
            drop(servers);
            drop(rpc_server);
            drop(child);
            result
        });
        runtime.shutdown_background();
        outcome
    }
}

fn leak_service_methods(names: Vec<String>) -> Vec<&'static str> {
    let mut leaked = Vec::with_capacity(names.len());
    for name in names {
        #[expect(
            clippy::disallowed_methods,
            reason = "serving main leaks bootstrap service method names once for the JSON-RPC server threads and tasks until process exit"
        )]
        let static_name: &'static str = Box::leak(name.into_boxed_str());
        leaked.push(static_name);
    }
    leaked
}

async fn next_rpc_failure(
    failed: &mut Option<tokio::sync::mpsc::Receiver<Box<dyn error::Error + Send + Sync>>>,
) -> Option<Box<dyn error::Error + Send + Sync>> {
    match failed {
        Some(receiver) => receiver.recv().await,
        None => core::future::pending().await,
    }
}

fn spawn_wakeup_guard(
    services: &serving::Services,
    on_fatal: shukuzo_node::boundary::OnFatal,
) -> Result<shukuzo_node::rpc::remote::client::WakeupThread, ServingError> {
    let stack = Mapping::Memory(shukuzo_workers::budget::THREAD_BYTES);
    shukuzo_allocator::try_granted(&stack, || services.wakeup(on_fatal))
        .ok_or(ServingError::Allocation)?
        .map_err(ServingError::from)
}

fn serving_runtime_budget(
    cpus: core::num::NonZero<usize>,
    flight_slots: usize,
    prometheus_listeners: usize,
    config: &shukuzo_node::rpc::server::ServingConfiguration,
) -> (ServingRuntimeBudget, shukuzo_workers::budget::Serving) {
    let serving = shukuzo_workers::budget::Serving::of(cpus, config.query_memory);
    let worker_threads = serving.width;
    let lanes = shukuzo_node::boundary::LaneCounts::from_cpus(worker_threads, flight_slots);
    let blocking_threads = 2 * lanes.control.get() + prometheus_listeners;
    let instances = core::num::NonZero::<usize>::try_from(config.offchain_runtime_slots)
        .expect("runtime slots fit in usize");
    (
        ServingRuntimeBudget {
            lanes,
            blocking_threads,
            runtime_permits: worker_threads.max(instances),
        },
        serving,
    )
}

fn init_serving_logging(
    config: &shukuzo_node::rpc::server::ServingConfiguration,
) -> Result<(), ServingError> {
    if tracing::dispatcher::has_been_set() {
        return Ok(());
    }
    let log = config.log().map_err(ServingError::Server)?;
    #[expect(
        clippy::disallowed_methods,
        reason = "the serving child reads RUST_LOG and NO_COLOR once when initializing its logger"
    )]
    let (rust_log, no_color) = (std::env::var_os("RUST_LOG"), std::env::var_os("NO_COLOR"));
    match cli::logging::init(&log, rust_log.as_deref(), no_color.as_deref()) {
        Ok(()) => Ok(()),
        Err(LoggingError::InstallSubscriber(error)) => {
            report_child_error("serving child logging", &shukuzo_core::error::report(&error));
            Ok(())
        }
        Err(error) => Err(ServingError::Server(Box::new(error))),
    }
}

fn serving_root_budget(limit: usize) -> Result<Arc<shukuzo_core::memory::Budget>, ServingError> {
    let small = shukuzo_node::rpc::server::small_reserve();
    if !shukuzo_allocator::reserve(small.reserve) {
        return Err(ServingError::Allocation);
    }
    let budget = shukuzo_core::memory::Budget::with_account(
        limit,
        |bytes| {
            if shukuzo_allocator::reserve_free(bytes) {
                Ok(())
            } else {
                Err(shukuzo_core::memory::MemoryError::Exhausted)
            }
        },
        shukuzo_allocator::record,
    )
    .map_err(|_error| ServingError::Allocation)?
    .with_grower()
    .with_small(small)
    .map_err(|_error| ServingError::Allocation)?;
    Ok(Arc::new(budget))
}

fn spawn_grant_thread(budget: &Arc<shukuzo_core::memory::Budget>) -> Result<(), ServingError> {
    let worker_budget = Arc::clone(budget);
    let stack = Mapping::Memory(shukuzo_workers::budget::THREAD_BYTES);
    let _ = shukuzo_allocator::try_granted(&stack, || {
        #[expect(
            clippy::disallowed_methods,
            reason = "serving child stops the grant thread via Budget::stop_grower and exits without stalling respawn on an in-flight OP_UP"
        )]
        std::thread::Builder::new()
            .name(String::from("shukuzo-grant"))
            .stack_size(shukuzo_workers::budget::THREAD_STACK_BYTES)
            .spawn(move || worker_budget.drive_grower(shukuzo_allocator::reserve))
    })
    .ok_or(ServingError::Allocation)??;
    Ok(())
}

/// The endpoints of the SQL server and the sockets over which the node lends it workers.
struct LentFlight {
    listeners: Vec<TcpListener>,
    lanes: shukuzo_node::boundary::flight::FlightLanes,
}

impl LentFlight {
    /// Registers what the node passed with `runtime`. A node without SQL passes no listener.
    fn try_new(
        runtime: &tokio::runtime::Runtime,
        flight: (Vec<std::net::TcpListener>, Vec<std::os::unix::net::UnixStream>),
        block_time: Option<Duration>,
        on_fatal: &shukuzo_node::boundary::OnFatal,
    ) -> Result<Option<Self>, ServingError> {
        let (listeners, sockets) = flight;
        if listeners.is_empty() {
            return Ok(None);
        }
        let _runtime_guard = runtime.enter();
        let registered: io::Result<Vec<_>> =
            listeners.into_iter().map(TcpListener::from_std).collect();
        let on_fatal = Arc::clone(on_fatal);
        let lanes =
            shukuzo_node::boundary::flight::FlightLanes::try_new(sockets, block_time, on_fatal)?;
        Ok(Some(Self { listeners: registered?, lanes }))
    }
}

fn build_serving_child(
    runtime: &tokio::runtime::Runtime,
    budget: &ServingRuntimeBudget,
    memory: Arc<shukuzo_core::memory::Budget>,
    sockets: Arc<shukuzo_node::sockets::Sockets>,
    inherited: (Option<LentFlight>, Option<std::net::TcpListener>),
    remote: (
        shukuzo_node::boundary::BoundaryClient,
        &Arc<shukuzo_workers::shared_page::SharedPageReader>,
        shukuzo_workers::serve::FormReceiver,
    ),
    config: (&shukuzo_node::rpc::server::ServingConfiguration, usize),
) -> Result<ServingChild, ServingError> {
    let (config, read_cache_bytes) = config;
    let (lent, prometheus) = inherited;
    let (boundary, shared_page, receive_form) = remote;
    let labels =
        std::collections::HashMap::from([(String::from("chain"), config.chain_id.clone())]);
    let registry = substrate_prometheus_endpoint::Registry::new_custom(None, Some(labels))
        .map_err(|error| ServingError::Server(Box::new(error)))?;
    // reason: the serving child registers no task metrics so its registry stays disjoint from the node's `substrate_tasks_*`.
    let task_manager = sc_service::TaskManager::new(runtime.handle().clone(), None)
        .map_err(|error| ServingError::Server(Box::new(error)))?;
    let serving =
        shukuzo_node::rpc::concurrency::Pool::new(budget.lanes.control.get(), config.block_time);
    let services = serving::Services::try_new(
        &memory,
        &boundary,
        shared_page,
        receive_form,
        read_cache_bytes,
        serving::seed_hasher(config.hasher_seed),
    )
    .map_err(ServingError::Server)?;
    let flight = match lent {
        None => None,
        Some(LentFlight { listeners, lanes }) => {
            let metrics = flight::Metrics::register(&registry)
                .map_err(|error| ServingError::Server(Box::new(error)))?;
            let cors = shukuzo_node::rpc::server::Cors::try_new(config.rpc.cors.as_deref())
                .map_err(|error| ServingError::Server(Box::new(error)))?;
            let stack_bytes = flight::STACK_BYTES;
            let server = shukuzo_flight::flight::remote_server(lanes, stack_bytes, Some(metrics));
            Some(FlightServing { listeners, server, cors })
        }
    };
    Ok(ServingChild {
        rpc_prepared: None,
        flight,
        prometheus,
        task_manager,
        wakeup: None,
        services,
        serving: Arc::new(serving),
        registry,
        boundary,
        sockets,
        memory,
    })
}

fn prepare_granted_serving(
    inherited: shukuzo_workers::serve::Inherited,
    serving_config: shukuzo_node::rpc::server::ServingConfiguration,
    chain_spec: Box<dyn sc_service::ChainSpec>,
    shared_page: &Arc<shukuzo_workers::shared_page::SharedPageReader>,
    receive_form: shukuzo_workers::serve::FormReceiver,
    on_fatal: &shukuzo_node::boundary::OnFatal,
) -> Result<PreparedServing, ServingError> {
    let cpus = core::num::NonZero::new(inherited.fast.len()).ok_or(ServingError::Allocation)?;
    let (budget, serving) = serving_runtime_budget(
        cpus,
        inherited.flight_sockets.len(),
        usize::from(inherited.prometheus.is_some()),
        &serving_config,
    );
    shukuzo_allocator::account(serving.fixed_bytes());
    let memory = serving_root_budget(serving.budget_bytes())?;
    let inputs =
        shukuzo_node::rpc::server::input_budget(&serving_config.rpc, serving.input_bytes())
            .map_err(|error| ServingError::Server(Box::new(error)))?;
    let sockets = shukuzo_node::sockets::Sockets::shared_seeded(
        usize::try_from(serving_config.rpc.max_connections).unwrap_or(usize::MAX),
        shukuzo_node::sockets::FIRST_REQUEST,
        serving::seed_hasher(serving_config.hasher_seed),
    );
    let pool = shukuzo_node::boundary::BoundaryPool::try_new(
        inherited.fast,
        inherited.control,
        Arc::clone(on_fatal),
    )?;
    let boundary = shukuzo_node::boundary::BoundaryClient::new(Arc::new(pool));
    let rpc_bound = if inherited.rpc.is_empty() {
        None
    } else {
        Some(
            shukuzo_node::rpc::server::try_from_listeners(
                &serving_config.rpc,
                inherited.rpc,
                budget.lanes.fast,
            )
            .map_err(ServingError::Server)?
            .with_budget(Arc::clone(&memory), Arc::clone(&inputs))
            .with_sockets(Arc::clone(&sockets)),
        )
    };
    let runtime = shukuzo_allocator::try_granted(&Mapping::Memory(serving.stack_bytes()), || {
        service::global_pool(core::num::NonZero::<usize>::MIN)?;
        serving_runtime(&budget)
    })
    .ok_or(ServingError::Allocation)??;
    let flight = (inherited.flight, inherited.flight_sockets);
    let lent = LentFlight::try_new(&runtime, flight, serving_config.block_time, on_fatal)?;
    let built = build_serving_child(
        &runtime,
        &budget,
        memory,
        sockets,
        (lent, inherited.prometheus),
        (boundary, shared_page, receive_form),
        (&serving_config, serving.read_cache),
    );
    let child = match built {
        Ok(child) => child,
        Err(error) => {
            runtime.shutdown_background();
            return Err(error);
        }
    };
    let mut prepared = PreparedServing { budget, runtime, child, inputs };
    if let Some(bound) = rpc_bound
        && let Err(error) =
            prepared.prepare_rpc(bound, serving_config, chain_spec, serving.call_memo)
    {
        prepared.teardown();
        return Err(error);
    }
    drop(inherited.payload);
    Ok(prepared)
}

fn serve_inherited<F: FnOnce() -> io::Result<()>>(
    mut inherited: shukuzo_workers::serve::Inherited,
    receive_form: shukuzo_workers::serve::FormReceiver,
    signal_ready: F,
) -> Result<(), ServingError> {
    let shared_page = open_shared_page(inherited.shared_page.take())?;
    let serving_config =
        shukuzo_node::rpc::server::ServingConfiguration::decode(&inherited.payload)
            .map_err(ServingError::Server)?;
    init_serving_logging(&serving_config)?;
    cli::logging::raise_fd_limit();
    let chain_spec = serving_config.chain_spec().map_err(ServingError::Server)?;
    let (fatal_tx, fatal_rx) = tokio::sync::watch::channel(false);
    let on_fatal: shukuzo_node::boundary::OnFatal = Arc::new(move |error| {
        report_child_error("serving child boundary", &shukuzo_core::error::report(error));
        let _ = fatal_tx.send_replace(true);
    });
    let mut prepared = prepare_granted_serving(
        inherited,
        serving_config,
        chain_spec,
        &shared_page,
        receive_form,
        &on_fatal,
    )?;
    let wakeup = match spawn_wakeup_guard(&prepared.child.services, on_fatal) {
        Ok(wakeup) => wakeup,
        Err(error) => {
            prepared.teardown();
            return Err(error);
        }
    };
    prepared.child.wakeup = Some(wakeup);
    if let Err(error) = spawn_grant_thread(&prepared.child.memory) {
        prepared.teardown();
        return Err(error);
    }
    if let Err(error) = signal_ready() {
        prepared.teardown();
        return Err(ServingError::Io(error));
    }
    prepared.drive(fatal_rx)
}

/// The clock and values drawn for one service start.
#[derive(Clone, Copy)]
struct Startup {
    cpus: core::num::NonZero<usize>,
    started: service::Moment,
    randomness: shukuzo_store::Randomness,
    filter_seed: [u64; 2],
    hasher_seed: u64,
}

impl Startup {
    fn new(
        cpus: core::num::NonZero<usize>,
        started: &service::Moment,
        entropy: &[u8; ENTROPY_BYTES],
    ) -> Self {
        let (filter_seed, hasher_seed) = entropy_seeds(entropy);
        Self {
            cpus,
            started: *started,
            randomness: store_randomness(entropy),
            filter_seed,
            hasher_seed,
        }
    }
}

const fn entropy_seeds(entropy: &[u8; ENTROPY_BYTES]) -> ([u64; 2], u64) {
    let [
        a0,
        a1,
        a2,
        a3,
        a4,
        a5,
        a6,
        a7,
        b0,
        b1,
        b2,
        b3,
        b4,
        b5,
        b6,
        b7,
        _,
        _,
        _,
        _,
        _,
        _,
        _,
        _,
        d0,
        d1,
        d2,
        d3,
        d4,
        d5,
        d6,
        d7,
    ] = *entropy;
    (
        [
            u64::from_le_bytes([a0, a1, a2, a3, a4, a5, a6, a7]),
            u64::from_le_bytes([d0, d1, d2, d3, d4, d5, d6, d7]),
        ],
        u64::from_le_bytes([b0, b1, b2, b3, b4, b5, b6, b7]),
    )
}

/// The map seed uses a word outside those used by the filter identifiers.
fn hasher(entropy: &[u8; ENTROPY_BYTES]) -> SeedableRandomState {
    serving::seed_hasher(entropy_seeds(entropy).1)
}

/// The persisted identity is a hash of the draw, so it does not expose the filter or map seed.
fn store_randomness(entropy: &[u8; ENTROPY_BYTES]) -> shukuzo_store::Randomness {
    shukuzo_store::Randomness { identity: BlakeTwo256::hash(entropy).0 }
}

/// What `main` reads once from the process environment.
struct Environment {
    /// `RUST_LOG`, the directives added to the log filter.
    rust_log: Option<OsString>,
    /// `NO_COLOR`, which turns colour off on a terminal when set and not empty.
    no_color: Option<OsString>,
    input: io::Stdin,
    wasm: Option<OsString>,
}

fn entropy() -> [u8; ENTROPY_BYTES] {
    sc_network::config::ed25519::SecretKey::generate().to_bytes()
}

/// Runs the command line: the service command on the process's runtime, which stops it at SIGINT
/// or SIGTERM as Substrate's node stops, and the output commands, where a stop signal ends the
/// command with the shell's interrupted status, because its output is incomplete.
/// A command line the node does not take prints its usage error and exits with `cli::USAGE`
/// before the logger is installed; everything after it is an event.
fn run(
    started: &service::Moment,
    arguments: &[OsString],
    environment: &Environment,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> Result<ExitCode, CommandError> {
    let wasm = environment.wasm.as_deref();
    let cli = match command_line(arguments, stdout, stderr)? {
        Ok(cli) => cli,
        Err(status) => return Ok(status),
    };
    sp_panic_handler::set("", cli::version());
    cli::logging::init(&cli.log, environment.rust_log.as_deref(), environment.no_color.as_deref())?;
    cli::logging::raise_fd_limit();
    if !cli.decided.is_empty() {
        let named: Vec<String> = cli.decided.iter().map(|name| format!("--{name}")).collect();
        event::Opening::Decided { options: &named.join(", ") }.emit();
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns the choice of workers for the CPUs the process may use"
    )]
    let cpus = std::thread::available_parallelism()?;
    service::global_pool(cpus)?;
    Ok(match &cli.command {
        Command::Run(run) => run_node(run, &cli.log, wasm, cpus, started)?,
        Command::Maintain { location, action } => output(async |handle, _| {
            let mut writer = io::BufWriter::new(stdout.lock());
            action
                .run(location, handle, wasm, &mut environment.input.lock(), stderr, &mut writer)
                .map_err(CommandError::Service)?;
            writer.flush()?;
            Ok(())
        })?,
        Command::Query(query) => output(async |_, signals| {
            let channel = connect(query).await?;
            let prompt = if environment.input.is_terminal() {
                Prompt::Shown(signals)
            } else {
                Prompt::Hidden
            };
            match &query.sql {
                Some(sql) => {
                    let never = futures::future::pending();
                    Box::pin(query_run(query, channel, sql, None, never, stdout, stderr)).await
                }
                None => Box::pin(shell_run(query, channel, prompt, stdout, stderr)).await,
            }
        })?,
        Command::Prove(prove) => output(async |handle, _| {
            let (config, document) = prove.location.run().load(handle, wasm)?;
            let store = open_existing(&config, document, hasher(&entropy())).await?;
            Ok(prove.run(store, shukuzo_store::proof::VERIFY_BYTES).await?)
        })?,
        Command::Verify(verify) => output(async |handle, _| {
            let location = cli::Location { chain: verify.chain.clone(), base: None };
            let (config, document) = location.run().load(handle, wasm)?;
            let (chain, _) = service::chain(&config, document, None, None, None)?;
            Ok(verify.run(&chain, stdout)?)
        })?,
        Command::CheckStore(location) => output(async |_, _| check_store(location, stdout).await)?,
        Command::Status(status) => output(async |_, _| {
            let text = status.run().await?;
            stdout.write_all(text.as_bytes())?;
            Ok(())
        })?,
        Command::Help(_) | Command::Version => unreachable!("help and version returned above"),
    })
}

/// The command line `arguments` state, or where they are a usage error, help or the version, the
/// exit status once it is printed. A usage error prints before the logger is installed.
fn command_line(
    arguments: &[OsString],
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> Result<Result<cli::Cli, ExitCode>, CommandError> {
    let cli = match cli::options::parse(arguments) {
        Ok(cli) => cli,
        Err(error) => {
            // reason: standard error is the last channel; a failed write has nowhere to be reported.
            writeln!(stderr, "{error}").unwrap_or(());
            return Ok(Err(ExitCode::from(cli::USAGE)));
        }
    };
    if let Command::Help(usage) = cli.command {
        writeln!(stdout, "{usage}")?;
        return Ok(Err(ExitCode::SUCCESS));
    }
    if matches!(cli.command, Command::Version) {
        writeln!(stdout, "shukuzo {}", cli::version())?;
        return Ok(Err(ExitCode::SUCCESS));
    }
    Ok(Ok(cli))
}

/// Report the stopped store's integrity and whether redb repaired it.
async fn check_store(
    location: &cli::Location,
    stdout: &mut Stdout,
) -> Result<ExitCode, CommandError> {
    let path = service::store_directory(&location.data_path()?);
    let checked = blocking::run(move || {
        Store::check(&path, service::CACHE_BYTES, shukuzo_store::sync::issue)
    })
    .await??;
    let integrity = if checked.intact { cli::Integrity::Passed } else { cli::Integrity::Repaired };
    let (word, status) = integrity.report();
    writeln!(stdout, "Store integrity: {word}")?;
    Ok(status)
}

fn run_node(
    run: &cli::Run,
    log: &cli::Log,
    wasm: Option<&OsStr>,
    cpus: core::num::NonZero<usize>,
    started: &service::Moment,
) -> Result<ExitCode, CommandError> {
    if run.pruning.archive() {
        event::Opening::Archive.emit();
    }
    service(run, log, wasm, &Startup::new(cpus, started, &entropy()))
}

struct Cleanup<'cleanup> {
    opened: &'cleanup mut Option<Arc<Store>>,
    tasks: &'cleanup mut Option<sc_service::TaskManager>,
}

/// The service command on the process's runtime, as sc-cli's `Runner::run_node_until_exit` runs it.
/// A failed start and an essential failure report their cause at once and take the same bounded
/// teardown (`stop::failed`). A running node's stop gives its tasks, the voter acknowledgement
/// and the runtime's blocking join `stop::SHUTDOWN` from the stop (`stop::stop`). Every teardown
/// of an opened store then waits for its database close, naming what may hold it past the bound.
/// An interrupted start instead shuts the runtime down in the background, so store opening cannot
/// delay the exit.
fn service(
    run: &cli::Run,
    log: &cli::Log,
    wasm: Option<&OsStr>,
    startup: &Startup,
) -> Result<ExitCode, CommandError> {
    // reason: a stop hands the runtime to `stop::teardown`; task owners declared below drop
    // before the temporary base path is removed.
    let runtime = cli::runtime()?;
    let signals = runtime.block_on(async { stop::Signals::capture() })?;
    let (config, document) = run.load(runtime.handle().clone(), wasm)?;
    let (mut opened, mut tasks) = (None, None);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let _stop_children_guard = StopServing(stop_tx.clone());
    let mut start = Box::pin(serve(
        config,
        run,
        log,
        document,
        Cleanup { opened: &mut opened, tasks: &mut tasks },
        startup,
        stop_rx,
    ));
    let served = runtime.block_on(async {
        tokio::select! {
            biased;
            signal = signals.next() => Err(signal),
            served = &mut start => Ok(served),
        }
    });
    let (mut task_manager, store, shutdown) = match served {
        Ok(Ok(served)) => served,
        Ok(Err(error)) => {
            let _ = stop_tx.send_replace(true);
            drop(start);
            let closed = opened.as_ref().map(|store| store.closed());
            let failure = Arc::from(Box::<dyn error::Error + Send + Sync>::from(error));
            let held = stop::Held { closed, store: opened };
            return Ok(stop::failed(runtime, failure, tasks, held, &signals, deadline())?);
        }
        Err(signal) => {
            let _ = stop_tx.send_replace(true);
            event::Ending::Stopping { signal: signal? }.emit();
            drop(start);
            let status = stop::status(stop::Wait::Completed, &signals)?;
            stopped(None, startup.started.instant, &[]);
            runtime.shutdown_background();
            return Ok(status);
        }
    };
    drop(start);
    let ended = runtime.block_on(stop::until(&mut task_manager, &store, &signals));
    let _ = stop_tx.send_replace(true);
    match ended {
        stop::Ended::Signal(signal) => event::Ending::Stopping { signal }.emit(),
        stop::Ended::Crossed { set, block } => event::Ending::Crossed { set, block }.emit(),
        stop::Ended::Failed(error) => {
            drop(shutdown);
            let held = stop::Held { closed: Some(store.closed()), store: Some(store) };
            return Ok(stop::failed(
                runtime,
                error,
                Some(task_manager),
                held,
                &signals,
                deadline(),
            )?);
        }
    }
    let stopped_at = stop::stop(runtime, &signals, shutdown(task_manager), store, deadline())?;
    stopped(stopped_at.head, startup.started.instant, &stopped_at.running);
    Ok(stopped_at.status)
}

/// The deadline of a stop that starts now.
fn deadline() -> Instant {
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns the clock: a stop's bound starts at its cause"
    )]
    let now = Instant::now();
    now + stop::SHUTDOWN
}

/// The last line of a stop: the store's consistent head, the process's uptime and the tasks still
/// running at the bound.
fn stopped(block: Option<u32>, started: Instant, running: &[&'static str]) {
    #[expect(clippy::disallowed_methods, reason = "the binary owns the clock: the node's uptime")]
    let uptime = started.elapsed();
    event::Ending::Stopped {
        block,
        uptime_ms: u64::try_from(uptime.as_millis())
            .expect("an uptime in milliseconds fits in 64 bits"),
        running: (if !running.is_empty() { Some(running.join(", ")) } else { None }).as_deref(),
    }
    .emit();
}

/// An output command on the process's runtime, which a stop signal ends with the shell's
/// interrupted status.
fn output<
    T: std::process::Termination,
    F: AsyncFnOnce(tokio::runtime::Handle, &stop::Signals) -> Result<T, CommandError>,
>(
    operation: F,
) -> Result<ExitCode, CommandError> {
    let runtime = cli::runtime()?;
    let signals = runtime.block_on(async { stop::Signals::capture() })?;
    let operation = operation(runtime.handle().clone(), &signals);
    let ended = runtime.block_on(async {
        tokio::select! {
            // reason: an operation that waits for SIGINT itself takes it first.
            biased;
            result = operation => Ok(result),
            signal = signals.next() => Err(signal),
        }
    });
    match ended {
        Ok(result) => result.map(std::process::Termination::report),
        Err(signal) => {
            let _ = signal?;
            // reason: dropping the runtime would wait for the interrupted command's blocking store
            // work, and the store recovers an abandoned operation as it recovers a killed process.
            runtime.shutdown_background();
            Ok(ExitCode::from(stop::INTERRUPTED))
        }
    }
}

/// Started Flight SQL worker pool and read runtime, held until `service::start` hands them off.
struct FlightWorkers {
    sockets: Vec<std::net::TcpListener>,
    started: Started,
    running: Running<flight::DeclarationKey>,
    pool: Pool<flight::DeclarationKey>,
    gate: ReadGate,
    loader: flight::DeclarationLoader,
    reads_runtime: SqlReads,
    reads: tokio::runtime::Handle,
}

/// What the start's blocking work hands back once the store is open and the client assembled.
struct Opened {
    config: Configuration,
    partial: service::Service,
    directory: PathBuf,
    new: bool,
    bytes: Option<u64>,
}

fn pool_limits(query_memory: usize, cpus: core::num::NonZero<usize>) -> Limits {
    Limits {
        query_memory,
        query_bytes: flight::QUERY_BYTES,
        stack_bytes: flight::STACK_BYTES,
        call_bytes: shukuzo_sql::boundary::CALL_BYTES,
        cpus,
        pre_fork: cpus.get(),
    }
}

fn store_memory_plan(
    store: &Store,
    cpus: core::num::NonZero<usize>,
    run: &cli::Run,
) -> Result<(shukuzo_workers::budget::MemoryPlan, shukuzo_workers::budget::Source), CommandError> {
    let plan = resolve_memory_plan(cpus, store.open_file_count(), run)?;
    let source = if run.query_memory.is_some() {
        shukuzo_workers::budget::Source::Option
    } else {
        plan.source
    };
    Ok((plan, source))
}

fn resolve_memory_plan(
    cpus: core::num::NonZero<usize>,
    store_files: usize,
    run: &cli::Run,
) -> Result<shukuzo_workers::budget::MemoryPlan, CommandError> {
    Ok(shukuzo_workers::budget::MemoryPlan::resolve(&shukuzo_workers::budget::Needs {
        cpus,
        store_files,
        query_memory: run.query_memory,
        connections: run.rpc_max_connections,
    })?)
}

fn reserve(
    config: &mut Configuration,
    run: &cli::Run,
    plan: &shukuzo_workers::budget::MemoryPlan,
) -> Result<(service::Listeners, Option<Vec<std::net::TcpListener>>), CommandError> {
    // reason: fail on busy addresses before the long open and queue clients until the servers start.
    let flight = listener::available(
        bind("Flight SQL", "--flight-port", run.rpc, run.ports.flight.unwrap_or(cli::FLIGHT_PORT)),
        run.ports.flight,
    )?;
    let listeners = service::reserve(config, run, plan.serving.width)?;
    if let Some(metrics) = &mut config.prometheus_config {
        let address = listeners.metrics_address()?;
        match address {
            Some(address) => metrics.port = address,
            None => config.prometheus_config = None,
        }
    }
    Ok((listeners, flight))
}

#[clippy::has_significant_drop]
struct StopServing(tokio::sync::watch::Sender<bool>);

impl Drop for StopServing {
    fn drop(&mut self) {
        let _ = self.0.send_replace(true);
    }
}

struct ServingChildLaunch {
    boundary: service::Boundary,
    serving_pool: pool::ServingPool,
    serving_listeners: shukuzo_node::rpc::Serving,
    flight_listeners: Vec<std::net::TcpListener>,
    lanes: shukuzo_node::boundary::LaneCounts,
    payload: Vec<u8>,
}

async fn run_serving_supervisor(
    boundary: service::Boundary,
    serving_pool: pool::ServingPool,
    serve_config: shukuzo_workers::serve::Config,
    stop_rx: tokio::sync::watch::Receiver<bool>,
    gen_tx: tokio::sync::watch::Sender<Option<shukuzo_workers::serve::Generation>>,
    startup_err_tx: oneshot::Sender<io::Error>,
) -> io::Result<()> {
    let shared_page = Some(Arc::clone(boundary.shared_page()));
    let mut startup_err = Some(startup_err_tx);
    #[expect(
        clippy::disallowed_methods,
        reason = "the serving supervisor writes child respawn lines to stderr"
    )]
    let mut stderr = io::stderr();
    let result = shukuzo_workers::serve::supervise(
        serving_pool,
        shared_page,
        serve_config,
        stop_rx,
        gen_tx,
        |ends| {
            let server = boundary.serve_lanes(ends.fast, ends.control, ends.flight)?;
            let _ = startup_err.take();
            Ok(async move {
                server.join().await;
            })
        },
        &mut stderr,
    )
    .await;
    if let Err(error) = result {
        if let Some(sender) = startup_err.take() {
            // reason: receiver only drops if the caller already gave up waiting for readiness.
            sender.send(error).unwrap_or(());
            return Ok(());
        }
        return Err(error);
    }
    Ok(())
}

async fn spawn_serving_supervisor(
    task_manager: &sc_service::TaskManager,
    store: &Arc<Store>,
    launch: ServingChildLaunch,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<(), CommandError> {
    let ServingChildLaunch {
        boundary,
        serving_pool,
        serving_listeners,
        flight_listeners,
        lanes,
        payload,
    } = launch;
    let shukuzo_node::rpc::ChildListeners {
        rpc: rpc_listeners,
        prometheus: prometheus_listener,
        registry: _,
    } = serving_listeners.into_child_listeners();
    let serve_config = shukuzo_workers::serve::Config {
        rpc: rpc_listeners,
        flight: flight_listeners,
        prometheus: prometheus_listener,
        fast_connections: lanes.fast.get(),
        control_connections: lanes.control.get(),
        flight_connections: lanes.flight,
        payload,
    };
    let (gen_tx, mut gen_rx) = tokio::sync::watch::channel(None);
    let (startup_err_tx, startup_err_rx) = oneshot::channel();
    task_manager.spawn_handle().spawn(
        "serving-supervisor",
        None,
        service::supervised(
            Arc::downgrade(store),
            "serving-supervisor",
            run_serving_supervisor(
                boundary,
                serving_pool,
                serve_config,
                stop_rx,
                gen_tx,
                startup_err_tx,
            ),
        ),
    );
    let ready = gen_rx.wait_for(Option::is_some).await.is_ok();
    if !ready {
        if let Ok(error) = startup_err_rx.await {
            return Err(CommandError::Io(error));
        }
        return Err(CommandError::Service(Box::new(sc_service::Error::Other(String::from(
            "serving child exited before ready",
        )))));
    }
    Ok(())
}

async fn prepare_serving_pool(
    query_memory: usize,
    store: &Arc<Store>,
    flight: Option<Vec<std::net::TcpListener>>,
    cpus: core::num::NonZero<usize>,
    gate: ReadGate,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<(Option<FlightWorkers>, pool::ServingPool), CommandError> {
    let limits = pool_limits(query_memory, cpus);
    let Some(sockets) = flight else {
        return Ok((None, pool::ServingPool::try_standalone(&limits)?));
    };
    let weight = PeerWeight::below_caller();
    // reason: dropping a runtime in the start's async context panics in Tokio, so the read
    // runtime moves into `SqlReads` as soon as it is built and only `SqlReads` drops it.
    // `gate` bounds the store passes. A statement's answer can wait for memory in its worker, so
    // every statement has a thread, beside those of a declaration.
    let reads_runtime = tokio::runtime::Builder::new_current_thread()
        .thread_name("shukuzo-read")
        .max_blocking_threads(limits.max_workers()?.saturating_add(2))
        // reason: a thread can always lower its own priority.
        .on_thread_start(move || weight.take().expect("a thread can lower its priority"))
        .build()?;
    let reads = reads_runtime.handle().clone();
    let reads_runtime = SqlReads(Some(reads_runtime));
    let (pool, supervisor) = pool::channel(&limits, None)?;
    let supervisor = supervisor.with_stop(stop_rx);
    let loader = flight::DeclarationLoader::new(Arc::clone(store), gate.clone(), reads.clone());
    let (started, running) = supervisor.start(|key| loader.load(key)).await?;
    // The generation that waits for the head's runtime loads while the first one serves.
    pool.finalized(flight::declaration_key(store)?);
    let serving_pool = pool.serving();
    Ok((
        Some(FlightWorkers { sockets, started, running, pool, gate, loader, reads_runtime, reads }),
        serving_pool,
    ))
}

fn attach_flight_workers(
    task_manager: &sc_service::TaskManager,
    store: &Arc<Store>,
    boundary: service::Boundary,
    flight: Option<FlightWorkers>,
    source: &shukuzo_workers::budget::Source,
) -> (service::Boundary, Vec<std::net::TcpListener>) {
    let Some(workers) = flight else { return (boundary, Vec::new()) };
    let budget_source = *source;
    let FlightWorkers { sockets, started: _, running, pool, gate, loader, reads_runtime, reads } =
        workers;
    let admitter = shukuzo_flight::flight::admitter(Arc::clone(store), pool, gate, reads);
    let boundary = boundary.with_flight(admitter);
    task_manager.spawn_handle().spawn(
        "query-workers",
        None,
        service::supervised(Arc::downgrade(store), "query-workers", async move {
            let _reads_guard = reads_runtime;
            #[expect(
                clippy::disallowed_methods,
                reason = "the worker supervisor writes abnormal worker exit lines to stderr"
            )]
            let mut stderr = io::stderr();
            running
                .run(
                    |key| loader.load(key),
                    |next| announce_query_memory(next, &budget_source),
                    &mut stderr,
                )
                .await?;
            Ok::<(), CommandError>(())
        }),
    );
    (boundary, sockets)
}

fn serving_configuration(
    configured: &Configuration,
    run: &cli::Run,
    log: &cli::Log,
    store: &Store,
    startup: &Startup,
    query_memory: usize,
    flight_slots: usize,
) -> Result<
    (shukuzo_node::rpc::server::ServingConfiguration, shukuzo_node::boundary::LaneCounts),
    CommandError,
> {
    let mut serving_config = shukuzo_node::rpc::server::ServingConfiguration::try_from_node(
        configured,
        run,
        log,
        store,
        query_memory,
        startup.filter_seed,
        startup.hasher_seed,
    )?;
    let (budget, _) = serving_runtime_budget(
        startup.cpus,
        flight_slots,
        usize::from(configured.prometheus_config.is_some()),
        &serving_config,
    );
    serving_config.offchain_runtime_slots = core::num::NonZeroU32::try_from(budget.runtime_permits)
        .expect("the serving runtime width fits in a non-zero u32");
    Ok((serving_config, budget.lanes))
}

/// The service command: Subtensor's service over the store (`service::open`, `new_partial` and
/// `start`), serving JSON-RPC and Prometheus through the isolated serving child and Flight SQL
/// from the same store. Each server is an essential task, so its end stops the node. The store
/// opens on Tokio's blocking pool, so a stop signal ends the command while its integrity check
/// runs. Its start lines name the release and chain, the genesis block only where the store is
/// created from it, the store it opened, how it syncs and each address it serves.
async fn serve(
    mut config: Configuration,
    run: &cli::Run,
    log: &cli::Log,
    document: shukuzo_store::chain::input::Input,
    cleanup: Cleanup<'_>,
    startup: &Startup,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<(sc_service::TaskManager, Arc<Store>, service::consensus::Shutdown), CommandError> {
    announce_start(&config, run);
    let pre_plan = resolve_memory_plan(startup.cpus, 0, run)?;
    let (listeners, flight) = reserve(&mut config, run, &pre_plan)?;
    let (store, prepared) =
        open_store_for_serve(config, run, document, startup, store_budgets(&pre_plan)).await?;
    // reason: a failed start's report precedes the teardown that closes this store, so the start
    // holds it until it has started.
    *cleanup.opened = Some(Arc::clone(&store));
    let prepared = prepared?;
    announce_open(&store, &prepared)?;
    let Opened { config: mut configured, partial, directory: _, new: _, bytes: _ } = prepared;
    let (plan, source) = store_memory_plan(&store, startup.cpus, run)?;
    configured.rpc.max_connections = plan.connections;
    let query_memory = plan.query_memory;
    let flight_slots =
        if flight.is_some() { pool_limits(query_memory, startup.cpus).max_workers()? } else { 0 };
    let (mut serving_config, lanes) =
        serving_configuration(&configured, run, log, &store, startup, query_memory, flight_slots)?;
    let reads = service::read_gate(startup.cpus);
    let (flight, serving_pool) = prepare_serving_pool(
        query_memory,
        &store,
        flight,
        startup.cpus,
        reads.clone(),
        stop_rx.clone(),
    )
    .await?;
    let listening = flight.as_ref().map(|workers| addresses(&workers.sockets)).transpose()?;
    let query_memory_info = flight.as_ref().map(|workers| (workers.started, source));
    let metrics = configured.prometheus_config.as_ref().map(|metrics| metrics.port);
    let rpc_addresses = Vec::from(listeners.rpc_addresses());
    let (serving_listeners, p2p_flag) = listeners.release();
    let sealing = run.sealing.as_ref().map(|(mode, _)| *mode);
    let (service::Started { task_manager, network, shutdown }, boundary) =
        match service::start(p2p_flag, reads, configured, partial, &startup.started, sealing) {
            Ok(started) => started,
            Err(failure) => {
                *cleanup.tasks = Some(failure.task_manager);
                return Err(CommandError::from(failure.error));
            }
        };
    serving_config.service_methods = boundary.service_methods();
    let (boundary, flight_listeners) =
        attach_flight_workers(&task_manager, &store, boundary, flight, &source);
    let launch = ServingChildLaunch {
        boundary,
        serving_pool,
        serving_listeners,
        flight_listeners,
        lanes,
        payload: serving_config.encode(),
    };
    if let Err(error) = spawn_serving_supervisor(&task_manager, &store, launch, stop_rx).await {
        *cleanup.tasks = Some(task_manager);
        return Err(error);
    }
    announce_serving(
        run,
        &*network,
        &rpc_addresses,
        listening.as_deref(),
        &plan,
        query_memory_info.as_ref(),
        metrics.as_ref(),
    );
    // reason: the started node's stop owns the store.
    *cleanup.opened = None;
    Ok((task_manager, store, shutdown))
}

fn store_budgets(plan: &shukuzo_workers::budget::MemoryPlan) -> shukuzo_store::Budgets {
    shukuzo_store::Budgets {
        cache_bytes: plan.store_cache(),
        head_trie: if plan.compact_head {
            shukuzo_store::HeadTrie::Compact
        } else {
            shukuzo_store::HeadTrie::Full
        },
    }
}

async fn open_store_for_serve(
    mut config: Configuration,
    run: &cli::Run,
    document: shukuzo_store::chain::input::Input,
    startup: &Startup,
    budgets: shukuzo_store::Budgets,
) -> Result<(Arc<Store>, Result<Opened, CommandError>), CommandError> {
    let (retention, store_randomness, hasher) =
        (run.pruning, startup.randomness, serving::seed_hasher(startup.hasher_seed));
    let default_base = matches!(run.base, cli::Directory::Default);
    let show_data = tracing::enabled!(target: "shukuzo::store", tracing::Level::INFO);
    blocking::run(move || {
        let base = if default_base {
            service::default_base_root(config.base_path.path())?
        } else {
            config.base_path.path().to_path_buf()
        };
        service::data_path(&base, &config.data_path)?;
        let directory = service::store_directory(&config.data_path);
        let admission = Store::admit_to_create(&directory, budgets.cache_bytes)?;
        let new = !admission.exists();
        let pruning =
            cli::pruning::parse(retention, if new { Existence::New } else { Existence::Existing });
        // reason: typing the chain fills the executor cache, so inputs the open would refuse are
        // checked before directories are made.
        admission.check_pruning(pruning)?;
        let inputs = service::inputs(&config)?;
        let cache = service::executor_cache_directory(&config.data_path);
        service::data_directories(&base, &cache, shukuzo_store::sync::issue)?;
        let (chain, genesis) =
            service::chain(&config, document, Some(&cache), None, admission.chain())?;
        event::Opening::Genesis { hash: &format!("{:#x}", chain.genesis().hash()) }.emit();
        let resources =
            shukuzo_store::Resources { hasher, effects: shukuzo_store::sync::issue, budgets };
        let (store, key) = service::open_admitted(
            &config,
            admission,
            inputs,
            chain,
            pruning,
            resources,
            &store_randomness,
        )?;
        let prepared = (|| {
            service::identify(&mut config.network, key)?;
            let partial = service::new_partial(&config, Arc::clone(&store), genesis)?;
            let bytes = (if !new && show_data { Some(store.bytes()) } else { None }).transpose()?;
            Ok::<_, CommandError>(Opened { config, partial, directory, new, bytes })
        })();
        Ok::<_, CommandError>((store, prepared))
    })
    .await?
}

/// The store-read runtime SQL workers use on the node. Dropping shuts it down in the background
/// so a task may own it without panicking inside an async drop.
#[clippy::has_significant_drop]
struct SqlReads(Option<tokio::runtime::Runtime>);

impl Drop for SqlReads {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

fn announce_start(config: &Configuration, run: &cli::Run) {
    event::Opening::Shukuzo {
        version: cli::version(),
        chain: config.chain_spec.name(),
        role: if config.role.is_authority() { "an authority" } else { "a full node" },
        sealing: run.sealing.as_ref().map(|(_, text)| text.as_str()),
    }
    .emit();
}

/// The start's lines for the store it opened: its data, its unclosed range and how it syncs.
fn announce_open(store: &Store, opened: &Opened) -> Result<(), CommandError> {
    let info = opened.partial.parts.client.info();
    if opened.new {
        event::Opening::NewData { path: &format!("{}", opened.directory.display()) }.emit();
    } else if let Some(bytes) = opened.bytes {
        event::Opening::Data {
            path: &format!("{}", opened.directory.display()),
            bytes,
            best: info.best_number,
            finalized: info.finalized_number,
        }
        .emit();
    }
    let unclosed = store.unclosed()?;
    if let Some(range) = unclosed {
        event::Opening::Resumed { from: *range.start(), to: *range.end() }.emit();
    }
    if opened.partial.parts.start.warping() {
        event::Opening::WarpSync.emit();
    } else {
        event::Opening::FullSync { best: info.best_number }.emit();
    }
    Ok(())
}

/// The start's lines for the addresses the node serves: its peer-to-peer ones, JSON-RPC's and
/// Flight SQL's and Prometheus's, then one warning naming every public service.
fn announce_serving(
    run: &cli::Run,
    network: &dyn sc_network::service::traits::NetworkService,
    rpc_addrs: &[SocketAddr],
    listening: Option<&str>,
    plan: &shukuzo_workers::budget::MemoryPlan,
    query_memory: Option<&(Started, shukuzo_workers::budget::Source)>,
    metrics: Option<&SocketAddr>,
) {
    for address in network.listen_addresses() {
        event::Serving::P2P { address: &format!("{address}") }.emit();
    }
    let rpc_addresses =
        rpc_addrs.iter().map(|address| format!("{address}")).collect::<Vec<_>>().join(",");
    if !rpc_addresses.is_empty() {
        event::Serving::Rpc { addresses: &rpc_addresses }.emit();
    }
    if let Some(addresses) = listening {
        event::Serving::FlightSql { addresses }.emit();
    }
    event::Serving::MemoryPlan(plan).emit();
    if let Some((started, source)) = query_memory {
        announce_query_memory(started, source);
    }
    if let Some(address) = metrics {
        event::Serving::Prometheus { addresses: &format!("{address}") }.emit();
    }
    let mut public = Vec::new();
    if run.rpc == cli::Interfaces::All {
        if !rpc_addresses.is_empty() {
            public.push(format!("JSON-RPC {rpc_addresses}"));
        }
        if let Some(address) = listening {
            public.push(format!("Flight SQL {address}"));
        }
    }
    if let Some(address) = metrics
        && run.prometheus == cli::Interfaces::All
    {
        public.push(format!("metrics {address}"));
    }
    if !public.is_empty() {
        event::Serving::Public { addresses: &public.join("  ") }.emit();
    }
}

fn announce_query_memory(started: &Started, source: &shukuzo_workers::budget::Source) {
    let source_text = format!("{source}");
    event::Serving::QueryMemory {
        budget: u64::try_from(started.budget).unwrap_or(u64::MAX),
        source: &source_text,
        image: u64::try_from(started.image).unwrap_or(u64::MAX),
        pool: u64::try_from(started.pool).unwrap_or(u64::MAX),
        workers: started.max_workers,
    }
    .emit();
}

/// Reserves the `name` sockets at `port` on `interfaces`, as sc-cli's `--rpc-external` binds
/// JSON-RPC (`rpc_params.rs:240-285,315-326`): IPv4, and IPv6 unless the host has no IPv6
/// interface. A busy port refuses startup only when explicitly requested.
fn bind(
    name: &str,
    flag: &str,
    interfaces: cli::Interfaces,
    port: u16,
) -> io::Result<Vec<std::net::TcpListener>> {
    let (ipv4, ipv6) = cli::address(interfaces);
    Ok([
        listener::bind(name, flag, &SocketAddr::from((ipv4, port)), Presence::Required)?,
        listener::bind(name, flag, &SocketAddr::from((ipv6, port)), Presence::Optional)?,
    ]
    .into_iter()
    .flatten()
    .collect())
}

/// The addresses `sockets` bound, comma-separated as sc-rpc-server logs its own.
fn addresses(sockets: &[std::net::TcpListener]) -> Result<String, CommandError> {
    let mut bound = Vec::new();
    for socket in sockets {
        bound.push(format!("{}", socket.local_addr()?));
    }
    Ok(bound.join(","))
}

/// Readers open an existing store, on Tokio's blocking pool, with the file range length it
/// recorded, and never create one; its admission precedes the typing that its chain inputs serve.
async fn open_existing(
    config: &Configuration,
    document: shukuzo_store::chain::input::Input,
    hasher: SeedableRandomState,
) -> Result<Arc<Store>, CommandError> {
    let path = service::store_directory(&config.data_path);
    let admission = Store::admit_directory(&path, service::CACHE_BYTES)?;
    let (chain, _) = service::chain(
        config,
        document,
        admission.chain().map(|_| service::executor_cache_directory(&config.data_path)).as_deref(),
        None,
        admission.chain(),
    )?;
    Ok(blocking::run(move || {
        let mut resources = service::resources(shukuzo_store::sync::issue, hasher);
        resources.budgets.head_trie = shukuzo_store::HeadTrie::Compact;
        admission.open_existing(chain, resources)
    })
    .await??)
}

/// The running node's Flight SQL server the query names.
async fn connect(query: &Query) -> Result<Channel, CommandError> {
    let endpoint = Channel::from_shared(String::from(query.uri.as_str()))?;
    let address = Box::from(query.uri.authority());
    if query.uri.scheme() == "https" {
        let connected = match endpoint.tls_config(ClientTlsConfig::new().with_native_roots()) {
            Ok(endpoint) => endpoint.connect().await,
            Err(error) => Err(error),
        };
        return connected.map_err(|source| CommandError::Secure { address, source });
    }
    let connected = endpoint.connect().await;
    // reason: the refusal names the address and what to do; the transport's cause adds nothing
    // the operator acts on.
    let Ok(channel) = connected else { return Err(CommandError::Connect { address }) };
    Ok(channel)
}

/// The statement's first batch, its schema and the stream of its other batches.
async fn open(
    channel: Channel,
    sql: &str,
    at: Option<&BlockId<Block>>,
) -> Result<(Option<RecordBatch>, SchemaRef, FlightRecordBatchStream), CommandError> {
    let mut client = FlightSqlServiceClient::new_from_inner(
        FlightServiceClient::new(channel).max_decoding_message_size(flight::MAX_RESULT_BYTES),
    );
    if let Some(at) = at {
        client.set_header(
            flight::AT,
            match at {
                BlockId::Number(number) => format!("{number}"),
                BlockId::Hash(hash) => format!("{hash:#x}"),
            },
        );
    }
    let info = client.execute(String::from(sql), None).await?;
    let [endpoint] = info.endpoint.as_slice() else {
        return Err(CommandError::Flight(FlightError::protocol(
            "expected one endpoint for the statement",
        )));
    };
    if !endpoint.location.is_empty() {
        return Err(CommandError::UnsupportedRedirect);
    }
    let Some(ticket) = &endpoint.ticket else { return Err(CommandError::MissingTicket) };
    let mut messages = client.do_get(ticket.clone()).await?;
    let first = messages.try_next().await?;
    let Some(schema) = messages.schema().cloned() else {
        return Err(CommandError::Flight(FlightError::protocol("expected the statement's schema")));
    };
    Ok((first, schema, messages))
}

/// Runs one statement to its end, or until `stop`, after which it writes nothing more.
async fn query_run<Stop: Future<Output = ()> + Send + Unpin + 'static>(
    query: &Query,
    channel: Channel,
    sql: &str,
    at: Option<&BlockId<Block>>,
    mut stop: Stop,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> Result<(), CommandError> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns the clock: a table's footer states the query's time"
    )]
    let started = Instant::now();
    let opening = Box::pin(open(channel, sql, at));
    let (first, schema, messages) = tokio::select! {
        biased;
        () = &mut stop => return Err(CommandError::Interrupted),
        opened = opening => opened?,
    };
    let (completed, cost) = oneshot::channel();
    let batches = futures::stream::try_unfold(
        (messages, completed, stop),
        async |(mut input, send, mut halt)| {
            let next = tokio::select! {
                biased;
                () = &mut halt => return Err(CommandError::Interrupted),
                next = input.try_next() => next?,
            };
            if let Some(batch) = next {
                return Ok(Some((batch, (input, send, halt))));
            }
            drop(send.send(flight::cost_line(input.trailers().as_ref())?));
            Ok(None)
        },
    )
    .map_err(|error| ArrowError::ExternalError(Box::new(error)));
    let batches = futures::executor::block_on_stream(Box::pin(batches));
    let batches = RecordBatchIterator::new(first.into_iter().map(Ok).chain(batches), schema);
    #[expect(
        clippy::disallowed_methods,
        reason = "`output::query` hands its writer to a render task that owns it, which a borrowed handle cannot be"
    )]
    let owned = io::stdout();
    let (written, rows) = output::query(query, Box::new(batches), Box::new(owned)).await?;
    let Some(status) = written.metadata().get(shukuzo_sql::status::STATUS) else {
        return Err(CommandError::Flight(FlightError::protocol("expected the statement's status")));
    };
    event::Ending::Query { status: status.as_str() }.emit();
    if query.format == Format::Table && query.output.is_none() {
        #[expect(
            clippy::disallowed_methods,
            reason = "the binary owns the clock: a table's footer states the query's time"
        )]
        let elapsed = started.elapsed();
        let millis = u64::try_from(elapsed.as_millis())
            .expect("a query time in milliseconds fits in 64 bits");
        stdout.write_all(output::footer(rows, millis).as_bytes())?;
    }
    let cost = cost.await.expect("the reader sends the cost before successful exhaustion");
    writeln!(stderr, "{cost}")?;
    Ok(())
}

/// Runs one statement or backslash command of the shell, and whether the shell quits.
async fn shell_statement(
    line: &str,
    at: &mut Option<BlockId<Block>>,
    query: &Query,
    channel: &Channel,
    prompt: Prompt<'_>,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> bool {
    if line.is_empty() {
        return false;
    }
    let sql = if line.starts_with('\\') {
        let command = match shell::Command::parse(line) {
            Ok(command) => command,
            Err(error) => {
                // reason: standard error is the last channel; a failed write has nowhere to be reported.
                match error {
                    shell::ParseError::Block(source) => writeln!(stderr, "{source}"),
                    shell::ParseError::Command => {
                        writeln!(stderr, "Expected one of {}", shell::COMMANDS)
                    }
                }
                .unwrap_or(());
                return false;
            }
        };
        match command {
            shell::Command::Quit => return true,
            shell::Command::Help => {
                if let Err(error) = writeln!(stdout, "{}", shell::COMMANDS) {
                    // reason: standard error is the last channel; a failed write has nowhere to be reported.
                    writeln!(stderr, "{error}").unwrap_or(());
                }
                return false;
            }
            shell::Command::At(block) => {
                *at = Some(block);
                return false;
            }
            shell::Command::Head => {
                *at = None;
                return false;
            }
            shell::Command::Tables(None) => String::from("SHOW TABLES"),
            shell::Command::Tables(Some(pattern)) => format!(
                "SELECT * FROM information_schema.tables \
                 WHERE concat(table_schema, '.', table_name) ILIKE '%{}%'",
                pattern.replace('\'', "''")
            ),
            shell::Command::Schema(name) => format!("DESCRIBE {name}"),
        }
    } else {
        String::from(line)
    };
    let ended = shell_query(query, channel, &sql, at.as_ref(), prompt, stdout, stderr).await;
    if let Err(error) = ended {
        // reason: standard error is the last channel; a failed write has nowhere to be reported.
        writeln!(stderr, "{}", shukuzo_core::error::report(&error)).unwrap_or(());
    }
    false
}

/// Runs a statement of the shell to its end, or until a SIGINT that is the shell's to take.
async fn shell_query(
    query: &Query,
    channel: &Channel,
    sql: &str,
    at: Option<&BlockId<Block>>,
    prompt: Prompt<'_>,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> Result<(), CommandError> {
    let (stop, stopped) = oneshot::channel::<()>();
    let stopped = stopped.map(drop);
    let mut running = Box::pin(query_run(query, channel.clone(), sql, at, stopped, stdout, stderr));
    let signal = tokio::select! {
        biased;
        signal = prompt.interrupted() => signal,
        ended = &mut running => return ended,
    };
    drop(stop);
    // reason: the statement is awaited, so nothing of it is written after the next prompt.
    // Bound: each pass drops one signal, until the statement ends.
    let ended = loop {
        tokio::select! {
            biased;
            Ok(()) = prompt.interrupted() => {}
            ended = &mut running => break ended,
        }
    };
    ended?;
    signal.map_err(CommandError::Io)
}

/// Whether the SQL shell shows a prompt on standard output.
#[derive(Clone, Copy)]
enum Prompt<'signals> {
    /// Non-interactive input writes no prompt.
    Hidden,
    /// Interactive terminal input prompts for each line, and SIGINT stops the running statement.
    Shown(&'signals stop::Signals),
}

impl Prompt<'_> {
    /// The next SIGINT that is the shell's to take.
    async fn interrupted(self) -> io::Result<()> {
        match self {
            Self::Hidden => futures::future::pending().await,
            Self::Shown(signals) => signals.interrupted().await,
        }
    }
}

/// The prompt of a query without SQL: each statement runs as a query of its own, as a table.
async fn shell_run(
    arguments: &Query,
    channel: Channel,
    prompt: Prompt<'_>,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> Result<(), CommandError> {
    let mut input = DefaultEditor::new()?;
    let mut at = None;
    let query =
        Query { uri: arguments.uri.clone(), sql: None, format: Format::Table, output: None };
    let mut pending = String::new();
    // Bound: read one line or interrupt until EOF, quit, error or an interrupt at an empty prompt.
    loop {
        let line_prompt = match prompt {
            Prompt::Hidden => "",
            Prompt::Shown(_) if pending.is_empty() => "shukuzo> ",
            Prompt::Shown(_) => "     ...> ",
        };
        let (returned, line) = blocking::run(move || {
            let line = input.readline(line_prompt);
            (input, line)
        })
        .await?;
        input = returned;
        let eof = match line {
            Ok(line) => {
                pending.push_str(&line);
                pending.push('\n');
                false
            }
            Err(ReadlineError::Eof) => true,
            Err(ReadlineError::Interrupted) if pending.is_empty() => return Ok(()),
            Err(ReadlineError::Interrupted) => {
                pending.clear();
                continue;
            }
            Err(error) => return Err(CommandError::from(error)),
        };
        let mut remainder = pending.as_str();
        // Bound: each pass consumes a statement or command, or stops to await more input.
        while !remainder.trim_ascii().is_empty() {
            let (text, rest) = match shell::statement(remainder) {
                shell::Statement::Ready { text, rest } => (text, rest),
                shell::Statement::Incomplete(None) if eof => (remainder, ""),
                shell::Statement::Incomplete(Some(error)) if eof => {
                    return Err(CommandError::from(error));
                }
                // reason: an unterminated literal or comment awaits the lines that close it.
                shell::Statement::Incomplete(_) => break,
                shell::Statement::Malformed(error) => {
                    // reason: standard error is the last channel; a failed write has nowhere to be reported.
                    writeln!(stderr, "{error}").unwrap_or(());
                    remainder = "";
                    break;
                }
            };
            remainder = rest;
            let text = text.trim_ascii();
            let _ = input.add_history_entry(text)?;
            let ended = Box::pin(shell_statement(
                text,
                &mut at,
                &query,
                &channel,
                prompt,
                &mut *stdout,
                &mut *stderr,
            ))
            .await;
            if ended {
                return Ok(());
            }
        }
        pending = String::from(remainder.trim_ascii_start());
        if eof {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::ffi::OsString;
    use std::fs;

    use redb::ReadableTable as _;
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
    use shukuzo_node::cli;
    use shukuzo_store::testing;
    use shukuzo_test_support::generated;

    const ANSWER: Duration = Duration::from_secs(30);

    pub(crate) fn parse(arguments: &[&str]) -> cli::Cli {
        let line = arguments.iter().map(OsString::from).collect::<Vec<_>>();
        cli::options::parse(&line).unwrap_or_else(|error| panic!("{arguments:?}: {error}"))
    }

    /// The service command and its configuration of `arguments`.
    fn service_of(arguments: &[&std::ffi::OsStr]) -> (cli::Run, sc_service::Configuration) {
        let mut line = vec![OsString::from("shukuzo")];
        line.extend(arguments.iter().map(|argument| argument.to_os_string()));
        let cli::Command::Run(run) = cli::options::parse(&line).unwrap().command else {
            panic!("the service command")
        };
        let document = run.chain.document(None).unwrap().client().unwrap();
        let config = cli::configuration(
            &run,
            cli::chain_spec(&document).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        (*run, config)
    }

    /// Starts the service of `run` over `config` with the chain `document`.
    async fn serve(
        config: sc_service::Configuration,
        run: &cli::Run,
        document: &[u8],
        opened: &mut Option<std::sync::Arc<shukuzo_store::Store>>,
        tasks: &mut Option<sc_service::TaskManager>,
        startup: &crate::Startup,
    ) -> Result<
        (
            sc_service::TaskManager,
            std::sync::Arc<shukuzo_store::Store>,
            shukuzo_node::service::consensus::Shutdown,
        ),
        crate::CommandError,
    > {
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mut task_manager, store, shutdown) = crate::serve(
            config,
            run,
            &cli::Log { directives: Vec::new(), colored: false },
            shukuzo_store::chain::input::Input::read(document).unwrap(),
            crate::Cleanup { opened, tasks },
            startup,
            stop_rx,
        )
        .await?;
        task_manager.keep_alive(crate::StopServing(stop_tx));
        Ok((task_manager, store, shutdown))
    }

    fn startup() -> crate::Startup {
        crate::Startup {
            cpus: core::num::NonZero::<usize>::MIN,
            started: shukuzo_node::service::Moment::now(),
            randomness: testing::RANDOMNESS,
            filter_seed: [7, 19],
            hasher_seed: 0,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_prepare_returns_before_the_store_closes() {
        let directory = tempfile::tempdir().unwrap();
        let chain = directory.path().join("chain.json");
        fs::write(&chain, generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
        let document = fs::read(&chain).unwrap();
        let (run, mut config) = service_of(&[
            "--chain".as_ref(),
            chain.as_os_str(),
            "--base-path".as_ref(),
            directory.path().as_os_str(),
            "--no-prometheus".as_ref(),
            "--listen-addr=/ip4/127.0.0.1/tcp/0".as_ref(),
            "--rpc-port=0".as_ref(),
            "--flight-port=0".as_ref(),
        ]);
        // reason: a keystore path the start can check is refused before the store opens; an Aura
        // key with a tagged id is enumerated by name and its phrase read only at the BABE copy.
        let keys = directory.path().join("keys");
        fs::create_dir(&keys).unwrap();
        fs::write(keys.join(format!("6175726100{}", "ab".repeat(32))), b"not a phrase").unwrap();
        config.keystore = sc_service::config::KeystoreConfig::Path { path: keys, password: None };
        let path = shukuzo_node::service::store_directory(&config.data_path);
        let (mut opened, mut tasks) = (None, None);
        let error = tokio::time::timeout(
            ANSWER,
            serve(config, &run, &document, &mut opened, &mut tasks, &startup()),
        )
        .await
        .expect("the actual failed preparation returns its store before teardown")
        .err()
        .expect("the undecodable key fails service preparation");
        assert!(shukuzo_core::error::report(&error).contains("line 1"), "{error:#}");
        assert!(tasks.is_none());
        let store =
            opened.expect("the failed preparation hands its opened store to error reporting");
        assert!(path.join("store.redb").is_file());
        let closed = store.closed();
        assert!(!closed.wait(Duration::ZERO));
        drop(store);
        assert!(closed.wait(ANSWER));
    }

    fn startup_service(
        chain: &std::path::Path,
        base: &std::path::Path,
        key: &std::path::Path,
    ) -> (cli::Run, sc_service::Configuration) {
        service_of(&[
            "--chain".as_ref(),
            chain.as_os_str(),
            "--base-path".as_ref(),
            base.as_os_str(),
            "--node-key-file".as_ref(),
            key.as_os_str(),
            "--no-prometheus".as_ref(),
            "--listen-addr=/ip4/127.0.0.1/tcp/0".as_ref(),
            "--rpc-port=0".as_ref(),
            "--flight-port=0".as_ref(),
        ])
    }

    fn create_test_store(
        config: &sc_service::Configuration,
        run: &cli::Run,
        document: &[u8],
    ) -> std::path::PathBuf {
        let (chain, _) = shukuzo_node::service::chain(
            config,
            shukuzo_store::chain::input::Input::read(document).unwrap(),
            None,
            None,
            None,
        )
        .unwrap();
        let path = shukuzo_node::service::store_directory(&config.data_path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let store = shukuzo_store::Store::open_requesting(
            &path,
            chain,
            cli::pruning::parse(run.pruning, cli::pruning::Existence::New),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::issue,
                budgets: shukuzo_store::Budgets {
                    cache_bytes: shukuzo_node::service::CACHE_BYTES,
                    ..shukuzo_store::Budgets::DEFAULT
                },
            },
            None,
            &testing::RANDOMNESS,
        )
        .unwrap();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(ANSWER));
        path
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn incompatible_store_refuses_service_start_before_creating_side_files() {
        let directory = tempfile::tempdir().unwrap();
        let chain_path = directory.path().join("chain.json");
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        fs::write(&chain_path, &document).unwrap();
        let external_key = directory.path().join("node-key");
        let (run, config) = startup_service(&chain_path, directory.path(), &external_key);
        let data = config.data_path.clone();
        let path = create_test_store(&config, &run, &document);
        let db = redb::Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let version = redb::TableDefinition::<(), u32>::new("version");
        let _ = write.open_table(version).unwrap().insert((), 255).unwrap();
        write.commit().unwrap();
        drop(db);
        let before = shukuzo_test_utils::directory::Image::of(&data);
        for key in [external_key, path.join("node-key")] {
            let (run, config) = startup_service(&chain_path, directory.path(), &key);
            assert!(!key.exists());
            assert!(!data.join("executor").exists());
            let (mut opened, mut tasks) = (None, None);
            let error = tokio::time::timeout(
                ANSWER,
                serve(config, &run, &document, &mut opened, &mut tasks, &startup()),
            )
            .await
            .unwrap()
            .err()
            .expect("the service must refuse the newer store");
            let diagnostic = shukuzo_core::error::report(&error);
            assert!(
                diagnostic
                    .contains("store version 255 is not one this binary opens, up to version "),
                "{diagnostic}"
            );
            assert!(opened.is_none() && tasks.is_none());
            before.assert_unchanged(&data);
            assert!(!key.exists());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_capable_commands_refuse_incompatible_consensus_before_changing_the_directory() {
        let work = tempfile::tempdir().unwrap();
        let chain_path = work.path().join("chain.json");
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        fs::write(&chain_path, &document).unwrap();
        for (version_key, record_key, artifact) in [
            (&b"grandpa_schema_version"[..], &b"grandpa_voters"[..], "GRANDPA aux record"),
            (&b"babe_epoch_changes_version"[..], &b"babe_epoch_changes"[..], "BABE aux record"),
        ] {
            for tag in [
                None,
                Some([0, 0, 0, 0]),
                Some([1, 0, 0, 0]),
                Some([2, 0, 0, 0]),
                Some([4, 0, 0, 0]),
            ] {
                let fixture = tempfile::tempdir_in(work.path()).unwrap();
                let key = fixture.path().join("network-key");
                let (run, config) = startup_service(&chain_path, fixture.path(), &key);
                let data = config.data_path.clone();
                let path = create_test_store(&config, &run, &document);
                change_consensus_tag(&path, version_key, record_key, tag);
                let before = shukuzo_test_utils::directory::Image::of(&data);
                let expected = match tag {
                    None => format!(
                        "{artifact} records no readable version, expected 3; keep it and sync into a new base path"
                    ),
                    Some([found @ 0..=2, 0, 0, 0]) => format!(
                        "{artifact} version {found} is not version 3, the one this binary opens; keep it and sync into a new base path"
                    ),
                    Some([4, 0, 0, 0]) => format!(
                        "{artifact} version 4 is not version 3, the one this binary opens; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
                    ),
                    Some(other) => panic!("unexpected fixture {other:?}"),
                };

                let (mut opened, mut tasks) = (None, None);
                let serve_error =
                    serve(config, &run, &document, &mut opened, &mut tasks, &startup())
                        .await
                        .err()
                        .expect("the service refuses the incompatible authority state");
                assert_eq!(shukuzo_core::error::report(&serve_error), expected);
                assert!(opened.is_none() && tasks.is_none());
                assert!(!key.exists());
                before.assert_unchanged(&data);
            }
        }
    }

    fn change_consensus_tag(
        store: &std::path::Path,
        version_key: &[u8],
        record_key: &[u8],
        tag: Option<[u8; 4]>,
    ) {
        let db = redb::Database::open(store.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let definition = redb::TableDefinition::<&[u8], &[u8]>::new("aux");
        {
            let mut aux = write.open_table(definition).unwrap();
            if aux.get(record_key).unwrap().is_none() {
                let _ = aux.insert(record_key, b"populated".as_slice()).unwrap();
            }
            match tag {
                Some(tag) => {
                    let _ = aux.insert(version_key, tag.as_slice()).unwrap();
                }
                None => {
                    let _ = aux.remove(version_key).unwrap();
                }
            }
        }
        write.commit().unwrap();
    }

    #[tokio::test]
    async fn command_error_does_not_repeat_its_source() {
        let handle = tokio::spawn(async {
            core::future::pending::<()>().await;
        });
        handle.abort();
        let join = handle.await.unwrap_err();
        let bad_uri = "http://[invalid".parse::<tonic::codegen::http::Uri>().unwrap_err();
        let errors = [
            crate::CommandError::Io(std::io::Error::other("broken pipe")),
            crate::CommandError::Join(join),
            crate::CommandError::InvalidUri(bad_uri),
            crate::CommandError::Write(arrow::error::ArrowError::ComputeError(String::from(
                "bad schema",
            ))),
            crate::CommandError::Flight(arrow_flight::error::FlightError::protocol(
                "expected the statement's status",
            )),
            crate::CommandError::Output(cli::output::OutputError::Create {
                directory: std::path::PathBuf::from("/x"),
                source: std::io::Error::other("denied"),
            }),
            crate::CommandError::Proof(cli::proof::ProofError::Open {
                path: std::path::PathBuf::from("/p"),
                source: std::io::Error::other("missing"),
            }),
            crate::CommandError::Store(Box::new(shukuzo_store::StoreError::Read(
                std::io::Error::other("disk"),
            ))),
            crate::CommandError::Listen(Box::new(std::io::Error::other("bind refused"))),
            crate::CommandError::Logging(cli::logging::LoggingError::InvalidDirective {
                directive: Box::from("shukuzo["),
                source: "shukuzo[".parse::<tracing_subscriber::filter::Directive>().unwrap_err(),
            }),
        ];
        for error in &errors {
            let mut current: &(dyn core::error::Error + 'static) = error;
            while let Some(next) = current.source() {
                let outer = format!("{current}");
                let inner = format!("{next}");
                assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
                current = next;
            }
        }
        assert_eq!(shukuzo_core::error::report(&errors[7]), "file read failed: disk");
    }

    #[test]
    fn serving_error_does_not_repeat_its_source() {
        let errors = [
            crate::ServingError::Io(std::io::Error::other("broken pipe")),
            crate::ServingError::Server(Box::new(std::io::Error::other("rpc failed"))),
            crate::ServingError::Boundary(shukuzo_node::boundary::BoundaryError::ReadOnly),
        ];
        for error in &errors {
            let mut current: &(dyn core::error::Error + 'static) = error;
            while let Some(next) = current.source() {
                let outer = format!("{current}");
                let inner = format!("{next}");
                assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
                current = next;
            }
        }
        assert_eq!(shukuzo_core::error::report(&errors[0]), "broken pipe");
    }

    #[test]
    fn flight_refusal_reports_its_message_without_tonic_wrapper() {
        let refusal = crate::CommandError::from(arrow_flight::error::FlightError::Tonic(Box::new(
            tonic::Status::invalid_argument("table 'missing' not found"),
        )));
        assert_eq!(shukuzo_core::error::report(&refusal), "table 'missing' not found");
        let mut status = tonic::Status::unknown("transport error");
        let _ = status.set_source(std::sync::Arc::new(std::io::Error::other("connection reset")));
        let transport =
            crate::CommandError::from(arrow_flight::error::FlightError::Tonic(Box::new(status)));
        assert_eq!(
            shukuzo_core::error::report(&transport),
            "the node closed the connection before the answer ended."
        );
        let stream = crate::CommandError::Write(arrow::error::ArrowError::ExternalError(Box::new(
            crate::CommandError::Flight(arrow_flight::error::FlightError::Tonic(Box::new(
                tonic::Status::invalid_argument("table 'missing' not found"),
            ))),
        )));
        assert_eq!(shukuzo_core::error::report(&stream), "table 'missing' not found");
    }

    fn test_serving_config(
        cors: Option<Vec<String>>,
    ) -> shukuzo_node::rpc::server::ServingConfiguration {
        let rpc_config = sc_service::config::RpcConfiguration {
            addr: None,
            methods: sc_rpc_server::RpcMethods::Safe,
            max_connections: 7,
            cors,
            max_request_size: 15,
            max_response_size: 20,
            id_provider: None,
            max_subs_per_conn: 1024,
            port: 9944,
            message_buffer_capacity: 64,
            batch_config: sc_service::config::RpcBatchRequestConfig::Unlimited,
            rate_limit: None,
            rate_limit_whitelisted_ips: Vec::new(),
            rate_limit_trust_proxy_headers: false,
        };
        shukuzo_node::rpc::server::ServingConfiguration {
            rpc: rpc_config,
            impl_name: String::from("shukuzo"),
            impl_version: String::from("0.1.0"),
            chain_id: String::from("dev"),
            chain_name: String::from("Development"),
            chain_type: sc_service::ChainType::Development,
            chain_properties: Vec::from(b"{}"),
            pruning: shukuzo_store::pruning::Pruning::default(),
            warp_sync_checkpoint_rpc: false,
            query_storage_rpc: false,
            service_methods: Vec::new(),
            offchain_runtime_slots: core::num::NonZeroU32::new(8).unwrap(),
            block_time: None,
            query_memory: 1 << 30,
            filter_seed: [7, 19],
            hasher_seed: 42,
            log_directives: Vec::new(),
            log_colored: false,
        }
    }

    struct ServingFixture {
        inherited: shukuzo_workers::serve::Inherited,
        fast_node: std::os::unix::net::UnixStream,
        control_node: std::os::unix::net::UnixStream,
        writer: shukuzo_workers::shared_page::SharedPageWriter,
    }

    fn nonblocking_listener() -> (std::net::TcpListener, core::net::SocketAddr) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        (listener, address)
    }

    fn unused_form_receiver() -> shukuzo_workers::serve::FormReceiver {
        std::sync::Arc::new(|_, _| unreachable!("test does not execute wasm forms"))
    }

    fn serving_child_fixture(
        config: &shukuzo_node::rpc::server::ServingConfiguration,
        rpc: Vec<std::net::TcpListener>,
        prometheus: Option<std::net::TcpListener>,
    ) -> ServingFixture {
        let (fast_node, fast_child) = std::os::unix::net::UnixStream::pair().unwrap();
        let (control_node, control_child) = std::os::unix::net::UnixStream::pair().unwrap();
        let writer = shukuzo_workers::shared_page::SharedPageWriter::try_new(
            &shukuzo_workers::shared_page::Snapshot::initial(
                &[0x11_u8; 32],
                shukuzo_workers::shared_page::IS_BABE,
            ),
        )
        .unwrap();
        let inherited = shukuzo_workers::serve::Inherited {
            rpc,
            flight: Vec::new(),
            prometheus,
            fast: vec![fast_child],
            control: vec![control_child],
            flight_sockets: Vec::new(),
            shared_page: Some(writer.open_readonly().unwrap()),
            payload: config.encode(),
        };
        ServingFixture { inherited, fast_node, control_node, writer }
    }

    #[test]
    fn serving_stacks_fit_a_quarter_of_query_memory() {
        let mut config = test_serving_config(None);
        for gib in [1, 4, 64] {
            config.query_memory = gib << 30;
            for cores in [1, 4, 16, 32, 64] {
                let cpus = core::num::NonZero::new(cores).unwrap();
                let limits = crate::pool_limits(config.query_memory, cpus);
                for flight in [0, limits.max_workers().unwrap()] {
                    let (budget, serving) = crate::serving_runtime_budget(cpus, flight, 1, &config);
                    let width = budget.lanes.fast.get();
                    let rpc = budget.lanes.control.get();
                    assert!(width + rpc + budget.blocking_threads + 3 <= serving.threads);
                    assert!(serving.stack_bytes() <= config.query_memory / 4);
                    if gib >= 4 || cores <= 16 {
                        assert_eq!(width, cores);
                    }
                }
            }
        }
        // Verify the 1 GiB / 64 core / 0 flight / 0 prometheus edge stays within 1/4 budget.
        config.query_memory = 1 << 30;
        let (_, edge) =
            crate::serving_runtime_budget(core::num::NonZero::new(64).unwrap(), 0, 0, &config);
        assert!(edge.stack_bytes() <= config.query_memory / 4);
    }

    fn assert_flight_cors(flight_address: core::net::SocketAddr, allowed: &str, blocked: &str) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async move {
            let endpoint =
                tonic::transport::Endpoint::from_shared(format!("http://{flight_address}"))
                    .unwrap();
            let mut channel = endpoint.connect().await.unwrap();
            for (origin, expected) in [(allowed, Some(allowed)), (blocked, None)] {
                let request = tonic::codegen::http::Request::builder()
                    .method(tonic::codegen::http::Method::OPTIONS)
                    .uri("/arrow.flight.protocol.FlightService/DoGet")
                    .header(tonic::codegen::http::header::ORIGIN, origin)
                    .header(tonic::codegen::http::header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .body(tonic::body::Body::empty())
                    .unwrap();
                core::future::poll_fn(|cx| tonic::codegen::Service::poll_ready(&mut channel, cx))
                    .await
                    .unwrap();
                let reply = tonic::codegen::Service::call(&mut channel, request).await.unwrap();
                assert_eq!(reply.status(), tonic::codegen::http::StatusCode::NO_CONTENT);
                assert_eq!(
                    reply
                        .headers()
                        .get(tonic::codegen::http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
                        .and_then(|value| value.to_str().ok()),
                    expected,
                    "origin {origin}: {:?}",
                    reply.headers()
                );
            }
        });
    }

    #[test]
    fn serving_child_stays_alive_serving_adopted_listeners_until_fatal() {
        let (rpc_listener, rpc_address) = nonblocking_listener();
        let (flight_listener, flight_address) = nonblocking_listener();
        let (prometheus_listener, prometheus_address) = nonblocking_listener();
        let (_flight_node, flight_child) = std::os::unix::net::UnixStream::pair().unwrap();
        let ServingFixture { mut inherited, fast_node, control_node, writer } =
            serving_child_fixture(
                &test_serving_config(Some(vec![String::from("http://allowed.example")])),
                vec![rpc_listener],
                Some(prometheus_listener),
            );
        inherited.flight = vec![flight_listener];
        inherited.flight_sockets = vec![flight_child];
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let outcome = crate::serve_inherited(inherited, unused_form_receiver(), || {
                ready_tx.send(()).unwrap();
                Ok(())
            });
            drop(done_tx.send(outcome));
        });
        ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Serving child must stay alive serving listeners instead of exiting in a hot loop.
        assert!(
            done_rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "serving child exited immediately after ready"
        );

        // Exercise the adopted JSON-RPC listener with an allowed Origin from the bootstrap payload
        // and verify real remote RPC methods (`eth_blockNumber`) answer directly from SharedPage.
        let mut rpc_client = std::net::TcpStream::connect(rpc_address).unwrap();
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}"#;
        let rpc_request = format!(
            "POST / HTTP/1.1\r\nHost: {rpc_address}\r\nOrigin: http://allowed.example\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        std::io::Write::write_all(&mut rpc_client, rpc_request.as_bytes()).unwrap();
        let mut rpc_reply = String::new();
        let _ = std::io::Read::read_to_string(&mut rpc_client, &mut rpc_reply).unwrap();
        assert!(
            rpc_reply.starts_with("HTTP/1.1 200 OK")
                && rpc_reply.contains("\"result\":\"0x0\"")
                && rpc_reply.contains("access-control-allow-origin: http://allowed.example"),
            "unexpected RPC response from serving child: {rpc_reply}"
        );

        // Verify a disallowed Origin receives no access-control-allow-origin header (proving
        // operator Cors::Listed policy reached S instead of opening Cors::Any).
        let mut blocked_client = std::net::TcpStream::connect(rpc_address).unwrap();
        let blocked_request = format!(
            "POST / HTTP/1.1\r\nHost: {rpc_address}\r\nOrigin: http://blocked.example\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        std::io::Write::write_all(&mut blocked_client, blocked_request.as_bytes()).unwrap();
        let mut blocked_reply = String::new();
        let _ = std::io::Read::read_to_string(&mut blocked_client, &mut blocked_reply).unwrap();
        assert!(
            blocked_reply.starts_with("HTTP/1.1 200 OK")
                && !blocked_reply.to_ascii_lowercase().contains("access-control-allow-origin"),
            "disallowed CORS origin must not receive access-control-allow-origin: {blocked_reply}"
        );
        assert_flight_cors(flight_address, "http://allowed.example", "http://blocked.example");

        // Answer one MetricsGather on the fast lane, then close fast_node to trigger fatal exit.
        let metrics_server = std::thread::spawn(move || {
            let socket = std::sync::Arc::new(fast_node);
            let mut frames =
                shukuzo_store::frame::Frames::new(std::sync::Arc::clone(&socket), |stream| stream);
            let mut charge = std::sync::Arc::new(
                shukuzo_core::memory::Budget::try_new(shukuzo_node::boundary::CALL_BYTES).unwrap(),
            )
            .charge(0)
            .unwrap();
            let request = shukuzo_node::boundary::read_request(&socket, &mut charge)
                .unwrap()
                .expect("expected MetricsGatherRequest");
            assert!(matches!(request, shukuzo_node::boundary::wire::Request::MetricsGather(_)));
            let node_text =
                b"# HELP node_height Height\n# TYPE node_height counter\nnode_height 9\n".to_vec();
            frames.reply::<_, shukuzo_node::boundary::wire::WireError>(Ok(&node_text)).unwrap();
            drop(frames);
            drop(socket);
        });

        let mut prometheus_client = std::net::TcpStream::connect(prometheus_address).unwrap();
        let metrics_request = format!(
            "GET /metrics HTTP/1.1\r\nHost: {prometheus_address}\r\nConnection: close\r\n\r\n"
        );
        std::io::Write::write_all(&mut prometheus_client, metrics_request.as_bytes()).unwrap();
        let mut prometheus_reply = String::new();
        let _ =
            std::io::Read::read_to_string(&mut prometheus_client, &mut prometheus_reply).unwrap();
        metrics_server.join().unwrap();
        assert!(
            prometheus_reply.starts_with("HTTP/1.1 200 OK")
                && prometheus_reply.contains("node_height 9"),
            "unexpected Prometheus response from serving child: {prometheus_reply}"
        );

        // Trigger a second scrape against the closed fast lane so on_fatal terminates S cleanly.
        let mut second = std::net::TcpStream::connect(prometheus_address).unwrap();
        std::io::Write::write_all(&mut second, metrics_request.as_bytes()).unwrap();
        let mut ignored = Vec::new();
        drop(std::io::Read::read_to_end(&mut second, &mut ignored));

        let outcome = done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        handle.join().unwrap();
        drop((control_node, writer));
        assert!(
            matches!(outcome, Err(crate::ServingError::BoundaryFatal)),
            "expected clean BoundaryFatal exit on closed boundary wire, got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn shared_page_chain_observes_commits_before_and_after_listener_registration() {
        let directory = tempfile::tempdir().unwrap();
        let (started, boundary, store) = start_test_node_with_reads(
            directory.path(),
            shukuzo_store::frame::ReadGate::new(core::num::NonZero::<usize>::MIN),
        );
        let genesis = store.chain().genesis().clone();
        let page = boundary.shared_page().reader().unwrap();
        assert_eq!(page.snapshot().best_number, 0);

        // Commit block 1 before the current-thread runtime polls the spawned `shared-page-chain`
        // task, so the commit precedes `watched_store.changed()` registration.
        let one_header = shukuzo_test_support::history::child(&genesis, genesis.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, one_header.parent_hash).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(one_header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            while page.snapshot().best_number != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("shared page publishes commit that occurred before listener registration");

        // Commit block 2 after the task is running and confirm the re-registered listener fires.
        let two_header = shukuzo_test_support::history::child(&one_header, genesis.state_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, two_header.parent_hash).unwrap();
        operation.update_storage(Vec::new(), Vec::new()).unwrap();
        operation
            .set_block_data(two_header, Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            while page.snapshot().best_number != 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("shared page publishes subsequent commit after re-registering listener");

        drop(boundary);
        drop(started);
    }

    #[test]
    fn serving_child_signals_ready_before_accepting_clients() {
        let (rpc_listener, rpc_address) = nonblocking_listener();
        let ServingFixture { inherited, fast_node, control_node, writer } =
            serving_child_fixture(&test_serving_config(None), vec![rpc_listener], None);
        let (in_ready_tx, in_ready_rx) = std::sync::mpsc::sync_channel(1);
        let (release_ready_tx, release_ready_rx) = std::sync::mpsc::sync_channel(1);
        let handle = std::thread::spawn(move || {
            crate::serve_inherited(inherited, unused_form_receiver(), || {
                in_ready_tx.send(()).unwrap();
                release_ready_rx.recv().unwrap();
                Ok(())
            })
        });

        in_ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let mut client = std::net::TcpStream::connect(rpc_address).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(150))).unwrap();
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}"#;
        let request = format!(
            "POST / HTTP/1.1\r\nHost: {rpc_address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        std::io::Write::write_all(&mut client, request.as_bytes()).unwrap();
        let mut probe = [0_u8; 16];
        let pre_ready = std::io::Read::read(&mut client, &mut probe);
        assert!(
            pre_ready.is_err(),
            "serving child must not accept or answer clients before READY is signaled"
        );

        release_ready_tx.send(()).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut reply = String::new();
        let _ = std::io::Read::read_to_string(&mut client, &mut reply).unwrap();
        assert!(
            reply.starts_with("HTTP/1.1 200 OK") && reply.contains("\"result\":\"0x0\""),
            "expected RPC response after READY: {reply}"
        );

        // Close boundary sockets and send one state request to trigger BoundaryFatal shutdown.
        drop((fast_node, control_node));
        let mut trigger = std::net::TcpStream::connect(rpc_address).unwrap();
        let state_body = r#"{"jsonrpc":"2.0","id":2,"method":"chain_getHeader","params":[]}"#;
        let state_request = format!(
            "POST / HTTP/1.1\r\nHost: {rpc_address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{state_body}",
            state_body.len()
        );
        std::io::Write::write_all(&mut trigger, state_request.as_bytes()).unwrap();
        let mut ignored = Vec::new();
        drop(std::io::Read::read_to_end(&mut trigger, &mut ignored));
        let outcome = handle.join().unwrap();
        drop(writer);
        assert!(
            matches!(outcome, Err(crate::ServingError::BoundaryFatal)),
            "expected BoundaryFatal on closed boundary sockets, got {outcome:?}"
        );
    }

    #[test]
    fn serving_child_activation_failure_never_signals_ready() {
        let (rpc_listener, _) = nonblocking_listener();
        let mut serving_config = test_serving_config(None);
        // Exceed the 512 MiB WebSocket input ceiling so RPC preparation fails inside prepare_rpc.
        serving_config.rpc.max_request_size = 600;
        let fixture = serving_child_fixture(&serving_config, vec![rpc_listener], None);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        let outcome =
            crate::serve_inherited(fixture.inherited, unused_form_receiver(), move || {
                ready_tx.send(()).unwrap();
                Ok(())
            });
        assert!(
            matches!(outcome, Err(crate::ServingError::Server(_))),
            "expected RPC preparation failure, got {outcome:?}"
        );
        assert!(
            ready_rx.try_recv().is_err(),
            "READY must never be signaled when RPC preparation fails"
        );
        drop((fixture.fast_node, fixture.control_node, fixture.writer));
    }

    fn start_test_node_with_reads(
        directory: &std::path::Path,
        reads: shukuzo_store::frame::ReadGate,
    ) -> (
        shukuzo_node::service::Started,
        shukuzo_node::service::Boundary,
        std::sync::Arc<shukuzo_store::Store>,
    ) {
        let chain_path = directory.join("chain.json");
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        fs::write(&chain_path, &document).unwrap();
        let (_run, mut config) = service_of(&[
            "--chain".as_ref(),
            chain_path.as_os_str(),
            "--base-path".as_ref(),
            directory.as_os_str(),
            "--no-prometheus".as_ref(),
            "--listen-addr=/ip4/127.0.0.1/tcp/0".as_ref(),
            "--rpc-port=0".as_ref(),
            "--flight-port=0".as_ref(),
        ]);
        config.network.sync_mode = sc_network::config::SyncMode::Full;
        let (chain, storage) = shukuzo_node::service::chain(
            &config,
            shukuzo_store::chain::input::Input::read(document.as_slice()).unwrap(),
            None,
            None,
            None,
        )
        .unwrap();
        let store = testing::open(
            &directory.join("store"),
            chain,
            None,
            shukuzo_store::sync::testing::observed,
        );
        let partial =
            shukuzo_node::service::new_partial(&config, std::sync::Arc::clone(&store), storage)
                .unwrap();
        let (started, boundary) = shukuzo_node::service::start(
            None,
            reads,
            config,
            partial,
            &shukuzo_node::service::Moment::now(),
            None,
        )
        .map_err(|failure| failure.error)
        .unwrap();
        (started, boundary, store)
    }

    #[tokio::test]
    async fn boundary_shares_unified_read_gate_with_caller() {
        let directory = tempfile::tempdir().unwrap();
        let shared_gate = shukuzo_store::frame::ReadGate::new(core::num::NonZero::<usize>::MIN);
        let (started, boundary, store) =
            start_test_node_with_reads(directory.path(), shared_gate.clone());
        let genesis_hash = store.chain().genesis().hash();
        let (fast_node, fast_child) = std::os::unix::net::UnixStream::pair().unwrap();
        let (control_node, control_child) = std::os::unix::net::UnixStream::pair().unwrap();
        let server = boundary.serve_lanes(vec![fast_node], vec![control_node], Vec::new()).unwrap();
        let on_fatal: shukuzo_node::boundary::OnFatal = std::sync::Arc::new(|_| {});
        let pool = shukuzo_node::boundary::BoundaryPool::try_new(
            vec![fast_child],
            vec![control_child],
            on_fatal,
        )
        .unwrap();
        let client = shukuzo_node::boundary::BoundaryClient::new(std::sync::Arc::new(pool));
        let pass = shukuzo_store::frame::Pass::default();
        pass.begin(&shared_gate);
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        let reader = std::thread::spawn(move || {
            let reply = client
                .call(shukuzo_node::boundary::wire::HaveStateRequest { block: genesis_hash })
                .unwrap();
            reply_tx.send(reply).unwrap();
        });
        assert!(
            reply_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "boundary read must block while the shared ReadGate's sole permit is held"
        );
        pass.end();
        let have_state = reply_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("boundary read must complete once shared ReadGate permit is released");
        assert!(matches!(
            have_state,
            shukuzo_node::boundary::wire::StateAvailability::Available(_)
        ));
        reader.join().unwrap();
        server.join().await;
        drop(boundary);
        drop(started);
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test runs itself in an isolated child process to verify global logger setup"
    )]
    fn logging_init_tolerates_preinstalled_log_logger_and_raise_fd_limit_runs_independently() {
        let key = "SHUKUZO_TEST_PREINSTALLED_LOGGER";
        if std::env::var_os(key).is_some() {
            tracing_log::LogTracer::init().unwrap();
            let config = cli::Log { directives: Vec::new(), colored: false };
            cli::logging::init(&config, None, Some(std::ffi::OsStr::new("1"))).unwrap();
            assert!(
                tracing::dispatcher::has_been_set(),
                "tracing global subscriber must still install when LogTracer already exists"
            );
            cli::logging::raise_fd_limit();
            tracing::error!(target: "shukuzo", "subscriber_active_after_log_tracer_collision");
            return;
        }
        let thread = std::thread::current();
        let name = thread.name().unwrap();
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        let _ = command
            .args(["--exact", name, "--nocapture", "--test-threads", "1"])
            .env(key, "1")
            .stdin(std::process::Stdio::null());
        let output = command
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .output()
            .unwrap();
        let stderr = core::str::from_utf8(&output.stderr).unwrap();
        assert!(output.status.success(), "child failed ({}): {stderr}", output.status);
        assert!(
            stderr.contains("subscriber_active_after_log_tracer_collision"),
            "expected tracing event after preinstalled LogTracer: {stderr}"
        );
    }
}
