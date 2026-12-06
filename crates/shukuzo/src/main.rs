//! The `shukuzo` command: runs a node, imports an SDK archive, and queries, proves and checks what
//! a node keeps.

#![forbid(unsafe_code)]

mod allocator;

use arrow::array::{RecordBatchIterator, RecordBatchReader};
use arrow::error::ArrowError;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::client::FlightSqlServiceClient;
use core::net::SocketAddr;
use core::num::NonZeroUsize;
use core::time::Duration;
use core::{error, fmt};
use either::Either;
use futures::StreamExt as _;
use rustyline::DefaultEditor;
use rustyline::error::ReadlineError;
use sc_client_api::{ExecutorProvider as _, HeaderBackend as _};
use sc_service::{Configuration, RpcHandlers, TaskManager};
use shukuzo_core::block::Block;
use shukuzo_node::archive::{Db, ReadError, Source};
use shukuzo_node::cli::logging::{LoggingError, event};
use shukuzo_node::cli::output::OutputError;
use shukuzo_node::cli::proof::ProofError;
use shukuzo_node::cli::pruning::Existence;
use shukuzo_node::cli::query::{self, Query};
use shukuzo_node::cli::status::StatusError;
use shukuzo_node::cli::stop::INTERRUPTED;
use shukuzo_node::cli::{Command, ConfigurationError, Format, Interfaces, shell, stop};
use shukuzo_node::import::ImportError;
use shukuzo_node::listener::Presence;
use shukuzo_node::service::OpenError;
use shukuzo_node::{blocking, cli, listener, service};
use shukuzo_sql::flight::{MAX_TICKETS, Server};
use shukuzo_sql::session::Head;
use shukuzo_sql::sqlparser::tokenizer::TokenizerError;
use shukuzo_sql::{DataFusionError, ParamValues};
use shukuzo_store::{Randomness, SeedableRandomState, Store, StoreError};
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use std::borrow::Cow;
use std::ffi::{OsStr, OsString};
use std::io::{self, Stderr, Stdout, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;
use substrate_prometheus_endpoint::PrometheusError;
use tokio::net::TcpListener;
use tokio::task::JoinError;
use tonic::codegen::http::uri::InvalidUri;
use tonic::transport::Channel;

/// Bytes drawn once when invoking a command that can create a store.
const ENTROPY_BYTES: usize = 32;

/// The `DataFusion` pool of one query, local or served, and the largest Flight message a client
/// decodes.
const QUERY_BYTES: usize = 64 << 20;
/// The pools of the queries the Flight server holds at once, each of `QUERY_BYTES`; a query
/// beyond them is refused.
const FLIGHT_BYTES: usize = 1 << 30;
/// Prepared statements share this declared connection allowance.
const PREPARED_BYTES: usize = FLIGHT_BYTES / shukuzo_sql::flight::MAX_CONNECTIONS;
// reason: an unused ticket holds its planned query's pool, so the process's tickets alone never
// take a session permit they could not hold.
const _: () = assert!(MAX_TICKETS <= FLIGHT_BYTES / QUERY_BYTES);
const IMPORT_PROGRESS: Duration = Duration::from_secs(60);
const CONNECTION_AGE: Duration = Duration::from_secs(3600);
type Connection = Either<Head, Channel>;

/// Reasons a command fails.
#[derive(Debug)]
enum CommandError {
    /// The SDK archive refused to open or read.
    Archive(ReadError),
    /// The store's close failed after the import ended.
    Closed(Arc<dyn error::Error + Send + Sync>),
    /// The chain or the node's configuration was not made.
    Configuration(ConfigurationError),
    /// The Flight SQL server was not reached.
    Connect(tonic::transport::Error),
    /// The shell's line editor failed.
    Edit(ReadlineError),
    /// The query was not planned or run.
    Execute(Box<DataFusionError>),
    /// The Flight SQL server refused the query or a result.
    Flight(FlightError),
    /// The import stopped.
    Import(ImportError),
    /// The Flight SQL URI does not parse.
    InvalidUri(InvalidUri),
    /// The operating system refused an operation.
    Io(io::Error),
    /// A blocking task did not complete.
    Join(JoinError),
    /// The node's JSON-RPC listeners were not bound.
    Listen(Box<dyn error::Error + Send + Sync>),
    /// The event stream was not installed or not narrowed.
    Logging(LoggingError),
    /// A statement of the shell does not tokenize.
    MalformedStatement(TokenizerError),
    /// The Flight SQL result schema does not decode.
    MalformedSchema(ArrowError),
    /// The Flight SQL result status is not UTF-8.
    MalformedStatus(core::str::Utf8Error),
    /// The store has no committed head to read at.
    MissingHead,
    /// The import committed no head.
    MissingImportedHead,
    /// A new import has no explicit state retention choice.
    MissingImportPruning,
    /// A Flight endpoint carries no ticket.
    MissingTicket,
    /// The service's store or its peer key was not opened.
    Open(OpenError),
    /// The output was not written.
    Output(OutputError),
    /// The proof was not written or not verified.
    Proof(ProofError),
    /// The Flight SQL metrics were not registered.
    Register(PrometheusError),
    /// Flight SQL serving failed.
    ServeFlight(tonic::transport::Error),
    /// The SDK service was not built or started.
    Service(Box<sc_service::Error>),
    /// Flight SQL serving returned, which it does only when it fails.
    ServingClosed,
    /// The running node's status was not read.
    Status(StatusError),
    /// The store refused an operation.
    Store(Box<StoreError>),
    /// A query found its store held by another process, a running node to connect to.
    StoreHeld,
    /// A Flight endpoint redirects to another location.
    UnsupportedRedirect,
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Archive(source) => fmt::Display::fmt(source, f),
            Self::Closed(source) => fmt::Display::fmt(source, f),
            Self::Configuration(source) => fmt::Display::fmt(source, f),
            Self::Connect(source) => fmt::Display::fmt(source, f),
            Self::Edit(source) => fmt::Display::fmt(source, f),
            Self::Execute(source) => fmt::Display::fmt(source, f),
            Self::Flight(source) => fmt::Display::fmt(source, f),
            Self::Import(source) => fmt::Display::fmt(source, f),
            Self::InvalidUri(source) => fmt::Display::fmt(source, f),
            Self::Io(source) => fmt::Display::fmt(source, f),
            Self::Join(source) => fmt::Display::fmt(source, f),
            Self::Listen(source) => fmt::Display::fmt(source, f),
            Self::Logging(source) => fmt::Display::fmt(source, f),
            Self::MalformedStatement(source) => fmt::Display::fmt(source, f),
            Self::MalformedSchema(source) => fmt::Display::fmt(source, f),
            Self::MalformedStatus(source) => fmt::Display::fmt(source, f),
            Self::MissingHead => f.write_str("store has no committed head"),
            Self::MissingImportedHead => f.write_str("import produced no committed head"),
            Self::MissingImportPruning => f.write_str(
                "new import requires --state-pruning archive-canonical or a positive number",
            ),
            Self::MissingTicket => f.write_str("Flight endpoint has no ticket"),
            Self::Open(source) => fmt::Display::fmt(source, f),
            Self::Output(source) => fmt::Display::fmt(source, f),
            Self::Proof(source) => fmt::Display::fmt(source, f),
            Self::Register(source) => fmt::Display::fmt(source, f),
            Self::ServeFlight(_) => f.write_str("Flight SQL serving"),
            Self::Service(source) => fmt::Display::fmt(source, f),
            Self::ServingClosed => f.write_str("Flight SQL serving ended"),
            Self::Status(source) => fmt::Display::fmt(source, f),
            Self::Store(source) => fmt::Display::fmt(source, f),
            Self::StoreHeld => f.write_str(
                "another Shukuzo process has this store open; to query it, omit -d and --chain, or name its Flight SQL URI with --connect",
            ),
            Self::UnsupportedRedirect => f.write_str("Flight endpoint redirects are not supported"),
        }
    }
}

impl error::Error for CommandError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Archive(source) => Some(source),
            Self::Closed(source) => source.source(),
            Self::Configuration(source) => source.source(),
            Self::Connect(source) | Self::ServeFlight(source) => Some(source),
            Self::Edit(source) => Some(source),
            Self::Execute(source) => Some(&**source),
            Self::Flight(source) => Some(source),
            Self::Import(source) => Some(source),
            Self::InvalidUri(source) => Some(source),
            Self::Io(source) => Some(source),
            Self::Join(source) => Some(source),
            Self::Listen(source) => Some(&**source),
            Self::Logging(source) => Some(source),
            Self::MalformedStatement(source) => Some(source),
            Self::MalformedSchema(source) => Some(source),
            Self::MalformedStatus(source) => Some(source),
            Self::Open(source) => source.source(),
            Self::Output(source) => Some(source),
            Self::Proof(source) => Some(source),
            Self::Register(source) => Some(source),
            Self::Service(source) => Some(&**source),
            Self::Status(source) => Some(source),
            Self::Store(source) => Some(&**source),
            Self::MissingHead
            | Self::MissingImportedHead
            | Self::MissingImportPruning
            | Self::MissingTicket
            | Self::ServingClosed
            | Self::StoreHeld
            | Self::UnsupportedRedirect => None,
        }
    }
}

impl From<ReadError> for CommandError {
    fn from(source: ReadError) -> Self {
        Self::Archive(source)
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

impl From<DataFusionError> for CommandError {
    fn from(source: DataFusionError) -> Self {
        Self::Execute(Box::new(source))
    }
}

impl From<ArrowError> for CommandError {
    fn from(source: ArrowError) -> Self {
        Self::MalformedSchema(source)
    }
}

impl From<FlightError> for CommandError {
    fn from(source: FlightError) -> Self {
        Self::Flight(source)
    }
}

impl From<ImportError> for CommandError {
    fn from(source: ImportError) -> Self {
        Self::Import(source)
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

impl From<core::str::Utf8Error> for CommandError {
    fn from(source: core::str::Utf8Error) -> Self {
        Self::MalformedStatus(source)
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

impl From<PrometheusError> for CommandError {
    fn from(source: PrometheusError) -> Self {
        Self::Register(source)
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

fn main() -> ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns the clock: the node's uptime and a query's time are read from it"
    )]
    let clock = Instant::now;
    let started = clock();
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the arguments and opens the standard streams once and passes them down"
    )]
    let (arguments, mut stdout, mut stderr) =
        (std::env::args_os().collect::<Vec<_>>(), io::stdout(), io::stderr());
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the logging environment once and passes it down"
    )]
    let (rust_log, no_color, journal_stream) = (
        std::env::var_os("RUST_LOG"),
        std::env::var_os("NO_COLOR"),
        std::env::var_os("JOURNAL_STREAM"),
    );
    let report = match run(
        started,
        clock,
        &arguments,
        &Environment {
            rust_log: rust_log.as_deref(),
            no_color: no_color.as_deref(),
            journal_stream: journal_stream.as_deref(),
        },
        &mut stdout,
        &mut stderr,
        || sc_network::config::ed25519::SecretKey::generate().to_bytes(),
    ) {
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

/// The clock and values drawn for one service start.
#[derive(Clone, Copy)]
struct Startup {
    randomness: Randomness,
    rpc_clock: fn() -> Instant,
    filter_seed: [u64; 2],
    hasher: SeedableRandomState,
}

impl Startup {
    fn new(rpc_clock: fn() -> Instant, entropy: &[u8; ENTROPY_BYTES]) -> Self {
        let first = entropy.first_chunk::<8>().expect("32 bytes contain a first word");
        let last = entropy.last_chunk::<8>().expect("32 bytes contain a last word");
        Self {
            randomness: store_randomness(entropy),
            rpc_clock,
            filter_seed: [u64::from_le_bytes(*first), u64::from_le_bytes(*last)],
            hasher: hasher(entropy),
        }
    }
}

/// The map seed uses a word outside those used by the filter identifiers.
fn hasher(entropy: &[u8; ENTROPY_BYTES]) -> SeedableRandomState {
    let [_, word, ..] = entropy.as_chunks::<8>().0 else {
        unreachable!("32 bytes include a second word");
    };
    SeedableRandomState::with_seed(u64::from_le_bytes(*word), foldhash::SharedSeed::global_fixed())
}

/// The persisted identity is a hash of the draw, so it does not expose the filter or map seed.
fn store_randomness(entropy: &[u8; ENTROPY_BYTES]) -> Randomness {
    Randomness { identity: BlakeTwo256::hash(entropy).0 }
}

/// The environment variables that configure logging, read once by `main`.
#[derive(Clone, Copy)]
struct Environment<'value> {
    /// `RUST_LOG`, the directives added to the log filter.
    rust_log: Option<&'value OsStr>,
    /// `NO_COLOR`, which turns colour off on a terminal when set and not empty.
    no_color: Option<&'value OsStr>,
    /// `JOURNAL_STREAM`, which systemd sets when the output goes to the journal.
    journal_stream: Option<&'value OsStr>,
}

/// Runs the command line: the service command and `import` on the process's runtime, which stop
/// them at SIGINT or SIGTERM as Substrate's node stops, and the output commands, where a stop
/// signal ends the command with the shell's interrupted status, because its output is incomplete.
/// A command line the node does not take prints its usage error and exits with `cli::USAGE`
/// before the logger is installed; everything after it is an event.
fn run(
    started: Instant,
    rpc_clock: fn() -> Instant,
    arguments: &[OsString],
    environment: &Environment<'_>,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
    draw_entropy: impl FnOnce() -> [u8; ENTROPY_BYTES],
) -> Result<ExitCode, CommandError> {
    let Environment { rust_log, no_color, journal_stream } = *environment;
    let cli = match command_line(arguments, stdout, stderr)? {
        Ok(cli) => cli,
        Err(status) => return Ok(status),
    };
    let filter = cli::logging::init(
        &cli.log.directives,
        cli.log.format,
        rust_log,
        no_color,
        journal_stream,
    )?;
    if !cli.decided.is_empty() {
        let named: Vec<String> = cli.decided.iter().map(|name| format!("--{name}")).collect();
        event::Opening::Decided { options: &named.join(", ") }.emit();
    }
    service::global_pool()?;
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the process's parallelism once and passes it down"
    )]
    let parallelism = std::thread::available_parallelism()?;
    Ok(match &cli.command {
        Command::Run(run) => {
            if run.pruning.archive() {
                event::Opening::Archive.emit();
            }
            service(run, started, &filter, &Startup::new(rpc_clock, &draw_entropy()), parallelism)?
        }
        Command::Import(command) => {
            if command.pruning.archive() {
                event::Opening::Archive.emit();
            }
            let entropy = draw_entropy();
            import(command, parallelism, &store_randomness(&entropy), hasher(&entropy))?
        }
        Command::Query(query) => output(async |handle| {
            let mut connection = connect(&query.source, parallelism, handle, draw_entropy).await?;
            match &query.sql {
                Some(sql) => Box::pin(query_run(query, sql, &mut connection, None, stdout)).await,
                None => Box::pin(shell_run(query, connection, stdout, stderr)).await,
            }
        })?,
        Command::Prove(prove) => output(async |handle| {
            let (config, document) = located(&prove.location, parallelism, handle)?;
            let store = open_existing(&config, &document, hasher(&draw_entropy())).await?;
            Ok(prove.run(store, shukuzo_store::proof::VERIFY_BYTES).await?)
        })?,
        Command::Verify(verify) => output(async |handle| {
            let location = cli::Location { chain: verify.chain.clone(), base: None };
            let (config, document) = located(&location, parallelism, handle)?;
            let (chain, _) = service::chain(&config, &document, None, None)?;
            Ok(verify.run(&chain, stdout)?)
        })?,
        Command::CheckStore(location) => {
            output(async |handle| check_store(location, parallelism, handle, stdout).await)?
        }
        Command::Status(status) => output(async |_| {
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

/// `check-store` over the stopped store at `location`: its integrity line, and the exit status
/// that says whether redb repaired it.
async fn check_store(
    location: &cli::Location,
    parallelism: NonZeroUsize,
    handle: tokio::runtime::Handle,
    stdout: &mut Stdout,
) -> Result<ExitCode, CommandError> {
    let (config, _) = located(location, parallelism, handle)?;
    let path = service::store_directory(&config.data_path);
    let intact = blocking::run(move || {
        Store::check(&path, service::CACHE_BYTES, shukuzo_store::sync::issue)
    })
    .await??;
    let integrity = if intact { cli::Integrity::Passed } else { cli::Integrity::Repaired };
    let (word, status) = integrity.report();
    writeln!(stdout, "Store integrity: {word}")?;
    Ok(status)
}

/// The configuration of a command over the stopped store at `location`, and its chain's raw spec.
fn located(
    location: &cli::Location,
    parallelism: NonZeroUsize,
    handle: tokio::runtime::Handle,
) -> Result<(Configuration, Cow<'static, [u8]>), CommandError> {
    let run = location.run();
    let document = run.chain.document()?;
    let config = cli::configuration(&run, cli::chain_spec(&document)?, parallelism, handle)?;
    Ok((config, document))
}

/// The import command on the process's runtime, which a stop signal ends as it ends the service
/// command.
fn import(
    command: &cli::Import,
    parallelism: NonZeroUsize,
    randomness: &Randomness,
    hasher: SeedableRandomState,
) -> Result<ExitCode, CommandError> {
    let runtime = cli::runtime()?;
    let signals = runtime.block_on(async { stop::Signals::capture() })?;
    let (config, document) = located(&command.location, parallelism, runtime.handle().clone())?;
    let (mut secondary, mut closed) = (None, None);
    let imported = runtime.block_on(async {
        let importing = import_run(
            &config,
            &document,
            command,
            &mut secondary,
            &mut closed,
            randomness,
            hasher,
        );
        tokio::select! {
            biased;
            signal = signals.next() => signal.map(drop).map_err(CommandError::from),
            imported = importing => imported,
        }
    });
    // reason: the runtime joins the import's blocking work, which reads the archive through its
    // secondary directory, so both drop after it.
    drop(runtime);
    drop(secondary);
    // reason: a close failing after a stop cancelled the import is the store's own end,
    // which no task returns.
    match closed.as_ref().and_then(shukuzo_store::Closed::end) {
        Some(shukuzo_store::End::Failed(error)) if imported.is_ok() => {
            Err(CommandError::Closed(error))
        }
        _ => imported.map(|()| ExitCode::SUCCESS),
    }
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
    started: Instant,
    filter: &cli::logging::Filter,
    startup: &Startup,
    parallelism: NonZeroUsize,
) -> Result<ExitCode, CommandError> {
    // reason: a stop hands the runtime to `stop::teardown`; task owners declared below drop
    // before the temporary base path is removed.
    let runtime = cli::runtime()?;
    let signals = runtime.block_on(async { stop::Signals::capture() })?;
    let document = run.chain.document()?;
    let spec = cli::chain_spec(&document)?;
    let config = cli::configuration(run, spec, parallelism, runtime.handle().clone())?;
    let (mut opened, mut tasks) = (None, None);
    let mut start =
        Box::pin(serve(config, run, &document, parallelism, &mut opened, &mut tasks, startup));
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
            drop(start);
            let closed = opened.as_ref().map(|store| store.closed());
            return Ok(stop::failed(
                runtime,
                Arc::from(Box::<dyn error::Error + Send + Sync>::from(error)),
                filter,
                tasks,
                stop::Held { closed, store: opened },
                &signals,
                deadline(),
            )?);
        }
        Err(signal) => {
            let cause = signal?;
            stopping(cause, filter)?;
            drop(start);
            // reason: the started tasks are in `tasks`, so the stop precedes their cancellation.
            if let Some(store) = &opened {
                let _ = store.end(shukuzo_store::End::Stopping(cause));
            }
            drop(opened);
            let status = stop::status(stop::Wait::Completed, &signals)?;
            stopped(None, started, &[]);
            runtime.shutdown_background();
            return Ok(status);
        }
    };
    drop(start);
    match runtime.block_on(stop::until(&mut task_manager, &store, &signals)) {
        stop::Ended::Signal(signal) => stopping(signal, filter)?,
        stop::Ended::Crossed { set, block } => {
            event::Ending::Crossed { set, block }.emit();
            cli::logging::stopping(filter)?;
        }
        stop::Ended::Failed(error) => {
            drop(shutdown);
            return Ok(stop::failed(
                runtime,
                error,
                filter,
                Some(task_manager),
                stop::Held { closed: Some(store.closed()), store: Some(store) },
                &signals,
                deadline(),
            )?);
        }
    }
    let stopped_at = stop::stop(runtime, &signals, shutdown(task_manager), store, deadline())?;
    stopped(stopped_at.head, started, &stopped_at.running);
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

/// The first stop signal's line, then the filter of a stop.
fn stopping(
    cause: shukuzo_store::Cause,
    filter: &cli::logging::Filter,
) -> Result<(), CommandError> {
    event::Ending::Stopping { signal: cause.name() }.emit();
    Ok(cli::logging::stopping(filter)?)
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
fn output<T: std::process::Termination>(
    operation: impl AsyncFnOnce(tokio::runtime::Handle) -> Result<T, CommandError>,
) -> Result<ExitCode, CommandError> {
    let runtime = cli::runtime()?;
    let signals = runtime.block_on(async { stop::Signals::capture() })?;
    let operation = operation(runtime.handle().clone());
    let ended = runtime.block_on(async {
        tokio::select! {
            biased;
            signal = signals.next() => Err(signal),
            result = operation => Ok(result),
        }
    });
    match ended {
        Ok(result) => result.map(std::process::Termination::report),
        Err(signal) => {
            let _ = signal?;
            // reason: dropping the runtime would wait for the interrupted command's blocking store
            // work, and the store recovers an abandoned operation as it recovers a killed process.
            runtime.shutdown_background();
            Ok(ExitCode::from(INTERRUPTED))
        }
    }
}

/// The Flight SQL server over `store`, which calls runtime APIs through the client's executor and
/// reports to the node's metrics registry when it has one.
fn flight_server(
    config: &Configuration,
    store: &Arc<Store>,
    partial: &service::Service,
) -> Result<Server, CommandError> {
    let metrics =
        config.prometheus_registry().map(shukuzo_sql::flight::Metrics::register).transpose()?;
    let head = Head::new(Arc::clone(store))
        .with_executor(Arc::new(partial.parts.client.executor().clone()))
        .with_planning_worker(service::planning_worker()?);
    Ok(Server::new(Arc::new(head), QUERY_BYTES, FLIGHT_BYTES / QUERY_BYTES, metrics)
        .with_serving(Arc::clone(&partial.parts.serving), service::TARGET))
}

/// What the start's blocking work hands back once the store is open and the client assembled.
struct Opened {
    config: Configuration,
    partial: service::Service,
    directory: PathBuf,
    new: bool,
    bytes: Option<u64>,
}

/// The service command: Subtensor's service over the store (`service::open`, `new_partial` and
/// `start`), serving finalized SQL and Flight SQL from the same store, and the store it serves.
/// Served SQL calls runtime APIs through the client's executor. Each server is an essential task,
/// so its end stops the node. The store opens on Tokio's blocking pool, so a stop signal ends the
/// command while its integrity check runs. Its start lines name the release and
/// chain, the genesis block only where the store is created from it, the store it opened, how it
/// syncs and each address it serves. History executes on at most `slots` at once, as many as the
/// free disk holds seeds for.
async fn serve(
    mut config: Configuration,
    run: &cli::Run,
    document: &[u8],
    slots: NonZeroUsize,
    opened: &mut Option<Arc<Store>>,
    tasks: &mut Option<TaskManager>,
    startup: &Startup,
) -> Result<(TaskManager, Arc<Store>, service::Shutdown), CommandError> {
    event::Opening::Shukuzo { version: cli::version(), chain: config.chain_spec.name() }.emit();
    // reason: an address in use fails before the long open; peers connecting during it wait in
    // the backlog.
    let flight = listen("Flight SQL", run.rpc, run.ports.flight)?;
    let listeners = service::listen(&config, startup.rpc_clock, startup.filter_seed)
        .map_err(CommandError::Listen)?;
    let retention = run.pruning;
    let document = Vec::from(document);
    let show_data = tracing::event_enabled!(target: "shukuzo::store", tracing::Level::INFO, message, path, bytes, best, finalized, __operator);
    let store_randomness = startup.randomness;
    let hasher = startup.hasher;
    let (store, prepared) = blocking::run(move || -> Result<_, CommandError> {
        service::data_path(config.base_path.path(), &config.data_path)?;
        let directory = service::store_directory(&config.data_path);
        let admission = Store::admit_to_create(&directory, service::CACHE_BYTES)?;
        let existence = if admission.exists() { Existence::Existing } else { Existence::New };
        let new = matches!(existence, Existence::New);
        let pruning = cli::pruning::parse(retention, existence);
        // reason: typing the chain fills the executor cache, so a key or a pruning mode the open
        // would refuse is checked before it.
        admission.check_pruning(pruning)?;
        let _ = service::existing_node_key(&config.network.node_key)?;
        // reason: an absent store directory has no lock until open creates it and admits it again.
        let cache = config.data_path.join("executor");
        let cache_path = if new { None } else { Some(cache.as_path()) };
        let (chain, genesis) = service::chain(&config, &document, cache_path, None)?;
        event::Opening::Genesis { hash: &format!("{:#x}", chain.genesis().hash()) }.emit();
        let (store, key) = service::open_admitted(
            &config,
            admission,
            chain,
            pruning,
            service::resources(service::pools()?, hasher),
            &store_randomness,
        )?;
        let prepared = (|| -> Result<_, CommandError> {
            service::identify(&mut config.network, key)?;
            let width = service::execution_width(&store, &directory, slots)?;
            let partial = service::new_partial(&config, Arc::clone(&store), genesis)?;
            let bytes = (if !new && show_data { Some(store.bytes()) } else { None }).transpose()?;
            Ok((partial, bytes, width))
        })();
        Ok((
            store,
            prepared.map(|(partial, bytes, width)| {
                (Opened { config, partial, directory, new, bytes }, width)
            }),
        ))
    })
    .await??;
    // reason: a failed start's report precedes the teardown that closes this store, so the start
    // holds it until it has started.
    *opened = Some(Arc::clone(&store));
    let (prepared, width) = prepared?;
    announce_open(&store, &prepared)?;
    let Opened { config: configured, partial, directory: _, new: _, bytes: _ } = prepared;
    let server = flight_server(&configured, &store, &partial)?;
    let listen_addresses = configured.network.listen_addresses.clone();
    let metrics = configured.prometheus_config.as_ref().map(|metrics| metrics.port);
    let listening = addresses(&flight)?;
    let service::Started { task_manager, network, rpc, shutdown } =
        match service::start(listeners, configured, partial, Some(width)) {
            Ok(started) => started,
            Err(service::StartFailure { error, task_manager }) => {
                // reason: a failed start's report precedes the end of the tasks it started.
                *tasks = Some(task_manager);
                return Err(CommandError::from(error));
            }
        };
    let peer = network.local_peer_id();
    announce_serving(run, &listen_addresses, &peer, &rpc, &listening, metrics.as_ref());
    spawn_flight(&task_manager, &store, flight, server, hasher);
    // reason: the started node's stop owns the store.
    *opened = None;
    Ok((task_manager, store, shutdown))
}

/// Starts the Flight SQL server on `listeners` as a task of `task_manager`.
fn spawn_flight(
    task_manager: &TaskManager,
    store: &Arc<Store>,
    listeners: Vec<TcpListener>,
    server: Server,
    hasher: SeedableRandomState,
) {
    // reason: Flight SQL ends the store with its failure, so its task is an ordinary one: the
    // SDK's essential-task wrapper would log its end without the cause first.
    task_manager.spawn_handle().spawn(
        "flight-sql",
        None,
        service::supervised(Arc::downgrade(store), "flight-sql", async move {
            shukuzo_node::flight::serve(
                listeners,
                server,
                shukuzo_node::sockets::FIRST_REQUEST,
                CONNECTION_AGE,
                PREPARED_BYTES,
                hasher,
            )
            .await
            .map_err(CommandError::ServeFlight)?;
            // reason: its incoming connections never end, so serving that returns has failed.
            Err(CommandError::ServingClosed)
        }),
    );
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
    // reason: the SDK's warp sync continues in full over a store holding finalized state
    // (`warp.rs:240-244`).
    if opened.config.network.sync_mode.is_warp() && info.finalized_state.is_none() {
        event::Opening::WarpSync.emit();
    } else {
        event::Opening::FullSync { best: info.best_number }.emit();
    }
    Ok(())
}

/// The start's lines for the addresses the node serves: its peer-to-peer ones, JSON-RPC's and
/// Flight SQL's, then, where any listens on every interface, one line naming each such listener
/// with its addresses.
fn announce_serving(
    run: &cli::Run,
    listen_addresses: &[sc_network::Multiaddr],
    peer_id: &sc_network::PeerId,
    rpc: &RpcHandlers,
    listening: &str,
    metrics: Option<&SocketAddr>,
) {
    event::Serving::P2P {
        addresses: &(listen_addresses
            .iter()
            .map(|address| format!("{address}"))
            .collect::<Vec<_>>()
            .join(",")),
        peer_id: &format!("{peer_id}"),
    }
    .emit();
    let rpc_addresses = rpc.listen_addresses().iter().map(socket).collect::<Vec<_>>().join(",");
    if !rpc_addresses.is_empty() {
        event::Serving::Rpc { addresses: &rpc_addresses }.emit();
    }
    if tracing::event_enabled!(target: "shukuzo::serve", tracing::Level::INFO, message, addresses, __operator)
    {
        event::Serving::FlightSql { addresses: listening }.emit();
    }
    let mut public = Vec::new();
    if run.rpc == Interfaces::All {
        public.push(format!("JSON-RPC {rpc_addresses}"));
        public.push(format!("Flight SQL {listening}"));
    }
    if let Some(address) = metrics.filter(|_| run.prometheus == Interfaces::All) {
        public.push(format!("metrics {address}"));
    }
    if !public.is_empty() {
        event::Serving::Public { addresses: &public.join("  ") }.emit();
    }
}

/// A JSON-RPC listen address as a socket address, as sc-rpc-server binds it.
fn socket(address: &sc_network::Multiaddr) -> String {
    use sc_network::multiaddr::Protocol;
    let mut protocols = address.iter();
    match (protocols.next(), protocols.next()) {
        (Some(Protocol::Ip4(ip)), Some(Protocol::Tcp(port))) => {
            format!("{}", SocketAddr::from((ip, port)))
        }
        (Some(Protocol::Ip6(ip)), Some(Protocol::Tcp(port))) => {
            format!("{}", SocketAddr::from((ip, port)))
        }
        _ => format!("{address}"),
    }
}

/// Refuses a new import without an explicit state retention choice.
fn import_pruning(
    retention: cli::pruning::Retention,
    existence: Existence,
) -> Result<shukuzo_store::pruning::Request, CommandError> {
    if matches!(existence, Existence::New) && retention.states.is_none() {
        return Err(CommandError::MissingImportPruning);
    }
    Ok(cli::pruning::parse(retention, existence))
}

/// Imports history from the SDK archive `--source` names, reading it through the directory kept
/// in `secondary`.
async fn import_run(
    config: &Configuration,
    document: &[u8],
    command: &cli::Import,
    secondary: &mut Option<tempfile::TempDir>,
    closed: &mut Option<shukuzo_store::Closed>,
    randomness: &Randomness,
    hasher: SeedableRandomState,
) -> Result<(), CommandError> {
    let (chain, genesis) = service::chain(config, document, None, None)?;
    let path = service::store_directory(&config.data_path);
    let retention = command.pruning;
    let (source, pools) = (command.source.clone(), service::pools()?);
    let registry = config.prometheus_registry().cloned();
    let store_randomness = *randomness;
    let (base, data) = (config.base_path.path().to_path_buf(), config.data_path.clone());
    let (store, db, directory) = blocking::run(move || -> Result<_, CommandError> {
        service::data_path(&base, &data)?;
        let admission = Store::admit_to_create(&path, service::CACHE_BYTES)?;
        let existence = if admission.exists() { Existence::Existing } else { Existence::New };
        let pruning = import_pruning(retention, existence)?;
        // reason: the store refuses its own directory first; a source that does not resolve or
        // holds no database it recognizes is refused before anything is made.
        let source = Source::resolve(&source)?;
        let resources = service::resources(pools, hasher);
        let accepted = admission.accept(
            chain,
            Vec::new(),
            pruning,
            resources,
            registry.as_ref(),
            &store_randomness,
        )?;
        service::data_directories(&base, &data, shukuzo_store::sync::issue)?;
        let store = accepted.open()?;
        let directory = store.pending()?;
        let db = Arc::new(Db::open_source(&source, directory.path(), store.chain())?);
        Ok((store, db, directory))
    })
    .await??;
    *secondary = Some(directory);
    *closed = Some(store.closed());
    let mut reported = store.head().map(|(block, _)| block);
    let importing = shukuzo_node::import::run(Arc::clone(&store), db, genesis);
    tokio::pin!(importing);
    loop {
        tokio::select! {
            biased;
            result = &mut importing => break result?,
            () = tokio::time::sleep(IMPORT_PROGRESS) => {
                if let Some((block, _)) = store.head()
                    && reported != Some(block)
                {
                    event::Blocks::Archive { block }.emit();
                    reported = Some(block);
                }
            }
        }
    }
    let Some(head) = blocking::run(move || store.finalized(None)).await?? else {
        return Err(CommandError::MissingImportedHead);
    };
    event::Blocks::Imported {
        block: head.header().number,
        hash: &format!("{:#x}", head.hash()),
        extrinsics: None,
        finalized: head.header().number,
    }
    .emit();
    Ok(())
}

/// The `name` listeners at `port` on `interfaces`, as sc-cli's `--rpc-external` binds JSON-RPC
/// (`rpc_params.rs:240-285,315-326`): IPv4, and IPv6 unless the host has no IPv6 interface, as
/// sc-cli's IPv6 endpoint is optional. Either address in use refuses the start, naming it.
fn listen(name: &str, interfaces: Interfaces, port: u16) -> Result<Vec<TcpListener>, CommandError> {
    let (ipv4, ipv6) = cli::address(interfaces);
    Ok([
        listener::listen(name, &SocketAddr::from((ipv4, port)), Presence::Required)?,
        listener::listen(name, &SocketAddr::from((ipv6, port)), Presence::Optional)?,
    ]
    .into_iter()
    .flatten()
    .collect())
}

/// The addresses `listeners` bound, comma-separated as sc-rpc-server logs its own.
fn addresses(listeners: &[TcpListener]) -> Result<String, CommandError> {
    let mut bound = Vec::new();
    for listener in listeners {
        bound.push(format!("{}", listener.local_addr()?));
    }
    Ok(bound.join(","))
}

/// Readers open an existing store, on Tokio's blocking pool, with the file range length it
/// recorded, and never create one.
async fn open_existing(
    config: &Configuration,
    document: &[u8],
    hasher: SeedableRandomState,
) -> Result<Arc<Store>, CommandError> {
    let path = service::store_directory(&config.data_path);
    let (chain, _) = service::chain(config, document, None, None)?;
    let pools = service::pools()?;
    Ok(blocking::run(move || {
        Store::open_existing(&path, chain, Vec::new(), service::resources(pools, hasher))
    })
    .await??)
}

/// A query's refusal of a store another process holds, naming the connection that serves it.
fn held(error: CommandError) -> CommandError {
    let busy =
        matches!(&error, CommandError::Store(cause) if matches!(**cause, StoreError::StoreBusy));
    if busy { CommandError::StoreHeld } else { error }
}

/// The connection a query reads: the running node's Flight SQL server, or a stopped store.
async fn connect(
    source: &query::Source,
    parallelism: NonZeroUsize,
    handle: tokio::runtime::Handle,
    draw_entropy: impl FnOnce() -> [u8; ENTROPY_BYTES],
) -> Result<Connection, CommandError> {
    match source {
        query::Source::Store(location) => {
            let (config, document) = located(location, parallelism, handle)?;
            let store =
                open_existing(&config, &document, hasher(&draw_entropy())).await.map_err(held)?;
            Ok(Either::Left(Head::new(store).with_planning_worker(service::planning_worker()?)))
        }
        query::Source::Node(uri) => Ok(Either::Right(
            Channel::from_shared(String::from(uri.as_str()))?
                .connect()
                .await
                .map_err(CommandError::Connect)?,
        )),
    }
}

async fn read(
    connection: &mut Connection,
    sql: &str,
    at: Option<&BlockId<Block>>,
) -> Result<Box<dyn RecordBatchReader + Send>, CommandError> {
    match connection {
        Either::Left(head) => {
            let Some(session) = head.session(at, QUERY_BYTES).await? else {
                return Err(CommandError::MissingHead);
            };
            Ok(Box::pin(session.execute(sql, ParamValues::List(Vec::new()))).await?)
        }
        Either::Right(channel) => {
            let mut client = FlightSqlServiceClient::new_from_inner(
                FlightServiceClient::new(channel.clone()).max_decoding_message_size(QUERY_BYTES),
            );
            if let Some(at) = at {
                client.set_header(
                    "shukuzo-at",
                    match at {
                        BlockId::Number(number) => format!("{number}"),
                        BlockId::Hash(hash) => format!("{hash:#x}"),
                    },
                );
            }
            let mut info = client.execute(String::from(sql), None).await?;
            let endpoints = core::mem::take(&mut info.endpoint);
            let mut schema = info.clone().try_decode_schema()?;
            // reason: a FlightInfo states result status once, as its application metadata.
            let _ = schema.metadata.insert(
                String::from(shukuzo_sql::status::STATUS),
                String::from(core::str::from_utf8(&info.app_metadata)?),
            );
            let schema = Arc::new(schema);
            let mut streams = Vec::new();
            for endpoint in endpoints {
                if !endpoint.location.is_empty() {
                    return Err(CommandError::UnsupportedRedirect);
                }
                let Some(ticket) = endpoint.ticket else {
                    return Err(CommandError::MissingTicket);
                };
                streams.push(client.do_get(ticket).await?);
            }
            let batches = futures::stream::iter(streams)
                .flatten()
                .map(|batch| batch.map_err(|error| ArrowError::ExternalError(Box::new(error))));
            Ok(Box::new(RecordBatchIterator::new(
                futures::executor::block_on_stream(batches),
                schema,
            )))
        }
    }
}

async fn query_run(
    query: &Query,
    sql: &str,
    connection: &mut Connection,
    at: Option<&BlockId<Block>>,
    stdout: &mut Stdout,
) -> Result<(), CommandError> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns the clock: a table's footer states the query's time"
    )]
    let started = Instant::now();
    let batches = Box::pin(read(connection, sql, at)).await?;
    #[expect(
        clippy::disallowed_methods,
        reason = "`Query::write` hands its writer to a render task that owns it, which a borrowed handle cannot be"
    )]
    let owned = io::stdout();
    let (schema, rows) = query.write(batches, Box::new(owned)).await?;
    if let Some(status) = schema.metadata().get(shukuzo_sql::status::STATUS) {
        event::Ending::Query { status: status.as_str() }.emit();
    }
    if query.format == Format::Table && query.output.is_none() {
        #[expect(
            clippy::disallowed_methods,
            reason = "the binary owns the clock: a table's footer states the query's time"
        )]
        let elapsed = started.elapsed();
        let millis = u64::try_from(elapsed.as_millis())
            .expect("a query time in milliseconds fits in 64 bits");
        stdout.write_all(cli::output::footer(rows, millis).as_bytes())?;
    }
    Ok(())
}

/// Runs one statement or backslash command of the shell, and whether the shell quits.
async fn shell_statement(
    line: &str,
    at: &mut Option<BlockId<Block>>,
    query: &Query,
    connection: &mut Connection,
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
                writeln!(stderr, "{error}").unwrap_or(());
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
            shell::Command::Tables => String::from("SHOW TABLES"),
            shell::Command::Schema(name) => format!("DESCRIBE {name}"),
        }
    } else {
        String::from(line)
    };
    match Box::pin(query_run(query, &sql, connection, at.as_ref(), stdout)).await {
        Ok(()) => {
            // reason: stdout has no further destination if the completion line cannot be written.
            writeln!(stdout, "Success.").unwrap_or(());
        }
        Err(error) => {
            // reason: the shell reports the statement error even if stdout has already failed.
            writeln!(stdout, "Incomplete.").unwrap_or(());
            // reason: standard error is the last channel; a failed write has nowhere to be reported.
            writeln!(stderr, "{}", shukuzo_core::error::report(&error)).unwrap_or(());
        }
    }
    false
}

/// The prompt of a query without SQL: each statement runs as a query of its own, as a table.
async fn shell_run(
    arguments: &Query,
    mut connection: Connection,
    stdout: &mut Stdout,
    stderr: &mut Stderr,
) -> Result<(), CommandError> {
    let mut input = DefaultEditor::new()?;
    let mut at = None;
    let query =
        Query { source: arguments.source.clone(), sql: None, format: Format::Table, output: None };
    let mut pending = String::new();
    loop {
        let prompt = if pending.is_empty() { "shukuzo> " } else { "     ...> " };
        let (returned, line) = blocking::run(move || {
            let line = input.readline(prompt);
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
            Err(ReadlineError::Interrupted) => {
                if pending.is_empty() {
                    return Ok(());
                }
                pending.clear();
                continue;
            }
            Err(error) => return Err(CommandError::from(error)),
        };
        let mut remainder = pending.as_str();
        while !remainder.trim_ascii().is_empty() {
            let (text, rest) = match shell::statement(remainder) {
                Ok(Some(split)) => split,
                Ok(None) if eof => (remainder, ""),
                Err(error) if eof => return Err(CommandError::from(error)),
                // reason: an unterminated literal or comment awaits the lines that close it.
                Ok(None) | Err(_) => break,
            };
            remainder = rest;
            let ended = Box::pin(shell_statement(
                text.trim_ascii(),
                &mut at,
                &query,
                &mut connection,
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
    use core::num::NonZeroUsize;
    use core::time::Duration;
    use redb::{ReadableDatabase as _, ReadableTable as _};
    use shukuzo_node::{cli, service};
    use shukuzo_test_support::generated;
    use std::ffi::OsString;
    use std::fs;

    const ANSWER: Duration = Duration::from_secs(30);
    const RANDOMNESS: shukuzo_store::Randomness =
        shukuzo_store::Randomness { identity: [0xD3; 32] };
    const PARALLELISM: NonZeroUsize = NonZeroUsize::new(2).unwrap();

    /// The command line `arguments`, after the program name, as the node parses it.
    fn parsed(arguments: &[&std::ffi::OsStr]) -> cli::Command {
        let mut line = vec![OsString::from("shukuzo")];
        line.extend(arguments.iter().map(|argument| argument.to_os_string()));
        cli::options::parse(&line).unwrap().command
    }

    /// The service command and its configuration of `arguments`.
    fn service_of(arguments: &[&std::ffi::OsStr]) -> (cli::Run, sc_service::Configuration) {
        let cli::Command::Run(run) = parsed(arguments) else { panic!("the service command") };
        let document = run.chain.document().unwrap();
        // reason: the JSON-RPC server admits calls by the process's parallelism, which the answer
        // limit of the configuration must match, as `main` passes it.
        let config = cli::configuration(
            &run,
            cli::chain_spec(&document).unwrap(),
            std::thread::available_parallelism().unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        (run, config)
    }

    /// Starts the service of `run` over `config` with the chain `document`.
    async fn serve(
        config: sc_service::Configuration,
        run: &cli::Run,
        document: &[u8],
        opened: &mut Option<std::sync::Arc<shukuzo_store::Store>>,
        tasks: &mut Option<sc_service::TaskManager>,
        startup: &super::Startup,
    ) -> Result<
        (sc_service::TaskManager, std::sync::Arc<shukuzo_store::Store>, service::Shutdown),
        super::CommandError,
    > {
        crate::serve(config, run, document, PARALLELISM, opened, tasks, startup).await
    }

    fn startup() -> super::Startup {
        super::Startup {
            randomness: RANDOMNESS,
            rpc_clock: || tokio::time::Instant::now().into_std(),
            filter_seed: [7, 19],
            hasher: shukuzo_store::SeedableRandomState::fixed(),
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
        // key whose file does not decode fails only once preparation copies it to BABE.
        let keys = directory.path().join("keys");
        fs::create_dir(&keys).unwrap();
        fs::write(keys.join(format!("61757261{}", "ab".repeat(32))), b"not a phrase").unwrap();
        config.keystore = sc_service::config::KeystoreConfig::Path { path: keys, password: None };
        let path = service::store_directory(&config.data_path);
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

    type DataImage = std::collections::BTreeMap<std::path::PathBuf, Option<Vec<u8>>>;

    fn data_image(root: &std::path::Path) -> DataImage {
        let mut image = std::collections::BTreeMap::new();
        let mut directories = vec![root.to_path_buf()];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let relative = path.strip_prefix(root).unwrap().to_path_buf();
                if entry.file_type().unwrap().is_dir() {
                    directories.push(path);
                    let _ = image.insert(relative, None);
                } else {
                    let _ = image.insert(relative, Some(fs::read(path).unwrap()));
                }
            }
        }
        image
    }

    #[track_caller]
    fn assert_image(root: &std::path::Path, before: &DataImage) {
        let after = data_image(root);
        assert_eq!(after.keys().collect::<Vec<_>>(), before.keys().collect::<Vec<_>>());
        for (path, bytes) in before {
            assert!(&after[path] == bytes, "{}", path.display());
        }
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn incompatible_store_refuses_service_start_before_creating_side_files() {
        let directory = tempfile::tempdir().unwrap();
        let chain_path = directory.path().join("chain.json");
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        fs::write(&chain_path, &document).unwrap();
        let external_key = directory.path().join("node-key");
        let (run, config) = startup_service(&chain_path, directory.path(), &external_key);
        let (chain, _) = service::chain(&config, &document, None, None).unwrap();
        let data = config.data_path.clone();
        let path = service::store_directory(&data);
        fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
        let store = shukuzo_store::Store::open_requesting(
            &path,
            chain,
            Vec::new(),
            cli::pruning::parse(run.pruning, cli::pruning::Existence::New),
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                pools: service::pools().unwrap(),
                budgets: shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES },
            },
            None,
            &RANDOMNESS,
        )
        .unwrap();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(ANSWER));
        let db = redb::Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let metadata = redb::TableDefinition::<u8, u32>::new("metadata");
        let _ = write.open_table(metadata).unwrap().insert(0, 255).unwrap();
        write.commit().unwrap();
        drop(db);
        let before = data_image(&data);
        for key in [external_key, path.join("node-key")] {
            let (run, config) = startup_service(&chain_path, directory.path(), &key);
            assert!(!key.exists());
            assert!(!data.join("executor").exists());
            assert!(!data.join("offchain").exists());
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
                diagnostic.contains("store version 255 is newer than version "),
                "{diagnostic}"
            );
            assert!(opened.is_none() && tasks.is_none());
            assert_image(&data, &before);
            assert!(!key.exists());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn first_service_start_creates_its_key_and_cache() {
        let directory = tempfile::tempdir().unwrap();
        let chain_path = directory.path().join("chain.json");
        let document = generated::document(&[(generated::genesis().hash(), 0)]);
        fs::write(&chain_path, &document).unwrap();
        let key = directory.path().join("node-key");
        let (run, config) = startup_service(&chain_path, directory.path(), &key);
        let data = config.data_path.clone();
        assert!(!key.exists());
        assert!(!data.join("executor").exists());
        let (mut opened, mut tasks) = (None, None);
        let (manager, store, shutdown) = tokio::time::timeout(
            ANSWER,
            serve(config, &run, &document, &mut opened, &mut tasks, &startup()),
        )
        .await
        .unwrap()
        .unwrap();
        let key_bytes = fs::read(&key).unwrap();
        let cache = data.join("executor/wasmtime");
        let created = cache.is_dir();
        let first_cached = cache.join("modules").exists();
        stop_service(manager, store, shutdown).await;
        assert_eq!(key_bytes.len(), 32);
        assert!(created);
        assert!(!first_cached);
        let store_directory = service::store_directory(&data);
        assert_eq!(store_identity(&store_directory), [0xD3; 32]);

        let (_, config) = startup_service(&chain_path, directory.path(), &key);
        let mut randomness = RANDOMNESS;
        randomness.identity[0] = !randomness.identity[0];
        let (manager, store, shutdown) = tokio::time::timeout(
            ANSWER,
            serve(
                config,
                &run,
                &document,
                &mut opened,
                &mut tasks,
                &super::Startup { randomness, ..startup() },
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let cached = cache.join("modules").is_dir();
        stop_service(manager, store, shutdown).await;
        assert_eq!(fs::read(&key).unwrap(), key_bytes);
        assert!(cached);
        assert_eq!(store_identity(&store_directory), [0xD3; 32]);
    }

    fn store_identity(directory: &std::path::Path) -> [u8; 32] {
        let definition = redb::TableDefinition::<(), [u8; 32]>::new("store_identity");
        let database = redb::ReadOnlyDatabase::open(directory.join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        let table = read.open_table(definition).unwrap();
        table.get(()).unwrap().unwrap().value()
    }

    async fn stop_service(
        manager: sc_service::TaskManager,
        store: std::sync::Arc<shukuzo_store::Store>,
        shutdown: service::Shutdown,
    ) {
        let closed = store.closed();
        let _ = store.end(shukuzo_store::End::Stopping(shukuzo_store::Cause::Interrupt));
        let _ = tokio::time::timeout(ANSWER, shutdown(manager)).await.unwrap().unwrap();
        drop(store);
        assert!(tokio::task::spawn_blocking(move || closed.wait(ANSWER)).await.unwrap());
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
                let (chain, _) = service::chain(&config, &document, None, None).unwrap();
                let data = config.data_path.clone();
                let path = service::store_directory(&data);
                let pools = service::pools().unwrap();
                let budgets = shukuzo_store::Budgets { cache_bytes: service::CACHE_BYTES };
                let new = cli::pruning::parse(run.pruning, cli::pruning::Existence::New);
                fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
                let store = shukuzo_store::Store::open_requesting(
                    &path,
                    chain.clone(),
                    Vec::new(),
                    new,
                    shukuzo_store::Resources {
                        hasher: shukuzo_store::SeedableRandomState::fixed(),
                        pools,
                        budgets,
                    },
                    None,
                    &RANDOMNESS,
                )
                .unwrap();
                let closed = store.closed();
                drop(store);
                assert!(closed.wait(ANSWER));
                change_consensus_tag(&path, version_key, record_key, tag);
                let before = data_image(&data);
                let expected = match tag {
                    None => format!(
                        "{artifact} records no readable version, expected 3; keep it and sync or import into a new base path"
                    ),
                    Some([found @ 0..=2, 0, 0, 0]) => format!(
                        "{artifact} version {found} is older than version 3, the oldest this binary opens; keep it and sync or import into a new base path"
                    ),
                    Some([4, 0, 0, 0]) => format!(
                        "{artifact} version 4 is newer than version 3, the newest this binary opens; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
                    ),
                    Some(other) => panic!("unexpected fixture {other:?}"),
                };

                let kept = cli::pruning::parse(run.pruning, cli::pruning::Existence::Existing);
                let reopen = shukuzo_store::Store::open_requesting(
                    &path,
                    chain,
                    Vec::new(),
                    kept,
                    shukuzo_store::Resources {
                        hasher: shukuzo_store::SeedableRandomState::fixed(),
                        pools: service::pools().unwrap(),
                        budgets,
                    },
                    None,
                    &RANDOMNESS,
                );
                let Err(error) = reopen else { panic!("opened the incompatible authority state") };
                assert_eq!(error.to_string(), expected);
                assert_image(&data, &before);

                let missing_source = fixture.path().join("source");
                let cli::Command::Import(import) = parsed(&[
                    "import".as_ref(),
                    "--chain".as_ref(),
                    chain_path.as_os_str(),
                    "--base-path".as_ref(),
                    fixture.path().as_os_str(),
                    "--source".as_ref(),
                    missing_source.as_os_str(),
                ]) else {
                    panic!("archive import command");
                };
                let (archive_config, _) = crate::located(
                    &import.location,
                    PARALLELISM,
                    tokio::runtime::Handle::current(),
                )
                .unwrap();
                let (mut secondary, mut closed) = (None, None);
                let error = crate::import_run(
                    &archive_config,
                    &document,
                    &import,
                    &mut secondary,
                    &mut closed,
                    &RANDOMNESS,
                    shukuzo_store::SeedableRandomState::fixed(),
                )
                .await
                .unwrap_err();
                assert_eq!(shukuzo_core::error::report(&error), expected);
                assert!(secondary.is_none() && closed.is_none());
                assert_image(&data, &before);

                let (mut opened, mut tasks) = (None, None);
                let serve_error =
                    serve(config, &run, &document, &mut opened, &mut tasks, &startup())
                        .await
                        .err()
                        .expect("the service refuses the incompatible authority state");
                assert_eq!(shukuzo_core::error::report(&serve_error), expected);
                assert!(opened.is_none() && tasks.is_none());
                assert!(!key.exists());
                assert_image(&data, &before);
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
}
