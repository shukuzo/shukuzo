pub mod compat;
pub mod logging;
pub mod output;
pub mod proof;
pub mod pruning;
pub mod query;
pub mod shell;
pub mod status;
pub mod stop;

use crate::cli::query::Query;
use clap::builder::{PossibleValue, StyledStr};
use clap::error::{ContextKind, ContextValue, ErrorKind};
use clap::{Args, CommandFactory as _, FromArgMatches as _, Parser, ValueEnum};
use core::num::{NonZeroU32, NonZeroUsize};
use frame_decode::storage::encode_storage_key_prefix;
use sc_chain_spec::GetExtension;
use sc_cli::{
    CliConfiguration, Database, NetworkParams, PrometheusParams, PruningParams, RpcEndpoint,
    RpcParams, RunCmd, SharedParams, SubstrateCli, TransactionPoolParams,
};
use sc_network::config::MultiaddrWithPeerId;
use sc_service::config::TelemetryEndpoints;
use sc_service::config::{
    DatabaseSource, IpNetwork, PrometheusConfig, RpcBatchRequestConfig, RpcMethods,
    TransactionPoolOptions, TransportConfig,
};
use sc_service::{ChainSpec, ChainType, Configuration, GenericChainSpec, NoExtension, Properties};
use shukuzo_core::block::Block;
use shukuzo_core::merkle::Entry;
use sp_core::storage::Storage;
use sp_runtime::BuildStorage;
use sp_runtime::generic::BlockId;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// One complete command, after compatibility refusals.
#[derive(Debug)]
pub struct Cli {
    pub command: Subcommand,
    pub log_format: Option<logging::LogFormat>,
}

/// The command line as clap reads it: the service command's arguments sit at its root.
#[derive(Debug, Parser)]
#[command(mut_args(|arg| argument("", arg)), mut_subcommands(subcommand))]
struct Arguments {
    #[command(subcommand)]
    command: Option<Subcommand>,
    #[command(flatten)]
    run: Run,
    /// Write logs as one JSON object per line; a terminal or logfmt otherwise, by standard error.
    #[arg(long, value_name = "FORMAT", value_enum, global = true)]
    log_format: Option<logging::LogFormat>,
}

#[derive(Debug, clap::Subcommand)]
#[expect(
    clippy::large_enum_variant,
    reason = "the service command keeps the SDK parameter sets inline and is constructed once at startup"
)]
pub enum Subcommand {
    #[command(skip)]
    Run(Run),
    /// Import finalized history from an SDK archive, then exit.
    Import(Import),
    /// Run one SQL query against an existing store or a Flight SQL node.
    Query(Query),
    /// Run an interactive SQL shell against an existing store or a node.
    Shell(Connection),
    /// Write a state proof for selected keys or entries.
    Prove(proof::Prove),
    /// Verify a state proof against the chain specification.
    Verify(proof::Verify),
    /// Print a running node's chain and its store, through its JSON-RPC.
    Status(status::Status),
    /// Check the store database offline, holding it exclusively; exit status 0 when intact, 3
    /// when redb repaired it.
    CheckStore(CheckStore),
}

#[derive(Debug, Args)]
pub struct CheckStore {
    #[command(flatten)]
    pub shared_params: SharedParams,
}

impl CliConfiguration for CheckStore {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }
}

impl clap::CommandFactory for Cli {
    fn command() -> clap::Command {
        compat::command(Self::setup_command(Arguments::command()), "")
    }

    fn command_for_update() -> clap::Command {
        Self::command()
    }
}

impl Cli {
    /// Parses one complete invocation.
    #[expect(
        clippy::same_name_method,
        reason = "`Cli` is no clap `Parser`, so `SubstrateCli::try_from_iter` is unavailable and this is its entry point under the same name"
    )]
    pub fn try_from_iter<I: IntoIterator>(iter: I) -> clap::error::Result<Self>
    where
        std::ffi::OsString: From<I::Item>,
    {
        let matches = matches(Self::command(), iter)?;
        parse(&matches).map(|(cli, _)| cli)
    }
}

/// Global settings that explicit RPC endpoints supply locally.
const ENDPOINT_SETTINGS: [(&str, &str, &str); 3] = [
    ("rpc_methods", "--rpc-methods", "methods"),
    ("rpc_max_connections", "--rpc-max-connections", "max-connections"),
    ("rpc_max_batch_request_len", "--rpc-max-batch-request-len", "max-batch-request-len"),
];

/// Parses command-line values once through clap and applies the catalogue to its errors: a
/// refused option is reported before a value it refuses to read and before a required argument
/// that is missing.
pub fn matches<I: IntoIterator>(
    mut command: clap::Command,
    iter: I,
) -> clap::error::Result<clap::ArgMatches>
where
    std::ffi::OsString: From<I::Item>,
{
    let arguments: Vec<std::ffi::OsString> =
        iter.into_iter().map(std::ffi::OsString::from).collect();
    match command.try_get_matches_from_mut(&arguments) {
        Ok(matches) => Ok(matches),
        Err(error) if error.kind() == ErrorKind::MissingRequiredArgument => {
            Err(refusal_or(command, &arguments, error))
        }
        Err(error) if error.kind() == ErrorKind::ArgumentConflict => Err(endpoint_conflict(error)),
        Err(error) => Err(compat::value_error(&mut command, error)),
    }
}

/// Adds the endpoint-local remedy to clap's ordinary conflict error.
fn endpoint_conflict(mut error: clap::Error) -> clap::Error {
    let Some(ContextValue::String(invalid)) = error.get(ContextKind::InvalidArg) else {
        return error;
    };
    let prior = match error.get(ContextKind::PriorArg) {
        Some(ContextValue::String(argument)) => core::slice::from_ref(argument),
        Some(ContextValue::Strings(arguments)) => arguments.as_slice(),
        _ => return error,
    };
    let names = core::iter::once(invalid)
        .chain(prior)
        .filter_map(|argument| argument.split_ascii_whitespace().next());
    if !names.clone().any(|name| name == "--experimental-rpc-endpoint") {
        return error;
    }
    let tips: Vec<_> = ENDPOINT_SETTINGS
        .iter()
        .filter(|(_, global, _)| names.clone().any(|name| name == *global))
        .map(|(_, _, local)| {
            StyledStr::from(format!("Use {local}= on --experimental-rpc-endpoint"))
        })
        .collect();
    if !tips.is_empty() {
        let _ = error.insert(ContextKind::Suggested, ContextValue::StyledStrs(tips));
    }
    error
}

/// The refusal of an option `arguments` give, which precedes the required argument `missing`
/// they lack; a lenient second parse reads what they give.
fn refusal_or(
    command: clap::Command,
    arguments: &[std::ffi::OsString],
    missing: clap::Error,
) -> clap::Error {
    let lenient = command.ignore_errors(true).mut_subcommands(|child| child.ignore_errors(true));
    match lenient.try_get_matches_from(arguments) {
        Ok(given) => compat::resolve(&given).err().unwrap_or(missing),
        Err(_) => missing,
    }
}

/// Applies the catalogue to the parsed arguments, then constructs the command.
pub fn parse(matches: &clap::ArgMatches) -> clap::error::Result<(Cli, Vec<String>)> {
    let warnings = compat::resolve(matches)?;
    let parsed = Arguments::from_arg_matches(matches)?;
    let command = parsed.command.unwrap_or(Subcommand::Run(parsed.run));
    Ok((Cli { command, log_format: parsed.log_format }, warnings))
}

/// `check-store`'s exit status where redb found damage and repaired it: apart from a clean pass's
/// 0, a failure's 1, a usage error's 2 and an interrupted command's 130.
pub const REPAIRED: u8 = 3;

/// What redb's integrity check found in the databases of a store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Integrity {
    /// The check passed.
    Passed,
    /// The check found damage and repaired it.
    Repaired,
}

impl CheckStore {
    /// The word and exit status of a check with the given `integrity`.
    pub fn report(integrity: Integrity) -> (&'static str, std::process::ExitCode) {
        match integrity {
            Integrity::Passed => ("ok", std::process::ExitCode::SUCCESS),
            Integrity::Repaired => ("repaired", std::process::ExitCode::from(REPAIRED)),
        }
    }
}

/// The chain spec the service reads names, network settings and properties from. The store builds
/// genesis storage from the raw spec itself, so this spec builds none and writes no JSON: the SDK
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

    // claim(erased-error): `ChainSpec::as_json` fixes the error type as `String`.
    fn as_json(&self, _: bool) -> Result<String, String> {
        Err(String::from("Shukuzo writes no chain spec"))
    }

    fn as_storage_builder(&self) -> &dyn BuildStorage {
        self
    }

    fn cloned_box(&self) -> Box<dyn ChainSpec> {
        Box::new(self.clone())
    }

    fn set_storage(&mut self, storage: Storage) {
        ChainSpec::set_storage(&mut self.0, storage);
    }

    fn code_substitutes(&self) -> BTreeMap<String, Vec<u8>> {
        ChainSpec::code_substitutes(&self.0)
    }
}

impl BuildStorage for RawSpec {
    // claim(erased-error): `BuildStorage::assimilate_storage` fixes the error type as `String`.
    fn assimilate_storage(&self, _: &mut Storage) -> Result<(), String> {
        Err(String::from("Shukuzo's store builds genesis storage from the raw chain spec"))
    }
}

impl SubstrateCli for Cli {
    fn impl_name() -> String {
        String::from("Shukuzo")
    }

    #[expect(
        clippy::disallowed_macros,
        reason = "the version the binary reports is the package version, which only the manifest states"
    )]
    fn impl_version() -> String {
        String::from(env!("CARGO_PKG_VERSION"))
    }

    /// `shukuzo` whatever the binary's file is called: sc-cli names the default base path and
    /// the usage line by it (`config.rs:495`), so a renamed or versioned binary would otherwise
    /// start an empty store in another directory.
    fn executable_name() -> String {
        String::from("shukuzo")
    }

    fn description() -> String {
        String::from("Import, store and serve finalized Bittensor history")
    }

    fn author() -> String {
        String::new()
    }

    // reason: sc-cli's panic handler names it; Shukuzo names none.
    fn support_url() -> String {
        String::new()
    }

    fn copyright_start_year() -> i32 {
        2026
    }

    /// `--chain` names a raw chain spec file, such as Subtensor's `raw_spec_finney.json`; a name
    /// Subtensor's own `load_spec` resolves, such as `finney`, is no file here, so a refusal says
    /// what to pass.
    // claim(erased-error): `SubstrateCli::load_spec` fixes the error type as `String`.
    fn load_spec(&self, id: &str) -> Result<Box<dyn ChainSpec>, String> {
        Ok(Box::new(RawSpec(GenericChainSpec::from_json_file(PathBuf::from(id)).map_err(
            |error| {
                format!(
                    "{error}; --chain takes a raw chain spec file, such as Subtensor's \
                     chainspecs/raw_spec_finney.json"
                )
            },
        )?)))
    }

    /// sc-cli's command setup (`lib.rs:241-257`) without its `Support:` line, as Shukuzo names no
    /// support URL.
    fn setup_command(cmd: clap::Command) -> clap::Command {
        let cmd = cmd
            .name(Self::executable_name())
            .version(format!("{}\n", Self::impl_version()))
            .about(Self::description());
        cmd.propagate_version(true)
            .args_conflicts_with_subcommands(true)
            .subcommand_negates_reqs(true)
    }
}

/// The current native JSON-RPC connection default, published by the compatibility catalogue.
pub const RPC_MAX_CONNECTIONS: u32 = 10_000;

/// The current native subscriptions-per-connection default, published by the compatibility catalogue.
pub const RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION: u32 = 10_000;

/// The blocks a request asks for where `--max-blocks-per-request` is absent, and the most it may ask.
///
/// It is the SDK block request handler's crate-private `MAX_BLOCKS_IN_RESPONSE`
/// (`block_request_handler.rs:61`), which it applies to any request asking for more.
pub const MAX_BLOCKS_PER_REQUEST: u32 = 128;

/// The service command.
///
/// It holds sc-cli's network, JSON-RPC, transaction-pool and Prometheus parameters, flattened as
/// sc-cli's `RunCmd` flattens them for Subtensor's node, the store's pruning and Shukuzo's own
/// listeners. Runtime controls are refused: the executor runs as many calls at once
/// as `execution::instances` gives it and keeps sc-cli's runtimes beside those importers hold.
#[derive(Debug, Args)]
pub struct Run {
    /// How many historical blocks execute at once. One execution runs the whole window from its
    /// first block; each further one starts from one more starting state received from peers and
    /// keeps one more runtime's memory.
    #[arg(long, value_name = "N", default_value = "1")]
    pub history_executions: NonZeroUsize,
    #[command(flatten)]
    pub shared_params: SharedParams,
    #[command(flatten)]
    pub network_params: NetworkParams,
    #[command(flatten)]
    pub rpc_params: RpcParams,
    #[command(flatten)]
    pub pool_config: TransactionPoolParams,
    #[command(flatten)]
    pub prometheus_params: PrometheusParams,
    #[command(flatten)]
    pub store_params: StoreParams,
    /// The human-readable name for this node.
    ///
    /// It's used as network node name.
    #[arg(long, value_name = "NAME")]
    pub name: Option<String>,
    /// The Flight SQL port.
    #[arg(long, value_name = "PORT", default_value_t = 8815)]
    pub flight_port: u16,
    /// Listen for Flight SQL on all interfaces instead of localhost, as --rpc-external listens.
    #[arg(long)]
    pub flight_external: bool,
}

/// Native help alongside the SDK's grammar; compatibility policy belongs to `compat`.
fn subcommand(command: clap::Command) -> clap::Command {
    let name = String::from(command.get_name());
    compat::command(command.mut_args(|arg| argument(&name, arg)), &name)
}

/// `--chain` of the command at `command`: required but for `query` and `shell` given --connect,
/// and for `status`, which refuses it.
fn chain(command: &str, arg: clap::Arg) -> clap::Arg {
    if matches!(command, "query" | "shell") {
        return arg
            .required_unless_present("connect")
            .help("A raw chain spec file (required unless --connect is given)")
            .long_help(None);
    }
    let arg = arg
        .help(
            "A raw chain spec file (required), such as Subtensor's chainspecs/raw_spec_finney.json",
        )
        .long_help(None);
    if command == "status" { arg } else { arg.required(true) }
}

fn argument(command: &str, arg: clap::Arg) -> clap::Arg {
    let arg = match arg.get_id().as_str() {
        "chain" => chain(command, arg),
        "log" => arg.help(
            "Log filter directives, comma-separated <target>=<level> as RUST_LOG takes them; \
             absent, Shukuzo's events at info and the SDK's warnings and errors, and a bare \
             level sets every target Shukuzo's default does not name",
        ).long_help(None),
        "listen_addr" => arg.help(
            "Listen on this multiaddress; absent, /ip4/0.0.0.0/tcp/<port>/ws and \
             /ip6/[::]/tcp/<port>/ws",
        ).long_help(None),
        "experimental_rpc_endpoint" => {
            arg.conflicts_with_all(ENDPOINT_SETTINGS.map(|(id, _, _)| id))
        }
        "rpc_external" => arg.help(
            "Listen for JSON-RPC on all interfaces instead of localhost; put a proxy that filters \
             unsafe methods in front",
        ).long_help(None),
        "node_key_file" => arg.help(
            "The file holding the node's ed25519 network key, 32 bytes raw or as hex; created \
             with a new key where it does not exist",
        ).long_help(None),
        "rpc_cors" => arg.help(
            "Allowed browser origins as a comma-separated list of complete origins, null, or all; \
             give the scheme, host and port used by the browser",
        ).long_help(None),
        "sync" => arg.help("How the node reaches the head").long_help(
            "Full sync imports and executes every block from genesis before following the head. \
             Warp proves finality to the head, imports its state and follows it while fetching \
             and executing the kept history. Use full or warp; fast and fast-unsafe are refused.",
        ),
        "state_pruning" => {
            let omitted = if command == "import" {
                String::from("A new import requires this option. An existing store keeps its own when omitted.")
            } else {
                format!(
                    "Absent, a new store keeps the SDK's window of {} blocks and an existing store keeps its own.",
                    pruning::sdk_window()
                )
            };
            arg.help(
                "The last NUMBER finalized blocks whose states the store keeps, or every block with all",
            ).long_help(format!(
                "The last NUMBER finalized blocks whose states the store keeps, or every block from \
                 genesis with all. {omitted} A window store takes another number, which becomes its \
                 window from no lower than its first kept block; all and a number refuse each other.",
            )).value_parser(pruning::mode)
        }
        "blocks_pruning" => arg.help(
            "The last NUMBER finalized blocks whose bodies the store keeps, or every block with all",
        ).long_help(
            "The last NUMBER finalized blocks whose bodies the store keeps, or every block from \
             genesis with all. Absent, a new store keeps every body, which a default SDK node \
             asks its peers for, and an existing store keeps its own count. A store takes \
             another value at any start. A running node requests missing bodies within the new count.",
        ).value_parser(pruning::bodies).hide_default_value(true),
        _ => arg,
    };
    compat::argument(command, arg)
}

/// What a new store is created with.
///
/// It holds the file range length, sc-cli's `PruningParams`, flattened as sc-cli's `ImportParams`
/// flattens them for `RunCmd`, and Shukuzo's selection of storage items, which no SDK flag states.
/// Only the commands that may create a store take them.
#[derive(Debug, Clone, Args)]
pub struct StoreParams {
    /// Blocks per history file range at creation; an existing store keeps its own and refuses a
    /// different value.
    #[arg(long, value_name = "BLOCKS")]
    pub blocks_per_file: Option<NonZeroU32>,
    #[command(flatten)]
    pub pruning_params: PruningParams,
}

/// sc-cli's `RunCmd` configuration (`substrate/client/cli/src/commands/run_cmd.rs`) for the
/// parameter sets `Run` flattens, for a node that is never an authority.
impl CliConfiguration for Run {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }

    fn network_params(&self) -> Option<&NetworkParams> {
        Some(&self.network_params)
    }

    /// sc-cli's network configuration with mDNS never started: the SDK's transport states it as
    /// a bool beside the private-address choice, and litep2p builds no mDNS discovery where it is
    /// false (`sc-network` `litep2p/mod.rs:500-528`). Bittensor's peers are public, found through
    /// the chain spec's boot nodes and the DHT.
    fn network_config(
        &self,
        chain_spec: &Box<dyn ChainSpec>,
        is_dev: bool,
        is_validator: bool,
        net_config_dir: PathBuf,
        client_id: &str,
        node_name: &str,
        node_key: sc_service::config::NodeKeyConfig,
        default_listen_port: u16,
    ) -> sc_cli::Result<sc_service::config::NetworkConfiguration> {
        let mut config = self.network_params.network_config(
            chain_spec,
            is_dev,
            is_validator,
            Some(net_config_dir),
            client_id,
            node_name,
            node_key,
            default_listen_port,
        );
        config.transport = match config.transport {
            TransportConfig::Normal { allow_private_ip, enable_mdns: _ } => {
                TransportConfig::Normal { enable_mdns: false, allow_private_ip }
            }
            TransportConfig::MemoryOnly => TransportConfig::MemoryOnly,
        };
        Ok(config)
    }

    fn pruning_params(&self) -> Option<&PruningParams> {
        Some(&self.store_params.pruning_params)
    }

    /// `--name`, or a random one; a node that is never an authority has no keyring name.
    fn node_name(&self) -> sc_cli::Result<String> {
        match &self.name {
            // reason: sc-cli validates a node name only in `RunCmd::node_name`, whose validator
            // its private `run_cmd` module holds, so the name is given to a `RunCmd` to name.
            Some(name) => {
                RunCmd::try_parse_from(["shukuzo", &format!("--name={name}")])?.node_name()
            }
            None => Ok(sc_cli::generate_node_name()),
        }
    }

    /// The store at `service::store_directory` of the configuration directory, which sc-cli's banner states
    /// as the node's database. No `DatabaseSource` variant names the store's own engine, and
    /// `Auto`, which selects by what the directory holds, is the one that names none of the SDK's.
    fn database_config(
        &self,
        base_path: &PathBuf,
        cache_size: usize,
        _: Database,
    ) -> sc_cli::Result<DatabaseSource> {
        let path = crate::service::store_directory(base_path);
        Ok(DatabaseSource::Auto { paritydb_path: path.clone(), rocksdb_path: path, cache_size })
    }

    fn prometheus_config(
        &self,
        default_listen_port: u16,
        chain_spec: &Box<dyn ChainSpec>,
    ) -> sc_cli::Result<Option<PrometheusConfig>> {
        Ok(self
            .prometheus_params
            .prometheus_config(default_listen_port, String::from(chain_spec.id())))
    }

    fn rpc_max_connections(&self) -> sc_cli::Result<u32> {
        Ok(self.rpc_params.rpc_max_connections)
    }

    fn rpc_cors(&self, is_dev: bool) -> sc_cli::Result<Option<Vec<String>>> {
        self.rpc_params.rpc_cors(is_dev)
    }

    /// sc-cli's endpoints, except that `--rpc-port`'s pair does not retry on a random port where
    /// sc-cli's would (`rpc_params.rs:264,280`): a port in use is refused before the store opens,
    /// as every other listener's is, and IPv4 and IPv6 serve one port. An
    /// `--experimental-rpc-endpoint` keeps the `retry-random-port` it states.
    fn rpc_addr(&self, default_listen_port: u16) -> sc_cli::Result<Option<Vec<RpcEndpoint>>> {
        let mut endpoints = self.rpc_params.rpc_addr(self.is_dev()?, false, default_listen_port)?;
        if let Some(endpoint) = endpoints
            .iter()
            .flatten()
            .find(|endpoint| endpoint.max_buffer_capacity_per_connection == 0)
        {
            return Err(sc_cli::Error::Input(format!(
                "--experimental-rpc-endpoint {}: max-buffer-capacity-per-connection must be at least 1",
                endpoint.listen_addr
            )));
        }
        if self.rpc_params.experimental_rpc_endpoint.is_empty() {
            for endpoint in endpoints.iter_mut().flatten() {
                endpoint.retry_random_port = false;
            }
        }
        Ok(endpoints)
    }

    fn rpc_methods(&self) -> sc_cli::Result<RpcMethods> {
        Ok(match self.rpc_params.rpc_methods {
            sc_cli::RpcMethods::Auto => RpcMethods::Auto,
            sc_cli::RpcMethods::Safe => RpcMethods::Safe,
            sc_cli::RpcMethods::Unsafe => RpcMethods::Unsafe,
        })
    }

    fn rpc_max_request_size(&self) -> sc_cli::Result<u32> {
        Ok(self.rpc_params.rpc_max_request_size)
    }

    fn rpc_max_response_size(&self) -> sc_cli::Result<u32> {
        Ok(self.rpc_params.rpc_max_response_size)
    }

    fn rpc_max_subscriptions_per_connection(&self) -> sc_cli::Result<u32> {
        Ok(self.rpc_params.rpc_max_subscriptions_per_connection)
    }

    fn rpc_buffer_capacity_per_connection(&self) -> sc_cli::Result<u32> {
        Ok(self.rpc_params.rpc_message_buffer_capacity_per_connection)
    }

    fn rpc_batch_config(&self) -> sc_cli::Result<RpcBatchRequestConfig> {
        self.rpc_params.rpc_batch_config()
    }

    fn rpc_rate_limit(&self) -> sc_cli::Result<Option<NonZeroU32>> {
        Ok(self.rpc_params.rpc_rate_limit)
    }

    fn rpc_rate_limit_whitelisted_ips(&self) -> sc_cli::Result<Vec<IpNetwork>> {
        Ok(self.rpc_params.rpc_rate_limit_whitelisted_ips.clone())
    }

    fn rpc_rate_limit_trust_proxy_headers(&self) -> sc_cli::Result<bool> {
        Ok(self.rpc_params.rpc_rate_limit_trust_proxy_headers)
    }

    fn transaction_pool(&self, is_dev: bool) -> sc_cli::Result<TransactionPoolOptions> {
        Ok(self.pool_config.transaction_pool(is_dev))
    }

    fn max_runtime_instances(&self) -> sc_cli::Result<Option<usize>> {
        crate::execution::instances(self.history_executions.get())
            .map(Some)
            .map_err(|error| sc_cli::Error::Input(format!("{error}")))
    }
}

#[derive(Debug, Args)]
pub struct Import {
    #[command(flatten)]
    pub shared_params: SharedParams,
    /// An SDK archive database path (required).
    #[arg(long, value_name = "PATH")]
    pub source: PathBuf,
    #[command(flatten)]
    pub store_params: StoreParams,
}

impl CliConfiguration for Import {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }

    fn pruning_params(&self) -> Option<&PruningParams> {
        Some(&self.store_params.pruning_params)
    }
}

/// What `query` and `shell` read: the local store of `--chain`, or the node at `--connect`.
#[derive(Debug, Clone, Args)]
pub struct Connection {
    #[command(flatten)]
    pub shared_params: SharedParams,
    /// A running node's Flight SQL URI, in place of the required --chain.
    #[arg(long, value_name = "URI", conflicts_with_all = ["chain", "base_path"])]
    pub connect: Option<url::Url>,
}

impl CliConfiguration for Connection {
    fn shared_params(&self) -> &SharedParams {
        &self.shared_params
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Table,
    File(shukuzo_sql::export::Format),
}

impl ValueEnum for Format {
    fn value_variants<'variants>() -> &'variants [Self] {
        &[
            Self::Table,
            Self::File(shukuzo_sql::export::Format::Json),
            Self::File(shukuzo_sql::export::Format::Csv),
            Self::File(shukuzo_sql::export::Format::Parquet),
        ]
    }

    fn to_possible_value(&self) -> Option<PossibleValue> {
        Some(PossibleValue::new(match self {
            Self::Table => "table",
            Self::File(shukuzo_sql::export::Format::Json) => "json",
            Self::File(shukuzo_sql::export::Format::Csv) => "csv",
            Self::File(shukuzo_sql::export::Format::Parquet) => "parquet",
        }))
    }
}

/// A command-line or shell value the node does not read.
#[derive(Debug)]
pub enum ArgumentError {
    /// Bytes lack their `0x` prefix.
    Prefix,
    /// Bytes are not hexadecimal.
    Hex(hex::FromHexError),
    /// A `Pallet.Entry` names an empty part or more than two.
    Item,
    /// An entry is neither `Pallet.Entry`, a child key nor a type path.
    Entry,
    /// A block is neither a number nor a 32-byte hash.
    Block,
    /// A shell line names no command the shell takes.
    Command,
}

impl core::fmt::Display for ArgumentError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Prefix => f.write_str("bytes require a 0x prefix"),
            Self::Hex(source) => core::fmt::Display::fmt(source, f),
            Self::Item => f.write_str("expected Pallet.Entry"),
            Self::Entry => f.write_str(
                "expected Pallet.Entry, a 0x-prefixed child key or a complete type path",
            ),
            Self::Block => f.write_str("expected a block number or 0x-prefixed 32-byte hash"),
            Self::Command => write!(f, "Expected one of {}", shell::COMMANDS),
        }
    }
}

impl core::error::Error for ArgumentError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Hex(source) => Some(source),
            Self::Prefix | Self::Item | Self::Entry | Self::Block | Self::Command => None,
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
        return Ok(Entry::Main(Entry::of(&encode_storage_key_prefix(prefix, entry)).into_owned()));
    }
    let Some(path) = shukuzo_sql::identifier::type_path(input) else {
        return Err(ArgumentError::Entry);
    };
    Ok(Entry::Index(path))
}

pub(crate) fn block(input: &str) -> Result<BlockId<Block>, ArgumentError> {
    shukuzo_sql::identifier::block_id(input).ok_or(ArgumentError::Block)
}

#[cfg(test)]
mod tests;

/// Configures the service command through the SDK and the product's chain settings.
pub fn configuration(
    cli: &Cli,
    handle: tokio::runtime::Handle,
) -> Result<Configuration, Box<sc_cli::Error>> {
    let Subcommand::Run(run) = &cli.command else {
        return Err(Box::new(sc_cli::Error::Input(String::from("expected the service command"))));
    };
    cli.create_configuration(run, handle).map_err(Box::new)
}
