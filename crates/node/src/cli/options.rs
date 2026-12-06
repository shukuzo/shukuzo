//! The command line's grammar: each command's options, and the Substrate node options whose answer
//! the node decides itself.
//!
//! An option is `--name value`, `--name=value` or, for a short one, `-x value` or `-xvalue`. An
//! option that takes values reads every following argument up to the next option. `--` ends the
//! options. Anything else that starts with `-` is an unknown option.

use crate::cli::{
    Chain, Cli, Command, Directory, Format, Import, Interfaces, Location, Log, Metrics, NodeKey,
    Peers, Run, logging, proof, pruning, query, status,
};
use core::fmt;
use core::str::FromStr;
use sc_network::config::MultiaddrWithPeerId;
use sc_service::config::Multiaddr;
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;

/// How many values a Substrate node option takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Takes {
    /// None.
    Flag,
    /// One.
    Value,
    /// One or more, up to the next option.
    Values,
    /// None or one.
    OptionalValue,
}

/// The answer for authoring options, which a node that authors nothing cannot give.
const AUTHORS_NOTHING: &str = "Shukuzo authors no blocks; remove it";

/// A Substrate node option whose answer Shukuzo decides itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decided {
    /// Its name, without the dashes.
    pub name: &'static str,
    /// The values it takes.
    pub takes: Takes,
    /// Where pretending would harm, the refusal naming what to do instead.
    pub refusal: Option<&'static str>,
}

/// An option accepted with its values, which are never read.
const fn accepted(name: &'static str, takes: Takes) -> Decided {
    Decided { name, takes, refusal: None }
}

/// An option refused with `answer`.
const fn refused(name: &'static str, takes: Takes, answer: &'static str) -> Decided {
    Decided { name, takes, refusal: Some(answer) }
}

/// The Substrate node options whose answer Shukuzo decides itself: each one's name, the values it
/// takes, and, where pretending would harm, the refusal naming what to do instead.
///
/// A name without a refusal is accepted with its values, which are never read, and named once at
/// start. The guide's option reference states what the node does for each. The names are the
/// SDK's own at its pinned revision (`vectors/sdk/run.txt`), so a misspelled option stays an
/// unknown option.
pub const DECIDED: &[Decided] = &[
    refused("alice", Takes::Flag, AUTHORS_NOTHING),
    accepted("allow-private-ip", Takes::Flag),
    accepted("allow-private-ipv4", Takes::Flag),
    refused("bob", Takes::Flag, AUTHORS_NOTHING),
    refused("charlie", Takes::Flag, AUTHORS_NOTHING),
    accepted("database", Takes::Value),
    refused("dave", Takes::Flag, AUTHORS_NOTHING),
    accepted("db", Takes::Value),
    accepted("db-cache", Takes::Value),
    accepted("detailed-log-output", Takes::Flag),
    refused(
        "dev",
        Takes::Flag,
        "Shukuzo authors no development chain; give the chain to follow with --chain",
    ),
    accepted("disable-log-color", Takes::Flag),
    accepted("discover-local", Takes::Flag),
    accepted("enable-log-reloading", Takes::Flag),
    accepted("enable-offchain-indexing", Takes::Value),
    refused("eve", Takes::Flag, AUTHORS_NOTHING),
    accepted("execution", Takes::Value),
    accepted("execution-block-construction", Takes::Value),
    accepted("execution-import-block", Takes::Value),
    accepted("execution-offchain-worker", Takes::Value),
    accepted("execution-other", Takes::Value),
    accepted("execution-syncing", Takes::Value),
    refused(
        "experimental-rpc-endpoint",
        Takes::Values,
        "Shukuzo serves JSON-RPC at --rpc-port, on every interface with --rpc-external; use those",
    ),
    refused("ferdie", Takes::Flag, AUTHORS_NOTHING),
    refused("force-authoring", Takes::Flag, AUTHORS_NOTHING),
    accepted("in-peers", Takes::Value),
    accepted("in-peers-light", Takes::Value),
    accepted("ipfs-server", Takes::Flag),
    accepted("kademlia-disjoint-query-paths", Takes::Flag),
    accepted("kademlia-replication-factor", Takes::Value),
    accepted("keystore-path", Takes::Value),
    accepted("max-blocks-per-request", Takes::Value),
    accepted("max-parallel-downloads", Takes::Value),
    accepted("max-runtime-instances", Takes::Value),
    accepted("name", Takes::Value),
    accepted("network-backend", Takes::Value),
    accepted("no-grandpa", Takes::Flag),
    accepted("no-mdns", Takes::Flag),
    accepted("no-private-ip", Takes::Flag),
    accepted("no-private-ipv4", Takes::Flag),
    accepted("no-telemetry", Takes::Flag),
    accepted("node-key-type", Takes::Value),
    accepted("offchain-worker", Takes::Value),
    refused("one", Takes::Flag, AUTHORS_NOTHING),
    accepted("out-peers", Takes::Value),
    accepted("password", Takes::Value),
    accepted("password-filename", Takes::Value),
    accepted("password-interactive", Takes::Flag),
    accepted("pool-kbytes", Takes::Value),
    accepted("pool-limit", Takes::Value),
    accepted("pool-type", Takes::Value),
    accepted("rpc-cors", Takes::Value),
    accepted("rpc-disable-batch-requests", Takes::Flag),
    accepted("rpc-max-batch-request-len", Takes::Value),
    accepted("rpc-max-connections", Takes::Value),
    accepted("rpc-max-request-size", Takes::Value),
    accepted("rpc-max-response-size", Takes::Value),
    accepted("rpc-max-subscriptions-per-connection", Takes::Value),
    accepted("rpc-message-buffer-capacity-per-connection", Takes::Value),
    accepted("rpc-methods", Takes::Value),
    accepted("rpc-rate-limit", Takes::Value),
    accepted("rpc-rate-limit-trust-proxy-headers", Takes::Flag),
    accepted("rpc-rate-limit-whitelisted-ips", Takes::Values),
    accepted("rpc_no_batch_requests", Takes::Flag),
    accepted("runtime-cache-size", Takes::Value),
    accepted("sync", Takes::Value),
    accepted("telemetry-url", Takes::Value),
    accepted("tracing-receiver", Takes::Value),
    accepted("tracing-targets", Takes::Value),
    accepted("trie-cache-size", Takes::Value),
    refused("two", Takes::Flag, AUTHORS_NOTHING),
    accepted("tx-ban-seconds", Takes::Value),
    accepted("unsafe-force-node-key-generation", Takes::Flag),
    refused("validator", Takes::Flag, AUTHORS_NOTHING),
    accepted("warm-up-trie-cache", Takes::OptionalValue),
    accepted("wasm-execution", Takes::Value),
    refused(
        "wasm-runtime-overrides",
        Takes::Value,
        "Shukuzo runs the chain's own code and its chain spec's codeSubstitutes; remove it",
    ),
    accepted("wasmtime-instantiation-strategy", Takes::Value),
];

const ROOT: &str = "\
Follow a Substrate chain, Finney by default, keep its history and serve it over JSON-RPC and Flight SQL.

Usage: shukuzo [OPTIONS]
       shukuzo <COMMAND> [OPTIONS]

Commands:
  import       Import an SDK archive database into the store
  query        Run SQL against the running node, or a stopped store with -d or --chain;
               without SQL, read it at a prompt
  prove        Write a state proof from a stopped store
  verify       Verify a state proof
  status       Print the running node's chain and store
  check-store  Check a stopped store's databases; exit status 3 when redb repaired them

Options:
      --chain <CHAIN>             finney, or a raw chain spec file [default: finney]
  -d, --base-path <PATH>          The data directory [default: the platform's data directory
                                  for shukuzo]
      --tmp                       A temporary data directory, removed when the node stops
      --state-pruning <MODE>      archive-canonical, or the last N finalized states [new store: 256;
                                  an existing store keeps its own]
      --blocks-pruning <MODE>     archive-canonical, or the last N finalized bodies [new store:
                                  archive-canonical; an existing store keeps its own]
      --rpc-external              Serve JSON-RPC and Flight SQL on every interface, not localhost
                                  alone; put a proxy in front
      --prometheus-external       Serve metrics on every interface, not localhost alone
      --port <PORT>               The peer-to-peer port [default: 30333]
      --listen-addr <ADDR>...     Peer-to-peer listen addresses, in place of --port's
      --rpc-port <PORT>           The JSON-RPC port [default: 9944]
      --flight-port <PORT>        The Flight SQL port [default: 8815]
      --prometheus-port <PORT>    The metrics port [default: 9615]
      --no-prometheus             Serve no metrics
      --public-addr <ADDR>...     Addresses peers reach this node at
      --bootnodes <ADDR>...       Peers to start from, beside the chain spec's
      --reserved-nodes <ADDR>...  Peers to stay connected to
      --reserved-only             Connect to reserved peers alone
      --node-key-file <FILE>      The peer key file, created when absent [default:
                                  network/secret_ed25519 in the chain's data directory]
      --node-key <KEY>            The peer key, 32 bytes of hex
  -l, --log <DIRECTIVES>...       Log filter directives, as RUST_LOG takes them
      --log-format <FORMAT>       json; otherwise logfmt
  -h, --help                      Print help
  -V, --version                   Print version

Every other Substrate node option is accepted: Shukuzo decides its answer itself and names it
once at start, so it can be removed.";

const IMPORT: &str = "\
Import an SDK archive database into the store; the database is read and never written.

Usage: shukuzo import --source <PATH> [OPTIONS]

Options:
      --source <PATH>          The SDK archive database's directory, RocksDB or ParityDB
  -d, --base-path <PATH>       The store's data directory
      --chain <CHAIN>          finney, or a raw chain spec file [default: finney]
      --state-pruning <MODE>   archive-canonical, or the last N finalized states; required for a new
                               store
      --blocks-pruning <MODE>  archive-canonical, or the last N finalized bodies [new store:
                               archive-canonical; an existing store keeps its own]
  -l, --log <DIRECTIVES>...
      --log-format <FORMAT>
  -h, --help                   Print help";

const QUERY: &str = "\
Run SQL against the running node, or a stopped store with -d or --chain; without SQL, read it at a prompt.

Usage: shukuzo query [OPTIONS] [SQL]

Options:
      --connect <URI>     The running node's Flight SQL URI [default: http://127.0.0.1:8815]
  -d, --base-path <PATH>  The stopped store's data directory
      --chain <CHAIN>     The stopped store's chain: finney, or a raw chain spec file [default: finney]
      --format <FORMAT>   table, json, csv or parquet [default: table]
      --output <PATH>     The file the rows are written to (required for parquet); standard output
                          otherwise
  -l, --log <DIRECTIVES>...
      --log-format <FORMAT>
  -h, --help              Print help";

const PROVE: &str = "\
Write a state proof from a stopped store.

Usage: shukuzo prove --output <PATH> --at <BLOCK> --key <KEY>... [--trie <KEY>] [OPTIONS]
       shukuzo prove --output <PATH> --from <BLOCK> --to <BLOCK> --entry <ENTRY>... [OPTIONS]

Options:
      --output <PATH>     The file the proof is written to
      --at <BLOCK>        The finalized block whose state a point proof reads
      --key <KEY>         A 0x-prefixed storage key; repeat for more keys
      --trie <KEY>        The 0x-prefixed key of the child trie the keys are in
      --from <BLOCK>      The first block whose changes an interval proof covers
      --to <BLOCK>        The last block whose changes an interval proof covers
      --entry <ENTRY>     A Pallet.Entry, 0x-prefixed child key or type path; repeat for more
  -d, --base-path <PATH>  The stopped store's data directory
      --chain <CHAIN>     finney, or a raw chain spec file [default: finney]
  -l, --log <DIRECTIVES>...
      --log-format <FORMAT>
  -h, --help              Print help";

const VERIFY: &str = "\
Verify a state proof.

Usage: shukuzo verify [OPTIONS] <PROOF>

Options:
      --chain <CHAIN>  finney, or a raw chain spec file [default: finney]
  -l, --log <DIRECTIVES>...
      --log-format <FORMAT>
  -h, --help           Print help";

const STATUS: &str = "\
Print the running node's chain and store.

Usage: shukuzo status [OPTIONS]

Options:
      --connect <URI>  The running node's HTTP JSON-RPC URI [default: http://127.0.0.1:9944]
  -l, --log <DIRECTIVES>...
      --log-format <FORMAT>
  -h, --help           Print help";

const CHECK_STORE: &str = "\
Check a stopped store's databases; exit status 0 when intact, 3 when redb repaired them.

Usage: shukuzo check-store [OPTIONS]

Options:
  -d, --base-path <PATH>  The stopped store's data directory
      --chain <CHAIN>     finney, or a raw chain spec file [default: finney]
  -l, --log <DIRECTIVES>...
      --log-format <FORMAT>
  -h, --help              Print help";

/// A command line the node does not take, and the usage of the command it named.
#[derive(Debug)]
pub struct UsageError {
    pub misuse: Box<Misuse>,
    pub usage: &'static str,
}

/// What is wrong with a command line.
#[derive(Debug, PartialEq, Eq)]
pub enum Misuse {
    /// An option or argument no command takes here, as given.
    Unexpected(OsString),
    /// An option that takes a value was given none.
    MissingValue(String),
    /// An option that takes no value was given one.
    UnexpectedValue(String),
    /// A value an option does not read.
    InvalidValue(Box<Invalid>),
    /// An option given twice that is given once.
    Duplicate(String),
    /// A required option or argument is absent.
    Missing(&'static str),
    /// Two options that exclude each other.
    Conflict { first: &'static str, second: &'static str },
    /// An option is given without the one it needs.
    Requires { option: &'static str, required: &'static str },
    /// An option the node refuses, with what to do instead.
    Refused { option: String, answer: &'static str },
}

// A usage error holds its misuse boxed; the largest case is a refusal's option and answer.
const _: () = assert!(size_of::<Misuse>() == 5 * size_of::<usize>());

/// A value an option does not read.
#[derive(Debug, PartialEq, Eq)]
pub struct Invalid {
    /// The option as given.
    pub option: String,
    /// The value as given.
    pub value: OsString,
    /// What the option reads.
    pub expected: &'static str,
}

impl Misuse {
    /// `value` given to `option`, which reads `expected`.
    pub(crate) fn invalid(option: &str, value: &OsStr, expected: &'static str) -> Self {
        Self::InvalidValue(Box::new(Invalid {
            option: String::from(option),
            value: value.to_os_string(),
            expected,
        }))
    }
}

impl fmt::Display for Misuse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unexpected(argument) => {
                write!(f, "unexpected argument '{}' found", argument.display())
            }
            Self::MissingValue(option) => write!(f, "{option} takes a value"),
            Self::UnexpectedValue(option) => write!(f, "{option} takes no value"),
            Self::InvalidValue(invalid) => {
                let Invalid { option, value, expected } = &**invalid;
                write!(f, "invalid value '{}' for {option}: expected {expected}", value.display())
            }
            Self::Duplicate(option) => write!(f, "{option} is given more than once"),
            Self::Missing(what) => write!(f, "{what} is required"),
            Self::Conflict { first, second } => {
                write!(f, "{first} and {second} exclude each other")
            }
            Self::Requires { option, required } => write!(f, "{option} requires {required}"),
            Self::Refused { option, answer } => write!(f, "{option}: {answer}"),
        }
    }
}

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let usage = self.usage.split("\n\n").find(|part| part.starts_with("Usage:")).unwrap_or("");
        write!(f, "error: {}\n\n{usage}\n\nFor more information, try '--help'.", self.misuse)
    }
}

impl core::error::Error for UsageError {}

/// One argument of the command line.
pub(crate) enum Token<'arguments> {
    /// `--name` or `--name=value`.
    Long { name: &'arguments str, value: Option<&'arguments str> },
    /// `-x` or `-xvalue`.
    Short { letter: char, value: Option<&'arguments str> },
    /// Anything else, or anything after `--`.
    Positional(&'arguments OsStr),
}

/// The arguments one command reads, in order.
pub(crate) struct Reader<'arguments> {
    arguments: &'arguments [OsString],
    next: usize,
    ended: bool,
    usage: &'static str,
}

impl<'arguments> Reader<'arguments> {
    pub(crate) fn misuse(&self, misuse: Misuse) -> UsageError {
        UsageError { misuse: Box::new(misuse), usage: self.usage }
    }

    /// `value` given to `option`, which reads `expected`.
    pub(crate) fn invalid(
        &self,
        option: &str,
        value: &OsStr,
        expected: &'static str,
    ) -> UsageError {
        self.misuse(Misuse::invalid(option, value, expected))
    }

    /// Whether `argument` is an option, which ends the values before it.
    pub(crate) fn option(argument: &OsStr) -> bool {
        let bytes = argument.as_encoded_bytes();
        bytes.len() > 1 && bytes.first() == Some(&b'-')
    }

    pub(crate) fn token(&mut self) -> Result<Option<Token<'arguments>>, UsageError> {
        if !self.ended && self.arguments.get(self.next).is_some_and(|argument| argument == "--") {
            self.ended = true;
            self.next += 1;
        }
        let Some(argument) = self.arguments.get(self.next) else { return Ok(None) };
        self.next += 1;
        if self.ended || !Self::option(argument) {
            return Ok(Some(Token::Positional(argument)));
        }
        let Some(text) = argument.to_str() else {
            return Err(self.misuse(Misuse::Unexpected(argument.clone())));
        };
        if let Some(long) = text.strip_prefix("--") {
            let (name, value) = match long.split_once('=') {
                Some((name, value)) => (name, Some(value)),
                None => (long, None),
            };
            return Ok(Some(Token::Long { name, value }));
        }
        let mut letters = text.get(1..).unwrap_or("").chars();
        let letter = letters.next().expect("an option has a character after its dash");
        let rest = letters.as_str();
        let value =
            if rest.is_empty() { None } else { Some(rest.strip_prefix('=').unwrap_or(rest)) };
        Ok(Some(Token::Short { letter, value }))
    }

    /// The value of `option`: the one it was given inline, or the next argument.
    pub(crate) fn value(
        &mut self,
        option: &str,
        inline: Option<&'arguments str>,
    ) -> Result<&'arguments OsStr, UsageError> {
        if let Some(value) = inline {
            return Ok(OsStr::new(value));
        }
        match self.arguments.get(self.next) {
            Some(next) if self.ended || !Self::option(next) => {
                self.next += 1;
                Ok(next)
            }
            _ => Err(self.misuse(Misuse::MissingValue(String::from(option)))),
        }
    }

    /// The values of `option`: its first, and every argument up to the next option.
    pub(crate) fn values(
        &mut self,
        option: &str,
        inline: Option<&'arguments str>,
    ) -> Result<Vec<&'arguments OsStr>, UsageError> {
        let mut values = vec![self.value(option, inline)?];
        while let Some(next) = self.arguments.get(self.next)
            && (self.ended || !Self::option(next))
        {
            values.push(next);
            self.next += 1;
        }
        Ok(values)
    }

    /// The value of `option` where one follows it.
    pub(crate) fn optional(&mut self, inline: Option<&'arguments str>) {
        if inline.is_none()
            && let Some(next) = self.arguments.get(self.next)
            && !Self::option(next)
        {
            self.next += 1;
        }
    }

    pub(crate) fn flag(&self, option: &str, inline: Option<&str>) -> Result<(), UsageError> {
        match inline {
            Some(_) => Err(self.misuse(Misuse::UnexpectedValue(String::from(option)))),
            None => Ok(()),
        }
    }

    pub(crate) fn text(
        &self,
        option: &str,
        value: &'arguments OsStr,
    ) -> Result<&'arguments str, UsageError> {
        let Some(text) = value.to_str() else {
            return Err(self.invalid(option, value, "UTF-8 text"));
        };
        Ok(text)
    }

    /// The value of `option` as UTF-8 text.
    pub(crate) fn string(
        &mut self,
        option: &str,
        inline: Option<&'arguments str>,
    ) -> Result<&'arguments str, UsageError> {
        let value = self.value(option, inline)?;
        self.text(option, value)
    }

    pub(crate) fn parsed<T: FromStr>(
        &self,
        option: &str,
        value: &'arguments OsStr,
        expected: &'static str,
    ) -> Result<T, UsageError> {
        let Ok(parsed) = self.text(option, value)?.parse() else {
            return Err(self.invalid(option, value, expected));
        };
        Ok(parsed)
    }

    /// Sets `slot` to `value`, refusing an option given twice.
    pub(crate) fn once<T>(
        &self,
        slot: &mut Option<T>,
        option: &str,
        value: T,
    ) -> Result<(), UsageError> {
        if slot.replace(value).is_some() {
            return Err(self.misuse(Misuse::Duplicate(String::from(option))));
        }
        Ok(())
    }
}

/// The spelling of a long option.
fn long(name: &str) -> String {
    format!("--{name}")
}

/// The spelling of a short option.
fn short(letter: char) -> String {
    format!("-{letter}")
}

/// An argument as given, for the refusal that names it.
fn given(token: &Token<'_>) -> OsString {
    match *token {
        Token::Long { name, value: _ } => OsString::from(long(name)),
        Token::Short { letter, value: _ } => OsString::from(short(letter)),
        Token::Positional(argument) => argument.to_os_string(),
    }
}

/// What every command takes: help, version and logging.
enum Common {
    Help,
    Version,
    Logged,
}

/// Reads the option every command takes that `token` names, or returns `None` where it names none.
fn common<'arguments>(
    reader: &mut Reader<'arguments>,
    token: &Token<'arguments>,
    log: &mut Log,
) -> Result<Option<Common>, UsageError> {
    let (name, inline, option) = match *token {
        Token::Long { name, value } => (name, value, long(name)),
        Token::Short { letter: letter @ 'h', value } => ("help", value, short(letter)),
        Token::Short { letter: letter @ 'V', value } => ("version", value, short(letter)),
        Token::Short { letter: letter @ 'l', value } => ("log", value, short(letter)),
        Token::Short { letter: _, value: _ } | Token::Positional(_) => return Ok(None),
    };
    match name {
        "help" => reader.flag(&option, inline).map(|()| Some(Common::Help)),
        "version" => reader.flag(&option, inline).map(|()| Some(Common::Version)),
        "log" => {
            for value in reader.values(&option, inline)? {
                log.directives.push(String::from(reader.text(&option, value)?));
            }
            Ok(Some(Common::Logged))
        }
        "log-format" => {
            let value = reader.value(&option, inline)?;
            if value != "json" {
                return Err(reader.invalid(&option, value, "json"));
            }
            reader.once(&mut log.format, "--log-format", logging::LogFormat::Json)?;
            Ok(Some(Common::Logged))
        }
        _ => Ok(None),
    }
}

/// Parses one invocation, its program name first.
pub fn parse(arguments: &[OsString]) -> Result<Cli, UsageError> {
    let mut reader =
        Reader { arguments: arguments.get(1..).unwrap_or(&[]), next: 0, ended: false, usage: ROOT };
    let mut log = Log::default();
    let mut root = Root::default();
    let mut decided = Vec::new();
    while let Some(token) = reader.token()? {
        match common(&mut reader, &token, &mut log)? {
            Some(Common::Help) => return Ok(cli(Command::Help(ROOT), log, decided)),
            Some(Common::Version) => return Ok(cli(Command::Version, log, decided)),
            Some(Common::Logged) => continue,
            None => {}
        }
        if let Token::Positional(name) = token {
            if root.given || !decided.is_empty() {
                return Err(reader.misuse(Misuse::Unexpected(name.to_os_string())));
            }
            return subcommand(&mut reader, name, log);
        }
        root.given = true;
        if !root.read(&mut reader, &token)? {
            decide(&mut reader, &token, &mut decided)?;
        }
    }
    Ok(cli(Command::Run(root.run(&reader)?), log, decided))
}

fn cli(command: Command, log: Log, decided: Vec<&'static str>) -> Cli {
    Cli { command, log, decided }
}

/// Reads a Substrate node option Shukuzo decides itself, or refuses it.
fn decide<'arguments>(
    reader: &mut Reader<'arguments>,
    token: &Token<'arguments>,
    decided: &mut Vec<&'static str>,
) -> Result<(), UsageError> {
    let Token::Long { name, value } = *token else {
        return Err(reader.misuse(Misuse::Unexpected(given(token))));
    };
    let Some(&Decided { name: known, takes, refusal }) =
        DECIDED.iter().find(|row| row.name == name)
    else {
        return Err(reader.misuse(Misuse::Unexpected(given(token))));
    };
    let option = long(name);
    match takes {
        Takes::Flag => reader.flag(&option, value)?,
        Takes::Value => drop(reader.value(&option, value)?),
        Takes::Values => drop(reader.values(&option, value)?),
        Takes::OptionalValue => reader.optional(value),
    }
    if let Some(answer) = refusal {
        return Err(reader.misuse(Misuse::Refused { option, answer }));
    }
    if !decided.contains(&known) {
        decided.push(known);
    }
    Ok(())
}

/// The service command's options as given, each once.
#[derive(Default)]
struct Root {
    given: bool,
    chain: Option<Chain>,
    base: Option<PathBuf>,
    tmp: Option<()>,
    states: Option<pruning::Mode>,
    blocks: Option<pruning::Mode>,
    rpc_external: Option<()>,
    prometheus_external: Option<()>,
    port: Option<u16>,
    rpc_port: Option<u16>,
    flight_port: Option<u16>,
    prometheus_port: Option<u16>,
    no_prometheus: Option<()>,
    listen: Vec<Multiaddr>,
    public: Vec<Multiaddr>,
    bootnodes: Vec<MultiaddrWithPeerId>,
    reserved: Vec<MultiaddrWithPeerId>,
    reserved_only: Option<()>,
    node_key_file: Option<PathBuf>,
    node_key: Option<String>,
}

const PORT: &str = "a port from 0 to 65535";
const ADDRESS: &str = "a multiaddress";
const PEER: &str = "a multiaddress ending in /p2p/<peer id>";

impl Root {
    /// Reads the service option `token` names, or returns `false` where it names none.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm per option of the service command: split, it would be two tables for one list"
    )]
    fn read<'arguments>(
        &mut self,
        reader: &mut Reader<'arguments>,
        token: &Token<'arguments>,
    ) -> Result<bool, UsageError> {
        let (name, inline, option) = match *token {
            Token::Long { name, value } => (name, value, long(name)),
            Token::Short { letter: letter @ 'd', value } => ("base-path", value, short(letter)),
            Token::Short { letter: _, value: _ } | Token::Positional(_) => return Ok(false),
        };
        match name {
            "chain" => {
                let chain = chain(reader.value(&option, inline)?);
                reader.once(&mut self.chain, &option, chain)?;
            }
            "base-path" => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.base, &option, path)?;
            }
            "tmp" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.tmp, &option, ())?;
            }
            "state-pruning" | "pruning" => {
                let mode = mode(reader, &option, inline)?;
                reader.once(&mut self.states, &option, mode)?;
            }
            "blocks-pruning" | "keep-blocks" => {
                let mode = mode(reader, &option, inline)?;
                reader.once(&mut self.blocks, &option, mode)?;
            }
            "rpc-external" | "unsafe-rpc-external" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.rpc_external, &option, ())?;
            }
            "prometheus-external" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.prometheus_external, &option, ())?;
            }
            "no-prometheus" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.no_prometheus, &option, ())?;
            }
            "reserved-only" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.reserved_only, &option, ())?;
            }
            "port" | "rpc-port" | "flight-port" | "prometheus-port" => {
                let value = reader.value(&option, inline)?;
                let port = reader.parsed(&option, value, PORT)?;
                let slot = match name {
                    "port" => &mut self.port,
                    "rpc-port" => &mut self.rpc_port,
                    "flight-port" => &mut self.flight_port,
                    _ => &mut self.prometheus_port,
                };
                reader.once(slot, &option, port)?;
            }
            "listen-addr" | "public-addr" => {
                let mut addresses = Vec::new();
                for value in reader.values(&option, inline)? {
                    addresses.push(reader.parsed::<Multiaddr>(&option, value, ADDRESS)?);
                }
                let list = if name == "listen-addr" { &mut self.listen } else { &mut self.public };
                list.extend(addresses);
            }
            "bootnodes" | "reserved-nodes" => {
                let mut peers = Vec::new();
                for value in reader.values(&option, inline)? {
                    peers.push(reader.parsed::<MultiaddrWithPeerId>(&option, value, PEER)?);
                }
                let list =
                    if name == "bootnodes" { &mut self.bootnodes } else { &mut self.reserved };
                list.extend(peers);
            }
            "node-key-file" => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.node_key_file, &option, path)?;
            }
            "node-key" => {
                let key = String::from(reader.string(&option, inline)?);
                reader.once(&mut self.node_key, &option, key)?;
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The service command these options state.
    fn run(self, reader: &Reader<'_>) -> Result<Run, UsageError> {
        let defaults = Run::default();
        let base = match (self.base, self.tmp) {
            (Some(_), Some(())) => {
                return Err(
                    reader.misuse(Misuse::Conflict { first: "--base-path", second: "--tmp" })
                );
            }
            (Some(path), None) => Directory::Path(path),
            (None, Some(())) => Directory::Temporary,
            (None, None) => Directory::Default,
        };
        let node_key = match (self.node_key_file, self.node_key) {
            (Some(_), Some(_)) => {
                return Err(reader
                    .misuse(Misuse::Conflict { first: "--node-key-file", second: "--node-key" }));
            }
            (Some(path), None) => NodeKey::File(path),
            (None, Some(key)) => NodeKey::Secret(key),
            (None, None) => NodeKey::Default,
        };
        Ok(Run {
            chain: self.chain.unwrap_or(Chain::Finney),
            base,
            pruning: pruning::Retention { states: self.states, blocks: self.blocks },
            rpc: exposed(self.rpc_external),
            prometheus: exposed(self.prometheus_external),
            metrics: match self.no_prometheus {
                Some(()) => Metrics::Off,
                None => Metrics::Served,
            },
            ports: crate::cli::Ports {
                p2p: self.port.unwrap_or(defaults.ports.p2p),
                rpc: self.rpc_port.unwrap_or(defaults.ports.rpc),
                flight: self.flight_port.unwrap_or(defaults.ports.flight),
                prometheus: self.prometheus_port.unwrap_or(defaults.ports.prometheus),
            },
            listen: self.listen,
            public: self.public,
            bootnodes: self.bootnodes,
            reserved: self.reserved,
            peers: match self.reserved_only {
                Some(()) => Peers::Reserved,
                None => Peers::Any,
            },
            node_key,
        })
    }
}

/// The interfaces a listener binds: every one where its `--*-external` was given.
const fn exposed(given: Option<()>) -> Interfaces {
    match given {
        Some(()) => Interfaces::All,
        None => Interfaces::Localhost,
    }
}

/// The chain `--chain` names: `finney`, built in, or a raw chain spec file.
fn chain(value: &OsStr) -> Chain {
    if value == "finney" { Chain::Finney } else { Chain::File(PathBuf::from(value)) }
}

/// A pruning mode: `archive-canonical`, the SDK's `archive`, or a positive number of blocks.
fn mode<'arguments>(
    reader: &mut Reader<'arguments>,
    option: &str,
    inline: Option<&'arguments str>,
) -> Result<pruning::Mode, UsageError> {
    let value = reader.value(option, inline)?;
    let Some(mode) = pruning::Mode::named(reader.text(option, value)?) else {
        return Err(reader.invalid(
            option,
            value,
            "archive-canonical, archive or a positive number",
        ));
    };
    Ok(mode)
}

/// The store `-d` and `--chain` name for a subcommand.
#[derive(Default)]
struct Store {
    chain: Option<Chain>,
    base: Option<PathBuf>,
}

impl Store {
    /// Reads `-d` or `--chain`, or returns `false` where `token` is neither.
    fn read<'arguments>(
        &mut self,
        reader: &mut Reader<'arguments>,
        token: &Token<'arguments>,
    ) -> Result<bool, UsageError> {
        match *token {
            Token::Long { name: "chain", value } => {
                let chain = chain(reader.value("--chain", value)?);
                reader.once(&mut self.chain, "--chain", chain)?;
            }
            Token::Long { name: "base-path", value } => {
                let path = PathBuf::from(reader.value("--base-path", value)?);
                reader.once(&mut self.base, "--base-path", path)?;
            }
            Token::Short { letter: 'd', value } => {
                let path = PathBuf::from(reader.value("-d", value)?);
                reader.once(&mut self.base, "-d", path)?;
            }
            Token::Long { name: _, value: _ }
            | Token::Short { letter: _, value: _ }
            | Token::Positional(_) => return Ok(false),
        }
        Ok(true)
    }

    fn given(&self) -> bool {
        self.chain.is_some() || self.base.is_some()
    }

    fn location(self) -> Location {
        Location { chain: self.chain.unwrap_or(Chain::Finney), base: self.base }
    }
}

/// The subcommands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Import,
    Query,
    Prove,
    Verify,
    Status,
    CheckStore,
}

impl Kind {
    fn named(name: &OsStr) -> Option<Self> {
        Some(match name.to_str()? {
            "import" => Self::Import,
            "query" => Self::Query,
            "prove" => Self::Prove,
            "verify" => Self::Verify,
            "status" => Self::Status,
            "check-store" => Self::CheckStore,
            _ => return None,
        })
    }

    const fn usage(self) -> &'static str {
        match self {
            Self::Import => IMPORT,
            Self::Query => QUERY,
            Self::Prove => PROVE,
            Self::Verify => VERIFY,
            Self::Status => STATUS,
            Self::CheckStore => CHECK_STORE,
        }
    }
}

fn subcommand(reader: &mut Reader<'_>, name: &OsStr, mut log: Log) -> Result<Cli, UsageError> {
    let Some(kind) = Kind::named(name) else {
        return Err(reader.misuse(Misuse::Unexpected(name.to_os_string())));
    };
    reader.usage = kind.usage();
    let mut command = Subcommand::new(kind);
    while let Some(token) = reader.token()? {
        match common(reader, &token, &mut log)? {
            Some(Common::Help) => return Ok(cli(Command::Help(kind.usage()), log, Vec::new())),
            Some(Common::Version) => return Ok(cli(Command::Version, log, Vec::new())),
            Some(Common::Logged) => continue,
            None => {}
        }
        if !command.read(reader, &token)? {
            return Err(reader.misuse(Misuse::Unexpected(given(&token))));
        }
    }
    Ok(cli(command.command(reader)?, log, Vec::new()))
}

/// The options of one subcommand as given.
struct Subcommand {
    kind: Kind,
    store: Store,
    positional: Vec<OsString>,
    connect: Option<url::Url>,
    format: Option<Format>,
    output: Option<PathBuf>,
    scope: proof::Arguments,
    source: Option<PathBuf>,
    retention: pruning::Retention,
}

impl Subcommand {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            store: Store::default(),
            positional: Vec::new(),
            connect: None,
            format: None,
            output: None,
            scope: proof::Arguments::default(),
            source: None,
            retention: pruning::Retention::default(),
        }
    }

    /// Reads the option `token` names where this subcommand takes it.
    fn read<'arguments>(
        &mut self,
        reader: &mut Reader<'arguments>,
        token: &Token<'arguments>,
    ) -> Result<bool, UsageError> {
        let kind = self.kind;
        let store = matches!(kind, Kind::Import | Kind::Query | Kind::Prove | Kind::CheckStore)
            || (kind == Kind::Verify && matches!(token, Token::Long { name: "chain", value: _ }));
        if store && self.store.read(reader, token)? {
            return Ok(true);
        }
        let (name, inline) = match *token {
            Token::Positional(argument) => {
                self.positional.push(argument.to_os_string());
                return Ok(true);
            }
            Token::Long { name, value } => (name, value),
            Token::Short { letter: _, value: _ } => return Ok(false),
        };
        let option = long(name);
        match (kind, name) {
            (Kind::Query | Kind::Status, "connect") => {
                let value = reader.value(&option, inline)?;
                let uri = reader.parsed(&option, value, "a URI")?;
                reader.once(&mut self.connect, &option, uri)?;
            }
            (Kind::Query, "format") => {
                let value = reader.value(&option, inline)?;
                let Some(format) = Format::named(reader.text(&option, value)?) else {
                    return Err(reader.invalid(&option, value, "table, json, csv or parquet"));
                };
                reader.once(&mut self.format, &option, format)?;
            }
            (Kind::Query | Kind::Prove, "output") => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.output, &option, path)?;
            }
            (Kind::Import, "source") => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.source, &option, path)?;
            }
            (Kind::Import, "state-pruning" | "pruning") => {
                let mode = mode(reader, &option, inline)?;
                reader.once(&mut self.retention.states, &option, mode)?;
            }
            (Kind::Import, "blocks-pruning" | "keep-blocks") => {
                let mode = mode(reader, &option, inline)?;
                reader.once(&mut self.retention.blocks, &option, mode)?;
            }
            (Kind::Prove, _) => return self.scope.read(reader, &option, name, inline),
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn command(mut self, reader: &Reader<'_>) -> Result<Command, UsageError> {
        if self.kind == Kind::Query {
            return self.query(reader);
        }
        if let Some(extra) = self.positional.get(usize::from(self.kind == Kind::Verify)) {
            return Err(reader.misuse(Misuse::Unexpected(extra.clone())));
        }
        Ok(match self.kind {
            Kind::Import => {
                let Some(source) = self.source else {
                    return Err(reader.misuse(Misuse::Missing("--source")));
                };
                Command::Import(Import {
                    location: self.store.location(),
                    source,
                    pruning: self.retention,
                })
            }
            Kind::Prove => {
                let Some(output) = self.output else {
                    return Err(reader.misuse(Misuse::Missing("--output")));
                };
                let scope = self.scope.scope().map_err(|misuse| reader.misuse(misuse))?;
                Command::Prove(proof::Prove { location: self.store.location(), scope, output })
            }
            Kind::Verify => {
                let Some(proof) = self.positional.pop() else {
                    return Err(reader.misuse(Misuse::Missing("<PROOF>")));
                };
                Command::Verify(proof::Verify {
                    chain: self.store.chain.unwrap_or(Chain::Finney),
                    proof: PathBuf::from(proof),
                })
            }
            Kind::Status => {
                let uri = match self.connect {
                    Some(uri) => status::uri(uri).map_err(|misuse| reader.misuse(misuse))?,
                    None => status::default_uri(),
                };
                Command::Status(status::Status { uri })
            }
            Kind::Query | Kind::CheckStore => Command::CheckStore(self.store.location()),
        })
    }

    fn query(self, reader: &Reader<'_>) -> Result<Command, UsageError> {
        let mut positional = self.positional.into_iter();
        let sql = match positional.next().map(OsString::into_string) {
            Some(Ok(sql)) => Some(sql),
            Some(Err(sql)) => {
                return Err(reader.invalid("<SQL>", &sql, "UTF-8 text"));
            }
            None => None,
        };
        if let Some(extra) = positional.next() {
            return Err(reader.misuse(Misuse::Unexpected(extra)));
        }
        let format = self.format.unwrap_or(Format::Table);
        if format == Format::File(shukuzo_sql::export::Format::Parquet) && self.output.is_none() {
            return Err(reader
                .misuse(Misuse::Requires { option: "--format parquet", required: "--output" }));
        }
        if sql.is_none() && (self.format.is_some() || self.output.is_some()) {
            return Err(reader
                .misuse(Misuse::Requires { option: "--format and --output", required: "SQL" }));
        }
        let source = match (self.connect, self.store.given()) {
            (Some(_), true) => {
                return Err(reader
                    .misuse(Misuse::Conflict { first: "--connect", second: "-d and --chain" }));
            }
            (Some(uri), false) => query::Source::Node(uri),
            (None, true) => query::Source::Store(self.store.location()),
            (None, false) => query::Source::Node(query::default_uri()),
        };
        Ok(Command::Query(query::Query { source, sql, format, output: self.output }))
    }
}

#[cfg(test)]
mod tests;
