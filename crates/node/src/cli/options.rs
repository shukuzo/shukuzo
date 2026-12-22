//! The command line's grammar: each command's options, and the Substrate node options whose answer
//! the node decides itself.
//!
//! An option is `--name value`, `--name=value` or, for a short one, `-x value` or `-xvalue`. An
//! option that takes values reads every following argument up to the next option. `--` ends the
//! options. Anything else that starts with `-` is an unknown option.

use core::fmt;
use core::num::NonZeroU32;
use core::str::FromStr;
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;

use sc_network::config::{MultiaddrWithPeerId, SyncMode};
use sc_service::config::{IpNetwork, Multiaddr, RpcMethods};
use sp_core::crypto::SecretString;
use tracing_subscriber::filter::Directive;

use crate::cli::{
    Chain, Cli, Command, Cors, Directory, Discovery, Format, Grandpa, Interfaces, Keystore,
    Location, Log, Metrics, NodeKey, Password, Peers, RateLimit, Run, Sealing, pruning, query,
    status,
};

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
/// pinned SDK's and Subtensor's own, recorded in `vectors/sdk/`.
pub const DECIDED: &[Decided] = &[
    accepted("database", Takes::Value),
    accepted("db", Takes::Value),
    accepted("db-cache", Takes::Value),
    accepted("detailed-log-output", Takes::Flag),
    refused(
        "enable-dev-signer",
        Takes::Flag,
        "Sign transactions locally and submit them with eth_sendRawTransaction",
    ),
    accepted("enable-log-reloading", Takes::Flag),
    accepted("enable-offchain-indexing", Takes::Value),
    accepted("eth-log-block-cache", Takes::Value),
    accepted("eth-statuses-cache", Takes::Value),
    accepted("execute-gas-limit-multiplier", Takes::Value),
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
    accepted("fee-history-limit", Takes::Value),
    accepted("frontier-backend-type", Takes::Value),
    accepted("frontier-sql-backend-cache-size", Takes::Value),
    accepted("frontier-sql-backend-num-ops-timeout", Takes::Value),
    accepted("frontier-sql-backend-pool-size", Takes::Value),
    accepted("frontier-sql-backend-thread-count", Takes::Value),
    accepted("history-backfill", Takes::Value),
    accepted("in-peers", Takes::Value),
    accepted("in-peers-light", Takes::Value),
    accepted("initial-consensus", Takes::Value),
    accepted("ipfs-server", Takes::Flag),
    accepted("kademlia-disjoint-query-paths", Takes::Flag),
    accepted("kademlia-replication-factor", Takes::Value),
    accepted("max-blocks-per-request", Takes::Value),
    accepted("max-parallel-downloads", Takes::Value),
    accepted("max-past-logs", Takes::Value),
    accepted("max-runtime-instances", Takes::Value),
    accepted("network-backend", Takes::Value),
    accepted("no-telemetry", Takes::Flag),
    accepted("node-key-type", Takes::Value),
    accepted("out-peers", Takes::Value),
    refused(
        "password-interactive",
        Takes::Flag,
        "Shukuzo asks for no password at a prompt; give it with --password-filename",
    ),
    accepted("pool-kbytes", Takes::Value),
    accepted("pool-limit", Takes::Value),
    accepted("pool-type", Takes::Value),
    accepted("rpc-disable-batch-requests", Takes::Flag),
    accepted("rpc-max-batch-request-len", Takes::Value),
    accepted("rpc-max-request-size", Takes::Value),
    accepted("rpc-max-response-size", Takes::Value),
    accepted("rpc-message-buffer-capacity-per-connection", Takes::Value),
    accepted("rpc_no_batch_requests", Takes::Flag),
    accepted("runtime-cache-size", Takes::Value),
    accepted("telemetry-url", Takes::Value),
    accepted("tracing-receiver", Takes::Value),
    accepted("tracing-targets", Takes::Value),
    accepted("trie-cache-size", Takes::Value),
    accepted("tx-ban-seconds", Takes::Value),
    accepted("unsafe-force-node-key-generation", Takes::Flag),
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
Run a Substrate node, Finney by default, keep its history and serve it over JSON-RPC and Flight SQL.

Usage: shukuzo [OPTIONS]
       shukuzo <COMMAND> [OPTIONS]

Commands:
  build-spec   Print the chain specification
  key          Insert an authority key or generate a peer key
  purge-chain  Remove a stopped chain's store and history
  query        Run SQL against the running node; without SQL, read it at a prompt
  prove        Write a state proof from a stopped store
  verify       Verify a state proof
  status       Print the running node's chain and store
  check-store  Check a stopped store's databases; exit status 3 when redb repaired them
  help         Print this help or a command's

Options:
      --chain <CHAIN>             finney, dev, local, or a chain spec file [default: finney]
  -d, --base-path <PATH>          The data directory [default: the platform's data directory
                                  for shukuzo]
      --dev                       Use dev, Alice, forced authoring and a temporary base by default
      --validator                 Run as an authority
      --no-grandpa                Follow finality without voting
      --alice --bob --charlie --dave --eve --ferdie --one --two
                                  Select one development authority
      --force-authoring           Author while offline
      --sealing <MODE>            Run as an authority and seal manually (manual), on pool
                                  imports (instant) or at a positive interval in milliseconds
      --name <NAME>               The node name
      --discover-local            Discover non-global addresses
      --no-mdns                   Disable multicast DNS
      --offchain-worker <MODE>    always, never or when-authority [default: when-authority]
                                  Workers run only on authorities.
      --tmp                       A temporary data directory, removed when the node stops
      --state-pruning <MODE>      archive-canonical, or the last N finalized states [new store: 256;
                                  an existing store keeps its own]
      --blocks-pruning <MODE>     archive-canonical, or the last N finalized bodies [new store:
                                  archive-canonical; an existing store keeps its own]
      --sync <SYNC_MODE>          full or warp [default: warp on live chains, full on local]
      --rpc-external              Serve JSON-RPC and Flight SQL on every interface, not localhost
                                  alone; put a proxy in front
      --rpc-methods <METHOD SET>  JSON-RPC methods to expose: auto, safe or unsafe [default: auto]
      --rpc-max-connections <COUNT>
                                  Maximum JSON-RPC and Flight SQL connections [default: 10000, or
                                  fewer where memory or the open-file limit holds fewer]
      --rpc-max-subscriptions-per-connection <COUNT>
                                  Maximum subscriptions per JSON-RPC connection [default: 10000]
      --enable-warp-sync-checkpoint-rpc
                                  Export GRANDPA recovery checkpoints over JSON-RPC
      --rpc-cors <ORIGINS>        Allowed browser origins, comma-separated, or all [default:
                                  localhost origins locally, any with --dev or --rpc-external]
      --rpc-rate-limit <COUNT>    JSON-RPC calls per minute per connection
      --rpc-rate-limit-whitelisted-ips <CIDR>...
                                  CIDR ranges exempt from the JSON-RPC rate limit
      --rpc-rate-limit-trust-proxy-headers
                                  Trust Forwarded, X-Forwarded-For and X-Real-Ip for the rate-limit
                                  whitelist
      --prometheus-external       Serve metrics on every interface, not localhost alone
      --port <PORT>               The peer-to-peer port [default: 30333]
      --listen-addr <ADDR>...     Peer-to-peer listen addresses, in place of --port's
      --rpc-port <PORT>           The JSON-RPC port [default: 9944]
      --flight-port <PORT>        The Flight SQL port [default: 8815]
      --query-memory <BYTES>      Memory budget for the serving child and SQL query workers
                                  (bytes, or K/M/G/T, KiB/MiB/GiB/TiB) [default: service memory
                                  less what the node and its connections need]
      --prometheus-port <PORT>    The metrics port [default: 9615]
      --no-prometheus             Serve no metrics
      --public-addr <ADDR>...     Addresses peers reach this node at
      --bootnodes <ADDR>...       Peers to start from, beside the chain spec's
      --reserved-nodes <ADDR>...  Peers to stay connected to
      --reserved-only             Connect to reserved peers alone
      --allow-private-ip          Allow connections to private IP addresses
      --no-private-ip             Forbid connections to private IP addresses
      --node-key-file <FILE>      The peer key file, created when absent [default:
                                  network/secret_ed25519 in the chain's data directory]
      --node-key <KEY>            The peer key, 32 bytes of hex
      --keystore-path <PATH>      The keystore directory [default: keystore in the chain's
                                  data directory]
      --password <PASSWORD>       The keystore password
      --password-filename <PATH>  File holding the keystore password
  -l, --log <DIRECTIVES>...       Log filter directives, as RUST_LOG takes them
      --disable-log-color         Write log lines without terminal colour
  -h, --help                      Print help
  -V, --version                   Print version

Every other Substrate node option is accepted and named once at start, or refused with what to do.";

const BUILD: &str = "\
Print the chain specification.

Usage: shukuzo build-spec [--chain <CHAIN>] [--dev] [-d, --base-path <PATH>] [--raw]
                          [--disable-default-bootnode] [--node-key <KEY> | --node-key-file <FILE>]
                          [-l, --log <DIRECTIVES>...] [--disable-log-color] [-h, --help] [-V, --version]";

const KEY: &str = "\
Insert an authority key or generate a peer key.

Usage: shukuzo key insert --scheme <Sr25519|Ed25519|Ecdsa> --suri <URI> --key-type <TYPE>
                          [--keystore-path <PATH>] [--password <PASSWORD> | --password-filename <FILE>]
                          [-d, --base-path <PATH>] [OPTIONS]
       shukuzo key generate-node-key [-d, --base-path <PATH> | --default-base-path | --file <FILE>]
                                     [--bin] [OPTIONS]

Options: [--chain <CHAIN>] [--dev]
         [-l, --log <DIRECTIVES>...] [--disable-log-color] [-h, --help] [-V, --version]

Without a base path or file, generate-node-key writes the key to standard output.";

const PURGE: &str = "\
Remove a stopped chain's store and history. Use -y to skip confirmation.

Usage: shukuzo purge-chain [-y] [--chain <CHAIN>] [--dev] [-d, --base-path <PATH>]
                           [-l, --log <DIRECTIVES>...] [--disable-log-color] [-h, --help] [-V, --version]";

const QUERY: &str = "\
Run SQL against the running node; without SQL, read it at a prompt.

Usage: shukuzo query [OPTIONS] [SQL]

Options:
      --connect <URI>      The running node's Flight SQL URI [default: http://127.0.0.1:8815]
      --format <FORMAT>    table, json, csv or parquet [default: table]
      --output <PATH>      The file the rows are written to (required for parquet); standard output
                           otherwise
  -l, --log <DIRECTIVES>...
                           Log filter directives, as RUST_LOG takes them
      --disable-log-color  Write log lines without terminal colour
  -h, --help               Print help
  -V, --version            Print version";

const PROVE: &str = "\
Write a state proof from a stopped store.

Usage: shukuzo prove --output <PATH> --at <BLOCK> --key <KEY> [--trie <KEY>] [OPTIONS]
       shukuzo prove --output <PATH> --from <BLOCK> --to <BLOCK> --entry <ENTRY> [OPTIONS]

Options:
      --output <PATH>      The file the proof is written to
      --at <BLOCK>         The finalized block whose state a point proof reads
      --key <KEY>          A 0x-prefixed storage key; repeat for more keys
      --trie <KEY>         The 0x-prefixed key of the child trie the keys are in
      --from <BLOCK>       The first block whose changes an interval proof covers
      --to <BLOCK>         The last block whose changes an interval proof covers
      --entry <ENTRY>      A Pallet.Entry, 0x-prefixed child key or type path; repeat for more
  -d, --base-path <PATH>   The stopped store's data directory
      --chain <CHAIN>      finney, dev, local, or a chain spec file [default: finney]
  -l, --log <DIRECTIVES>...
                           Log filter directives, as RUST_LOG takes them
      --disable-log-color  Write log lines without terminal colour
  -h, --help               Print help
  -V, --version            Print version";

const VERIFY: &str = "\
Verify a state proof.

Usage: shukuzo verify [OPTIONS] <PROOF>

Options:
      --chain <CHAIN>      finney, dev, local, or a chain spec file [default: finney]
  -l, --log <DIRECTIVES>...
                           Log filter directives, as RUST_LOG takes them
      --disable-log-color  Write log lines without terminal colour
  -h, --help               Print help
  -V, --version            Print version";

const STATUS: &str = "\
Print the running node's chain and store.

Usage: shukuzo status [OPTIONS]

Options:
      --connect <URI>      The running node's HTTP JSON-RPC URI [default: http://127.0.0.1:9944]
  -l, --log <DIRECTIVES>...
                           Log filter directives, as RUST_LOG takes them
      --disable-log-color  Write log lines without terminal colour
  -h, --help               Print help
  -V, --version            Print version";

const CHECK_STORE: &str = "\
Check a stopped store's databases; exit status 0 when intact, 3 when redb repaired them.

Usage: shukuzo check-store [OPTIONS]

Options:
  -d, --base-path <PATH>   The stopped store's data directory
      --chain <CHAIN>      finney, dev, local, or a chain spec file [default: finney]
  -l, --log <DIRECTIVES>...
                           Log filter directives, as RUST_LOG takes them
      --disable-log-color  Write log lines without terminal colour
  -h, --help               Print help
  -V, --version            Print version";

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

const _: () = assert!(
    size_of::<Misuse>() == 5 * size_of::<usize>(),
    "a misuse occupies five words for a refusal's option and answer",
);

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
        let usage = self
            .usage
            .split("\n\n")
            .find(|part| part.starts_with("Usage:"))
            .expect("every help text has its Usage paragraph");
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
    /// Whether `argument` is an option, which ends the values before it.
    pub(crate) fn option(argument: &OsStr) -> bool {
        let bytes = argument.as_encoded_bytes();
        bytes.len() > 1 && bytes.first() == Some(&b'-')
    }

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
        self.misuse(Misuse::InvalidValue(Box::new(Invalid {
            option: String::from(option),
            value: value.to_os_string(),
            expected,
        })))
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
        let mut letters = text.strip_prefix('-').expect("an option begins with its dash").chars();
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

    /// The values of `option`: an inline value alone, or every argument up to the next option.
    pub(crate) fn values(
        &mut self,
        option: &str,
        inline: Option<&'arguments str>,
    ) -> Result<Vec<&'arguments OsStr>, UsageError> {
        if let Some(value) = inline {
            return Ok(vec![OsStr::new(value)]);
        }
        let mut values = vec![self.value(option, None)?];
        // Bound: Each pass takes one argument until the next option or the end of the list.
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

    /// The value of `option` as UTF-8 text.
    pub(crate) fn string(
        &mut self,
        option: &str,
        inline: Option<&'arguments str>,
    ) -> Result<&'arguments str, UsageError> {
        let value = self.value(option, inline)?;
        self.text(option, value)
    }

    fn port(
        &mut self,
        option: &str,
        inline: Option<&'arguments str>,
        slot: &mut Option<u16>,
    ) -> Result<(), UsageError> {
        let value = self.value(option, inline)?;
        let number = self.parsed(option, value, PORT)?;
        self.once(slot, option, number)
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
            log_directives(reader, &option, inline, &mut log.directives)?;
            Ok(Some(Common::Logged))
        }
        "disable-log-color" => {
            reader.flag(&option, inline)?;
            log.colored = false;
            Ok(Some(Common::Logged))
        }
        _ => Ok(None),
    }
}

/// Parses the comma-separated directives of one `-l`/`--log` occurrence.
fn log_directives<'arguments>(
    reader: &mut Reader<'arguments>,
    option: &str,
    inline: Option<&'arguments str>,
    directives: &mut Vec<Directive>,
) -> Result<(), UsageError> {
    for value in reader.values(option, inline)? {
        for directive in reader.text(option, value)?.split(',').filter(|part| !part.is_empty()) {
            let Ok(parsed) = directive.parse() else {
                return Err(reader.invalid(
                    option,
                    value,
                    "log filter directives, as RUST_LOG takes them",
                ));
            };
            directives.push(parsed);
        }
    }
    Ok(())
}

/// Parses one invocation, its program name first.
pub fn parse(arguments: &[OsString]) -> Result<Cli, UsageError> {
    let mut reader =
        Reader { arguments: arguments.get(1..).unwrap_or(&[]), next: 0, ended: false, usage: ROOT };
    let mut log = Log { directives: Vec::new(), colored: true };
    let mut root = Root::default();
    let mut decided = Vec::new();
    // Bound: Each pass reads a token until the first positional argument or the end of input.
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
            if name == "help" {
                return help(&mut reader, log);
            }
            return subcommand(&mut reader, name, log);
        }
        root.given = true;
        if !root.read(&mut reader, &token)? {
            decide(&mut reader, &token, &mut decided)?;
        }
    }
    Ok(cli(Command::Run(Box::new(root.run(&reader)?)), log, decided))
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

enum Worker {
    Always,
    Never,
    Authority,
}

/// The service command's options as given, each once.
#[derive(Default)]
struct Root {
    given: bool,
    dev: Option<()>,
    validator: Option<()>,
    no_grandpa: Option<()>,
    key: Option<&'static str>,
    force: Option<()>,
    sealing: Option<(Sealing, String)>,
    name: Option<String>,
    discover: Option<()>,
    no_mdns: Option<()>,
    worker: Option<Worker>,
    chain: Option<Chain>,
    base: Option<PathBuf>,
    tmp: Option<()>,
    states: Option<pruning::Mode>,
    blocks: Option<pruning::Mode>,
    rpc_external: Option<()>,
    rpc_methods: Option<RpcMethods>,
    rpc_max_connections: Option<NonZeroU32>,
    rpc_max_subscriptions_per_connection: Option<NonZeroU32>,
    warp_sync_checkpoint_rpc: Option<()>,
    cors: Option<Cors>,
    rate_limit: Option<NonZeroU32>,
    rate_limit_whitelisted_ips: Vec<IpNetwork>,
    rate_limit_trust_proxy_headers: Option<()>,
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
    allow_private_ip: Option<()>,
    no_private_ip: Option<()>,
    node_key_file: Option<PathBuf>,
    node_key: Option<String>,
    keystore_path: Option<PathBuf>,
    password: Option<SecretString>,
    password_filename: Option<PathBuf>,
    sync: Option<SyncMode>,
    query_memory: Option<usize>,
}

/// sc-cli rejects a name of this many characters or more.
const MAX_NAME_CHARS: usize = 64;
const PORT: &str = "a port from 0 to 65535";
const ADDRESS: &str = "a multiaddress";
const PEER: &str = "a multiaddress ending in /p2p/<peer id>";
const CIDR: &str = "an IP network in CIDR notation";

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
            "dev" | "validator" | "no-grandpa" | "force-authoring" | "discover-local"
            | "no-mdns" => {
                reader.flag(&option, inline)?;
                let slot = match name {
                    "dev" => &mut self.dev,
                    "validator" => &mut self.validator,
                    "no-grandpa" => &mut self.no_grandpa,
                    "force-authoring" => &mut self.force,
                    "discover-local" => &mut self.discover,
                    _ => &mut self.no_mdns,
                };
                reader.once(slot, &option, ())?;
            }
            "sealing" => {
                let value = reader.value(&option, inline)?;
                let text = reader.text(&option, value)?;
                let mode = match text.to_ascii_lowercase().as_str() {
                    "manual" => Sealing::Manual,
                    "instant" => Sealing::Instant,
                    _ => Sealing::Interval(reader.parsed(
                        &option,
                        value,
                        "manual, instant or a positive interval in milliseconds",
                    )?),
                };
                reader.once(&mut self.sealing, &option, (mode, String::from(text)))?;
            }
            "offchain-worker" => {
                let value = reader.value(&option, inline)?;
                let mode = match reader.text(&option, value)?.to_ascii_lowercase().as_str() {
                    "always" => Worker::Always,
                    "never" => Worker::Never,
                    "when-authority" => Worker::Authority,
                    _ => {
                        return Err(reader.invalid(
                            &option,
                            value,
                            "always, never or when-authority",
                        ));
                    }
                };
                reader.once(&mut self.worker, &option, mode)?;
            }
            "name" => {
                let value = reader.string(&option, inline)?;
                let invalid = value.contains(['\\', '.', '@'])
                    || value.starts_with("http:")
                    || value.starts_with("https:");
                if invalid || value.is_empty() || value.chars().count() >= MAX_NAME_CHARS {
                    return Err(reader.invalid(&option, value.as_ref(), "a node name of 1 to 63 characters without dots, at signs, backslashes or URLs"));
                }
                reader.once(&mut self.name, &option, String::from(value))?;
            }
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
            "enable-warp-sync-checkpoint-rpc" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.warp_sync_checkpoint_rpc, &option, ())?;
            }
            "rpc-methods" => {
                let value = reader.value(&option, inline)?;
                let Ok(methods) = reader.text(&option, value)?.to_ascii_lowercase().parse() else {
                    return Err(reader.invalid(&option, value, "auto, safe or unsafe"));
                };
                reader.once(&mut self.rpc_methods, &option, methods)?;
            }
            "rpc-cors" => {
                let value = reader.string(&option, inline)?;
                let cors = if value.split(',').any(|origin| matches!(origin, "all" | "*")) {
                    Cors::All
                } else {
                    Cors::Listed(value.split(',').map(String::from).collect())
                };
                reader.once(&mut self.cors, &option, cors)?;
            }
            "rpc-max-connections" => {
                let value = reader.value(&option, inline)?;
                let limit = reader.parsed(&option, value, "a positive number")?;
                reader.once(&mut self.rpc_max_connections, &option, limit)?;
            }
            "rpc-max-subscriptions-per-connection" => {
                let value = reader.value(&option, inline)?;
                let limit = reader.parsed(&option, value, "a positive number")?;
                reader.once(&mut self.rpc_max_subscriptions_per_connection, &option, limit)?;
            }
            "rpc-rate-limit" => {
                let value = reader.value(&option, inline)?;
                let limit = reader.parsed(&option, value, "a positive number")?;
                reader.once(&mut self.rate_limit, &option, limit)?;
            }
            "rpc-rate-limit-whitelisted-ips" => {
                for value in reader.values(&option, inline)? {
                    self.rate_limit_whitelisted_ips.push(reader.parsed(&option, value, CIDR)?);
                }
            }
            "rpc-rate-limit-trust-proxy-headers" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.rate_limit_trust_proxy_headers, &option, ())?;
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
            "allow-private-ip" | "allow-private-ipv4" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.allow_private_ip, &option, ())?;
            }
            "no-private-ip" | "no-private-ipv4" => {
                reader.flag(&option, inline)?;
                reader.once(&mut self.no_private_ip, &option, ())?;
            }
            "port" => reader.port(&option, inline, &mut self.port)?,
            "rpc-port" => reader.port(&option, inline, &mut self.rpc_port)?,
            "flight-port" => reader.port(&option, inline, &mut self.flight_port)?,
            "prometheus-port" => reader.port(&option, inline, &mut self.prometheus_port)?,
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
            "keystore-path" => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.keystore_path, &option, path)?;
            }
            "password" => {
                let password = SecretString::new(String::from(reader.string(&option, inline)?));
                reader.once(&mut self.password, &option, password)?;
            }
            "password-filename" => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.password_filename, &option, path)?;
            }
            "sync" => {
                let value = reader.value(&option, inline)?;
                let sync = match reader.text(&option, value)?.to_ascii_lowercase().as_str() {
                    "full" => SyncMode::Full,
                    "warp" => SyncMode::Warp,
                    _ => return Err(reader.invalid(&option, value, "full or warp")),
                };
                reader.once(&mut self.sync, &option, sync)?;
            }
            "query-memory" => {
                let value = reader.value(&option, inline)?;
                let text = reader.text(&option, value)?;
                let Some(bytes) = parse_bytes(text) else {
                    return Err(reader.invalid(
                        &option,
                        value,
                        "a positive byte count, optionally ending in K, M, G, T, KiB, MiB, GiB or TiB",
                    ));
                };
                reader.once(&mut self.query_memory, &option, bytes)?;
            }
            _ => {
                let key = match name {
                    "alice" => "Alice",
                    "bob" => "Bob",
                    "charlie" => "Charlie",
                    "dave" => "Dave",
                    "eve" => "Eve",
                    "ferdie" => "Ferdie",
                    "one" => "One",
                    "two" => "Two",
                    _ => return Ok(false),
                };
                reader.flag(&option, inline)?;
                if self.key.is_some() {
                    return Err(reader.misuse(Misuse::Refused {
                        option,
                        answer: "only one development key can be selected",
                    }));
                }
                self.key = Some(key);
            }
        }
        Ok(true)
    }

    /// The ports these options state, refusing `--port` with `--listen-addr`.
    fn ports(&self, reader: &Reader<'_>) -> Result<crate::cli::Ports, UsageError> {
        if self.port.is_some() && !self.listen.is_empty() {
            return Err(
                reader.misuse(Misuse::Conflict { first: "--port", second: "--listen-addr" })
            );
        }
        Ok(crate::cli::Ports {
            p2p: self.port,
            rpc: self.rpc_port.unwrap_or(Run::DEFAULT.ports.rpc),
            flight: self.flight_port,
            prometheus: self.prometheus_port,
        })
    }

    fn private_ip(&self, reader: &Reader<'_>) -> Result<Option<bool>, UsageError> {
        Ok(match (self.allow_private_ip, self.no_private_ip) {
            (Some(()), Some(())) => {
                return Err(reader.misuse(Misuse::Conflict {
                    first: "--allow-private-ip",
                    second: "--no-private-ip",
                }));
            }
            (Some(()), None) => Some(true),
            (None, Some(())) => Some(false),
            (None, None) if self.dev.is_some() => Some(true),
            (None, None) => None,
        })
    }

    /// The service command these options state.
    fn run(self, reader: &Reader<'_>) -> Result<Run, UsageError> {
        let (ports, private_ip) = (self.ports(reader)?, self.private_ip(reader)?);
        let dev = self.dev.is_some();
        let dev_key = if dev && self.key.is_none() { Some("Alice") } else { self.key };
        let base = match (self.base, self.tmp) {
            (Some(_), Some(())) => {
                return Err(
                    reader.misuse(Misuse::Conflict { first: "--base-path", second: "--tmp" })
                );
            }
            (Some(path), None) => Directory::Path(path),
            (None, Some(())) => Directory::Temporary,
            (None, None) if dev => Directory::Temporary,
            (None, None) => Directory::Default,
        };
        let (node_key, password) = (
            node_key(self.node_key_file, self.node_key, reader)?,
            password(self.password, self.password_filename, reader)?,
        );
        Ok(Run {
            chain: self.chain.unwrap_or(if dev { Chain::Dev } else { Chain::Finney }),
            base,
            pruning: pruning::Retention { states: self.states, blocks: self.blocks },
            rpc: exposed(self.rpc_external),
            rpc_methods: self.rpc_methods.unwrap_or(Run::DEFAULT.rpc_methods),
            rpc_max_connections: self.rpc_max_connections,
            rpc_max_subscriptions_per_connection: self
                .rpc_max_subscriptions_per_connection
                .map(NonZeroU32::get)
                .unwrap_or(Run::DEFAULT.rpc_max_subscriptions_per_connection),
            warp_sync_checkpoint_rpc: self.warp_sync_checkpoint_rpc,
            cors: if dev && self.cors.is_none() { Some(Cors::All) } else { self.cors },
            rate_limit: RateLimit {
                calls_per_minute: self.rate_limit,
                whitelisted_ips: self.rate_limit_whitelisted_ips,
                trust_proxy_headers: self.rate_limit_trust_proxy_headers.is_some(),
            },
            prometheus: exposed(self.prometheus_external),
            metrics: if self.no_prometheus.is_some() { Metrics::Off } else { Metrics::Served },
            ports,
            listen: self.listen,
            public: self.public,
            bootnodes: self.bootnodes,
            reserved: self.reserved,
            peers: if self.reserved_only.is_some() { Peers::Reserved } else { Peers::Any },
            node_key,
            keystore: Keystore { path: self.keystore_path, password },
            sync: self.sync,
            private_ip,
            validator: self.validator.is_some(),
            dev_key,
            grandpa: if self.no_grandpa.is_some() { Grandpa::Disabled } else { Grandpa::Enabled },
            force_authoring: dev || self.force.is_some(),
            sealing: self.sealing,
            name: self.name,
            discovery: if dev || self.discover.is_some() {
                Discovery::Local
            } else {
                Discovery::Global
            },
            mdns: !dev && self.no_mdns.is_none(),
            offchain_worker: match self.worker {
                Some(Worker::Always) => Some(true),
                Some(Worker::Never) => Some(false),
                Some(Worker::Authority) | None => None,
            },
            query_memory: self.query_memory,
        })
    }
}

/// Parses a positive byte count, optionally suffixed with `K`, `M`, `G`, `T`, `KiB`, `MiB`, `GiB`
/// or `TiB`.
fn parse_bytes(text: &str) -> Option<usize> {
    let text = text.trim_ascii();
    let split = text.find(|ch| !char::is_ascii_digit(&ch)).unwrap_or(text.len());
    let (digits, suffix) = text.split_at_checked(split)?;
    if digits.is_empty() {
        return None;
    }
    let count = digits.parse::<usize>().ok()?;
    let unit: usize = match suffix.to_ascii_lowercase().as_str() {
        "" => 1,
        "k" | "kib" => 1 << 10,
        "m" | "mib" => 1 << 20,
        "g" | "gib" => 1 << 30,
        "t" | "tib" => 1_usize.checked_shl(40)?,
        _ => return None,
    };
    let bytes = count.checked_mul(unit)?;
    if bytes > 0 { Some(bytes) } else { None }
}

fn node_key(
    file: Option<PathBuf>,
    key: Option<String>,
    reader: &Reader<'_>,
) -> Result<NodeKey, UsageError> {
    Ok(match (file, key) {
        (Some(_), Some(_)) => {
            return Err(
                reader.misuse(Misuse::Conflict { first: "--node-key-file", second: "--node-key" })
            );
        }
        (Some(path), None) => NodeKey::File(path),
        (None, Some(key)) => NodeKey::Secret(key),
        (None, None) => NodeKey::Default,
    })
}

/// The keystore password: `--password` and `--password-filename` exclude each other.
fn password(
    given: Option<SecretString>,
    filename: Option<PathBuf>,
    reader: &Reader<'_>,
) -> Result<Password, UsageError> {
    match (given, filename) {
        (Some(_), Some(_)) => {
            Err(reader
                .misuse(Misuse::Conflict { first: "--password", second: "--password-filename" }))
        }
        (Some(secret), None) => Ok(Password::Given(secret)),
        (None, Some(path)) => Ok(Password::File(path)),
        (None, None) => Ok(Password::None),
    }
}

/// The interfaces a listener binds: every one where its `--*-external` was given.
const fn exposed(given: Option<()>) -> Interfaces {
    match given {
        Some(()) => Interfaces::All,
        None => Interfaces::Localhost,
    }
}

/// A built-in preset or a chain spec file.
fn chain(value: &OsStr) -> Chain {
    match value.to_str() {
        Some("finney") => Chain::Finney,
        Some("dev") => Chain::Dev,
        Some("local") => Chain::Local,
        _ => Chain::File(PathBuf::from(value)),
    }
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

    fn location(self) -> Location {
        Location { chain: self.chain.unwrap_or(Run::DEFAULT.chain), base: self.base }
    }
}

/// The subcommands.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Build,
    Key,
    Purge,
    Query,
    Prove,
    Verify,
    Status,
    CheckStore,
}

impl Kind {
    fn named(name: &OsStr) -> Option<Self> {
        Some(match name.to_str()? {
            "build-spec" => Self::Build,
            "key" => Self::Key,
            "purge-chain" => Self::Purge,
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
            Self::Build => BUILD,
            Self::Key => KEY,
            Self::Purge => PURGE,
            Self::Query => QUERY,
            Self::Prove => PROVE,
            Self::Verify => VERIFY,
            Self::Status => STATUS,
            Self::CheckStore => CHECK_STORE,
        }
    }
}

/// Reads `help [COMMAND]`.
fn help(reader: &mut Reader<'_>, log: Log) -> Result<Cli, UsageError> {
    let usage = match reader.token()? {
        None => ROOT,
        Some(Token::Positional(name)) => match Kind::named(name) {
            Some(kind) => kind.usage(),
            None => return Err(reader.misuse(Misuse::Unexpected(name.to_os_string()))),
        },
        Some(token) => return Err(reader.misuse(Misuse::Unexpected(given(&token)))),
    };
    if let Some(extra) = reader.token()? {
        return Err(reader.misuse(Misuse::Unexpected(given(&extra))));
    }
    Ok(cli(Command::Help(usage), log, Vec::new()))
}

fn subcommand(reader: &mut Reader<'_>, name: &OsStr, mut log: Log) -> Result<Cli, UsageError> {
    let Some(kind) = Kind::named(name) else {
        return Err(reader.misuse(Misuse::Unexpected(name.to_os_string())));
    };
    reader.usage = kind.usage();
    let mut command = Subcommand::new(kind);
    // Bound: Each pass consumes a token until the subcommand runs out of arguments.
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
    root: Root,
    maintenance: crate::cli::maintenance::Arguments,
    store: Store,
    positional: Vec<OsString>,
    connect: Option<url::Url>,
    format: Option<Format>,
    output: Option<PathBuf>,
    scope: crate::cli::proof::Arguments,
}

impl Subcommand {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            root: Root::default(),
            maintenance: crate::cli::maintenance::Arguments::default(),
            store: Store::default(),
            positional: Vec::new(),
            connect: None,
            format: None,
            output: None,
            scope: crate::cli::proof::Arguments::default(),
        }
    }

    /// Reads the option `token` names where this subcommand takes it.
    fn read<'arguments>(
        &mut self,
        reader: &mut Reader<'arguments>,
        token: &Token<'arguments>,
    ) -> Result<bool, UsageError> {
        let kind = self.kind;
        if matches!(kind, Kind::Build | Kind::Key | Kind::Purge) {
            let shared = match *token {
                Token::Long { name: "chain" | "base-path" | "dev", value: _ }
                | Token::Short { letter: 'd', value: _ } => true,
                Token::Long { name: "node-key" | "node-key-file", value: _ } => kind == Kind::Build,
                Token::Long {
                    name: "keystore-path" | "password" | "password-filename",
                    value: _,
                } => self.maintenance.insert(),
                Token::Long { name: _, value: _ }
                | Token::Short { letter: _, value: _ }
                | Token::Positional(_) => false,
            };
            return if shared {
                self.root.read(reader, token)
            } else {
                self.maintenance.read(reader, token, kind)
            };
        }
        let store = matches!(kind, Kind::Prove | Kind::CheckStore)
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
                let uri = value.to_str().and_then(|text| url::Url::parse(text).ok());
                let Some(uri) = uri.filter(|uri| {
                    uri.scheme() == "http" && uri.username().is_empty() && uri.password().is_none()
                }) else {
                    let answer = if kind == Kind::Query {
                        "expected an HTTP Flight SQL URI without user information"
                    } else {
                        "expected an HTTP JSON-RPC URI without user information"
                    };
                    return Err(reader.misuse(Misuse::Refused { option, answer }));
                };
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
            (Kind::Prove, _) => return self.scope.read(reader, &option, name, inline),
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn command(mut self, reader: &Reader<'_>) -> Result<Command, UsageError> {
        if self.kind != Kind::Query
            && let Some(extra) = self.positional.get(usize::from(self.kind == Kind::Verify))
        {
            return Err(reader.misuse(Misuse::Unexpected(extra.clone())));
        }
        Ok(match self.kind {
            Kind::Build | Kind::Key | Kind::Purge => {
                let base = self.root.base.take();
                let run = self.root.run(reader)?;
                let location = Location { chain: run.chain, base };
                let action = self.maintenance.action(
                    reader,
                    self.kind,
                    location.base.as_deref(),
                    run.node_key,
                    run.keystore,
                )?;
                Command::Maintain { location, action }
            }
            Kind::Prove => {
                let Some(output) = self.output else {
                    return Err(reader.misuse(Misuse::Missing("--output")));
                };
                let scope = self.scope.scope().map_err(|misuse| reader.misuse(misuse))?;
                Command::Prove(crate::cli::proof::Prove {
                    location: self.store.location(),
                    scope,
                    output,
                })
            }
            Kind::Verify => {
                let Some(proof) = self.positional.pop() else {
                    return Err(reader.misuse(Misuse::Missing("<PROOF>")));
                };
                Command::Verify(crate::cli::proof::Verify {
                    chain: self.store.chain.unwrap_or(Run::DEFAULT.chain),
                    proof: PathBuf::from(proof),
                })
            }
            Kind::Status => {
                let uri = match self.connect {
                    Some(uri) => uri,
                    None => status::default_uri(),
                };
                Command::Status(status::Status { uri })
            }
            Kind::Query => Command::Query(self.query(reader)?),
            Kind::CheckStore => Command::CheckStore(self.store.location()),
        })
    }

    fn query(self, reader: &Reader<'_>) -> Result<query::Query, UsageError> {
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
        if format == Format::Parquet && self.output.is_none() {
            return Err(reader
                .misuse(Misuse::Requires { option: "--format parquet", required: "--output" }));
        }
        if sql.is_none() && (self.format.is_some() || self.output.is_some()) {
            return Err(
                reader.misuse(Misuse::Requires { option: "--format or --output", required: "SQL" })
            );
        }
        let uri = match self.connect {
            Some(uri) => uri,
            None => query::default_uri(),
        };
        Ok(query::Query { uri, sql, format, output: self.output })
    }
}

#[cfg(test)]
mod tests;
