use core::num::NonZeroU32;
use std::ffi::OsString;

use sc_network::config::SyncMode;
use sc_service::config::{IpNetwork, RpcMethods};
use shukuzo_store::pruning::Count;
use sp_core::crypto::ExposeSecret as _;

use crate::cli::options::{self, Decided, Misuse, Takes, UsageError};
use crate::cli::pruning::{Existence, Mode, Retention};
use crate::cli::{
    Chain, Cli, Command, Cors, Directory, Interfaces, Metrics, NodeKey, Password, Peers, RateLimit,
    Run,
};
#[cfg(unix)]
use std::os::unix::ffi::OsStringExt as _;

fn parsed(arguments: &[&str]) -> Result<Cli, UsageError> {
    let mut line = vec![OsString::from("shukuzo")];
    line.extend(arguments.iter().map(OsString::from));
    options::parse(&line)
}

fn run(arguments: &[&str]) -> Run {
    match parsed(arguments).unwrap().command {
        Command::Run(run) => *run,
        other => panic!("the service command, not {other:?}"),
    }
}

fn misuse(arguments: &[&str]) -> Misuse {
    *parsed(arguments).unwrap_err().misuse
}

#[test]
fn a_bare_command_follows_finney_with_the_node_defaults() {
    let cli = parsed(&[]).unwrap();
    assert_eq!(cli.decided, Vec::<&str>::new());
    assert_eq!(cli.log.directives, Vec::<tracing_subscriber::filter::Directive>::new());
    assert!(cli.log.colored);
    let Command::Run(run) = cli.command else { panic!("the service command") };
    let defaults = Run::DEFAULT;
    assert_eq!(run.chain, Chain::Finney);
    assert_eq!(run.base, Directory::Default);
    assert_eq!(run.pruning, Retention::default());
    assert_eq!((run.rpc, run.prometheus), (Interfaces::Localhost, Interfaces::Localhost));
    assert!(matches!(run.rpc_methods, RpcMethods::Auto));
    assert_eq!(run.rpc_max_connections, None);
    assert_eq!(run.rpc_max_subscriptions_per_connection, 10_000);
    assert_eq!(run.cors, None);
    assert_eq!(run.rate_limit.calls_per_minute, None);
    assert_eq!(run.rate_limit.whitelisted_ips, Vec::<IpNetwork>::new());
    assert!(!run.rate_limit.trust_proxy_headers);
    assert_eq!(run.metrics, Metrics::Served);
    assert_eq!(run.ports, defaults.ports);
    assert_eq!((run.ports.p2p, run.ports.rpc, run.ports.prometheus), (None, 9944, None));
    assert_eq!(run.ports.flight, None);
    assert_eq!(run.peers, Peers::Any);
    assert_eq!(run.node_key, NodeKey::Default);
    assert!(run.keystore.path.is_none());
    assert!(matches!(run.keystore.password, Password::None));
    assert_eq!(run.sync, None);
    assert_eq!(run.private_ip, None);
}

#[test]
fn every_fact_option_is_read_in_each_spelling() {
    let run = run(&[
        "--chain=raw.json",
        "-d",
        "/data",
        "--pruning",
        "archive-canonical",
        "--keep-blocks=1000",
        "--unsafe-rpc-external",
        "--rpc-methods=Safe",
        "--rpc-max-connections",
        "250",
        "--rpc-cors",
        "a,b",
        "--rpc-rate-limit",
        "10",
        "--rpc-rate-limit-whitelisted-ips",
        "10.0.0.0/8",
        "192.168.0.0/16",
        "--rpc-rate-limit-trust-proxy-headers",
        "--prometheus-external",
        "--port",
        "1",
        "--rpc-port=2",
        "--flight-port",
        "3",
        "--prometheus-port",
        "4",
        "--public-addr",
        "/dns/node.example/tcp/5",
        "--bootnodes",
        "/ip4/1.2.3.4/tcp/30333/p2p/12D3KooWEyoppNCUx8Yx66oV9fJnriXwCcXwDDUA2kj6vnc6iDEp",
        "--reserved-nodes=/ip4/1.2.3.5/tcp/30333/p2p/12D3KooWEyoppNCUx8Yx66oV9fJnriXwCcXwDDUA2kj6vnc6iDEp",
        "--reserved-only",
        "--node-key-file",
        "/data/key",
        "--keystore-path",
        "/data/keys",
        "--password",
        "secret",
        "--sync",
        "WARP",
        "--no-private-ipv4",
    ]);
    assert_eq!(run.chain, Chain::File("raw.json".into()));
    assert_eq!(run.base, Directory::Path("/data".into()));
    assert_eq!(
        run.pruning,
        Retention {
            states: Some(Mode::ArchiveCanonical),
            blocks: Some(Mode::Last(1000.try_into().unwrap()))
        }
    );
    assert_eq!((run.rpc, run.prometheus), (Interfaces::All, Interfaces::All));
    assert!(matches!(run.rpc_methods, RpcMethods::Safe));
    assert_eq!(run.rpc_max_connections, NonZeroU32::new(250));
    assert_eq!(run.cors, Some(Cors::Listed(vec![String::from("a"), String::from("b")])));
    assert_eq!(
        run.rate_limit,
        RateLimit {
            calls_per_minute: NonZeroU32::new(10),
            whitelisted_ips: vec![
                "10.0.0.0/8".parse::<IpNetwork>().unwrap(),
                "192.168.0.0/16".parse::<IpNetwork>().unwrap(),
            ],
            trust_proxy_headers: true,
        }
    );
    assert_eq!(
        (run.ports.p2p, run.ports.rpc, run.ports.flight, run.ports.prometheus),
        (Some(1), 2, Some(3), Some(4))
    );
    assert_eq!(run.public.len(), 1);
    assert_eq!((run.bootnodes.len(), run.reserved.len()), (1, 1));
    assert_eq!(run.peers, Peers::Reserved);
    assert_eq!(run.node_key, NodeKey::File("/data/key".into()));
    assert_eq!(run.keystore.path, Some("/data/keys".into()));
    assert!(
        matches!(&run.keystore.password, Password::Given(secret) if secret.expose_secret() == "secret")
    );
    assert_eq!(format!("{:?}", run.keystore.password), "Password(<redacted>)");
    assert_eq!(run.sync, Some(SyncMode::Warp));
    assert_eq!(run.private_ip, Some(false));

    let second = self::run(&[
        "--tmp",
        "--no-prometheus",
        "--listen-addr",
        "/ip4/0.0.0.0/tcp/5",
        "/ip6/::/tcp/5",
        "--rpc-methods",
        "UNSAFE",
        "--rpc-max-connections=500",
        "--rpc-max-subscriptions-per-connection=17",
        "--rpc-cors",
        "all",
        "--rpc-rate-limit=20",
        "--rpc-rate-limit-whitelisted-ips=::1/128",
        "--password-filename=/data/pass",
        "--sync=Full",
        "--allow-private-ipv4",
    ]);
    assert_eq!(second.base, Directory::Temporary);
    assert_eq!(second.metrics, Metrics::Off);
    assert_eq!(second.listen.len(), 2);
    assert!(matches!(second.rpc_methods, RpcMethods::Unsafe));
    assert_eq!(second.rpc_max_connections, NonZeroU32::new(500));
    assert_eq!(second.rpc_max_subscriptions_per_connection, 17);
    assert_eq!(second.cors, Some(Cors::All));
    assert_eq!(second.rate_limit.calls_per_minute, NonZeroU32::new(20));
    assert_eq!(second.rate_limit.whitelisted_ips, vec!["::1/128".parse::<IpNetwork>().unwrap()]);
    assert!(!second.rate_limit.trust_proxy_headers);
    assert!(
        matches!(&second.keystore.password, Password::File(path) if path == std::path::Path::new("/data/pass"))
    );
    assert_eq!(second.sync, Some(SyncMode::Full));
    assert_eq!(second.private_ip, Some(true));
    assert_eq!(self::run(&["--rpc-cors", "*"]).cors, Some(Cors::All));
    assert_eq!(self::run(&["--allow-private-ip"]).private_ip, Some(true));
    assert_eq!(self::run(&["--no-private-ip"]).private_ip, Some(false));
    assert_eq!(self::run(&["--node-key", "0x01"]).node_key, NodeKey::Secret(String::from("0x01")));
    assert_eq!(self::run(&["--chain", "finney"]).chain, Chain::Finney);
    assert!(
        matches!(misuse(&["--sync", "fast"]), Misuse::InvalidValue(invalid) if invalid.expected == "full or warp")
    );
    assert!(
        matches!(misuse(&["--sync", "fast-unsafe"]), Misuse::InvalidValue(invalid) if invalid.expected == "full or warp")
    );
    assert!(matches!(misuse(&["--rpc-methods", "none"]), Misuse::InvalidValue(_)));
    assert!(matches!(misuse(&["--rpc-max-connections", "0"]), Misuse::InvalidValue(_)));
    assert!(matches!(
        misuse(&["--rpc-max-subscriptions-per-connection", "0"]),
        Misuse::InvalidValue(_)
    ));
    assert!(matches!(misuse(&["--rpc-rate-limit", "0"]), Misuse::InvalidValue(_)));
    assert!(matches!(
        misuse(&["--rpc-rate-limit-whitelisted-ips", "1.2.3.4"]),
        Misuse::InvalidValue(_)
    ));
}

#[test]
fn a_decided_option_is_accepted_with_its_values_and_named_once() {
    let cli = parsed(&[
        "--name",
        "my-node",
        "--db-cache=1024",
        "--in-peers=16",
        "--db-cache=1",
        "--max-past-logs=500",
        "--history-backfill",
        "keep",
        "--no-telemetry",
        "--port",
        "30334",
        "--warm-up-trie-cache",
        "--rpc-port",
        "2",
        "--warm-up-trie-cache=blocking",
        "--execution",
        "native",
        "--discover-local",
    ])
    .unwrap();
    assert_eq!(
        cli.decided,
        [
            "db-cache",
            "in-peers",
            "max-past-logs",
            "history-backfill",
            "no-telemetry",
            "warm-up-trie-cache",
            "execution",
        ]
    );
    let Command::Run(run) = cli.command else { panic!("the service command") };
    assert_eq!((run.ports.p2p, run.ports.rpc), (Some(30334), 2));
    assert_eq!(misuse(&["--execution"]), Misuse::MissingValue(String::from("--execution")));
    assert_eq!(misuse(&["--no-mdns=yes"]), Misuse::UnexpectedValue(String::from("--no-mdns")));
}

#[test]
fn a_refused_option_names_the_one_action_on_shukuzo() {
    assert!(
        matches!(misuse(&["--enable-dev-signer"]), Misuse::Refused { answer, option: _ } if answer.contains("eth_sendRawTransaction"))
    );
    assert!(matches!(
        misuse(&["--wasm-runtime-overrides", "/overrides"]),
        Misuse::Refused { option: _, answer: _ }
    ));
    assert!(matches!(
        misuse(&["--experimental-rpc-endpoint", "listen-addr=127.0.0.1:9944"]),
        Misuse::Refused { option: _, answer: _ }
    ));
    assert_eq!(
        misuse(&["--password-interactive"]),
        Misuse::Refused {
            option: String::from("--password-interactive"),
            answer: "Shukuzo asks for no password at a prompt; give it with --password-filename",
        }
    );
}

#[test]
fn no_text_names_another_node() {
    for &Decided { name, takes: _, refusal } in options::DECIDED {
        let Some(refusal) = refusal else { continue };
        let lower = refusal.to_lowercase();
        assert!(!lower.contains("subtensor") && !lower.contains("stock"), "{name}: {refusal}");
    }
}

#[test]
fn archive_is_read_as_archive_canonical_and_said_so() {
    let run = run(&["--state-pruning", "archive", "--blocks-pruning", "archive-canonical"]);
    assert!(run.pruning.archive());
    let request = crate::cli::pruning::parse(run.pruning, Existence::New);
    assert_eq!((request.states, request.blocks), (Count::All, Count::All));
    assert!(!run_pruning(&["--state-pruning=archive-canonical"]).archive());
    assert!(matches!(misuse(&["--state-pruning", "all"]), Misuse::InvalidValue(_)));
    assert!(matches!(misuse(&["--blocks-pruning", "0"]), Misuse::InvalidValue(_)));
}

fn run_pruning(arguments: &[&str]) -> Retention {
    run(arguments).pruning
}

#[test]
fn an_option_given_twice_is_refused_where_it_states_one_fact() {
    assert_eq!(misuse(&["--port", "1", "--port", "2"]), Misuse::Duplicate(String::from("--port")));
    assert_eq!(
        misuse(&["--state-pruning", "1", "--pruning", "2"]),
        Misuse::Duplicate(String::from("--pruning"))
    );
    assert_eq!(
        misuse(&["-d", "/a", "--tmp"]),
        Misuse::Conflict { first: "--base-path", second: "--tmp" }
    );
    assert_eq!(
        misuse(&["--node-key-file", "/k", "--node-key", "01"]),
        Misuse::Conflict { first: "--node-key-file", second: "--node-key" }
    );
    assert_eq!(
        misuse(&["--port", "1", "--listen-addr", "/ip4/127.0.0.1/tcp/0/ws"]),
        Misuse::Conflict { first: "--port", second: "--listen-addr" }
    );
    assert_eq!(
        misuse(&["--password", "a", "--password-filename", "f"]),
        Misuse::Conflict { first: "--password", second: "--password-filename" }
    );
    assert_eq!(
        misuse(&["--allow-private-ip", "--no-private-ip"]),
        Misuse::Conflict { first: "--allow-private-ip", second: "--no-private-ip" }
    );
    assert_eq!(
        misuse(&["--allow-private-ipv4", "--no-private-ipv4"]),
        Misuse::Conflict { first: "--allow-private-ip", second: "--no-private-ip" }
    );
}

#[test]
fn a_subcommand_comes_first() {
    let unexpected = |word: &str| Misuse::Unexpected(OsString::from(word));
    assert_eq!(misuse(&["--port", "1", "query"]), unexpected("query"));
    assert_eq!(misuse(&["--name", "x", "status"]), unexpected("status"));
    assert_eq!(misuse(&["status", "--port", "1"]), unexpected("--port"));
    for word in ["serve", "-x"] {
        assert_eq!(misuse(&[word]), unexpected(word));
    }
    for option in ["--state-prunning", "--sealng", "--blocks-per-file", "--history-executions"] {
        assert_eq!(misuse(&[option, "1"]), unexpected(option));
    }
    assert_eq!(misuse(&["--history-executions=1"]), unexpected("--history-executions"));
}

#[test]
fn help_and_version_are_answered_by_every_command() {
    let Command::Help(root) = parsed(&["--help"]).unwrap().command else { panic!("root help") };
    assert!(root.contains("Usage: shukuzo [OPTIONS]"), "{root}");
    assert!(!root.contains("--history-executions"));
    assert!(root.contains("  help         Print this help or a command's"), "{root}");
    assert!(matches!(parsed(&["-h"]).unwrap().command, Command::Help(usage) if usage == root));
    assert!(matches!(parsed(&["help"]).unwrap().command, Command::Help(usage) if usage == root));
    assert!(matches!(parsed(&["-V"]).unwrap().command, Command::Version));
    for subcommand in ["query", "prove", "verify", "status", "check-store"] {
        let Command::Help(usage) = parsed(&[subcommand, "--help"]).unwrap().command else {
            panic!("{subcommand} help")
        };
        assert!(usage.contains(&format!("Usage: shukuzo {subcommand}")), "{usage}");
        assert!(usage.contains("-V, --version"), "{usage}");
        assert!(usage.contains("Log filter directives, as RUST_LOG takes them"), "{usage}");
        assert!(
            matches!(parsed(&["help", subcommand]).unwrap().command, Command::Help(text) if text == usage),
            "{subcommand}"
        );
        assert!(matches!(parsed(&[subcommand, "-V"]).unwrap().command, Command::Version));
    }
    let Command::Help(prove) = parsed(&["prove", "--help"]).unwrap().command else {
        panic!("prove help")
    };
    assert!(prove.contains("--key <KEY> [--trie <KEY>]"), "{prove}");
    assert!(prove.contains("--entry <ENTRY> [OPTIONS]"), "{prove}");
    assert_eq!(misuse(&["help", "nope"]), Misuse::Unexpected(OsString::from("nope")));
    assert_eq!(misuse(&["help", "query", "x"]), Misuse::Unexpected(OsString::from("x")));
}

#[test]
fn log_options_are_read_by_every_command() {
    let directives =
        |cli: &Cli| cli.log.directives.iter().map(ToString::to_string).collect::<Vec<_>>();
    let cli = parsed(&["-l", "sync=debug", "rpc=trace"]).unwrap();
    assert_eq!(directives(&cli), ["sync=debug", "rpc=trace"]);
    assert!(cli.log.colored);
    let cli = parsed(&["status", "--log", "info"]).unwrap();
    assert_eq!(directives(&cli), ["info"]);
    let cli = parsed(&["-l=shukuzo=debug", "status"]).unwrap();
    assert!(matches!(cli.command, Command::Status(_)));
    assert_eq!(directives(&cli), ["shukuzo=debug"]);
    let cli = parsed(&["query", "-lx", "SELECT 1"]).unwrap();
    assert!(
        matches!(&cli.command, Command::Query(query) if query.sql.as_deref() == Some("SELECT 1"))
    );
    assert_eq!(directives(&cli).len(), 1);
    let cli = parsed(&["verify", "-lx", "p.proof"]).unwrap();
    assert!(
        matches!(&cli.command, Command::Verify(verify) if verify.proof == std::path::Path::new("p.proof"))
    );
    assert!(matches!(
        misuse(&["--log", "shukuzo=invalid"]),
        Misuse::InvalidValue(invalid)
            if invalid.option == "--log"
                && invalid.value == "shukuzo=invalid"
                && invalid.expected == "log filter directives, as RUST_LOG takes them"
    ));
    let cli = parsed(&["status", "--disable-log-color"]).unwrap();
    assert!(matches!(cli.command, Command::Status(_)));
    assert!(!cli.log.colored);
    let cli = parsed(&["--disable-log-color", "status"]).unwrap();
    assert!(matches!(cli.command, Command::Status(_)));
    assert!(!cli.log.colored);
}

#[test]
fn query_reads_the_running_node() {
    let query = |arguments: &[&str]| match parsed(arguments).unwrap().command {
        Command::Query(query) => query,
        other => panic!("query, not {other:?}"),
    };
    let prompt = query(&["query"]);
    assert!(prompt.sql.is_none());
    assert_eq!(prompt.uri, crate::cli::query::default_uri());
    let once = query(&["query", "SELECT 1", "--format", "csv"]);
    assert_eq!(once.sql.as_deref(), Some("SELECT 1"));
    assert_eq!(
        misuse(&["query", "-d", "/data", "SELECT 1"]),
        Misuse::Unexpected(OsString::from("-d"))
    );
    assert_eq!(
        misuse(&["query", "--connect", "localhost:8815", "SELECT 1"]),
        Misuse::Refused {
            option: String::from("--connect"),
            answer: "expected an HTTP Flight SQL URI without user information"
        }
    );
    assert_eq!(
        misuse(&["query", "SELECT 1", "--format", "parquet"]),
        Misuse::Requires { option: "--format parquet", required: "--output" }
    );
    assert_eq!(
        misuse(&["query", "--format", "json"]),
        Misuse::Requires { option: "--format or --output", required: "SQL" }
    );
}

#[track_caller]
fn assert_connect_value_absent(value: OsString) {
    let mut inline = OsString::from("--connect=");
    inline.push(&value);
    for command in ["query", "status"] {
        let separate =
            options::parse(&["shukuzo".into(), command.into(), "--connect".into(), value.clone()])
                .unwrap_err();
        let attached =
            options::parse(&["shukuzo".into(), command.into(), inline.clone()]).unwrap_err();
        let refusals =
            format!("{separate}\n{:?}\n{attached}\n{:?}", separate.misuse, attached.misuse);
        for part in ["name72", "secret83", "host94", "48261", "broken15", "\u{FFFD}", r"\xFF"] {
            assert!(!refusals.contains(part), "{refusals}");
        }
    }
}

#[test]
fn connect_refusals_never_repeat_the_value() {
    for value in [
        "http://name72:secret83@[broken15",
        "http://name72:secret83@host94:48261",
        "ws://host94:48261",
    ] {
        assert_connect_value_absent(OsString::from(value));
    }
}

#[cfg(unix)]
#[test]
fn non_text_options_are_unexpected_and_connect_values_stay_out_of_errors() {
    let raw = OsString::from_vec(b"http://name72:secret83@host94:48261/\xFF".to_vec());
    for command in ["query", "status"] {
        let separate =
            options::parse(&["shukuzo".into(), command.into(), "--connect".into(), raw.clone()])
                .unwrap_err();
        let refusal = format!("{separate}\n{:?}", separate.misuse);
        for part in ["name72", "secret83", "host94", "48261", "\u{FFFD}", r"\xFF"] {
            assert!(!refusal.contains(part), "{refusal}");
        }
    }
    for bytes in [&b"--connect=\xFF"[..], &b"--format=\xFF"[..]] {
        let argument = OsString::from_vec(bytes.to_vec());
        let error =
            options::parse(&["shukuzo".into(), "query".into(), argument.clone()]).unwrap_err();
        assert_eq!(*error.misuse, Misuse::Unexpected(argument));
    }
}

#[test]
fn status_connects_to_an_http_uri_without_user_information() {
    let Command::Status(status) = parsed(&["status"]).unwrap().command else { panic!("status") };
    assert_eq!(status.uri.as_str(), "http://127.0.0.1:9944/");
    let Command::Status(status) =
        parsed(&["status", "--connect", "http://node:9944"]).unwrap().command
    else {
        panic!("status")
    };
    assert_eq!(status.uri.as_str(), "http://node:9944/");
    for refused in ["ws://node:9944", "http://user:secret@node:9944"] {
        let refusal = parsed(&["status", "--connect", refused]).unwrap_err().to_string();
        assert!(refusal.contains("HTTP JSON-RPC URI without user information"), "{refusal}");
        assert!(!refusal.contains("secret"), "{refusal}");
    }
    for former in [&["--chain", "test"][..], &["-d", "store"], &["--prometheus-uri", "http://x"]] {
        let line = [&["status"][..], former].concat();
        assert!(matches!(misuse(&line), Misuse::Unexpected(_)), "{former:?}");
    }
    assert_eq!(
        misuse(&["status", "--uri", "http://node"]),
        Misuse::Unexpected(OsString::from("--uri"))
    );
}

#[test]
fn verify_takes_its_proof_and_a_chain_alone() {
    let Command::Verify(verify) = parsed(&["verify", "proof.bin"]).unwrap().command else {
        panic!("verify")
    };
    assert_eq!((verify.chain, verify.proof), (Chain::Finney, "proof.bin".into()));
    assert_eq!(misuse(&["verify"]), Misuse::Missing("<PROOF>"));
    assert_eq!(misuse(&["verify", "-d", "/data", "p"]), Misuse::Unexpected(OsString::from("-d")));
}

#[test]
fn the_decided_list_is_sorted_once_and_holds_no_fact() {
    let names = options::DECIDED.iter().map(|decided| decided.name).collect::<Vec<_>>();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(names, sorted);
    for name in names {
        let fact = parsed(&[&format!("--{name}")]);
        if let Err(error) = &fact {
            assert!(!matches!(*error.misuse, Misuse::Unexpected(_)), "--{name}");
        }
        if let Ok(cli) = fact {
            assert_eq!(cli.decided, [name], "--{name} is read as a fact");
        }
    }
    assert!(options::DECIDED.iter().any(|decided| decided.takes == Takes::OptionalValue));
}
