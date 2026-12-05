use core::assert_matches;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::io::Write as _;
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;

use clap::CommandFactory as _;
use clap::builder::TypedValueParser;
use clap::parser::ValueSource;
use futures::FutureExt as _;
use sc_cli::{CliConfiguration as _, SubstrateCli as _, SyncMode};
use sc_service::ChainSpec;
use scale_info::Path;
use shukuzo_core::merkle::Entry;
use shukuzo_sql::sqlparser::dialect::{DatabricksDialect, GenericDialect};
use shukuzo_sql::sqlparser::parser::Parser;
use shukuzo_sql::sqlparser::tokenizer::TokenizerError;
use shukuzo_test_support::generated;
use sp_crypto_hashing::twox_128;
use sp_runtime::generic::BlockId;

use crate::cli;
use crate::cli::shell;

const _: () = {
    trait ParserAmbiguity<A> {
        fn some_item() {}
    }
    impl<T: ?Sized> ParserAmbiguity<()> for T {}
    impl<T: clap::Parser> ParserAmbiguity<u8> for T {}
    const _: fn() = || <cli::Cli as ParserAmbiguity<_>>::some_item();
};

const _: () = {
    trait MatchesAmbiguity<A> {
        fn some_item() {}
    }
    impl<T: ?Sized> MatchesAmbiguity<()> for T {}
    impl<T: clap::FromArgMatches> MatchesAmbiguity<u8> for T {}
    const _: fn() = || <cli::Cli as MatchesAmbiguity<_>>::some_item();
};

async fn status_responder(responders: &mut tokio::task::JoinSet<()>) {
    shukuzo_test_utils::wait::completed(
        "the status RPC responder finishes",
        responders.join_next(),
    )
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn status_responder_wait_ends_when_no_request_arrives() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut responders = tokio::task::JoinSet::new();
    let _ = responders.spawn(async move {
        let _connection = listener.accept().await.unwrap();
    });
    let waiting = core::panic::AssertUnwindSafe(status_responder(&mut responders)).catch_unwind();
    futures::pin_mut!(waiting);
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    tokio::time::advance(shukuzo_test_utils::process::PROGRESS).await;
    let panic =
        waiting.now_or_never().expect("the RPC responder still waits after its bound").unwrap_err();
    let message = *panic.downcast::<String>().unwrap();
    assert!(message.contains("the status RPC responder finishes"), "{message}");
    assert!(message.contains("no result received"), "{message}");
}

#[tokio::test]
async fn status_names_the_first_state_without_claiming_an_interval() {
    for (validated, expected) in
        [(None, "validated unavailable"), (Some(3), "validated #3"), (Some(4), "validated #4")]
    {
        status_at_validated_height(validated, expected).await;
    }
}

async fn status_at_validated_height(validated: Option<u32>, expected: &str) {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut rpc = jsonrpsee::RpcModule::new(Arc::clone(&calls));
    let _ = rpc
        .register_method("shukuzo_status", move |params, calls, _| {
            let _ = params.parse::<[(); 0]>().unwrap();
            let _ = calls.fetch_add(1, Ordering::Relaxed);
            let mut reply = status_result();
            reply["validated"] = serde_json::json!(validated);
            reply
        })
        .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default().build("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", server.local_addr().unwrap());
    let server = server.start(rpc);
    let mut responders = tokio::task::JoinSet::new();
    let finished = server.clone();
    let _ = responders.spawn(async move {
        finished.stopped().await;
    });
    let matches = cli::Cli::setup_command(cli::Cli::command())
        .try_get_matches_from(["shukuzo", "status", "--uri", &uri])
        .unwrap();
    let (parsed, _) = cli::parse(&matches).unwrap();
    let cli::Subcommand::Status(status) = parsed.command else { panic!("status subcommand") };
    let directory = shukuzo_test_utils::directory::scratch();
    let absent = directory.path().join("absent-store");
    let stopped = server.clone();
    let output = shukuzo_test_utils::wait::value(
        "the status command returns",
        core::time::Duration::from_secs(5),
        || "waiting for the status RPC response".to_owned(),
        async move {
            stopped.stopped().await;
            "the status RPC server ended".to_owned()
        },
        status.run(),
    )
    .await
    .unwrap();
    server.stop().unwrap();
    status_responder(&mut responders).await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(!absent.exists());
    assert!(output.contains("running "), "{output}");
    assert!(output.contains("finalized #4"), "{output}");
    assert!(output.contains("drained #3"), "{output}");
    assert!(output.contains(expected), "{output}");
    assert!(output.lines().any(|line| line == "Kept      first state #2"), "{output}");
}

fn status_result() -> serde_json::Value {
    serde_json::json!({
        "name": "Shukuzo",
        "version": "0.1.0",
        "uptime_ms": 3_600_000,
        "age_ms": 0,
        "best": 4,
        "best_hash": sp_core::H256::repeat_byte(1),
        "finalized": 4,
        "finalized_hash": sp_core::H256::repeat_byte(2),
        "genesis_hash": sp_core::H256::repeat_byte(3),
        "peers": 0,
        "target": null,
        "remaining": null,
        "phase": "waiting",
        "warp": null,
        "waiting": null,
        "first_kept": 2,
        "drained": 3,
        "applied": 2,
        "validated": null,
        "execution": null
    })
}

#[tokio::test]
async fn status_rejects_a_success_reply_missing_the_jsonrpc_version() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let mut responders = tokio::task::JoinSet::new();
    let _ = responders.spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let service = hyper::service::service_fn(async |_| {
            let reply = serde_json::json!({ "id": 1, "result": status_result() });
            let body = http_body_util::Full::new(bytes::Bytes::from(reply.to_string()));
            Ok::<_, core::convert::Infallible>(hyper::Response::new(body))
        });
        hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
            .await
            .unwrap();
    });
    let cli = cli::Cli::try_from_iter(["shukuzo", "status", "--uri", &uri]).unwrap();
    let cli::Subcommand::Status(status) = cli.command else { panic!("status subcommand") };
    let error = status.run().await.unwrap_err();
    status_responder(&mut responders).await;
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("expected JSON-RPC 2.0"), "{report}");
}

#[test]
fn published_guides_have_parsed_commands_and_sql() {
    let parse_sql = |specimen: &str| {
        let statements = if specimen.contains("VERSION AS OF BLOCK") {
            // The generic dialect does not enable table version syntax.
            let sql = specimen.replace("VERSION AS OF BLOCK", "VERSION AS OF 1");
            Parser::parse_sql(&DatabricksDialect, &sql)
        } else {
            Parser::parse_sql(&GenericDialect, specimen)
        };
        assert!(!statements.unwrap().is_empty(), "empty SQL example");
    };
    let guides = [
        ("README.md", include_str!("../../../../README.md"), (11, 0)),
        ("docs/CRATES.md", include_str!("../../../../docs/CRATES.md"), (10, 0)),
        ("docs/QUERYING.md", include_str!("../../../../docs/QUERYING.md"), (24, 16)),
        ("docs/OPERATING.md", include_str!("../../../../docs/OPERATING.md"), (28, 3)),
    ];
    for (path, source, expected) in guides {
        let parts = source.split("```").collect::<Vec<_>>();
        assert_eq!(parts.len() % 2, 1, "{path} has an unclosed code block");
        let mut published = (0, 0);
        let mut consumed = (0, 0);
        for (index, part) in parts.iter().enumerate() {
            if index % 2 == 0 {
                for inline in part.split('`').skip(1).step_by(2) {
                    if inline.starts_with('\\') {
                        published.0 += 1;
                        let _ = shell::Command::parse(&inline.replace("BLOCK", "1")).unwrap();
                        consumed.0 += 1;
                    }
                    assert!(
                        !["cargo ", "shukuzo ", "curl ", "SELECT ", "WITH "]
                            .iter()
                            .any(|prefix| inline.starts_with(prefix)),
                        "{path} needs a code block for {inline}"
                    );
                }
                continue;
            }
            let (language, specimen) = part.split_once('\n').unwrap();
            match language {
                "sh" => {
                    let commands = specimen.replace("\\\n", " ").replace("BLOCK", "1");
                    let count = commands.lines().filter(|line| !line.is_empty()).count();
                    published.0 += count;
                    let mut child = Command::new("/bin/sh")
                        .arg("-n")
                        .stdin(Stdio::piped())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped())
                        .spawn()
                        .unwrap();
                    child.stdin.take().unwrap().write_all(specimen.as_bytes()).unwrap();
                    let output = child.wait_with_output().unwrap();
                    assert!(
                        output.status.success(),
                        "{path} command {specimen}: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    consumed.0 += count;
                    for command in commands.lines() {
                        if command.starts_with("shukuzo ") {
                            let mut quoted = command.split('"');
                            let mut arguments =
                                quoted.next().unwrap().split_whitespace().collect::<Vec<_>>();
                            if let Some(sql) = quoted.next() {
                                arguments.push(sql);
                                assert_eq!(quoted.next(), Some(""));
                                assert_eq!(quoted.next(), None);
                            }
                            let cli = cli::Cli::try_from_iter(arguments).unwrap();
                            if let cli::Subcommand::Query(query) = cli.command {
                                published.1 += 1;
                                parse_sql(&query.sql);
                                consumed.1 += 1;
                            }
                        }
                    }
                    if specimen.starts_with("curl ") {
                        let request =
                            specimen.split("-d '").nth(1).unwrap().split('\'').next().unwrap();
                        let request: serde_json::Value = serde_json::from_str(request).unwrap();
                        let requests = match &request {
                            serde_json::Value::Array(requests) => {
                                assert_ne!(requests.len(), 0, "{path} has an empty RPC batch");
                                requests.as_slice()
                            }
                            _ => core::slice::from_ref(&request),
                        };
                        for request in requests {
                            assert_eq!(request["jsonrpc"], "2.0");
                            assert!(request["method"].is_string());
                            assert!(request["params"].is_array());
                        }
                    }
                }
                "sql" => {
                    published.1 += 1;
                    parse_sql(specimen);
                    consumed.1 += 1;
                }
                "text" => {
                    for command in specimen.lines().filter(|line| line.starts_with('\\')) {
                        published.0 += 1;
                        let _ = shell::Command::parse(command).unwrap();
                        consumed.0 += 1;
                    }
                }
                "ini" => {
                    let unit = specimen.replace("\\\n", " ");
                    let command =
                        unit.lines().find_map(|line| line.strip_prefix("ExecStart=")).unwrap();
                    published.0 += 1;
                    let _ = cli::Cli::try_from_iter(command.split_whitespace()).unwrap();
                    consumed.0 += 1;
                }
                language => panic!("{path} has an unconsumed {language} example"),
            }
        }
        let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(path);
        let links = source
            .split("](")
            .skip(1)
            .map(|link| link.split_once(')').unwrap().0)
            .filter(|link| link.ends_with(".sql"))
            .collect::<std::collections::BTreeSet<_>>();
        for link in links {
            let sql = std::fs::read_to_string(directory.parent().unwrap().join(link)).unwrap();
            published.1 += 1;
            parse_sql(&sql);
            consumed.1 += 1;
        }
        assert_eq!(published, expected, "{path} command and SQL counts");
        assert_eq!(consumed, published, "{path} parsed command and SQL counts");
    }
}

#[test]
fn status_refuses_separate_local_and_prometheus_sources() {
    assert!(matches!(
        cli::Cli::try_from_iter(["shukuzo", "status"]).unwrap().command,
        cli::Subcommand::Status(_)
    ));
    for former in [
        &["--chain", "test"][..],
        &["--base-path", "absent-store"][..],
        &["--prometheus-uri", "http://127.0.0.1:9615/metrics"][..],
    ] {
        let error = cli::Cli::try_from_iter(
            ["shukuzo", "status", "--uri", "http://127.0.0.1:9944"]
                .into_iter()
                .chain(former.iter().copied()),
        )
        .expect_err("status has only its JSON-RPC source")
        .to_string();
        assert!(error.contains("status --uri"), "{error}");
        assert_eq!(error.lines().count(), 1, "{error}");
        let validated = cli::Cli::try_from_iter(
            ["shukuzo", "status"].into_iter().chain(former.iter().copied()),
        )
        .unwrap_err()
        .to_string();
        assert_eq!(validated, error);
    }
    for uri in ["ws://127.0.0.1:9944", "http://user:private-value@127.0.0.1:9944"] {
        let error =
            cli::Cli::try_from_iter(["shukuzo", "status", "--uri", uri]).unwrap_err().to_string();
        assert!(error.contains("HTTP JSON-RPC URI without user information"), "{error}");
        assert!(!error.contains("private-value"), "{error}");
    }
}

#[tokio::test]
async fn status_names_an_unreachable_uri_without_claiming_a_stopped_node() {
    let address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let uri = format!("http://{address}");
    let matches = cli::Cli::setup_command(cli::Cli::command())
        .try_get_matches_from(["shukuzo", "status", "--uri", &uri])
        .unwrap();
    let (cli, _) = cli::parse(&matches).unwrap();
    let cli::Subcommand::Status(status) = cli.command else { panic!("status subcommand") };
    let error = status.run().await.unwrap_err();
    let error = shukuzo_core::error::report(&error);
    assert!(error.contains(&uri), "{error}");
    assert!(!error.contains("not running"), "{error}");
    assert_eq!(error.lines().count(), 1, "{error}");
}

#[tokio::test]
async fn status_bounds_the_remote_response() {
    let mut rpc = jsonrpsee::RpcModule::new(());
    let _ = rpc
        .register_method("shukuzo_status", |_, _, _| {
            "x".repeat(crate::informant::rpc::REPLY_BYTES + 1)
        })
        .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default().build("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", server.local_addr().unwrap());
    let server = server.start(rpc);
    let matches = cli::Cli::setup_command(cli::Cli::command())
        .try_get_matches_from(["shukuzo", "status", "--uri", &uri])
        .unwrap();
    let (cli, _) = cli::parse(&matches).unwrap();
    let cli::Subcommand::Status(status) = cli.command else { panic!("status subcommand") };
    let error = status.run().await.unwrap_err();
    server.stop().unwrap();
    server.stopped().await;
    let error = shukuzo_core::error::report(&error);
    assert!(error.contains(&uri), "{error}");
    assert!(error.contains("length limit exceeded"), "{error}");
}

#[test]
fn shell_commands_preserve_names_and_sdk_block_ids() {
    for (text, expected) in [
        ("\\help", shell::Command::Help),
        ("\\tables", shell::Command::Tables),
        ("\\head", shell::Command::Head),
        ("\\quit", shell::Command::Quit),
        (" \\at\t4294967295  ", shell::Command::At(BlockId::Number(u32::MAX))),
        ("\\at 0", shell::Command::At(BlockId::Number(0))),
        ("\\schema System.Account", shell::Command::Schema("System.Account")),
        (
            "\\schema \"pallet name\".\"a\"\"b\"",
            shell::Command::Schema("\"pallet name\".\"a\"\"b\""),
        ),
    ] {
        assert_eq!(shell::Command::parse(text).unwrap(), expected);
    }
    assert_eq!(
        shell::Command::parse(&format!("\\at 0x{}", "ab".repeat(32))).unwrap(),
        shell::Command::At(BlockId::Hash([0xAB; 32].into()))
    );
    for text in [
        "",
        " ",
        "\\schema",
        "\\at",
        "\\tables extra",
        "\\head 1",
        "\\availability extra",
        "\\quit extra",
        "\\help extra",
        "\\at 1 2",
        "\\at latest",
        "\\at -1",
        "\\at 4294967296",
        "\\at 0x00",
        "\\at 2026-09-08",
        "\\unknown",
        "SELECT 1",
    ] {
        assert!(shell::Command::parse(text).is_err(), "{text}");
    }
    for (input, expected, trailing) in [
        ("SELECT 1; SELECT 2;", vec!["SELECT 1;", "SELECT 2;"], ""),
        (
            "SELECT\n1 AS one;\n\\at 42\nSELECT 2;\n\\quit",
            vec!["SELECT\n1 AS one;", "\\at 42", "SELECT 2;", "\\quit"],
            "",
        ),
        (
            "SELECT 'it''s;' AS \"\u{e9};\u{1f600}\";\r\nSELECT 2;",
            vec!["SELECT 'it''s;' AS \"\u{e9};\u{1f600}\";", "SELECT 2;"],
            "",
        ),
        ("SELECT 'a\n\\quit\nb';\n\\head", vec!["SELECT 'a\n\\quit\nb';", "\\head"], ""),
        ("SELECT $$;\n\\quit\n$$;\n\\head", vec!["SELECT $$;\n\\quit\n$$;", "\\head"], ""),
        ("-- ; \\quit\n/* ; */ SELECT 1; /* ; */", vec!["-- ; \\quit\n/* ; */ SELECT 1;"], ""),
        ("/* prefix */\n\\at 42\nSELECT 3;", vec!["\\at 42", "SELECT 3;"], ""),
        (
            "\\timing yes\nSELECT 4;\n\\unknown\nSELECT 5;",
            vec!["\\timing yes", "SELECT 4;", "\\unknown", "SELECT 5;"],
            "",
        ),
        ("\\schema \"unfinished\nSELECT 6;", vec!["\\schema \"unfinished", "SELECT 6;"], ""),
        ("SELECT 1", Vec::new(), "SELECT 1"),
        ("SELECT 1; SELECT 'unfinished", vec!["SELECT 1;"], "SELECT 'unfinished"),
        ("/* unfinished", Vec::new(), "/* unfinished"),
    ] {
        let mut rest = input;
        let mut statements = Vec::new();
        while let Ok(Some((statement, remaining))) = shell::statement(rest) {
            if !statement.trim().is_empty() {
                statements.push(statement.trim());
            }
            rest = remaining;
            if rest.is_empty() {
                break;
            }
        }
        assert_eq!(statements, expected, "{input}");
        assert_eq!(rest.trim(), trailing, "{input}");
    }
    assert!(matches!(shell::statement("SELECT 1"), Ok(None)));
    assert_matches!(shell::statement("SELECT 'unfinished"), Err(TokenizerError { .. }));
    assert_matches!(shell::statement("/* unfinished"), Err(TokenizerError { .. }));
}

#[test]
fn cli_entry_names_frame_storage_prefix() {
    let prefix = [twox_128(b"Physical"), twox_128(b"Item")].concat();
    assert_eq!(cli::entry("Physical.Item").unwrap(), Entry::Main(Entry::of(&prefix).into_owned()));
    assert_eq!(cli::entry("0x00").unwrap(), Entry::Child([0].as_slice().into()));
    assert_eq!(
        cli::entry("path::Type").unwrap(),
        Entry::Index(Path::from_segments_unchecked(["path".into(), "Type".into()]))
    );
    for input in
        ["", "Single", "Public.", ".Item", "Public.Item.Extra", "path::::Name", "0x0", "0xgg"]
    {
        assert!(cli::entry(input).is_err(), "{input}");
    }
}

#[test]
fn check_store_command_requires_chain() {
    let _ = cli::Cli::try_from_iter(["shukuzo", "check-store", "--chain", "chain.json"]).unwrap();
    assert_eq!(
        cli::Cli::try_from_iter(["shukuzo", "check-store"]).unwrap_err().kind(),
        clap::error::ErrorKind::MissingRequiredArgument
    );
}

#[test]
fn explicit_rpc_endpoints_refuse_ineffective_global_settings() {
    for (global, local) in [
        ("--rpc-methods=safe", "methods="),
        ("--rpc-max-connections=3", "max-connections="),
        ("--rpc-max-batch-request-len=2", "max-batch-request-len="),
    ] {
        let error = cli::Cli::try_from_iter([
            "shukuzo",
            "--chain",
            "chain.json",
            global,
            "--experimental-rpc-endpoint",
            "listen-addr=127.0.0.1:0",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
        assert_eq!(error.exit_code(), 2);
        let message = error.to_string();
        assert!(
            message.contains(&format!("Use {local} on --experimental-rpc-endpoint")),
            "{message}"
        );
    }
}

#[test]
fn explicit_rpc_endpoints_apply_local_settings() {
    let cli = cli::Cli::try_from_iter([
        "shukuzo",
        "--chain",
        "chain.json",
        "--experimental-rpc-endpoint",
        "listen-addr=127.0.0.1:0,methods=unsafe,max-connections=3,max-batch-request-len=2",
    ])
    .unwrap();
    let cli::Subcommand::Run(run) = cli.command else { panic!("run command") };
    let endpoints = run.rpc_addr(9944).unwrap().unwrap();
    let [endpoint] = endpoints.as_slice() else { panic!("one endpoint") };
    assert!(matches!(endpoint.rpc_methods, sc_cli::RpcMethods::Unsafe));
    assert_eq!(endpoint.max_connections, 3);
    assert!(matches!(endpoint.batch_config, sc_service::config::RpcBatchRequestConfig::Limit(2)));
}

#[test]
fn operating_status_example_parses() {
    let document = include_str!("../../../../docs/OPERATING.md");
    let example = document.lines().find(|text| text.starts_with("shukuzo status ")).unwrap();
    let _ = cli::Cli::try_from_iter(example.split_whitespace()).unwrap();
}

#[test]
fn operating_running_store_remedy_parses() {
    let document = include_str!("../../../../docs/OPERATING.md");
    let row = document
        .lines()
        .find(|line| line.starts_with("| `query` or `shell` while the node runs"))
        .unwrap();
    let remedy = row.split('|').nth(3).unwrap();
    assert!(remedy.contains("(QUERYING.md#connect)"));
    let document = include_str!("../../../../docs/QUERYING.md");
    let example =
        document.lines().find(|text| text.starts_with("shukuzo shell --connect ")).unwrap();
    let _ = cli::Cli::try_from_iter(example.split_whitespace()).unwrap();
}

#[test]
fn documented_metagraph_selects_the_current_finalized_head() {
    let document = include_str!("../../../../docs/QUERYING.md");
    let section = document.split("\n## Metagraph\n").nth(1).unwrap();
    let command = section.split("```text\n").nth(1).unwrap().split("\n```").next().unwrap();
    assert_eq!(shell::Command::parse(command).unwrap(), shell::Command::Head);
    let pin = section
        .split('`')
        .skip(1)
        .step_by(2)
        .find(|text| *text == "\\at BLOCK")
        .unwrap()
        .replace("BLOCK", "1");
    assert_eq!(shell::Command::parse(&pin).unwrap(), shell::Command::At(BlockId::Number(1)));
}

/// `--max-blocks-per-request` resolves once at start: absent, the head's sync and backfill ask
/// for the SDK block request handler's 128 blocks (`MAX_BLOCKS_IN_RESPONSE`,
/// `block_request_handler.rs:61`) rather than sc-cli's 64; a value given, including 64, is kept;
/// 0 and any value above 128 are refused as clap refuses a value out of range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocks_per_request_resolve_once_at_start() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain_path = directory.path().join("chain.json");
    std::fs::write(&chain_path, generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
    let resolved = |flag: Option<&str>| -> Result<u32, clap::error::ErrorKind> {
        let mut arguments = vec![
            "shukuzo".to_owned(),
            "--chain".to_owned(),
            chain_path.to_str().unwrap().to_owned(),
            "--base-path".to_owned(),
            directory.path().to_str().unwrap().to_owned(),
            "--no-prometheus".to_owned(),
        ];
        arguments.extend(flag.map(|value| format!("--max-blocks-per-request={value}")));
        let matches = cli::Cli::setup_command(cli::Cli::command())
            .try_get_matches_from(arguments)
            .map_err(|error| error.kind())?;
        let (parsed, _) = cli::parse(&matches).map_err(|error| error.kind())?;
        Ok(cli::configuration(&parsed, tokio::runtime::Handle::current())
            .unwrap()
            .network
            .max_blocks_per_request)
    };
    assert_eq!(resolved(None), Ok(cli::MAX_BLOCKS_PER_REQUEST));
    assert_eq!(cli::MAX_BLOCKS_PER_REQUEST, 128);
    for given in [1, 64, 128] {
        assert_eq!(resolved(Some(&given.to_string())), Ok(given));
    }
    for refused in ["0", "129"] {
        assert_eq!(resolved(Some(refused)), Err(clap::error::ErrorKind::ValueValidation));
    }
}

/// A subscribing connection's message channel holds at least one message: a capacity of 0, by
/// the flag or by an endpoint of `--experimental-rpc-endpoint`, is refused at start, and 1 is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_message_buffer_capacity_is_refused_at_start() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain_path = directory.path().join("chain.json");
    std::fs::write(&chain_path, generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
    let configured = |flag: &str| -> Result<Result<u32, String>, clap::error::ErrorKind> {
        let arguments = [
            "shukuzo",
            "--chain",
            chain_path.to_str().unwrap(),
            "--base-path",
            directory.path().to_str().unwrap(),
            "--no-prometheus",
            flag,
        ];
        let matches = cli::Cli::setup_command(cli::Cli::command())
            .try_get_matches_from(arguments)
            .map_err(|error| error.kind())?;
        let (parsed, _) = cli::parse(&matches).map_err(|error| error.kind())?;
        Ok(cli::configuration(&parsed, tokio::runtime::Handle::current())
            .map(|configuration| configuration.rpc.message_buffer_capacity)
            .map_err(|error| error.to_string()))
    };
    assert_eq!(
        configured("--rpc-message-buffer-capacity-per-connection=0"),
        Err(clap::error::ErrorKind::ValueValidation)
    );
    assert_eq!(configured("--rpc-message-buffer-capacity-per-connection=1"), Ok(Ok(1)));
    let refused = configured(
        "--experimental-rpc-endpoint=listen-addr=127.0.0.1:0,max-buffer-capacity-per-connection=0",
    )
    .unwrap()
    .unwrap_err();
    assert!(refused.contains("max-buffer-capacity-per-connection must be at least 1"), "{refused}");
}

/// The long help of the service command and of every subcommand.
fn helps() -> Vec<(String, String)> {
    let mut command = cli::Cli::setup_command(cli::Cli::command());
    command.build();
    let mut helps = vec![("shukuzo".to_owned(), command.render_long_help().to_string())];
    for subcommand in command.get_subcommands_mut() {
        helps.push((subcommand.get_name().to_owned(), subcommand.render_long_help().to_string()));
    }
    helps
}

/// The defaults the help shows are the values applied: `--state-pruning` states that absence gives
/// a new store the SDK's window, the one a new store records, and shows no sc-cli default, and the
/// JSON-RPC limits show the current native defaults, as the compatibility page states.
#[test]
fn help_defaults_are_applied() {
    let (_, help) = helps().swap_remove(0);
    let window =
        format!("a new store keeps the SDK's window of {} blocks", cli::pruning::sdk_window());
    // reason: clap may wrap the long help at any space.
    let words = help.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(words.contains(&window), "{help}");
    assert_eq!(cli::pruning::sdk_window().get(), 256);
    for shown in
        ["[default: 256]", "[default: archive-canonical]", "[default: 1024]", "NUMBER can change"]
    {
        assert!(!help.contains(shown), "{shown}\n{help}");
    }
    let limits = help
        .split("--rpc-max-")
        .filter(|flag| {
            flag.starts_with("connections") || flag.starts_with("subscriptions-per-connection")
        })
        .collect::<Vec<_>>();
    assert_eq!(limits.len(), 2, "{help}");
    for limit in limits {
        assert!(limit.contains("[default: 10000]"), "{limit}");
    }
}

/// `--log`'s help states the filter the binary installs, not sc-cli's "all targets log `info`".
#[test]
fn log_help_states_the_default_filter() {
    // reason: clap's own `help` subcommand takes no logger flags.
    for (command, help) in helps().into_iter().filter(|(command, _)| command != "help") {
        // reason: clap may wrap the long help at any space.
        let words = help.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            words.contains("absent, Shukuzo's events at info and the SDK's warnings and errors"),
            "{command}: {help}"
        );
        assert!(!words.contains("all targets log"), "{command}: {help}");
    }
}

/// Absent `--sync`, the node warp-syncs, so no node starts executing from genesis unasked; `--sync
/// full` selects full sync, whose help says it executes every block from genesis.
#[test]
fn default_sync_is_warp() {
    let mode = |flag: Option<&str>| {
        let mut arguments = vec!["shukuzo", "--chain", "chain.json"];
        arguments.extend(flag);
        let (parsed, _) = cli::parse(
            &cli::Cli::setup_command(<cli::Cli as clap::CommandFactory>::command())
                .try_get_matches_from(arguments)
                .unwrap(),
        )
        .unwrap();
        service(parsed).network_params.sync
    };
    assert_eq!(mode(None), SyncMode::Warp);
    assert_eq!(mode(Some("--sync=full")), SyncMode::Full);
    let (_, help) = helps().swap_remove(0);
    assert!(help.contains("[default: warp]"), "{help}");
    assert!(help.contains("every block from genesis"), "{help}");
}

/// `--chain` with a name that is no file, such as Subtensor's `finney`, says what to pass.
#[test]
fn chain_name_that_is_no_file_says_what_to_pass() {
    let parsed = cli::Cli::try_from_iter(["shukuzo", "--chain", "finney"]).unwrap();
    let Err(refusal) = parsed.load_spec("finney") else {
        panic!("a chain name loaded as a file");
    };
    assert!(refusal.starts_with("Error opening spec file `finney`"), "{refusal}");
    assert!(
        refusal.ends_with(
            "--chain takes a raw chain spec file, such as Subtensor's chainspecs/raw_spec_finney.json"
        ),
        "{refusal}"
    );
}

/// The loaded spec answers every field the service reads as the SDK's spec over Finney's raw spec,
/// and builds no genesis storage itself.
#[test]
fn loaded_spec_answers_as_the_sdk_spec() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../vectors/chain/finney/source.json");
    let sdk = sc_service::GenericChainSpec::<sc_service::NoExtension>::from_json_file(path.into())
        .unwrap();
    let parsed = cli::Cli::try_from_iter(["shukuzo", "--chain", path]).unwrap();
    let mut loaded = parsed.load_spec(path).unwrap();
    for spec in [&*loaded, &*loaded.cloned_box()] {
        assert_eq!(spec.name(), sdk.name());
        assert_eq!(spec.id(), sdk.id());
        assert_eq!(spec.chain_type(), ChainSpec::chain_type(&sdk));
        assert_eq!(spec.boot_nodes(), sdk.boot_nodes());
        assert_eq!(spec.telemetry_endpoints(), sdk.telemetry_endpoints());
        assert_eq!(spec.protocol_id(), sdk.protocol_id());
        assert_eq!(spec.fork_id(), sdk.fork_id());
        assert_eq!(spec.properties(), sdk.properties());
        assert_eq!(spec.code_substitutes(), ChainSpec::code_substitutes(&sdk));
        assert_eq!(spec.code_substitutes().len(), 1);
        let Err(refusal) = spec.as_storage_builder().build_storage() else {
            panic!("the loaded spec built genesis storage");
        };
        assert_eq!(refusal, "Shukuzo's store builds genesis storage from the raw chain spec");
        assert_eq!(spec.as_json(true), Err(String::from("Shukuzo writes no chain spec")));
    }
    let added = sdk.boot_nodes()[0].clone();
    loaded.add_boot_node(added.clone());
    assert_eq!(loaded.boot_nodes(), [added.clone(), added]);
}

/// No command line states a development seed: sc-cli's keyring flags and `--dev` are refused,
/// and the configuration carries none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_command_line_states_a_development_seed() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain_path = directory.path().join("chain.json");
    std::fs::write(&chain_path, generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
    let arguments = [
        "shukuzo",
        "--chain",
        chain_path.to_str().unwrap(),
        "--base-path",
        directory.path().to_str().unwrap(),
        "--no-prometheus",
    ];
    for seeded in
        ["--dev", "--alice", "--bob", "--charlie", "--dave", "--eve", "--ferdie", "--one", "--two"]
    {
        let refused =
            cli::Cli::try_from_iter(arguments.iter().copied().chain([seeded])).unwrap_err();
        assert_eq!(refused.kind(), clap::error::ErrorKind::ValueValidation);
        let message = refused.to_string();
        assert_eq!(message.lines().count(), 1, "{message}");
        assert!(message.starts_with(&format!("error: {seeded}: refused; ")), "{message}");
        assert!(message.contains(&format!("node-subtensor {seeded}")), "{message}");
    }
    let matches =
        cli::Cli::setup_command(cli::Cli::command()).try_get_matches_from(arguments).unwrap();
    let (parsed, _) = cli::parse(&matches).unwrap();
    let config = cli::configuration(&parsed, tokio::runtime::Handle::current()).unwrap();
    assert_eq!(config.dev_key_seed, None);
}

/// `check-store` exits 0 for intact databases and `REPAIRED` for repaired ones, a status apart
/// from a failure's 1 and a usage error's 2, so a script tells the three apart.
#[test]
fn check_store_tells_a_repair_from_a_clean_pass() {
    assert_eq!(cli::CheckStore::report(cli::Integrity::Passed), ("ok", ExitCode::SUCCESS));
    assert_eq!(
        cli::CheckStore::report(cli::Integrity::Repaired),
        ("repaired", ExitCode::from(cli::REPAIRED))
    );
}

/// Absent `--history-executions`, one execution runs the whole window from its first block, and
/// the executor keeps sc-cli's two runtimes beside those executions hold; zero refuses the flag.
#[test]
fn execution_slots_default_to_one() {
    let run = service(cli::Cli::try_from_iter(["shukuzo", "--chain=chain.json"]).unwrap());
    assert_eq!(run.history_executions.get(), 1);
    assert_eq!(run.runtime_cache_size().unwrap(), 2);
    let error =
        cli::Cli::try_from_iter(["shukuzo", "--chain=chain.json", "--history-executions=0"])
            .unwrap_err()
            .to_string();
    assert!(error.contains("--history-executions <N>"), "{error}");
    let run = service(
        cli::Cli::try_from_iter(["shukuzo", "--chain=chain.json", "--history-executions=4"])
            .unwrap(),
    );
    assert_eq!(run.runtime_cache_size().unwrap(), 2);
    assert_eq!(run.max_runtime_instances().unwrap(), Some(68));
    let (_, help) = helps().swap_remove(0);
    let flag = help.split("--history-executions <N>").nth(1).unwrap();
    assert!(flag.contains("[default: 1]"), "{help}");
    assert!(flag.contains("one more starting state"), "{help}");
}

/// Absent `--base-path`, the base directory is `shukuzo` whatever the binary's file is called,
/// here a test binary's, so a renamed or versioned binary opens the same store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_base_path_does_not_follow_the_file_name() {
    let file = std::env::current_exe().unwrap();
    assert_ne!(file.file_name().unwrap(), "shukuzo");
    assert_eq!(cli::Cli::executable_name(), "shukuzo");
    let directory = shukuzo_test_utils::directory::scratch();
    let chain_path = directory.path().join("chain.json");
    std::fs::write(&chain_path, generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
    let parsed =
        cli::Cli::try_from_iter(["shukuzo-0.1.1", "--chain", chain_path.to_str().unwrap()])
            .unwrap();
    let config = cli::configuration(&parsed, tokio::runtime::Handle::current()).unwrap();
    assert_eq!(config.base_path.path().file_name().unwrap(), "shukuzo");
}

/// `verify` reads the proof and the chain spec, never a store, so it takes no base path.
#[test]
fn verify_takes_no_base_path() {
    for flag in ["--base-path", "-d"] {
        let refused = cli::Cli::try_from_iter([
            "shukuzo",
            "verify",
            "--chain",
            "chain.json",
            flag,
            "base",
            "proof",
        ])
        .unwrap_err();
        assert_eq!(refused.kind(), clap::error::ErrorKind::ValueValidation, "{flag}");
    }
}

/// Every flag a command's help names is one the command takes: no text describes a flag by
/// another the binary refuses.
#[test]
fn help_names_only_flags_the_binary_takes() {
    let mut root = cli::Cli::setup_command(cli::Cli::command());
    root.build();
    let mut commands = vec![root.clone()];
    commands.extend(root.get_subcommands().cloned());
    for mut command in commands {
        let help = command.render_long_help().to_string();
        if command.get_name() != "help" {
            let chain = command.get_arguments().find(|arg| arg.get_id() == "chain").unwrap();
            assert!(chain.get_help().unwrap().to_string().contains("required"), "{help}");
        }
        for id in ["source", "sql", "output", "proof", "at", "from", "to", "keys", "entries"] {
            if let Some(arg) = command.get_arguments().find(|arg| arg.get_id() == id) {
                assert!(
                    arg.get_help().unwrap().to_string().contains("required"),
                    "{}: {id}\n{help}",
                    command.get_name()
                );
            }
        }
        let taken: std::collections::BTreeSet<&str> = command
            .get_arguments()
            .flat_map(|arg| arg.get_long_and_visible_aliases().into_iter().flatten())
            .collect();
        for word in help.split(|symbol: char| !(symbol.is_ascii_alphanumeric() || symbol == '-')) {
            if let Some(flag) = word.strip_prefix("--")
                && !flag.is_empty()
            {
                assert!(taken.contains(flag), "{}: --{flag}\n{help}", command.get_name());
            }
        }
    }
}

#[test]
fn missing_native_arguments_keep_claps_error_text_and_status() {
    for (flags, required) in [
        (&[][..], "--chain <CHAIN_SPEC>"),
        (&["import", "--chain", "chain.json"], "--source <PATH>"),
        (&["query", "--chain", "chain.json"], "<SQL>"),
        (
            &["query", "--connect", "http://127.0.0.1:8815", "SELECT 1", "--format", "parquet"],
            "--output <PATH>",
        ),
        (&["prove", "--chain", "chain.json"], "<--at <BLOCK>|--from <BLOCK>>"),
        (&["prove", "--chain", "chain.json", "--at", "0"], "--key <KEY>"),
        (&["prove", "--chain", "chain.json", "--from", "0"], "--to <BLOCK>"),
        (&["prove", "--chain", "chain.json", "--from", "0", "--to", "1"], "--entry <ENTRY>"),
        (&["prove", "--chain", "chain.json", "--at", "0", "--key", "0x"], "--output <PATH>"),
        (&["verify", "--chain", "chain.json"], "<PROOF>"),
        (&["check-store"], "--chain <CHAIN_SPEC>"),
    ] {
        let error =
            cli::Cli::try_from_iter(core::iter::once("shukuzo").chain(flags.iter().copied()))
                .unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument,
            "{flags:?}: {error}"
        );
        assert_eq!(error.exit_code(), 2);
        let message = error.to_string();
        assert!(
            message.starts_with("error: the following required arguments were not provided:\n"),
            "{flags:?}: {message}"
        );
        assert!(message.contains(&format!("  {required}\n")), "{flags:?}: {message}");
        assert!(message.contains("For more information, try '--help'."), "{flags:?}: {message}");
    }
}

#[test]
fn command_conversion_decodes_each_supplied_value_once() {
    #[derive(Clone)]
    struct Count<P> {
        parser: P,
        count: Arc<AtomicUsize>,
    }

    impl<P: TypedValueParser> TypedValueParser for Count<P> {
        type Value = P::Value;

        fn parse_ref(
            &self,
            cmd: &clap::Command,
            arg: Option<&clap::Arg>,
            value: &std::ffi::OsStr,
        ) -> Result<Self::Value, clap::Error> {
            // claim(trailing-underscore): clap declares `parse_ref_` and this type implements it.
            self.parse_ref_(cmd, arg, value, ValueSource::CommandLine)
        }

        // claim(trailing-underscore): clap declares `parse_ref_` and this type implements it.
        fn parse_ref_(
            &self,
            cmd: &clap::Command,
            arg: Option<&clap::Arg>,
            value: &std::ffi::OsStr,
            source: ValueSource,
        ) -> Result<Self::Value, clap::Error> {
            if source == ValueSource::CommandLine {
                let _ = self.count.fetch_add(1, Ordering::Relaxed);
            }
            // claim(trailing-underscore): clap declares `parse_ref_` and this parser's type implements it.
            self.parser.parse_ref_(cmd, arg, value, source)
        }
    }

    let instrument = |command: clap::Command, count: &Arc<AtomicUsize>| {
        command.mut_args(|arg| match arg.get_id().as_str() {
            "chain" | "sql" => arg.value_parser(Count {
                parser: clap::builder::StringValueParser::new(),
                count: Arc::clone(count),
            }),
            "source" | "output" | "proof" => arg.value_parser(Count {
                parser: clap::builder::PathBufValueParser::new(),
                count: Arc::clone(count),
            }),
            "state_pruning" => {
                arg.value_parser(Count { parser: cli::pruning::mode, count: Arc::clone(count) })
            }
            "format" => arg.value_parser(Count {
                parser: clap::builder::EnumValueParser::<cli::Format>::new(),
                count: Arc::clone(count),
            }),
            "network_backend" => arg.value_parser(Count {
                parser: clap::builder::EnumValueParser::<sc_cli::NetworkBackendType>::new(),
                count: Arc::clone(count),
            }),
            "connect" => arg.value_parser(Count {
                parser: |value: &str| value.parse::<url::Url>(),
                count: Arc::clone(count),
            }),
            "at" => arg.value_parser(Count { parser: cli::block, count: Arc::clone(count) }),
            "keys" => arg.value_parser(Count { parser: cli::proof::key, count: Arc::clone(count) }),
            _ => arg,
        })
    };
    for (flags, values, accepted) in [
        (&["--chain", "chain.json"][..], 1, true),
        (&["--chain", "chain.json", "--state-pruning", "0"], 2, false),
        (&["--chain", "chain.json", "--state-pruning", "all"], 2, true),
        (
            &[
                "query",
                "--connect",
                "http://127.0.0.1:8815",
                "SELECT 1",
                "--format",
                "parquet",
                "--output",
                "rows.parquet",
            ],
            4,
            true,
        ),
        (&["import", "--chain", "chain.json", "--source", "archive"], 2, true),
        (
            &["prove", "--chain", "chain.json", "--at", "0", "--key", "0x", "--output", "proof"],
            4,
            true,
        ),
        (&["verify", "--chain", "chain.json", "proof"], 2, true),
    ] {
        let count = Arc::new(AtomicUsize::new(0));
        let command = instrument(cli::Cli::setup_command(cli::Cli::command()), &count)
            .mut_subcommands(|command| instrument(command, &count));
        let matches =
            cli::matches(command, core::iter::once("shukuzo").chain(flags.iter().copied()))
                .unwrap();
        assert_eq!(count.load(Ordering::Relaxed), values, "{flags:?}");
        let converted = cli::parse(&matches);
        assert_eq!(converted.is_ok(), accepted, "{flags:?}: {converted:?}");
        assert_eq!(count.load(Ordering::Relaxed), values, "{flags:?}");
    }
    // reason: an invocation clap rejects for a missing argument is read once more, so that a
    // refused option among its arguments is reported first.
    let count = Arc::new(AtomicUsize::new(0));
    let command = instrument(cli::Cli::setup_command(cli::Cli::command()), &count)
        .mut_subcommands(|command| instrument(command, &count));
    let incomplete = ["shukuzo", "query", "--chain", "chain.json", "SELECT 1", "--format=parquet"];
    let error = cli::matches(command, incomplete).unwrap_err();
    assert_eq!(error.kind(), clap::error::ErrorKind::MissingRequiredArgument);
    assert_eq!(count.load(Ordering::Relaxed), 6);
    // reason: neither names a chain; a value clap reads is read again to report its refusal.
    for (value, reads) in [("libp2p", 2), ("banana", 1)] {
        let count = Arc::new(AtomicUsize::new(0));
        let command = instrument(cli::Cli::command(), &count);
        let argument = format!("--network-backend={value}");
        let result = cli::matches(command, ["shukuzo", argument.as_str()])
            .and_then(|matches| cli::parse(&matches));
        assert_eq!(result.unwrap_err().kind(), clap::error::ErrorKind::ValueValidation, "{value}");
        assert_eq!(count.load(Ordering::Relaxed), reads, "{value}");
    }
}

fn service(cli: cli::Cli) -> cli::Run {
    let cli::Subcommand::Run(run) = cli.command else { panic!("service command") };
    run
}
