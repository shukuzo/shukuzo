use core::assert_matches;
use core::num::{NonZeroU32, NonZeroUsize};
use core::sync::atomic::{AtomicUsize, Ordering};
use std::ffi::OsString;
use std::io::Write as _;
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;

use futures::FutureExt as _;
use sc_network::config::SyncMode;
use sc_service::ChainSpec;
use sc_service::config::{IpNetwork, KeystoreConfig, RpcMethods};
use scale_info::Path;
use shukuzo_core::merkle::Entry;
use shukuzo_sql::sqlparser::dialect::{DatabricksDialect, GenericDialect};
use shukuzo_sql::sqlparser::parser::Parser;
use shukuzo_sql::sqlparser::tokenizer::TokenizerError;
use sp_core::crypto::ExposeSecret as _;
use sp_crypto_hashing::twox_128;
use sp_runtime::generic::BlockId;

use crate::cli;
use crate::cli::shell;

/// The command line `arguments` state, the program name first.
fn parsed(arguments: &[&str]) -> cli::Cli {
    let line = arguments.iter().map(OsString::from).collect::<Vec<_>>();
    cli::options::parse(&line).unwrap_or_else(|error| panic!("{arguments:?}: {error}"))
}

/// The status command for the node at `uri`.
fn status_of(uri: &str) -> cli::status::Status {
    match parsed(&["shukuzo", "status", "--connect", uri]).command {
        cli::Command::Status(status) => status,
        other => panic!("the status command, not {other:?}"),
    }
}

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
async fn status_states_the_history_and_a_refused_execution() {
    for (gap, refused, expected) in [
        (None, None, "History   states #0 to #4, complete"),
        (Some(3), None, "History   states #0 to #4, gap from #3"),
        (Some(2), Some(2), "Refused   execution at #2; a restart retries it"),
    ] {
        status_with_history(gap, refused, expected).await;
    }
}

async fn status_with_history(gap: Option<u32>, refused: Option<u32>, expected: &str) {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut rpc = jsonrpsee::RpcModule::new(Arc::clone(&calls));
    let _ = rpc
        .register_method("shukuzo_status", move |params, calls, _| {
            let _ = params.parse::<[(); 0]>().unwrap();
            let _ = calls.fetch_add(1, Ordering::Relaxed);
            let mut reply = status_result();
            reply["history"]["gap"] = serde_json::json!(gap);
            reply["refused"] = serde_json::json!(refused);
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
    let status = status_of(&uri);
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
    assert!(output.lines().any(|line| line == expected), "{output}");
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
        "drained": 3,
        "applied": 2,
        "history": { "from": 0, "to": 4, "gap": null },
        "refused": null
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
    let status = status_of(&uri);
    let error = status.run().await.unwrap_err();
    status_responder(&mut responders).await;
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("expected JSON-RPC 2.0"), "{report}");
}

#[test]
fn published_guides_have_parsed_commands_and_sql() {
    let parse_sql = |specimen: &str| {
        let statements = if specimen.contains(" AS OF ") {
            // The generic dialect does not enable table version syntax.
            let sql = specimen.replace("VERSION AS OF BLOCK", "VERSION AS OF 1");
            Parser::parse_sql(&DatabricksDialect, &sql)
        } else {
            Parser::parse_sql(&GenericDialect, specimen)
        };
        assert!(!statements.unwrap().is_empty(), "empty SQL example");
    };
    let guides = [
        ("README.md", include_str!("../../../../README.md"), (8, 0)),
        ("docs/CRATES.md", include_str!("../../../../docs/CRATES.md"), (10, 0)),
        ("docs/QUERYING.md", include_str!("../../../../docs/QUERYING.md"), (24, 26)),
        ("docs/OPERATING.md", include_str!("../../../../docs/OPERATING.md"), (23, 2)),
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
                            if let cli::Command::Query(query) = parsed(&arguments).command
                                && let Some(sql) = &query.sql
                            {
                                published.1 += 1;
                                parse_sql(sql);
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
                    let _ = parsed(&command.split_whitespace().collect::<Vec<_>>());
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

/// Every option a guide names in running text is one a command reads, with any value given.
#[test]
fn documented_options_are_read() {
    let read = |given: &[&str]| {
        usages().into_iter().any(|(command, _)| {
            let line = format!("shukuzo {command} {}", given.join(" "));
            let line = line.split_whitespace().map(OsString::from).collect::<Vec<_>>();
            !cli::options::parse(&line).is_err_and(|error| {
                matches!(
                    *error.misuse,
                    cli::options::Misuse::Unexpected(_)
                        | cli::options::Misuse::UnexpectedValue(_)
                        | cli::options::Misuse::InvalidValue(_)
                )
            })
        })
    };
    let placeholder = |word: &str| {
        word.contains('|')
            || (word.contains(|symbol: char| symbol.is_ascii_uppercase())
                && !word.contains(|symbol: char| symbol.is_ascii_lowercase()))
    };
    let mut refused = Vec::new();
    for (path, source) in [
        ("README.md", include_str!("../../../../README.md")),
        ("SHUKUZO.md", include_str!("../../../../SHUKUZO.md")),
        ("docs/CRATES.md", include_str!("../../../../docs/CRATES.md")),
        ("docs/QUERYING.md", include_str!("../../../../docs/QUERYING.md")),
        ("docs/OPERATING.md", include_str!("../../../../docs/OPERATING.md")),
    ] {
        let spans =
            source.split("```").step_by(2).flat_map(|part| part.split('`').skip(1).step_by(2));
        for span in spans.filter(|span| span.starts_with("--") && *span != "--") {
            let words = span.split_whitespace().collect::<Vec<_>>();
            for index in (0..words.len()).filter(|&index| words[index].starts_with("--")) {
                let valued = words
                    .get(index + 1)
                    .is_some_and(|word| !word.starts_with("--") && !placeholder(word));
                if !read(&words[index..=index + usize::from(valued)]) {
                    refused.push(format!("{path}: `{span}`"));
                }
            }
        }
    }
    assert!(refused.is_empty(), "{refused:#?} name options no command reads, or values it refuses");
}

#[tokio::test]
async fn status_names_an_unreachable_uri_without_claiming_a_stopped_node() {
    let address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let uri = format!("http://{address}");
    let status = status_of(&uri);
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
        .register_method("shukuzo_status", |_, _, _| "x".repeat(cli::status::REPLY_BYTES + 1))
        .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default().build("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", server.local_addr().unwrap());
    let server = server.start(rpc);
    let status = status_of(&uri);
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
fn operating_status_example_parses() {
    let document = include_str!("../../../../docs/OPERATING.md");
    let example = document.lines().find(|text| text.starts_with("shukuzo status")).unwrap();
    let cli::Command::Status(_) = parsed(&example.split_whitespace().collect::<Vec<_>>()).command
    else {
        panic!("{example}")
    };
}

#[test]
fn operating_running_store_remedy_parses() {
    let document = include_str!("../../../../docs/OPERATING.md");
    let row = document
        .lines()
        .find(|line| line.starts_with("| `query --base-path` while the node runs"))
        .unwrap();
    let remedy = row.split('|').nth(3).unwrap();
    assert!(remedy.contains("(QUERYING.md#connect)"));
    let document = include_str!("../../../../docs/QUERYING.md");
    let example =
        document.lines().find(|text| text.starts_with("shukuzo query --connect ")).unwrap();
    let cli::Command::Query(query) =
        parsed(&example.split_whitespace().collect::<Vec<_>>()).command
    else {
        panic!("{example}")
    };
    assert!(matches!(query.source, cli::query::Source::Node(_)), "{example}");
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

/// The loaded spec answers every field the service reads as the SDK's spec over Finney's raw spec,
/// and builds no genesis storage itself.
#[test]
fn loaded_spec_answers_as_the_sdk_spec() {
    let document = cli::Chain::Finney.document().unwrap();
    let mut loaded = cli::chain_spec(&document).unwrap();
    let sdk =
        sc_service::GenericChainSpec::<sc_service::NoExtension>::from_json_bytes(document).unwrap();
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

/// `check-store` exits 0 for intact databases and `REPAIRED` for repaired ones, a status apart
/// from a failure's 1 and a usage error's 2, so a script tells the three apart.
#[test]
fn check_store_tells_a_repair_from_a_clean_pass() {
    assert_eq!(cli::Integrity::Passed.report(), ("ok", ExitCode::SUCCESS));
    assert_eq!(cli::Integrity::Repaired.report(), ("repaired", ExitCode::from(cli::REPAIRED)));
    assert_ne!(cli::REPAIRED, cli::USAGE);
}

/// The built-in Finney spec is the file its provenance records, byte for byte.
#[test]
fn the_built_in_finney_spec_is_the_recorded_file() {
    let provenance: serde_json::Value =
        serde_json::from_str(include_str!("../../../../vectors/chain/finney/provenance.json"))
            .unwrap();
    let document = cli::Chain::Finney.document().unwrap();
    assert_eq!(provenance["bytes"], document.len());
    assert_eq!(provenance["blake2_256"], hex::encode(sp_crypto_hashing::blake2_256(&document)));
    let spec = cli::chain_spec(&document).unwrap();
    assert_eq!(spec.id(), "bittensor");
}

/// A chain that is no file says that Finney is built in and any other chain is a raw spec file.
#[test]
fn a_chain_that_is_no_file_names_both_answers() {
    let directory = shukuzo_test_utils::directory::scratch();
    let absent = directory.path().join("local");
    let refusal = cli::Chain::File(absent.clone()).document().unwrap_err().to_string();
    assert_eq!(
        refusal,
        format!(
            "--chain {}: no such file; finney is built in, and any other chain is its raw chain spec file",
            absent.display()
        )
    );
}

/// The configuration of a bare command line: what the node derives rather than reads.
///
/// Warp sync is asked for and `service::new_full` takes it only over a store without finalized
/// state, so the sync mode follows the store; the node's name is set from its peer ID at start;
/// the executor's instances and runtimes follow the execution slots of the cores; the JSON-RPC
/// limits are the node's own, with the rate limiter off; no development seed, offchain worker or
/// mDNS runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_command_line_configures_the_derived_values() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().to_str().unwrap();
    let document = cli::Chain::Finney.document().unwrap();
    for parallelism in [1, 2, 16, 1024] {
        let parallelism = NonZeroUsize::new(parallelism).unwrap();
        let cli::Command::Run(run) = parsed(&["shukuzo", "-d", base]).command else {
            panic!("the service command")
        };
        let spec = cli::chain_spec(&document).unwrap();
        let config =
            cli::configuration(&run, spec, parallelism, tokio::runtime::Handle::current()).unwrap();
        assert_eq!(config.network.sync_mode, SyncMode::Warp);
        assert_eq!(config.network.node_name, "");
        assert_eq!(config.network.max_blocks_per_request, cli::MAX_BLOCKS_PER_REQUEST);
        assert!(matches!(
            config.network.transport,
            sc_network::config::TransportConfig::Normal {
                enable_mdns: false,
                allow_private_ip: false
            }
        ));
        assert!(!config.network.allow_non_globals_in_dht);
        assert_eq!(config.executor.max_runtime_instances, crate::execution::instances(parallelism));
        assert_eq!(config.executor.runtime_cache_size, 2);
        assert_eq!(config.rpc.max_connections, cli::RPC_MAX_CONNECTIONS);
        assert_eq!(config.rpc.max_subs_per_conn, cli::RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION);
        assert_eq!(
            (cli::RPC_MAX_CONNECTIONS, cli::RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION),
            (10_000, 10_000)
        );
        assert_eq!(config.rpc.max_request_size, cli::RPC_MAX_REQUEST_MEGABYTES);
        assert!(config.rpc.rate_limit.is_none());
        assert_eq!(config.rpc.rate_limit_whitelisted_ips, Vec::<IpNetwork>::new());
        assert!(!config.rpc.rate_limit_trust_proxy_headers);
        assert!(matches!(config.rpc.methods, RpcMethods::Auto));
        assert!(matches!(
            &config.keystore,
            KeystoreConfig::Path { path, password: None }
                if path == &config.data_path.join("keystore")
        ));
        assert_eq!(config.dev_key_seed, None);
        assert!(!config.offchain_worker.enabled);
        assert_eq!(config.base_path.path(), directory.path());
    }
}

/// Each execution slot keeps one instance beside the head's 64, and the slots that run at once
/// leave half the free disk free of their seeds.
#[test]
fn execution_widths_follow_the_cores_within_the_free_disk() {
    assert_eq!(crate::execution::instances(NonZeroUsize::MIN), 65);
    // reason: each seed reaches twice the head state, and half the free space stays free.
    let fitting = |slots, free, state| {
        crate::execution::width(NonZeroUsize::new(slots).unwrap(), free, state).get()
    };
    let gigabyte = 1 << 30;
    assert_eq!(fitting(32, 100 * gigabyte, 2 * gigabyte), 12);
    assert_eq!(fitting(8, 100 * gigabyte, 2 * gigabyte), 8);
    assert_eq!(fitting(8, 7 * gigabyte, 2 * gigabyte), 1);
    assert_eq!(fitting(8, 0, 2 * gigabyte), 1);
    assert_eq!(fitting(8, u64::MAX, 0), 8);
}

/// The largest JSON-RPC answer the node serves holds everything a 15 MiB request limit allows and
/// Finney's largest answers, `getAllMechagraphs` at 22.4 MB among them.
#[test]
fn the_answer_limit_holds_finneys_largest_answers() {
    const FINNEY_LARGEST_BYTES: u64 = 22_400_000;
    let megabytes = crate::rpc::server::answer_megabytes(cli::RPC_MAX_REQUEST_MEGABYTES);
    assert!(megabytes >= cli::RPC_MAX_REQUEST_MEGABYTES, "{megabytes}");
    assert!(u64::from(megabytes) << 20 > FINNEY_LARGEST_BYTES, "{megabytes}");
}

/// `--rpc-external` serves JSON-RPC on every interface for any origin with the safe methods;
/// localhost keeps the SDK's local origins; metrics follow `--prometheus-external` and stop with
/// `--no-prometheus`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listeners_follow_the_line() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().to_str().unwrap();
    let document = cli::Chain::Finney.document().unwrap();
    let configured = |arguments: &[&str]| {
        let line = [&["shukuzo", "-d", base][..], arguments].concat();
        let cli::Command::Run(run) = parsed(&line).command else { panic!("the service command") };
        let spec = cli::chain_spec(&document).unwrap();
        cli::configuration(&run, spec, NonZeroUsize::MIN, tokio::runtime::Handle::current())
            .unwrap()
    };
    let local = configured(&[]);
    let listening = |config: &sc_service::Configuration| {
        config
            .rpc
            .addr
            .as_ref()
            .unwrap()
            .iter()
            .map(|endpoint| endpoint.listen_addr)
            .collect::<Vec<_>>()
    };
    assert!(listening(&local).iter().all(|address| address.ip().is_loopback()));
    assert!(local.rpc.cors.as_ref().unwrap().iter().any(|origin| origin == "http://localhost:*"));
    assert!(local.prometheus_config.as_ref().unwrap().port.ip().is_loopback());
    let external = configured(&["--rpc-external", "--prometheus-external", "--rpc-port=9955"]);
    assert!(listening(&external).iter().all(|address| address.ip().is_unspecified()));
    assert!(listening(&external).iter().all(|address| address.port() == 9955));
    assert_eq!(external.rpc.cors, None);
    assert!(external.prometheus_config.as_ref().unwrap().port.ip().is_unspecified());
    assert!(configured(&["--no-prometheus"]).prometheus_config.is_none());

    let custom = configured(&[
        "--rpc-external",
        "--rpc-methods",
        "safe",
        "--rpc-cors",
        "http://a.example,http://b.example",
        "--rpc-rate-limit",
        "12",
        "--rpc-rate-limit-whitelisted-ips",
        "10.0.0.0/8",
        "192.168.1.0/24",
        "--rpc-rate-limit-trust-proxy-headers",
        "--sync",
        "full",
        "--allow-private-ip",
    ]);
    let expected_cors =
        Some(vec![String::from("http://a.example"), String::from("http://b.example")]);
    let expected_whitelist = vec![
        "10.0.0.0/8".parse::<IpNetwork>().unwrap(),
        "192.168.1.0/24".parse::<IpNetwork>().unwrap(),
    ];
    assert!(matches!(custom.rpc.methods, RpcMethods::Safe));
    assert_eq!(custom.rpc.cors, expected_cors);
    assert_eq!(custom.rpc.rate_limit, NonZeroU32::new(12));
    assert_eq!(custom.rpc.rate_limit_whitelisted_ips, expected_whitelist);
    assert!(custom.rpc.rate_limit_trust_proxy_headers);
    for endpoint in custom.rpc.addr.as_ref().unwrap() {
        assert!(matches!(endpoint.rpc_methods, RpcMethods::Safe));
        assert_eq!(endpoint.cors, expected_cors);
        assert_eq!(endpoint.rate_limit, NonZeroU32::new(12));
        assert_eq!(endpoint.rate_limit_whitelisted_ips, expected_whitelist);
        assert!(endpoint.rate_limit_trust_proxy_headers);
    }
    assert_eq!(custom.network.sync_mode, SyncMode::Full);
    assert!(matches!(
        custom.network.transport,
        sc_network::config::TransportConfig::Normal { enable_mdns: false, allow_private_ip: true }
    ));
    assert!(!custom.network.allow_non_globals_in_dht);

    let local_all_cors = configured(&["--rpc-cors", "all", "--no-private-ip"]);
    assert_eq!(local_all_cors.rpc.cors, None);
    assert!(matches!(
        local_all_cors.network.transport,
        sc_network::config::TransportConfig::Normal { enable_mdns: false, allow_private_ip: false }
    ));

    let keystore_dir = directory.path().join("custom-keys");
    let pass_file = directory.path().join("secret.txt");
    std::fs::write(&pass_file, "line1\n").unwrap();
    let with_file = configured(&[
        "--keystore-path",
        keystore_dir.to_str().unwrap(),
        "--password-filename",
        pass_file.to_str().unwrap(),
    ]);
    assert!(matches!(
        &with_file.keystore,
        KeystoreConfig::Path { path, password: Some(secret) }
            if path == &keystore_dir && secret.expose_secret() == "line1\n"
    ));
    let with_inline = configured(&["--password", "inline-pass"]);
    assert!(matches!(
        &with_inline.keystore,
        KeystoreConfig::Path { path, password: Some(secret) }
            if path == &with_inline.data_path.join("keystore")
                && secret.expose_secret() == "inline-pass"
    ));
    let missing_pass = directory.path().join("missing.txt");
    let cli::Command::Run(run) =
        parsed(&["shukuzo", "-d", base, "--password-filename", missing_pass.to_str().unwrap()])
            .command
    else {
        panic!("the service command")
    };
    let error = cli::configuration(
        &run,
        cli::chain_spec(&document).unwrap(),
        NonZeroUsize::MIN,
        tokio::runtime::Handle::current(),
    )
    .unwrap_err();
    assert!(
        matches!(&error, cli::ConfigurationError::ReadPassword { path, source: _ } if path == &missing_pass)
    );
    assert!(error.to_string().contains(&missing_pass.display().to_string()), "{error}");
    let max_password = usize::try_from(cli::MAX_PASSWORD_BYTES).unwrap();
    let at_limit = directory.path().join("at-limit.txt");
    std::fs::write(&at_limit, "x".repeat(max_password)).unwrap();
    let bounded = configured(&["--password-filename", at_limit.to_str().unwrap()]);
    assert!(matches!(
        &bounded.keystore,
        KeystoreConfig::Path { path: _, password: Some(secret) }
            if secret.expose_secret().len() == max_password
    ));
    let over_limit = directory.path().join("over-limit.txt");
    std::fs::write(&over_limit, "x".repeat(max_password + 1)).unwrap();
    let cli::Command::Run(run) =
        parsed(&["shukuzo", "-d", base, "--password-filename", over_limit.to_str().unwrap()])
            .command
    else {
        panic!("the service command")
    };
    let error = cli::configuration(
        &run,
        cli::chain_spec(&document).unwrap(),
        NonZeroUsize::MIN,
        tokio::runtime::Handle::current(),
    )
    .unwrap_err();
    assert!(
        matches!(&error, cli::ConfigurationError::ReadPassword { path, source: _ } if path == &over_limit)
    );
}

/// Absent `-d`, the base directory is `shukuzo` whatever the binary's file is called, here a
/// test binary's, so a renamed or versioned binary opens the same store.
#[test]
fn default_base_path_does_not_follow_the_file_name() {
    let file = std::env::current_exe().unwrap();
    assert_ne!(file.file_name().unwrap(), "shukuzo");
    assert_eq!(cli::base_path(None).path().file_name().unwrap(), "shukuzo");
}

/// The usage text of the service command and of each subcommand, as `--help` prints it.
fn usages() -> Vec<(&'static str, &'static str)> {
    ["", "query", "prove", "verify", "status", "check-store"]
        .into_iter()
        .map(|command| {
            let line = ["shukuzo", command, "--help"].into_iter().filter(|word| !word.is_empty());
            let cli::Command::Help(usage) = parsed(&line.collect::<Vec<_>>()).command else {
                panic!("{command} help")
            };
            (command, usage)
        })
        .collect()
}

/// Every option a usage text names is one its command reads: no text describes an option the
/// command would call unknown.
#[test]
fn usage_names_only_options_the_command_reads() {
    for (command, usage) in usages() {
        for word in usage.split(|symbol: char| !(symbol.is_ascii_alphanumeric() || symbol == '-')) {
            let Some(name) = word.strip_prefix("--").filter(|name| !name.is_empty()) else {
                continue;
            };
            let option = format!("--{name}");
            let line = ["shukuzo", command, option.as_str()]
                .into_iter()
                .filter(|word| !word.is_empty())
                .map(OsString::from)
                .collect::<Vec<_>>();
            if let Err(error) = cli::options::parse(&line) {
                assert_ne!(
                    *error.misuse,
                    cli::options::Misuse::Unexpected(OsString::from(&option)),
                    "{command}: {usage}"
                );
            }
        }
    }
}

/// A usage error names what is wrong in one line, then the command's usage and where help is.
#[test]
fn a_usage_error_names_the_misuse_then_the_usage() {
    for (line, first, usage) in [
        (
            &["shukuzo", "--sealing"][..],
            "error: unexpected argument '--sealing' found",
            "Usage: shukuzo [OPTIONS]",
        ),
        (&["shukuzo", "prove"], "error: --output is required", "Usage: shukuzo prove"),
        (
            &["shukuzo", "query", "--format", "xml"],
            "error: invalid value 'xml' for --format",
            "Usage: shukuzo query",
        ),
        (
            &["shukuzo", "--dev"],
            "error: --dev: Shukuzo authors no development chain",
            "Usage: shukuzo [OPTIONS]",
        ),
    ] {
        let arguments = line.iter().map(OsString::from).collect::<Vec<_>>();
        let error = cli::options::parse(&arguments).unwrap_err().to_string();
        assert!(error.lines().next().unwrap().starts_with(first), "{error}");
        assert!(error.contains(usage), "{error}");
        assert!(error.ends_with("For more information, try '--help'."), "{error}");
    }
}

#[test]
fn hex_argument_error_does_not_repeat_its_source() {
    let error = cli::bytes("0xzz").unwrap_err();
    let mut current: &(dyn core::error::Error + 'static) = &error;
    while let Some(next) = current.source() {
        let outer = format!("{current}");
        let inner = format!("{next}");
        assert!(!outer.ends_with(&inner), "layer repeated its source: {outer} -> {inner}");
        current = next;
    }
    assert!(core::error::Error::source(&error).is_none());
    assert_eq!(shukuzo_core::error::report(&error), format!("{error}"));
}
