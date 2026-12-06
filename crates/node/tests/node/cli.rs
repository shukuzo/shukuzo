//! The command line: the Finney lines operators already run, the SDK's options, and the pruning
//! the service command and `import` request.

use core::num::{NonZeroU32, NonZeroUsize};
use shukuzo_node::cli::options::{Decided, Misuse, Takes};
use shukuzo_node::cli::pruning::{self, Existence, Mode, Retention};
use shukuzo_node::cli::{self, Chain, Command, Interfaces, Metrics};
use shukuzo_store::pruning::{Count, Pruning, Request};
use std::ffi::OsString;
use std::sync::Arc;

const ANSWER: core::time::Duration = core::time::Duration::from_secs(10);

/// The Finney boot node Subtensor's own scripts and guides name.
const BOOTNODE: &str = "/dns/bootnode.finney.chain.opentensor.ai/tcp/30333/ws/p2p/12D3KooWRwbMb85RWnT8DSXSYMWQtuDwh4LJzndoRrTDotTR5gDC";

/// The command line `arguments` state, the program name first.
fn parse(arguments: &[&str]) -> Result<cli::Cli, cli::options::UsageError> {
    cli::options::parse(&arguments.iter().map(OsString::from).collect::<Vec<_>>())
}

/// What a Finney command line asks the node for.
struct Expected {
    rpc: Interfaces,
    prometheus: Interfaces,
    states: Option<Mode>,
    decided: &'static [&'static str],
}

/// Each command line Finney operators run today follows Finney as its script asks: its facts are
/// read, its other options are named once as having no effect, and the node configures from it.
///
/// The lines are the Docker Compose services `mainnet-lite` and `mainnet-archive` as their
/// entrypoint splits them, the running-a-node guide's lite, archive and systemd lines, and the
/// learnbittensor guide's lite and archive lines.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finney_command_lines_follow_finney_as_their_scripts_ask() {
    let chain = "--chain=./chainspecs/raw_spec_finney.json";
    let bootnodes = format!("--bootnodes={BOOTNODE}");
    let compose =
        ["--base-path=/data", chain, "--rpc-external", "--rpc-cors=all", "--no-mdns", &bootnodes];
    let compose_lite = [
        &compose[..],
        &[
            "--sync=warp",
            "--database",
            "paritydb",
            "--db-cache",
            "4096",
            "--trie-cache-size",
            "2048",
        ],
    ]
    .concat();
    let compose_archive = [&compose[..], &["--pruning=archive"]].concat();
    let guide = |middle: &[&'static str]| {
        [
            &["--base-path", "/var/lib/subtensor", "--chain", "./chainspecs/raw_spec_finney.json"]
                [..],
            middle,
            &["--rpc-cors", "all", "--no-mdns", "--bootnodes", BOOTNODE],
        ]
        .concat()
    };
    let guide_lite = guide(&[
        "--sync",
        "warp",
        "--database",
        "paritydb",
        "--db-cache",
        "4096",
        "--trie-cache-size",
        "2048",
    ]);
    let guide_archive = guide(&["--pruning", "archive"]);
    let learn = |middle: &[&'static str], tail: &[&'static str]| {
        [
            &["--chain", "./raw_spec_finney.json", "--base-path", "/var/lib/subtensor"][..],
            middle,
            &[
                "--port",
                "30333",
                "--max-runtime-instances",
                "32",
                "--rpc-max-response-size",
                "2048",
                "--rpc-cors",
                "all",
                "--rpc-port",
                "9944",
                "--bootnodes",
                BOOTNODE,
                "--no-mdns",
                "--rpc-external",
            ],
            tail,
        ]
        .concat()
    };
    let learn_lite = learn(
        &[
            "--sync=warp",
            "--database",
            "paritydb",
            "--db-cache",
            "4096",
            "--trie-cache-size",
            "2048",
        ],
        &[],
    );
    let learn_archive = learn(&["--sync=full", "--pruning", "archive"], &["--prometheus-external"]);
    let cases = [
        (
            "compose mainnet-lite",
            compose_lite,
            Expected {
                rpc: Interfaces::All,
                prometheus: Interfaces::Localhost,
                states: None,
                decided: &[
                    "rpc-cors",
                    "no-mdns",
                    "sync",
                    "database",
                    "db-cache",
                    "trie-cache-size",
                ],
            },
        ),
        (
            "compose mainnet-archive",
            compose_archive,
            Expected {
                rpc: Interfaces::All,
                prometheus: Interfaces::Localhost,
                states: Some(Mode::Archive),
                decided: &["rpc-cors", "no-mdns"],
            },
        ),
        (
            "guide lite and systemd",
            guide_lite,
            Expected {
                rpc: Interfaces::Localhost,
                prometheus: Interfaces::Localhost,
                states: None,
                decided: &[
                    "sync",
                    "database",
                    "db-cache",
                    "trie-cache-size",
                    "rpc-cors",
                    "no-mdns",
                ],
            },
        ),
        (
            "guide archive",
            guide_archive,
            Expected {
                rpc: Interfaces::Localhost,
                prometheus: Interfaces::Localhost,
                states: Some(Mode::Archive),
                decided: &["rpc-cors", "no-mdns"],
            },
        ),
        (
            "learnbittensor lite",
            learn_lite,
            Expected {
                rpc: Interfaces::All,
                prometheus: Interfaces::Localhost,
                states: None,
                decided: &[
                    "sync",
                    "database",
                    "db-cache",
                    "trie-cache-size",
                    "max-runtime-instances",
                    "rpc-max-response-size",
                    "rpc-cors",
                    "no-mdns",
                ],
            },
        ),
        (
            "learnbittensor archive",
            learn_archive,
            Expected {
                rpc: Interfaces::All,
                prometheus: Interfaces::All,
                states: Some(Mode::Archive),
                decided: &[
                    "sync",
                    "max-runtime-instances",
                    "rpc-max-response-size",
                    "rpc-cors",
                    "no-mdns",
                ],
            },
        ),
    ];
    for (name, arguments, expected) in cases {
        let line = [&["shukuzo"][..], &arguments].concat();
        let parsed = parse(&line).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(parsed.decided, expected.decided, "{name}");
        let Command::Run(run) = parsed.command else { panic!("{name}: the service command") };
        assert!(matches!(run.chain, Chain::File(_)), "{name}");
        assert_eq!((run.rpc, run.prometheus), (expected.rpc, expected.prometheus), "{name}");
        assert_eq!(run.pruning, Retention { states: expected.states, blocks: None }, "{name}");
        assert_eq!(run.pruning.archive(), expected.states == Some(Mode::Archive), "{name}");
        assert_eq!(run.metrics, Metrics::Served, "{name}");
        assert_eq!(run.bootnodes.len(), 1, "{name}");
        let config = cli::configuration(
            &run,
            cli::chain_spec(cli::FINNEY).unwrap(),
            NonZeroUsize::new(8).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        assert!(config.network.boot_nodes.iter().any(|node| node.to_string() == BOOTNODE));
        assert!(config.rpc.rate_limit.is_none(), "{name}");
        // reason: Finney's largest answers, `getAllMechagraphs` at 22.4 MB among them, fit.
        assert!(config.rpc.max_response_size >= 22, "{name}");
    }
}

/// The SDK's own test line for a protected node, `--sealing` aside, authors blocks: the node
/// refuses it at its first authoring option and names the one action.
#[test]
fn an_authoring_line_is_refused_naming_the_action() {
    let error = parse(&[
        "shukuzo",
        "--chain",
        "dev",
        "--tmp",
        "--alice",
        "--validator",
        "--rpc-port",
        "9944",
        "--port",
        "0",
        "--prometheus-port",
        "0",
        "--rpc-methods",
        "Unsafe",
        "--no-telemetry",
        "--no-mdns",
        "--unsafe-force-node-key-generation",
    ])
    .unwrap_err();
    assert_eq!(
        *error.misuse,
        Misuse::Refused {
            option: String::from("--alice"),
            answer: "Shukuzo authors no blocks; remove it"
        }
    );
}

/// The SDK's options at its pinned revision, as `vectors/sdk/run.txt` records them.
fn sdk_options() -> Vec<(&'static str, Takes)> {
    include_str!("../../../../vectors/sdk/run.txt")
        .lines()
        .map(|line| {
            let (name, takes) = line.split_once(' ').unwrap();
            let takes = match takes {
                "flag" => Takes::Flag,
                "value" => Takes::Value,
                "values" => Takes::Values,
                "optional" => Takes::OptionalValue,
                other => panic!("{name}: {other}"),
            };
            (name, takes)
        })
        .collect()
}

/// Every option the node decides is one of the SDK's, taking the values the SDK's takes, and every
/// other SDK option is one the node reads: no SDK option is unknown, and no other name is accepted.
#[test]
fn every_sdk_option_is_decided_or_read() {
    let sdk = sdk_options();
    for &Decided { name, takes, refusal: _ } in cli::options::DECIDED {
        assert!(sdk.contains(&(name, takes)), "--{name} {takes:?}");
    }
    for (name, _) in &sdk {
        if cli::options::DECIDED.iter().any(|decided| decided.name == *name) {
            continue;
        }
        let option = format!("--{name}");
        if let Err(error) = parse(&["shukuzo", &option]) {
            assert_ne!(*error.misuse, Misuse::Unexpected(OsString::from(&option)), "{option}");
        }
    }
}

/// The pruning the service command and `import` request from `flags` for a store that is `new`,
/// or exists.
fn requested(flags: &[&str], new: Existence) -> [Result<Request, cli::options::UsageError>; 2] {
    [None, Some("import")].map(|name| {
        let mut line = vec!["shukuzo"];
        line.extend(name);
        if name.is_some() {
            line.extend(["--source", "archive"]);
        }
        line.extend(flags);
        Ok(match parse(&line)?.command {
            Command::Run(run) => pruning::parse(run.pruning, new),
            Command::Import(import) => pruning::parse(import.pruning, new),
            other => panic!("service or import command, not {other:?}"),
        })
    })
}

/// A store's pruning, printed as flags, reads back as the same pruning.
#[test]
fn displayed_pruning_flags_are_parsed_by_service_and_import() {
    for policy in [
        Pruning { states: None, blocks: None },
        Pruning { states: NonZeroU32::new(10), blocks: NonZeroU32::new(10) },
        Pruning { states: NonZeroU32::new(256), blocks: None },
        Pruning { states: None, blocks: NonZeroU32::new(7) },
    ] {
        let displayed = policy.to_string();
        let flags: Vec<_> = displayed.split_whitespace().collect();
        for new in [Existence::Existing, Existence::New] {
            for parsed in requested(&flags, new) {
                assert_eq!(parsed.unwrap(), Request::from(&policy), "{displayed}");
            }
        }
    }
}

/// `--state-pruning` states the store's count of states and `--blocks-pruning` its count of
/// bodies, each `archive-canonical`, the SDK's `archive`, which keeps the same finalized history,
/// or a positive number: omitting either keeps the stored count of an existing store, and in a
/// new one the SDK's window of states and every body.
#[test]
fn pruning_is_parsed_once() {
    use sc_service::{BlocksPruning, PruningMode};

    let window = NonZeroU32::new(256);
    let every = BlocksPruning::KeepFinalized;
    for (flags, states, blocks, sdk) in [
        (&["--state-pruning", "256"][..], window, None, (PruningMode::blocks_pruning(256), every)),
        (
            &["--state-pruning", "archive-canonical"][..],
            None,
            None,
            (PruningMode::ArchiveCanonical, every),
        ),
        (&["--state-pruning", "archive"][..], None, None, (PruningMode::ArchiveCanonical, every)),
        (&["--pruning", "archive"][..], None, None, (PruningMode::ArchiveCanonical, every)),
        (
            &["--state-pruning", "256", "--blocks-pruning", "256"][..],
            window,
            window,
            (PruningMode::blocks_pruning(256), BlocksPruning::Some(256)),
        ),
        (
            &["--state-pruning", "archive-canonical", "--keep-blocks", "4"][..],
            None,
            NonZeroU32::new(4),
            (PruningMode::ArchiveCanonical, BlocksPruning::Some(4)),
        ),
        (
            &["--state-pruning", "4", "--blocks-pruning", "archive-canonical"][..],
            NonZeroU32::new(4),
            None,
            (PruningMode::blocks_pruning(4), every),
        ),
    ] {
        for parsed in requested(flags, Existence::New) {
            let parsed = parsed.unwrap().over(&Pruning::default());
            assert_eq!(parsed, Pruning { states, blocks }, "{flags:?}");
            assert_eq!(pruning::sdk(&parsed), sdk, "{flags:?}");
        }
    }
    let default = pruning::sdk_window();
    for parsed in requested(&[], Existence::New) {
        let parsed = parsed.unwrap();
        assert_eq!(parsed, Request { states: Count::Last(default), blocks: Count::All });
        assert_eq!(
            pruning::sdk(&parsed.over(&Pruning::default())),
            (PruningMode::default(), BlocksPruning::KeepFinalized)
        );
    }
    for parsed in requested(&[], Existence::Existing) {
        assert_eq!(parsed.unwrap(), Request::default());
    }
    // reason: a flag left out of the command line leaves an existing store's count as it is.
    for (flags, request) in [
        (
            &["--state-pruning", "64"][..],
            Request { states: Count::stated(NonZeroU32::new(64)), blocks: Count::Stored },
        ),
        (
            &["--state-pruning", "archive-canonical"][..],
            Request { states: Count::All, blocks: Count::Stored },
        ),
        (
            &["--blocks-pruning", "64"][..],
            Request { states: Count::Stored, blocks: Count::stated(NonZeroU32::new(64)) },
        ),
        (
            &["--blocks-pruning", "archive-canonical"][..],
            Request { states: Count::Stored, blocks: Count::All },
        ),
    ] {
        for parsed in requested(flags, Existence::Existing) {
            assert_eq!(parsed.unwrap(), request, "{flags:?}");
        }
    }
    for flags in [
        &["--state-pruning=-1"][..],
        &["--state-pruning", "0"],
        &["--state-pruning", "1.5"],
        &["--state-pruning", "4294967296"],
        &["--state-pruning", "all"],
        &["--blocks-pruning", "0"],
        &["--blocks-pruning", "all"],
        &["--state-pruning", "256", "--pruning", "256"],
        &["--blocks-pruning", "256", "--keep-blocks", "256"],
    ] {
        for parsed in requested(flags, Existence::New) {
            let refused = parsed.unwrap_err();
            assert!(
                matches!(*refused.misuse, Misuse::InvalidValue(_) | Misuse::Duplicate(_)),
                "{flags:?}: {refused}"
            );
        }
    }
}

struct Output(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Output {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn query_commands_use_the_export_and_output_owners() {
    use arrow::array::{RecordBatchIterator, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("value", DataType::UInt64, false)],
        std::collections::HashMap::from([(
            "shukuzo.status".into(),
            "{\"source\":\"generated\"}".into(),
        )]),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![u64::MAX]))])
            .unwrap();
    // reason: file formats persist through the export owner; a table is written only here.
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("result");
    let Command::Query(query) = parse(&[
        "shukuzo",
        "query",
        "--chain",
        "chain.json",
        "SELECT 1",
        "--output",
        path.to_str().unwrap(),
    ])
    .unwrap()
    .command
    else {
        panic!("query");
    };
    std::fs::write(&path, b"previous").unwrap();
    let reader = Box::new(RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()));
    assert_eq!(
        tokio::time::timeout(ANSWER, query.write(reader, Box::new(std::io::sink())))
            .await
            .unwrap()
            .unwrap(),
        (schema.clone(), 1)
    );
    // reason: a table groups an integer's thousands.
    assert!(
        String::from_utf8(std::fs::read(&path).unwrap())
            .unwrap()
            .contains("18,446,744,073,709,551,615")
    );
    for format in ["table", "json", "csv"] {
        let Command::Query(query) = parse(&[
            "shukuzo",
            "query",
            "--connect",
            "http://localhost:8815",
            "SELECT 1",
            "--format",
            format,
        ])
        .unwrap()
        .command
        else {
            panic!("query");
        };
        let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let reader = Box::new(RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()));
        assert_eq!(
            tokio::time::timeout(ANSWER, query.write(reader, Box::new(Output(bytes.clone()))))
                .await
                .unwrap()
                .unwrap(),
            (schema.clone(), 1)
        );
        let bytes = bytes.lock().unwrap();
        // reason: a table groups an integer's thousands.
        let expected = match format {
            "table" => "18,446,744,073,709,551,615".to_owned(),
            _ => u64::MAX.to_string(),
        };
        assert!(String::from_utf8(bytes.clone()).unwrap().contains(&expected));
    }
}
