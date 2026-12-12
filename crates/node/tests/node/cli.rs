//! The command line: the Finney lines operators already run, the SDK's options, and the pruning
//! the service command and `import` request.

use core::num::{NonZeroU32, NonZeroUsize};
use sc_network::config::SyncMode;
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
    sync: SyncMode,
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
                sync: SyncMode::Warp,
                decided: &["no-mdns", "database", "db-cache", "trie-cache-size"],
            },
        ),
        (
            "compose mainnet-archive",
            compose_archive,
            Expected {
                rpc: Interfaces::All,
                prometheus: Interfaces::Localhost,
                states: Some(Mode::Archive),
                sync: SyncMode::Warp,
                decided: &["no-mdns"],
            },
        ),
        (
            "guide lite and systemd",
            guide_lite,
            Expected {
                rpc: Interfaces::Localhost,
                prometheus: Interfaces::Localhost,
                states: None,
                sync: SyncMode::Warp,
                decided: &["database", "db-cache", "trie-cache-size", "no-mdns"],
            },
        ),
        (
            "guide archive",
            guide_archive,
            Expected {
                rpc: Interfaces::Localhost,
                prometheus: Interfaces::Localhost,
                states: Some(Mode::Archive),
                sync: SyncMode::Warp,
                decided: &["no-mdns"],
            },
        ),
        (
            "learnbittensor lite",
            learn_lite,
            Expected {
                rpc: Interfaces::All,
                prometheus: Interfaces::Localhost,
                states: None,
                sync: SyncMode::Warp,
                decided: &[
                    "database",
                    "db-cache",
                    "trie-cache-size",
                    "max-runtime-instances",
                    "rpc-max-response-size",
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
                sync: SyncMode::Full,
                decided: &["max-runtime-instances", "rpc-max-response-size", "no-mdns"],
            },
        ),
    ];
    let document = Chain::Finney.document().unwrap();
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
            cli::chain_spec(&document).unwrap(),
            NonZeroUsize::new(8).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        assert_eq!(config.network.sync_mode, expected.sync, "{name}");
        assert_eq!(config.rpc.cors, None, "{name}");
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

/// One or two valid values for an SDK option that Shukuzo reads.
fn read_sample(name: &str) -> &'static [&'static str] {
    match name {
        "base-path" | "keystore-path" | "node-key-file" | "password-filename" => &["/data"],
        "blocks-pruning" | "keep-blocks" | "pruning" | "state-pruning" => &["256"],
        "bootnodes" | "reserved-nodes" => &[BOOTNODE, BOOTNODE],
        "chain" => &["finney"],
        "listen-addr" | "public-addr" => &["/ip4/127.0.0.1/tcp/1", "/ip4/127.0.0.1/tcp/2"],
        "log" => &["info", "sync=debug"],
        "node-key" => &["0x01"],
        "password" => &["secret"],
        "port" | "prometheus-port" | "rpc-port" => &["9944"],
        "rpc-cors" => &["all"],
        "rpc-methods" => &["safe"],
        "rpc-rate-limit" => &["10"],
        "rpc-rate-limit-whitelisted-ips" => &["10.0.0.0/8", "192.168.0.0/16"],
        "sync" => &["warp"],
        other => panic!("no sample value for read SDK option --{other}"),
    }
}

/// Every option the node decides is one of the SDK's, taking the values the SDK's takes, and every
/// other SDK option is one the node reads with the exact arity `vectors/sdk/run.txt` states: no
/// SDK option is unknown, and no other name is accepted.
#[test]
fn every_sdk_option_is_decided_or_read() {
    let sdk = sdk_options();
    for &Decided { name, takes, refusal: _ } in cli::options::DECIDED {
        assert!(sdk.contains(&(name, takes)), "--{name} {takes:?}");
    }
    for (name, takes) in &sdk {
        if cli::options::DECIDED.iter().any(|decided| decided.name == *name) {
            continue;
        }
        let option = format!("--{name}");
        match takes {
            Takes::Flag => {
                let parsed = parse(&["shukuzo", &option]).unwrap_or_else(|error| {
                    panic!("{option}: {error}");
                });
                assert!(parsed.decided.is_empty(), "{option}");
                assert_eq!(
                    *parse(&["shukuzo", &format!("{option}=1")]).unwrap_err().misuse,
                    Misuse::UnexpectedValue(option.clone()),
                    "{option}"
                );
            }
            Takes::Value => {
                assert_eq!(
                    *parse(&["shukuzo", &option]).unwrap_err().misuse,
                    Misuse::MissingValue(option.clone()),
                    "{option}"
                );
                let [sample] = read_sample(name) else { panic!("{option}: one sample") };
                let parsed = parse(&["shukuzo", &option, sample]).unwrap_or_else(|error| {
                    panic!("{option} {sample}: {error}");
                });
                assert!(parsed.decided.is_empty(), "{option}");
                assert_eq!(
                    *parse(&["shukuzo", &option, sample, "extra"]).unwrap_err().misuse,
                    Misuse::Unexpected(OsString::from("extra")),
                    "{option}"
                );
            }
            Takes::Values => {
                assert_eq!(
                    *parse(&["shukuzo", &option]).unwrap_err().misuse,
                    Misuse::MissingValue(option.clone()),
                    "{option}"
                );
                let [first, second] = read_sample(name) else { panic!("{option}: two samples") };
                let parsed = parse(&["shukuzo", &option, first, second]).unwrap_or_else(|error| {
                    panic!("{option} {first} {second}: {error}");
                });
                assert!(parsed.decided.is_empty(), "{option}");
                assert_eq!(
                    *parse(&["shukuzo", &format!("{option}={first}"), "extra"]).unwrap_err().misuse,
                    Misuse::Unexpected(OsString::from("extra")),
                    "{option}"
                );
            }
            Takes::OptionalValue => panic!("unexpected read optional option {option}"),
        }
    }
}

/// The pruning the service command requests from `flags` for a store that is `new`, or exists.
fn requested(flags: &[&str], new: Existence) -> Result<Request, cli::options::UsageError> {
    let line = [&["shukuzo"][..], flags].concat();
    match parse(&line)?.command {
        Command::Run(run) => Ok(pruning::parse(run.pruning, new)),
        other => panic!("service command, not {other:?}"),
    }
}

/// A store's pruning, printed as flags, reads back as the same pruning.
#[test]
fn displayed_pruning_flags_are_parsed_by_the_service() {
    for policy in [
        Pruning { states: None, blocks: None },
        Pruning { states: NonZeroU32::new(10), blocks: NonZeroU32::new(10) },
        Pruning { states: NonZeroU32::new(256), blocks: None },
        Pruning { states: None, blocks: NonZeroU32::new(7) },
    ] {
        let displayed = policy.to_string();
        let flags: Vec<_> = displayed.split_whitespace().collect();
        for new in [Existence::Existing, Existence::New] {
            assert_eq!(requested(&flags, new).unwrap(), Request::from(&policy), "{displayed}");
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
        let parsed = requested(flags, Existence::New).unwrap().over(&Pruning::default());
        assert_eq!(parsed, Pruning { states, blocks }, "{flags:?}");
        assert_eq!(pruning::sdk(&parsed), sdk, "{flags:?}");
    }
    let default = pruning::sdk_window();
    let parsed = requested(&[], Existence::New).unwrap();
    assert_eq!(parsed, Request { states: Count::Last(default), blocks: Count::All });
    assert_eq!(
        pruning::sdk(&parsed.over(&Pruning::default())),
        (PruningMode::default(), BlocksPruning::KeepFinalized)
    );
    assert_eq!(requested(&[], Existence::Existing).unwrap(), Request::default());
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
        assert_eq!(requested(flags, Existence::Existing).unwrap(), request, "{flags:?}");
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
        let refused = requested(flags, Existence::New).unwrap_err();
        assert!(
            matches!(*refused.misuse, Misuse::InvalidValue(_) | Misuse::Duplicate(_)),
            "{flags:?}: {refused}"
        );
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
