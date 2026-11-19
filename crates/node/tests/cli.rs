//! The command line's surface: the commands and their flags as the service, `import`, `query` and
//! the other subcommands parse them, against the SDK's own spelling and defaults.

use clap::parser::ValueSource;
use clap::{CommandFactory as _, FromArgMatches as _};
use core::assert_matches;
use core::num::NonZeroU32;
use sc_cli::{CliConfiguration as _, RunCmd, SubstrateCli as _};
use sc_service::config::KeystoreConfig;
use shukuzo_node::cli::pruning::Existence;
use shukuzo_node::cli::{Cli, Connection, Format, Subcommand, pruning};
use shukuzo_node::{cli, service};
use shukuzo_store::pruning::{Count, Pruning, Request};
use shukuzo_test_support::generated;
use sp_runtime::generic::BlockId;
use sp_storage::StorageKey;
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::runtime::Handle;

const ANSWER: core::time::Duration = core::time::Duration::from_secs(10);

/// Whether `connection` names the local store of `chain.json` under the default base path.
fn local(connection: &Connection) -> bool {
    connection.connect.is_none()
        && connection.shared_params.chain.as_deref() == Some("chain.json")
        && connection.shared_params.base_path.is_none()
}

#[test]
fn cli_surface_pinned() {
    for command in ["query", "shell"] {
        let sql: &[&str] = if command == "query" { &["SELECT 1"] } else { &[] };
        let parsed = Cli::try_from_iter(
            ["shukuzo", command, "--chain", "chain.json"].into_iter().chain(sql.iter().copied()),
        )
        .unwrap();
        let connection = match &parsed.command {
            Subcommand::Query(query) => {
                assert_eq!(query.sql, "SELECT 1");
                assert_eq!(query.format, Format::Table);
                assert!(query.output.is_none());
                &query.connection
            }
            Subcommand::Shell(shell) => shell,
            Subcommand::Run(_)
            | Subcommand::Import(_)
            | Subcommand::CheckStore(_)
            | Subcommand::Prove(_)
            | Subcommand::Verify(_)
            | Subcommand::Status(_) => panic!("SQL command"),
        };
        assert!(local(connection));
        let _ = Cli::try_from_iter(
            ["shukuzo", command, "--chain", "chain.json", "--base-path", "local"]
                .into_iter()
                .chain(sql.iter().copied()),
        )
        .unwrap();
        let remote = Cli::try_from_iter(
            ["shukuzo", command, "--connect", "http://127.0.0.1:8815"]
                .into_iter()
                .chain(sql.iter().copied()),
        )
        .unwrap();
        assert!(match remote.command {
            Subcommand::Query(query) => query.connection.connect.is_some(),
            Subcommand::Shell(shell) => shell.connect.is_some(),
            Subcommand::Run(_)
            | Subcommand::Import(_)
            | Subcommand::CheckStore(_)
            | Subcommand::Prove(_)
            | Subcommand::Verify(_)
            | Subcommand::Status(_) => false,
        });
        for options in [
            vec![],
            vec!["--base-path", "local"],
            vec!["--connect", "http://127.0.0.1:8815", "--chain", "chain.json"],
            vec!["--connect", "http://127.0.0.1:8815", "--base-path", "local"],
            vec!["--connect", "not a URI"],
        ] {
            let refused = Cli::try_from_iter(
                ["shukuzo", command].into_iter().chain(options.clone()).chain(sql.iter().copied()),
            );
            assert_matches!(refused, Err(_), "{command} {options:?}");
        }
    }
    for format in ["table", "json", "csv", "parquet"] {
        let args = ["shukuzo", "query", "--chain", "chain.json", "--format", format, "SELECT 1"];
        assert_eq!(Cli::try_from_iter(args).is_ok(), format != "parquet");
        let _ = Cli::try_from_iter(args.into_iter().chain(["--output", "result"])).unwrap();
    }
    for args in [
        vec!["query", "--chain", "chain.json"],
        vec!["query", "--chain", "chain.json", "SELECT", "1"],
        vec!["shell", "--chain", "chain.json", "--format", "json"],
        vec!["--chain", "chain.json", "query", "--connect", "http://localhost:8815", "SELECT 1"],
    ] {
        let _ = Cli::try_from_iter(core::iter::once("shukuzo").chain(args)).unwrap_err();
    }
    let args = ["shukuzo", "import", "--chain", "chain.json", "--source", "archive"];
    let Subcommand::Import(import) = Cli::try_from_iter(args).unwrap().command else {
        panic!("import command")
    };
    assert_eq!(import.shared_params.chain.as_deref(), Some("chain.json"));
    assert_eq!(import.source, std::path::PathBuf::from("archive"));
    assert_eq!(import.store_params.pruning_params.state_pruning, None);
    // reason: `--source` names one SDK archive.
    let _ = Cli::try_from_iter(args.iter().copied().chain(["--source", "other"])).unwrap_err();
    for missing in ["--chain", "--source"] {
        let index = args.iter().position(|arg| *arg == missing).unwrap();
        let mut incomplete = args.to_vec();
        let _ = incomplete.drain(index..index + 2);
        let _ = Cli::try_from_iter(incomplete).unwrap_err();
    }
    // reason: the service command serves an imported store and holds no archive.
    let _ = Cli::try_from_iter(["shukuzo", "--chain", "chain.json"]).unwrap();
    let _ = Cli::try_from_iter([
        "shukuzo",
        "prove",
        "--chain",
        "chain.json",
        "--output",
        "proof.scale",
    ])
    .unwrap_err();
    let point = [
        "shukuzo",
        "prove",
        "--chain",
        "chain.json",
        "--at",
        "0",
        "--key",
        "0x",
        "--output",
        "proof.scale",
    ];
    let Subcommand::Prove(prove) = Cli::try_from_iter(point).unwrap().command else {
        panic!("proof");
    };
    assert!(
        matches!(&prove.scope(), cli::proof::Scope::Point { at: BlockId::Number(0), keys, trie: None } if keys == &[StorageKey(Vec::new())])
    );
    let hash = format!("0x{}", "ab".repeat(32));
    let mut by_hash = point.to_vec();
    by_hash[5] = &hash;
    let Subcommand::Prove(prove) = Cli::try_from_iter(by_hash).unwrap().command else {
        panic!("proof");
    };
    assert!(
        matches!(&prove.scope(), cli::proof::Scope::Point { at: BlockId::Hash(hash), keys: _, trie: _ } if *hash == [0xAB; 32].into())
    );
    for malformed in ["0xab", "ab", "+1"] {
        let mut refused = point.to_vec();
        refused[5] = malformed;
        let error = Cli::try_from_iter(refused).unwrap_err();
        assert!(
            error.to_string().contains("expected a block number or 0x-prefixed 32-byte hash"),
            "{malformed}: {error}"
        );
    }
    for missing in [2, 4, 6, 8] {
        let mut incomplete = point.to_vec();
        let _ = incomplete.drain(missing..missing + 2);
        let _ = Cli::try_from_iter(incomplete).unwrap_err();
    }
    for extra in [vec!["--from", "1"], vec!["--to", "2"], vec!["--entry", "System.Account"]] {
        let _ = Cli::try_from_iter(point.into_iter().chain(extra)).unwrap_err();
    }
    let interval = [
        "shukuzo",
        "prove",
        "--chain",
        "chain.json",
        "--from",
        "1",
        "--to",
        "2",
        "--entry",
        "System.Account",
        "--output",
        "proof.scale",
    ];
    let Subcommand::Prove(prove) = Cli::try_from_iter(interval).unwrap().command else {
        panic!("proof");
    };
    assert!(
        matches!(&prove.scope(), cli::proof::Scope::Interval { from: 1, to: 2, entries } if entries.len() == 1)
    );
    for missing in [2, 4, 6, 8, 10] {
        let mut incomplete = interval.to_vec();
        let _ = incomplete.drain(missing..missing + 2);
        let _ = Cli::try_from_iter(incomplete).unwrap_err();
    }
    for extra in [vec!["--at", "1"], vec!["--key", "0x00"], vec!["--trie", "0x00"]] {
        let _ = Cli::try_from_iter(interval.into_iter().chain(extra)).unwrap_err();
    }
    for (flag, value) in [("--key", "00"), ("--trie", "0x0"), ("--at", "4294967296")] {
        let mut args = point.to_vec();
        if let Some(index) = args.iter().position(|arg| *arg == flag) {
            args[index + 1] = value;
        } else {
            args.extend([flag, value]);
        }
        let _ = Cli::try_from_iter(args).unwrap_err();
    }
    let verify = ["shukuzo", "verify", "--chain", "chain.json", "proof.scale"];
    assert!(matches!(Cli::try_from_iter(verify).unwrap().command, Subcommand::Verify(_)));
    for args in [
        vec!["verify", "proof.scale"],
        vec!["verify", "--chain", "chain.json"],
        vec!["verify", "--chain", "chain.json", "proof.scale", "extra"],
    ] {
        let _ = Cli::try_from_iter(core::iter::once("shukuzo").chain(args)).unwrap_err();
    }
}

/// `--log-format json` is the one flag the logger adds to sc-cli's, and every command takes it.
#[test]
fn log_format_is_global() {
    use shukuzo_node::cli::logging::LogFormat;
    for args in [
        vec!["shukuzo", "--chain", "chain.json", "--log-format", "json"],
        vec!["shukuzo", "query", "--chain", "chain.json", "--log-format", "json", "SELECT 1"],
        vec!["shukuzo", "status", "--log-format", "json"],
    ] {
        assert_eq!(
            Cli::try_from_iter(&args).unwrap().log_format,
            Some(LogFormat::Json),
            "{args:?}"
        );
    }
    assert_eq!(Cli::try_from_iter(["shukuzo", "--chain", "chain.json"]).unwrap().log_format, None);
    for format in ["logfmt", "terminal", "text"] {
        let _ = Cli::try_from_iter(["shukuzo", "--chain", "chain.json", "--log-format", format])
            .unwrap_err();
    }
    let matches =
        Cli::setup_command(Cli::command()).try_get_matches_from(["shukuzo", "status"]).unwrap();
    assert_eq!(
        matches.subcommand_matches("status").unwrap().get_one::<url::Url>("uri").unwrap().as_str(),
        "http://127.0.0.1:9944/"
    );
    assert!(matches!(cli::parse(&matches).unwrap().0.command, Subcommand::Status(_)));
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
    let Subcommand::Query(query) = Cli::try_from_iter([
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
        let Subcommand::Query(query) = Cli::try_from_iter([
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

/// The arguments' identifiers of `command`, without clap's help and version flags.
fn ids(command: &clap::Command) -> BTreeSet<String> {
    command
        .get_arguments()
        .map(|arg| arg.get_id().to_string())
        .filter(|id| id != "help" && id != "version")
        .collect()
}

/// How `arg` is spelled and parsed: everything but its help text, its default and the values it
/// lists.
fn spelling(arg: &clap::Arg) -> String {
    format!(
        "{:?} {:?} {:?} {:?} {:?} {:?}",
        arg.get_long(),
        arg.get_short(),
        arg.get_all_aliases(),
        arg.get_action(),
        arg.get_num_args(),
        arg.get_value_delimiter(),
    )
}

/// The values `arg` lists.
fn listed(arg: &clap::Arg) -> Vec<String> {
    arg.get_possible_values().iter().map(|value| value.get_name().to_owned()).collect()
}

/// SDK argument spellings and current native configuration agree with the compatibility
/// catalogue, including its documented default differences.
/// Unlimited finalized retention uses all; former spellings are refused with a remedy.
#[tokio::test]
async fn service_flags_match_subtensor() {
    const CATALOGUE_ONLY: [&str; 30] = [
        "blocks_per_file",
        "history_executions",
        "flight_port",
        "flight_external",
        "log_format",
        "pruning",
        "keep_blocks",
        "no_private_ipv4",
        "allow_private_ipv4",
        "rpc_no_batch_requests",
        "base_path_short",
        "log_short",
        "help_short",
        "version_short",
        "db",
        "sealing",
        "initial_consensus",
        "max_past_logs",
        "fee_history_limit",
        "enable_dev_signer",
        "execute_gas_limit_multiplier",
        "eth_log_block_cache",
        "eth_statuses_cache",
        "frontier_backend_type",
        "frontier_sql_backend_pool_size",
        "frontier_sql_backend_num_ops_timeout",
        "frontier_sql_backend_thread_count",
        "frontier_sql_backend_cache_size",
        "history_backfill",
        "enable_warp_sync_checkpoint_rpc",
    ];
    let shukuzo = Cli::setup_command(Cli::command());
    let subtensor = RunCmd::command();
    let taken = ids(&subtensor);
    let mut served = taken.clone();
    served.extend(CATALOGUE_ONLY.map(str::to_owned));
    assert_eq!(ids(&shukuzo), served);
    assert!(shukuzo.get_arguments().find(|arg| arg.get_id() == "pruning").unwrap().is_hide_set());
    for id in &taken {
        let ours = shukuzo.get_arguments().find(|arg| arg.get_id() == id).unwrap();
        assert_eq!(ours.is_hide_set(), cli::compat::refused("", id.as_str()), "--{id}");
        if ours.is_hide_set() {
            continue;
        }
        let theirs = subtensor.get_arguments().find(|arg| arg.get_id() == id).unwrap();
        assert_eq!(
            spelling(ours),
            spelling(&theirs.clone().short(None).alias(None).short_alias(None)),
            "--{id}"
        );
        let values = listed(theirs);
        let mut default = theirs.get_default_values().to_vec();
        match id.as_str() {
            "sync" => {
                default = vec!["warp".into()];
            }
            "max_blocks_per_request" => {
                default = vec![cli::MAX_BLOCKS_PER_REQUEST.to_string().into()];
            }
            "rpc_max_connections" => {
                default = vec![cli::RPC_MAX_CONNECTIONS.to_string().into()];
            }
            "rpc_max_subscriptions_per_connection" => {
                default = vec![cli::RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION.to_string().into()];
            }
            _ => {}
        }
        assert_eq!(listed(ours), values, "--{id}");
        assert_eq!(ours.get_default_values(), default, "--{id}");
        // reason: Subtensor's `load_spec` names built-in chains, so `--chain` defaults there; the
        // chain input is always a file here, which is required.
        assert_eq!(ours.is_required_set(), id == "chain" || theirs.is_required_set(), "--{id}");
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    std::fs::write(&chain, generated::document(&[(generated::genesis().hash(), 0)])).unwrap();
    let base = directory.path().join("base");
    let common =
        ["shukuzo", "--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()];
    let bootnode =
        "/ip4/127.0.0.1/tcp/30333/p2p/12D3KooWAYFyah3XzHwyJosxQJgvAMyZ75wApVZnH3bVGUFPwaRs";
    for args in [
        &[][..],
        &[
            "--rpc-max-connections",
            "5",
            "--rpc-max-subscriptions-per-connection",
            "7",
            "--rpc-max-request-size",
            "1",
        ],
        &[
            "--sync",
            "warp",
            "--port",
            "0",
            "--rpc-port",
            "0",
            "--rpc-methods",
            "safe",
            "--rpc-cors",
            "all",
            "--rpc-external",
            "--in-peers",
            "3",
            "--out-peers",
            "4",
            "--reserved-only",
            "--bootnodes",
            bootnode,
            "--pool-limit",
            "10",
            "--prometheus-port",
            "9999",
            "--prometheus-external",
        ],
        &["--experimental-rpc-endpoint", "listen-addr=127.0.0.1:9944,max-connections=33"],
        &["--state-pruning", "16"],
        &["--state-pruning", "all"],
        &["--name", "shukuzo-node"],
        &["--max-blocks-per-request", "64"],
    ] {
        let args = common.iter().chain(args).copied().collect::<Vec<_>>();
        let matches = shukuzo.clone().try_get_matches_from(&args).unwrap();
        let (cli, _) = cli::parse(&matches).unwrap();
        let ours = cli::configuration(&cli, Handle::current()).unwrap();
        let mut sdk_args = args.clone();
        // reason: all retains finalized history, which the SDK calls archive-canonical.
        if let Some(at) = sdk_args.iter().position(|arg| *arg == "--state-pruning")
            && sdk_args[at + 1] == "all"
        {
            sdk_args[at + 1] = "archive-canonical";
        }
        let matches = subtensor.clone().try_get_matches_from(&sdk_args).unwrap();
        let run = RunCmd::from_arg_matches(&matches).unwrap();
        let mut theirs = run.create_configuration(&cli, Handle::current()).unwrap();
        // reason: an `--experimental-rpc-endpoint` states its own limits.
        let stated =
            matches.value_source("experimental_rpc_endpoint") == Some(ValueSource::CommandLine);
        let absent = |id| matches.value_source(id) != Some(ValueSource::CommandLine);
        // reason: the node never runs mDNS discovery, which sc-cli turns on unless `--no-mdns`
        // is given.
        theirs.network.transport = match theirs.network.transport {
            sc_service::config::TransportConfig::Normal { allow_private_ip, enable_mdns: _ } => {
                sc_service::config::TransportConfig::Normal { enable_mdns: false, allow_private_ip }
            }
            memory => memory,
        };
        if absent("rpc_max_connections") {
            theirs.rpc.max_connections = 10_000;
        }
        if absent("rpc_max_subscriptions_per_connection") {
            theirs.rpc.max_subs_per_conn = 10_000;
        }
        for endpoint in theirs.rpc.addr.iter_mut().flatten().filter(|_| !stated) {
            if absent("rpc_max_connections") {
                endpoint.max_connections = 10_000;
            }
            if absent("rpc_max_subscriptions_per_connection") {
                endpoint.max_subscriptions_per_connection = 10_000;
            }
            // reason: a `--rpc-port` in use is refused before the store opens, not retried on
            // a random port.
            endpoint.retry_random_port = false;
        }
        // reason: absent the flag, the node warp-syncs, so it starts executing from genesis only
        // where the command line asks for full sync.
        if matches.value_source("sync") == Some(ValueSource::DefaultValue) {
            theirs.network.sync_mode = sc_service::config::SyncMode::Warp;
        }
        // reason: absent the flag, the head's sync and backfill ask for the SDK block request
        // handler's whole response rather than sc-cli's default.
        if matches.value_source("max_blocks_per_request") == Some(ValueSource::DefaultValue) {
            theirs.network.max_blocks_per_request = cli::MAX_BLOCKS_PER_REQUEST;
        }
        if args.contains(&"--name") {
            assert_eq!(ours.network.node_name, "shukuzo-node");
        }
        // reason: the banner states the store as the node's database, where the SDK's would be.
        assert_eq!(ours.database.path(), Some(service::store_directory(&ours.data_path).as_path()));
        theirs.database = ours.database.clone();
        theirs.network.node_name = ours.network.node_name.clone();
        theirs.keystore = KeystoreConfig::InMemory;
        theirs.trie_cache_maximum_size = ours.trie_cache_maximum_size;
        theirs.warm_up_trie_cache = None;
        // reason: the executor runs the SDK's 64 calls of one runtime at once, across all runtimes,
        // and the one history execution the service runs absent `--history-executions` adds a call
        // and a compiled runtime of its own.
        theirs.executor.max_runtime_instances = shukuzo_node::execution::instances(1).unwrap();
        theirs.executor.runtime_cache_size =
            shukuzo_node::execution::runtimes(1, theirs.executor.runtime_cache_size).unwrap();
        assert_eq!(format!("{ours:?}"), format!("{theirs:?}"), "{args:?}");
    }
    for refused in [
        &["--ipfs-server"][..],
        &["--dev"],
        &["--detailed-log-output"],
        &["--enable-log-reloading"],
        &["--allow-private-ip"],
        &["--no-private-ip"],
        &["--kademlia-disjoint-query-paths"],
        &["--kademlia-replication-factor", "20"],
        &["--max-runtime-instances", "2"],
        &["--runtime-cache-size", "3"],
        &["--blocks-pruning", "archive"],
        &["--pruning", "256"],
        &["--keep-blocks", "16"],
        &["--network-backend", "litep2p"],
        &["--network-backend", "libp2p"],
        &["--node-key", "0000000000000000000000000000000000000000000000000000000000000001"],
        &["--node-key-type", "ed25519"],
        &["--unsafe-force-node-key-generation"],
        &["--unsafe-rpc-external"],
        &["--pool-type", "single-state"],
        &["--disable-log-color"],
        &["--tracing-targets", "sync"],
        &["--tracing-receiver", "log"],
        &["--no-mdns"],
        &["--discover-local"],
        &["--wasmtime-instantiation-strategy", "recreate-instance-copy-on-write"],
    ] {
        let args = common.iter().chain(refused);
        let _ = subtensor.clone().try_get_matches_from(args.clone()).unwrap();
        assert_eq!(
            Cli::try_from_iter(args).unwrap_err().kind(),
            clap::error::ErrorKind::ValueValidation
        );
    }
    for refused in [&["--sync", "fast"][..], &["--sync", "fast-unsafe"]] {
        let args = common.iter().chain(refused);
        let _ = subtensor.clone().try_get_matches_from(args.clone()).unwrap();
        assert_eq!(
            Cli::try_from_iter(args).unwrap_err().kind(),
            clap::error::ErrorKind::ValueValidation
        );
    }
}

#[test]
fn file_range_option_is_optional_positive_and_only_where_a_store_is_created() {
    let parse = |args: &[&str]| {
        let matches = Cli::setup_command(Cli::command()).try_get_matches_from(args)?;
        cli::parse(&matches).map(|(cli, _)| cli)
    };
    let requested = |cli: Cli| match cli.command {
        Subcommand::Run(run) => run.store_params.blocks_per_file,
        Subcommand::Import(import) => import.store_params.blocks_per_file,
        other @ (Subcommand::Query(_)
        | Subcommand::Shell(_)
        | Subcommand::Prove(_)
        | Subcommand::Verify(_)
        | Subcommand::Status(_)
        | Subcommand::CheckStore(_)) => panic!("{other:?} takes no file range length"),
    };
    assert_eq!(requested(parse(&["shukuzo", "--chain", "chain.json"]).unwrap()), None);
    for number in ["1", "16", "64", "4096"] {
        for args in [
            vec!["shukuzo", "--chain", "chain.json", "--blocks-per-file", number],
            vec![
                "shukuzo",
                "import",
                "--chain",
                "chain.json",
                "--source",
                "archive",
                "--blocks-per-file",
                number,
            ],
        ] {
            assert_eq!(requested(parse(&args).unwrap()).unwrap().to_string(), number);
        }
    }
    for number in ["0", "-1", "4294967296"] {
        let argument = format!("--blocks-per-file={number}");
        let error = parse(&["shukuzo", "--chain", "chain.json", &argument]).unwrap_err();
        assert!(error.to_string().contains("--blocks-per-file"), "{error}");
    }
    // reason: these commands open an existing store, which reads its own recorded length, or no
    // store at all.
    for subcommand in ["query", "shell", "prove", "verify", "status", "check-store"] {
        let mut args = vec!["shukuzo", subcommand];
        if subcommand != "status" {
            args.extend(["--chain", "chain.json"]);
        }
        args.extend(["--blocks-per-file", "64"]);
        let error = parse(&args).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument, "{subcommand}: {error}");
        assert!(
            error.to_string().contains("unexpected argument '--blocks-per-file' found"),
            "{subcommand}: {error}"
        );
    }
}

/// The pruning the service command and `import` request from `flags` for a store that is `new`,
/// or exists.
fn parsed(flags: &[&str], new: Existence) -> [Result<Request, clap::Error>; 2] {
    [None, Some("import")].map(|name| {
        let mut args = vec!["shukuzo"];
        args.extend(name);
        args.extend(["--chain", "chain.json"]);
        if name.is_some() {
            args.extend(["--source", "archive"]);
        }
        args.extend(flags);
        let cli = Cli::try_from_iter(&args)?;
        Ok(match (&cli.command, name) {
            (Subcommand::Run(run), None) => pruning::parse(&run.store_params, new),
            (Subcommand::Import(import), Some(_)) => pruning::parse(&import.store_params, new),
            _ => panic!("service or import command"),
        })
    })
}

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
            for parsed in parsed(&flags, new) {
                assert_eq!(parsed.unwrap(), Request::from(&policy), "{displayed}");
            }
        }
    }
}

/// `--state-pruning N|all` states the store's count of states and `--blocks-pruning N|all` its
/// count of bodies: omitting either keeps the stored count of an existing store, and in a new one
/// the SDK's window of states and every body. Other spellings are refused with a remedy.
#[test]
fn pruning_is_parsed_once() {
    use sc_service::{BlocksPruning, PruningMode};

    let window = NonZeroU32::new(256);
    let every = BlocksPruning::KeepFinalized;
    for (flags, states, blocks, sdk) in [
        (&["--state-pruning", "256"][..], window, None, (PruningMode::blocks_pruning(256), every)),
        (&["--state-pruning", "all"][..], None, None, (PruningMode::ArchiveCanonical, every)),
        (
            &["--state-pruning", "256", "--blocks-pruning", "256"][..],
            window,
            window,
            (PruningMode::blocks_pruning(256), BlocksPruning::Some(256)),
        ),
        (
            &["--state-pruning", "all", "--blocks-pruning", "4"][..],
            None,
            NonZeroU32::new(4),
            (PruningMode::ArchiveCanonical, BlocksPruning::Some(4)),
        ),
        (
            &["--state-pruning", "4", "--blocks-pruning", "all"][..],
            NonZeroU32::new(4),
            None,
            (PruningMode::blocks_pruning(4), every),
        ),
    ] {
        for parsed in parsed(flags, Existence::New) {
            let parsed = parsed.unwrap().over(&Pruning::default());
            assert_eq!(parsed, Pruning { states, blocks }, "{flags:?}");
            assert_eq!(pruning::sdk(&parsed), sdk, "{flags:?}");
        }
    }
    let default = pruning::sdk_window();
    for parsed in parsed(&[], Existence::New) {
        let parsed = parsed.unwrap();
        assert_eq!(parsed, Request { states: Count::Last(default), blocks: Count::All });
        assert_eq!(
            pruning::sdk(&parsed.over(&Pruning::default())),
            (PruningMode::default(), BlocksPruning::KeepFinalized)
        );
    }
    for parsed in parsed(&[], Existence::Existing) {
        assert_eq!(parsed.unwrap(), Request::default());
    }
    // reason: a flag left out of the command line leaves an existing store's count as it is.
    for (flags, request) in [
        (
            &["--state-pruning", "64"][..],
            Request { states: Count::stated(NonZeroU32::new(64)), blocks: Count::Stored },
        ),
        (&["--state-pruning", "all"][..], Request { states: Count::All, blocks: Count::Stored }),
        (
            &["--blocks-pruning", "64"][..],
            Request { states: Count::Stored, blocks: Count::stated(NonZeroU32::new(64)) },
        ),
        (&["--blocks-pruning", "all"][..], Request { states: Count::Stored, blocks: Count::All }),
    ] {
        for parsed in parsed(flags, Existence::Existing) {
            assert_eq!(parsed.unwrap(), request, "{flags:?}");
        }
    }
    for flags in [
        &["--state-pruning", "-1"][..],
        &["--blocks-pruning", "-1"],
        &["--blocks-pruning", "0"],
        &["--keep-blocks", "256"],
        &["--state-pruning", "256", "--keep-blocks", "256"],
        &["--storage-items", "1"],
        &["--retain", "1"],
        &["--window", "1"],
        &["--light"],
        &["--archive"],
        &["--keep-items", "Physical.First"],
    ] {
        let args = ["shukuzo", "--chain", "chain.json"].into_iter().chain(flags.iter().copied());
        assert!(Cli::try_from_iter(args).is_err(), "{flags:?}");
    }
    for (flags, remedy) in [
        (&["--state-pruning", "archive"][..], "keep every state with --state-pruning all"),
        (
            &["--state-pruning", "archive-canonical"][..],
            "keep every state with --state-pruning all",
        ),
        (&["--blocks-pruning", "archive"][..], "keep every body with --blocks-pruning all"),
        (
            &["--blocks-pruning", "archive-canonical"][..],
            "keep every body with --blocks-pruning all",
        ),
        (
            &["--pruning", "256"][..],
            "Use --state-pruning to set the kept window, or --state-pruning all to keep every finalized block.",
        ),
        (
            &["--pruning", "all"][..],
            "Use --state-pruning to set the kept window, or --state-pruning all to keep every finalized block.",
        ),
    ] {
        for new in [Existence::Existing, Existence::New] {
            for parsed in parsed(flags, new) {
                let refused = parsed.unwrap_err().to_string();
                assert!(refused.contains(remedy), "{flags:?}: {refused}");
            }
        }
    }
    for value in ["0", "1.5", "4294967296"] {
        let refused =
            Cli::try_from_iter(["shukuzo", "--chain", "chain.json", "--state-pruning", value])
                .unwrap_err();
        assert_eq!(refused.kind(), clap::error::ErrorKind::ValueValidation, "{value}");
        let message = refused.to_string();
        if value == "0" {
            assert!(message.contains("Use --state-pruning all to keep every finalized block, or a positive number for the window the store keeps."), "{message}");
            assert_eq!(message.lines().count(), 1, "{message}");
        } else {
            assert!(message.contains("invalid value"), "{message}");
        }
    }
    for removed in ["--keep-blocks", "--pruning"] {
        let refused =
            Cli::try_from_iter(["shukuzo", "--chain", "chain.json", removed, "256"]).unwrap_err();
        assert_eq!(refused.kind(), clap::error::ErrorKind::ValueValidation, "{removed}");
    }
}
