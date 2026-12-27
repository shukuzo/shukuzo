use core::num::NonZeroU32;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::ffi::OsString;
use std::sync::Arc;

use sc_network::config::SyncMode;
use sc_service::ChainSpec;
use sc_service::config::{IpNetwork, KeystoreConfig, RpcMethods};
use scale_info::Path;
use shukuzo_core::merkle::Entry;
use sp_core::crypto::ExposeSecret as _;

use crate::cli;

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

#[tokio::test]
async fn status_states_complete_and_incomplete_history() {
    for (gap, expected) in [
        (None, "History   states #0 to #4, complete"),
        (Some(3), "History   states #0 to #4, gap from #3"),
    ] {
        status_with_history(gap, expected).await;
    }
}

async fn status_with_history(gap: Option<u32>, expected: &str) {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut rpc = jsonrpsee::RpcModule::new(Arc::clone(&calls));
    let _ = rpc
        .register_method("shukuzo_status", move |params, calls, _| {
            let _ = params.parse::<[(); 0]>().unwrap();
            let _ = calls.fetch_add(1, Ordering::Relaxed);
            let mut reply = status_result();
            reply["history"]["gap"] = serde_json::json!(gap);
            reply
        })
        .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default().build("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", server.local_addr().unwrap());
    let server = server.start(rpc);
    let status = status_of(&uri);
    let output = shukuzo_test_utils::wait::completed("the status command returns", status.run())
        .await
        .unwrap();
    server.stop().unwrap();
    shukuzo_test_utils::wait::completed("the status RPC server stops", server.stopped()).await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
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
        "phase": "waiting",
        "warp": null,
        "waiting": null,
        "drained": 3,
        "applied": 2,
        "history": { "from": 0, "to": 4, "gap": null }
    })
}

#[tokio::test]
async fn status_rejects_malformed_http_and_rpc_error_replies() {
    for (http_status, body, expected) in [
        (
            http::StatusCode::OK,
            serde_json::json!({ "id": 1, "result": status_result() }).to_string(),
            "expected JSON-RPC 2.0",
        ),
        (
            http::StatusCode::OK,
            serde_json::json!({ "jsonrpc": "2.0", "id": 2, "result": status_result() }).to_string(),
            "expected JSON-RPC 2.0 and the request ID",
        ),
        (http::StatusCode::SERVICE_UNAVAILABLE, String::from("overloaded"), "HTTP 503"),
        (
            http::StatusCode::OK,
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "error": { "code": -32603, "message": "node busy" }
            })
            .to_string(),
            "node busy",
        ),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let responder = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let service = hyper::service::service_fn(move |_| {
                let body = http_body_util::Full::new(bytes::Bytes::from(body.clone()));
                let response = hyper::Response::builder().status(http_status).body(body).unwrap();
                async move { Ok::<_, core::convert::Infallible>(response) }
            });
            hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                .await
                .unwrap();
        });
        let error = status_of(&uri).run().await.unwrap_err();
        shukuzo_test_utils::wait::completed("the status responder finishes", responder)
            .await
            .unwrap();
        let report = shukuzo_core::error::report(&error);
        assert!(report.contains(expected), "{expected} not in {report}");
    }
}

/// Every option a guide names in running text is one a command reads, with any value given.
#[test]
fn documented_options_are_read() {
    let read = |given: &[&str]| {
        usages()
            .into_iter()
            .map(|(command, _)| command)
            .chain(["key insert", "key generate-node-key"])
            .any(|command| {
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
        (
            "website/src/content/docs/cli.md",
            include_str!("../../../../website/src/content/docs/cli.md"),
        ),
        (
            "website/src/content/docs/data.md",
            include_str!("../../../../website/src/content/docs/data.md"),
        ),
        (
            "website/src/content/docs/from-node-subtensor.md",
            include_str!("../../../../website/src/content/docs/from-node-subtensor.md"),
        ),
        (
            "website/src/content/docs/glossary.md",
            include_str!("../../../../website/src/content/docs/glossary.md"),
        ),
        (
            "website/src/content/docs/json-rpc.md",
            include_str!("../../../../website/src/content/docs/json-rpc.md"),
        ),
        (
            "website/src/content/docs/keeping.md",
            include_str!("../../../../website/src/content/docs/keeping.md"),
        ),
        (
            "website/src/content/docs/log-events.md",
            include_str!("../../../../website/src/content/docs/log-events.md"),
        ),
        (
            "website/src/content/docs/metrics.md",
            include_str!("../../../../website/src/content/docs/metrics.md"),
        ),
        (
            "website/src/content/docs/monitoring.md",
            include_str!("../../../../website/src/content/docs/monitoring.md"),
        ),
        (
            "website/src/content/docs/numbers.md",
            include_str!("../../../../website/src/content/docs/numbers.md"),
        ),
        (
            "website/src/content/docs/ports.md",
            include_str!("../../../../website/src/content/docs/ports.md"),
        ),
        (
            "website/src/content/docs/proofs.md",
            include_str!("../../../../website/src/content/docs/proofs.md"),
        ),
        (
            "website/src/content/docs/quick-start.md",
            include_str!("../../../../website/src/content/docs/quick-start.md"),
        ),
        (
            "website/src/content/docs/sql.md",
            include_str!("../../../../website/src/content/docs/sql.md"),
        ),
        (
            "website/src/content/docs/troubleshooting.md",
            include_str!("../../../../website/src/content/docs/troubleshooting.md"),
        ),
        (
            "website/src/content/docs/upgrading.md",
            include_str!("../../../../website/src/content/docs/upgrading.md"),
        ),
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
fn cli_entry_names_frame_storage_prefix() {
    let prefix =
        [sp_crypto_hashing::twox_128(b"Physical"), sp_crypto_hashing::twox_128(b"Item")].concat();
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
    let document = include_str!("../../../../website/src/content/docs/monitoring.md");
    let example = document.lines().find(|text| text.starts_with("shukuzo status")).unwrap();
    let cli::Command::Status(_) = parsed(&example.split_whitespace().collect::<Vec<_>>()).command
    else {
        panic!("{example}")
    };
}

#[test]
fn operating_running_store_remedy_parses() {
    let document = include_str!("../../../../website/src/content/docs/sql.md");
    assert!(document.contains("(/docs/data#back-up-a-store)"));
    let example = document.lines().find(|text| text.trim() == "shukuzo query").unwrap();
    let cli::Command::Query(query) =
        parsed(&example.split_whitespace().collect::<Vec<_>>()).command
    else {
        panic!("{example}")
    };
    assert_eq!(query.uri.as_str(), "http://127.0.0.1:8815/", "{example}");
}

/// The loaded spec answers every field the service reads as the SDK's spec over Finney's raw spec,
/// and builds no genesis storage itself.
#[test]
fn loaded_spec_answers_as_the_sdk_spec() {
    let document = zstd::decode_all(cli::FINNEY).unwrap();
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
        assert_eq!(refusal, "the store builds genesis storage");
        assert_eq!(spec.as_json(true), Err(String::from("the client spec excludes genesis")));
    }
    let added = sdk.boot_nodes()[0].clone();
    loaded.add_boot_node(added.clone());
    assert_eq!(loaded.boot_nodes(), [added.clone(), added]);
}

/// The built-in specs are the files their provenance records, byte for byte.
#[test]
fn the_built_in_specs_are_the_recorded_files() {
    for (spec, provenance, id) in [
        (
            cli::FINNEY,
            include_str!("../../../../vectors/chain/finney/provenance.json"),
            "bittensor",
        ),
        (
            cli::TEST_FINNEY,
            include_str!("../../../../vectors/chain/test-finney/provenance.json"),
            "bittensor-testnet",
        ),
    ] {
        let provenance: serde_json::Value = serde_json::from_str(provenance).unwrap();
        let document = zstd::decode_all(spec).unwrap();
        assert_eq!(provenance["bytes"], document.len());
        assert_eq!(provenance["blake2_256"], hex::encode(sp_crypto_hashing::blake2_256(&document)));
        assert_eq!(cli::chain_spec(&document).unwrap().id(), id);
    }
}

/// A bare `--chain test_finney` follows the public test network as it does Finney, although its
/// spec calls it a development chain.
#[tokio::test]
async fn the_test_network_is_followed_as_a_live_chain() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().to_str().unwrap();
    let line = ["shukuzo", "-d", base, "--chain", "test_finney"];
    let cli::Command::Run(run) = parsed(&line).command else { panic!("the service command") };
    let document = run.chain.document(None).unwrap().client().unwrap();
    let spec = cli::chain_spec(&document).unwrap();
    assert_eq!(spec.chain_type(), sc_service::ChainType::Development);
    let config = cli::configuration(&run, spec, tokio::runtime::Handle::current()).unwrap();
    assert_eq!(config.network.sync_mode, SyncMode::Warp);
    assert!(!config.network.allow_non_globals_in_dht);
    assert_eq!(config.network.boot_nodes.len(), 1);
}

/// The built-in test network matches Finney's finality layout: genesis starts at set 0 so
/// `--state-pruning archive-canonical` receives history from block 0, warp starts at block
/// 5,534,451's parent, and a store created with Subtensor's uncheckpointed raw spec opens cleanly.
#[test]
fn the_test_network_matches_finney_sync_and_reopens_subtensor_stores() {
    let bytes = zstd::decode_all(cli::TEST_FINNEY).unwrap();
    let executor = shukuzo_test_support::runtime::executor();
    let (request, _) =
        shukuzo_store::chain::Request::try_new(&bytes, &executor, None, None).unwrap();
    assert_eq!(request.first_hard_fork(), (request.genesis_hash(), 0));
    assert_eq!(request.extension().hard_forks().len(), 2);
    let (begin, checkpoint) = request.warp_start();
    let checkpoint = checkpoint.unwrap();
    assert_eq!(
        format!("{begin:#x}"),
        "0x9441f8bc2f3b8cd14f82903c9053642fe95a20f197ccea2b40973254e3209191"
    );
    assert_eq!(
        (checkpoint.set_id, checkpoint.block.1, checkpoint.authorities.len()),
        (3, 5_534_451, 6)
    );
    assert_eq!(
        format!("{:#x}", checkpoint.block.0),
        "0x4d643da5fd7cd2b9ceb795091643e7223819e2a01f942ac049c5b928f7e30dc4"
    );

    let open = |dir: &std::path::Path, chain, states| {
        shukuzo_store::testing::open(
            dir,
            chain,
            Some(shukuzo_store::pruning::Pruning { states, blocks: None }),
            shukuzo_store::sync::testing::observed,
        )
    };
    let archive_dir = shukuzo_test_utils::directory::scratch();
    let archive = open(archive_dir.path(), request.clone(), None);
    assert_eq!(
        crate::history::start(SyncMode::Full, &archive, archive_dir.path()).unwrap(),
        crate::history::Start::Full
    );
    assert_eq!(
        crate::history::start(SyncMode::Warp, &archive, archive_dir.path()).unwrap(),
        crate::history::Start::History(crate::history::ReceivedHistory::Archive)
    );
    let pruned_dir = shukuzo_test_utils::directory::scratch();
    let pruned = open(pruned_dir.path(), request.clone(), NonZeroU32::new(256));
    assert_eq!(
        crate::history::start(SyncMode::Warp, &pruned, pruned_dir.path()).unwrap(),
        crate::history::Start::Warp
    );

    // Subtensor's unmodified raw_spec_testfinney.json has id "bittensor" and no checkpoint.
    let mut upstream: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    upstream["id"] = serde_json::json!("bittensor");
    let _ = upstream.as_object_mut().unwrap().remove("grandpaWarpSyncCheckpoint").unwrap();
    let (upstream_request, _) = shukuzo_store::chain::Request::try_new(
        &serde_json::to_vec(&upstream).unwrap(),
        &executor,
        None,
        None,
    )
    .unwrap();
    let store_dir = shukuzo_test_utils::directory::scratch();
    drop(open(store_dir.path(), upstream_request, None));
    let reopened = open(store_dir.path(), request, None);
    assert_eq!(reopened.chain().first_hard_fork(), (reopened.chain().genesis_hash(), 0));
}

#[test]
fn an_absent_spec_names_its_path() {
    let directory = shukuzo_test_utils::directory::scratch();
    let absent = directory.path().join("local");
    let refusal = cli::Chain::File(absent.clone()).document(None).err().unwrap().to_string();
    assert_eq!(refusal, format!("--chain {}: no such file", absent.display()));
}

/// The configuration of a bare command line: what the node derives rather than reads.
///
/// Warp sync is asked for and `service::new_full` takes it only over a store without finalized
/// state, so the sync mode follows the store; the node's name is set from its peer ID at start;
/// the executor uses the SDK's instance limit and the store's runtime bound. The JSON-RPC
/// limits are the node's own, with the rate limiter off. Discovery uses mDNS.
#[tokio::test]
async fn a_bare_command_line_configures_the_derived_values() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().to_str().unwrap();
    let document = zstd::decode_all(cli::FINNEY).unwrap();
    let cli::Command::Run(run) = parsed(&["shukuzo", "-d", base]).command else {
        panic!("the service command")
    };
    let spec = cli::chain_spec(&document).unwrap();
    let config = cli::configuration(&run, spec, tokio::runtime::Handle::current()).unwrap();
    assert_eq!(config.network.sync_mode, SyncMode::Warp);
    assert_eq!(config.rpc.port, 9944);
    assert_eq!(config.prometheus_config.as_ref().unwrap().port.port(), 9615);
    assert!(
        config
            .network
            .listen_addresses
            .iter()
            .all(|address| address.to_string().ends_with("/tcp/30333/ws"))
    );
    assert_eq!(config.network.node_name, "");
    assert_eq!(config.network.max_blocks_per_request, cli::MAX_BLOCKS_PER_REQUEST);
    assert!(matches!(
        config.network.transport,
        sc_network::config::TransportConfig::Normal { enable_mdns: true, .. }
    ));
    assert!(!config.network.allow_non_globals_in_dht);
    assert_eq!(config.executor.max_runtime_instances, 8);
    assert_eq!(config.executor.runtime_cache_size, 2);
    assert_eq!(config.rpc.max_connections, cli::RPC_MAX_CONNECTIONS);
    assert_eq!(config.rpc.max_subs_per_conn, cli::RPC_MAX_SUBSCRIPTIONS_PER_CONNECTION);
    assert_eq!(config.rpc.max_request_size, cli::RPC_MAX_REQUEST_MEGABYTES);
    assert_eq!(config.rpc.message_buffer_capacity, 64);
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

/// `--rpc-external` serves JSON-RPC on every interface for any origin with the safe methods;
/// localhost keeps the SDK's local origins; metrics follow `--prometheus-external` and stop with
/// `--no-prometheus`.
#[tokio::test]
async fn listeners_follow_the_line() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().to_str().unwrap();
    let document = zstd::decode_all(cli::FINNEY).unwrap();
    let configured = |arguments: &[&str]| {
        let line = [&["shukuzo", "-d", base][..], arguments].concat();
        let cli::Command::Run(run) = parsed(&line).command else { panic!("the service command") };
        let spec = cli::chain_spec(&document).unwrap();
        cli::configuration(&run, spec, tokio::runtime::Handle::current()).unwrap()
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
        "--rpc-max-subscriptions-per-connection",
        "42",
        "--rpc-max-connections",
        "250",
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
    ]);
    let expected_cors =
        Some(vec![String::from("http://a.example"), String::from("http://b.example")]);
    let expected_whitelist = vec![
        "10.0.0.0/8".parse::<IpNetwork>().unwrap(),
        "192.168.1.0/24".parse::<IpNetwork>().unwrap(),
    ];
    assert!(matches!(custom.rpc.methods, RpcMethods::Safe));
    assert_eq!(custom.rpc.max_connections, 250);
    assert_eq!(custom.rpc.max_subs_per_conn, 42);
    assert_eq!(custom.rpc.cors, expected_cors);
    assert_eq!(custom.rpc.rate_limit, NonZeroU32::new(12));
    assert_eq!(custom.rpc.rate_limit_whitelisted_ips, expected_whitelist);
    assert!(custom.rpc.rate_limit_trust_proxy_headers);
    for endpoint in custom.rpc.addr.as_ref().unwrap() {
        assert!(matches!(endpoint.rpc_methods, RpcMethods::Safe));
        assert_eq!(endpoint.max_connections, 250);
        assert_eq!(endpoint.max_subscriptions_per_connection, 42);
        assert_eq!(endpoint.cors, expected_cors);
        assert_eq!(endpoint.rate_limit, NonZeroU32::new(12));
        assert_eq!(endpoint.rate_limit_whitelisted_ips, expected_whitelist);
        assert!(endpoint.rate_limit_trust_proxy_headers);
    }
    assert_eq!(custom.network.sync_mode, SyncMode::Full);
    assert!(matches!(
        custom.network.transport,
        sc_network::config::TransportConfig::Normal { enable_mdns: true, .. }
    ));
    assert!(!custom.network.allow_non_globals_in_dht);

    assert_eq!(configured(&["--rpc-cors", "all"]).rpc.cors, None);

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
    ["", "query", "prove", "verify", "status", "check-store", "build-spec", "key", "purge-chain"]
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
            let subcommand = match (command, name) {
                ("key", "bin" | "file" | "default-base-path") => "generate-node-key",
                ("key", _) => "insert",
                _ => "",
            };
            let line = ["shukuzo", command, subcommand, option.as_str()]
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
            "error: --sealing takes a value",
            "Usage: shukuzo [OPTIONS]",
        ),
        (&["shukuzo", "prove"], "error: --output is required", "Usage: shukuzo prove"),
        (
            &["shukuzo", "query", "--format", "xml"],
            "error: invalid value 'xml' for --format",
            "Usage: shukuzo query",
        ),
        (&["shukuzo", "--dev=x"], "error: --dev takes no value", "Usage: shukuzo [OPTIONS]"),
    ] {
        let arguments = line.iter().map(OsString::from).collect::<Vec<_>>();
        let error = cli::options::parse(&arguments).unwrap_err().to_string();
        assert!(error.lines().next().unwrap().starts_with(first), "{error}");
        assert!(error.contains(usage), "{error}");
        assert!(error.ends_with("For more information, try '--help'."), "{error}");
    }
}

#[tokio::test]
async fn development_flags_select_keys_discovery_and_workers() {
    let configure = |flags: &[&str]| {
        crate::tests::configured(&shukuzo_test_support::generated::document(&[]), flags)
    };
    for name in ["Alice", "Bob", "Charlie", "Dave", "Eve", "Ferdie", "One", "Two"] {
        let (run, config) = configure(&["--dev", &format!("--{}", name.to_ascii_lowercase())]);
        assert_eq!(run.chain, cli::Chain::Dev);
        assert_eq!(run.base, cli::Directory::Temporary);
        assert_eq!(config.network.node_name, name);
        assert_eq!(config.dev_key_seed, Some(format!("//{name}")));
        assert!(
            config.role.is_authority() && config.force_authoring && config.offchain_worker.enabled
        );
        assert!(
            config
                .network
                .listen_addresses
                .iter()
                .all(|address| address.to_string().ends_with("/tcp/30333"))
        );
        assert!(matches!(
            config.network.transport,
            sc_network::config::TransportConfig::Normal { enable_mdns: false, .. }
        ));
    }
    let (_, config) = configure(&["--dev", "--name=Custom", "--offchain-worker=never"]);
    assert_eq!(config.dev_key_seed.as_deref(), Some("//Alice"));
    assert_eq!(config.network.node_name, "Custom");
    assert!(!config.offchain_worker.enabled);
    let (run, config) = configure(&[
        "--chain=local",
        "--sealing=0250",
        "--offchain-worker=always",
        "--discover-local",
    ]);
    assert_eq!(run.chain, cli::Chain::Local);
    assert!(
        matches!(run.sealing, Some((cli::Sealing::Interval(period), value)) if period.get() == 250 && value == "0250")
    );
    assert!(config.network.allow_non_globals_in_dht && config.offchain_worker.enabled);
    assert!(config.role.is_authority());
    let (run, config) =
        configure(&["--validator", "--force-authoring", "--sealing=instant", "--no-mdns"]);
    assert_eq!(run.sealing, Some((cli::Sealing::Instant, String::from("instant"))));
    assert!(config.role.is_authority() && config.force_authoring && config.disable_grandpa);
    assert!(matches!(
        config.network.transport,
        sc_network::config::TransportConfig::Normal { enable_mdns: false, .. }
    ));
    assert_eq!(
        configure(&["--sealing=manual"]).0.sealing,
        Some((cli::Sealing::Manual, String::from("manual")))
    );
    for flags in
        [["--one", "--two"], ["--name", "a.b"], ["--sealing", "0"], ["--offchain-worker", "on"]]
    {
        let line = ["shukuzo", flags[0], flags[1]].map(OsString::from);
        let _ = cli::options::parse(&line).unwrap_err();
    }
}

#[tokio::test]
async fn data_path_runtime_and_suri_errors_report_their_own_role() {
    let directory = shukuzo_test_utils::directory::scratch();
    let missing = directory.path().join("missing.wasm");
    let runtime_error = cli::Chain::Dev.document(Some(missing.as_os_str())).unwrap_err();
    assert!(matches!(runtime_error, cli::ConfigurationError::ReadRuntime { .. }));
    assert!(runtime_error.to_string().contains("read runtime"), "{runtime_error}");
    assert!(!runtime_error.to_string().contains("--chain"), "{runtime_error}");

    let file = directory.path().join("not-a-dir");
    std::fs::write(&file, b"x").unwrap();
    let location = cli::Location { chain: cli::Chain::Dev, base: Some(file) };
    let data_error = location.data_path().unwrap_err();
    assert!(matches!(data_error, cli::ConfigurationError::DataPath { .. }));
    assert!(data_error.to_string().contains("data path"), "{data_error}");
    assert!(!data_error.to_string().contains("read chain"), "{data_error}");

    let over_limit = directory.path().join("suri.txt");
    let max_password = usize::try_from(cli::MAX_PASSWORD_BYTES).unwrap();
    std::fs::write(&over_limit, "x".repeat(max_password + 1)).unwrap();
    let action = cli::maintenance::Action::Insert {
        scheme: cli::maintenance::Scheme::Sr25519,
        uri: sp_core::crypto::SecretString::new(over_limit.display().to_string()),
        key: sp_core::crypto::key_types::AURA,
        keystore: cli::Keystore {
            path: Some(directory.path().join("keystore")),
            password: cli::Password::None,
        },
    };
    let mut input: &[u8] = b"";
    let mut output = Vec::new();
    let mut errors = Vec::new();
    let insert_error = action
        .run(
            &cli::Location { chain: cli::Chain::Dev, base: Some(directory.path().to_path_buf()) },
            tokio::runtime::Handle::current(),
            None,
            &mut input,
            &mut errors,
            &mut output,
        )
        .unwrap_err();
    assert!(insert_error.to_string().contains("read secret"), "{insert_error}");
    assert!(!insert_error.to_string().contains("read password"), "{insert_error}");
}
