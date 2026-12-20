//! The service command's exits and `shukuzo status`, through the binary.

use core::time::Duration;
use std::collections::BTreeSet;
use std::fs;
use std::net::TcpStream;
#[cfg(target_os = "linux")]
use std::path::Path;
use std::process::{Command, ExitStatus};
use std::sync::mpsc;

#[cfg(target_os = "linux")]
use sc_network::multiaddr::Protocol;
use shukuzo_test_utils::wait;

use crate::binary::{self, Running};

/// Sends `signals`, in order, to `running`'s process.
fn signal(running: &Running, signals: &[&str]) {
    let id = running.0.as_ref().unwrap().id().to_string();
    for signal in signals {
        assert!(Command::new("/bin/kill").args([*signal, id.as_str()]).status().unwrap().success());
    }
}

/// `running`'s exit status and every line it wrote.
fn ended(
    mut running: Running,
    lines: &mpsc::Receiver<std::io::Result<String>>,
    limit: Duration,
) -> (ExitStatus, Vec<String>) {
    let status = wait::exit(running.0.as_mut().unwrap(), limit);
    running.0 = None;
    (
        status,
        wait::drained("the stopped process closes its log", lines)
            .into_iter()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap(),
    )
}

/// No line of a stop is an error.
fn no_error(lines: &[String]) {
    assert!(!lines.iter().any(|line| line.contains(" Error ")), "{lines:#?}");
}

/// The executing chain's spec and a base path in a fresh directory.
fn chain() -> (shukuzo_test_utils::directory::Scratch, std::path::PathBuf, std::path::PathBuf) {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &binary::EXECUTING_CHAIN.0).unwrap();
    let base = directory.path().join("base");
    (directory, chain, base)
}

/// The small generated chain's spec and a base path in a fresh directory, for binary lifecycle
/// tests that do not execute Finney runtime calls.
fn generated_chain()
-> (shukuzo_test_utils::directory::Scratch, std::path::PathBuf, std::path::PathBuf) {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    let genesis = shukuzo_test_support::generated::genesis();
    fs::write(&chain, shukuzo_test_support::generated::document(&[(genesis.hash(), 0)])).unwrap();
    let base = directory.path().join("base");
    (directory, chain, base)
}

/// The table, CSV and JSON print the same text for each cell of one statement over the genesis
/// block, through the node at `flight`: plain digits, `0x` and lowercase hex for every binary
/// value, and NULL as the table's NULL, CSV's empty field and JSON's null.
fn forms_print_one_text(flight: &str, genesis: &str) {
    let sql =
        "SELECT block, hash, timestamp, named_struct('hash', parent_hash) AS parent FROM blocks";
    let output = |format| {
        let output = binary::run(&["query", "--connect", flight, "--format", format, sql]);
        String::from_utf8(output.stdout).unwrap()
    };
    let parent = format!("{{hash: 0x{}}}", "00".repeat(32));
    let table = output("table");
    let cells: Vec<Vec<&str>> = table
        .lines()
        .take(2)
        .map(|line| line.split("    ").map(str::trim).filter(|cell| !cell.is_empty()).collect())
        .collect();
    assert_eq!(
        cells,
        [["block", "hash", "timestamp", "parent"], ["0", genesis, "NULL", parent.as_str()]]
    );
    assert_eq!(
        output("csv"),
        format!("\"block\",\"hash\",\"timestamp\",\"parent\"\n0,\"{genesis}\",,\"{parent}\"\n")
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&output("json")).unwrap(),
        serde_json::json!([{
            "block": 0,
            "hash": genesis,
            "timestamp": null,
            "parent": {"hash": format!("0x{}", "00".repeat(32))},
        }])
    );
}

const SECOND_SIGNAL: Duration = Duration::from_secs(10);
const REFUSED: Duration = Duration::from_secs(20);
const SERVICE_STOP: Duration = Duration::from_secs(70);
const _: () = assert!(
    SECOND_SIGNAL.as_secs() < REFUSED.as_secs() && REFUSED.as_secs() < SERVICE_STOP.as_secs()
);

/// The service command executes and answers JSON-RPC and SQL with runtime calls through the
/// client's executor from one store, listening for P2P, JSON-RPC, Flight SQL and Prometheus alone.
/// `shukuzo status` reads one published observation through JSON-RPC. While it runs, a second
/// start over the same store prints one Error line with its cause chain and exits non-zero at once.
/// A stop signal names itself and ends with the store's consistent head, and no line of the stop is
/// an error or reports the stop's end as a worker's failure. The store reopens, and a second
/// signal skips the remaining task wait with the interrupted status. Both signals pending before
/// the process resumes must be consumed before it chooses the exit status. Their delivery order is
/// unspecified, so either signal can be the one the node names.
#[test]
fn node_starts_and_stops() {
    let (_directory, chain, base) = chain();
    let genesis = format!("{:#x}", binary::EXECUTING_CHAIN.1);
    for start in ["first", "reopened"] {
        #[expect(
            clippy::disallowed_methods,
            reason = "the test reports the time from start to every server answering, by the binary's clock."
        )]
        let started = std::time::Instant::now();
        let (running, lines) = match start {
            "first" => binary::node_with(&chain, Some(&base), &["--prometheus-port", "0"], 32),
            _ => binary::node(&chain, &base),
        };
        let (addresses, prometheus) = if start == "first" {
            let [rpc, flight, prometheus] = binary::every_address(
                &lines,
                [
                    " Running JSON-RPC server: addr=",
                    " Running Flight SQL server: addr=",
                    " Running Prometheus server: addr=",
                ],
            );
            #[cfg(target_os = "linux")]
            only_announced_and_p2p(running.id(), [&rpc, &flight, &prometheus]);
            ([rpc[0].clone(), format!("http://{}", flight[0])], Some(prometheus[0].clone()))
        } else {
            (binary::announced(&lines), None)
        };
        let [rpc_address, flight] = addresses;
        assert_eq!(
            binary::rpc(&rpc_address, "chain_getBlockHash", serde_json::json!([0]), wait::ANSWER,),
            genesis.as_str()
        );
        let document = include_str!("../../../../../docs/OPERATING.md");
        let section = document.split("\n## Pin a finalized block\n").nth(1).unwrap();
        let request: serde_json::Value =
            serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
                .unwrap();
        let finalized = binary::rpc(
            &rpc_address,
            request["method"].as_str().unwrap(),
            request["params"].clone(),
            wait::ANSWER,
        );
        assert_eq!(finalized, genesis.as_str());
        let section = document.split("\n## Call a runtime API\n").nth(1).unwrap();
        let mut request: serde_json::Value =
            serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
                .unwrap();
        assert_eq!(request["params"][2], "BLOCK_HASH");
        request["params"][2] = finalized;
        let result = binary::rpc(
            &rpc_address,
            request["method"].as_str().unwrap(),
            request["params"].clone(),
            // reason: after restart, listeners can announce before this call compiles the runtime.
            wait::START,
        );
        let encoded = result.as_str().unwrap_or_else(|| panic!("{result}"));
        let bytes = hex::decode(encoded.strip_prefix("0x").unwrap()).unwrap();
        let version: sp_version::RuntimeVersion =
            parity_scale_codec::DecodeAll::decode_all(&mut &bytes[..]).unwrap();
        assert_eq!(version.spec_version, 447);
        let document = include_str!("../../../../../docs/QUERYING.md");
        let command = document
            .split("\n## Call the runtime\n")
            .nth(1)
            .unwrap()
            .split("```sh\n")
            .nth(1)
            .unwrap()
            .split("\n```")
            .next()
            .unwrap()
            .replace("\\\n", " ");
        let (arguments, sql) = command.split_once('"').unwrap();
        let sql = sql.strip_suffix('"').unwrap().replace("8870703", "0");
        let mut arguments: Vec<_> = arguments
            .split_whitespace()
            .skip(1)
            .map(|argument| match argument {
                "http://127.0.0.1:8815" => flight.as_str(),
                other => other,
            })
            .collect();
        arguments.push(&sql);
        let output = binary::run(&arguments);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
            serde_json::json!([{"spec": 447}])
        );
        // reason: the guide's first line asks the node at the default Flight SQL address; this
        // node listens on an ephemeral port.
        let example = document
            .split("\n## Connect\n")
            .nth(1)
            .unwrap()
            .lines()
            .find(|line| line.starts_with("shukuzo query \""))
            .unwrap();
        let sql = example
            .strip_prefix("shukuzo query \"")
            .unwrap()
            .strip_suffix('"')
            .unwrap()
            .replace("8870703", "0");
        let output =
            binary::run(&["query", "--connect", flight.as_str(), "--format", "json", &sql]);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
            serde_json::json!([{"blocks": 1}])
        );
        if start == "first" {
            forms_print_one_text(&flight, &genesis);
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "the test reports the time from start to every server answering, by the binary's clock."
        )]
        let elapsed = started.elapsed();
        eprintln!("{start} start answered JSON-RPC and SQL in {elapsed:?}");
        if start == "reopened" {
            // The SQL call prepared version 16. Recording version 14 makes this session write,
            // so the previous close's allocator state cannot conceal a skipped database close.
            let metadata = binary::rpc(
                &rpc_address,
                "state_call",
                serde_json::json!(["Metadata_metadata_at_version", "0x0e000000", genesis]),
                wait::ANSWER,
            );
            assert!(metadata.as_str().is_some_and(|value| value.starts_with("0x01")), "{metadata}");
            signal(&running, &["-STOP", "-INT", "-TERM", "-CONT"]);
            let (status, last) = ended(running, &lines, SECOND_SIGNAL);
            assert_eq!(status.code(), Some(130), "{status}: {last:#?}");
            no_error(&last);
            // reason: every worker carries the stop's end up from its wait on the store; none
            // reports it as a failure of its own, at any level.
            assert!(!last.iter().any(|line| line.contains("the node is stopping")), "{last:#?}");
            let stopping: Vec<_> = last
                .iter()
                .filter_map(|line| line.split_once(" Stopping on "))
                .map(|(_, signal)| signal)
                .collect();
            assert!(matches!(stopping.as_slice(), ["SIGINT" | "SIGTERM"]), "{last:#?}");
            let stopped = last
                .iter()
                .find_map(|line| line.split_once(", store at #"))
                .unwrap()
                .1
                .split(',')
                .next()
                .unwrap()
                .parse::<u32>()
                .unwrap();
            let path = base.join("chains/executing/store");
            let mut database = redb::Database::builder();
            let _ = database
                .set_cache_size(usize::try_from(shukuzo_node::service::CACHE_BYTES).unwrap())
                .set_repair_callback(redb::RepairSession::abort);
            for file in ["store.redb", "state.redb"] {
                drop(
                    database
                        .open(path.join(file))
                        .expect("a two-signal stop closes both databases without a repair"),
                );
            }
            let reopened = crate::setup::store(&path, &fs::read(&chain).unwrap(), 32);
            assert_eq!(
                reopened.head().map(|(number, _)| number),
                Some(stopped),
                "the two-signal exit keeps the Stopped head"
            );
            continue;
        }
        status(&rpc_address, prometheus.as_deref().unwrap());
        let (second, refused) = binary::node(&chain, &base);
        let (status, refused) = ended(second, &refused, REFUSED);
        assert_eq!(status.code(), Some(1), "{status}");
        let errors: Vec<_> = refused.iter().filter(|line| line.contains(" Error ")).collect();
        assert_eq!(errors.len(), 1, "{refused:#?}");
        // reason: the store's error reaches the operator's Error line as itself, with no
        // error-type prefix.
        assert!(
            errors[0].ends_with(
                " Error another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI (exit status 1)"
            ),
            "{refused:#?}"
        );
        signal(&running, &["-TERM"]);
        let (status, last) = ended(running, &lines, SERVICE_STOP);
        assert!(status.success(), "{status}: {last:#?}");
        no_error(&last);
        for forbidden in ["respawning", "query zygote stopped", "DataFusion"] {
            assert!(
                !last.iter().any(|line| line.contains(forbidden)),
                "unexpected shutdown line containing {forbidden:?}: {last:#?}"
            );
        }
        let stopping = last.iter().position(|line| line.ends_with(" Stopping on SIGTERM"));
        let stopped = last
            .iter()
            .position(|line| line.contains(" Stopped after ") && line.ends_with(", store at #0"));
        assert!(
            matches!((stopping, stopped), (Some(stopping), Some(stopped)) if stopped == stopping + 1 && last.len() == stopped + 1),
            "expected only Stopping and Stopped on SIGTERM: {last:#?}"
        );
    }
}

const FINALIZED: Duration = Duration::from_secs(60);
// reason: closed method, transport and Boolean labels and fixed histogram buckets bound
// the series. One MiB leaves room for their combinations in the assembled registry.
const EXPOSITION_BYTES: usize = 1 << 20;

/// The node's status comes from JSON-RPC alone; its metrics still describe their operations.
fn status(rpc: &str, prometheus: &str) {
    let status = || {
        let output = binary::collected(
            &mut binary::command(&["status", "--connect", &format!("http://{rpc}")]),
            None,
            wait::START,
        );
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap()
    };
    // reason: listener announcements can precede the informant's first publication.
    wait::until(
        "the finalized height on the Prometheus endpoint",
        FINALIZED,
        || "the finalized height is absent from the endpoint".to_owned(),
        || metrics(prometheus).contains("substrate_block_height{status=\"finalized\""),
    );
    // reason: one runtime call leaves its answer in the call memo, which the scrape then reports.
    let _ = binary::rpc(
        rpc,
        "state_call",
        serde_json::json!(["AuraApi_slot_duration", "0x"]),
        wait::ANSWER,
    );
    let phases = metrics(prometheus);
    let (_, exposition) = phases.split_once("\r\n\r\n").unwrap();
    assert!(
        exposition.len() <= EXPOSITION_BYTES,
        "{} exposition bytes exceed {EXPOSITION_BYTES}",
        exposition.len()
    );
    eprintln!(
        "Prometheus exposition: {} bytes, {} metric families",
        exposition.len(),
        exposition.lines().filter(|line| line.starts_with("# TYPE ")).count()
    );
    let (_, table) = include_str!("../../../../../docs/OPERATING.md")
        .split_once("Shukuzo also exposes these metrics:\n\n")
        .unwrap();
    let mut documented = BTreeSet::new();
    for row in table.lines().skip(2).take_while(|row| !row.is_empty()) {
        let mut cells = row.split('|').skip(1);
        let (names, kind) = (cells.next().unwrap(), cells.next().unwrap().trim());
        for name in names.split('`').skip(1).step_by(2) {
            let _ = documented.insert((name.split('{').next().unwrap(), kind));
        }
    }
    let mut type_names = BTreeSet::new();
    for (name, _) in
        exposition.lines().filter_map(|line| line.strip_prefix("# TYPE ")?.split_once(' '))
    {
        assert!(
            type_names.insert(name),
            "duplicate Prometheus family `{name}` in exposition: {exposition}"
        );
    }
    let exposed: BTreeSet<(&str, &str)> = exposition
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE ")?.split_once(' '))
        .filter(|(name, _)| name.starts_with("shukuzo_"))
        .collect();
    // reason: no head block executes at this scrape, and the guide gives its gauge as absent
    // when idle.
    assert!(documented.remove(&("shukuzo_executing_block_seconds", "gauge")));
    assert_eq!(exposed, documented, "{exposition}");
    let descriptors = |name| {
        phases
            .lines()
            .filter_map(|line| line.split_once(' '))
            .find(|(labels, _)| labels.split('{').next() == Some(name))
            .unwrap()
            .1
            .parse::<u64>()
            .unwrap()
    };
    #[cfg(target_os = "linux")]
    {
        // reason: the node raises its open-file limit to the hard limit it inherits from this process.
        let limits = fs::read_to_string("/proc/self/limits").unwrap();
        let hard = limits
            .lines()
            .find(|line| line.starts_with("Max open files"))
            .and_then(|line| line.split_whitespace().nth(4))
            .unwrap();
        assert_eq!(
            descriptors("shukuzo_open_files_limit"),
            hard.parse::<u64>().unwrap(),
            "{phases}"
        );
    }
    assert!(
        descriptors("shukuzo_open_files") <= descriptors("shukuzo_open_files_limit"),
        "{phases}"
    );
    // reason: the node's registry adds its `chain` label after each metric's own.
    let sample = |series: &str| {
        let Some(line) = phases.lines().find(|line| {
            line.strip_prefix(series).is_some_and(|rest| rest.starts_with([',', '}']))
        }) else {
            panic!("no {series}: {phases}");
        };
        line.split_whitespace().nth(1).unwrap().parse::<f64>().unwrap()
    };
    // reason: creating the store wrote and synchronized its database and named it in its
    // directory; the genesis state is the drained state.
    for series in [
        "shukuzo_written_bytes_total{file=\"database\"",
        "shukuzo_syncs_total{file=\"database\"",
        "shukuzo_syncs_total{file=\"directory\"",
    ] {
        assert!(sample(series) > 0.0, "{series}: {phases}");
    }
    let drained = sample("shukuzo_block_height{status=\"drained\"");
    assert_eq!(drained, 0.0, "{phases}");
    let first_kept = sample("shukuzo_block_height{status=\"first_kept\"");
    assert_eq!(first_kept, 0.0, "{phases}");
    // reason: the current publication is live, the runtime cache holds the chain's code, and
    // the call memo holds the answer of the call above beside the store's caches.
    assert!(descriptors("shukuzo_publications") >= 1, "{phases}");
    assert!(sample("shukuzo_cache_entries{cache=\"codes\"") >= 1.0, "{phases}");
    assert!(descriptors("shukuzo_call_memo_bytes") > 0, "{phases}");
    for series in [
        "shukuzo_generations{status=\"active\"",
        "shukuzo_generations{status=\"frozen\"",
        "shukuzo_generations{status=\"borrowed\"",
        "shukuzo_cache_bytes{cache=\"nodes\"",
        "shukuzo_cache_bytes{cache=\"files\"",
        "shukuzo_cache_entries{cache=\"preparations\"",
    ] {
        assert!(sample(series) >= 0.0, "{series}: {phases}");
    }
    for phase in ["chain", "client", "network"] {
        let seconds = sample(&format!("shukuzo_start_seconds{{phase=\"{phase}\""));
        assert!(seconds > 0.0, "{phases}");
        eprintln!("startup {phase} seconds={seconds}");
    }
    let text = status();
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].starts_with("Shukuzo 0.1.0  running "), "{text}");
    assert_eq!(lines[1], "", "{text}");
    assert_eq!(lines[2], "Chain     best #0  finalized #0  0 peers", "{text}");
    assert_eq!(lines[3], format!("Store     drained #{}  applied #0", drained as u64), "{text}");
    assert_eq!(lines[4], "History   states #0 to #0, complete", "{text}");
    assert_eq!(lines[5], "Sync      waiting  no connected sync peers", "{text}");
    assert_eq!(lines[6], format!("Serving   RPC http://{rpc}/"), "{text}");
    assert_eq!(lines.len(), 7, "{text}");
    for former in [
        &["--chain", "unused.json"][..],
        &["--base-path", "unused"][..],
        &["--prometheus-uri", "http://127.0.0.1:9615/metrics"][..],
    ] {
        let output = binary::collected(
            binary::command(&["status", "--connect", &format!("http://{rpc}")]).args(former),
            None,
            wait::START,
        );
        assert_eq!(output.status.code(), Some(2));
        let error = String::from_utf8(output.stderr).unwrap();
        let first = format!("error: unexpected argument '{}' found", former[0]);
        assert_eq!(error.lines().next(), Some(first.as_str()), "{error}");
    }
    let absent = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let uri = format!("http://{absent}");
    let output =
        binary::collected(&mut binary::command(&["status", "--connect", &uri]), None, wait::START);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains(&uri), "{error}");
    assert!(!error.contains("not running"), "{error}");
    assert_eq!(error.lines().count(), 1, "{error}");
}

/// The text the Prometheus endpoint at `address` serves.
fn metrics(address: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&address.parse().unwrap(), wait::ANSWER).unwrap();
    wait::Deadline::new(wait::ANSWER)
        .write(
            "the Prometheus request is sent",
            &mut stream,
            b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
    let deadline = wait::Deadline::new(wait::ANSWER);
    let mut response = Vec::new();
    loop {
        let mut bytes = [0; 4096];
        let count = deadline
            .read("the Prometheus response completes", &mut stream, &mut bytes, || {
                format!("{} bytes received", response.len())
            })
            .unwrap();
        if count == 0 {
            return String::from_utf8(response).unwrap();
        }
        response.extend_from_slice(&bytes[..count]);
    }
}

const BANNER: Duration = Duration::from_secs(60);
const STOP: Duration = Duration::from_secs(20);
const _: () = assert!(STOP.as_secs() < BANNER.as_secs());

/// A stop signal during the start, before any server is announced, stops the node by the same
/// lines.
#[test]
fn stop_during_start_is_named() {
    let (_directory, chain, base) = chain();
    let extra =
        ["--no-prometheus", "--rpc-max-request-size", "5", "--db-cache", "1", "--db-cache", "2"];
    let (running, lines) = binary::node_with(&chain, Some(&base), &extra, 32);
    let deadline = wait::Deadline::new(BANNER);
    // reason: the logger writes the first byte: no-effect options are its first event, once.
    let decided = binary::line(&lines, &deadline, "the no-effect options", &[]);
    assert!(
        decided.ends_with(" Ignoring options with no effect: --rpc-max-request-size, --db-cache"),
        "{decided}"
    );
    let seen = vec![decided];
    let banner = binary::line(&lines, &deadline, "banner", &seen);
    assert!(banner.contains(" Starting Shukuzo "), "{banner}");
    assert!(banner.ends_with(" as a full node"), "{banner}");
    signal(&running, &["-INT"]);
    let (status, last) = ended(running, &lines, STOP);
    assert!(status.success(), "{status}: {last:#?}");
    no_error(&last);
    assert!(
        !last.iter().any(|line| line.contains(" Running Flight SQL server: addr=")),
        "{last:#?}"
    );
    let stopping = last.iter().position(|line| line.ends_with(" Stopping on SIGINT"));
    let stopped = last.iter().position(|line| line.contains(" Stopped after "));
    assert!(
        matches!((stopping, stopped), (Some(stopping), Some(stopped)) if stopping < stopped),
        "{last:#?}"
    );
}

#[test]
fn a_second_node_skips_busy_default_listeners_and_dials_out_only() {
    let (directory, chain, base) = generated_chain();
    binary::declare(&chain, 32);
    let start = |path| binary::started(binary::command(&[]), &chain, Some(path), &["--no-mdns"]);
    let (first, lines) = start(base.as_path());
    let rpc = " Running JSON-RPC server: addr=";
    let _ = binary::announcements(&lines, [rpc]);
    let second_base = directory.path().join("second");
    let (second, lines) = start(second_base.as_path());
    let deadline = wait::Deadline::new(wait::START);
    let mut seen = Vec::new();
    let address = loop {
        let line = binary::line(&lines, &deadline, "second RPC server", &seen);
        if let Some(address) = binary::announcement(&line, rpc) {
            break address.to_owned();
        }
        assert!(!line.contains("Listening on "), "{line}");
        seen.push(line);
    };
    assert_eq!(
        binary::rpc(&address, "system_localListenAddresses", serde_json::json!([]), wait::ANSWER),
        serde_json::json!([])
    );
    for (port, flag) in
        [(":30333", "--port"), (":8815", "--flight-port"), (":9615", "--prometheus-port")]
    {
        let warnings = seen.iter().filter(|line| {
            line.contains(" Warning Service disabled") && line.contains(port) && line.contains(flag)
        });
        assert_eq!(warnings.count(), 1, "{seen:?}");
    }
    assert!(second.stop("-INT", wait::STOP).success());
    assert!(first.stop("-INT", wait::STOP).success());
}

#[test]
fn operator_target_filters_keep_server_and_store_announcements() {
    let (_directory, chain, base) = generated_chain();
    let hash = sp_crypto_hashing::blake2_256(&shukuzo_test_support::generated::code());
    let compiling = format!(" Compiling runtime 0x{}, 60,000 heap pages", hex::encode(hash));
    for new in [true, false] {
        let mut process = binary::command(&["--flight-port=0", binary::LOOPBACK]);
        let _ = process.env_remove("RUST_LOG");
        let (running, lines) = binary::started(
            process,
            &chain,
            Some(&base),
            &[
                "--no-prometheus",
                "--log",
                "shukuzo=off,shukuzo::executor=info,\
                 shukuzo::serve=info,shukuzo::store=info",
            ],
        );
        let mut seen = Vec::new();
        let deadline = wait::Deadline::new(wait::START);
        loop {
            let next = binary::line(&lines, &deadline, "filtered server announcement", &seen);
            let last = binary::announcement(&next, " Running Flight SQL server: addr=").is_some();
            seen.push(next);
            if last {
                break;
            }
        }
        assert_eq!(seen.iter().any(|line| line.ends_with(&compiling)), new, "{seen:?}");
        assert!(!seen.iter().any(|line| line.contains(" Starting Shukuzo ")), "{seen:?}");
        assert_eq!(seen.iter().any(|line| line.contains(" Created store at ")), new, "{seen:?}");
        assert!(seen.iter().any(|line| line.contains("Running JSON-RPC server:")), "{seen:?}");
        assert_eq!(
            seen.iter()
                .any(|line| line.contains(" Opened store at ") && line.contains(", finalized #")),
            !new,
            "{seen:?}"
        );
        signal(&running, &["-TERM"]);
        let (status, last) = ended(running, &lines, Duration::from_secs(70));
        assert!(status.success(), "{status}: {last:?}");
    }
}

/// One warning names all public listeners, including the port assigned to metrics.
#[test]
fn public_listeners_warn_once() {
    let (_directory, chain, base) = generated_chain();
    for extra in [
        &["--no-prometheus", "--rpc-external"][..],
        &["--no-prometheus"],
        &["--prometheus-external", "--prometheus-port=0"],
        &["--rpc-external", "--prometheus-external", "--prometheus-port=0"],
    ] {
        let external = extra.contains(&"--rpc-external");
        let metrics = extra.contains(&"--prometheus-external");
        let (running, lines) = binary::node_with(&chain, Some(&base), extra, 32);
        let [rpc, flight] = binary::announcements(
            &lines,
            [" Running JSON-RPC server: addr=", " Running Flight SQL server: addr="],
        );
        signal(&running, &["-INT"]);
        let (status, last) = ended(running, &lines, STOP);
        assert!(status.success(), "{status}: {last:#?}");
        assert!(!last.iter().any(|line| line.contains("panicked")), "{last:#?}");
        let warnings: Vec<_> =
            last.iter().filter(|line| line.contains(" Warning Public ")).collect();
        assert_eq!(warnings.len(), usize::from(external || metrics), "{last:#?}");
        if metrics {
            let address = last
                .iter()
                .find_map(|line| line.split_once(" Running Prometheus server: addr="))
                .unwrap()
                .1;
            assert!(warnings[0].contains(&format!("metrics {address}")), "{last:#?}");
        }
        if external {
            assert!(warnings[0].contains(&format!("JSON-RPC {rpc}")), "{last:#?}");
            assert!(warnings[0].contains(&format!("Flight SQL {flight}")), "{last:#?}");
            assert!(warnings[0].contains("Use a proxy"), "{last:#?}");
        }
    }
}

/// Asserts that the process owns exactly the announced listeners and its bound P2P listener.
#[cfg(target_os = "linux")]
fn only_announced_and_p2p(id: u32, announced: [&[String]; 3]) {
    // reason: the SDK answers from the live network service after bind. The P2P log line
    // names the configured address, whose port is zero in this test.
    let deadline = wait::Deadline::new(wait::ANSWER);
    let [p2p]: [String; 1] = serde_json::from_value(binary::rpc(
        &announced[0][0],
        "system_localListenAddresses",
        serde_json::json!([]),
        deadline.remaining(),
    ))
    .unwrap();
    let p2p: sc_network::Multiaddr = p2p.parse().unwrap();
    let mut protocols = p2p.iter();
    assert_eq!(protocols.next(), Some(Protocol::Ip4(core::net::Ipv4Addr::LOCALHOST)));
    let Some(Protocol::Tcp(port)) = protocols.next() else {
        panic!("no TCP port in the bound P2P address {p2p}");
    };
    assert_ne!(port, 0);
    let mut expected = vec![port];
    for address in announced.into_iter().flatten() {
        expected.push(address.parse::<core::net::SocketAddr>().unwrap().port());
    }
    expected.sort_unstable();
    // reason: a listener removed elsewhere between table reads can skip one of this
    // process's rows. Require a complete inventory within the same readiness deadline.
    wait::until(
        "the complete TCP listener inventory",
        deadline.remaining(),
        || format!("expected {expected:?}, last read {:?}", listening(id)),
        || {
            let mut actual = listening(id);
            actual.sort_unstable();
            let mut ports = expected.iter();
            assert!(
                actual.iter().all(|port| ports.any(|expected| expected == port)),
                "unexpected TCP listeners: {actual:?}, expected {expected:?}"
            );
            actual.len() == expected.len()
        },
    );
}

/// The TCP port of each socket process `id` listens on, from its descriptors and the kernel's
/// socket tables (`proc_net_tcp(5)`: the local address is the second column, the state the fourth,
/// `0A` for a listener, and the inode the tenth).
#[cfg(target_os = "linux")]
fn listening(id: u32) -> Vec<u16> {
    let process = Path::new("/proc").join(id.to_string());
    let mut sockets = BTreeSet::new();
    for entry in fs::read_dir(process.join("fd")).unwrap() {
        // reason: a descriptor the node closes after the listing names nothing.
        let link = match fs::read_link(entry.unwrap().path()) {
            Ok(link) => link,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("{error}"),
        };
        if let Some(inode) = link
            .to_str()
            .and_then(|link| link.strip_prefix("socket:["))
            .and_then(|link| link.strip_suffix(']'))
        {
            let _ = sockets.insert(inode.to_owned());
        }
    }
    let mut ports = Vec::new();
    for table in ["tcp", "tcp6"] {
        let rows = fs::read_to_string(process.join("net").join(table)).unwrap();
        for row in rows.lines().skip(1) {
            let columns = row.split_whitespace().collect::<Vec<_>>();
            // reason: a namespace-wide table can repeat a row when another listener changes
            // between reads. Each descriptor inode is counted once.
            if columns[3] == "0A" && sockets.remove(columns[9]) {
                let (_, port) = columns[1].rsplit_once(':').unwrap();
                ports.push(u16::from_str_radix(port, 16).unwrap());
            }
        }
    }
    ports
}

#[cfg(target_os = "linux")]
fn descendants(root: u32) -> Vec<u32> {
    let mut children: std::collections::BTreeMap<u32, Vec<u32>> = std::collections::BTreeMap::new();
    for entry in fs::read_dir("/proc").unwrap() {
        let Some(pid) =
            entry.unwrap().file_name().to_str().and_then(|text| text.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else { continue };
        let Some((_, rest)) = stat.rsplit_once(") ") else { continue };
        let Some(ppid) = rest.split_whitespace().nth(1).and_then(|text| text.parse::<u32>().ok())
        else {
            continue;
        };
        children.entry(ppid).or_default().push(pid);
    }
    let mut found = Vec::new();
    let mut queue = std::collections::VecDeque::from([root]);
    while let Some(parent) = queue.pop_front() {
        if let Some(next) = children.get(&parent) {
            for &child in next {
                found.push(child);
                queue.push_back(child);
            }
        }
    }
    found
}

/// Simulates systemd `KillMode=control-group`: every child (serving child, query zygote, and
/// pre-forked workers) receives `SIGTERM` alongside the node itself, yet shutdown prints only
/// `Stopping on SIGTERM` and `Stopped after ...` with no respawn or zygote error lines.
#[cfg(target_os = "linux")]
#[test]
fn group_sigterm_prints_only_stopping_and_stopped() {
    let (_directory, chain, base) = generated_chain();
    let (running, lines) = binary::node(&chain, &base);
    let _ = binary::announced(&lines);
    let root = running.0.as_ref().unwrap().id();
    let children = descendants(root);
    assert!(
        children.len() >= 2,
        "expected serving child and query zygote under {root}: {children:?}"
    );
    for pid in children {
        let _ = Command::new("/bin/kill").args(["-TERM", &pid.to_string()]).status();
    }
    signal(&running, &["-TERM"]);
    let (status, last) = ended(running, &lines, SERVICE_STOP);
    assert!(status.success(), "{status}: {last:#?}");
    no_error(&last);
    for forbidden in ["respawning", "query zygote stopped", "DataFusion"] {
        assert!(
            !last.iter().any(|line| line.contains(forbidden)),
            "unexpected shutdown line containing {forbidden:?}: {last:#?}"
        );
    }
    let stopping = last.iter().position(|line| line.ends_with(" Stopping on SIGTERM"));
    let stopped = last
        .iter()
        .position(|line| line.contains(" Stopped after ") && line.ends_with(", store at #0"));
    assert!(
        matches!((stopping, stopped), (Some(stopping), Some(stopped)) if stopped == stopping + 1 && last.len() == stopped + 1),
        "expected only Stopping and Stopped after group SIGTERM: {last:#?}"
    );
}

/// Each child process names itself via `PR_SET_NAME` while the node keeps its executable's name,
/// so name-based stop signals (`pkill`/`killall`) reach only the node process.
#[cfg(target_os = "linux")]
#[test]
fn child_processes_name_themselves_without_renaming_node() {
    let (_directory, chain, base) = generated_chain();
    let (running, lines) = binary::node(&chain, &base);
    let _ = binary::announced(&lines);
    let root = running.0.as_ref().unwrap().id();
    let root_comm = fs::read_to_string(format!("/proc/{root}/comm")).unwrap();
    let root_comm = root_comm.trim();
    assert!(
        !matches!(root_comm, "shukuzo-serve" | "shukuzo-zygote" | "shukuzo-worker"),
        "node process must keep its executable name, got {root_comm:?}"
    );
    let child_names = || {
        descendants(root)
            .into_iter()
            .filter_map(|pid| fs::read_to_string(format!("/proc/{pid}/comm")).ok())
            .map(|comm| comm.trim().to_owned())
            .collect::<BTreeSet<_>>()
    };
    wait::until(
        "serving child, query zygote, and pre-forked workers to name themselves",
        wait::START,
        || format!("observed child names: {:?}", child_names()),
        || {
            let names = child_names();
            names.contains("shukuzo-serve")
                && names.contains("shukuzo-zygote")
                && names.contains("shukuzo-worker")
        },
    );
    let names = child_names();
    assert!(
        !names.contains(root_comm),
        "descendants must not share node comm {root_comm:?}: {names:?}"
    );
    signal(&running, &["-TERM"]);
    let (status, _) = ended(running, &lines, SERVICE_STOP);
    assert!(status.success(), "{status}");
}
