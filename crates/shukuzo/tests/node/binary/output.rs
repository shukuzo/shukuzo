//! The service command's exits and `shukuzo status`, through the binary.

use crate::binary::{
    Running, announced, announcements, collected, command, every_address, executing_chain, node,
    node_with, rpc, run,
};
use arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use shukuzo_node::cli::{self, output};
use shukuzo_sql::export;
use shukuzo_test_utils::wait;
use std::collections::BTreeSet;
use std::fs;
use std::net::TcpStream;
use std::path::Path;
use std::process::{Command, ExitStatus};
use std::sync::{Arc, mpsc};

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
    assert!(!lines.iter().any(|line| line.contains(" ERROR ")), "{lines:#?}");
}

/// The executing chain's spec and a base path in a fresh directory.
fn chain() -> (shukuzo_test_utils::directory::Scratch, std::path::PathBuf, std::path::PathBuf) {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, executing_chain().0).unwrap();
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
    let sql = "SELECT number, hash, justification, named_struct('hash', parent_hash) AS parent FROM blocks";
    let output = |format| {
        let output = run(&["query", "--connect", flight, "--format", format, sql]);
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
        [["number", "hash", "justification", "parent"], ["0", genesis, "NULL", parent.as_str()]]
    );
    assert_eq!(
        output("csv"),
        format!(
            "\"number\",\"hash\",\"justification\",\"parent\"\n0,\"{genesis}\",,\"{parent}\"\n"
        )
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&output("json")).unwrap(),
        serde_json::json!([{
            "number": 0,
            "hash": genesis,
            "justification": null,
            "parent": {"hash": format!("0x{}", "00".repeat(32))},
        }])
    );
}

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
    const SECOND_SIGNAL: Duration = Duration::from_secs(10);
    const REFUSED: Duration = Duration::from_secs(20);
    const STOP: Duration = Duration::from_secs(70);
    const _: () =
        assert!(SECOND_SIGNAL.as_secs() < REFUSED.as_secs() && REFUSED.as_secs() < STOP.as_secs());
    let (_directory, chain, base) = chain();
    let genesis = format!("{:#x}", executing_chain().1);
    for start in ["first", "reopened"] {
        #[expect(
            clippy::disallowed_methods,
            reason = "the test reports the time from start to every server answering, by the binary's clock."
        )]
        let started = std::time::Instant::now();
        let (running, lines) = match start {
            "first" => node_with(&chain, Some(&base), &["--prometheus-port", "0"], 32),
            _ => node(&chain, &base),
        };
        let (addresses, prometheus) = if start == "first" {
            let [rpc, flight, prometheus] = every_address(
                &lines,
                [
                    " INFO shukuzo::serve: RPC addresses=\"",
                    " INFO shukuzo::serve: Flight SQL addresses=\"",
                    " INFO shukuzo::serve: Prometheus addresses=\"",
                ],
            );
            #[cfg(target_os = "linux")]
            only_announced_and_p2p(running.id(), [&rpc, &flight, &prometheus]);
            ([rpc[0].clone(), format!("http://{}", flight[0])], Some(prometheus[0].clone()))
        } else {
            (announced(&lines), None)
        };
        let [rpc_address, flight] = addresses;
        assert_eq!(
            rpc(&rpc_address, "chain_getBlockHash", serde_json::json!([0]), wait::ANSWER,),
            genesis.as_str()
        );
        let document = include_str!("../../../../../docs/QUERYING.md");
        let section = document.split("\n## Pin a finalized block\n").nth(1).unwrap();
        let request: serde_json::Value =
            serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
                .unwrap();
        let finalized = rpc(
            &rpc_address,
            request["method"].as_str().unwrap(),
            request["params"].clone(),
            wait::ANSWER,
        );
        assert_eq!(finalized, genesis.as_str());
        let section = document.split("\n## JSON-RPC\n").nth(1).unwrap();
        let mut request: serde_json::Value =
            serde_json::from_str(section.split("-d '").nth(1).unwrap().split('\'').next().unwrap())
                .unwrap();
        assert_eq!(request["params"][2], "BLOCK_HASH");
        request["params"][2] = finalized;
        let result = rpc(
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
        let command = section
            .split("```sh\n")
            .nth(2)
            .unwrap()
            .split("\n```")
            .next()
            .unwrap()
            .replace("\\\n", " ");
        let (arguments, sql) = command.split_once('"').unwrap();
        let sql = sql.strip_suffix('"').unwrap().replace("BLOCK", "0");
        let mut arguments: Vec<_> = arguments
            .split_whitespace()
            .skip(1)
            .map(|arg| match arg {
                "http://127.0.0.1:8815" => flight.as_str(),
                arg => arg,
            })
            .collect();
        arguments.push(&sql);
        let output = run(&arguments);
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
        let sql = example.strip_prefix("shukuzo query \"").unwrap().strip_suffix('"').unwrap();
        let output = run(&["query", "--connect", flight.as_str(), "--format", "json", sql]);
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
            let metadata = rpc(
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
                .filter_map(|line| line.split_once(" INFO shukuzo::node: Stopping signal="))
                .map(|(_, signal)| signal)
                .collect();
            assert!(
                matches!(stopping.as_slice(), ["\"interrupt\"" | "\"terminate\""]),
                "{last:#?}"
            );
            let stopped = last
                .iter()
                .find_map(|line| line.split_once(" INFO shukuzo::node: Stopped block="))
                .unwrap()
                .1
                .split_whitespace()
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
        let (second, refused) = node(&chain, &base);
        let (status, refused) = ended(second, &refused, REFUSED);
        assert_eq!(status.code(), Some(1), "{status}");
        let errors: Vec<_> = refused.iter().filter(|line| line.contains(" ERROR ")).collect();
        assert_eq!(errors.len(), 1, "{refused:#?}");
        // reason: the store's error reaches the operator's Error line as itself, with no
        // error-type prefix.
        assert!(
            errors[0].ends_with(
                " ERROR shukuzo::node: Failed error=\"another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI\" status=1"
            ),
            "{refused:#?}"
        );
        signal(&running, &["-TERM"]);
        let (status, last) = ended(running, &lines, STOP);
        assert!(status.success(), "{status}: {last:#?}");
        no_error(&last);
        let stopping = last
            .iter()
            .position(|line| line.ends_with(" INFO shukuzo::node: Stopping signal=\"terminate\""));
        let stopped = last
            .iter()
            .position(|line| line.contains(" INFO shukuzo::node: Stopped block=0 uptime_ms="));
        assert!(
            matches!((stopping, stopped), (Some(stopping), Some(stopped)) if stopping < stopped),
            "{last:#?}"
        );
    }
}

/// The node's status comes from JSON-RPC alone; its metrics still describe their operations.
fn status(rpc: &str, prometheus: &str) {
    const FINALIZED: Duration = Duration::from_secs(60);
    // reason: closed method, transport and Boolean labels and fixed histogram buckets bound
    // the series; 1 MiB leaves room for their combinations in the assembled registry.
    const EXPOSITION_BYTES: usize = 1 << 20;
    let status = || {
        let output = collected(
            &mut command(&["status", "--connect", &format!("http://{rpc}")]),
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
    let _ = crate::binary::rpc(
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
    // reason: the node raises its open-file limit to the hard limit it inherits from this process.
    let limits = fs::read_to_string("/proc/self/limits").unwrap();
    let hard = limits
        .lines()
        .find(|line| line.starts_with("Max open files"))
        .and_then(|line| line.split_whitespace().nth(4))
        .unwrap();
    assert_eq!(descriptors("shukuzo_open_files_limit"), hard.parse::<u64>().unwrap(), "{phases}");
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
    assert!(sample("shukuzo_cache_bytes{cache=\"call_memo\"") > 0.0, "{phases}");
    for series in [
        "shukuzo_generations{status=\"active\"",
        "shukuzo_generations{status=\"frozen\"",
        "shukuzo_generations{status=\"borrowed\"",
        "shukuzo_cache_bytes{cache=\"nodes\"",
        "shukuzo_cache_bytes{cache=\"files\"",
        "shukuzo_cache_bytes{cache=\"call_memo\"",
        "shukuzo_cache_entries{cache=\"preparations\"",
        "shukuzo_cache_entries{cache=\"facts\"",
        "shukuzo_cache_entries{cache=\"tables\"",
        "shukuzo_cache_entries{cache=\"schemas\"",
    ] {
        assert!(sample(series) >= 0.0, "{series}: {phases}");
    }
    for phase in ["chain", "client", "network"] {
        assert_eq!(
            sample(&format!("shukuzo_start_seconds_count{{phase=\"{phase}\"")),
            1.0,
            "{phases}"
        );
        let sum = sample(&format!("shukuzo_start_seconds_sum{{phase=\"{phase}\""));
        assert!(sum > 0.0, "{phases}");
        eprintln!("startup {phase} seconds={sum}");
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
        let output = collected(
            command(&["status", "--connect", &format!("http://{rpc}")]).args(former),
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
    let output = collected(&mut command(&["status", "--connect", &uri]), None, wait::START);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains(&uri), "{error}");
    assert!(!error.contains("not running"), "{error}");
    assert_eq!(error.lines().count(), 1, "{error}");
}

/// The text the Prometheus endpoint at `address` serves.
fn metrics(address: &str) -> String {
    metrics_with_limit(address, wait::ANSWER)
}

fn metrics_with_limit(address: &str, limit: Duration) -> String {
    let mut stream = TcpStream::connect_timeout(&address.parse().unwrap(), wait::ANSWER).unwrap();
    wait::Deadline::new(wait::ANSWER)
        .write(
            "the Prometheus request is sent",
            &mut stream,
            b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
    let deadline = wait::Deadline::new(limit);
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

/// Chunks arriving before each read timeout cannot extend the whole response's deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prometheus_wait_bounds_the_whole_response() {
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let mut serving = tokio::task::JoinSet::new();
    let _ = serving.spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut chunks = tokio::time::interval(Duration::from_millis(1));
        loop {
            // reason: each chunk arrives before the per-read timeout, until the test ends it.
            tokio::select! {
                _ = &mut stopped => break,
                _ = chunks.tick() => {
                    if stream.write_all(b"metrics chunk\n").await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    let reading = tokio::task::spawn_blocking(move || {
        std::panic::catch_unwind(|| metrics_with_limit(&address, Duration::from_millis(50)))
    });
    let result = wait::completed("the trickling metrics read ends", reading).await.unwrap();
    let _stopped = stop.send(());
    wait::completed("the trickling metrics responder ends", serving.join_next())
        .await
        .expect("the metrics responder was spawned")
        .expect("the metrics responder failed");
    let panic = result.expect_err("periodic metrics chunks extended the response deadline");
    let message = *panic.downcast::<String>().unwrap();
    assert!(message.contains("the Prometheus response"), "{message}");
    assert!(message.contains("bytes received"), "{message}");
}

/// A stop signal during the start, before any server is announced, stops the node by the same
/// lines.
#[test]
fn stop_during_start_is_named() {
    const BANNER: Duration = Duration::from_secs(60);
    const STOP: Duration = Duration::from_secs(20);
    const _: () = assert!(STOP.as_secs() < BANNER.as_secs());
    let (_directory, chain, base) = chain();
    let extra = ["--no-prometheus", "--rpc-max-connections", "5", "--name", "node", "--name", "x"];
    let (running, lines) = node_with(&chain, Some(&base), &extra, 32);
    let deadline = wait::Deadline::new(BANNER);
    // reason: the logger writes the first byte: no-effect options are its first event, once.
    let decided = crate::binary::line(&lines, &deadline, "the no-effect options", &[]);
    assert!(
        decided
            .ends_with(" INFO shukuzo::node: Options no_effect=\"--rpc-max-connections, --name\""),
        "{decided}"
    );
    let seen = vec![decided];
    let banner = crate::binary::line(&lines, &deadline, "banner", &seen);
    assert!(banner.contains(" INFO shukuzo::node: Shukuzo version="), "{banner}");
    signal(&running, &["-INT"]);
    let (status, last) = ended(running, &lines, STOP);
    assert!(status.success(), "{status}: {last:#?}");
    no_error(&last);
    assert!(!last.iter().any(|line| line.contains(" Flight SQL addresses=")), "{last:#?}");
    let stopping = last
        .iter()
        .position(|line| line.ends_with(" INFO shukuzo::node: Stopping signal=\"interrupt\""));
    let stopped =
        last.iter().position(|line| line.contains(" INFO shukuzo::node: Stopped uptime_ms="));
    assert!(
        matches!((stopping, stopped), (Some(stopping), Some(stopped)) if stopping < stopped),
        "{last:#?}"
    );
}

#[test]
fn operator_field_filters_keep_server_and_store_announcements() {
    let (_directory, chain, base) = generated_chain();
    for new in [true, false] {
        let mut process = command(&[]);
        let _ = process.env_remove("RUST_LOG");
        let (running, lines) = crate::binary::started(
            process,
            &chain,
            Some(&base),
            &[
                "--no-prometheus",
                "--log",
                "shukuzo=off,shukuzo::serve[{addresses}]=info,shukuzo::store[{bytes}]=info",
            ],
        );
        let mut seen = Vec::new();
        let deadline = wait::Deadline::new(wait::START);
        loop {
            let next =
                crate::binary::line(&lines, &deadline, "filtered server announcement", &seen);
            let last =
                crate::binary::announcement(&next, " INFO shukuzo::serve: Flight SQL addresses=\"")
                    .is_some();
            seen.push(next);
            if last {
                break;
            }
        }
        for event in ["RPC", "Flight SQL"] {
            assert!(
                seen.iter().any(|line| {
                    crate::binary::announcement(
                        line,
                        &format!(" INFO shukuzo::serve: {event} addresses=\""),
                    )
                    .is_some()
                }),
                "{event}: {seen:?}"
            );
        }
        assert_eq!(
            seen.iter().any(
                |line| line.contains(" INFO shukuzo::store: Data ") && line.contains(" bytes=")
            ),
            !new,
            "{seen:?}"
        );
        signal(&running, &["-TERM"]);
        let (status, last) = ended(running, &lines, Duration::from_secs(70));
        assert!(status.success(), "{status}: {last:?}");
    }
}

fn batch(value: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("value", DataType::Utf8, false)],
        std::collections::HashMap::from([("shukuzo.status".into(), "{\"generated\":true}".into())]),
    ));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![value]))]).unwrap()
}

fn reader(batches: Vec<Result<RecordBatch, ArrowError>>) -> Box<dyn RecordBatchReader + Send> {
    let schema = batches[0].as_ref().unwrap().schema();
    Box::new(RecordBatchIterator::new(batches, schema))
}

fn preserved(directory: &Path, destination: &Path) {
    assert_eq!(fs::read(destination).unwrap(), b"previous");
    assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
}

#[tokio::test]
async fn exports_persist_complete_queries() {
    let directory = shukuzo_test_utils::directory::scratch();
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("value", DataType::UInt64, false)],
        std::collections::HashMap::from([("shukuzo.status".into(), "{\"generated\":true}".into())]),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![u64::MAX]))])
            .unwrap();
    let destination = directory.path().join("result");
    for format in [cli::Format::Table, cli::Format::File(export::Format::Json)] {
        fs::write(&destination, b"previous").unwrap();
        let batches = Box::new(RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()));
        let (returned, rows) = wait::completed(
            "the export finishes",
            output::write(destination.clone(), format, batches),
        )
        .await
        .unwrap();
        assert_eq!((&returned, rows), (&schema, 1));
        assert!(returned.metadata().contains_key("shukuzo.status"));
        let bytes = fs::read(&destination).unwrap();
        if matches!(format, cli::Format::Table) {
            assert_eq!(bytes, b"value\n18446744073709551615\n");
        } else {
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value[0]["value"], u64::MAX);
        }
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn export_failures_preserve_destination() {
    for format in [
        cli::Format::Table,
        cli::Format::File(export::Format::Parquet),
        cli::Format::File(export::Format::Json),
        cli::Format::File(export::Format::Csv),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let destination = directory.path().join("result");
        fs::write(&destination, b"previous").unwrap();
        let error = wait::completed(
            "the export finishes",
            output::write(
                destination.clone(),
                format,
                reader(vec![
                    Ok(batch("first")),
                    Err(ArrowError::ComputeError("query failed after rows".into())),
                ]),
            ),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("query failed after rows"));
        preserved(directory.path(), &destination);
        if matches!(format, cli::Format::Table) {
            continue;
        }
        let schema = batch("later").schema();
        let mut metadata = schema.metadata().clone();
        let _ = metadata.insert("changed".into(), "true".into());
        let later = batch("later")
            .with_schema(Arc::new(schema.as_ref().clone().with_metadata(metadata)))
            .unwrap();
        let error = wait::completed(
            "the export finishes",
            output::write(destination.clone(), format, reader(vec![Ok(batch("first")), Ok(later)])),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("schema differs"));
        preserved(directory.path(), &destination);
    }
}

#[tokio::test]
async fn dropped_export_cannot_persist() {
    for format in [
        cli::Format::Table,
        cli::Format::File(export::Format::Parquet),
        cli::Format::File(export::Format::Json),
        cli::Format::File(export::Format::Csv),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let destination = directory.path().join("result");
        fs::write(&destination, b"previous").unwrap();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let mut entered = Some(entered);
        let (release, released) = mpsc::sync_channel(1);
        let (owner, dropped) = tokio::sync::oneshot::channel::<()>();
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let rows = core::iter::from_fn(move || {
            let _owner = &owner;
            let _ = count.fetch_add(1, Ordering::SeqCst);
            if let Some(entered) = entered.take() {
                if entered.send(()).is_err()
                    || wait::receive("the output worker is released", &released).is_err()
                {
                    return None;
                }
                Some(Ok(batch("open")))
            } else {
                panic!("dropped export requested another batch");
            }
        });
        let source = Box::new(RecordBatchIterator::new(rows, batch("").schema()));
        let mut task = tokio::task::JoinSet::new();
        let _ = task.spawn(output::write(destination.clone(), format, source));
        wait::value(
            "the export reads its first batch",
            shukuzo_test_utils::process::PROGRESS,
            || format!("{} batch polls", polls.load(Ordering::SeqCst)),
            async {
                format!("the export ended before its first batch: {:?}", task.join_next().await)
            },
            entering,
        )
        .await
        .unwrap();
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
        task.abort_all();
        assert!(
            tokio::time::timeout(wait::ANSWER, task.join_next())
                .await
                .expect("aborted export did not end")
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        preserved(directory.path(), &destination);
        release.send(()).unwrap();
        assert!(
            tokio::time::timeout(wait::ANSWER, dropped)
                .await
                .expect("dropped export retained its source")
                .is_err()
        );
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        preserved(directory.path(), &destination);
    }
}

#[tokio::test]
async fn export_releases_batches_before_reading_successors() {
    for format in [
        cli::Format::Table,
        cli::Format::File(export::Format::Parquet),
        cli::Format::File(export::Format::Json),
        cli::Format::File(export::Format::Csv),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let first = batch("first");
        let schema = first.schema();
        let weak = Arc::downgrade(first.column(0));
        let mut first = Some(first);
        let rows = core::iter::from_fn(move || {
            if let Some(batch) = first.take() {
                Some(Ok(batch))
            } else {
                assert_eq!(weak.strong_count(), 0, "previous batch remains owned");
                None
            }
        });
        let _ = wait::completed(
            "the export finishes",
            output::write(
                directory.path().join("result"),
                format,
                Box::new(RecordBatchIterator::new(rows, schema)),
            ),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn refused_export_drops_unpolled_source() {
    let directory = shukuzo_test_utils::directory::scratch();
    let destination = directory.path().join("result");
    let schema = Arc::new(Schema::new(vec![
        Field::new("number", DataType::UInt32, true),
        Field::new("number", DataType::UInt32, true),
    ]));
    let (owner, dropped) = tokio::sync::oneshot::channel::<()>();
    let rows = core::iter::from_fn(move || -> Option<Result<RecordBatch, ArrowError>> {
        let _owner = &owner;
        panic!("unsupported schema polled the source");
    });
    assert!(
        wait::completed(
            "the export finishes",
            output::write(
                destination,
                cli::Format::File(export::Format::Json),
                Box::new(RecordBatchIterator::new(rows, schema))
            )
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("duplicate object key")
    );
    assert!(
        tokio::time::timeout(wait::ANSWER, dropped)
            .await
            .expect("refused export retained its source")
            .is_err()
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    let destination = directory.path().join("absent/result");
    let (owner, dropped) = tokio::sync::oneshot::channel::<()>();
    let rows = core::iter::from_fn(move || -> Option<Result<RecordBatch, ArrowError>> {
        let _owner = &owner;
        panic!("unavailable destination polled the source");
    });
    assert!(
        wait::completed(
            "the export finishes",
            output::write(
                destination,
                cli::Format::File(export::Format::Json),
                Box::new(RecordBatchIterator::new(rows, batch("").schema()))
            )
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("output directory")
    );
    assert!(
        tokio::time::timeout(wait::ANSWER, dropped)
            .await
            .expect("unavailable destination retained its source")
            .is_err()
    );
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn empty_exports_and_persistence_refusals_keep_their_contract() {
    for format in [
        cli::Format::Table,
        cli::Format::File(export::Format::Parquet),
        cli::Format::File(export::Format::Json),
        cli::Format::File(export::Format::Csv),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let destination = directory.path().join("result");
        let schema = batch("").schema();
        let empty = Box::new(RecordBatchIterator::new(core::iter::empty(), schema.clone()));
        assert_eq!(
            wait::completed(
                "the export finishes",
                output::write(destination.clone(), format, empty)
            )
            .await
            .unwrap(),
            (schema, 0)
        );
        let bytes = fs::read(&destination).unwrap();
        match format {
            cli::Format::Table => assert_eq!(bytes, b"value\n"),
            cli::Format::File(export::Format::Json) => assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                serde_json::json!([])
            ),
            cli::Format::File(export::Format::Csv) => assert_eq!(bytes, b"\"value\"\n"),
            cli::Format::File(export::Format::Parquet) => {
                assert!(bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"))
            }
        }
        fs::remove_file(&destination).unwrap();
        fs::create_dir(&destination).unwrap();
        let sentinel = destination.join("existing");
        fs::write(&sentinel, b"previous").unwrap();
        let error = wait::completed(
            "the export finishes",
            output::write(destination.clone(), format, reader(vec![Ok(batch("first"))])),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("cannot persist output"), "{error}");
        assert_eq!(fs::read(sentinel).unwrap(), b"previous");
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let destination = directory.path().join("proof.scale");
    fs::write(&destination, b"previous").unwrap();
    wait::completed(
        "the output bytes are persisted",
        output::bytes(destination.clone(), b"proof".to_vec()),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(&destination).unwrap(), b"proof");
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    let blocked = directory.path().join("blocked");
    fs::create_dir(&blocked).unwrap();
    assert!(
        wait::completed(
            "the output bytes are persisted",
            output::bytes(blocked.clone(), b"proof".to_vec())
        )
        .await
        .is_err()
    );
    assert!(blocked.is_dir());
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
}

/// `--rpc-external` warns once, after the listeners are announced, that JSON-RPC and Flight SQL
/// serve every interface without authentication or encryption; without it no warning is written.
#[test]
fn public_listeners_warn_once() {
    const STOP: Duration = Duration::from_secs(20);
    let (_directory, chain, base) = generated_chain();
    for (extra, warned) in
        [(&["--no-prometheus", "--rpc-external"][..], 1), (&["--no-prometheus"][..], 0)]
    {
        let (running, lines) = node_with(&chain, Some(&base), extra, 32);
        let [rpc, flight] = announcements(
            &lines,
            [
                " INFO shukuzo::serve: RPC addresses=\"",
                " INFO shukuzo::serve: Flight SQL addresses=\"",
            ],
        );
        signal(&running, &["-INT"]);
        let (status, last) = ended(running, &lines, STOP);
        assert!(status.success(), "{status}: {last:#?}");
        let warnings: Vec<_> =
            last.iter().filter(|line| line.contains(" WARN shukuzo::serve: Public ")).collect();
        assert_eq!(warnings.len(), warned, "{last:#?}");
        if warned == 1 {
            assert!(warnings[0].contains(&format!("JSON-RPC {rpc}")), "{last:#?}");
            assert!(warnings[0].contains(&format!("Flight SQL {flight}")), "{last:#?}");
            assert!(warnings[0].contains("proxy=\"required\""), "{last:#?}");
        }
    }
}

/// A node stopped right after it announces its servers exits 0 and writes no panic, and the next
/// start over the same store opens it.
#[test]
fn early_stops_exit_cleanly() {
    let (_directory, chain, base) = generated_chain();
    for cycle in 0..2 {
        let (running, lines) = node(&chain, &base);
        let _ = announcements(&lines, [" INFO shukuzo::serve: Flight SQL addresses=\""]);
        signal(&running, &["-INT"]);
        let (status, last) = ended(running, &lines, wait::STOP);
        assert!(status.success(), "cycle {cycle}, {status}: {last:#?}");
        assert!(!last.iter().any(|line| line.contains("panicked")), "cycle {cycle}: {last:#?}");
    }
}

/// Asserts that the process owns exactly the announced listeners and its bound P2P listener.
#[cfg(target_os = "linux")]
fn only_announced_and_p2p(id: u32, announced: [&[String]; 3]) {
    use sc_network::multiaddr::Protocol;

    // reason: the SDK answers from the live network service after bind. The P2P log line
    // names the configured address, whose port is zero in this test.
    let deadline = wait::Deadline::new(wait::ANSWER);
    let [p2p]: [String; 1] = serde_json::from_value(rpc(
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
