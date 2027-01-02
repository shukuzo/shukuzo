mod output;
mod pace;

use core::time::Duration;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, mpsc};
use std::{fs, thread};

use redb::ReadableDatabase as _;
use rustix::fs::{Mode, OFlags};
use rustix::process::Pid;
use rustix::pty::{self, OpenptFlags};
use shukuzo_core::block::Header;
use shukuzo_platform::testing;
use shukuzo_store::{ErrorKind, file};
use shukuzo_test_support::{runtime, spec};
use shukuzo_test_utils::wait;
use sp_core::{Encode as _, H256, Pair as _};
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::well_known_keys;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;

use crate::setup;

const LOOPBACK: &str = "--listen-addr=/ip4/127.0.0.1/tcp/0";

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_shukuzo"));
    let _ = command.env_remove("RUST_LOG").args(args);
    command
}

/// The output of `program` with `input` on its standard input, ended with its process group at `limit`.
pub(crate) fn collected(program: &mut Command, input: Option<&[u8]>, limit: Duration) -> Output {
    shukuzo_test_utils::process::output("the command finishes", program, limit, input).unwrap()
}

fn run(args: &[&str]) -> Output {
    let output = collected(&mut command(args), None, wait::START);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    output
}

/// The service command under the descriptor limit `limit`, as `node_with` runs it, serving from
/// the store at `base`; an accept failure is one of its lines.
fn limited(
    chain: &Path,
    base: &Path,
    limit: u32,
    connections: u32,
) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    let mut shell = Command::new("/bin/sh");
    let _ = shell.args([
        "-c",
        &format!("ulimit -n {limit}; exec \"$0\" \"$@\""),
        env!("CARGO_BIN_EXE_shukuzo"),
        "--log",
        "shukuzo_node::listener=debug",
        LOOPBACK,
    ]);
    let max_connections = format!("--rpc-max-connections={connections}");
    started(
        shell,
        chain,
        Some(base),
        &["--no-prometheus", "--flight-port=0", "--query-memory=1G", &max_connections],
    )
}

/// The first address after an announcement's `prefix`.
fn announcement<'a>(line: &'a str, prefix: &str) -> Option<&'a str> {
    line.split_once(prefix).and_then(|(_, addresses)| addresses.split(',').next())
}

/// The values a shell's table output shows, without its headers and row counts, which carry
/// timings.
fn values(text: &str) -> Vec<&str> {
    let mut values: Vec<_> =
        text.lines().map(str::trim).filter(|line| line.parse::<u32>().is_ok()).collect();
    values.sort_unstable();
    values.dedup();
    values
}

fn footers(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| {
            line.as_bytes().first().is_some_and(u8::is_ascii_digit)
                && line.contains(" row")
                && line.contains(" in ")
        })
        .collect()
}

fn shell(args: &[&str], input: &str) -> Output {
    let output = collected(
        command(&["query"]).env("TERM", "dumb").args(args),
        Some(input.as_bytes()),
        wait::START,
    );
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let text = core::str::from_utf8(&output.stdout).unwrap();
    assert!(!text.contains("shukuzo>") && !text.contains("...>"), "{text}");
    output
}

fn cost(line: &str) -> (u64, u64, Option<usize>) {
    let (blocks, rest) = line.split_once(" blocks read, ").unwrap();
    let (bytes, rest) = rest.split_once(" bytes fetched, ").unwrap();
    let peak = if rest == "memory unmeasured" {
        None
    } else {
        Some(rest.strip_suffix(" bytes held").unwrap().parse().unwrap())
    };
    (blocks.parse().unwrap(), bytes.parse().unwrap(), peak)
}

/// The v507 image's build-spec output and the selected runtime in both formats.
#[test]
fn built_in_specs_match_the_pinned_node() {
    for (chain, plain, raw) in [
        (
            "dev",
            "0ac06e9740cccda6caa996f958cb5b0fa902d7f6b80fdd7271143c7306ad36a4",
            "789db4e9040ceeb79dfe38590883614b7d90703091a96821b487b398ad90ddfb",
        ),
        (
            "local",
            "81b151dd98a36bec6f7e70f08b4d7204ed47c5c5db2272620f5133f757e43d36",
            "6f49d4079ab3a7f8f42b45ae161a2b6f1f83c5c35ce95a4bd32221d0c3cac296",
        ),
    ] {
        let mut build = command(&["build-spec", "--chain", chain, "--disable-default-bootnode"]);
        let _ = build.env_remove("SUBTENSOR_LOCALNET_RUNTIME_WASM");
        for expected in [plain, raw] {
            let output = collected(&mut build, None, wait::START);
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            assert_eq!(hex::encode(sp_crypto_hashing::sha2_256(&output.stdout)), expected);
            let _ = build.arg("--raw");
        }
    }
    let output = collected(
        command(&["build-spec", "--chain=dev", "--node-key", &"01".repeat(32)])
            .env_remove("SUBTENSOR_LOCALNET_RUNTIME_WASM"),
        None,
        wait::START,
    );
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(
        hex::encode(sp_crypto_hashing::sha2_256(&output.stdout)),
        "f09cbdc1f42a964906e59570f9bd46327ef8e6021247d1438eb34e3ce2aa9817"
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let wasm = directory.path().join("runtime.wasm");
    let version = runtime::version("generated", 1, 1, &[("Core", 4), ("GenesisBuilder", 1)]);
    let code = runtime::module(&[
        ("Core_version", version.encode()),
        ("GenesisBuilder_get_preset", Some(&b"{}"[..]).encode()),
        ("GenesisBuilder_build_state", Ok::<(), String>(()).encode()),
    ]);
    fs::write(&wasm, &code).unwrap();
    let mut build = command(&["build-spec", "--chain=dev", "--disable-default-bootnode"]);
    let _ = build.env("SUBTENSOR_LOCALNET_RUNTIME_WASM", wasm);
    for pointer in ["/genesis/runtimeGenesis/code", "/genesis/raw/top/0x3a636f6465"] {
        let output = collected(&mut build, None, wait::START);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let spec: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(spec.pointer(pointer).unwrap(), &format!("0x{}", hex::encode(&code)));
        let _ = build.arg("--raw");
    }
}

#[test]
fn purge_removes_the_stopped_store_and_history_but_keeps_keys() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path();
    let document = shukuzo_test_support::generated::document(&[]);
    let chain = base.join("spec.json");
    fs::write(&chain, &document).unwrap();
    let store = setup::store_directory(base, &document);
    let data = store.parent().unwrap();
    let args = ["--chain", chain.to_str().unwrap(), "-d", base.to_str().unwrap()];
    let invoke =
        |options: &[&str], answer| collected(command(options).args(args), answer, wait::START);
    let generate = ["key", "generate-node-key"];
    let mut generate_key = command(&generate);
    let _ = generate_key.arg("--chain").arg(base.join("absent.json")).arg("--bin");
    let stdout = collected(&mut generate_key, None, wait::START);
    assert!(stdout.status.success());
    assert_eq!(stdout.stdout.len(), 32);
    let existing = base.join("key");
    fs::write(&existing, [0; 65]).unwrap();
    let output = collected(generate_key.arg("--file").arg(&existing), None, wait::START);
    assert!(output.status.success() && output.stdout.is_empty());
    assert_eq!(fs::read(&existing).unwrap().len(), 32);
    let peer = invoke(&generate, None);
    assert!(peer.status.success(), "{}", String::from_utf8_lossy(&peer.stderr));
    let path = data.join("network/secret_ed25519");
    let secret = fs::read(&path).unwrap();
    assert_eq!(hex::decode(&secret).unwrap().len(), 32);
    assert!(!invoke(&generate, None).status.success());
    let insert = invoke(
        &["key", "insert", "--scheme", "Sr25519", "--key-type", "aura", "--suri", "//One"],
        None,
    );
    assert!(insert.status.success(), "{}", String::from_utf8_lossy(&insert.stderr));
    let key = sp_core::sr25519::Pair::from_string("//One", None).unwrap().public();
    let file = data.join("keystore").join(format!("{}{}", hex::encode(b"aura"), hex::encode(key)));
    fs::create_dir_all(&store).unwrap();
    let lock = fs::File::open(&store).unwrap();
    lock.try_lock().unwrap();
    let history = data.join("history");
    fs::create_dir_all(history.join("received")).unwrap();
    let busy = invoke(&["purge-chain", "-y"], None);
    assert!(!busy.status.success());
    assert!(
        String::from_utf8_lossy(&busy.stderr).contains("the store is in use by a running node")
    );
    drop(lock);
    assert!(invoke(&["purge-chain"], Some(b"n\n")).status.success());
    assert!(store.exists() && history.exists());
    assert!(invoke(&["purge-chain", "-y"], None).status.success());
    assert!(!store.exists() && !history.exists());
    assert_eq!(fs::read(path).unwrap(), secret);
    assert_eq!(fs::read_to_string(file).unwrap(), r#""//One""#);
}

#[test]
fn binary_commands() {
    let directory = shukuzo_test_utils::directory::scratch();
    let setup::Generated { document, headers } = setup::blocks(29, 31);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("store");
    let (store, _) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&setup::store_directory(base, document), document, 32)
    });
    drop(store);
    {
        let store = setup::store(&setup::store_directory(&base, &document), &document, 32);
        assert_eq!(store.head(), Some((31, headers[2].hash())));
        assert!(store.boundary().unwrap().is_none());
        for block in &headers {
            assert_eq!(
                store.finalized(Some(&BlockId::Number(block.number))).unwrap().unwrap().header(),
                block
            );
            assert_eq!(
                store.finalized(Some(&BlockId::Hash(block.hash()))).unwrap().unwrap().header(),
                block
            );
        }
        assert!(matches!(
            store.finalized(Some(&BlockId::Hash(H256::zero()))),
            Err(error) if error.kind() == ErrorKind::Unavailable && matches!(&error, shukuzo_store::StoreError::UnknownBlock { hash } if *hash == H256::zero())
        ));
        assert!(matches!(
            store.finalized(Some(&BlockId::Number(32))),
            Err(error) if error.kind() == ErrorKind::Unavailable && matches!(error, shukuzo_store::StoreError::MissingHistory { block: 32 })
        ));
        // reason: block files hold headers, which peers take by gap sync, so only the merkle
        // files are listed.
        let files = store.files(Some(Vec::new()).as_deref(), 29, 32).unwrap();
        assert_eq!(
            files
                .iter()
                .map(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| (
                    kind.clone(),
                    *from
                ))
                .collect::<Vec<_>>(),
            [
                (file::Kind::Chain(file::Chain::Merkle), 29),
                (file::Kind::Chain(file::Chain::Merkle), 30)
            ]
        );
        assert!(shukuzo_store::testing::close_gap_blocks(&store, 29..=31).unwrap());
    }
    let (process, lines) = node_with(&chain, Some(&base), &["--no-prometheus"], 32);
    let [_, flight] = announced(&lines);
    let query_args = [
        "query",
        "--connect",
        flight.as_str(),
        "--format",
        "json",
        "SELECT value FROM \"Public\".\"Item\"",
    ];
    let output = run(&[&["query", "--log=shukuzo::query=debug"][..], &query_args[1..]].concat());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!([{"value":30}])
    );
    let errors = String::from_utf8(output.stderr).unwrap();
    let [query, measured] = &errors.lines().collect::<Vec<_>>()[..] else {
        panic!("one event and one cost: {errors}");
    };
    assert!(query.contains(" Debug shukuzo::query: Query finished status=\""), "{query}");
    assert!(
        query
            .contains(&format!(r#"\"head\":{{\"number\":31,\"hash\":\"{:x}\""#, headers[2].hash())),
        "{query}"
    );
    let plain = run(&query_args);
    assert_eq!(plain.stdout, output.stdout);
    let (blocks, bytes, peak) = cost(measured);
    assert!(peak.is_some_and(|bytes| bytes < 4 << 20), "unexpected peak: {peak:?}");
    let check_cost = |line: &str| {
        let (got_blocks, got_bytes, got_peak) = cost(line);
        assert_eq!((got_blocks, got_bytes), (blocks, bytes), "{line}");
        assert!(got_peak.is_some_and(|bytes| bytes < 4 << 20), "unexpected peak: {got_peak:?}");
    };
    let plain_stderr = String::from_utf8(plain.stderr).unwrap();
    check_cost(plain_stderr.strip_suffix('\n').unwrap());
    for format in ["table", "csv", "json", "parquet"] {
        let path = directory.path().join(format);
        let saved = run(&[
            "query",
            "--connect",
            &flight,
            "--format",
            format,
            "--output",
            path.to_str().unwrap(),
            query_args[5],
        ]);
        let saved_stderr = String::from_utf8(saved.stderr).unwrap();
        let saved_line = saved_stderr.strip_suffix('\n').unwrap();
        check_cost(saved_line);
        assert_eq!(saved.stdout, Vec::<u8>::new());
        let file = fs::read(path).unwrap();
        assert_ne!(file, Vec::<u8>::new());
        assert!(!file.windows(saved_line.len()).any(|part| part == saved_line.as_bytes()));
    }
    let input = format!(
        "\\at 29\nSELECT value FROM \"Public\".\"Item\";\n\\at {:#x}\nSELECT value FROM \"Public\".\"Item\";\n\\head\nSELECT value FROM \"Public\".\"Item\";\n\\quit\n",
        headers[1].hash()
    );
    let output = run(&[
        "query",
        "--connect",
        &flight,
        "--format",
        "json",
        "SELECT CAST(value AS DECIMAL(5,-2)) = 100 AS matches FROM \"Public\".\"Item\"",
    ]);
    let rows: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rows, serde_json::json!([{"matches": false}]));
    let output =
        run(&["query", "--connect", &flight, "SELECT value / 1e9 AS tao FROM \"Public\".\"Item\""]);
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("0.0000000300000000"), "{text}");
    let output = run(&[
        "query",
        "--connect",
        &flight,
        "--format",
        "json",
        "SELECT string_agg('x', '') AS value FROM generate_series(1, 5242880)",
    ]);
    let errors = String::from_utf8(output.stderr).unwrap();
    let (blocks, bytes, peak) = cost(errors.strip_suffix('\n').unwrap());
    assert_eq!((blocks, bytes), (0, 0));
    assert!(peak >= Some(5 << 20));
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let value = value[0]["value"].as_str().unwrap();
    assert_eq!(value.len(), 5 << 20);
    assert!(value.bytes().all(|byte| byte == b'x'));
    let pair = shell(&["--connect", &flight, "--log=h2::client=debug"], "SELECT 1; SELECT 2;");
    assert_eq!(values(core::str::from_utf8(&pair.stdout).unwrap()), ["1", "2"]);
    let log = core::str::from_utf8(&pair.stderr).unwrap();
    assert_eq!(log.matches("client connection bound").count(), 1, "{log}");
    let output = shell(&["--connect", &flight], &input);
    let text = String::from_utf8(output.stdout).unwrap();
    // reason: block 29 is the bootstrap block, so the state typing it is not kept.
    let errors = String::from_utf8(output.stderr).unwrap();
    assert!(values(&text) == ["20", "30"], "{text}; {errors}");
    assert_eq!(footers(&text).len(), 2, "{text}");
    assert!(!text.contains("Success.") && !text.contains("Incomplete."), "{text}");
    let [refusal, old, latest] = &errors.lines().collect::<Vec<_>>()[..] else {
        panic!("one refusal and two costs: {errors}");
    };
    assert!(!refusal.contains("bytes held"));
    assert!(cost(old).2.is_some_and(|bytes| bytes > 0));
    check_cost(latest);
    assert_eq!(*refusal, "declarations: no history is kept at block 29");
    assert!(!errors.contains("Tonic error") && !errors.contains("code:"), "{errors}");
    assert!(process.stop("-INT", wait::STOP).success());
}

/// A query with no node on its address names the address it tried and what to do.
#[test]
fn a_query_without_a_node_names_the_address() {
    let args = ["query", "--connect", "http://127.0.0.1:1"];
    let refusal = "no node answers at 127.0.0.1:1. Start the node, or name another with --connect.";
    for output in [
        collected(command(&args).arg("SELECT 1"), None, wait::START),
        collected(&mut command(&args), Some(b"SELECT 1; SELECT 2;\n"), wait::START),
    ] {
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(output.stdout.is_empty(), "{}", String::from_utf8_lossy(&output.stdout));
        assert_eq!(stderr.matches(refusal).count(), 1, "{stderr}");
    }
}

/// Both clients reach a node through a proxy that adds TLS on one address, and refuse the proxy
/// whose certificate no root of theirs signed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_reach_a_node_through_tls() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let base = directory.path().join("base");
    let (process, lines) =
        node_with(&chain, Some(&base), &["--no-prometheus", "--rpc-cors", "all"], 32);
    let [rpc, flight] = announced(&lines);
    let flight = String::from(flight.strip_prefix("http://").unwrap());
    let [certificate, stranger] =
        [(); 2].map(|()| rcgen::generate_simple_self_signed([String::from("localhost")]).unwrap());
    let [trusted, foreign] =
        [("trusted.pem", &certificate), ("foreign.pem", &stranger)].map(|(name, certificate)| {
            let path = directory.path().join(name);
            fs::write(&path, certificate.cert.pem()).unwrap();
            path
        });
    let key = PrivatePkcs8KeyDer::from(certificate.key_pair.serialize_der());
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.cert.der().clone()], key.into())
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("localhost:{}", listener.local_addr().unwrap().port());
    let proxy = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            // reason: a client that refuses the certificate ends its handshake.
            let Ok(mut client) = acceptor.accept(socket).await else { continue };
            let is_flight = client.get_ref().1.alpn_protocol() == Some(b"h2");
            let node = if is_flight { &flight } else { &rpc };
            let mut node = tokio::net::TcpStream::connect(node).await.unwrap();
            drop(tokio::spawn(async move {
                tokio::io::copy_bidirectional(&mut client, &mut node).await
            }));
        }
    });
    let uri = format!("https://{address}");
    let through = |roots: &Path, args: &[&str]| {
        let mut client = command(args);
        let _ = client.args(["--connect", &uri]).env("SSL_CERT_FILE", roots);
        let output = collected(&mut client, None, wait::START);
        let [text, errors] =
            [output.stdout, output.stderr].map(|bytes| String::from_utf8(bytes).unwrap());
        (output.status.success(), text, errors)
    };
    let (succeeded, text, errors) = through(&trusted, &["query", "SELECT 41 + 1"]);
    assert!(succeeded && values(&text) == ["42"], "{text}{errors}");
    let (succeeded, text, errors) = through(&trusted, &["status"]);
    assert!(succeeded && text.contains(&uri), "{text}{errors}");
    let cause = "invalid peer certificate: BadSignature";
    let (succeeded, _, errors) = through(&foreign, &["query", "SELECT 1"]);
    let refusal = format!("no secure connection to {address}: transport error: {cause}");
    assert!(!succeeded && errors.contains(&refusal), "{errors}");
    let (succeeded, _, errors) = through(&foreign, &["status"]);
    assert!(!succeeded && errors.contains(cause), "{errors}");
    proxy.abort();
    assert!(process.stop("-INT", wait::STOP).success());
}

/// A node that ends while its answer streams leaves the query with a failure that says so.
#[test]
fn a_query_whose_node_ends_mid_answer_says_so() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let base = directory.path().join("base");
    let (node, lines) = node_with(&chain, Some(&base), &["--no-prometheus"], 32);
    let [_, flight] = announced(&lines);
    let stdout = directory.path().join("stdout");
    let stderr = directory.path().join("stderr");
    // reason: the endless query is killed and reaped if an assertion below fails.
    let mut query = Running::new(
        command(&[
            "query",
            "--connect",
            &flight,
            "SELECT value FROM generate_series(1, 100000000000) AS t(value)",
        ])
        .stdin(Stdio::null())
        .stdout(fs::File::create(&stdout).unwrap())
        .stderr(fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap(),
    );
    wait::until(
        "the answer streams",
        Duration::from_secs(30),
        || format!("no rows in {}", stdout.display()),
        || {
            assert!(
                query.0.as_mut().unwrap().try_wait().unwrap().is_none(),
                "query ended before its answer streamed"
            );
            fs::metadata(&stdout).unwrap().len() > 0
        },
    );
    assert!(!node.stop("-KILL", wait::STOP).success());
    let status = wait::exit(query.0.as_mut().unwrap(), wait::STOP);
    query.0 = None;
    assert_eq!(status.code(), Some(1));
    let stderr = fs::read_to_string(stderr).unwrap();
    assert!(
        stderr.contains(
            "Error the node closed the connection before the answer ended. (exit status 1)"
        ),
        "{stderr}"
    );
}

/// At a terminal a statement that SIGINT stops leaves the shell at its block, and the up arrow
/// brings back what ran.
#[test]
fn a_shell_outlives_a_stopped_statement() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("store");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&setup::store_directory(base, document), document, 32)
    });
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &generated.document).unwrap();
    drop(store);
    let (node, lines) = node_with(&chain, Some(&base), &["--no-prometheus"], 32);
    let [_, flight] = announced(&lines);
    let tables = shell(&["--connect", &flight], "\\tables ic.it\n\\tables ic.i%x\n");
    let tables = String::from_utf8(tables.stdout).unwrap();
    let named: Vec<_> = tables.lines().filter(|line| line.contains("VIEW")).collect();
    assert!(!named.is_empty(), "{tables}");
    assert!(named.iter().all(|line| line.contains("Public") && line.contains("Item")), "{tables}");
    let flags = OFlags::RDWR | OFlags::NOCTTY;
    let terminal = pty::openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    pty::grantpt(&terminal).unwrap();
    pty::unlockpt(&terminal).unwrap();
    let name = pty::ptsname(&terminal, Vec::new()).unwrap();
    let side = fs::File::from(rustix::fs::open(name, flags, Mode::empty()).unwrap());
    let mut shell = Running::new(
        command(&["query", "--connect", &flight])
            .env("TERM", "xterm")
            .stdin(side.try_clone().unwrap())
            .stdout(side.try_clone().unwrap())
            .stderr(side)
            .spawn()
            .unwrap(),
    );
    let mut terminal = fs::File::from(terminal);
    let mut output = terminal.try_clone().unwrap();
    // reason: the terminal is read only as the test asks, so an endless answer blocks the shell.
    let (send, shown) = mpsc::sync_channel(0);
    shell.1 = Some(thread::spawn(move || {
        let mut part = [0; 4096];
        // Bound: the terminal's reads end with the shell that holds its other side.
        while let Ok(length @ 1..) = output.read(&mut part) {
            let _ = send.send(part[..length].to_vec());
        }
    }));
    let mut text = Vec::new();
    let mut after = |expected: &str| {
        let deadline = wait::Deadline::new(wait::START);
        // Bound: the deadline ends the wait for the text.
        loop {
            let found = text.windows(expected.len()).position(|part| part == expected.as_bytes());
            if let Some(start) = found {
                drop(text.drain(..start + expected.len()));
                return;
            }
            match shown.recv_timeout(deadline.remaining()) {
                Ok(part) => text.extend(part),
                Err(error) => {
                    panic!("no {expected:?}: {error}: {}", String::from_utf8_lossy(&text))
                }
            }
        }
    };
    after("shukuzo> ");
    terminal.write_all(b"\\at 30\r").unwrap();
    after("shukuzo> ");
    let endless = b"SELECT value FROM generate_series(1, 100000000000) AS t(value);\r";
    terminal.write_all(endless).unwrap();
    after("value\r\n");
    for _ in 0..2 {
        let interrupted =
            Command::new("/bin/kill").args(["-INT", &shell.id().to_string()]).status().unwrap();
        assert!(interrupted.success());
    }
    after("the statement was stopped");
    terminal
        .write_all(b"SELECT 'at ' || max(block) AS pin FROM blocks WHERE block > 28;\r")
        .unwrap();
    after("at 30");
    terminal.write_all(b"\x1B[A\r").unwrap();
    after("at 30");
    terminal.write_all(b"\\quit\r").unwrap();
    // reason: the shell's next prompt waits until the terminal has read all before it.
    drop(shown);
    let status = wait::exit(shell.0.as_mut().unwrap(), wait::STOP);
    shell.0 = None;
    assert!(status.success());
    assert!(node.stop("-INT", wait::STOP).success());
}

/// A limit below what the memory plan and store need beside the node's other descriptors.
const REFUSED: u32 = 96;
/// An open-file limit above the store's and memory plan's reserved descriptors on any host.
const SUFFICIENT_DESCRIPTORS: u32 = 4200;
/// Explicit connection cap exercised under `SUFFICIENT_DESCRIPTORS`.
const TEST_CONNECTIONS: u32 = 64;

/// Hard open-file limits below the memory plan's reserved descriptors or below the requested
/// `--rpc-max-connections` refuse startup with itemized counts; once started within the plan,
/// saturating the connection cap does not end the node or its serving child.
#[test]
fn accept_errors_do_not_end_service() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("store");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&setup::store_directory(base, document), document, 32)
    });
    let document = &generated.document;
    let chain = directory.path().join("chain.json");
    fs::write(&chain, document).unwrap();
    drop(store);
    for (nofile, asked) in [(REFUSED, REFUSED), (SUFFICIENT_DESCRIPTORS, SUFFICIENT_DESCRIPTORS)] {
        let (_refused, lines) = limited(&chain, &base, nofile, asked);
        let deadline = wait::Deadline::new(wait::START);
        let mut seen = Vec::new();
        while !seen.last().is_some_and(|line: &String| line.contains(" Error ")) {
            seen.push(line(&lines, &deadline, "the descriptor refusal", &seen));
        }
        let refusal = seen.last().unwrap();
        assert!(
            refusal.contains(&format!(
                "{asked} connections do not fit the open-file limit of {nofile}"
            )) && refusal.contains("raise LimitNOFILE or lower --rpc-max-connections"),
            "{refusal}"
        );
    }
    let _ = fdlimit::raise_fd_limit().unwrap();
    let (mut process, lines) = limited(&chain, &base, SUFFICIENT_DESCRIPTORS, TEST_CONNECTIONS);
    let [rpc, flight_address] = announcements(
        &lines,
        [" Running JSON-RPC server: addr=", " Running Flight SQL server: addr="],
    );
    let flight = format!("http://{flight_address}");
    let _ = run(&["query", "--connect", &flight, "--format", "json", "SELECT 1 AS value"]);
    let (serving, _) = serving_child(process.id());
    let upgrade = format!(
        "GET / HTTP/1.1\r\nHost: {rpc}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    let mut held = Vec::new();
    for _ in 0..(TEST_CONNECTIONS * 2) {
        // The node resets a connection past its limit, which can end the connect.
        let Ok(mut session) = TcpStream::connect(&rpc) else { continue };
        let _ = session.write_all(upgrade.as_bytes());
        held.push(session);
    }
    held.extend(TcpStream::connect(&flight_address));
    assert!(
        process.0.as_mut().unwrap().try_wait().unwrap().is_none(),
        "connection saturation ended the service"
    );
    drop(held);
    wait::until(
        "RPC service recovery after connection release",
        wait::ANSWER,
        || format!("JSON-RPC at {rpc} did not accept requests after releasing held connections"),
        || try_rpc(&rpc, "system_health", serde_json::json!([]), Duration::from_secs(1)).is_ok(),
    );
    let current_children = testing::children(process.id());
    assert!(
        current_children.contains(&serving),
        "serving child exited during descriptor exhaustion: serving={serving:?}, after={current_children:?}"
    );
    let output = run(&["query", "--connect", &flight, "--format", "json", "SELECT 30 AS value"]);
    let errors = String::from_utf8(output.stderr).unwrap();
    let (blocks, bytes, peak) = cost(errors.strip_suffix('\n').unwrap());
    assert_eq!((blocks, bytes), (0, 0));
    assert!(peak.is_some_and(|bytes| bytes < 4 << 20), "unexpected peak: {peak:?}");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!([{"value":30}])
    );
    assert!(process.stop("-INT", wait::STOP).success());
}

#[test]
fn read_only_commands_create_nothing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = setup::blocks(29, 31).document;
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("absent");
    let expected_store = setup::store_directory(&base, &document);
    let missing_store = format!(
        "no store at {}; pass the --base-path and --chain the node runs with",
        expected_store.display()
    );
    let chain = chain.to_str().unwrap();
    let base_path = base.to_str().unwrap();
    let output = directory.path().join("proof");
    let output = output.to_str().unwrap();
    for args in [
        vec![
            "prove",
            "--chain",
            chain,
            "--base-path",
            base_path,
            "--at",
            "0",
            "--key",
            "0x00",
            "--output",
            output,
        ],
        vec!["check-store", "--chain", chain, "--base-path", base_path],
    ] {
        let result = collected(command(args.as_slice()).stdin(Stdio::null()), None, wait::START);
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success(), "{args:?}");
        assert!(stderr.contains(missing_store.as_str()), "{args:?}: {stderr}");
        assert!(!base.exists(), "{args:?} created {}", base.display());
        assert!(!Path::new(output).exists(), "{args:?}");
    }
}

/// A pruning mode the existing store cannot change to is refused before the executor cache is
/// written.
#[test]
fn a_refused_pruning_change_writes_no_executor_cache() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    let (store, generated) = setup::native(&base, 61, 95, windowed);
    drop(store);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &generated.document).unwrap();
    let executor = Path::new(&setup::store_directory(&base, &generated.document))
        .parent()
        .unwrap()
        .join("executor");
    assert!(!executor.exists());
    let output = collected(
        &mut command(&[
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--state-pruning",
            "archive-canonical",
            "--no-prometheus",
            LOOPBACK,
            "--reserved-only",
            "--rpc-port=0",
            "--flight-port=0",
        ]),
        None,
        wait::START,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("omit --state-pruning or give it a number of blocks"), "{stderr}");
    assert!(!executor.exists(), "{stderr}");
}

#[test]
fn readers_use_the_recorded_blocks_per_file_without_a_flag() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("store");
    let (store, generated) = setup::native(&base, 61, 95, |base, document| {
        setup::store(&setup::store_directory(base, document), document, 64)
    });
    let blocks_per_file = store.chain().blocks_per_file();
    assert_eq!(blocks_per_file, 64);
    assert!(
        store.capture().unwrap().records().any(
            |shukuzo_store::testing::RecordEntry { kind, from, record: _ }| *kind
                == file::Kind::Chain(file::Chain::Merkle)
                && from >= blocks_per_file
        ),
        "the open range holds segments"
    );
    let head = store.head().unwrap().0.to_string();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, generated.document).unwrap();
    drop(store);
    let proof = directory.path().join("proof");
    let prove =
        ["prove", "--at", head.as_str(), "--key", "0x00", "--output", proof.to_str().unwrap()];
    let output = collected(
        command(&prove).arg("--chain").arg(&chain).arg("--base-path").arg(&base),
        None,
        wait::START,
    );
    assert!(output.status.success(), "{prove:?}: {}", String::from_utf8_lossy(&output.stderr));
    assert!(proof.is_file());
    // reason: the readers take no file range length: each reads the one the store recorded.
    let refused = collected(
        command(&prove)
            .arg("--chain")
            .arg(&chain)
            .arg("--base-path")
            .arg(&base)
            .args(["--blocks-per-file", "4096"]),
        None,
        wait::START,
    );
    assert_eq!(refused.status.code(), Some(2));
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(error.contains("unexpected argument '--blocks-per-file' found"), "{error}");
}

#[test]
fn version_names_the_package() {
    let version = run(&["--version"]);
    assert_eq!(
        String::from_utf8(version.stdout).unwrap(),
        format!("shukuzo {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn usage_errors_exit_two_without_creating_a_store() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    let base_arg = base.to_str().unwrap();
    for (args, expected) in [
        (
            &["-d", base_arg, "--history-executions", "1"][..],
            "unexpected argument '--history-executions' found",
        ),
        (
            &["-d", base_arg, "--history-executions=1"][..],
            "unexpected argument '--history-executions' found",
        ),
        (&["-d", base_arg, "--log", "shukuzo=invalid"][..], "invalid value 'shukuzo=invalid'"),
        (
            &["-d", base_arg, "--port", "1", "--listen-addr", "/ip4/127.0.0.1/tcp/0/ws"][..],
            "--port and --listen-addr exclude each other",
        ),
    ] {
        let output = collected(&mut command(args), None, wait::START);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{args:?}: {error}");
        assert!(!base.join("chains").exists(), "{args:?} created chains");
    }
    for (option, action) in [
        ("--wasm-runtime-overrides", "Shukuzo runs the chain's own code"),
        ("--experimental-rpc-endpoint", "Shukuzo serves JSON-RPC at --rpc-port"),
        ("--password-interactive", "Shukuzo asks for no password at a prompt"),
    ] {
        for log in [&[][..], &["--log", "off"]] {
            let argument = if option == "--password-interactive" {
                String::from(option)
            } else {
                format!("{option}=private-value")
            };
            let output = collected(
                command(&["--base-path", base_arg, "--no-prometheus"]).args(log).arg(&argument),
                None,
                wait::START,
            );
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(output.status.code(), Some(2), "{stderr}");
            let first = stderr.lines().next().unwrap();
            assert!(first.starts_with(&format!("error: {option}: ")), "{stderr}");
            assert!(first.contains(action), "{stderr}");
            assert!(!stderr.contains("private-value"), "{stderr}");
            assert!(output.stdout.is_empty(), "{stderr}");
            assert!(!base.exists());
        }
    }
    let chain = generated_chain(directory.path());
    let output = collected(
        &mut command(&[
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base_arg,
            "--state-pruning",
            "0",
            "--no-prometheus",
            "--port",
            "0",
            "--rpc-port",
            "0",
            "--flight-port",
            "0",
        ]),
        None,
        wait::START,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("error: invalid value '0' for --state-pruning: expected archive-canonical, archive or a positive number"), "{stderr}");
    assert!(!base.exists(), "a refused start wrote {}", base.display());
}

#[test]
fn interrupts_fail_and_recover() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("store");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&setup::store_directory(base, document), document, 32)
    });
    let document = &generated.document;
    let chain = directory.path().join("chain.json");
    fs::write(&chain, document).unwrap();
    drop(store);
    let (node, lines) = node_with(&chain, Some(&base), &["--no-prometheus"], 32);
    let [_, flight] = announced(&lines);
    let outputs = directory.path().join("outputs");
    fs::create_dir(&outputs).unwrap();
    let destination = outputs.join("result.parquet");
    let query = |sql: &str| {
        let mut query = command(&["query"]);
        let _ = query.args([
            "--connect",
            flight.as_str(),
            "--format",
            "parquet",
            "--output",
            destination.to_str().unwrap(),
            sql,
        ]);
        query
    };
    for signals in [&["-INT"][..], &["-TERM"], &["-INT", "-INT"]] {
        // reason: the endless query is killed and reaped if an assertion below fails.
        let mut child = Running::new(
            query("SELECT value FROM generate_series(1, 100000000000) AS t(value)")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        wait::until(
            "the query's witness",
            Duration::from_secs(30),
            || format!("no query output in {outputs:?}"),
            || {
                assert!(
                    child.0.as_mut().unwrap().try_wait().unwrap().is_none(),
                    "query ended before its witness"
                );
                fs::read_dir(&outputs).unwrap().next().is_some()
            },
        );
        for signal in signals {
            assert!(
                Command::new("/bin/kill")
                    .args([*signal, &child.id().to_string()])
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let status = wait::exit(child.0.as_mut().unwrap(), Duration::from_secs(15));
        assert_eq!(status.code(), Some(130), "{signals:?}");
        assert_eq!(fs::read_dir(&outputs).unwrap().count(), 0, "{signals:?} left output");
    }
    let output = collected(&mut query("SELECT 7 AS value"), None, wait::START);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(destination.exists());
    assert!(node.stop("-INT", wait::STOP).success());
}

/// The serving process of `node` and its thread count.
fn serving_child(node: Pid) -> (Pid, usize) {
    let mut best = None;
    for pid in testing::children(node) {
        let count = testing::threads(pid);
        if best.is_none_or(|(_, most)| count > most) {
            best = Some((pid, count));
        }
    }
    let (pid, count) = best.expect("the node has a serving process");
    assert!(count > 1, "the serving process has worker threads");
    (pid, count)
}

/// The BLS host functions compute on Rayon's global pool, which the serving process starts and
/// counts with its other threads, so no call has to start it above the memory limit.
#[test]
fn a_runtime_call_multiplies_points_in_the_serving_process() {
    let version =
        runtime::version("points", 1, 1, &[("Core", 5), ("Metadata", 1), ("GrandpaApi", 3)]);
    let authority: sp_consensus_grandpa::AuthorityId =
        sp_core::ed25519::Public::from_raw([1; 32]).into();
    let mut data = runtime::Segment::default();
    let functions = data.exports(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata", runtime::empty_metadata().encode().encode()),
        ("GrandpaApi_grandpa_authorities", vec![(authority, 1_u64)].encode()),
    ]);
    // Two uncompressed points at infinity and two nonzero scalars.
    let mut points = [0; 200];
    points[0] = 2;
    points[103] = 64;
    points[199] = 64;
    let mut scalars = [0; 72];
    scalars[0] = 2;
    scalars[8] = 1;
    scalars[40] = 2;
    let (points, scalars) = (data.put(&points), data.put(&scalars));
    let code = data.module(
        r#"(import "env" "ext_host_calls_bls12_381_msm_g1_version_1"
            (func $msm (param i64 i64) (result i64)))"#,
        &format!(
            r#"{functions} (func (export "Test_msm") (param i32 i32) (result i64)
                (call $msm (i64.const {points}) (i64.const {scalars})))"#
        ),
    );
    let top = vec![(well_known_keys::CODE.to_vec(), code)];
    let root = BlakeTwo256::trie_root(top.clone(), sp_storage::StateVersion::V1);
    let genesis = shukuzo_test_support::history::header(0, H256::zero(), root);
    let document = spec::document("points", top, &[spec::fork(0, (genesis.hash(), 0))]);
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, serde_json::to_vec(&document).unwrap()).unwrap();
    let base = directory.path().join("store");
    let arguments = ["--no-prometheus", "--query-memory=1G"];
    let (node, lines) = node_with(&chain, Some(&base), &arguments, 32);
    let [address, _] = announced(&lines);
    let (serving, before) = serving_child(node.id());
    let sum = rpc(&address, "state_call", serde_json::json!(["Test_msm", "0x"]), wait::START);
    assert!(sum.as_str().unwrap().starts_with("0x00"), "{sum}");
    assert_eq!(testing::threads(serving), before);
    assert!(node.stop("-INT", wait::STOP).success());
}

/// A chain finalized from genesis whose genesis holds only Subtensor's spec-447 code, a recorded
/// Finney vector, whose metadata declares its runtime APIs, and its genesis hash.
static EXECUTING_CHAIN: std::sync::LazyLock<(Vec<u8>, H256)> = std::sync::LazyLock::new(|| {
    let (code, version, root) = crate::support::subtensor();
    let top = vec![(well_known_keys::CODE.to_vec(), code.clone())];
    let genesis = Header {
        number: 0,
        parent_hash: H256::zero(),
        state_root: *root,
        extrinsics_root: BlakeTwo256::trie_root(Vec::new(), *version),
        digest: Default::default(),
    };
    let document = spec::document("executing", top, &[spec::fork(0, (genesis.hash(), 0))]);
    (serde_json::to_vec(&document).unwrap(), genesis.hash())
});

/// A running service command, killed when dropped unless `stop` reaped it, so a failing test
/// leaves no process.
pub(crate) struct Running(pub Option<Child>, pub Option<thread::JoinHandle<()>>);

impl Drop for Running {
    fn drop(&mut self) {
        let panicking = thread::panicking();
        let child = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            if let Some(mut child) = self.0.take() {
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "a child that already exited needs no kill"
                )]
                let _: std::io::Result<()> = child.kill();
                let _ = wait::exit(&mut child, wait::STOP);
            }
        }));
        let reader = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            if let Some(reader) = self.1.take() {
                wait::joined("the process's log reader ends", reader).unwrap();
            }
        }));
        // reason: cleanup errors cannot replace the assertion already unwinding this owner.
        if !panicking {
            if let Err(panic) = child {
                std::panic::resume_unwind(panic);
            }
            if let Err(panic) = reader {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

impl Running {
    /// The process's id.
    pub(crate) fn id(&self) -> Pid {
        Pid::from_child(self.0.as_ref().unwrap())
    }

    /// Stops the process with `signal`, as an operator does, and returns its exit status.
    pub(crate) fn stop(mut self, signal: &str, limit: Duration) -> std::process::ExitStatus {
        assert!(
            Command::new("/bin/kill")
                .args([signal, &self.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        let status = wait::exit(self.0.as_mut().unwrap(), limit);
        self.0 = None;
        if let Some(reader) = self.1.take() {
            wait::joined("the stopped process's log reader ends", reader).unwrap();
        }
        status
    }

    fn new(child: Child) -> Self {
        Self(Some(child), None)
    }
}

/// The service command over `chain` and the base path `base`, executing from genesis with every
/// listener on a free local port, and its standard error's lines.
fn node(chain: &Path, base: &Path) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    node_with(chain, Some(base), &["--no-prometheus"], 32)
}

/// The service command as `node` runs it, with `extra` arguments in place of `--no-prometheus`.
pub(crate) fn node_with(
    chain: &Path,
    base: Option<&Path>,
    extra: &[&str],
    blocks_per_file: u32,
) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    declare(chain, blocks_per_file);
    started(command(&["--flight-port=0", LOOPBACK]), chain, base, extra)
}

/// Declares in the chain file `chain` that a new store keeps files of `blocks_per_file` blocks and
/// that the chain is local, so a new store syncs in full from genesis: a test's network holds one
/// or two peers, fewer than warp sync waits for.
fn declare(chain: &Path, blocks_per_file: u32) {
    let document = spec::declaring_blocks_per_file(&fs::read(chain).unwrap(), blocks_per_file);
    let mut document: serde_json::Value = serde_json::from_slice(&document).unwrap();
    document["chainType"] = serde_json::json!("Local");
    fs::write(chain, serde_json::to_vec(&document).unwrap()).unwrap();
}

/// The service command `program` runs with its own P2P addresses. Only the
/// `--reserved-nodes` of `extra` are its peers: tests on one machine run nodes of the same
/// generated chain at once, and a node that found another would count it as a peer.
fn started(
    mut program: Command,
    chain: &Path,
    base: Option<&Path>,
    extra: &[&str],
) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    let _ = program.args(["--chain", chain.to_str().unwrap()]);
    if let Some(base) = base {
        let _ = program.arg("--base-path").arg(base);
    }
    let mut child = program
        .args(["--reserved-only", "--rpc-port", "0"])
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut running = Running::new(child);
    #[expect(
        clippy::disallowed_methods,
        reason = "the child's standard error is drained unbounded, so the child never blocks on a full pipe while the test reads lines at its own pace."
    )]
    let (sender, receiver) = mpsc::channel();
    #[expect(
        clippy::disallowed_methods,
        reason = "the process owns and joins its blocking standard-error reader"
    )]
    let reader = thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            let ended = line.is_err();
            if sender.send(line).is_err() || ended {
                break;
            }
        }
    });
    running.1 = Some(reader);
    (running, receiver)
}

/// The next line of the bounded condition; a closed channel exposes the process's end.
pub(crate) fn line(
    lines: &mpsc::Receiver<std::io::Result<String>>,
    deadline: &wait::Deadline,
    what: &str,
    seen: &[String],
) -> String {
    match wait::received(what, deadline, || format!("lines read: {seen:?}"), lines) {
        Ok(line) => line,
        Err(error) => panic!(
            "the process log failed while waiting until {what}: {error}; lines read: {seen:?}"
        ),
    }
}

/// The JSON-RPC and Flight SQL addresses `lines` announce within `wait::START`.
fn announced(lines: &mpsc::Receiver<std::io::Result<String>>) -> [String; 2] {
    let [rpc, flight] = announcements(
        lines,
        [" Running JSON-RPC server: addr=", " Running Flight SQL server: addr="],
    );
    [rpc, format!("http://{flight}")]
}

/// The first raw address of each of `prefixes`, in their order, after each listener is announced.
pub(crate) fn announcements<const N: usize>(
    lines: &mpsc::Receiver<std::io::Result<String>>,
    prefixes: [&str; N],
) -> [String; N] {
    every_address(lines, prefixes).map(|mut addresses| addresses.swap_remove(0))
}

/// Every raw address of each of `prefixes`, in their order, after each listener is announced.
pub(crate) fn every_address<const N: usize>(
    lines: &mpsc::Receiver<std::io::Result<String>>,
    prefixes: [&str; N],
) -> [Vec<String>; N] {
    every_address_before(lines, prefixes, wait::Deadline::new(wait::START))
}

fn every_address_before<const N: usize>(
    lines: &mpsc::Receiver<std::io::Result<String>>,
    prefixes: [&str; N],
    deadline: wait::Deadline,
) -> [Vec<String>; N] {
    let mut found = prefixes.map(|_| None);
    let mut seen = Vec::new();
    while found.iter().any(Option::is_none) {
        assert!(
            !deadline.remaining().is_zero(),
            "server announcements missed their deadline: {seen:?}"
        );
        let line = line(lines, &deadline, "server announcement", &seen);
        for (prefix, found) in prefixes.iter().zip(&mut found) {
            if let Some((_, addresses)) = line.split_once(prefix) {
                *found = Some(addresses.split_terminator(',').map(str::to_owned).collect());
            }
        }
        seen.push(line);
    }
    found.map(Option::unwrap)
}

/// Sends a JSON-RPC request to `address` within `limit`, returning its `"result"` field.
fn try_rpc(
    address: &str,
    method: &str,
    params: serde_json::Value,
    limit: Duration,
) -> Result<serde_json::Value, String> {
    let body = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        .to_string();
    let address: core::net::SocketAddr = address.parse().unwrap();
    let deadline = wait::Deadline::new(limit);
    let mut stream =
        TcpStream::connect_timeout(&address, deadline.remaining()).map_err(|error| {
            format!("{method} at {address} within {limit:?}: {error}; request {body}")
        })?;
    let request = format!(
        "POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    deadline
        .write(
            &format!("{method} at {address} request is written"),
            &mut stream,
            request.as_bytes(),
        )
        .map_err(|error| format!("{method} at {address}: {error}"))?;
    let mut received = Vec::new();
    loop {
        let mut bytes = [0; 4096];
        let count = deadline
            .read(
                &format!("{method} at {address} response completes"),
                &mut stream,
                &mut bytes,
                || {
                    format!(
                        "{} response bytes received for {body}; bound {limit:?}",
                        received.len()
                    )
                },
            )
            .map_err(|error| {
                format!(
                    "{method} at {address} within {limit:?}: {error}; received {} bytes for {body}",
                    received.len()
                )
            })?;
        if count == 0 {
            break;
        }
        received.extend_from_slice(&bytes[..count]);
    }
    let response = String::from_utf8(received).map_err(|error| error.to_string())?;
    let (head, reply) = response.split_once("\r\n\r\n").ok_or_else(|| response.clone())?;
    if !head.starts_with("HTTP/1.1 200") {
        return Err(response);
    }
    let parsed: serde_json::Value =
        serde_json::from_str(reply).map_err(|error| format!("{error}: {response}"))?;
    parsed.get("result").cloned().ok_or(response)
}

/// The result of the JSON-RPC call `method` with `params` at `address`.
fn rpc(
    address: &str,
    method: &str,
    params: serde_json::Value,
    limit: Duration,
) -> serde_json::Value {
    try_rpc(address, method, params, limit).unwrap()
}
/// A busy requested address stops startup before the store opens, naming the listener and
/// address on IPv4 and IPv6 alike.
#[test]
fn bind_errors_name_the_listener() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port().to_string();
    // reason: a port held on one family alone refuses the listener on that family, and the node's
    // other addresses bind. Below the ephemeral range no other test is handed that port meanwhile.
    let hold = |held: &str, free: &str| {
        (20_000_u16..32_768)
            .filter_map(|port| std::net::TcpListener::bind((held, port)).ok())
            .find(|held| {
                std::net::TcpListener::bind((free, held.local_addr().unwrap().port())).is_ok()
            })
            .unwrap()
    };
    let held6 = hold("::1", "127.0.0.1");
    let port6 = held6.local_addr().unwrap().port().to_string();
    let wildcard = hold("0.0.0.0", "::1");
    let p2p_port = wildcard.local_addr().unwrap().port().to_string();
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let named = |name: &str| format!("bind the {name} listener at 127.0.0.1:{port}");
    let named6 = |name: &str| format!("bind the {name} listener at [::1]:{port6}");
    let (p2p, p2p6) = (format!("/ip4/127.0.0.1/tcp/{port}"), format!("/ip6/::1/tcp/{port6}"));
    for (flag, value, refusal) in [
        ("--flight-port", port.as_str(), named("Flight SQL")),
        ("--flight-port", port6.as_str(), named6("Flight SQL")),
        ("--rpc-port", port.as_str(), named("JSON-RPC")),
        ("--rpc-port", port6.as_str(), named6("JSON-RPC")),
        ("--prometheus-port", port.as_str(), named("Prometheus")),
        ("--port", p2p_port.as_str(), format!("bind the P2P listener at 0.0.0.0:{p2p_port}")),
        ("--listen-addr", p2p.as_str(), named("P2P")),
        ("--listen-addr", p2p6.as_str(), named6("P2P")),
    ] {
        let mut ports = Vec::new();
        for other in ["--port", "--flight-port", "--rpc-port"] {
            if flag != other && !(flag == "--listen-addr" && other == "--port") {
                ports.extend([other, "0"]);
            }
        }
        if flag != "--prometheus-port" {
            ports.push("--no-prometheus");
        }
        let output = collected(
            command(&[
                "--chain",
                chain.to_str().unwrap(),
                "--base-path",
                directory.path().join("base").to_str().unwrap(),
                flag,
                value,
            ])
            .args(ports),
            None,
            wait::START,
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(stderr.contains(&refusal) && stderr.contains(flag), "{flag} {value}: {stderr}");
        assert!(!directory.path().join("base/chains/generated/store").exists());
    }
}

/// The running node owns its P2P port exclusively despite litep2p's `SO_REUSEPORT`.
/// After it stops, `TIME_WAIT` must not prevent an immediate restart on that port.
#[test]
fn an_immediate_restart_binds_its_p2p_port() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let base = directory.path().join("base");
    let (first, lines) = node(&chain, &base);
    let announcement = [" Listening on "];
    let [listening] = announcements(&lines, announcement);
    let (p2p, _) = listening.split_once("/p2p/").unwrap();
    let port: u16 = p2p.strip_prefix("/ip4/127.0.0.1/tcp/").unwrap().parse().unwrap();
    assert_ne!(port, 0);
    let second = directory.path().join("second");
    let output = collected(
        command(&["--chain", chain.to_str().unwrap(), "--base-path", second.to_str().unwrap()])
            .args([
                "--listen-addr",
                p2p,
                "--flight-port",
                "0",
                "--rpc-port",
                "0",
                "--no-prometheus",
            ]),
        None,
        wait::START,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains(&format!("bind the P2P listener at 127.0.0.1:{port}")), "{stderr}");
    assert!(!second.exists(), "a refused start created {}", second.display());
    let accepted = TcpStream::connect(("127.0.0.1", port)).unwrap();
    assert!(first.stop("-INT", wait::STOP).success());
    let restart = wait::Deadline::new(wait::ANSWER);
    drop(accepted);
    let (second, lines) = started(
        command(&["--flight-port=0"]),
        &chain,
        Some(&base),
        &["--no-prometheus", "--listen-addr", p2p],
    );
    let [addresses] = every_address_before(&lines, announcement, restart);
    assert_eq!(addresses, [listening]);
    assert!(second.stop("-INT", wait::STOP).success());
}

/// The generated chain input written to `directory`.
pub(crate) fn generated_chain(directory: &Path) -> PathBuf {
    let chain = directory.join("chain.json");
    fs::write(
        &chain,
        shukuzo_test_support::generated::document(&[(
            shukuzo_test_support::generated::genesis().hash(),
            0,
        )]),
    )
    .unwrap();
    chain
}

#[test]
fn an_invalid_node_key_preserves_the_stored_window_and_its_readable_history() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    let (store, generated) = setup::native(&base, 8095, 8196, windowed);
    assert_eq!(store.prune().unwrap(), Some(8096));
    let window = store.window();
    assert_eq!((window.start, window.head), (8096, Some(8196)));
    let first = generated.headers[1].hash();
    let expected = store.value(&first, well_known_keys::CODE).unwrap();
    assert!(expected.is_some());
    drop(store);

    let chain = directory.path().join("chain.json");
    fs::write(&chain, &generated.document).unwrap();
    let key = directory.path().join("bad-key");
    fs::write(&key, [0]).unwrap();
    let executor = Path::new(&setup::store_directory(&base, &generated.document))
        .parent()
        .unwrap()
        .join("executor");
    assert!(!executor.exists());
    let stderr = directory.path().join("stderr");
    let mut child = command(&[
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "--state-pruning",
        "51",
        "--node-key-file",
        key.to_str().unwrap(),
        "--no-prometheus",
        LOOPBACK,
        "--reserved-only",
        "--rpc-port=0",
        "--flight-port=0",
    ])
    .stdout(Stdio::null())
    .stderr(fs::File::create(&stderr).unwrap())
    .spawn()
    .unwrap();
    let status = wait::exit(&mut child, wait::START);
    let stderr = fs::read_to_string(stderr).unwrap();
    assert!(!status.success(), "{stderr}");
    assert!(stderr.contains("Ed25519 secret key"), "{stderr}");
    assert!(!executor.exists(), "{stderr}");

    let store =
        setup::store(&setup::store_directory(&base, &generated.document), &generated.document, 32);
    assert_eq!(store.pruning().states.unwrap().get(), 101);
    assert_eq!(store.window(), window);
    assert_eq!(store.value(&first, well_known_keys::CODE).unwrap(), expected);
}

/// A store of `document` under `base` that keeps 101 states and 101 bodies.
fn windowed(base: &Path, document: &[u8]) -> Arc<shukuzo_store::Store> {
    fs::create_dir_all(Path::new(&setup::store_directory(base, document)).parent().unwrap())
        .unwrap();
    shukuzo_store::testing::open(
        &setup::store_directory(base, document),
        setup::chain(document, 32),
        Some(shukuzo_store::pruning::Pruning {
            states: core::num::NonZeroU32::new(101),
            blocks: core::num::NonZeroU32::new(101),
        }),
        shukuzo_store::sync::testing::observed,
    )
}

#[test]
fn check_store_refuses_a_dirty_foreign_request_ledger_without_writing() {
    for check in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = spec::small(&[spec::small_genesis()]);
        let chain = directory.path().join("chain.json");
        fs::write(&chain, &document).unwrap();
        let base = directory.path().join("base");
        let path = setup::store_directory(&base, &document);
        let store = setup::store(&path, &document, 32);
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(wait::START));

        let executions = path.join("executions");
        let disposable = executions.join("seed-unpublished");
        fs::create_dir_all(&disposable).unwrap();
        fs::write(disposable.join("state.redb"), b"unfinished seed").unwrap();
        let pending = path.join("pending");
        fs::create_dir_all(&pending).unwrap();
        fs::write(pending.join("leftover"), b"pending file").unwrap();
        let (database, name, opened) = (executions.join("requests.redb"), "request ledger", 1);
        let newer = opened + 1;
        let db = redb::Database::create(&database).unwrap();
        let write = db.begin_write().unwrap();
        let version = redb::TableDefinition::<(), u32>::new("version");
        let _ = write.open_table(version).unwrap().insert((), newer).unwrap();
        write.commit().unwrap();
        drop(db);
        let mut dirty = fs::read(&database).unwrap();
        dirty[9] = (dirty[9] | 2) & !4;
        fs::write(&database, dirty).unwrap();
        assert!(matches!(
            redb::ReadOnlyDatabase::open(&database),
            Err(redb::DatabaseError::RepairAborted)
        ));

        let before = shukuzo_test_utils::directory::Image::of(&base);
        let key = path.join("configured-key");
        let expected = format!(
            "{name} version {newer} is not version {opened}, the one this binary opens; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
        );
        let admitted =
            shukuzo_store::Store::admit_directory(&path, shukuzo_node::service::CACHE_BYTES);
        let mut cli = if check { command(&["check-store"]) } else { command(&[]) };
        let _ =
            cli.args(["--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()]);
        if !check {
            let _ = cli.args([
                "--no-prometheus",
                "--reserved-only",
                "--state-pruning=archive-canonical",
                LOOPBACK,
                "--rpc-port=0",
                "--flight-port=0",
                "--node-key-file",
                key.to_str().unwrap(),
            ]);
        }
        let admission_error = admitted.err();
        let output = collected(&mut cli, None, wait::START);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains(&expected), "{stderr}");
        assert!(stderr.contains(database.to_str().unwrap()), "{stderr}");
        let admission_error = admission_error.expect("directory admission must refuse");
        let report = shukuzo_core::error::report(&admission_error);
        assert!(report.contains(database.to_str().unwrap()), "{report}");
        let shukuzo_store::StoreError::ExecutionEntry { path, cause } = admission_error else {
            panic!("{report}");
        };
        assert_eq!(path, database);
        assert_eq!(cause.to_string(), expected);
        before.assert_unchanged(&base);
        assert!(!path.parent().unwrap().join("executor").exists());
        assert!(!key.exists());
    }
}

fn damaged_checkpoint() -> (shukuzo_test_utils::directory::Scratch, PathBuf, PathBuf, PathBuf) {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("base");
    let path = setup::store_directory(&base, &document);
    let store = setup::store(&path, &document, 32);
    let closed = store.closed();
    drop(store);
    assert!(closed.wait(wait::START));
    let accepted = path.join("executions").join("0-1");
    fs::create_dir_all(&accepted).unwrap();
    fs::write(accepted.join("state.redb"), b"").unwrap();
    (directory, chain, base, accepted)
}

#[test]
fn check_store_ignores_a_damaged_execution_checkpoint() {
    let (_directory, chain, base, accepted) = damaged_checkpoint();
    let database = accepted.join("state.redb");

    let mut check = command(&["check-store"]);
    let _ = check.args(["--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()]);
    let output = collected(&mut check, None, wait::START);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    assert_eq!(output.stdout, b"Store integrity: ok\n", "{stderr}");
    assert!(!stderr.contains(" Warning "), "{stderr}");
    assert!(!stderr.contains("sync into a new base path"), "{stderr}");
    assert_eq!(fs::read(database).unwrap(), b"");
}

#[test]
fn check_store_refuses_a_damaged_request_ledger_beside_a_damaged_checkpoint() {
    let (_directory, chain, base, accepted) = damaged_checkpoint();
    let ledger = accepted.parent().unwrap().join("requests.redb");
    let db = redb::Database::create(&ledger).unwrap();
    let write = db.begin_write().unwrap();
    let version = redb::TableDefinition::<(), u32>::new("version");
    let _ = write.open_table(version).unwrap().insert((), 0).unwrap();
    write.commit().unwrap();
    drop(db);

    let mut check = command(&["check-store"]);
    let _ = check.args(["--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()]);
    let output = collected(&mut check, None, wait::START);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(output.stdout.is_empty(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "execution entry {} is refused: request ledger version 0 is not version 1, \
             the one this binary opens; keep it and sync into a new base path",
            ledger.display()
        )),
        "{stderr}"
    );
}

#[cfg(unix)]
#[test]
fn admission_refuses_links_in_execution_paths() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let outside = directory.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let target_file = outside.join("data");
    fs::write(&target_file, b"outside the store").unwrap();
    for (name, target) in [
        ("executions/seed-unpublished/state.redb", target_file.as_path()),
        ("executions/retired-former/state.redb", target_file.as_path()),
        ("executions/retired-former/spill", outside.as_path()),
        ("executions/accepted/spill", outside.as_path()),
        ("executions/accepted", outside.as_path()),
        ("executions/requests.redb", target_file.as_path()),
        ("executions/accepted/state.redb", target_file.as_path()),
    ] {
        let fixture = tempfile::tempdir_in(directory.path()).unwrap();
        let base = fixture.path();
        let path = setup::store_directory(base, &document);
        let store = setup::store(&path, &document, 32);
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(wait::START));
        let before =
            ["store.redb", "state.redb"].map(|database| fs::read(path.join(database)).unwrap());
        let link = path.join(name);
        fs::create_dir_all(link.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(target, &link).unwrap();

        let admission =
            shukuzo_store::Store::admit_directory(&path, shukuzo_node::service::CACHE_BYTES);
        if name == "executions/requests.redb" {
            let error = admission.expect_err("the ledger and its directory cannot be links");
            let cause = match &error {
                shukuzo_store::StoreError::ExecutionEntry { cause, path } => {
                    assert_eq!(*path, link);
                    cause.as_ref()
                }
                _ => &error,
            };
            assert!(
                matches!(cause, shukuzo_store::StoreError::MistypedEntry { name: found } if *found == format!("{}", link.display())),
                "{name}: {error}"
            );
        } else {
            drop(admission.unwrap());
        }
        assert_eq!(fs::read_link(&link).unwrap(), target);
        assert_eq!(fs::read(&target_file).unwrap(), b"outside the store");
        for (database, bytes) in ["store.redb", "state.redb"].into_iter().zip(before) {
            assert_eq!(fs::read(path.join(database)).unwrap(), bytes);
        }
    }
}

#[test]
fn check_store_refuses_an_open_store() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("base");
    let path = setup::store_directory(&base, &document);
    let args =
        ["check-store", "--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()];
    let store = setup::store(&path, &document, 32);
    let locked = collected(&mut command(&args), None, wait::START);
    assert!(!locked.status.success());
    let stderr = String::from_utf8_lossy(&locked.stderr);
    assert!(
        stderr.contains(
            "another Shukuzo process has this store open; stop it, or query it through its Flight SQL URI"
        ),
        "{stderr}"
    );
    assert!(!stderr.contains("--connect"), "{stderr}");
    drop(store);
}

#[test]
fn check_store_refuses_corrupt_main_databases() {
    for database in ["store.redb", "state.redb"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let document = spec::small(&[spec::small_genesis()]);
        let chain = directory.path().join("chain.json");
        fs::write(&chain, &document).unwrap();
        let base = directory.path().join("base");
        let path = setup::store_directory(&base, &document);
        let store = setup::store(&path, &document, 32);
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(wait::START));
        fs::write(path.join(database), b"corrupt database bytes").unwrap();

        let output = collected(
            &mut command(&[
                "check-store",
                "--chain",
                chain.to_str().unwrap(),
                "--base-path",
                base.to_str().unwrap(),
            ]),
            None,
            wait::START,
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{database}: {stderr}");
        assert!(output.stdout.is_empty(), "{database}: {stderr}");
        assert!(!stderr.trim().is_empty(), "{database}");
    }
}

#[test]
fn documented_backup_check_preserves_the_backup_and_restores_reads() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&setup::store_directory(base, document), document, 32)
    });
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
    let expected = store.state().unwrap().storage(&key).unwrap();
    let head = store.head();
    drop(store);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &generated.document).unwrap();
    let backup = directory.path().join("backup");
    shukuzo_test_utils::directory::copy(&base, &backup);
    let backup_store = setup::store_directory(&backup, &generated.document);
    let hashes = ["store.redb", "state.redb"]
        .map(|name| sp_crypto_hashing::blake2_256(&fs::read(backup_store.join(name)).unwrap()));
    let working = directory.path().join("working");
    shukuzo_test_utils::directory::copy(&backup, &working);
    let document = include_str!("../../../../website/src/content/docs/data.md");
    let example = document.lines().find(|text| text.starts_with("shukuzo check-store ")).unwrap();
    // reason: the guide's line checks a Finney store; this store's chain is the generated one.
    let mut args: Vec<_> = example
        .split_whitespace()
        .skip(1)
        .map(
            |argument| {
                if argument == "/var/lib/shukuzo" { working.to_str().unwrap() } else { argument }
            },
        )
        .collect();
    args.extend(["--chain", chain.to_str().unwrap()]);
    assert_eq!(run(&args).stdout, b"Store integrity: ok\n");
    let restored = setup::store(
        &setup::store_directory(&working, &generated.document),
        &generated.document,
        32,
    );
    assert_eq!(restored.head(), head);
    assert_eq!(restored.state().unwrap().storage(&key).unwrap(), expected);
    for (name, hash) in ["store.redb", "state.redb"].into_iter().zip(hashes) {
        assert_eq!(
            sp_crypto_hashing::blake2_256(&fs::read(backup_store.join(name)).unwrap()),
            hash
        );
    }
}

/// A chain spec listing a telemetry endpoint starts a node that never connects to it: the node
/// runs no telemetry worker, so the endpoint's listener sees no connection while the node serves.
#[test]
fn listed_telemetry_endpoint_sees_no_connection() {
    let directory = shukuzo_test_utils::directory::scratch();
    let endpoint = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    endpoint.set_nonblocking(true).unwrap();
    let mut document: serde_json::Value =
        serde_json::from_slice(&shukuzo_test_support::generated::document(&[(
            shukuzo_test_support::generated::genesis().hash(),
            0,
        )]))
        .unwrap();
    document["telemetryEndpoints"] =
        serde_json::json!([[format!("ws://{}/submit", endpoint.local_addr().unwrap()), 0]]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, serde_json::to_vec(&document).unwrap()).unwrap();
    let (mut node, lines) = node(&chain, &directory.path().join("base"));
    let [address, ..] = announced(&lines);
    let health = rpc(&address, "system_health", serde_json::json!([]), wait::ANSWER);
    assert!(health["peers"].is_u64(), "{health}");
    let name = rpc(&address, "system_name", serde_json::json!([]), wait::ANSWER);
    assert!(name.is_string(), "{name}");
    assert_eq!(endpoint.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    assert_eq!(node.0.as_mut().unwrap().try_wait().unwrap(), None);
}

#[test]
fn first_service_start_creates_its_key_and_cache() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let document = fs::read(&chain).unwrap();
    let base = directory.path().join("base");
    let key = directory.path().join("node-key");
    let store_dir = setup::store_directory(&base, &document);
    let data = store_dir.parent().unwrap().to_path_buf();
    let cache = data.join("executor");
    let compiled = || {
        fs::read_dir(&cache).unwrap().any(|dir| {
            fs::read_dir(dir.unwrap().path())
                .unwrap()
                .any(|entry| entry.unwrap().path().extension().is_some_and(|ext| ext == "version"))
        })
    };
    let store_identity = || -> [u8; 32] {
        let definition = redb::TableDefinition::<(), [u8; 32]>::new("store_identity");
        let database = redb::ReadOnlyDatabase::open(store_dir.join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        let table = read.open_table(definition).unwrap();
        table.get(()).unwrap().unwrap().value()
    };

    assert!(!key.exists());
    assert!(!cache.exists());
    let (child, lines) = node_with(
        &chain,
        Some(&base),
        &["--node-key-file", key.to_str().unwrap(), "--no-prometheus"],
        32,
    );
    let _ = announced(&lines);
    let key_bytes = fs::read(&key).unwrap();
    let created = cache.is_dir();
    let first_cached = compiled();
    let _ = child.stop("-TERM", wait::STOP);
    drop(lines);
    assert_eq!(key_bytes.len(), 32);
    assert!(created);
    assert!(first_cached);
    let identity = store_identity();

    let (child, lines) = node_with(
        &chain,
        Some(&base),
        &["--node-key-file", key.to_str().unwrap(), "--no-prometheus"],
        32,
    );
    let _ = announced(&lines);
    let cached = compiled();
    let _ = child.stop("-TERM", wait::STOP);
    drop(lines);
    assert_eq!(fs::read(&key).unwrap(), key_bytes);
    assert!(cached);
    assert_eq!(store_identity(), identity);
}

#[test]
fn first_default_start_creates_missing_home_directories() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    declare(&chain, 32);
    let document = fs::read(&chain).unwrap();
    let home = directory.path().join("home");
    fs::create_dir(&home).unwrap();
    let mut program = command(&["--flight-port=0", LOOPBACK]);
    let _ = program.env("HOME", &home).env_remove("XDG_DATA_HOME");
    let (child, lines) = started(program, &chain, None, &["--no-prometheus"]);
    let _ = announced(&lines);
    assert!(child.stop("-TERM", wait::STOP).success());
    drop(lines);
    let expected = if cfg!(target_os = "macos") {
        home.join("Library/Application Support/shukuzo")
    } else {
        home.join(".local/share/shukuzo")
    };
    assert!(setup::store_directory(&expected, &document).join("store.redb").is_file());
}
