use crate::setup;
use crate::setup::store_directory;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_test_utils::wait;

mod import;
mod output;

use core::time::Duration;
use shukuzo_core::block::Header;
use shukuzo_node::archive::Db;
use shukuzo_store::{ErrorKind, file};
use shukuzo_test_support::spec;
use sp_core::H256;
use sp_runtime::generic::BlockId;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::Backend as _;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, mpsc};
use std::{fs, thread};

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_shukuzo"));
    let _ = command.args(args);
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
/// the store it imported; an accept failure is one of its lines.
fn limited(
    chain: &Path,
    base: &Path,
    limit: u32,
) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    let mut shell = Command::new("/bin/sh");
    let _ = shell.args([
        "-c",
        &format!("ulimit -n {limit}; exec \"$0\" \"$@\""),
        env!("CARGO_BIN_EXE_shukuzo"),
        "--blocks-per-file=32",
        // reason: an accept failure is a debug line, as sc-rpc-server's is
        // (`rpc-servers/src/lib.rs:201`), and a descriptor-limited run watches for it.
        "--log",
        "shukuzo_node::listener=debug",
    ]);
    started(
        shell,
        chain,
        Some(base),
        &["--no-prometheus", "--sync", "warp", "--rpc-max-connections", &limit.to_string()],
    )
}

/// The first address after an announcement's `prefix`.
fn announcement<'a>(line: &'a str, prefix: &str) -> Option<&'a str> {
    line.split_once(prefix).and_then(|(_, addresses)| addresses.split([',', ' ']).next())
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

fn endings(text: &str) -> Vec<&str> {
    text.lines().filter(|line| matches!(*line, "Success." | "Incomplete.")).collect()
}

fn shell(args: &[&str], input: &str) -> Output {
    let output = collected(command(&["shell"]).args(args), Some(input.as_bytes()), wait::START);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    output
}

#[test]
fn binary_commands() {
    let directory = shukuzo_test_utils::directory::scratch();
    let setup::Generated { document, headers } = setup::blocks(29, 31);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("store");
    let empty_base = directory.path().join("empty");
    let empty = collected(
        &mut command(&[
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            empty_base.to_str().unwrap(),
            "--flight-port",
            "0",
            "--port",
            "0",
            "--rpc-port",
            "0",
            "--no-prometheus",
            "--sync=full",
        ]),
        None,
        wait::START,
    );
    assert!(!empty.status.success());
    let refusal = String::from_utf8_lossy(&empty.stderr);
    // reason: the operator's Error line carries the refusal as itself, with no error-type prefix.
    let line = format!(
        " ERROR Failed error=\"--sync full follows GRANDPA from genesis, but the chain's first hard fork is block 29 {:?} and the store holds no state from it; start with --sync warp\" status=1",
        headers[0].hash()
    );
    assert!(refusal.lines().any(|written| written.ends_with(&line)), "{refusal}");
    assert!(
        !store_directory(&empty_base, &document).try_exists().unwrap(),
        "the refused start created its store"
    );
    let (store, _) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&store_directory(base, document), document, 32)
    });
    drop(store);
    {
        let store = setup::store(&store_directory(&base, &document), &document, 32);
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
    let output = run(&[
        "query",
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "--format",
        "json",
        "--log-format",
        "json",
        "SELECT value FROM \"Public\".\"Item\"",
    ]);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!([{"value":30}])
    );
    let events: Vec<serde_json::Value> = String::from_utf8(output.stderr)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let [query] = &events[..] else {
        panic!("one event: {events:?}");
    };
    assert_eq!(query["message"], "Query");
    let status: serde_json::Value =
        serde_json::from_str(query["status"].as_str().unwrap()).unwrap();
    assert_eq!(status["head"]["number"], 31);
    assert_eq!(status["head"]["hash"], format!("{:x}", headers[2].hash()));
    let input = format!(
        "\\at 29\nSELECT value FROM \"Public\".\"Item\";\n\\at {:#x}\nSELECT value FROM \"Public\".\"Item\";\n\\head\nSELECT value FROM \"Public\".\"Item\";\n\\quit\n",
        headers[1].hash()
    );
    let output =
        shell(&["--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()], &input);
    let text = String::from_utf8(output.stdout).unwrap();
    // reason: history begins after the bootstrap block 29, which keeps no code that executed
    // it and so offers no typed relation.
    let errors = String::from_utf8(output.stderr).unwrap();
    assert!(values(&text) == ["20", "30"], "{text}");
    assert_eq!(endings(&text), ["Incomplete.", "Success.", "Success."], "{text}");
    assert!(errors.contains("table 'datafusion.Public.Item' not found"), "{errors}");
    let (process, lines) =
        node_with(&chain, Some(&base), &["--no-prometheus", "--sync", "warp"], 32);
    let [_, flight] = announced(&lines);
    let output = run(&[
        "query",
        "--connect",
        &flight,
        "--format",
        "json",
        "SELECT value FROM \"Public\".\"Item\"",
    ]);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!([{"value":30}])
    );
    let output = run(&[
        "query",
        "--connect",
        &flight,
        "--format",
        "json",
        "SELECT string_agg('x', '') AS value FROM generate_series(1, 5242880)",
    ]);
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let value = value[0]["value"].as_str().unwrap();
    assert_eq!(value.len(), 5 << 20);
    assert!(value.bytes().all(|byte| byte == b'x'));
    let output = shell(&["--connect", &flight], &input);
    let text = String::from_utf8(output.stdout).unwrap();
    let errors = String::from_utf8(output.stderr).unwrap();
    assert!(values(&text) == ["20", "30"], "{text}; {errors}");
    assert_eq!(endings(&text), ["Incomplete.", "Success.", "Success."], "{text}");
    assert!(errors.contains("Public.Item"), "{errors}");
    assert!(process.stop("-INT", wait::STOP).success());
}

#[test]
fn binary_import_recovers_closing() {
    let generated = shukuzo_test_utils::directory::scratch();
    let source_path = generated.path().join("archive");
    let (document, headers) = setup::source(&source_path);
    let before = setup::files(&source_path);
    let mut sources = std::collections::BTreeSet::new();
    for completed in [false, true] {
        let _ = sources.insert(fs::canonicalize(&source_path).unwrap());
        let directory = shukuzo_test_utils::directory::scratch();
        let chain_path = directory.path().join("chain.json");
        fs::write(&chain_path, &document).unwrap();
        let base = directory.path().join("store");
        {
            let store = setup::store(&store_directory(&base, &document), &document, 32);
            let secondary = shukuzo_test_utils::directory::scratch();
            let source = Db::open(&source_path, secondary.path(), store.chain()).unwrap();
            let (_, storage) = shukuzo_store::chain::Request::new(
                &document,
                store.chain().executor(),
                core::num::NonZeroU32::new(32),
            )
            .unwrap();
            let mut state = storage.top;
            let mut authorities = store.authority_set();
            let first = authorities.advance(&headers[..1], None).unwrap().unwrap();
            {
                let _import = store.import_lock().write();
                let _ = store
                    .bootstrap(
                        state.iter().map(|(key, value)| {
                            Ok(shukuzo_store::Row {
                                child: None,
                                key: key.clone(),
                                value: StorageBytes::inline(value.clone()),
                            })
                        }),
                        &first,
                        None,
                    )
                    .unwrap();
            }
            if completed {
                {
                    let _closing = store.import_lock().upgradable_read();
                    store.close().map(|closed| assert_eq!(closed, Some(29..=29)))
                }
                .unwrap();
                assert!(store.boundary().unwrap().is_none());
                let (state_version, body_version) = {
                    let state = store.state().unwrap();
                    let selected = state.code(sp_core::traits::CallContext::Onchain).unwrap();
                    let version = selected.code().version();
                    (version.state_version(), version.extrinsics_root_state_version())
                };
                let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
                for header in &headers[1..] {
                    let finalized =
                        authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap();
                    let mut next = state.clone();
                    let _ = next
                        .insert(prefix.to_vec(), setup::value(headers[0].number, header.number));
                    let changes = shukuzo_test_support::history::changes(&state, &next);
                    {
                        let _import = store.import_lock().write();
                        let _ = store
                            .commit(
                                shukuzo_store::Candidate {
                                    changes: shukuzo_store::Unfinalized::new(
                                        header.clone(),
                                        changes,
                                        Vec::new(),
                                        state_version,
                                        shukuzo_store::Parents::seeded(
                                            shukuzo_store::SeedableRandomState::fixed(),
                                        ),
                                    ),
                                    body: shukuzo_test_support::history::empty_body(),
                                    version: body_version,
                                },
                                &finalized,
                            )
                            .unwrap();
                    }
                    state = next;
                    if header.number == 30 {
                        assert_eq!(store.close().unwrap(), Some(30..=30));
                    }
                }
                assert_eq!(store.boundary().unwrap(), Some(31..=31));
            } else {
                assert_eq!(store.boundary().unwrap(), Some(29..=29));
            }
            // reason: an earlier closing leaves its emptied `pending` directory, which the
            // obstruction replaces.
            let pending = store_directory(&base, &document).join("pending");
            if pending.is_dir() {
                fs::remove_dir(&pending).unwrap();
            }
            fs::write(&pending, b"closing obstruction").unwrap();
            let blocks = store.boundary().unwrap().unwrap();
            assert!(matches!(
                { let _closing = store.import_lock().upgradable_read(); store.close() },
                Err(error) if error.kind() == ErrorKind::Backend && core::iter::successors(core::error::Error::source(&error), |cause| cause.source()).any(<dyn core::error::Error + 'static>::is::<std::io::Error>)
            ));
            assert_eq!(store.boundary().unwrap(), Some(blocks));
            drop(source);
        }
        let args = [
            "import",
            "--chain",
            chain_path.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--source",
            source_path.to_str().unwrap(),
            "--blocks-per-file=32",
        ];
        let failed = collected(&mut command(&args), None, wait::START);
        assert!(!failed.status.success());
        assert!(
            String::from_utf8_lossy(&failed.stderr).contains("file or directory does not open"),
            "{}",
            String::from_utf8_lossy(&failed.stderr)
        );
        fs::remove_file(store_directory(&base, &document).join("pending")).unwrap();
        let _ = run(&args);
        let store = setup::store(&store_directory(&base, &document), &document, 32);
        assert_eq!(store.head(), Some((31, headers[2].hash())));
        assert!(store.boundary().unwrap().is_none());
        assert_eq!(setup::files(&source_path), before);
    }
    assert_eq!(sources.len(), 1);
}

#[test]
fn binary_import_requires_finality() {
    let directory = shukuzo_test_utils::directory::scratch();
    let generated = shukuzo_test_utils::directory::scratch();
    let source = generated.path().join("archive");
    let (document, headers) = setup::source(&source);
    let before = setup::files(&source);
    let mut document: serde_json::Value = serde_json::from_slice(&document).unwrap();
    document["shukuzo"]["hardForks"].as_array_mut().unwrap().truncate(1);
    let document = serde_json::to_vec(&document).unwrap();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("store");
    let imported = collected(
        &mut command(&[
            "import",
            "--state-pruning",
            "256",
            "--blocks-per-file=32",
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--source",
            source.to_str().unwrap(),
        ]),
        None,
        wait::START,
    );
    assert!(imported.status.success(), "{}", String::from_utf8_lossy(&imported.stderr));
    let store = setup::store(&store_directory(&base, &document), &document, 32);
    assert_eq!(store.head(), Some((29, headers[0].hash())));
    assert_eq!(setup::files(&source), before);
}

#[test]
fn binary_import_stops_between_blocks() {
    const FILE_BLOCKS: u32 = 64;
    const LAST: u32 = FILE_BLOCKS * 16 - 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let generated = shukuzo_test_utils::directory::scratch();
    let source = generated.path().join("archive");
    let (document, headers) = setup::bootstrapped(&source, FILE_BLOCKS - 3, LAST, usize::MAX);
    let before = setup::files(&source);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("store");
    let file_blocks = FILE_BLOCKS.to_string();
    let args = [
        "import",
        "--state-pruning",
        "256",
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "--source",
        source.to_str().unwrap(),
        "--blocks-per-file",
        &file_blocks,
    ];
    let child = command(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut process = Running::new(child);
    let imported = store_directory(&base, &document);
    wait::until(
        "the import's witness",
        Duration::from_secs(30),
        || format!("import files at {imported:?} are incomplete"),
        || {
            assert!(
                process.0.as_mut().unwrap().try_wait().unwrap().is_none(),
                "import finished before interruption witness"
            );
            imported.try_exists().unwrap()
                && fs::read_dir(&imported).unwrap().any(|entry| {
                    let name = entry.unwrap().file_name();
                    let Some(name) = name.to_str() else {
                        return false;
                    };
                    name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
        },
    );
    assert!(process.stop("-INT", wait::STOP).success());
    {
        let store = setup::store(&store_directory(&base, &document), &document, FILE_BLOCKS);
        let (number, hash) = store.head().unwrap();
        assert!(
            (FILE_BLOCKS - 3..LAST).contains(&number),
            "interruption committed through {number}, expected a head before {LAST}"
        );
        assert_eq!(headers.iter().find(|header| header.number == number).unwrap().hash(), hash);
    }
    let _ = run(&args);
    let store = setup::store(&store_directory(&base, &document), &document, FILE_BLOCKS);
    assert_eq!(store.head(), Some((LAST, headers.last().unwrap().hash())));
    assert_eq!(setup::files(&source), before);
}

/// A hard open-file limit below the store's kept files and the node's other descriptors refuses
/// the start and names the limit it needs; at that limit, connections that use up every
/// descriptor fail their accepts without ending the service.
#[test]
fn accept_errors_do_not_end_service() {
    const ACCEPT: Duration = Duration::from_secs(5);
    /// A limit below what any store needs beside the node's other descriptors.
    const REFUSED: u32 = 96;
    /// Descriptors above the refusal's figure, so the node starts and the held connections fill
    /// the rest.
    const SPARE: u32 = 32;
    const _: () = assert!(ACCEPT.as_secs() < wait::ANSWER.as_secs());
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("store");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&store_directory(base, document), document, 32)
    });
    let document = &generated.document;
    let chain = directory.path().join("chain.json");
    fs::write(&chain, document).unwrap();
    drop(store);
    let needed = {
        let (_refused, lines) = limited(&chain, &base, REFUSED);
        let deadline = wait::Deadline::new(wait::START);
        let mut seen = Vec::new();
        while !seen.last().is_some_and(|line: &String| line.contains(" ERROR Failed")) {
            seen.push(line(&lines, &deadline, "the descriptor refusal", &seen));
        }
        let refusal = seen.last().unwrap();
        assert!(refusal.contains(&format!("the hard open-file limit of {REFUSED};")), "{refusal}");
        let figure = refusal.split("raised to at least ").nth(1).unwrap();
        figure.chars().take_while(char::is_ascii_digit).collect::<String>().parse::<u32>().unwrap()
    };
    let descriptors_limit = needed + SPARE;
    // reason: the test holds a connection for each of the node's descriptors.
    let _ = fdlimit::raise_fd_limit().unwrap();
    // reason: the RPC listener can hold more sockets than the process's descriptor limit; Flight's
    // per-peer share cannot prevent genuine descriptor exhaustion.
    let (mut process, lines) = limited(&chain, &base, descriptors_limit);
    // reason: the execution worker reports its first status once it has opened its request
    // counts, whose directory synchronization aborts the process when no descriptor is left.
    let [rpc, flight_address, _] = announcements(
        &lines,
        [" INFO  RPC addresses=", " INFO  Flight SQL addresses=", " INFO  Execution "],
    );
    let flight = format!("http://{flight_address}");
    let idle = descriptors(process.id());
    let mut held = Vec::new();
    for _ in 0..descriptors_limit {
        held.push(TcpStream::connect(&rpc).unwrap());
    }
    wait::until(
        "RPC descriptor pressure",
        wait::ANSWER,
        || "the held connections have not filled the descriptor limit".to_owned(),
        || descriptors(process.id()) == descriptors_limit,
    );
    held.push(TcpStream::connect(&flight_address).unwrap());
    // reason: sc-cli's logger also warns of the low descriptor limit the test sets.
    let mut seen = Vec::new();
    let deadline = wait::Deadline::new(ACCEPT);
    while !seen.last().is_some_and(|line: &String| line.contains("accept failed")) {
        seen.push(line(&lines, &deadline, "an accept failure", &seen));
    }
    assert!(
        process.0.as_mut().unwrap().try_wait().unwrap().is_none(),
        "descriptor exhaustion ended the service"
    );
    drop(held);
    // reason: the server returns an address's shares only once it reads each held connection's
    // end, so the next connection waits for its descriptors to fall back.
    let id = process.id();
    wait::until(
        "the held connections' descriptors",
        wait::ANSWER,
        || format!("{} descriptors; expected at most {idle}", descriptors(id)),
        || descriptors(id) <= idle,
    );
    let output = run(&["query", "--connect", &flight, "--format", "json", "SELECT 30 AS value"]);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!([{"value":30}])
    );
    assert!(process.stop("-INT", wait::STOP).success());
}

/// The descriptors process `id` holds open.
#[cfg(target_os = "linux")]
fn descriptors(id: u32) -> u32 {
    fs::read_dir(Path::new("/proc").join(id.to_string()).join("fd")).unwrap().count() as u32
}

/// The descriptors process `id` holds open.
#[cfg(target_os = "macos")]
fn descriptors(id: u32) -> u32 {
    let output = collected(
        Command::new("/usr/sbin/lsof").args(["-a", "-p", &id.to_string(), "-d", "0-65535"]),
        None,
        wait::START,
    );
    assert!(output.status.success());
    // reason: lsof's first line is its header.
    String::from_utf8(output.stdout).unwrap().lines().count() as u32 - 1
}

#[test]
fn read_only_commands_create_nothing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, setup::blocks(29, 31).document).unwrap();
    let base = directory.path().join("absent");
    let chain = chain.to_str().unwrap();
    let base_path = base.to_str().unwrap();
    let output = directory.path().join("proof");
    let output = output.to_str().unwrap();
    for args in [
        vec!["query", "--chain", chain, "--base-path", base_path, "SELECT 1"],
        vec!["shell", "--chain", chain, "--base-path", base_path],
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
        vec!["status", "--chain", chain, "--base-path", base_path],
        vec!["check-store", "--chain", chain, "--base-path", base_path],
    ] {
        let result = collected(command(args.as_slice()).stdin(Stdio::null()), None, wait::START);
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success(), "{args:?}");
        let refusal = if args[0] == "status" { "status --uri" } else { "no store is at the path" };
        assert!(stderr.contains(refusal), "{args:?}: {stderr}");
        assert!(!base.exists(), "{args:?} created {}", base.display());
        assert!(!Path::new(output).exists(), "{args:?}");
    }
}

/// An import whose source does not resolve, is a file, or is a directory holding no database it
/// recognizes is refused before its destination is made.
#[test]
fn an_import_from_an_unusable_source_makes_nothing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(&chain, setup::blocks(29, 31).document).unwrap();
    let base = directory.path().join("base");
    let file = directory.path().join("file");
    fs::write(&file, b"file").unwrap();
    let empty = directory.path().join("empty");
    fs::create_dir(&empty).unwrap();
    for (source, expected) in [
        (directory.path().join("absent"), "archive I/O failed"),
        (file, "archive I/O failed"),
        (empty, "archive backend markers are missing or ambiguous"),
    ] {
        let output = collected(
            &mut command(&[
                "import",
                "--chain",
                chain.to_str().unwrap(),
                "--base-path",
                base.to_str().unwrap(),
                "--state-pruning",
                "all",
                "--source",
                source.to_str().unwrap(),
            ]),
            None,
            wait::START,
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{}: {stderr}", source.display());
        assert!(stderr.contains(expected), "{}: {stderr}", source.display());
        assert!(!base.exists(), "{}: {stderr}", source.display());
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
    let executor =
        Path::new(&store_directory(&base, &generated.document)).parent().unwrap().join("executor");
    assert!(!executor.exists());
    let output = collected(
        &mut command(&[
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--state-pruning",
            "all",
            "--no-prometheus",
            "--listen-addr=/ip4/127.0.0.1/tcp/0",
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
        setup::store(&store_directory(base, document), document, 64)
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
    for args in [
        vec![
            "query",
            "--format",
            "json",
            "SELECT max(number) AS head FROM blocks WHERE number >= 61",
        ],
        vec!["prove", "--at", &head, "--key", "0x00", "--output", proof.to_str().unwrap()],
    ] {
        let output = collected(
            Command::new(env!("CARGO_BIN_EXE_shukuzo"))
                .args(&args)
                .arg("--chain")
                .arg(&chain)
                .arg("--base-path")
                .arg(&base),
            None,
            wait::START,
        );
        assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
        if args[0] == "query" {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
                serde_json::json!([{"head":95}])
            );
        }
    }
    assert!(proof.is_file());
    // reason: the readers take no file range length: each reads the one the store recorded.
    let refused = collected(
        &mut command(&[
            "query",
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--blocks-per-file",
            "4096",
            "SELECT 1",
        ]),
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
        format!("shukuzo {}\n\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn interrupts_fail_and_recover() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("store");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&store_directory(base, document), document, 32)
    });
    let document = &generated.document;
    let chain = directory.path().join("chain.json");
    fs::write(&chain, document).unwrap();
    drop(store);
    let outputs = directory.path().join("outputs");
    fs::create_dir(&outputs).unwrap();
    let destination = outputs.join("result.parquet");
    let query = |sql: &str| {
        let mut query = command(&["query"]);
        let _ = query.args([
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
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
}

/// A chain finalized from genesis whose genesis holds only Subtensor's spec-447 code, a recorded
/// Finney vector, whose metadata declares its runtime APIs, and its genesis hash.
fn executing_chain() -> (Vec<u8>, H256) {
    static CHAIN: std::sync::LazyLock<(Vec<u8>, H256)> = std::sync::LazyLock::new(|| {
        let (code, version, root) = crate::support::subtensor();
        let top = vec![(CODE.to_vec(), code.clone())];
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
    CHAIN.clone()
}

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
    fn new(child: Child) -> Self {
        Self(Some(child), None)
    }

    /// The process's id.
    pub(crate) fn id(&self) -> u32 {
        self.0.as_ref().unwrap().id()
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
}

/// The service command over `chain` and the base path `base`, executing from genesis with every
/// listener on a free local port, and its standard error's lines.
fn node(chain: &Path, base: &Path) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    node_with(chain, Some(base), &["--no-prometheus", "--sync=full"], 32)
}

/// The service command as `node` runs it, with `extra` arguments in place of `--no-prometheus`.
pub(crate) fn node_with(
    chain: &Path,
    base: Option<&Path>,
    extra: &[&str],

    blocks_per_file: u32,
) -> (Running, mpsc::Receiver<std::io::Result<String>>) {
    started(command(&["--blocks-per-file", &blocks_per_file.to_string()]), chain, base, extra)
}

/// The service command `program` runs as `node_with` runs it. Its peers listen on an ephemeral
/// loopback port, the node runs no mDNS discovery, and only the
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
        .args([
            "--listen-addr=/ip4/127.0.0.1/tcp/0",
            "--reserved-only",
            "--rpc-port",
            "0",
            "--flight-port",
            "0",
        ])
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
    let [rpc, flight] =
        announcements(lines, [" INFO  RPC addresses=", " INFO  Flight SQL addresses="]);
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
#[expect(
    clippy::disallowed_methods,
    reason = "announcement collection owns its one absolute deadline"
)]
pub(crate) fn every_address<const N: usize>(
    lines: &mpsc::Receiver<std::io::Result<String>>,
    prefixes: [&str; N],
) -> [Vec<String>; N] {
    every_address_before(lines, prefixes, std::time::Instant::now() + wait::START)
}

#[expect(
    clippy::disallowed_methods,
    reason = "announcement collection measures the remaining time against its deadline"
)]
fn every_address_before<const N: usize>(
    lines: &mpsc::Receiver<std::io::Result<String>>,
    prefixes: [&str; N],
    deadline: std::time::Instant,
) -> [Vec<String>; N] {
    let deadline =
        wait::Deadline::new(deadline.saturating_duration_since(std::time::Instant::now()));
    let mut found = prefixes.map(|_| None);
    let mut seen = Vec::new();
    while found.iter().any(Option::is_none) {
        assert!(
            !deadline.remaining().is_zero(),
            "server announcements missed their deadline: {seen:?}"
        );
        let line = line(lines, &deadline, "server announcement", &seen);
        for (prefix, found) in prefixes.iter().zip(&mut found) {
            if let Some((_, addresses)) = line.split_once(prefix)
                && let Some(addresses) = addresses.split(' ').next()
            {
                *found = Some(addresses.split(',').map(str::to_owned).collect());
            }
        }
        seen.push(line);
    }
    found.map(Option::unwrap)
}

/// The result of the JSON-RPC call `method` with `params` at `address`.
fn rpc(
    address: &str,
    method: &str,
    params: serde_json::Value,
    limit: Duration,
) -> serde_json::Value {
    let body = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        .to_string();
    let address: core::net::SocketAddr = address.parse().unwrap();
    let deadline = wait::Deadline::new(limit);
    let mut stream = TcpStream::connect_timeout(&address, deadline.remaining())
        .map_err(|error| format!("{method} at {address} within {limit:?}: {error}; request {body}"))
        .unwrap();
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
        .unwrap();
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
            })
            .unwrap();
        if count == 0 {
            break;
        }
        received.extend_from_slice(&bytes[..count]);
    }
    let response = String::from_utf8(received).unwrap();
    let (_, reply) = response.split_once("\r\n\r\n").unwrap();
    serde_json::from_str::<serde_json::Value>(reply)
        .map_err(|error| format!("{error}: {response}"))
        .unwrap()["result"]
        .clone()
}
/// A listener whose address is in use, Flight SQL, JSON-RPC or Prometheus, stops the service
/// command before it opens the store, naming the listener and its address, on IPv4 and IPv6 alike.
/// `--rpc-port`'s endpoints do not retry on a random port as sc-cli's would
/// (`rpc_params.rs:264,280`), and an `--experimental-rpc-endpoint` without `retry-random-port`
/// does not retry (`rpc_params.rs:547`).
#[test]
fn bind_errors_name_the_listener() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port().to_string();
    // reason: the IPv6 loopback held alone, at a port free on IPv4, refuses a listener whose IPv4
    // address binds.
    let held6 = core::iter::repeat_with(|| std::net::TcpListener::bind("[::1]:0").unwrap())
        .find(|held6| {
            std::net::TcpListener::bind(("127.0.0.1", held6.local_addr().unwrap().port())).is_ok()
        })
        .unwrap();
    let port6 = held6.local_addr().unwrap().port().to_string();
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(
        &chain,
        shukuzo_test_support::generated::document(&[(
            shukuzo_test_support::generated::genesis().hash(),
            0,
        )]),
    )
    .unwrap();
    let endpoint = format!("listen-addr=127.0.0.1:{port}");
    let named = |name: &str| format!("bind the {name} listener at 127.0.0.1:{port}");
    let named6 = |name: &str| format!("bind the {name} listener at [::1]:{port6}");
    let (p2p, p2p6) = (format!("/ip4/127.0.0.1/tcp/{port}"), format!("/ip6/::1/tcp/{port6}"));
    for (flag, value, refusal) in [
        ("--flight-port", port.as_str(), named("Flight SQL")),
        ("--flight-port", port6.as_str(), named6("Flight SQL")),
        ("--rpc-port", port.as_str(), named("JSON-RPC")),
        ("--rpc-port", port6.as_str(), named6("JSON-RPC")),
        ("--experimental-rpc-endpoint", endpoint.as_str(), named("JSON-RPC")),
        ("--prometheus-port", port.as_str(), named("Prometheus")),
        ("--listen-addr", p2p.as_str(), named("P2P")),
        ("--listen-addr", p2p6.as_str(), named6("P2P")),
    ] {
        // reason: clap refuses `--port` beside `--listen-addr`.
        let mut ports = if flag == "--listen-addr" { Vec::new() } else { vec!["--port", "0"] };
        // reason: clap refuses `--rpc-port` beside `--experimental-rpc-endpoint`.
        for (other, replaced) in
            [("--flight-port", "--flight-port"), ("--rpc-port", "--experimental-rpc-endpoint")]
        {
            if flag != other && flag != replaced {
                ports.extend([other, "0"]);
            }
        }
        if flag != "--prometheus-port" {
            ports.push("--no-prometheus");
        }
        let stderr = directory.path().join("stderr");
        let mut child = Command::new(env!("CARGO_BIN_EXE_shukuzo"))
            .args([
                "--chain",
                chain.to_str().unwrap(),
                "--base-path",
                directory.path().join("base").to_str().unwrap(),
                flag,
                value,
            ])
            .args(ports)
            .stderr(fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        let status = wait::exit(&mut child, wait::START);
        let stderr = fs::read_to_string(stderr).unwrap();
        assert!(!status.success(), "{stderr}");
        assert!(stderr.contains(&refusal), "{flag} {value}: {stderr}");
        assert!(!directory.path().join("base/chains/generated/store").exists());
    }
}

/// A second node given the P2P port a running node listens on is refused before it opens a store,
/// naming the listener and its address: litep2p listens with `SO_REUSEPORT`, so without the
/// node's own bind the kernel would let both listen.
#[test]
fn a_second_node_on_a_listening_p2p_port_is_refused() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let p2p = format!("/ip4/127.0.0.1/tcp/{port}");
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let (first, lines) = node_with(
        &chain,
        Some(&directory.path().join("first")),
        &["--no-prometheus", "--sync=full", "--listen-addr", &p2p],
        32,
    );
    let _ = announcements(&lines, [" INFO  P2P addresses="]);
    let second = directory.path().join("second");
    let stderr = directory.path().join("stderr");
    let mut child = Command::new(env!("CARGO_BIN_EXE_shukuzo"))
        .args(["--chain", chain.to_str().unwrap(), "--base-path", second.to_str().unwrap()])
        .args(["--listen-addr", &p2p, "--flight-port", "0", "--rpc-port", "0", "--no-prometheus"])
        .stderr(fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let status = wait::exit(&mut child, wait::START);
    let stderr = fs::read_to_string(stderr).unwrap();
    assert!(!status.success(), "{stderr}");
    assert!(stderr.contains(&format!("bind the P2P listener at 127.0.0.1:{port}")), "{stderr}");
    assert!(!second.exists(), "a refused start created {}", second.display());
    assert!(first.stop("-INT", wait::STOP).success());
}

/// A node restarted within a second of stopping binds its P2P port again, while the connection it
/// accepted there lingers in TIME_WAIT: the node binds the port with `SO_REUSEADDR`, as litep2p
/// does.
#[test]
fn a_restart_within_a_second_binds_its_p2p_port() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let p2p = format!("/ip4/127.0.0.1/tcp/{port}");
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = generated_chain(directory.path());
    let base = directory.path().join("base");
    let arguments = ["--no-prometheus", "--sync=full", "--listen-addr", p2p.as_str()];
    let (first, lines) = node_with(&chain, Some(&base), &arguments, 32);
    let _ = announcements(&lines, [" INFO  P2P addresses="]);
    let accepted = TcpStream::connect(("127.0.0.1", port)).unwrap();
    assert!(first.stop("-INT", wait::STOP).success());
    drop(accepted);
    let restart = wait::Deadline::new(Duration::from_secs(1));
    let (second, lines) = node_with(&chain, Some(&base), &arguments, 32);
    assert!(!restart.remaining().is_zero(), "the restart took over a second");
    let _ = announcements(&lines, [" INFO  P2P addresses="]);
    assert!(second.stop("-INT", wait::STOP).success());
}

/// The generated chain input written to `directory`.
fn generated_chain(directory: &Path) -> PathBuf {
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

/// A start refused after its chain input is typed writes nothing under its base path: the SDK's
/// on-disk cache of compiled runtimes belongs to a store the node has accepted.
#[test]
fn refused_start_writes_nothing() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = directory.path().join("chain.json");
    fs::write(
        &chain,
        shukuzo_test_support::generated::document(&[(
            shukuzo_test_support::generated::genesis().hash(),
            0,
        )]),
    )
    .unwrap();
    let base = directory.path().join("base");
    let output = collected(
        Command::new(env!("CARGO_BIN_EXE_shukuzo")).args([
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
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
    assert!(
        stderr.contains(
            "error: --state-pruning: refused; Use --state-pruning all to keep every finalized block, or a positive number for the window the store keeps."
        ),
        "{stderr}"
    );
    assert!(!base.exists(), "a refused start wrote {}", base.display());
}

#[test]
fn full_sync_refusal_creates_neither_a_store_nor_a_network_key() {
    let directory = shukuzo_test_utils::directory::scratch();
    let genesis = shukuzo_test_support::generated::genesis();
    let first = shukuzo_test_support::history::header(1, genesis.hash(), genesis.state_root);
    let document = shukuzo_test_support::generated::document(&[(first.hash(), 1)]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let outcomes = [false, true].map(|empty_directory| {
        let base = directory.path().join(if empty_directory { "empty" } else { "fresh" });
        let store = store_directory(&base, &document);
        if empty_directory {
            fs::create_dir_all(&store).unwrap();
        }
        let output = command(&[
            "--chain",
            chain.to_str().unwrap(),
            "--base-path",
            base.to_str().unwrap(),
            "--sync",
            "full",
            "--no-prometheus",
            "--port",
            "0",
            "--rpc-port",
            "0",
            "--flight-port",
            "0",
        ])
        .output()
        .unwrap();
        (empty_directory, base, store, output)
    });
    for (empty_directory, base, store, output) in outcomes {
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("--sync full follows GRANDPA from genesis"), "{stderr}");
        let admission =
            shukuzo_store::Store::admit_directory(&store, shukuzo_node::service::CACHE_BYTES)
                .unwrap();
        assert!(!admission.exists(), "{}: {stderr}", store.display());
        assert!(!base.join("chains/generated/network").exists(), "{}: {stderr}", base.display());
        if empty_directory {
            assert_eq!(fs::read_dir(&store).unwrap().count(), 0, "{stderr}");
        } else {
            assert!(!base.exists(), "{}: {stderr}", base.display());
        }
    }
}

#[test]
fn compatibility_refusal_precedes_effects_and_warnings() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    let output = command(&[
        "--chain",
        "absent-chain.json",
        "--base-path",
        base.to_str().unwrap(),
        "--unsafe-force-node-key-generation",
        "--node-key",
        "private-value",
    ])
    .output()
    .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    assert!(stderr.starts_with("error: --node-key: refused; "), "{stderr}");
    assert!(!stderr.contains("private-value"));
    assert!(!stderr.contains("warning:"));
    assert_eq!(output.stdout, b"");
    assert!(!base.exists());
}

#[test]
fn malformed_refused_values_name_the_remedy_before_effects() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    for (scope, option, remedy) in [
        ("", "--network-backend", "omit --network-backend"),
        ("", "--keep-blocks", "Use --blocks-pruning"),
        ("import", "--keep-blocks", "Use --blocks-pruning"),
        ("query", "--tracing-receiver", "use --log or RUST_LOG"),
    ] {
        let argument = format!("{option}=private-value");
        let mut child = command(&[]);
        if !scope.is_empty() {
            let _ = child.arg(scope);
        }
        let _ = child.args(["--base-path", base.to_str().unwrap(), argument.as_str()]);
        let output = collected(&mut child, None, wait::START);
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(2), "{stderr}");
        assert_eq!(stderr.lines().count(), 1, "{stderr}");
        assert!(stderr.starts_with(&format!("error: {option}: refused; ")), "{stderr}");
        assert!(stderr.contains(remedy), "{stderr}");
        assert!(!stderr.contains("private-value"), "{stderr}");
        assert!(output.stdout.is_empty(), "{stderr}");
        assert!(!base.exists());
    }
}

#[test]
fn compatibility_refusals_survive_disabled_logging() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    for (flags, option) in [
        (&["--unsafe-force-node-key-generation"][..], "--unsafe-force-node-key-generation"),
        (&["--sync", "fast"][..], "--sync"),
        (&["--sync", "fast-unsafe"][..], "--sync"),
    ] {
        let output = command(&[
            "--chain",
            "absent-chain.json",
            "--base-path",
            base.to_str().unwrap(),
            "--log",
            "off",
        ])
        .args(flags)
        .output()
        .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(2), "{stderr}");
        assert_eq!(stderr.lines().count(), 1, "{stderr}");
        assert!(stderr.starts_with(&format!("error: {option}: refused; ")), "{stderr}");
        assert!(!stderr.contains("warning:"), "{stderr}");
        assert!(output.stdout.is_empty(), "{stderr}");
        assert!(!base.exists());
    }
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
    let expected = store.value(&first, CODE).unwrap();
    assert!(expected.is_some());
    drop(store);

    let chain = directory.path().join("chain.json");
    fs::write(&chain, &generated.document).unwrap();
    let key = directory.path().join("bad-key");
    fs::write(&key, [0]).unwrap();
    let executor =
        Path::new(&store_directory(&base, &generated.document)).parent().unwrap().join("executor");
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
        "--listen-addr=/ip4/127.0.0.1/tcp/0",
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

    let store = setup::store(&store_directory(&base, &generated.document), &generated.document, 32);
    assert_eq!(store.pruning().states.unwrap().get(), 101);
    assert_eq!(store.window(), window);
    assert_eq!(store.value(&first, CODE).unwrap(), expected);
}

/// A store of `document` under `base` that keeps 101 states and 101 bodies.
fn windowed(base: &Path, document: &[u8]) -> Arc<shukuzo_store::Store> {
    fs::create_dir_all(Path::new(&store_directory(base, document)).parent().unwrap()).unwrap();
    shukuzo_store::Store::open(
        &store_directory(base, document),
        setup::chain(document, 32),
        Vec::new(),
        Some(shukuzo_store::pruning::Pruning {
            states: core::num::NonZeroU32::new(101),
            blocks: core::num::NonZeroU32::new(101),
        }),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::support::pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: shukuzo_node::service::CACHE_BYTES },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap()
}

#[derive(Clone, Copy)]
enum ForeignExecution {
    Ledger,
    Checkpoint,
}

/// Relative names of every directory and file, with the contents of each file.
fn data_image(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut image = BTreeMap::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            let contents = if entry.file_type().unwrap().is_dir() {
                directories.push(path);
                None
            } else {
                Some(fs::read(path).unwrap())
            };
            let _ = image.insert(relative, contents);
        }
    }
    image
}

fn execution_format_refusal(artifact: ForeignExecution, check: bool) {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("base");
    let path = store_directory(&base, &document);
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
    let (database, name, opened) = match artifact {
        ForeignExecution::Ledger => (executions.join("requests.redb"), "request ledger", 1),
        ForeignExecution::Checkpoint => {
            let accepted = executions.join("0-1");
            fs::create_dir(&accepted).unwrap();
            (accepted.join("state.redb"), "execution checkpoint", 2)
        }
    };
    let newer = opened + 1;
    let db = redb::Database::create(&database).unwrap();
    let write = db.begin_write().unwrap();
    match artifact {
        ForeignExecution::Ledger => {
            let version = redb::TableDefinition::<(), u32>::new("version");
            let _ = write.open_table(version).unwrap().insert((), newer).unwrap();
        }
        ForeignExecution::Checkpoint => {
            let metadata = redb::TableDefinition::<(), &[u8]>::new("metadata");
            let _ = write
                .open_table(metadata)
                .unwrap()
                .insert((), [newer.to_le_bytes().as_slice(), &[255]].concat().as_slice())
                .unwrap();
        }
    }
    write.commit().unwrap();
    drop(db);
    let mut dirty = fs::read(&database).unwrap();
    dirty[9] = (dirty[9] | 2) & !4;
    fs::write(&database, dirty).unwrap();
    assert!(matches!(
        redb::ReadOnlyDatabase::open(&database),
        Err(redb::DatabaseError::RepairAborted)
    ));

    let before = data_image(&base);
    let key = path.join("configured-key");
    let expected = format!(
        "{name} version {newer} is newer than version {opened}, the newest this binary opens; keep the store as it is and open it with a Shukuzo at least as new as the one that wrote it"
    );
    let admitted = shukuzo_store::Store::admit_directory(&path, shukuzo_node::service::CACHE_BYTES);
    let mut cli = if check { command(&["check-store"]) } else { command(&[]) };
    let _ = cli.args(["--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()]);
    if !check {
        let _ = cli.args([
            "--blocks-per-file=32",
            "--sync=full",
            "--no-prometheus",
            "--reserved-only",
            "--state-pruning=all",
            "--listen-addr=/ip4/127.0.0.1/tcp/0",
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
    let after = data_image(&base);
    assert_eq!(after.keys().collect::<Vec<_>>(), before.keys().collect::<Vec<_>>());
    for (path, bytes) in &before {
        assert!(&after[path] == bytes, "{}", path.display());
    }
    assert!(!path.parent().unwrap().join("executor").exists());
    assert!(!path.parent().unwrap().join("offchain").exists());
    assert!(!key.exists());
}

#[test]
fn startup_refuses_a_dirty_foreign_request_ledger_without_writing() {
    execution_format_refusal(ForeignExecution::Ledger, false);
}

#[test]
fn check_store_refuses_a_dirty_foreign_request_ledger_without_writing() {
    execution_format_refusal(ForeignExecution::Ledger, true);
}

#[test]
fn startup_refuses_a_dirty_foreign_execution_checkpoint_without_writing() {
    execution_format_refusal(ForeignExecution::Checkpoint, false);
}

#[test]
fn check_store_refuses_a_dirty_foreign_execution_checkpoint_without_writing() {
    execution_format_refusal(ForeignExecution::Checkpoint, true);
}

/// A damaged execution checkpoint is derived state the node discards: `check-store` reports it
/// with its path and changes nothing, and the node warns that it discards it, with its path and
/// cause, and removes it. Standard error is no terminal here, so the warning is the logfmt line.
#[test]
fn a_damaged_checkpoint_is_reported_by_check_store_and_discarded_with_a_warning() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("base");
    let path = store_directory(&base, &document);
    let store = setup::store(&path, &document, 32);
    let closed = store.closed();
    drop(store);
    assert!(closed.wait(wait::START));
    let accepted = path.join("executions").join("0-1");
    fs::create_dir_all(&accepted).unwrap();
    let database = accepted.join("state.redb");
    fs::write(&database, b"").unwrap();

    let mut check = command(&["check-store"]);
    let _ = check.args(["--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()]);
    let output = collected(&mut check, None, wait::START);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains(database.to_str().unwrap()), "{stderr}");
    assert!(database.exists(), "check-store changes nothing");

    let (running, lines) = node(&chain, &base);
    let deadline = wait::Deadline::new(wait::START);
    let mut seen = Vec::new();
    let warning = loop {
        let line = line(&lines, &deadline, "the damaged checkpoint's warning", &seen);
        if line.contains(" WARN  Checkpoint discarded=") {
            break line;
        }
        seen.push(line);
    };
    assert!(warning.contains(&format!("discarded={}", accepted.display())), "{warning}");
    assert!(warning.contains("cause=\"database file is empty\""), "{warning}");
    let _ = running.stop("-INT", wait::START);
    assert!(!accepted.exists(), "the node removes the checkpoint it discards");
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
        ("executions", outside.as_path()),
        ("executions/accepted", outside.as_path()),
        ("executions/requests.redb", target_file.as_path()),
        ("executions/accepted/state.redb", target_file.as_path()),
    ] {
        let fixture = tempfile::tempdir_in(directory.path()).unwrap();
        let base = fixture.path();
        let path = store_directory(base, &document);
        let store = setup::store(&path, &document, 32);
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(wait::START));
        let before =
            ["store.redb", "state.redb"].map(|database| fs::read(path.join(database)).unwrap());
        let link = path.join(name);
        fs::create_dir_all(link.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(target, &link).unwrap();

        let error =
            shukuzo_store::Store::admit_directory(&path, shukuzo_node::service::CACHE_BYTES)
                .expect_err("execution links must be refused");
        if name == "executions" {
            assert!(
                matches!(
                    &error,
                    shukuzo_store::StoreError::Open(cause)
                        if cause.kind() == std::io::ErrorKind::NotADirectory
                ),
                "{name}: {error}"
            );
        } else {
            let cause = match &error {
                shukuzo_store::StoreError::ExecutionEntry { cause, path } => {
                    assert_eq!(*path, link);
                    cause.as_ref()
                }
                _ => &error,
            };
            assert!(matches!(cause, shukuzo_store::StoreError::Inspect(_)), "{name}: {error}");
        }
        assert_eq!(fs::read_link(&link).unwrap(), target);
        assert_eq!(fs::read(&target_file).unwrap(), b"outside the store");
        for (database, bytes) in ["store.redb", "state.redb"].into_iter().zip(before) {
            assert_eq!(fs::read(path.join(database)).unwrap(), bytes);
        }
    }
}

#[test]
fn check_store_command_checks_pages_offline() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("base");
    let path = store_directory(&base, &document);
    let args =
        ["check-store", "--chain", chain.to_str().unwrap(), "--base-path", base.to_str().unwrap()];
    let store = setup::store(&path, &document, 32);
    let locked = collected(&mut command(&args), None, wait::START);
    assert!(!locked.status.success());
    let stderr = String::from_utf8_lossy(&locked.stderr);
    assert!(stderr.contains("another Shukuzo process has this store open"), "{stderr}");
    assert!(!stderr.contains("--connect"), "{stderr}");
    drop(store);
    assert_eq!(run(&args).stdout, b"Store integrity: ok\n");
}

/// A query of a store another process holds names the Flight SQL connection; the node's own
/// refusal of the same store names no command option.
#[test]
fn query_of_a_held_store_names_its_connection() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &document).unwrap();
    let base = directory.path().join("base");
    let store = setup::store(&store_directory(&base, &document), &document, 32);
    let args = [
        "query",
        "--chain",
        chain.to_str().unwrap(),
        "--base-path",
        base.to_str().unwrap(),
        "SELECT 1",
    ];
    let held = collected(&mut command(&args), None, wait::START);
    drop(store);
    assert!(!held.status.success());
    let stderr = String::from_utf8_lossy(&held.stderr);
    assert!(
        stderr.contains(
            "another Shukuzo process has this store open; to query it, connect to its Flight SQL endpoint with --connect"
        ),
        "{stderr}"
    );
}

#[test]
fn documented_backup_check_preserves_the_backup_and_restores_reads() {
    let directory = shukuzo_test_utils::directory::scratch();
    let base = directory.path().join("base");
    let (store, generated) = setup::native(&base, 29, 31, |base, document| {
        setup::store(&store_directory(base, document), document, 32)
    });
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Item");
    let expected = store.state().unwrap().storage(&key).unwrap();
    let head = store.head();
    drop(store);
    let chain = directory.path().join("chain.json");
    fs::write(&chain, &generated.document).unwrap();
    let backup = directory.path().join("backup");
    shukuzo_test_utils::directory::copy(&base, &backup);
    let backup_store = store_directory(&backup, &generated.document);
    let hashes = ["store.redb", "state.redb"]
        .map(|name| sp_crypto_hashing::blake2_256(&fs::read(backup_store.join(name)).unwrap()));
    let working = directory.path().join("working");
    shukuzo_test_utils::directory::copy(&backup, &working);
    let document = include_str!("../../../../docs/OPERATING.md");
    let example = document.lines().find(|text| text.starts_with("shukuzo check-store ")).unwrap();
    let args: Vec<_> = example
        .split_whitespace()
        .skip(1)
        .map(|arg| match arg {
            "SPEC" => chain.to_str().unwrap(),
            "WORKING_BASE" => working.to_str().unwrap(),
            arg => arg,
        })
        .collect();
    assert_eq!(run(&args).stdout, b"Store integrity: ok\n");
    let restored =
        setup::store(&store_directory(&working, &generated.document), &generated.document, 32);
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
    let (_node, lines) = node(&chain, &directory.path().join("base"));
    let [address, ..] = announced(&lines);
    let health = rpc(&address, "system_health", serde_json::json!([]), wait::ANSWER);
    assert!(health["peers"].is_u64(), "{health}");
    // reason: the SDK's telemetry worker dials as soon as the services register, before the
    // servers announce; a further wait covers a slow dial.
    drop(lines.recv_timeout(Duration::from_secs(3)));
    assert_eq!(endpoint.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
}
