//! The SDK's own JSON-RPC server (`sc_rpc_server::start_server`) and the node's server over the
//! same method handlers and store, sent the same bytes over raw sockets: HTTP answers compare by
//! status, the named headers and the body's bytes; WebSocket sessions compare by the server's frames in
//! order. Subscription ids come from one `Sequence` per server, so both hand out the same ids.

#[path = "../../../../node/src/rpc/server/tests/wire.rs"]
#[expect(
    dead_code,
    reason = "These comparisons replace the shared connection and exchange with calls bounded by one deadline."
)]
mod wire;

use core::net::SocketAddr;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Instant;

use jsonrpsee::core::traits::IdProvider;
use jsonrpsee::types::SubscriptionId;
use sc_client_api::Finalizer as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_rpc_server::RpcEndpoint;
use sc_service::config::RpcBatchRequestConfig;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_test_support::{generated, history};
use shukuzo_test_utils::wait;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, InMemoryBackend};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::rpc::differential::wire::{
    Answer, Connection, Fin, PAUSE, UPGRADE, call, closed, frame, hosted, parse, post,
};
use crate::rpc::{Node, configured, document, genesis, genesis_state, writes};

/// Blocks per file of the served store, so the chain's first ranges close.
const BLOCKS_PER_FILE: u32 = 32;
/// The served chain's head; every block is finalized.
const HEAD: u32 = 70;
/// The batch limit the cases' servers serve.
const BATCHES: RpcBatchRequestConfig = RpcBatchRequestConfig::Limit(4);
/// One mebibyte, the unit of the request and response limits.
const MEBIBYTE: usize = 1024 * 1024;

/// Sets the limits both servers serve, small enough for a case to cross each, with `batches`:
/// one allowed origin, 1 MiB requests and answers and two subscriptions per connection, on the
/// configuration and each endpoint, whose values the server reads.
fn limited(rpc: &mut sc_service::config::RpcConfiguration, batches: RpcBatchRequestConfig) {
    let cors = Some(vec![String::from("http://allowed.test")]);
    rpc.cors.clone_from(&cors);
    rpc.max_request_size = 1;
    rpc.max_response_size = 1;
    rpc.max_subs_per_conn = 2;
    rpc.batch_config = batches;
    for endpoint in rpc.addr.iter_mut().flatten() {
        endpoint.cors.clone_from(&cors);
        endpoint.max_payload_in_mb = 1;
        endpoint.max_payload_out_mb = 1;
        endpoint.max_subscriptions_per_connection = 2;
        endpoint.batch_config = batches;
    }
}
/// Subscription ids `s0`, `s1`, ... in the order a server hands them out.
#[derive(Debug, Clone, Default)]
struct Sequence(Arc<AtomicU64>);

impl IdProvider for Sequence {
    fn next_id(&self) -> SubscriptionId<'static> {
        SubscriptionId::Str(format!("s{}", self.0.fetch_add(1, Ordering::Relaxed)).into())
    }
}

impl sc_rpc_server::SubscriptionIdProvider for Sequence {}

/// The keys the served chain writes.
const FIRST: &[u8] = b"first";
const LONG: [u8; 40] = [7; 40];
const ABSENT: &[u8] = b"absent";
const LARGE: &[u8] = b"large";
const PREFIX: &[u8] = b"pk";

/// A node over a finalized generated chain and the SDK's server over the node's own module.
struct Pair {
    node: Node,
    sdk: sc_rpc_server::Server,
    hashes: Vec<sp_core::H256>,
    /// The best block and its state, which a block imported above extends.
    best: (Header, InMemoryBackend<BlakeTwo256>),
}

impl Pair {
    /// The pair serving through `last` under `limited` with `batches` and the flags `extra`.
    async fn start(
        path: &std::path::Path,
        batches: RpcBatchRequestConfig,
        extra: &[&str],
        last: u32,
    ) -> Self {
        Self::start_pinned(path, batches, extra, last, &[]).await
    }

    /// Starts the pair with the stated SDK pins installed before finality runs.
    async fn start_pinned(
        path: &std::path::Path,
        batches: RpcBatchRequestConfig,
        extra: &[&str],
        last: u32,
        pinned: &[u32],
    ) -> Self {
        let flags = ["--sync=full"].iter().chain(extra).copied().collect::<Vec<_>>();
        let document = document(genesis());
        let (mut config, command) =
            crate::node::configuration(&document, path, &flags, BLOCKS_PER_FILE);
        limited(&mut config.rpc, batches);
        config.rpc.id_provider = Some(Box::new(Sequence::default()));
        let endpoint = endpoint(&config.rpc);
        let node = configured(config, command, &document);
        let mut state = genesis_state();
        let mut head: Header = generated::genesis();
        let mut hashes = vec![head.hash()];
        for number in 1..=last {
            let changes: Vec<(Vec<u8>, Option<Vec<u8>>)> = match number {
                1 => {
                    vec![(FIRST.to_vec(), Some(b"a".to_vec())), (LONG.to_vec(), Some(vec![1; 64]))]
                }
                2 => vec![(LARGE.to_vec(), Some(vec![0xAB; MEBIBYTE]))],
                3 => (0..5_u8)
                    .map(|key| ([PREFIX, &[key]].concat(), Some(vec![key])))
                    .chain([(b"pk-solo".to_vec(), Some(b"v".to_vec()))])
                    .collect(),
                30 => vec![(FIRST.to_vec(), Some(b"b".to_vec()))],
                60 => vec![(LONG.to_vec(), Some(vec![2; 64])), (FIRST.to_vec(), None)],
                _ => Vec::new(),
            };
            let rows = changes
                .iter()
                .map(|(key, value)| (key.as_slice(), value.as_deref()))
                .collect::<Vec<_>>();
            head = node.import(&head, &mut state, writes(None, &rows), NewBlockState::Best);
            hashes.push(head.hash());
        }
        for &number in pinned {
            let at = usize::try_from(number).unwrap();
            node.store.pin_block(hashes[at]).unwrap();
        }
        node.client.finalize_block(head.hash(), None, true).unwrap();
        let sdk = sdk(&node, endpoint).await;
        Self { node, sdk, hashes, best: (head, state) }
    }

    /// Imports a best block above the best one, unfinalized, writing `value` to `FIRST`.
    fn unfinalized(&mut self, value: &[u8]) -> sp_core::H256 {
        let (parent, state) = &mut self.best;
        let header = self.node.import(
            parent,
            state,
            writes(None, &[(FIRST, Some(value))]),
            NewBlockState::Best,
        );
        *parent = header;
        parent.hash()
    }

    /// The SDK's server, then the node's.
    fn servers(&self) -> [(&'static str, SocketAddr); 2] {
        [("sdk", self.sdk.listen_addrs()[0]), ("node", self.node.address())]
    }

    async fn shutdown(self) {
        let stopped = self.sdk.handle().clone();
        drop(self.sdk);
        wait::completed("the SDK RPC server stops", stopped.stopped()).await;
        self.node.shutdown().await;
    }
}

/// The SDK's endpoint for the node's RPC configuration `rpc`, on a free local port.
fn endpoint(rpc: &sc_service::config::RpcConfiguration) -> RpcEndpoint {
    RpcEndpoint {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        is_optional: false,
        retry_random_port: false,
        batch_config: rpc.batch_config,
        max_connections: rpc.max_connections,
        max_payload_in_mb: rpc.max_request_size,
        max_payload_out_mb: rpc.max_response_size,
        max_subscriptions_per_connection: rpc.max_subs_per_conn,
        max_buffer_capacity_per_connection: rpc.message_buffer_capacity,
        rate_limit: rpc.rate_limit,
        rate_limit_trust_proxy_headers: rpc.rate_limit_trust_proxy_headers,
        rate_limit_whitelisted_ips: rpc.rate_limit_whitelisted_ips.clone(),
        cors: rpc.cors.clone(),
        rpc_methods: rpc.methods,
    }
}

/// The methods the node serves below its method table, each alias under its own name.
const WITHDRAWN: [&str; 14] = [
    "chain_getHeader",
    "chain_getBlockHash",
    "chain_getHead",
    "state_getStorage",
    "state_getStorageAt",
    "state_getRuntimeVersion",
    "chain_getRuntimeVersion",
    "state_getKeys",
    "state_getPairs",
    "state_getKeysPaged",
    "state_getKeysPagedAt",
    "childstate_getKeys",
    "childstate_getKeysPaged",
    "childstate_getKeysPagedAt",
];

/// The SDK's own server on `endpoint` over `node`'s method handlers.
async fn sdk(node: &Node, endpoint: RpcEndpoint) -> sc_rpc_server::Server {
    let mut rpc_api = (*node.rpc.handle()).clone();
    // reason: the SDK server installs discovery itself, and Aura assemblies omit BABE.
    assert!(rpc_api.remove_method("rpc_methods").is_some());
    if matches!(
        node.consensus.state().borrow().as_ref(),
        shukuzo_node::service::ConsensusMode::Aura
    ) {
        assert!(rpc_api.remove_method("babe_epochAuthorship").is_some());
    }
    // reason: the node answers its point reads and key enumerations below its method table; the
    // SDK server answers them by the SDK's own handlers over the same client.
    let mut withdrawn = node.sdk(&[], sc_rpc_api::DenyUnsafe::No);
    let names: Vec<_> = withdrawn.method_names().collect();
    for name in names {
        if !WITHDRAWN.contains(&name) {
            let _ = withdrawn.remove_method(name);
        }
    }
    assert_eq!(withdrawn.method_names().count(), WITHDRAWN.len());
    rpc_api.merge(withdrawn).unwrap();
    sc_rpc_server::start_server(sc_rpc_server::Config {
        endpoints: vec![endpoint],
        metrics: None,
        rpc_api,
        id_provider: Some(Box::new(Sequence::default())),
        tokio_handle: tokio::runtime::Handle::current(),
    })
    .await
    .unwrap()
}

/// `bytes` as a `0x` hex string.
fn hex(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// A connection to `address`, with the socket's connect, read and write waits bounded.
fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&address, wait::ANSWER).unwrap();
    stream.set_nodelay(true).unwrap();
    stream.set_read_timeout(Some(wait::ANSWER)).unwrap();
    stream.set_write_timeout(Some(wait::ANSWER)).unwrap();
    stream
}

#[expect(clippy::disallowed_methods, reason = "the raw RPC waits own their deadline clock")]
fn deadline() -> Instant {
    Instant::now() + wait::ANSWER
}

#[expect(clippy::disallowed_methods, reason = "the raw RPC waits own their deadline clock")]
fn remaining(deadline: Instant) -> Duration {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .expect("raw RPC exchange exceeded its deadline")
}

/// Takes the result of bounding a socket's next wait. macOS refuses a socket option with
/// `EINVAL` once both directions of the connection are shut, where a read or write no longer waits.
fn bound(set: std::io::Result<()>) {
    if let Err(error) = set {
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{error}");
    }
}

/// What the server at `address` writes when `pieces` are written in turn, `pause` apart, read
/// until `done` holds of what arrived or the server closes.
fn exchange(
    address: SocketAddr,
    pieces: &[&[u8]],
    pause: Duration,
    done: impl Fn(&Answer) -> bool,
) -> Answer {
    let deadline = deadline();
    let mut stream = connect(address);
    for (index, piece) in pieces.iter().enumerate() {
        if index > 0 {
            let (_gate, wait) = std::sync::mpsc::channel::<()>();
            assert_eq!(wait.recv_timeout(pause), Err(std::sync::mpsc::RecvTimeoutError::Timeout));
        }
        bound(stream.set_write_timeout(Some(remaining(deadline))));
        // reason: a server that refuses early may close before the client wrote everything.
        if stream.write_all(&hosted(piece, &address)).is_err() {
            break;
        }
    }
    let mut received = Vec::new();
    let mut chunk = [0_u8; 1 << 14];
    loop {
        let answer = parse(&received, Connection::Open);
        if done(&answer) {
            return answer;
        }
        bound(stream.set_read_timeout(Some(remaining(deadline))));
        match stream.read(&mut chunk) {
            Ok(0) => return parse(&received, Connection::Closed),
            Ok(read) => received.extend_from_slice(&chunk[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                return parse(&received, Connection::Closed);
            }
            Err(error) => panic!("{address}: {error} after {}", String::from_utf8_lossy(&received)),
        }
    }
}

/// The block and state reads at each point the served chain reaches: its oldest block (genesis), a
/// block inside its first closed file range, head-50, head-1 and the head; `state_call` runs
/// `Core_version`, which the node's memo answers on its second call.
fn chain_reads(hashes: &[sp_core::H256]) -> Vec<(String, String)> {
    let points = [
        ("oldest", 0),
        ("closed", 5),
        ("head-50", HEAD - 50),
        ("head-1", HEAD - 1),
        ("head", HEAD),
    ];
    let mut calls = Vec::new();
    for (point, number) in points {
        let hash = hashes[usize::try_from(number).unwrap()];
        for (method, params) in [
            ("chain_getHeader", json!([hash])),
            ("chain_getBlockHash", json!([number])),
            ("chain_getBlock", json!([hash])),
            ("state_getStorage", json!([hex(FIRST), hash])),
            ("state_queryStorageAt", json!([[hex(FIRST), hex(&LONG), hex(ABSENT)], hash])),
            ("state_getKeysPaged", json!([hex(PREFIX), 10, null, hash])),
            ("state_getRuntimeVersion", json!([hash])),
            ("state_call", json!(["Core_version", "0x", hash])),
        ] {
            calls.push((format!("{method}@{point}"), method.to_owned(), params));
        }
    }
    calls
        .into_iter()
        .enumerate()
        .map(|(id, (name, method, params))| (name, call(&json!(id + 1), &method, &params)))
        .collect()
}

/// Every parameter form and error of the point reads the node answers below its method table:
/// `chain_getHeader`, `chain_getBlockHash`/`chain_getHead` and
/// `state_getStorage`/`state_getStorageAt`, with ids of each form; each a request body.
fn points(hashes: &[sp_core::H256]) -> Vec<(String, String)> {
    let head = hashes[usize::try_from(HEAD).unwrap()];
    let closed = hashes[5];
    let unknown = sp_core::H256::repeat_byte(0x5A);
    let mut requests = vec![
        (
            "header absent params",
            r#"{"jsonrpc":"2.0","id":1,"method":"chain_getHeader"}"#.to_owned(),
        ),
        (
            "header null params",
            r#"{"jsonrpc":"2.0","id":1,"method":"chain_getHeader","params":null}"#.to_owned(),
        ),
        (
            "header spaced params",
            format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"chain_getHeader","params": [ "{}" ] }}"#,
                hex(head.as_bytes())
            ),
        ),
        (
            "block hash list spaced",
            r#"{"jsonrpc":"2.0","id":1,"method":"chain_getBlockHash","params":[ [0, 1] ]}"#
                .to_owned(),
        ),
        (
            "id u64 max",
            r#"{"jsonrpc":"2.0","id":18446744073709551615,"method":"chain_getHeader","params":[]}"#
                .to_owned(),
        ),
        (
            "id escaped",
            "{\"jsonrpc\":\"2.0\",\"id\":\"a\\\"b\u{e9}\\n\",\"method\":\"chain_getBlockHash\",\"params\":[1]}"
                .to_owned(),
        ),
        (
            "id null",
            r#"{"jsonrpc":"2.0","id":null,"method":"state_getStorage","params":["0x6669727374"]}"#
                .to_owned(),
        ),
        (
            "method escaped",
            r#"{"jsonrpc":"2.0","id":1,"method":"chain_getHeader","params":[]}"#.to_owned(),
        ),
    ];
    let forms: [(&str, &str, Value); 46] = [
        ("header", "chain_getHeader", json!([])),
        ("header", "chain_getHeader", json!([null])),
        ("header", "chain_getHeader", json!([head])),
        ("header", "chain_getHeader", json!([closed])),
        ("header", "chain_getHeader", json!([hashes[0]])),
        ("header", "chain_getHeader", json!([unknown])),
        ("header", "chain_getHeader", json!([head, "extra"])),
        ("header", "chain_getHeader", json!(["0x12"])),
        ("header", "chain_getHeader", json!(["x"])),
        ("header", "chain_getHeader", json!([1])),
        ("header", "chain_getHeader", json!([[head]])),
        ("header", "chain_getHeader", json!({"hash": head})),
        ("header", "chain_getHeader", json!({"hash": 1})),
        ("header", "chain_getHeader", json!({})),
        ("header", "chain_getHeader", json!("x")),
        ("block hash", "chain_getBlockHash", json!([])),
        ("block hash", "chain_getBlockHash", json!([null])),
        ("block hash", "chain_getBlockHash", json!([0])),
        ("block hash", "chain_getBlockHash", json!([HEAD])),
        ("block hash", "chain_getBlockHash", json!([HEAD + 1])),
        ("block hash", "chain_getBlockHash", json!(["0x5"])),
        ("block hash", "chain_getBlockHash", json!(["0xffffffff"])),
        ("block hash", "chain_getBlockHash", json!([4_294_967_295_u64])),
        ("block hash", "chain_getBlockHash", json!([4_294_967_296_u64])),
        ("block hash", "chain_getBlockHash", json!([-1])),
        ("block hash", "chain_getBlockHash", json!([1.5])),
        ("block hash", "chain_getBlockHash", json!([true])),
        ("block hash", "chain_getBlockHash", json!([[0, 1, HEAD + 1]])),
        ("block hash", "chain_getBlockHash", json!([[]])),
        ("block hash", "chain_getBlockHash", json!({"hash": 1})),
        ("block hash", "chain_getBlockHash", json!({"hash": [1, 2]})),
        ("head", "chain_getHead", json!([])),
        ("head", "chain_getHead", json!([3])),
        ("head", "chain_getHead", json!([[3]])),
        ("storage", "state_getStorage", json!([hex(FIRST)])),
        ("storage", "state_getStorage", json!([hex(FIRST), null])),
        ("storage", "state_getStorage", json!([hex(FIRST), closed])),
        ("storage", "state_getStorage", json!([hex(&LONG), head])),
        ("storage", "state_getStorage", json!([hex(ABSENT), head])),
        ("storage", "state_getStorage", json!([hex(FIRST), unknown])),
        ("storage", "state_getStorage", json!([hex(LARGE), head])),
        ("storage", "state_getStorage", json!([])),
        ("storage", "state_getStorage", json!(["0xzz"])),
        ("storage", "state_getStorage", json!([hex(FIRST), "0x12"])),
        ("storage", "state_getStorage", json!({"key": hex(FIRST), "hash": head})),
        ("storage at", "state_getStorageAt", json!([hex(&LONG), closed])),
    ];
    for (index, (name, method, params)) in forms.into_iter().enumerate() {
        requests.push((name, call(&json!(index + 10), method, &params)));
    }
    requests
        .into_iter()
        .enumerate()
        .map(|(index, (name, request))| (format!("point {name} {index}"), request))
        .collect()
}

/// Each `points` request alone, then in batches at the batch limit, as a name and a body.
fn point_bodies(hashes: &[sp_core::H256]) -> Vec<(String, String)> {
    let points = points(hashes);
    let batches = points
        .chunks(4)
        .enumerate()
        .map(|(index, batch)| {
            let bodies = batch.iter().map(|(_, body)| body.as_str()).collect::<Vec<_>>();
            (format!("point batch {index}"), format!("[{}]", bodies.join(",")))
        })
        .collect::<Vec<_>>();
    points.into_iter().chain(batches).collect()
}

/// A raw request that is not JSON-RPC over POST.
fn raw(text: &str) -> Vec<u8> {
    text.as_bytes().to_vec()
}

/// The HTTP cases: name and the pieces written in turn, `PAUSE` apart.
fn http_cases(hashes: &[sp_core::H256]) -> Vec<(String, Vec<Vec<u8>>)> {
    let head = hashes[usize::try_from(HEAD).unwrap()];
    let one = |body: &str| vec![post(body)];
    let block = call(&json!(1), "chain_getBlockHash", &json!([1]));
    let mut cases: Vec<(String, Vec<Vec<u8>>)> = chain_reads(hashes)
        .into_iter()
        .chain(point_bodies(hashes))
        .map(|(name, request)| (name, vec![post(&request)]))
        .collect();
    let oversized = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"chain_getBlockHash","params":["{}"]}}"#,
        "a".repeat(MEBIBYTE)
    );
    let chunked = |body: &str| {
        format!(
            "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
            body.len()
        )
        .into_bytes()
    };
    let notification = r#"{"jsonrpc":"2.0","method":"chain_getBlockHash","params":[1]}"#;
    let keep_alive = |body: &str| {
        format!(
            "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    };
    let named: Vec<(&str, Vec<Vec<u8>>)> = vec![
        ("rpc_methods", one(&call(&json!(1), "rpc_methods", &json!([])))),
        ("system_health", one(&call(&json!(1), "system_health", &json!([])))),
        ("large response", one(&call(&json!(1), "state_getStorage", &json!([hex(LARGE), head])))),
        ("malformed JSON", one(r#"{"jsonrpc":"2.0","#)),
        ("not JSON", one("x")),
        ("empty body", one("")),
        ("whitespace body", one("   ")),
        ("leading whitespace", one(&format!("  \n {block}"))),
        ("JSON string", one(r#""text""#)),
        ("wrong jsonrpc", one(r#"{"jsonrpc":"1.0","id":1,"method":"chain_getBlockHash","params":[1]}"#)),
        ("missing jsonrpc", one(r#"{"id":1,"method":"chain_getBlockHash","params":[1]}"#)),
        ("unknown method", one(&call(&json!(1), "chain_nothing", &json!([])))),
        ("oversized params error", one(&call(&json!(1), "chain_getHeader", &json!("\"".repeat(200_000))))),
        ("oversized params error in a batch", one(&format!("[{}]", call(&json!(1), "chain_getHeader", &json!("\"".repeat(200_000)))))),
        ("bad params", one(&call(&json!(1), "chain_getBlockHash", &json!(["x"])))),
        ("bad params type", one(&call(&json!(1), "state_getStorage", &json!([1])))),
        ("params object", one(&call(&json!(1), "chain_getBlockHash", &json!({"hash": 1})))),
        ("params scalar", one(r#"{"jsonrpc":"2.0","id":1,"method":"chain_getBlockHash","params":1}"#)),
        ("id string", one(&call(&json!("seven"), "chain_getBlockHash", &json!([1])))),
        ("id null", one(&call(&json!(null), "chain_getBlockHash", &json!([1])))),
        ("id float", one(r#"{"jsonrpc":"2.0","id":1.5,"method":"chain_getBlockHash","params":[1]}"#)),
        ("id negative", one(r#"{"jsonrpc":"2.0","id":-3,"method":"chain_getBlockHash","params":[1]}"#)),
        ("id object", one(r#"{"jsonrpc":"2.0","id":{},"method":"chain_getBlockHash","params":[1]}"#)),
        ("id escaped string", one("{\"jsonrpc\":\"2.0\",\"id\":\"a\\\"b\u{e9}\",\"method\":\"chain_getBlockHash\",\"params\":[1]}")),
        ("notification", one(notification)),
        ("duplicate field", one(r#"{"jsonrpc":"2.0","id":1,"id":2,"method":"chain_getBlockHash","params":[1]}"#)),
        ("unknown field", one(r#"{"jsonrpc":"2.0","id":1,"method":"chain_getBlockHash","params":[1],"extra":true}"#)),
        ("subscription over HTTP", one(&call(&json!(1), "chain_subscribeNewHeads", &json!([])))),
        ("batch mixed", one(&format!(
            r#"[{block},{notification},{{"foo":1}},{}]"#,
            call(&json!("u"), "chain_nothing", &json!([]))
        ))),
        ("batch with a scalar", one(&format!("[{block}, 5]"))),
        ("batch empty", one("[]")),
        ("batch notifications", one(&format!("[{notification},{notification}]"))),
        ("batch at the limit", one(&format!("[{block},{block},{block},{block}]"))),
        ("batch over the limit", one(&format!("[{block},{block},{block},{block},{block}]"))),
        ("batch malformed", one(&format!("[{block},"))),
        ("oversized request", one(&oversized)),
        ("oversized chunked request", vec![chunked(&oversized)]),
        ("chunked body", vec![chunked(&block)]),
        ("chunked body in pieces", {
            let body = block.as_bytes();
            vec![
                raw("POST / HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"),
                [format!("{:x}\r\n", 10).as_bytes(), &body[..10], b"\r\n"].concat(),
                [format!("{:x}\r\n", body.len() - 10).as_bytes(), &body[10..], b"\r\n0\r\n\r\n"].concat(),
            ]
        }),
        ("expect 100-continue", vec![
            format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", block.len()).into_bytes(),
            block.clone().into_bytes(),
        ]),
        ("HTTP/1.0", vec![format!("POST / HTTP/1.0\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{block}", block.len()).into_bytes()]),
        ("HTTP/1.0 keep-alive", vec![
            [
                format!("POST / HTTP/1.0\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{block}", block.len()).into_bytes(),
                format!("POST / HTTP/1.0\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{block}", block.len()).into_bytes(),
            ].concat(),
        ]),
        ("pipelined", vec![[keep_alive(&block), keep_alive(&call(&json!(2), "chain_getHeader", &json!([head]))), post(&call(&json!(3), "rpc_methods", &json!([])))].concat()]),
        ("pipelined with an error", vec![[keep_alive(&block), keep_alive("x"), post(&block)].concat()]),
        ("pipelined in pieces", vec![keep_alive(&block), post(&call(&json!(2), "chain_getHeader", &json!([head])))]),
        ("content-type text", vec![raw(&format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}", block.len()))]),
        ("content-type missing", vec![raw(&format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}", block.len()))]),
        ("content-type charset", vec![raw(&format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}", block.len()))]),
        ("GET /", vec![raw("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")]),
        ("repeated content-type, text first", vec![raw(&format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: text/plain\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}", block.len()))]),
        ("connection close then another connection field", vec![[raw(&format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nConnection: foo\r\n\r\n{block}", block.len())), post(&block)].concat()]),
        ("chunk size with whitespace", vec![raw(&format!("POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x} \t;a=b\r\n{block}\r\n0\r\n\r\n", block.len()))]),
        ("PUT /", vec![raw("PUT / HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")]),
        ("POST /other", vec![raw(&format!("POST /other HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}", block.len()))]),
        ("GET /health", vec![raw("GET /health HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")]),
        ("GET /health/readiness", vec![raw("GET /health/readiness HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")]),
    ];
    let refusals: Vec<(&str, Vec<Vec<u8>>)> = vec![
        (
            "POST /health",
            vec![raw(
                "POST /health HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )],
        ),
        (
            "GET /health?query",
            vec![raw("GET /health?x=1 HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")],
        ),
        (
            "refused Host",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nHost: foreign.test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}",
                block.len()
            ))],
        ),
        (
            "localhost Host",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nHost: localhost:{{port}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}",
                block.len()
            ))],
        ),
        (
            "missing Host",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}",
                block.len()
            ))],
        ),
        (
            "refused origin",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nHost: {{host}}\r\nOrigin: http://refused.test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{block}",
                block.len()
            ))],
        ),
        (
            "CORS preflight",
            vec![raw(
                "OPTIONS / HTTP/1.1\r\nHost: {host}\r\nOrigin: http://allowed.test\r\nAccess-Control-Request-Method: POST\r\nAccess-Control-Request-Headers: content-type\r\nConnection: close\r\n\r\n",
            )],
        ),
        (
            "CORS preflight refused origin",
            vec![raw(
                "OPTIONS / HTTP/1.1\r\nHost: {host}\r\nOrigin: http://refused.test\r\nAccess-Control-Request-Method: POST\r\nConnection: close\r\n\r\n",
            )],
        ),
        ("malformed head", vec![raw("GARBAGE\r\n\r\n")]),
        (
            "content-length and chunked",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{block}\r\n0\r\n\r\n",
                block.len(),
                block.len()
            ))],
        ),
        (
            "repeated content-length",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nContent-Length: {0}\r\nContent-Length: {0}\r\nConnection: close\r\n\r\n{block}",
                block.len()
            ))],
        ),
        (
            "unknown transfer coding",
            vec![raw(&format!(
                "POST / HTTP/1.1\r\nHost: {{host}}\r\nContent-Type: application/json\r\nTransfer-Encoding: gzip\r\nConnection: close\r\n\r\n{block}"
            ))],
        ),
        (
            "WebSocket upgrade from a refused Host",
            vec![raw(
                "GET / HTTP/1.1\r\nHost: foreign.test\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\nGET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n",
            )],
        ),
        (
            "WebSocket upgrade without a key",
            vec![raw(
                "GET / HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\r\nGET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n",
            )],
        ),
    ];
    cases.extend(named.into_iter().chain(refusals).map(|(name, pieces)| (name.to_owned(), pieces)));
    cases
}

/// One step of a WebSocket session.
enum Step {
    /// A text message; `{result:N}` is replaced by the string result of the answer to id `N`.
    Text(String),
    /// Raw client frames.
    Raw(Vec<u8>),
    /// Waits for the next `n` server frames.
    Next(usize),
    /// Text messages written together, then their answers, one each, paired by id: overlapping
    /// calls may be answered in any order.
    Together(Vec<String>),
    /// A subscription call, written again while its answer is the subscription limit's refusal,
    /// then its accepting answer; the refusals leave the session's frames. An unsubscribe answers
    /// once it removes the subscription, but its slot returns only when the subscription's task
    /// drops its sink, which may run after the next call (jsonrpsee-core 0.24.11
    /// `rpc_module.rs:1017-1028`, `subscription.rs:344`).
    Subscribe(String),
}

/// A call in its own text message, then its one answer.
fn asked(request: String) -> [Step; 2] {
    [Step::Text(request), Step::Next(1)]
}

/// The WebSocket sessions: name and the session's steps; every session ends with a client close.
fn ws_sessions(hashes: &[sp_core::H256]) -> Vec<(String, Vec<Step>)> {
    let head = hashes[usize::try_from(HEAD).unwrap()];
    let block = |id: u32| call(&json!(id), "chain_getBlockHash", &json!([1]));
    let notification = r#"{"jsonrpc":"2.0","method":"chain_getBlockHash","params":[1]}"#;
    let chain_reads =
        chain_reads(hashes).into_iter().flat_map(|(_, request)| asked(request)).collect();
    let mut errors = Vec::new();
    for request in [
        r#"{"jsonrpc":"2.0","#.to_owned(),
        "x".to_owned(),
        "   ".to_owned(),
        format!("  \n {}", block(1)),
        r#"{"jsonrpc":"1.0","id":2,"method":"chain_getBlockHash","params":[1]}"#.to_owned(),
        call(&json!(3), "chain_nothing", &json!([])),
        call(&json!(4), "chain_getBlockHash", &json!(["x"])),
        call(&json!("seven"), "chain_getBlockHash", &json!([1])),
        call(&json!(null), "chain_getBlockHash", &json!([1])),
        call(&json!(5), "state_getStorage", &json!([hex(LARGE), head])),
        format!(
            r#"[{},{notification},{{"foo":1}},{}]"#,
            block(6),
            call(&json!("u"), "chain_nothing", &json!([]))
        ),
        format!("[{}, 5]", block(19)),
        "[]".to_owned(),
        format!("[{},{},{},{}]", block(7), block(8), block(9), block(10)),
        format!("[{},{},{},{},{}]", block(11), block(12), block(13), block(14), block(15)),
        format!("[{},", block(16)),
    ] {
        errors.extend(asked(request));
    }
    errors.extend([
        Step::Text(notification.to_owned()),
        Step::Text(format!("[{notification}]")),
        // reason: an id that is not a u64, a string or null fails `Request` and parses as a
        // notification, which is not answered (jsonrpsee-server 0.24.11 `server.rs:1287-1290`).
        Step::Text(
            r#"{"jsonrpc":"2.0","id":1.5,"method":"chain_getBlockHash","params":[1]}"#.to_owned(),
        ),
        Step::Text(
            r#"{"jsonrpc":"2.0","id":-3,"method":"chain_getBlockHash","params":[1]}"#.to_owned(),
        ),
        Step::Text(
            r#"{"jsonrpc":"2.0","id":{},"method":"chain_getBlockHash","params":[1]}"#.to_owned(),
        ),
        Step::Text(block(17)),
        Step::Next(1),
        Step::Raw(frame(Fin::Final, 0x2, block(18).as_bytes())),
        Step::Next(1),
    ]);
    let oversized = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"chain_getBlockHash","params":["{}"]}}"#,
        "a".repeat(MEBIBYTE)
    );
    let fragmented = block(2);
    let (part, rest) = fragmented.as_bytes().split_at(9);
    let overlapping = vec![
        call(&json!(1), "state_getMetadata", &json!([head])),
        call(&json!(2), "chain_getBlockHash", &json!([1])),
        call(&json!(3), "state_call", &json!(["Core_version", "0x", head])),
        call(&json!(4), "state_getStorage", &json!([hex(&LONG), head])),
        call(&json!(5), "chain_getBlock", &json!([head])),
        call(&json!(6), "chain_nothing", &json!([])),
        format!("[{},{}]", block(7), block(8)),
        call(&json!(9), "state_call", &json!(["Core_version", "0x", head])),
        call(&json!(10), "chain_getHeader", &json!([head])),
    ];
    let points = point_bodies(hashes).into_iter().flat_map(|(_, request)| asked(request)).collect();
    vec![
        ("chain reads".to_owned(), chain_reads),
        ("point reads".to_owned(), points),
        ("overlapping calls in one write".to_owned(), vec![Step::Together(overlapping)]),
        ("errors, ids and batches".to_owned(), errors),
        (
            "subscribe, receive, unsubscribe".to_owned(),
            vec![
                Step::Text(call(&json!(1), "chain_subscribeNewHeads", &json!([]))),
                Step::Next(2),
                Step::Text(call(&json!(2), "chain_unsubscribeNewHeads", &json!(["{result:1}"]))),
                Step::Next(1),
                Step::Text(call(&json!(3), "chain_unsubscribeNewHeads", &json!(["unknown"]))),
                Step::Next(1),
                Step::Text(call(&json!(4), "chain_subscribeFinalizedHeads", &json!([]))),
                Step::Next(2),
                Step::Subscribe(call(&json!(5), "chain_subscribeAllHeads", &json!([]))),
                Step::Next(1),
                Step::Text(call(&json!(6), "chain_subscribeNewHeads", &json!([]))),
                Step::Next(1),
                Step::Text(call(
                    &json!(7),
                    "chain_unsubscribeFinalizedHeads",
                    &json!(["{result:4}"]),
                )),
                Step::Next(1),
                Step::Subscribe(call(&json!(8), "chain_subscribeNewHeads", &json!([]))),
                Step::Next(1),
            ],
        ),
        (
            "chainHead follow, storage, header, unfollow".to_owned(),
            vec![
                Step::Text(call(&json!(1), "chainHead_v1_follow", &json!([false]))),
                Step::Next(2),
                Step::Text(call(
                    &json!(2),
                    "chainHead_v1_storage",
                    &json!(["{result:1}", head, [{"key": hex(&LONG), "type": "value"}], null]),
                )),
                Step::Next(3),
                Step::Text(call(&json!(3), "chainHead_v1_header", &json!(["{result:1}", head]))),
                Step::Next(1),
                Step::Text(call(&json!(4), "chainHead_v1_unfollow", &json!(["{result:1}"]))),
                Step::Next(1),
            ],
        ),
        (
            "oversized message".to_owned(),
            vec![Step::Text(oversized), Step::Next(1), Step::Text(block(2)), Step::Next(1)],
        ),
        (
            "fragmented message around a ping".to_owned(),
            vec![
                Step::Raw(frame(Fin::More, 0x1, part)),
                Step::Raw(frame(Fin::Final, 0x9, b"between")),
                Step::Raw(frame(Fin::Final, 0x0, rest)),
                Step::Next(2),
            ],
        ),
        ("ping".to_owned(), vec![Step::Raw(frame(Fin::Final, 0x9, b"hello")), Step::Next(1)]),
        ("close".to_owned(), Vec::new()),
    ]
}

/// The server's frames in one session of `steps` on `address`, the handshake's response first,
/// then the frames after the client's close.
fn session(address: SocketAddr, steps: &[Step]) -> Answer {
    session_until(address, steps, deadline())
}

fn session_until(address: SocketAddr, steps: &[Step], deadline: Instant) -> Answer {
    let mut stream = connect(address);
    let write = |stream: &mut TcpStream, bytes: &[u8]| {
        bound(stream.set_write_timeout(Some(remaining(deadline))));
        stream.write_all(bytes).unwrap();
    };
    write(&mut stream, &hosted(UPGRADE.as_bytes(), &address));
    let mut received = Vec::new();
    let mut chunk = [0_u8; 1 << 14];
    let mut read = |stream: &mut TcpStream, received: &mut Vec<u8>| {
        bound(stream.set_read_timeout(Some(remaining(deadline))));
        match stream.read(&mut chunk) {
            Ok(0) => false,
            Ok(read) => {
                received.extend_from_slice(&chunk[..read]);
                true
            }
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => false,
            Err(error) => {
                panic!("{address}: {error} after {:?}", parse(received, Connection::Open))
            }
        }
    };
    while parse(&received, Connection::Open).responses.is_empty() {
        assert!(read(&mut stream, &mut received), "{address}: no upgrade");
    }
    let mut seen = 0;
    let mut paired = Vec::new();
    let mut refused = Vec::new();
    for step in steps {
        match step {
            Step::Together(texts) => {
                let frames = texts
                    .iter()
                    .flat_map(|text| frame(Fin::Final, 0x1, text.as_bytes()))
                    .collect::<Vec<_>>();
                write(&mut stream, &frames);
                paired.push(seen..seen + texts.len());
                seen += texts.len();
                while parse(&received, Connection::Open).frames.len() < seen {
                    assert!(
                        read(&mut stream, &mut received),
                        "{address}: closed waiting for frame {seen}: {:?}",
                        parse(&received, Connection::Closed)
                    );
                }
            }
            Step::Text(text) => {
                let mut text = text.clone();
                let answers = parse(&received, Connection::Open).frames;
                while let Some(start) = text.find("{result:") {
                    let end = start + text[start..].find('}').unwrap();
                    let id: u64 = text[start + 8..end].parse().unwrap();
                    let result = answers
                        .iter()
                        .filter(|frame| frame.opcode == 0x1)
                        .map(|frame| serde_json::from_slice::<Value>(&frame.payload).unwrap())
                        .find(|answer| answer["id"] == id)
                        .unwrap()["result"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    text.replace_range(start..=end, &result);
                }
                write(&mut stream, &frame(Fin::Final, 0x1, text.as_bytes()));
            }
            Step::Raw(bytes) => write(&mut stream, bytes),
            Step::Subscribe(text) => loop {
                write(&mut stream, &frame(Fin::Final, 0x1, text.as_bytes()));
                seen += 1;
                while parse(&received, Connection::Open).frames.len() < seen {
                    assert!(
                        read(&mut stream, &mut received),
                        "{address}: closed waiting for frame {seen}: {:?}",
                        parse(&received, Connection::Closed)
                    );
                }
                let answer: Value = serde_json::from_slice(
                    &parse(&received, Connection::Open).frames[seen - 1].payload,
                )
                .unwrap();
                if answer["error"]["code"] != -32006 {
                    break;
                }
                refused.push(seen - 1);
            },
            Step::Next(count) => {
                seen += count;
                while parse(&received, Connection::Open).frames.len() < seen {
                    assert!(
                        read(&mut stream, &mut received),
                        "{address}: closed waiting for frame {seen}: {:?}",
                        parse(&received, Connection::Closed)
                    );
                }
            }
        }
    }
    write(&mut stream, &frame(Fin::Final, 0x8, &1000_u16.to_be_bytes()));
    while read(&mut stream, &mut received) {}
    let mut answer = parse(&received, Connection::Closed);
    for range in paired {
        answer.frames[range].sort_by_key(|frame| {
            serde_json::from_slice::<Value>(&frame.payload).unwrap()["id"].to_string()
        });
    }
    for index in refused.into_iter().rev() {
        let _ = answer.frames.remove(index);
    }
    answer
}

/// The cases on which the two servers answer differently, each a deliberate departure: the node
/// refuses an ambiguous length, both `Content-Length` and `Transfer-Encoding` or a repeated
/// `Content-Length` (RFC 9112 6.3; design point 3), where hyper serves them.
const KNOWN: [&str; 2] = ["HTTP content-length and chunked", "HTTP repeated content-length"];

/// Every case's answers from both servers, and the names of the cases on which they differ.
fn differences(
    pair: &Pair,
    http: &[(String, Vec<Vec<u8>>)],
    ws: &[(String, Vec<Step>)],
) -> Vec<String> {
    let mut differ = Vec::new();
    for (name, pieces) in http {
        let [sdk, node] = pair.servers().map(|(_, address)| {
            let pieces = pieces
                .iter()
                .map(|piece| {
                    let port = address.port().to_string();
                    String::from_utf8_lossy(piece).replace("{port}", &port).into_bytes()
                })
                .collect::<Vec<_>>();
            exchange(address, &pieces.iter().map(Vec::as_slice).collect::<Vec<_>>(), PAUSE, closed)
        });
        assert!(!sdk.responses.is_empty(), "{name}: the SDK's server answered nothing: {sdk:?}");
        if sdk != node {
            eprintln!("HTTP {name}:\n  sdk  {sdk:?}\n  node {node:?}");
            differ.push(format!("HTTP {name}"));
        }
    }
    for (name, steps) in ws {
        let [sdk, node] = pair.servers().map(|(_, address)| session(address, steps));
        assert_eq!(sdk.responses[0].status, 101, "{name}: {sdk:?}");
        if sdk != node {
            eprintln!("WebSocket {name}:\n  sdk  {sdk:?}\n  node {node:?}");
            differ.push(format!("WebSocket {name}"));
        }
    }
    differ
}

/// The node's server answers every case as the SDK's own server answers it over the same module
/// and store: each block and state read at each point the chain reaches, over HTTP and WebSocket;
/// malformed and invalid requests, every id form, notifications and batches; oversized requests
/// and responses; subscriptions, their limit and a chainHead operation; CORS, Host, health,
/// HTTP/1.0, `Expect`, chunked bodies, pipelining, fragmentation, ping and close.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_server_answers_as_the_sdk_server() {
    let directory = shukuzo_test_utils::directory::scratch();
    let pair = Pair::start(directory.path(), BATCHES, &[], HEAD).await;
    let http = http_cases(&pair.hashes);
    let ws = ws_sessions(&pair.hashes);
    for (name, pieces) in http.iter().filter(|(name, _)| name.contains('@')) {
        let pieces = pieces.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let answer = exchange(pair.servers()[0].1, &pieces, PAUSE, closed);
        let body: Value = serde_json::from_slice(&answer.responses[0].body).unwrap();
        assert!(body.get("result").is_some(), "{name}: {body}");
    }
    let differ = differences(&pair, &http, &ws);
    assert_eq!(differ, KNOWN, "the servers differ");
    pair.shutdown().await;
}

/// `state_getStorage` answers as the SDK's server where the store's value read meets each state:
/// the finalized head, a kept block below it, pruned states, an unfinalized best block, the best
/// block by omission and an unknown block; each alone and all in one batch, over HTTP and WebSocket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_reads_answer_as_the_sdk_server_at_every_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    // Both servers open fresh reads while background closing and pruning run.
    let mut pair = Pair::start_pinned(
        directory.path(),
        RpcBatchRequestConfig::Unlimited,
        &["--state-pruning", "4"],
        HEAD,
        &[0],
    )
    .await;
    let best = pair.unfinalized(b"c");
    let at = |number: u32| json!(pair.hashes[usize::try_from(number).unwrap()]);
    let points = [
        json!([hex(FIRST), at(HEAD)]),
        json!([hex(FIRST), at(HEAD - 2)]),
        json!([hex(FIRST), at(HEAD - 30)]),
        json!([hex(FIRST), at(0)]),
        json!([hex(FIRST), best]),
        json!([hex(ABSENT), best]),
        json!([hex(FIRST)]),
        json!([hex(FIRST), sp_core::H256::repeat_byte(0x5A)]),
    ];
    let calls = points
        .into_iter()
        .enumerate()
        .map(|(id, params)| call(&json!(id), "state_getStorage", &params))
        .collect::<Vec<_>>();
    let batch = format!("[{}]", calls.join(","));
    let http = calls
        .iter()
        .chain([&batch])
        .enumerate()
        .map(|(index, body)| (format!("storage {index}"), vec![post(body)]))
        .collect::<Vec<_>>();
    let ws = vec![(
        "storage".to_owned(),
        calls.iter().chain([&batch]).flat_map(|body| asked(body.clone())).collect(),
    )];
    assert_eq!(differences(&pair, &http, &ws), Vec::<&str>::new());
    pair.node.store.unpin_block(pair.hashes[0]);
    pair.shutdown().await;
}

/// The warp target of `Pair::warped`.
const WARPED: u32 = 8;

impl Pair {
    /// A node warp-synced to block `WARPED`, whose state holds `FIRST`, with every block below it
    /// backfilled as SDK backfill keeps it (header, body and justification) and none executed,
    /// and the SDK's server over its module: the blocks that exist below the warp target before
    /// execution reaches them.
    async fn warped(path: &std::path::Path) -> Self {
        use sp_core::Pair as _;
        let document = document(genesis());
        let (mut config, command) =
            crate::node::configuration(&document, path, &["--sync=full"], BLOCKS_PER_FILE);
        limited(&mut config.rpc, BATCHES);
        config.rpc.id_provider = Some(Box::new(Sequence::default()));
        let top = std::collections::BTreeMap::from([
            (CODE.to_vec(), generated::code()),
            (FIRST.to_vec(), b"w".to_vec()),
        ]);
        let state = InMemoryBackend::<BlakeTwo256>::from((top.clone(), StateVersion::V1));
        let root = state.storage_root(core::iter::empty(), StateVersion::V1).0;
        let mut headers: Vec<Header> = vec![generated::genesis()];
        for _ in 0..WARPED {
            let child = history::child(headers.last().unwrap(), root);
            headers.push(child);
        }
        let head = headers.last().unwrap().clone();
        let (store, _) = crate::node::store(&config, &command, &document, 1).unwrap();
        {
            let _import = store.import_lock().write();
            let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
            store
                .warp(&[shukuzo_store::finality::WarpSyncFragment {
                    header: head.clone(),
                    justification: shukuzo_test_support::justification::justification(
                        &head,
                        &[key],
                        1,
                        0,
                    ),
                }])
                .unwrap();
            let mut operation = store.begin_operation().unwrap();
            let storage = sp_storage::Storage { top, children_default: Default::default() };
            assert_eq!(operation.reset_storage(storage, StateVersion::V1).unwrap(), root);
            operation
                .set_block_data(head.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            store.commit_operation(operation).unwrap();
        }
        let below = &headers[1..usize::try_from(WARPED).unwrap()];
        let _ = shukuzo_store::testing::record_ancestry(
            &store,
            below.iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
        )
        .unwrap();
        assert!(matches!(
            store.settle_justifications(1, &[]).unwrap(),
            shukuzo_store::Settlement::Settled(_)
        ));
        drop(store);
        let endpoint = endpoint(&config.rpc);
        let node = configured(config, command, &document);
        let sdk = sdk(&node, endpoint).await;
        Self { node, sdk, hashes: headers.iter().map(Header::hash).collect(), best: (head, state) }
    }
}

/// The point reads answer as the SDK's server at blocks that exist but are not executed: below
/// the warp target, whose backfill kept them before execution reaches them, and at the target
/// itself; each alone and all in one batch, over HTTP and WebSocket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn point_reads_answer_as_the_sdk_server_below_the_warp_target() {
    let directory = shukuzo_test_utils::directory::scratch();
    let pair = Pair::warped(directory.path()).await;
    let mut calls = Vec::new();
    for number in [1, WARPED - 1, WARPED] {
        let hash = json!(pair.hashes[usize::try_from(number).unwrap()]);
        for (method, params) in [
            ("state_getStorage", json!([hex(FIRST), hash])),
            ("state_getStorage", json!([hex(ABSENT), hash])),
            ("chain_getHeader", json!([hash])),
            ("chain_getBlockHash", json!([number])),
        ] {
            calls.push(call(&json!(calls.len()), method, &params));
        }
    }
    let batch = format!("[{}]", calls[..4].join(","));
    let http = calls
        .iter()
        .chain([&batch])
        .enumerate()
        .map(|(index, body)| (format!("unexecuted {index}"), vec![post(body)]))
        .collect::<Vec<_>>();
    let ws = vec![(
        "unexecuted".to_owned(),
        calls.iter().chain([&batch]).flat_map(|body| asked(body.clone())).collect(),
    )];
    assert_eq!(differences(&pair, &http, &ws), Vec::<&str>::new());
    pair.shutdown().await;
}

/// With `--rpc-disable-batch-requests` both servers refuse a batch alike over HTTP and WebSocket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabled_batches_answer_as_the_sdk_server() {
    let directory = shukuzo_test_utils::directory::scratch();
    let pair = Pair::start(directory.path(), RpcBatchRequestConfig::Disabled, &[], 1).await;
    assert_eq!(pair.hashes.len(), 2);
    let block = call(&json!(1), "chain_getBlockHash", &json!([1]));
    let batch = format!("[{block}]");
    let http = vec![
        ("batch".to_owned(), vec![post(&batch)]),
        ("empty batch".to_owned(), vec![post("[]")]),
        ("single".to_owned(), vec![post(&block)]),
    ];
    let ws = vec![(
        "batches".to_owned(),
        [asked(batch), asked("[]".to_owned()), asked(block)].into_iter().flatten().collect(),
    )];
    assert_eq!(differences(&pair, &http, &ws), Vec::<&str>::new());
    pair.shutdown().await;
}

/// A ping read just after the answers that fill a session's output is answered once that output
/// has left, with no further input from the client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ping_behind_full_output_is_answered_without_further_input() {
    let directory = shukuzo_test_utils::directory::scratch();
    let pair = Pair::start(directory.path(), RpcBatchRequestConfig::Unlimited, &[], HEAD).await;
    let head = json!(pair.hashes[usize::try_from(HEAD).unwrap()]);
    // reason: a call padded to 256 KiB grows the session's read buffer, so one read takes every
    // header call and the ping. A call read while the output is full waits, and its answer
    // brings the pong with it; the counts around 64 KiB of answers include the one whose last
    // answer fills the output, with nothing waiting, and a socket on loopback takes it all in one
    // write.
    let padded = format!(
        r#"{{"jsonrpc":"2.0","id":0,"method":"chain_getBlockHash","params":[1]}}{}"#,
        " ".repeat(256 * 1024)
    );
    for headers in 150..=260 {
        let mut written = frame(Fin::Final, 0x1, padded.as_bytes());
        for id in 1..=headers {
            written.extend(frame(
                Fin::Final,
                0x1,
                call(&json!(id), "chain_getHeader", &json!([head])).as_bytes(),
            ));
        }
        written.extend(frame(Fin::Final, 0x9, b"x"));
        let answer = session(pair.servers()[1].1, &[Step::Raw(written), Step::Next(headers + 2)]);
        let count =
            |opcode: u8| answer.frames.iter().filter(|frame| frame.opcode == opcode).count();
        assert_eq!((count(0x1), count(0xA)), (headers + 1, 1), "{headers} calls");
    }
    pair.shutdown().await;
}

#[test]
fn raw_rpc_connections_bound_blocking_io() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let stream = connect(listener.local_addr().unwrap());
    let (_server, _) = listener.accept().unwrap();
    assert_eq!(stream.read_timeout().unwrap(), Some(wait::ANSWER));
    assert_eq!(stream.write_timeout().unwrap(), Some(wait::ANSWER));
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the session deadline and a separately bounded peer thread for cleanup"
)]
fn subscription_refusals_do_not_renew_the_raw_rpc_deadline() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let requests = core::sync::atomic::AtomicUsize::new(0);
    let failed = std::thread::scope(|scope| {
        let requests = &requests;
        let serving = scope.spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            stream.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut upgrade = Vec::new();
            while !upgrade.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                upgrade.extend(byte);
            }
            stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n").unwrap();
            let payload = br#"{"jsonrpc":"2.0","id":1,"error":{"code":-32006,"message":"limit"}}"#;
            let mut response = vec![0x81, u8::try_from(payload.len()).unwrap()];
            response.extend(payload);
            let stop = Instant::now() + Duration::from_secs(2);
            while Instant::now() < stop {
                let mut header = [0; 2];
                match stream.read_exact(&mut header) {
                    Ok(()) => {}
                    Err(error) if matches!(error.kind(), std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => break,
                    Err(error) => panic!("read subscription request: {error}"),
                }
                assert_eq!(header[0], 0x81);
                assert_eq!(header[1] & 0x80, 0x80);
                assert!(header[1] & 0x7F < 126);
                let mut request = vec![0; 4 + usize::from(header[1] & 0x7F)];
                stream.read_exact(&mut request).unwrap();
                let _ = requests.fetch_add(1, Ordering::Relaxed);
                match stream.write_all(&response) {
                    Ok(()) => {}
                    Err(error) if matches!(error.kind(), std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset) => break,
                    Err(error) => panic!("write subscription refusal: {error}"),
                }
            }
        });
        let failed = std::panic::catch_unwind(|| {
            session_until(
                address,
                &[Step::Subscribe(call(&json!(1), "chain_subscribeNewHeads", &json!([])))],
                Instant::now() + Duration::from_secs(1),
            )
        });
        serving.join().unwrap();
        failed
    });
    let panic = failed.unwrap_err();
    let message = panic.downcast_ref::<String>().unwrap();
    assert!(message.contains("raw RPC exchange exceeded its deadline"), "{message}");
    assert!(requests.load(Ordering::Relaxed) > 1);
}
