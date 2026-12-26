pub(crate) mod prometheus;
mod splitting;
pub(crate) mod wire;

use core::task::Poll;

use bytes::Bytes;
use http_body_util::BodyExt as _;
use jsonrpsee::RpcModule;
use jsonrpsee::core::client::{
    ClientBuilder, ClientT as _, ReceivedMessage, SubscriptionClientT as _,
    TransportReceiverT as _, TransportSenderT as _,
};
use sc_rpc_server::RpcEndpoint;
use serde_json::{Value, json};
use shukuzo_test_utils::wait;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;
use crate::rpc::server::connection::{Connection, Open, Output};
use crate::rpc::server::input::{Buffer, Receipt};
use crate::sockets;

const WS_BUFFER_SLOTS: usize = 3;
const POINT_PARALLELISM: usize = 2;
const POINT_CHEAP: usize = 20;
const WS_CALLS: usize = 16;
const WS_PARALLELISM: usize = 4;
const WS_TOGETHER: usize = 4;
const WS_UPGRADE: &str = "GET / HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
const WS_PING: [u8; 2] = [0x89, 0];
// reason: a client's frames are masked; a zero key leaves the empty payload as it is.
const WS_PONG: [u8; 6] = [0x8A, 0x80, 0, 0, 0, 0];
const WS_TEXT: [u8; 6] = [0x81, 0x80, 0, 0, 0, 0];
const WS_CLOSE: [u8; 4] = [0x88, 2, 0x03, 0xE8];

#[derive(Clone)]
pub(crate) struct SubscriptionProbe {
    pub connections: mpsc::Sender<SubscriptionAccounting>,
}

#[derive(Clone)]
pub(crate) struct BoundedLimit {
    pub permits: Arc<Semaphore>,
    pub max: u32,
}

impl BoundedLimit {
    pub(crate) const fn max(&self) -> u32 {
        self.max
    }

    pub(crate) fn acquire(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.permits).try_acquire_owned().ok()
    }
}

pub(crate) struct SubscriptionAccounting {
    pub connection: crate::rpc::concurrency::Connection,
    pub bounded: BoundedLimit,
    pub answers: Arc<Budget>,
}

pub(crate) fn observe_subscription(calls: &call::Calls) {
    let mut methods = calls.methods.as_ref().clone();
    if let Some(probe) = methods.extensions().get::<SubscriptionProbe>() {
        let accounting = SubscriptionAccounting {
            connection: calls.connection.clone(),
            bounded: calls.subscriptions.as_ref().unwrap().limit(),
            answers: Arc::clone(&calls.answers),
        };
        drop(probe.connections.try_send(accounting));
    }
}

impl Stopped {
    pub(crate) async fn stopped(self) {
        self.0.closed().await;
    }
}

impl Server {
    pub(crate) fn methods(&self) -> &Arc<Methods> {
        &self.methods
    }

    pub(crate) fn handle(&self) -> &Stopped {
        &self.stop
    }
}

/// The root budget of a one-CPU serving process.
pub(crate) fn input() -> Result<Arc<Budget>, StoreError> {
    root_budget(Serving::of(NonZero::<usize>::MIN, DEFAULT_QUERY_MEMORY).budget_bytes())
}

/// A root that requests may fill.
pub(crate) fn budgets(root: Arc<Budget>) -> Budgets {
    Budgets { root, inputs: Arc::new(Budget::try_new(usize::MAX).unwrap()) }
}

pub(crate) async fn receipt(root: &Arc<Budget>, bytes: usize) -> Arc<Receipt> {
    let mut read = Buffer::default();
    read.admit(&budgets(Arc::clone(root)), bytes, &Default::default()).await.unwrap();
    read.workspace(bytes)
}

fn start(
    bound: Bound,
    registry: Option<&Registry>,
    runtime: &tokio::runtime::Handle,
    module: RpcModule<()>,
    entries: Entries,
    serving: Arc<Semaphore>,
    first_request: Duration,
) -> Result<(Server, Arc<Methods>), BoxError> {
    let (server, _failed) = prepare_serving(
        bound,
        registry,
        runtime,
        crate::rpc::RemoteRpc::from_parts(module, entries),
        None,
        serving,
        first_request,
    )?
    .start();
    let methods = Arc::clone(server.methods());
    Ok((server, methods))
}

#[tokio::test]
async fn input_completion_larger_than_the_root_is_refused_at_startup() {
    let default_root = input().unwrap().limit();
    let config = RpcConfiguration {
        addr: None,
        max_connections: 2,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 200,
        max_response_size: 1,
        id_provider: None,
        max_subs_per_conn: 1,
        port: 0,
        message_buffer_capacity: 1,
        batch_config: RpcBatchRequestConfig::Disabled,
        rate_limit: None,
        rate_limit_whitelisted_ips: Vec::new(),
        rate_limit_trust_proxy_headers: false,
    };
    let runtime = tokio::runtime::Handle::current();
    let result = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &runtime,
        RpcModule::new(()),
        Vec::new(),
        Arc::new(Semaphore::new(1)),
        sockets::FIRST_REQUEST,
    );
    let error = match result {
        Err(error) => error.to_string(),
        Ok(_) => panic!("an impossible input completion was accepted"),
    };
    assert!(error.contains("request completion allowance"), "{error}");
    assert!(error.contains(&(default_root - budget::SMALL_RESERVE_BYTES).to_string()), "{error}");
    assert!(error.contains("WebSocket"), "{error}");
}

#[test]
fn proxy_headers_validate_every_stanza_without_retaining_the_collection() {
    let mut bytes = b"GET / HTTP/1.1\r\nforwarded: for=_x".to_vec();
    for _ in 0..40_000 {
        bytes.extend_from_slice(b",for=_x");
    }
    bytes.extend_from_slice(b",for=192.0.2.7\r\n\r\n");
    let pending = framing::head(&mut bytes, framing::HostFilter::Off).unwrap().unwrap();
    let measured = shukuzo_test_utils::allocations::peak(1);
    assert_eq!(proxy_address(&pending.head), Some("192.0.2.7".parse().unwrap()));
    assert!(measured.bytes() <= 128, "proxy parsing retained {} bytes", measured.bytes());
    drop(measured);
    for (name, forwarded) in [("forwarded", true), ("x-forwarded-for", false)] {
        for text in [
            "",
            " , ",
            "for=192.0.2.7,invalid",
            "for=_x,for=192.0.2.7",
            "192.0.2.7,invalid",
            "192.0.2.7,198.51.100.1",
        ] {
            let mut input = format!("GET / HTTP/1.1\r\n{name}: {text}\r\n\r\n").into_bytes();
            let head = framing::head(&mut input, framing::HostFilter::Off).unwrap().unwrap().head;
            let parsed = if forwarded {
                forwarded_header_value::ForwardedHeaderValue::from_forwarded(text)
            } else {
                forwarded_header_value::ForwardedHeaderValue::from_x_forwarded_for(text)
            };
            let expected = match parsed {
                Ok(parsed) => parsed.remotest_forwarded_for_ip(),
                Err(_) => None,
            };
            assert_eq!(proxy_address(&head), expected, "{name}: {text}");
        }
    }
}

#[tokio::test]
async fn a_thousand_partial_requests_per_transport_share_input_without_waiting() {
    let config = RpcConfiguration {
        max_connections: 2000,
        max_request_size: crate::cli::RPC_MAX_REQUEST_MEGABYTES,
        ..configuration()
    };
    let bound = bind(&config, NonZero::<usize>::MIN).unwrap();
    let root = Arc::clone(bound.budget());
    let (server, methods) = start(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        RpcModule::new(()),
        Vec::new(),
        Arc::new(Semaphore::new(2)),
        shukuzo_test_utils::process::PROGRESS,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let upgrade = WS_UPGRADE.replace("{host}", &address.to_string());
    let mut clients = Vec::with_capacity(2000);
    wait::completed("all sockets hold partial input", async {
        for _ in 0..1000 {
            let mut http = TcpStream::connect(address).await.unwrap();
            http.write_all(b"POST / HTTP/1.1\r\n").await.unwrap();
            clients.push(http);
            let mut ws = TcpStream::connect(address).await.unwrap();
            ws.write_all(upgrade.as_bytes()).await.unwrap();
            let mut response = Vec::new();
            let _ = upgraded(&mut ws, &mut response).await;
            assert!(response.starts_with(b"HTTP/1.1 101 "));
            ws.write_all(&[0x81, 0xBC, 0, 0, 0, 0, b'{']).await.unwrap();
            clients.push(ws);
        }
        let pair = 4 * input::READ_BYTES
            + websocket::CONTROL_INPUT_BYTES
            + 6
            + 60
            + input::websocket_workspace(60);
        let total = root.limit();
        while root.remaining() != total - 1000 * pair {
            assert_eq!(root.waiting(), 0);
            tokio::task::yield_now().await;
        }
        assert_eq!(root.waiting(), 0);
    })
    .await;
    let stopped = server.handle().clone();
    drop((clients, server, methods));
    wait::completed("all partial requests stop", stopped.stopped()).await;
    wait::completed("all input is returned", async {
        while root.remaining() != root.limit() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_http_and_websocket_answers_match_sdk_bytes() {
    let config = configuration();
    let runtime = tokio::runtime::Handle::current();
    let mut servers = Vec::new();
    let mut sockets = Vec::new();
    let marker =
        json!({"jsonrpc":"2.0", "id":"marker", "method":"native", "params":[{"Ok":"next"}]})
            .to_string();
    let marker_answer = jsonrpsee::core::server::MethodResponse::response(
        jsonrpsee::types::Id::Str("marker".into()),
        jsonrpsee::core::server::ResponsePayload::success("next"),
        usize::MAX,
    )
    .into_result();
    for (module, entries) in [
        (crate::rpc::answer::tests::sdk_module(), Vec::new()),
        (RpcModule::new(()), crate::rpc::answer::tests::native_entries()),
    ] {
        let (server, methods) = start(
            bind(&config, NonZero::<usize>::MIN).unwrap(),
            None,
            &runtime,
            module,
            entries,
            Arc::new(Semaphore::new(4)),
            sockets::FIRST_REQUEST,
        )
        .unwrap();
        let address = server.listen_addrs()[0];
        let socket = jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
            .build(format!("ws://{address}").parse().unwrap())
            .await
            .unwrap();
        sockets.push(socket);
        servers.push((server, methods));
    }
    for id in [
        json!(null),
        json!(u64::MAX),
        json!("quote\"\n\u{d55c}"),
        json!(true),
        json!([]),
        json!({}),
        json!(-1),
        json!(1.5),
    ] {
        for value in [
            json!({"Ok": null}),
            json!({"Ok": "x".repeat(65536)}),
            json!({"Err": {"code": 4003, "message": "read\"\nfailed", "data": [null, false]}}),
        ] {
            let single = json!({"jsonrpc":"2.0", "id":id, "method":"alias", "params":[value]});
            for request in [single.to_string(), json!([single, {"jsonrpc":"2.0", "id":2, "method":"native", "params":[{"Ok":[1,true]}]}]).to_string()] {
                let mut answers = Vec::new();
                for ((server, _), (sender, receiver)) in servers.iter().zip(&mut sockets) {
                    let address = server.listen_addrs()[0];
                    let http = http(
                        address, http::Method::POST, "/", &address.to_string(), Bytes::from(request.clone()),
                    ).await;
                    sender.send(request.clone()).await.unwrap();
                    let expected = if http.body().is_empty() {
                        assert_eq!(
                            serde_json::from_str::<jsonrpsee::types::Request<'_>>(&request).unwrap_err().classify(),
                            serde_json::error::Category::Data,
                        );
                        drop(serde_json::from_str::<jsonrpsee::types::Notification<'_, Option<&serde_json::value::RawValue>>>(&request).unwrap());
                        sender.send(marker.clone()).await.unwrap();
                        marker_answer.as_bytes()
                    } else {
                        http.body().as_ref()
                    };
                    let received = wait::completed("the WebSocket answers", receiver.receive()).await.unwrap();
                    let ReceivedMessage::Text(websocket) = received else { panic!("one text response") };
                    assert_eq!(expected, websocket.as_bytes());
                    answers.push(http.into_body());
                }
                assert_eq!(answers[0], answers[1], "{request}");
            }
        }
    }
    drop(sockets);
    for (server, methods) in servers {
        let stopped = server.handle().clone();
        drop((server, methods));
        wait::completed("the server stops", stopped.stopped()).await;
    }
}

/// One request on its own connection, which then closes cleanly.
pub(crate) async fn http(
    address: SocketAddr,
    method: http::Method,
    path: &str,
    host: &str,
    body: Bytes,
) -> http::Response<Bytes> {
    let connected = core::sync::atomic::AtomicBool::new(false);
    wait::value(
        &format!("HTTP {method} {path} completes"),
        shukuzo_test_utils::process::PROGRESS,
        || format!("socket connected: {}", connected.load(Ordering::Relaxed)),
        core::future::pending(),
        async {
            let socket = TcpStream::connect(address).await.unwrap();
            connected.store(true, Ordering::Relaxed);
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket))
                    .await
                    .unwrap();
            let mut tasks = tokio::task::JoinSet::new();
            let _ = tasks.spawn(connection);
            let request = http::Request::builder()
                .method(method)
                .uri(path)
                .header("host", host)
                .header("origin", "http://allowed.test")
                .header("connection", "close")
                .header("content-type", "application/json")
                .body(http_body_util::Full::new(body))
                .unwrap();
            let response = match sender.send_request(request).await {
                Ok(response) => response,
                Err(error) => panic!("HTTP {path} at {address} failed: {error:?}"),
            };
            let (parts, body) = response.into_parts();
            let body = body.collect().await.unwrap().to_bytes();
            drop(sender);
            wait::completed("the HTTP connection driver ends", tasks.join_next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            http::Response::from_parts(parts, body)
        },
    )
    .await
}

async fn written(socket: &mut TcpStream, bytes: &[u8]) {
    wait::completed(
        "the RPC request is written",
        tokio::io::AsyncWriteExt::write_all(socket, bytes),
    )
    .await
    .unwrap();
}

pub(crate) async fn upgraded(socket: &mut TcpStream, received: &mut Vec<u8>) -> usize {
    let count = AtomicUsize::new(received.len());
    wait::value(
        "the WebSocket upgrade response completes",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} header bytes received", count.load(Ordering::Relaxed)),
        core::future::pending(),
        async {
            loop {
                if let Some(end) = received.windows(4).position(|window| window == b"\r\n\r\n") {
                    return end + 4;
                }
                let mut chunk = [0; 1024];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0, "the server closed before the WebSocket upgrade response");
                received.extend_from_slice(&chunk[..read]);
                count.store(received.len(), Ordering::Relaxed);
            }
        },
    )
    .await
}

#[tokio::test]
async fn a_request_queued_before_start_gets_its_answer() {
    let bound = bind(&configuration(), NonZero::<usize>::MIN).unwrap();
    let address = bound.addresses()[0];
    let mut client = TcpStream::connect(address).await.unwrap();
    let request = wire::post(&wire::call(&json!(1), "echo", &json!([])));
    written(&mut client, &wire::hosted(&request, &address)).await;

    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let _server = start(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(1)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let mut bytes = Vec::new();
    let _ =
        wait::completed("the queued RPC completes", client.read_to_end(&mut bytes)).await.unwrap();
    let answer = wire::parse(&bytes, wire::Connection::Closed);
    assert_eq!(
        serde_json::from_slice::<Value>(&answer.responses[0].body).unwrap(),
        json!({"jsonrpc": "2.0", "id": 1, "result": "ok"})
    );
}

/// A socket holds one of `--rpc-max-connections` from accept: with two incomplete connections,
/// a third is closed at once, unread. One that sends nothing, or a head whose body it withholds,
/// closes at the first-request deadline and
/// returns its admission place while the listener remains open.
#[tokio::test]
async fn sockets_hold_the_connection_limit_from_accept() {
    let deadline = Duration::from_secs(3600);
    let serve = async |registry: Option<&Registry>, queued: &[&[u8]]| {
        let config = RpcConfiguration {
            max_connections: 2,
            message_buffer_capacity: 1,
            batch_config: RpcBatchRequestConfig::Disabled,
            ..configuration()
        };
        let mut module = RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let bound = bind(&config, NonZero::<usize>::MIN).unwrap();
        let address = bound.addresses()[0];
        let served = start(
            bound,
            registry,
            &tokio::runtime::Handle::current(),
            module,
            Vec::new(),
            Arc::new(Semaphore::new(4)),
            deadline,
        )
        .unwrap();
        let mut sockets = Vec::new();
        for input in queued {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket.write_all(input).await.unwrap();
            sockets.push(socket);
        }
        (served, address, sockets)
    };
    let closed = async |mut socket: TcpStream| {
        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut received))
            .await
            .unwrap()
            .map(|_| received)
    };
    let body = br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#;

    // reason: a deadline no step reaches, so only the limit can close the third socket.
    let answered = async |address: SocketAddr| {
        let host = address.to_string();
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!(
                    "POST / HTTP/1.1\r\nhost: {host}\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(body).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(5), async {
            let mut received = Vec::new();
            while !received.ends_with(br#""result":"ok"}"#) {
                let mut chunk = [0; 512];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0, "a kept connection closed: {received:?}");
                received.extend_from_slice(&chunk[..read]);
            }
            received
        })
        .await
        .expect("the kept connection did not complete its HTTP answer");
        let response = core::str::from_utf8(&received).unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert_eq!(
            serde_json::from_str::<Value>(body).unwrap(),
            json!({"jsonrpc":"2.0", "id":1, "result":"ok"})
        );
        socket
    };
    let registry = Registry::new();
    let (server, address, incomplete) =
        serve(Some(&registry), &[b"POST", b"POST / HTTP/1.1\r\n"]).await;
    let rejected = || {
        registry
            .gather()
            .iter()
            .filter(|family| family.get_name() == "substrate_rpc_connections_rejected")
            .flat_map(substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric)
            .map(|metric| metric.get_counter().get_value())
            .collect::<Vec<_>>()
    };
    assert_eq!(rejected(), [0.0]);
    if let Ok(mut beyond) = TcpStream::connect(address).await {
        // reason: a refused socket is closed unread; writing first proves nothing reads it.
        let _written = beyond.write_all(b"POST").await;
        let refused = closed(beyond).await;
        assert!(
            refused.as_ref().is_ok_and(Vec::is_empty) || refused.is_err(),
            "the socket beyond the limit was answered: {refused:?}"
        );
    }
    assert_eq!(rejected(), [1.0]);
    drop(incomplete);
    drop(server);

    let (server, address, mut queued) = serve(
        None,
        &[
            b"",
            b"POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
              expect: 100-continue\r\ncontent-length: 1\r\n\r\n",
        ],
    )
    .await;
    // The refusal proves the acceptor has started both incomplete sockets' deadlines.
    if let Ok(extra) = TcpStream::connect(address).await {
        let refused = closed(extra).await;
        assert!(refused.as_ref().is_ok_and(Vec::is_empty) || refused.is_err(), "{refused:?}");
    }
    // The interim answer proves the server has read the head. Withhold the body, so
    // expiry closes an incomplete request with no unread bytes in the socket.
    let mut interim = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
    let waiting_for_body = queued.last_mut().expect("a request is waiting for its body");
    let _read = wait::completed(
        "the server reads the request head",
        waiting_for_body.read_exact(&mut interim),
    )
    .await
    .unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    tokio::time::pause();
    tokio::time::advance(deadline).await;
    tokio::time::resume();
    for socket in queued {
        let ended = closed(socket).await;
        assert!(ended.as_ref().is_ok_and(Vec::is_empty) || ended.is_err(), "{ended:?}");
    }
    // reason: both places of the limit serve again once the expired sockets return them.
    let mut returned = Vec::new();
    for _ in 0..2 {
        returned.push(answered(address).await);
    }
    drop(returned);
    drop(server);
}

/// Where `--rpc-cors` lists origins, a WebSocket handshake stating another origin is refused
/// 403 and never upgrades; a listed origin, or none, as a native client sends, upgrades.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_upgrades_follow_the_origin_list() {
    let config = RpcConfiguration {
        cors: Some(vec!["http://allowed.test".into()]),
        message_buffer_capacity: 1,
        batch_config: RpcBatchRequestConfig::Disabled,
        ..configuration()
    };
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    // reason: the origin line, or none for a handshake that states no origin.
    let status = async |origin: &'static str| {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!(
                    "GET / HTTP/1.1\r\nhost: {address}\r\nupgrade: websocket\r\n\
                     connection: Upgrade\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                     sec-websocket-version: 13\r\n{origin}\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            let _ = tokio::time::timeout(Duration::from_secs(3), socket.read_exact(&mut byte))
                .await
                .unwrap()
                .unwrap();
            head.push(byte[0]);
        }
        String::from_utf8(head).unwrap()
    };
    assert!(status("origin: http://foreign.test\r\n").await.starts_with("HTTP/1.1 403 "),);
    assert!(status("origin: http://allowed.test\r\n").await.starts_with("HTTP/1.1 101 "));
    assert!(status("").await.starts_with("HTTP/1.1 101 "));
    drop(server);
}

/// A subscription's notification is bounded by the response size, as a call's answer is: one
/// within it is delivered, and one beyond it ends the session unsent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifications_beyond_the_response_size_end_the_session() {
    let config =
        RpcConfiguration { batch_config: RpcBatchRequestConfig::Disabled, ..configuration() };
    let mut module = RpcModule::new(());
    let _ = module
        .register_subscription("sub", "item", "unsub", async |_, pending, _, _| {
            let sink = pending.accept().await?;
            sink.send(jsonrpsee::SubscriptionMessage::from_json(&"small")?).await?;
            sink.send(jsonrpsee::SubscriptionMessage::from_json(&"x".repeat(2 << 20))?).await?;
            Ok(())
        })
        .unwrap();
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let (sender, receiver) = jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
        .max_response_size(8 << 20)
        .build(format!("ws://{}", server.listen_addrs()[0]).parse().unwrap())
        .await
        .unwrap();
    let client = ClientBuilder::default()
        .request_timeout(Duration::from_secs(3))
        .build_with_tokio(sender, receiver);
    // reason: a session that dropped the notification and stayed open would leave the next
    // item awaited forever; the request timeout does not bound subscription items.
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut items =
            client.subscribe::<String, _>("sub", jsonrpsee::rpc_params![], "unsub").await.unwrap();
        assert_eq!(items.next().await.unwrap().unwrap(), "small");
        assert!(items.next().await.is_none());
        client.on_disconnect().await;
    })
    .await
    .unwrap();
    drop(server);
}

/// Calls of names no method registers share one `method` label: however many names a client
/// invents, the call metrics hold one series for them beside each registered method's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_method_names_share_one_metric_label() {
    let config = RpcConfiguration {
        message_buffer_capacity: 1,
        batch_config: RpcBatchRequestConfig::Disabled,
        ..configuration()
    };
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let registry = Registry::new();
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        Some(&registry),
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let host = address.to_string();
    for method in ["echo", "invented_0", "invented_1", "invented_2", "echo"] {
        let body = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}"}}"#);
        let answer = http(address, http::Method::POST, "/", &host, Bytes::from(body)).await;
        assert_eq!(answer.status(), http::StatusCode::OK);
    }
    let mut labels: Vec<(String, f64)> = registry
        .gather()
        .iter()
        .filter(|family| family.get_name() == "substrate_rpc_calls_started")
        .flat_map(substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric)
        .map(|metric| {
            let method = metric
                .get_label()
                .iter()
                .find(|label| label.get_name() == "method")
                .unwrap()
                .get_value()
                .to_owned();
            (method, metric.get_counter().get_value())
        })
        .collect();
    labels.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(labels, [("echo".to_owned(), 2.0), (metrics::UNKNOWN.to_owned(), 3.0)]);
    drop(server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_endpoints_keep_bind_origin_limits_proxy_and_stop_policy() {
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_address = occupied.local_addr().unwrap();
    let mut config = RpcConfiguration {
        cors: Some(vec!["http://allowed.test".into()]),
        port: occupied_address.port(),
        max_request_size: crate::cli::RPC_MAX_REQUEST_MEGABYTES,
        message_buffer_capacity: 2,
        batch_config: RpcBatchRequestConfig::Disabled,
        ..configuration()
    };
    let module = || {
        let mut module = RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let _ = module.register_method("large", |_, _, _| "x".repeat(2 * 1024 * 1024)).unwrap();
        let _ = module
            .register_method(
                "system_health",
                |_, _, _| json!({"peers": 0, "isSyncing": false, "shouldHavePeers": false}),
            )
            .unwrap();
        let initial = shukuzo_workers::shared_page::Snapshot::initial(&[0; 32], 0);
        let writer = shukuzo_workers::shared_page::SharedPageWriter::try_new(&initial).unwrap();
        let shared_page = Arc::new(writer.reader().unwrap());
        crate::rpc::discovery(&mut module, core::iter::empty(), shared_page).unwrap();
        module
    };
    // reason: the default endpoints refuse an occupied port as every listener does.
    let Err(refused) = bind(&config, NonZero::<usize>::MIN) else {
        panic!("the default endpoints bound an occupied port");
    };
    assert!(
        refused
            .to_string()
            .starts_with(&format!("bind the JSON-RPC listener at {occupied_address}: ")),
        "{refused}"
    );
    config.port = 0;
    let registry = Registry::new();
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        Some(&registry),
        &tokio::runtime::Handle::current(),
        module(),
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    assert!(address.is_ipv4());
    let host = address.to_string();
    let request = Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#);
    let limit = config.max_request_size as usize * MEGABYTE as usize;
    let mut at_limit = request.to_vec();
    at_limit.resize(limit, b' ');
    let accepted = http(address, http::Method::POST, "/", &host, Bytes::from(at_limit)).await;
    assert_eq!(accepted.status(), http::StatusCode::OK);
    assert_eq!(accepted.headers()["access-control-allow-origin"], "http://allowed.test");
    assert_eq!(serde_json::from_slice::<Value>(accepted.body()).unwrap()["result"], "ok");
    let refused = http(address, http::Method::POST, "/", "foreign.test", request).await;
    assert_eq!(refused.status(), http::StatusCode::FORBIDDEN);
    let health = http(address, http::Method::GET, "/health", &host, Bytes::new()).await;
    assert_eq!(health.status(), http::StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(health.body()).unwrap()["isSyncing"], false);
    let readiness =
        http(address, http::Method::GET, "/health/readiness", &host, Bytes::new()).await;
    assert_eq!(readiness.status(), http::StatusCode::OK);
    let methods = http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"rpc_methods"}"#),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(methods.body()).unwrap()["result"],
        json!({"methods": ["echo", "large", "rpc_methods", "system_health"]})
    );
    let batch = http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"[{"jsonrpc":"2.0","id":1,"method":"echo"}]"#),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(batch.body()).unwrap()["error"]["code"],
        jsonrpsee::types::error::BATCHES_NOT_SUPPORTED_CODE
    );
    // reason: jsonrpsee refuses the declared length before reading a body, so the request
    // declares the oversized length and writes no body bytes for the closing server to reset.
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(
        &mut socket,
        format!(
            "POST / HTTP/1.1\r\nhost: {host}\r\norigin: http://allowed.test\r\n\
             content-type: application/json\r\ncontent-length: {}\r\n\
             connection: close\r\n\r\n",
            limit + 1
        )
        .as_bytes(),
    )
    .await;
    let mut refused = Vec::new();
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::io::AsyncReadExt::read_to_end(&mut socket, &mut refused),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(refused.starts_with(b"HTTP/1.1 413 "), "{}", String::from_utf8_lossy(&refused));
    let large = http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"large"}"#),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(large.body()).unwrap()["error"]["code"],
        jsonrpsee::types::error::OVERSIZED_RESPONSE_CODE
    );
    assert!(registry.gather().iter().any(|family| {
        family.get_name() == "substrate_rpc_calls_finished"
            && family.get_metric().iter().any(|metric| metric.get_counter().get_value() > 0.0)
    }));
    let stopped = server.handle().clone();
    drop(server);
    tokio::time::timeout(Duration::from_secs(3), stopped.stopped()).await.unwrap();

    let endpoint = endpoint(&config, occupied_address);
    config.addr = Some(vec![endpoint.clone()]);
    let Err(occupied) = bind(&config, NonZero::<usize>::MIN) else {
        panic!("an occupied address bound");
    };
    assert!(
        occupied
            .to_string()
            .starts_with(&format!("bind the JSON-RPC listener at {occupied_address}: ")),
        "{occupied}"
    );
    let mut optional = endpoint.clone();
    optional.is_optional = true;
    config.addr = Some(vec![optional.clone()]);
    let Err(occupied) = bind(&config, NonZero::<usize>::MIN) else {
        panic!("an occupied optional address bound");
    };
    assert!(
        occupied
            .to_string()
            .starts_with(&format!("bind the JSON-RPC listener at {occupied_address}: ")),
        "{occupied}"
    );
    // reason: 2001:db8::/32 is reserved for documentation (RFC 3849), so no host has it.
    optional.listen_addr = "[2001:db8::1]:0".parse().unwrap();
    config.addr = Some(vec![optional.clone()]);
    assert!(bind(&config, NonZero::<usize>::MIN).is_err());
    let mut available = endpoint;
    available.listen_addr.set_port(0);
    // reason: every endpoint serves with the configuration's own limits.
    config.cors = None;
    config.rate_limit = NonZeroU32::new(1);
    config.rate_limit_trust_proxy_headers = true;
    config.rate_limit_whitelisted_ips = vec!["192.0.2.0/24".parse().unwrap()];
    config.addr = Some(vec![optional, available]);
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module(),
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    assert_eq!(
        server.listen_addrs().len(),
        1,
        "an optional address the host lacks leaves the mandatory endpoint"
    );
    let unrestricted = http(
        server.listen_addrs()[0],
        http::Method::POST,
        "/",
        "foreign.test",
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#),
    )
    .await;
    assert_eq!(unrestricted.status(), http::StatusCode::OK);
    assert_eq!(unrestricted.headers()["access-control-allow-origin"], "*");
    for headers in [
        [
            ("forwarded", "for=192.0.2.7"),
            ("x-forwarded-for", "198.51.100.7"),
            ("x-real-ip", "198.51.100.7"),
        ],
        [("forwarded", "invalid"), ("x-forwarded-for", "192.0.2.7"), ("x-real-ip", "198.51.100.7")],
        [("forwarded", "invalid"), ("x-forwarded-for", "invalid"), ("x-real-ip", "192.0.2.7")],
    ] {
        let mut fields = http::HeaderMap::new();
        for (name, value) in headers {
            let _ = fields
                .insert(http::HeaderName::from_static(name), http::HeaderValue::from_static(value));
        }
        let (sender, receiver) =
            jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
                .set_headers(fields)
                .build(format!("ws://{}", server.listen_addrs()[0]).parse().unwrap())
                .await
                .unwrap();
        let client = ClientBuilder::default()
            .request_timeout(Duration::from_secs(3))
            .build_with_tokio(sender, receiver);
        for _ in 0..2 {
            let answer: Value = client.request("echo", jsonrpsee::rpc_params![]).await.unwrap();
            assert_eq!(answer, "ok", "trusted proxy whitelist bypasses the one-per-minute limit");
        }
        drop(client);
    }
    let stopped = server.handle().clone();
    drop(server);
    tokio::time::timeout(Duration::from_secs(3), stopped.stopped()).await.unwrap();
    drop(occupied);
}

#[test]
fn shutdown_drops_methods_before_listeners_start() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let client = Arc::new(());
    let weak = Arc::downgrade(&client);
    let mut module = RpcModule::new(());
    let _ = module.register_method("held", move |_, _, _| Arc::strong_count(&client)).unwrap();
    let config = RpcConfiguration {
        max_connections: 1,
        message_buffer_capacity: 1,
        batch_config: RpcBatchRequestConfig::Disabled,
        ..configuration()
    };
    // reason: the `Handle::block_on` call binds the socket but does not run this runtime's queued tasks.
    let owned = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        runtime.handle(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    assert!(weak.upgrade().is_some());
    drop(owned);
    assert!(
        weak.upgrade().is_none(),
        "shutdown must drop RPC method owners before its listeners run"
    );
}
/// A call beyond the connection's `--rpc-message-buffer-capacity-per-connection` waits for a slot
/// while the connection's other calls run, as the SDK's server queues it, and runs once one
/// ends; a `Sync` call runs beside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_calls_beyond_the_buffer_wait_for_a_slot() {
    let config =
        RpcConfiguration { message_buffer_capacity: WS_BUFFER_SLOTS as u32, ..configuration() };
    let (started, mut ready) = mpsc::channel(WS_BUFFER_SLOTS);
    let release = Arc::new(Semaphore::new(0));
    let held = Arc::clone(&release);
    let mut module = RpcModule::new(());
    let _ = module
        .register_async_method("held", move |_, _, _| {
            let started = started.clone();
            let held = Arc::clone(&held);
            async move {
                started.send(()).await.unwrap();
                let permit = held.acquire().await.unwrap();
                permit.forget();
                "done"
            }
        })
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let _ = module
        .register_async_method("waiting", move |_, _, _| {
            let _ = counted.fetch_add(1, Ordering::Relaxed);
            async { "ran" }
        })
        .unwrap();
    let _ = module.register_method("fast", |_, _, _| "ran").unwrap();
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let (sender, receiver) = jsonrpsee::client_transport::ws::WsTransportClientBuilder::default()
        .build(format!("ws://{}", server.listen_addrs()[0]).parse().unwrap())
        .await
        .unwrap();
    let client = Arc::new(
        ClientBuilder::default()
            .request_timeout(Duration::from_secs(3))
            .build_with_tokio(sender, receiver),
    );
    let mut first = Vec::with_capacity(WS_BUFFER_SLOTS);
    for _ in 0..WS_BUFFER_SLOTS {
        let other = Arc::clone(&client);
        first.push(tokio::spawn(async move {
            other.request::<Value, _>("held", jsonrpsee::rpc_params![]).await
        }));
    }
    for _ in 0..WS_BUFFER_SLOTS {
        wait::completed("a held RPC method has entered", ready.recv()).await.unwrap();
    }
    // reason: polled once, the waiting call is sent before the `Sync` call behind it.
    let mut waiting = Box::pin(client.request::<Value, _>("waiting", jsonrpsee::rpc_params![]));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let fast: Value = client.request("fast", jsonrpsee::rpc_params![]).await.unwrap();
    assert_eq!(fast, "ran", "a Sync call runs beside the connection's held calls");
    assert_eq!(calls.load(Ordering::Relaxed), 0, "a call beyond the slots waits for one");
    assert!(
        futures::poll!(waiting.as_mut()).is_pending(),
        "a call beyond the slots is not refused"
    );
    release.add_permits(WS_BUFFER_SLOTS);
    for task in first {
        assert_eq!(
            wait::completed("the held RPC request returns", task).await.unwrap().unwrap(),
            "done"
        );
    }
    assert_eq!(wait::completed("the waiting RPC request returns", waiting).await.unwrap(), "ran");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let stopped = server.handle().clone();
    drop(client);
    drop(server);
    wait::completed("the RPC server stops", stopped.stopped()).await;
}
/// A disconnected HTTP caller cannot refund a started SDK blocking method's pool permit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_permit_survives_http_disconnect() {
    let config = configuration();
    let (started, mut ready) = mpsc::channel(1);
    let (release, held) = std::sync::mpsc::sync_channel(1);
    let held = Arc::new(Mutex::new(held));
    let mut module = RpcModule::new(());
    let _ = module
        .register_blocking_method("held", move |_, _, _| {
            started.try_send(()).unwrap();
            wait::receive("the held RPC method is released", &held.lock()).unwrap();
            "done"
        })
        .unwrap();
    let _ = module.register_method("fast", |_, _, _| "ran").unwrap();
    let pool = Arc::new(Semaphore::new(1));
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::clone(&pool),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"held"}"#;
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(&mut socket, format!("POST / HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await;
    wait::completed("the RPC method has entered", ready.recv()).await.unwrap();
    drop(socket);
    assert_eq!(pool.available_permits(), 0);
    let host = address.to_string();
    let accepted = http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":2,"method":"fast"}"#),
    )
    .await;
    assert_eq!(serde_json::from_slice::<Value>(accepted.body()).unwrap()["result"], "ran");
    assert_eq!(pool.available_permits(), 0);
    release.send(()).unwrap();
    let finished = wait::completed(
        "the disconnected RPC call returns its permit",
        Arc::clone(&pool).acquire_owned(),
    )
    .await
    .unwrap();
    drop(finished);
    let stopped = server.handle().clone();
    drop(server);
    wait::completed("the RPC server stops", stopped.stopped()).await;
}

/// With every permit held by executions, point reads from other connections are all
/// answered and none is refused, while a call that needs a permit, a batch's point read
/// included, waits until an execution ends; every point read runs the one entry, and once every
/// call ends, the pool holds every permit again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executions_holding_every_permit_delay_no_point_read() {
    let config = configuration();
    let (started, mut ready) = mpsc::channel(POINT_PARALLELISM);
    let (release, held) = std::sync::mpsc::sync_channel(POINT_PARALLELISM);
    let held = Arc::new(Mutex::new(held));
    let ran = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&ran);
    let mut module = RpcModule::new(());
    let _ = module
        .register_blocking_method("held", move |_, _, _| {
            started.try_send(()).unwrap();
            wait::receive("the held RPC method is released", &held.lock()).unwrap();
            "done"
        })
        .unwrap();
    let _ = module
        .register_blocking_method("other", move |_, _, _| {
            let _ = counted.fetch_add(1, Ordering::Relaxed);
            "ran"
        })
        .unwrap();
    let points = Arc::new(AtomicUsize::new(0));
    let read = Arc::clone(&points);
    let point = call::tests::point_entry(move |_, buffer: &mut Vec<u8>| {
        let _ = read.fetch_add(1, Ordering::Relaxed);
        buffer.extend_from_slice(br#""point""#);
        Ok(())
    });
    let pool = Arc::new(Semaphore::new(POINT_PARALLELISM));
    let registry = Registry::new();
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        Some(&registry),
        &tokio::runtime::Handle::current(),
        module,
        vec![("point", point)],
        Arc::clone(&pool),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"held"}"#;
    let mut executions = Vec::new();
    for _ in 0..POINT_PARALLELISM {
        let mut socket =
            wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
        written(&mut socket, format!("POST / HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await;
        wait::completed("the RPC method has entered", ready.recv()).await.unwrap();
        executions.push(socket);
    }
    assert_eq!(pool.available_permits(), 0);
    let host = address.to_string();
    let ask = |request: &'static [u8]| {
        http(address, http::Method::POST, "/", &host, Bytes::from_static(request))
    };
    let mut answered = 0;
    for _ in 0..POINT_CHEAP {
        let answer = serde_json::from_slice::<Value>(
            ask(br#"{"jsonrpc":"2.0","id":2,"method":"point"}"#).await.body(),
        )
        .unwrap();
        assert_eq!(answer["result"], "point", "{answer}");
        answered += 1;
    }
    assert_eq!(answered, POINT_CHEAP);
    assert_eq!(points.load(Ordering::Relaxed), POINT_CHEAP);
    let batch = serde_json::from_slice::<Value>(
        ask(br#"[{"jsonrpc":"2.0","id":3,"method":"point"}]"#).await.body(),
    )
    .unwrap();
    assert_eq!(batch[0]["result"], "point", "{batch}");
    assert_eq!(points.load(Ordering::Relaxed), POINT_CHEAP + 1);
    let mut waiting = Box::pin(ask(br#"{"jsonrpc":"2.0","id":4,"method":"other"}"#));
    tokio::time::timeout(
        Duration::from_secs(3),
        core::future::poll_fn(|context| {
            assert!(Future::poll(waiting.as_mut(), context).is_pending());
            let started = registry
                .gather()
                .iter()
                .filter(|family| family.get_name() == "substrate_rpc_calls_started")
                .flat_map(
                    substrate_prometheus_endpoint::prometheus::proto::MetricFamily::get_metric,
                )
                .map(|metric| metric.get_counter().get_value())
                .sum::<f64>();
            if started == (POINT_PARALLELISM + POINT_CHEAP + 2) as f64 {
                Poll::Ready(())
            } else {
                context.waker().wake_by_ref();
                Poll::Pending
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(ran.load(Ordering::Relaxed), 0, "work waits for serving capacity");
    for _ in 0..POINT_PARALLELISM {
        release.send(()).unwrap();
    }
    let answer = tokio::time::timeout(Duration::from_secs(3), waiting).await.unwrap();
    let answer: Value = serde_json::from_slice(answer.body()).unwrap();
    assert_eq!(answer["result"], "ran", "{answer}");
    assert_eq!(ran.load(Ordering::Relaxed), 1);
    let every = wait::completed(
        "every execution returns its RPC permit",
        Arc::clone(&pool).acquire_many_owned(POINT_PARALLELISM as u32),
    )
    .await
    .unwrap();
    drop(every);
    drop(executions);
    let stopped = server.handle().clone();
    drop(server);
    wait::completed("the RPC server stops", stopped.stopped()).await;
}

#[tokio::test]
async fn executions_holding_every_permit_delay_no_sync_or_status_call() {
    let config = configuration();
    let (started, mut ready) = mpsc::channel(POINT_PARALLELISM);
    let (release, held) = std::sync::mpsc::sync_channel(POINT_PARALLELISM);
    let held = Arc::new(Mutex::new(held));
    let mut module = RpcModule::new(());
    let _ = module
        .register_blocking_method("held", move |_, _, _| {
            started.try_send(()).unwrap();
            wait::receive("the held RPC method is released", &held.lock()).unwrap();
            "done"
        })
        .unwrap();
    let _ = module.register_method("system_name", |_, _, _| "shukuzo").unwrap();
    let _ = module
        .register_async_method(
            "system_health",
            async |_, _, _| json!({"peers": 0, "isSyncing": false, "shouldHavePeers": false}),
        )
        .unwrap();
    let module = crate::rpc::answer::pool_exempt(module, &["system_health"]);
    let pool = Arc::new(Semaphore::new(POINT_PARALLELISM));
    let (server, _methods) = start(
        bind(&config, NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::clone(&pool),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"held"}"#;
    let mut executions = Vec::new();
    for _ in 0..POINT_PARALLELISM {
        let mut socket =
            wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
        written(
            &mut socket,
            format!(
                "POST / HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await;
        wait::completed("the RPC method has entered", ready.recv()).await.unwrap();
        executions.push(socket);
    }
    assert_eq!(pool.available_permits(), 0);
    let host = address.to_string();
    let name = http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":2,"method":"system_name"}"#),
    )
    .await;
    assert_eq!(serde_json::from_slice::<Value>(name.body()).unwrap()["result"], "shukuzo");
    let health = http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":3,"method":"system_health"}"#),
    )
    .await;
    assert_eq!(serde_json::from_slice::<Value>(health.body()).unwrap()["result"]["peers"], 0);
    let probe = http(address, http::Method::GET, "/health", &host, Bytes::new()).await;
    assert_eq!(probe.status(), http::StatusCode::OK);
    for _ in 0..POINT_PARALLELISM {
        release.send(()).unwrap();
    }
    let every = wait::completed(
        "every execution returns its RPC permit",
        Arc::clone(&pool).acquire_many_owned(POINT_PARALLELISM as u32),
    )
    .await
    .unwrap();
    drop(every);
    drop(executions);
    let stopped = server.handle().clone();
    drop(server);
    wait::completed("the RPC server stops", stopped.stopped()).await;
}

/// Calls waiting on a WebSocket hold the request bound in bytes; at it the session reads no
/// further message until one of them ends, as the SDK's server stops reading, and every call is
/// answered.
#[tokio::test]
async fn ws_waiting_at_the_request_bound_pauses_reading() {
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let mut module = RpcModule::new(());
    {
        let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
        let _ = module
            .register_async_method("state_call", move |_, _, _| {
                let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                async move {
                    entered.add_permits(1);
                    release.acquire().await.unwrap().forget();
                    "done"
                }
            })
            .unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut socket = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let stream = stream.into_std().unwrap();
    let probe = TcpStream::from_std(stream.try_clone().unwrap()).unwrap();
    let (mut connection, _stop) =
        connection::tests::connection(TcpStream::from_std(stream).unwrap(), peer, wait::START);
    connection.methods = Arc::new(Methods::from(module));
    Arc::get_mut(&mut connection.endpoint).unwrap().message_buffer = 4;
    connection
        .read
        .admit(
            &connection.shared.budget,
            input::completion(connection.endpoint.input_limit()),
            &core::cell::Cell::new(false),
        )
        .await
        .unwrap();
    let mut session = std::pin::pin!(websocket::serve(
        connection,
        jsonrpsee::core::server::ConnectionId(0),
        None,
    ));
    let frame = |id, padding| {
        let message = format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"state_call"}}{}"#,
            " ".repeat(padding)
        );
        wire::frame(wire::Fin::Final, 1, message.as_bytes())
    };
    wait::completed("three calls occupy the request bound", async {
        tokio::select! {
            () = &mut session => panic!("session closed before reaching the bound"),
            () = async {
                for id in 1..=3 {
                    socket.write_all(&frame(id, 400_000)).await.unwrap();
                }
                entered.acquire_many(3).await.unwrap().forget();
            } => {}
        }
    })
    .await;
    let fourth = frame(4, 0);
    socket.write_all(&fourth).await.unwrap();
    let mut unread = [0];
    assert_eq!(probe.peek(&mut unread).await.unwrap(), 1);
    assert!(futures::poll!(session.as_mut()).is_pending());
    assert!(matches!(futures::poll!(std::pin::pin!(probe.peek(&mut unread))), Poll::Ready(Ok(1))));
    assert_eq!(unread, [fourth[0]]);
    assert_eq!(entered.available_permits(), 0);
    release.add_permits(1);
    wait::completed("all four calls answer after reading resumes", async {
        tokio::select! {
            () = &mut session => panic!("session closed with unanswered calls"),
            () = async {
                entered.acquire().await.unwrap().forget();
                release.add_permits(3);
                let mut ids = Vec::new();
                for _ in 0..4 {
                    let answer = connection::tests::input::websocket_value(&mut socket).await;
                    assert_eq!(answer["result"], "done", "{answer}");
                    ids.push(answer["id"].as_u64().unwrap());
                }
                ids.sort_unstable();
                assert_eq!(ids, [1, 2, 3, 4]);
            } => {}
        }
    })
    .await;
}

pub(crate) fn endpoint(config: &RpcConfiguration, listen_addr: SocketAddr) -> RpcEndpoint {
    RpcEndpoint {
        listen_addr,
        is_optional: false,
        retry_random_port: false,
        batch_config: config.batch_config,
        max_connections: config.max_connections,
        max_payload_in_mb: config.max_request_size,
        max_payload_out_mb: config.max_response_size,
        max_subscriptions_per_connection: config.max_subs_per_conn,
        max_buffer_capacity_per_connection: config.message_buffer_capacity,
        rate_limit: None,
        rate_limit_trust_proxy_headers: false,
        rate_limit_whitelisted_ips: Vec::new(),
        cors: config.cors.clone(),
        rpc_methods: config.methods,
    }
}

pub(crate) fn configuration() -> RpcConfiguration {
    RpcConfiguration {
        addr: None,
        // A closed connection keeps its place until the server has seen its client's end.
        max_connections: 64,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
        max_response_size: 1,
        id_provider: None,
        max_subs_per_conn: 1,
        port: 0,
        message_buffer_capacity: 4,
        batch_config: RpcBatchRequestConfig::Unlimited,
        rate_limit: None,
        rate_limit_whitelisted_ips: Vec::new(),
        rate_limit_trust_proxy_headers: false,
    }
}

/// Slow calls occupy the connection's slots together; excess calls wait for a slot and are all
/// answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_slow_calls_of_one_write_run_in_parallel() {
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let (started, mut ready) = mpsc::channel(WS_CALLS);
    let mut module = RpcModule::new(());
    {
        let (running, most, release) =
            (Arc::clone(&running), Arc::clone(&most), Arc::clone(&release));
        let _ = module
            .register_async_method("state_call", move |_, _, extensions| {
                let (running, most, release, started) = (
                    Arc::clone(&running),
                    Arc::clone(&most),
                    Arc::clone(&release),
                    started.clone(),
                );
                async move {
                    let connection =
                        extensions.get::<crate::rpc::concurrency::Connection>().unwrap().clone();
                    let _permits = wait::completed(
                        "the parallel RPC call acquires its permit",
                        connection.acquire(),
                    )
                    .await;
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    let _ = most.fetch_max(now, Ordering::SeqCst);
                    started.send(()).await.unwrap();
                    let _released =
                        wait::completed("the parallel RPC call is released", release.acquire())
                            .await
                            .unwrap();
                    let _ = running.fetch_sub(1, Ordering::SeqCst);
                    Ok::<_, jsonrpsee::types::ErrorObjectOwned>("done")
                }
            })
            .unwrap();
    }
    let (server, _methods) = start(
        bind(&configuration(), NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::answer::pool_exempt(module, &["state_call"]),
        Vec::new(),
        Arc::new(Semaphore::new(WS_PARALLELISM)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(&mut socket, WS_UPGRADE.replace("{host}", &address.to_string()).as_bytes()).await;
    let mut received = Vec::new();
    let head = upgraded(&mut socket, &mut received).await;
    assert!(received.starts_with(b"HTTP/1.1 101 "));
    let _ = received.drain(..head);
    let requests = (0..WS_CALLS)
        .flat_map(|id| {
            let payload = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"state_call","params":["Core_version","0x"]}}"#);
            let mut frame = vec![0x81];
            match payload.len() {
                length @ 0..126 => frame.push(0x80 | u8::try_from(length).unwrap()),
                length => {
                    frame.push(0x80 | 126);
                    frame.extend_from_slice(&u16::try_from(length).unwrap().to_be_bytes());
                }
            }
            frame.extend_from_slice(&[0; 4]);
            frame.extend_from_slice(payload.as_bytes());
            frame
        })
        .collect::<Vec<_>>();
    written(&mut socket, &requests).await;
    for _ in 0..WS_TOGETHER {
        wait::completed("a parallel RPC call has entered", ready.recv()).await.unwrap();
    }
    assert_eq!(running.load(Ordering::SeqCst), WS_TOGETHER);
    release.add_permits(WS_TOGETHER);
    let mut ids = Vec::new();
    let mut completed = 0;
    let answered = AtomicUsize::new(0);
    wait::value(
        "every parallel RPC request has its answer",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} of {WS_CALLS} answers received", answered.load(Ordering::Relaxed)),
        core::future::pending(),
        async {
            loop {
                while received.len() >= 2 && received.len() >= 2 + usize::from(received[1] & 0x7F) {
                    let length = usize::from(received[1] & 0x7F);
                    let frame = received.drain(..2 + length).collect::<Vec<_>>();
                    if frame[0] & 0x0F == 0x1 {
                        let answer: Value = serde_json::from_slice(&frame[2..]).unwrap();
                        assert_eq!(answer["result"], "done", "{answer}");
                        completed += 1;
                        ids.push(answer["id"].as_u64().unwrap());
                        answered.store(ids.len(), Ordering::Relaxed);
                    }
                }
                if ids.len() == WS_CALLS {
                    break;
                }
                let mut chunk = [0_u8; 4096];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                received.extend_from_slice(&chunk[..read]);
            }
        },
    )
    .await;

    ids.sort_unstable();
    assert_eq!(ids, (0..WS_CALLS as u64).collect::<Vec<_>>(), "every answer pairs by id");
    assert_eq!(completed, WS_CALLS);
    assert_eq!(most.load(Ordering::SeqCst), WS_TOGETHER);
    assert_eq!(running.load(Ordering::SeqCst), 0);
    drop(server);
}

/// A HEAD request is answered with its head alone, its length given, so the answer to the
/// request pipelined behind it follows at once (hyper's `Server::encode`); an HTTP/1.0
/// request is answered in HTTP/1.0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_answers_carry_no_body() {
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let (server, _methods) = start(
        bind(&configuration(), NonZero::<usize>::MIN).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let call = r#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#;
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(
        &mut socket,
        format!(
                "HEAD / HTTP/1.1\r\nHost: {address}\r\n\r\nPOST / HTTP/1.0\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{call}",
                call.len()
        )
        .as_bytes(),
    )
    .await;
    let mut received = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), socket.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    let received = String::from_utf8(received).unwrap();
    let (head, rest) = received.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 405 "), "{received}");
    assert!(head.contains("content-length: 50"), "{received}");
    assert!(rest.starts_with("HTTP/1.0 200 OK\r\n"), "{received}");
    assert!(rest.ends_with(r#""result":"ok"}"#), "{received}");
    drop(server);
}

/// A WebSocket session is pinged at the handshake and every `KEEPALIVE`, as the SDK's is: a client
/// that sends any frame within `INACTIVE` stays, a pong or a message alike, and one that sends
/// nothing misses a ping at each `KEEPALIVE` from `INACTIVE` on and is closed 1000 at its
/// `MISSED`th.
#[tokio::test(start_paused = true)]
async fn websocket_sessions_close_after_the_sdk_inactivity() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let methods = Arc::new(Methods::from(RpcModule::new(())));
    let root = input().unwrap();
    let shared = Arc::new(Shared {
        pool: Arc::new(Semaphore::new(4)),
        width: 4,
        budget: budgets(root),
        eth_filters: Arc::new(
            Budget::try_new(crate::rpc::eth::filters::FILTER_BUDGET_BYTES).unwrap(),
        ),
        sockets: Arc::new(sockets::Sockets::new(4, sockets::FIRST_REQUEST)),
        subscriptions: Arc::new(Semaphore::new(64)),
        max_global_subscriptions: 64,
        pool_exempt: Arc::default(),
        ids: Arc::new(sc_rpc_server::RandomStringIdProvider::new(ID_LENGTH)),
        node: tokio::runtime::Handle::current(),
        connections: AtomicUsize::new(0),
        metrics: None,
        entries: Arc::new(Vec::new()),
    });
    let endpoint = Arc::new(Endpoint {
        port: address.port(),
        hosts: false,
        cors: Cors::Any,
        deny_unsafe: DenyUnsafe::No,
        max_body: MEGABYTE as usize,
        max_response: MEGABYTE as usize,
        batch: RpcBatchRequestConfig::Unlimited,
        max_subscriptions: 1,
        message_buffer: 4,
        rate_limit: None,
        trust_proxy_headers: false,
        whitelist: Vec::new(),
    });
    let (_stop, stopping) = watch::channel(false);
    for answer in [None, Some(WS_TEXT), Some(WS_PONG)] {
        let mut client = TcpStream::connect(address).await.unwrap();
        let opened = tokio::time::Instant::now();
        let (stream, peer) = listener.accept().await.unwrap();
        // This test starts below HTTP's upgrade, which normally supplies the input
        // completion credit from which the session transfers its control storage.
        let mut read = Buffer::default();
        read.admit(
            &shared.budget,
            input::completion(endpoint.input_limit()),
            &core::cell::Cell::new(false),
        )
        .await
        .unwrap();
        let connection = Connection {
            stream,
            read,
            output: Output::default(),
            endpoint: Arc::clone(&endpoint),
            shared: Arc::clone(&shared),
            methods: Arc::clone(&methods),
            peer,
            stop: stopping.clone(),
            parking: sockets::idle::Parking::default(),
            socket: shared.sockets.admit().unwrap(),
            open: Open(Arc::new(AtomicUsize::new(1))),
        };
        let local = tokio::task::LocalSet::new();
        let served = local.spawn_local(websocket::serve(
            connection,
            jsonrpsee::core::server::ConnectionId(0),
            None,
        ));
        local
            .run_until(async move {
                let Some(frame) = answer else {
                    let close = websocket::INACTIVE
                        + (u32::try_from(websocket::MISSED).unwrap() - 1) * sockets::KEEPALIVE;
                    let mut received = Vec::new();
                    // reason: a session that is never closed fails here, not hangs.
                    let _ = tokio::time::timeout(
                        close + sockets::KEEPALIVE,
                        client.read_to_end(&mut received),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    // reason: the pings at the handshake and at each period before the last miss,
                    // then the close at that miss, as jsonrpsee's inactivity check closes.
                    let pings = WS_PING.repeat(
                        usize::try_from(close.as_secs() / sockets::KEEPALIVE.as_secs()).unwrap(),
                    );
                    assert_eq!(received, [&pings[..], &WS_CLOSE[..]].concat());
                    assert_eq!(opened.elapsed(), close);
                    served.await.unwrap();
                    return;
                };
                let lively = async {
                    // reason: a frame within each `INACTIVE` keeps the session, through many
                    // periods past the silent client's close.
                    for _ in 0..8 {
                        client.write_all(&frame).await.unwrap();
                        tokio::time::sleep(websocket::INACTIVE - sockets::KEEPALIVE / 2).await;
                    }
                };
                tokio::select! {
                    _ = served => panic!("a session that sends frames ended"),
                    () = lively => {}
                }
            })
            .await;
    }
}

#[tokio::test]
async fn start_serving_adopts_inherited_listeners_without_store() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let bound =
        try_from_listeners(&configuration(), vec![listener], NonZero::<usize>::MIN).unwrap();
    let mut module = RpcModule::new(());
    let _ = module.register_method("ping", |_, _, _| "pong").unwrap();
    let (server, _failed) = prepare_serving(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::RemoteRpc::from_parts(module, Vec::new()),
        None,
        Arc::new(Semaphore::new(2)),
        sockets::FIRST_REQUEST,
    )
    .unwrap()
    .start();
    assert_eq!(server.listen_addrs(), &[address]);
    let body = Bytes::from(r#"{"jsonrpc":"2.0","id":7,"method":"ping","params":[]}"#);
    let response = http(address, http::Method::POST, "/", &address.to_string(), body).await;
    assert_eq!(response.status(), http::StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(response.body()).unwrap(),
        json!({"jsonrpc": "2.0", "id": 7, "result": "pong"})
    );
    drop(server);
}

#[test]
fn bootstrap_configuration_round_trips_operator_flags() {
    let original = ServingConfiguration {
        rpc: RpcConfiguration {
            addr: None,
            methods: sc_rpc_server::RpcMethods::Safe,
            max_connections: 7,
            cors: Some(vec![String::from("http://allowed.example")]),
            max_request_size: 15,
            max_response_size: 20,
            id_provider: None,
            max_subs_per_conn: 1024,
            port: 9944,
            message_buffer_capacity: 64,
            batch_config: RpcBatchRequestConfig::Limit(4),
            rate_limit: Some(NonZeroU32::new(12).unwrap()),
            rate_limit_whitelisted_ips: vec!["10.0.0.0/8".parse::<IpNetwork>().unwrap()],
            rate_limit_trust_proxy_headers: true,
        },
        impl_name: String::from("shukuzo"),
        impl_version: String::from("0.1.0"),
        chain_id: String::from("finney"),
        chain_name: String::from("Finney"),
        chain_type: ChainType::Custom(String::from("Bittensor")),
        chain_properties: br#"{"tokenDecimals":9,"tokenSymbol":"TAO"}"#.to_vec(),
        pruning: shukuzo_store::pruning::Pruning::default(),
        warp_sync_checkpoint_rpc: true,
        query_storage_rpc: true,
        service_methods: vec![String::from("shukuzo_status"), String::from("system_syncState")],
        offchain_runtime_slots: NonZeroU32::new(8).unwrap(),
        query_memory: 1 << 30,
        filter_seed: [7, 19],
        hasher_seed: 99,
        log_directives: vec![String::from("shukuzo_node::listener=debug")],
        log_colored: true,
    };
    let encoded = original.encode();
    let decoded = ServingConfiguration::decode(&encoded).unwrap();
    assert!(matches!(decoded.rpc.methods, sc_rpc_server::RpcMethods::Safe));
    assert_eq!(decoded.rpc.max_connections, original.rpc.max_connections);
    assert_eq!(decoded.rpc.cors, original.rpc.cors);
    assert_eq!(decoded.rpc.max_request_size, original.rpc.max_request_size);
    assert_eq!(decoded.rpc.max_response_size, original.rpc.max_response_size);
    assert_eq!(decoded.rpc.max_subs_per_conn, original.rpc.max_subs_per_conn);
    assert_eq!(decoded.rpc.port, original.rpc.port);
    assert_eq!(decoded.rpc.message_buffer_capacity, original.rpc.message_buffer_capacity);
    assert!(matches!(decoded.rpc.batch_config, RpcBatchRequestConfig::Limit(4)));
    assert_eq!(decoded.rpc.rate_limit, original.rpc.rate_limit);
    assert_eq!(decoded.rpc.rate_limit_whitelisted_ips, original.rpc.rate_limit_whitelisted_ips);
    assert_eq!(
        decoded.rpc.rate_limit_trust_proxy_headers,
        original.rpc.rate_limit_trust_proxy_headers
    );
    assert_eq!(decoded.encode(), encoded);
    let spec = decoded.chain_spec().unwrap();
    assert_eq!(spec.id(), "finney");
    assert_eq!(spec.name(), "Finney");
    assert_eq!(spec.chain_type(), ChainType::Custom(String::from("Bittensor")));
    let _ = ServingConfiguration::decode(&[]).unwrap_err();
    let mut trailing = encoded;
    trailing.push(0);
    let _ = ServingConfiguration::decode(&trailing).unwrap_err();
}

#[tokio::test]
async fn root_budget_scales_with_query_memory_and_admits_stock_response_limit() {
    assert_eq!(
        input().unwrap().limit(),
        Serving::of(NonZero::<usize>::MIN, DEFAULT_QUERY_MEMORY).budget_bytes()
    );
    let stock_limit = RpcConfiguration {
        max_request_size: 15,
        max_response_size: answer_megabytes(15),
        ..configuration()
    };
    assert_eq!(stock_limit.max_response_size, 56);
    for query_memory in [0_usize, 512 << 20, 1 << 30, 2 << 30, 4 << 30] {
        let plan = Serving::of(NonZero::<usize>::MIN, query_memory);
        let budget = root_budget(plan.budget_bytes()).unwrap();
        assert_eq!(budget.limit(), plan.budget_bytes());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let bound = try_from_listeners(&stock_limit, vec![listener], NonZero::<usize>::MIN)
            .unwrap()
            .with_budget(budget, input_budget(&stock_limit, plan.input_bytes()).unwrap());
        let (server, _failed) = prepare_serving(
            bound,
            None,
            &tokio::runtime::Handle::current(),
            crate::rpc::RemoteRpc::from_parts(RpcModule::new(()), Vec::new()),
            None,
            Arc::new(Semaphore::new(2)),
            sockets::FIRST_REQUEST,
        )
        .unwrap()
        .start();
        drop(server);
    }
}

#[test]
fn slow_requests_leave_room_for_the_largest_answer() {
    let plan = Serving::of(NonZero::new(4).unwrap(), 1 << 30);
    let root = root_budget(plan.budget_bytes() - plan.call_memo - plan.read_cache).unwrap();
    let inputs = root_budget(plan.input_bytes()).unwrap();
    let large = inputs.limit() - budget::SMALL_RESERVE_BYTES;
    let small = core::iter::repeat_n(SMALL_CREDIT_BYTES, inputs.limit() / SMALL_CREDIT_BYTES);
    let held: Vec<_> = core::iter::once(large)
        .chain(small)
        .map_while(|bytes| Some((inputs.charge(bytes).ok()?, root.charge(bytes).unwrap())))
        .collect();
    assert!(inputs.remaining() < SMALL_CREDIT_BYTES);
    let beside = crate::rpc::answer::SMALL_BYTES + call::SUBSCRIPTION_BYTES;
    let _beside = root.charge(beside).unwrap();
    let _answer = root.charge(112 << 20).unwrap();
    drop(held);
}

#[tokio::test]
async fn large_answers_do_not_starve_system_health_and_health_endpoint() {
    let mut module = RpcModule::new(());
    let _ = module
        .register_method("system_health", |_, _, _| {
            serde_json::json!({
                "peers": 4,
                "isSyncing": false,
                "shouldHavePeers": true,
            })
        })
        .unwrap();
    let config = RpcConfiguration {
        max_request_size: 15,
        max_response_size: answer_megabytes(15),
        ..configuration()
    };
    let root = root_budget(256 << 20).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let bound = try_from_listeners(&config, vec![listener], NonZero::<usize>::MIN)
        .unwrap()
        .with_budget(Arc::clone(&root), input_budget(&config, root.limit()).unwrap());
    let (server, _failed) = prepare_serving(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::RemoteRpc::from_parts(module, Vec::new()),
        None,
        Arc::new(Semaphore::new(4)),
        sockets::FIRST_REQUEST,
    )
    .unwrap()
    .start();
    let address = server.listen_addrs()[0];

    // Saturate the entire 240 MiB large pool (4 x 56 MiB answers + 16 MiB) while leaving the
    // 16 MiB small reserve intact for small health probes.
    let large_charges = [
        root.charge(56 << 20).unwrap(),
        root.charge(56 << 20).unwrap(),
        root.charge(56 << 20).unwrap(),
        root.charge(56 << 20).unwrap(),
        root.charge(16 << 20).unwrap(),
    ];
    assert_eq!(root.remaining(), budget::SMALL_RESERVE_BYTES);
    let _ = root.charge(SMALL_CREDIT_BYTES + 1).unwrap_err();

    let mut health = TcpStream::connect(address).await.unwrap();
    health
        .write_all(b"GET /health HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let health_reply = wait::completed("GET /health succeeds under saturated large pool", async {
        let mut bytes = Vec::new();
        let _ = health.read_to_end(&mut bytes).await.unwrap();
        bytes
    })
    .await;
    assert!(
        health_reply.starts_with(b"HTTP/1.1 200 OK\r\n"),
        "expected 200 OK from /health: {}",
        String::from_utf8_lossy(&health_reply)
    );

    let mut rpc = TcpStream::connect(address).await.unwrap();
    let body = br#"{"jsonrpc":"2.0","id":1,"method":"system_health","params":[]}"#;
    let request = format!(
        "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    rpc.write_all(request.as_bytes()).await.unwrap();
    rpc.write_all(body).await.unwrap();
    let rpc_reply =
        wait::completed("system_health RPC succeeds under saturated large pool", async {
            let mut bytes = Vec::new();
            let _ = rpc.read_to_end(&mut bytes).await.unwrap();
            bytes
        })
        .await;
    let text = String::from_utf8_lossy(&rpc_reply);
    assert!(text.starts_with("HTTP/1.1 200 OK\r\n"), "{text}");
    assert!(text.contains(r#""peers":4"#), "{text}");

    drop((large_charges, health, rpc, server));
    wait::completed("root budget returns every byte", async {
        while root.remaining() != root.limit() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn exhausted_eth_filter_budget_does_not_starve_rpc_input_or_health() {
    let root = root_budget(256 << 20).unwrap();
    let held_filter = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&held_filter);
    let mut module = RpcModule::new(());
    let _ = module
        .register_method("system_health", |_, _, _| {
            serde_json::json!({
                "peers": 1,
                "isSyncing": false,
                "shouldHavePeers": true,
            })
        })
        .unwrap();
    let _ = module
        .register_method("eth_drainFilters", move |_, _, ext| {
            let owner = ext.get::<crate::rpc::eth::filters::Owner>().unwrap();
            let full = owner.budget.charge(owner.budget.limit()).unwrap();
            let _ = owner.budget.charge(1).unwrap_err();
            *slot.lock() = Some(full);
            owner.budget.limit()
        })
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let bound = try_from_listeners(&configuration(), vec![listener], NonZero::<usize>::MIN)
        .unwrap()
        .with_budget(Arc::clone(&root), input_budget(&configuration(), root.limit()).unwrap());
    let (server, _failed) = prepare_serving(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::RemoteRpc::from_parts(module, Vec::new()),
        None,
        Arc::new(Semaphore::new(2)),
        sockets::FIRST_REQUEST,
    )
    .unwrap()
    .start();
    let address = server.listen_addrs()[0];
    let drain = http(
        address,
        http::Method::POST,
        "/",
        "localhost",
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"eth_drainFilters","params":[]}"#),
    )
    .await;
    assert_eq!(drain.status(), http::StatusCode::OK);
    assert!(
        String::from_utf8_lossy(drain.body())
            .contains(&crate::rpc::eth::filters::FILTER_BUDGET_BYTES.to_string())
    );
    assert!(root.remaining() <= root.limit() - crate::rpc::eth::filters::FILTER_BUDGET_BYTES);
    let health = http(address, http::Method::GET, "/health", "localhost", Bytes::new()).await;
    assert_eq!(health.status(), http::StatusCode::OK);
    let rpc_health = http(
        address,
        http::Method::POST,
        "/",
        "localhost",
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":2,"method":"system_health","params":[]}"#),
    )
    .await;
    assert_eq!(rpc_health.status(), http::StatusCode::OK);
    assert!(String::from_utf8_lossy(rpc_health.body()).contains("\"peers\":1"));
    drop(held_filter.lock().take());
    drop(server);
    assert_eq!(root.remaining(), root.limit());
}

#[tokio::test]
async fn shared_sockets_and_idle_enforce_connection_limit_across_listeners() {
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let first_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    first_listener.set_nonblocking(true).unwrap();
    let second_listener = std::net::TcpListener::bind("[::1]:0")
        .or_else(|_| std::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    second_listener.set_nonblocking(true).unwrap();
    let sockets = Arc::new(sockets::Sockets::new(2, sockets::FIRST_REQUEST));
    let root = root_budget(256 << 20).unwrap();
    let config = RpcConfiguration { max_connections: 2, ..configuration() };
    let bound =
        try_from_listeners(&config, vec![first_listener, second_listener], NonZero::<usize>::MIN)
            .unwrap()
            .with_budget(Arc::clone(&root), input_budget(&config, root.limit()).unwrap())
            .with_sockets(Arc::clone(&sockets));
    let (server, _failed) = prepare_serving(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::RemoteRpc::from_parts(module, Vec::new()),
        None,
        Arc::new(Semaphore::new(2)),
        sockets::FIRST_REQUEST,
    )
    .unwrap()
    .start();
    let [first_address, second_address] = server.listen_addrs() else {
        panic!("expected two listeners");
    };

    let mut client_a = TcpStream::connect(*first_address).await.unwrap();
    let mut client_b = TcpStream::connect(*second_address).await.unwrap();
    let body = br#"{"jsonrpc":"2.0","id":1,"method":"echo"}"#;
    let request = format!(
        "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
        body.len(),
        core::str::from_utf8(body).unwrap(),
    );
    client_a.write_all(request.as_bytes()).await.unwrap();
    client_b.write_all(request.as_bytes()).await.unwrap();
    assert_eq!(
        connection::tests::answer(&mut client_a, &mut Vec::new()).await,
        serde_json::json!({"jsonrpc":"2.0","id":1,"result":"ok"})
    );
    assert_eq!(
        connection::tests::answer(&mut client_b, &mut Vec::new()).await,
        serde_json::json!({"jsonrpc":"2.0","id":1,"result":"ok"})
    );
    assert_eq!(sockets.available(), 0);

    // Connecting a 3rd client on listener B must evict an idle connection across the shared pool.
    let mut client_c = TcpStream::connect(*second_address).await.unwrap();
    client_c.write_all(request.as_bytes()).await.unwrap();
    assert_eq!(
        connection::tests::answer(&mut client_c, &mut Vec::new()).await,
        serde_json::json!({"jsonrpc":"2.0","id":1,"result":"ok"})
    );
    assert_eq!(sockets.available(), 0);
    let evicted = wait::completed("one idle client sees EOF after eviction", async {
        let mut buf_a = [0_u8; 1];
        let mut buf_b = [0_u8; 1];
        tokio::select! {
            res = client_a.read(&mut buf_a) => res,
            res = client_b.read(&mut buf_b) => res,
        }
    })
    .await;
    assert!(matches!(evicted, Ok(0) | Err(_)), "expected evicted client EOF, got {evicted:?}");

    drop((client_a, client_b, client_c));
    wait::completed("shared sockets return every permit", async {
        while sockets.available() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    drop(server);
}

#[tokio::test]
async fn stalled_notification_admission_closes_websocket_connection() {
    let mut module = RpcModule::new(());
    let _ = module
        .register_subscription(
            "eth_subscribe",
            "eth_subscription",
            "eth_unsubscribe",
            async |_params, pending, _context, ext| {
                let gate = ext.get::<Arc<NotificationGate>>().cloned().unwrap();
                let Ok(sink) = pending.accept().await else {
                    return jsonrpsee::core::server::SubscriptionCloseResponse::None;
                };
                // Hold the ledger past 256 KiB without draining, then fail a bounded admission.
                let first =
                    call::tests::try_admit(&gate, PER_CONN_NOTIFICATION_BYTES + 1024).unwrap();
                let outcome = gate.admit(1024, Duration::from_millis(50)).await;
                if matches!(outcome, AdmitOutcome::TimedOut) {
                    gate.fail_connection();
                }
                drop(first);
                sink.closed().await;
                jsonrpsee::core::server::SubscriptionCloseResponse::None
            },
        )
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let root = root_budget(256 << 20).unwrap();
    let bound = try_from_listeners(&configuration(), vec![listener], NonZero::<usize>::MIN)
        .unwrap()
        .with_budget(Arc::clone(&root), input_budget(&configuration(), root.limit()).unwrap());
    let (server, _failed) = prepare_serving(
        bound,
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::RemoteRpc::from_parts(module, Vec::new()),
        None,
        Arc::new(Semaphore::new(2)),
        sockets::FIRST_REQUEST,
    )
    .unwrap()
    .start();
    let address = server.listen_addrs()[0];
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(&mut socket, WS_UPGRADE.replace("{host}", &address.to_string()).as_bytes()).await;
    let mut received = Vec::new();
    let head = upgraded(&mut socket, &mut received).await;
    assert!(received.starts_with(b"HTTP/1.1 101 "));
    let _ = received.drain(..head);
    let body = br#"{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":[]}"#;
    let mut frame = vec![0x81, 0x80 | u8::try_from(body.len()).unwrap(), 0, 0, 0, 0];
    frame.extend_from_slice(body);
    written(&mut socket, &frame).await;
    // Once the stalled notification times out and calls `fail_connection()`, the server closes the
    // WebSocket connection instead of leaving the client with a silently dead subscription.
    let closed = wait::completed("stalled WebSocket closes after subscribe reply", async {
        let mut buffer = [0_u8; 512];
        // Bound: terminates on EOF or transport error when the server closes the socket.
        loop {
            match socket.read(&mut buffer).await {
                Ok(0) | Err(_) => break true,
                Ok(read) => received.extend_from_slice(&buffer[..read]),
            }
        }
    })
    .await;
    assert!(closed);
    assert!(
        String::from_utf8_lossy(&received).contains(r#""result":"#),
        "subscribe reply should arrive before the stalled connection closes"
    );
    drop((socket, server));
}

#[test]
fn filter_budget_caps_refuses_and_releases_against_root() {
    let root = root_budget(64 << 20).unwrap();
    let filters = filter_budget(&root).unwrap();
    assert_eq!(filters.limit(), crate::rpc::eth::filters::FILTER_BUDGET_BYTES);

    let full = filters.charge(filters.limit()).unwrap();
    assert_eq!(root.limit() - root.remaining(), filters.limit());
    let _ = filters.charge(1).unwrap_err();
    drop(full);
    assert_eq!(root.remaining(), root.limit());

    // Exhaust large root budget while keeping SMALL_RESERVE_BYTES intact; a large filter charge
    // must fail without blocking or drawing from the small reserve.
    let large_free = root.limit() - budget::SMALL_RESERVE_BYTES;
    let fill = root.charge(large_free - (32 << 10)).unwrap();
    let _ = filters.charge(128 << 10).unwrap_err();
    assert_eq!(root.remaining(), budget::SMALL_RESERVE_BYTES + (32 << 10));
    drop(fill);
    assert_eq!(root.remaining(), root.limit());
}

#[test]
fn the_request_bound_saturates_at_u32() {
    let config = RpcConfiguration { max_request_size: 4096, ..configuration() };
    let address = SocketAddr::from(([127, 0, 0, 1], 0));
    let endpoint = Endpoint::try_new(&config, &address).unwrap();
    assert_eq!(u32::try_from(endpoint.max_body), Ok(u32::MAX));
}
