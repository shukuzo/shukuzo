mod prometheus;
mod splitting;
mod wire;

use super::websocket::{INACTIVE, MISSED};
use super::*;
use crate::rpc::answer::tests::{native_entries, sdk_module};
use crate::rpc::server::connection::{Connection, Open, Output};
use crate::sockets::KEEPALIVE;
use bytes::Bytes;
use core::future::Future as _;
use core::task::{Context, Poll, Waker};
use http_body_util::BodyExt as _;
use jsonrpsee::core::client::{
    ClientBuilder, ClientT as _, ReceivedMessage, SubscriptionClientT as _,
    TransportReceiverT as _, TransportSenderT as _,
};
use serde_json::{Value, json};
use shukuzo_test_utils::wait;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

#[derive(Clone)]
pub(crate) struct SubscriptionProbe {
    pub connections: mpsc::Sender<SubscriptionAccounting>,
}

pub(crate) struct SubscriptionAccounting {
    pub connection: crate::rpc::concurrency::Connection,
    pub bounded: jsonrpsee::core::server::BoundedSubscriptions,
    pub answers: Arc<Budget>,
}

pub(crate) fn observe_subscription(calls: &call::Calls) {
    let mut methods = calls.methods.as_ref().clone();
    if let Some(probe) = methods.extensions().get::<SubscriptionProbe>() {
        let accounting = SubscriptionAccounting {
            connection: calls.connection.clone(),
            bounded: calls.subscriptions.as_ref().unwrap().limit().clone(),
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
    pub(crate) fn handle(&self) -> &Stopped {
        &self.stop
    }
}

#[tokio::test]
async fn input_completion_larger_than_the_root_is_refused_at_startup() {
    assert!(input::completion((128 << 20) + framing::HEAD_BYTES) <= INPUT_BYTES);
    let config = RpcConfiguration {
        addr: None,
        max_connections: 2,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 128,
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
        &Weak::new(),
        bind(&config, &runtime).unwrap(),
        None,
        &runtime,
        RpcModule::new(()),
        Vec::new(),
        None,
        Arc::new(Semaphore::new(1)),
        1,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
    );
    let error = match result {
        Err(error) => error.to_string(),
        Ok(_) => panic!("an impossible input completion was accepted"),
    };
    assert!(error.contains("request completion allowance"), "{error}");
    assert!(error.contains("536870912"), "{error}");
    assert!(error.contains("WebSocket"), "{error}");
}

/// Answer memory does not depend on the connection limit or the host's parallelism: a server
/// whose sockets times serving threads exceed the allowance starts, its calls waiting for
/// answer slots instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn any_connection_limit_starts() {
    let config = RpcConfiguration { max_connections: u32::MAX, ..configuration() };
    let runtime = tokio::runtime::Handle::current();
    let (server, _methods) = start(
        &Weak::new(),
        bind(&config, &runtime).unwrap(),
        None,
        &runtime,
        RpcModule::new(()),
        Vec::new(),
        None,
        Arc::new(Semaphore::new(1)),
        1,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
    )
    .unwrap();
    drop(server);
}

#[test]
fn proxy_headers_validate_every_stanza_without_retaining_the_collection() {
    let mut bytes = b"GET / HTTP/1.1\r\nforwarded: for=_x".to_vec();
    for _ in 0..40_000 {
        bytes.extend_from_slice(b",for=_x");
    }
    bytes.extend_from_slice(b",for=192.0.2.7\r\n\r\n");
    let pending =
        framing::Last::default().head(&mut bytes, framing::HostFilter::Off).unwrap().unwrap();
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
            let head = framing::Last::default()
                .head(&mut input, framing::HostFilter::Off)
                .unwrap()
                .unwrap()
                .head;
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

#[test]
fn input_root_is_one_fixed_allowance_for_every_listener() {
    let root = input().unwrap();
    assert_eq!(root.limit(), 536_870_912);
    let owners = [Arc::clone(&root), Arc::clone(&root)];
    assert!(Arc::ptr_eq(&owners[0], &owners[1]));
    let first = owners[0].charge(256 << 20).unwrap();
    let second = owners[1].charge(256 << 20).unwrap();
    assert_eq!(root.remaining(), 0);
    assert_eq!(
        owners[0].charge(1).map_err(StoreError::from).unwrap_err().kind(),
        shukuzo_store::ErrorKind::Exhausted
    );
    drop(first);
    assert_eq!(owners[1].remaining(), 256 << 20);
    drop(second);
    assert_eq!(root.remaining(), 536_870_912);
}

#[test]
fn input_root_admission_allocates_no_waiter_when_capacity_is_available() {
    let root = input().unwrap();
    let mut waiting = std::pin::pin!(root.charge_wait(8));
    let mut context = Context::from_waker(Waker::noop());
    let before = shukuzo_test_utils::allocations::thread().unwrap();
    let Poll::Ready(Ok(charge)) = waiting.as_mut().poll(&mut context) else {
        panic!("available input capacity must be granted in one poll");
    };
    drop(charge);
    let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
    assert_eq!(allocated.allocations, 0, "{allocated:?}");
    assert_eq!(root.remaining(), 536_870_912);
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
    for (module, entries) in [(sdk_module(), Vec::new()), (RpcModule::new(()), native_entries())] {
        let (server, methods) = start(
            &Weak::new(),
            bind(&config, &runtime).unwrap(),
            None,
            &runtime,
            module,
            entries,
            None,
            Arc::new(Semaphore::new(4)),
            2,
            crate::sockets::FIRST_REQUEST,
            SeedableRandomState::fixed(),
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
                    let http = tokio::time::timeout(Duration::from_secs(3), http(
                        address, http::Method::POST, "/", &address.to_string(), Bytes::from(request.clone()),
                    )).await.unwrap();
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
                    let received = tokio::time::timeout(Duration::from_secs(3), receiver.receive()).await.unwrap().unwrap();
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
        tokio::time::timeout(Duration::from_secs(3), stopped.stopped()).await.unwrap();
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
#[should_panic(expected = "the server closed before the WebSocket upgrade response")]
async fn upgrade_wait_fails_when_the_peer_closes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut socket = wait::completed(
        "the RPC socket connects",
        TcpStream::connect(listener.local_addr().unwrap()),
    )
    .await
    .unwrap();
    let (peer, _) = wait::completed("the RPC peer is accepted", listener.accept()).await.unwrap();
    drop(peer);
    let _ = upgraded(&mut socket, &mut Vec::new()).await;
}

/// A socket holds one of `--rpc-max-connections` from accept: with two incomplete connections,
/// a third is closed at once, unread. One that sends nothing, or a head whose body it withholds,
/// closes at the first-request deadline and
/// returns its admission place while the listener remains open.
#[tokio::test]
async fn sockets_hold_the_connection_limit_from_accept() {
    let serve = async |first_request, queued: &[&[u8]]| {
        let config = RpcConfiguration {
            addr: None,
            max_connections: 2,
            cors: None,
            methods: sc_rpc_server::RpcMethods::Safe,
            max_request_size: 1,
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
        let mut module = RpcModule::new(());
        let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
        let bound = bind(&config, &tokio::runtime::Handle::current()).unwrap();
        let address = bound.endpoints[0].address;
        let mut sockets = Vec::new();
        // reason: input is queued before accept starts its deadline, so client scheduling
        // cannot turn the partial request into a write to an already expired socket.
        for input in queued {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket.write_all(input).await.unwrap();
            sockets.push(socket);
        }
        // reason: the listener accepts while its methods are held.
        let served = start(
            &Weak::new(),
            bound,
            None,
            &tokio::runtime::Handle::current(),
            module,
            Vec::new(),
            None,
            Arc::new(Semaphore::new(4)),
            2,
            first_request,
            SeedableRandomState::fixed(),
        )
        .unwrap();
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
    let deadline = Duration::from_secs(3600);
    let (server, address, incomplete) = serve(deadline, &[b"POST", b"POST / HTTP/1.1\r\n"]).await;
    let mut beyond = TcpStream::connect(address).await.unwrap();
    // reason: a refused socket is closed unread; writing first proves nothing reads it.
    let _written = beyond.write_all(b"POST").await;
    let refused = closed(beyond).await;
    assert!(
        refused.as_ref().is_ok_and(Vec::is_empty) || refused.is_err(),
        "the socket beyond the limit was answered: {refused:?}"
    );
    drop(incomplete);
    drop(server);

    let (server, address, mut queued) = serve(
        deadline,
        &[
            b"",
            b"POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
              expect: 100-continue\r\ncontent-length: 1\r\n\r\n",
            b"",
        ],
    )
    .await;
    // The refusal proves the acceptor has started both incomplete sockets' deadlines.
    assert_eq!(closed(queued.pop().unwrap()).await.unwrap(), b"");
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
        assert_eq!(closed(socket).await.unwrap(), b"");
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
        addr: None,
        max_connections: 4,
        cors: Some(vec!["http://allowed.test".into()]),
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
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
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let (server, _methods) = start(
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
    let config = RpcConfiguration {
        addr: None,
        max_connections: 4,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
        max_response_size: 1,
        id_provider: None,
        max_subs_per_conn: 1,
        port: 0,
        message_buffer_capacity: 4,
        batch_config: RpcBatchRequestConfig::Disabled,
        rate_limit: None,
        rate_limit_whitelisted_ips: Vec::new(),
        rate_limit_trust_proxy_headers: false,
    };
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
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
        addr: None,
        max_connections: 4,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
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
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    let registry = Registry::new();
    let (server, _methods) = start(
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        Some(&registry),
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
        .flat_map(|family| family.get_metric())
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
        addr: None,
        max_connections: 4,
        cors: Some(vec!["http://allowed.test".into()]),
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
        max_response_size: 1,
        id_provider: None,
        max_subs_per_conn: 1,
        port: occupied_address.port(),
        message_buffer_capacity: 2,
        batch_config: RpcBatchRequestConfig::Disabled,
        rate_limit: None,
        rate_limit_whitelisted_ips: Vec::new(),
        rate_limit_trust_proxy_headers: false,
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
        let (_published, consensus) = watch::channel(Arc::new(crate::service::ConsensusMode::Aura));
        crate::rpc::discovery(&mut module, core::iter::empty(), consensus).unwrap();
        module
    };
    // reason: the default endpoints refuse an occupied port as every listener does.
    let Err(refused) = bind(&config, &tokio::runtime::Handle::current()) else {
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
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        Some(&registry),
        &tokio::runtime::Handle::current(),
        module(),
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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

    let endpoint = RpcEndpoint {
        listen_addr: occupied_address,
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
    };
    config.addr = Some(vec![endpoint.clone()]);
    let Err(occupied) = bind(&config, &tokio::runtime::Handle::current()) else {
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
    let Err(occupied) = bind(&config, &tokio::runtime::Handle::current()) else {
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
    assert!(bind(&config, &tokio::runtime::Handle::current()).is_err());
    let mut available = endpoint;
    available.listen_addr.set_port(0);
    // reason: every endpoint serves with the configuration's own limits.
    config.cors = None;
    config.rate_limit = NonZeroU32::new(1);
    config.rate_limit_trust_proxy_headers = true;
    config.rate_limit_whitelisted_ips = vec!["192.0.2.0/24".parse().unwrap()];
    config.addr = Some(vec![optional, available]);
    let (server, _methods) = start(
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module(),
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
        addr: None,
        max_connections: 1,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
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
    // reason: Handle::block_on binds the socket but does not run this runtime's queued tasks.
    let owned = start(
        &Weak::new(),
        bind(&config, runtime.handle()).unwrap(),
        None,
        runtime.handle(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
    const SLOTS: usize = 3;
    let config = RpcConfiguration {
        addr: None,
        max_connections: 4,
        cors: None,
        methods: sc_rpc_server::RpcMethods::Safe,
        max_request_size: 1,
        max_response_size: 1,
        id_provider: None,
        max_subs_per_conn: 1,
        port: 0,
        message_buffer_capacity: SLOTS as u32,
        batch_config: RpcBatchRequestConfig::Unlimited,
        rate_limit: None,
        rate_limit_whitelisted_ips: Vec::new(),
        rate_limit_trust_proxy_headers: false,
    };
    let (started, mut ready) = mpsc::channel(SLOTS);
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
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
    let mut first = Vec::with_capacity(SLOTS);
    for _ in 0..SLOTS {
        let other = Arc::clone(&client);
        first.push(tokio::spawn(async move {
            other.request::<Value, _>("held", jsonrpsee::rpc_params![]).await
        }));
    }
    for _ in 0..SLOTS {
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
    release.add_permits(SLOTS);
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
    let config = RpcConfiguration {
        addr: None,
        max_connections: 4,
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
    };
    let (started, mut ready) = mpsc::channel(1);
    let (release, held) = std::sync::mpsc::sync_channel(1);
    let held = Arc::new(parking_lot::Mutex::new(held));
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
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::clone(&pool),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
    let mut waiting = Box::pin(http(
        address,
        http::Method::POST,
        "/",
        &host,
        Bytes::from_static(br#"{"jsonrpc":"2.0","id":2,"method":"fast"}"#),
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    assert_eq!(pool.available_permits(), 0);
    release.send(()).unwrap();
    let accepted = waiting.await;
    let finished = wait::completed(
        "the disconnected RPC call returns its permit",
        Arc::clone(&pool).acquire_owned(),
    )
    .await
    .unwrap();
    drop(finished);
    assert_eq!(serde_json::from_slice::<Value>(accepted.body()).unwrap()["result"], "ran");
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
    const PARALLELISM: usize = 2;
    const CHEAP: usize = 20;
    let config = RpcConfiguration {
        addr: None,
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
    };
    let (started, mut ready) = mpsc::channel(PARALLELISM);
    let (release, held) = std::sync::mpsc::sync_channel(PARALLELISM);
    let held = Arc::new(parking_lot::Mutex::new(held));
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
    let point = Entry::Point(Arc::new(move |_, out: &mut Vec<u8>| {
        let _ = read.fetch_add(1, Ordering::Relaxed);
        out.extend_from_slice(br#""point""#);
        Ok(())
    }));
    let pool = Arc::new(Semaphore::new(PARALLELISM));
    let registry = Registry::new();
    let (server, _methods) = start(
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        Some(&registry),
        &tokio::runtime::Handle::current(),
        module,
        vec![("point", point)],
        None,
        Arc::clone(&pool),
        PARALLELISM,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"held"}"#;
    let mut executions = Vec::new();
    for _ in 0..PARALLELISM {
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
    for _ in 0..CHEAP {
        let answer = serde_json::from_slice::<Value>(
            ask(br#"{"jsonrpc":"2.0","id":2,"method":"point"}"#).await.body(),
        )
        .unwrap();
        assert_eq!(answer["result"], "point", "{answer}");
        answered += 1;
    }
    assert_eq!(answered, CHEAP);
    assert_eq!(points.load(Ordering::Relaxed), CHEAP);
    let mut batch = Box::pin(ask(br#"[{"jsonrpc":"2.0","id":3,"method":"point"}]"#));
    let mut waiting = Box::pin(ask(br#"{"jsonrpc":"2.0","id":4,"method":"other"}"#));
    tokio::time::timeout(
        Duration::from_secs(3),
        core::future::poll_fn(|context| {
            assert!(Future::poll(batch.as_mut(), context).is_pending());
            assert!(Future::poll(waiting.as_mut(), context).is_pending());
            let started = registry
                .gather()
                .iter()
                .filter(|family| family.get_name() == "substrate_rpc_calls_started")
                .flat_map(|family| family.get_metric())
                .map(|metric| metric.get_counter().get_value())
                .sum::<f64>();
            if started == (PARALLELISM + CHEAP + 2) as f64 {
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
    assert_eq!(points.load(Ordering::Relaxed), CHEAP, "a batch's point read waits for capacity");
    for _ in 0..PARALLELISM {
        release.send(()).unwrap();
    }
    let (batch, answer) =
        tokio::time::timeout(Duration::from_secs(3), futures::future::join(batch, waiting))
            .await
            .unwrap();
    let batch: Value = serde_json::from_slice(batch.body()).unwrap();
    assert_eq!(batch[0]["result"], "point", "{batch}");
    let answer: Value = serde_json::from_slice(answer.body()).unwrap();
    assert_eq!(answer["result"], "ran", "{answer}");
    assert_eq!(ran.load(Ordering::Relaxed), 1);
    assert_eq!(points.load(Ordering::Relaxed), CHEAP + 1);
    let every = wait::completed(
        "every execution returns its RPC permit",
        Arc::clone(&pool).acquire_many_owned(PARALLELISM as u32),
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_waiting_at_the_request_bound_pauses_reading() {
    const CALLS: usize = 4;
    let config = RpcConfiguration {
        addr: None,
        max_connections: 4,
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
    };
    let entered = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let mut module = RpcModule::new(());
    {
        let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
        let _ = module
            .register_async_method("state_call", move |_, _, _| {
                let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                async move {
                    let _ = entered.fetch_add(1, Ordering::SeqCst);
                    release.acquire().await.unwrap().forget();
                    "done"
                }
            })
            .unwrap();
    }
    let (server, _methods) = start(
        &Weak::new(),
        bind(&config, &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(&mut socket, format!("GET / HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").as_bytes()).await;
    let mut received = Vec::new();
    let head = upgraded(&mut socket, &mut received).await;
    assert!(received.starts_with(b"HTTP/1.1 101 "));
    let _ = received.drain(..head);
    for id in 1..=CALLS {
        let message = format!(
            r#"{{"jsonrpc":"2.0","id":{id},"method":"state_call"}}{}"#,
            " ".repeat(400_000)
        );
        let mut frame = vec![0x81, 0x80 | 127];
        frame.extend_from_slice(&(message.len() as u64).to_be_bytes());
        frame.extend_from_slice(&[0; 4]);
        frame.extend_from_slice(message.as_bytes());
        written(&mut socket, &frame).await;
    }
    // reason: three 400 KB messages hold the 1 MiB bound, so the fourth stays unread.
    wait::completed("the held calls have entered", async {
        while entered.load(Ordering::SeqCst) < CALLS - 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(entered.load(Ordering::SeqCst), CALLS - 1);
    release.add_permits(CALLS);
    let mut answers = 0;
    wait::completed("every call is answered", async {
        while answers < CALLS {
            while received.len() >= 2 {
                let length = usize::from(received[1] & 0x7F);
                if received.len() < 2 + length {
                    break;
                }
                let frame = received.drain(..2 + length).collect::<Vec<_>>();
                match frame[0] & 0x0F {
                    0x1 => {
                        let answer: Value = serde_json::from_slice(&frame[2..]).unwrap();
                        assert_eq!(answer["result"], "done", "{answer}");
                        answers += 1;
                    }
                    0x9 => {}
                    other => panic!("frame {other:x} instead of an answer"),
                }
            }
            if answers == CALLS {
                break;
            }
            let mut chunk = [0_u8; 1024];
            let read = socket.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "closed with calls unanswered");
            received.extend_from_slice(&chunk[..read]);
        }
    })
    .await;
    assert_eq!(entered.load(Ordering::SeqCst), CALLS);
    drop(server);
}

pub(crate) fn configuration() -> RpcConfiguration {
    RpcConfiguration {
        addr: None,
        max_connections: 4,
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

/// One masked text frame of `payload`.
fn text(payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![0x81];
    match payload.len() {
        length @ 0..126 => frame.push(0x80 | u8::try_from(length).unwrap()),
        length => {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&u16::try_from(length).unwrap().to_be_bytes());
        }
    }
    frame.extend_from_slice(&[0; 4]);
    frame.extend_from_slice(payload);
    frame
}

const UPGRADE: &str = "GET / HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

/// The answers a blocking client reads: whole HTTP responses, or the text frames after its
/// handshake.
struct Client {
    stream: std::net::TcpStream,
    received: Vec<u8>,
    upgraded: bool,
}

impl Client {
    fn open(address: SocketAddr, upgrade: bool) -> Self {
        let mut client = Self {
            stream: std::net::TcpStream::connect_timeout(
                &address,
                shukuzo_test_utils::process::PROGRESS,
            )
            .unwrap(),
            received: Vec::new(),
            upgraded: false,
        };
        client.stream.set_nodelay(true).unwrap();
        if upgrade {
            wait::Deadline::new(shukuzo_test_utils::process::PROGRESS)
                .write(
                    "the WebSocket upgrade request is written",
                    &mut client.stream,
                    UPGRADE.replace("{host}", &address.to_string()).as_bytes(),
                )
                .unwrap();
            client.answers(1);
            client.upgraded = true;
        }
        client
    }

    /// Reads until `count` answers have arrived, and drops them with the server's pings.
    fn answers(&mut self, count: usize) {
        let deadline = wait::Deadline::new(shukuzo_test_utils::process::PROGRESS);
        let mut chunk = [0_u8; 4096];
        loop {
            let mut at = 0;
            let mut whole = 0;
            while whole < count
                && let Some((length, answer)) = self.answer(&self.received[at..])
            {
                at += length;
                whole += usize::from(answer);
            }
            if whole == count {
                let _ = self.received.drain(..at);
                return;
            }
            let read = deadline
                .read("the requested RPC answers arrive", &mut self.stream, &mut chunk, || {
                    format!("{whole} of {count} answers; {} bytes buffered", self.received.len())
                })
                .unwrap();
            assert_ne!(read, 0, "the server closed");
            self.received.extend_from_slice(&chunk[..read]);
        }
    }

    /// The length of the response or frame at the start of `bytes` once it has arrived, and
    /// whether it is an answer rather than a ping.
    fn answer(&self, bytes: &[u8]) -> Option<(usize, bool)> {
        if self.upgraded {
            let length = usize::from(*bytes.get(1)? & 0x7F);
            assert!(length < 126, "a short answer frame");
            if bytes.len() >= 2 + length {
                Some((2 + length, bytes[0] & 0x0F != 0x9))
            } else {
                None
            }
        } else {
            let head = bytes.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
            let text = core::str::from_utf8(&bytes[..head]).unwrap().to_ascii_lowercase();
            let length = match text.split_once("content-length: ") {
                Some((_, rest)) => rest[..rest.find('\r').unwrap()].parse::<usize>().unwrap(),
                None => 0,
            };
            if bytes.len() >= head + length { Some((head + length, true)) } else { None }
        }
    }

    fn ask(&mut self, request: &[u8], answers: usize) {
        wait::Deadline::new(shukuzo_test_utils::process::PROGRESS)
            .write("the RPC client writes its request", &mut self.stream, request)
            .unwrap();
        self.answers(answers);
    }
}

/// A `Sync` call is read, answered and written on its connection's serving thread alone:
/// over HTTP and over WebSocket, every call of one connection runs on one thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_calls_touch_no_other_thread() {
    const CALLS: usize = 64;
    let threads = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let answered = Arc::clone(&threads);
    let mut module = RpcModule::new(());
    let _ = module
        .register_method("counted", move |_, _, _| {
            answered.lock().push(std::thread::current().id());
            "ok"
        })
        .unwrap();
    let (server, _methods) = start(
        &Weak::new(),
        bind(&configuration(), &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let call = br#"{"jsonrpc":"2.0","id":1,"method":"counted"}"#;
    for upgrade in [false, true] {
        let request = if upgrade {
            text(call)
        } else {
            let mut request = format!(
                "POST / HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                call.len()
            )
            .into_bytes();
            request.extend_from_slice(call);
            request
        };
        let mut client = Client::open(address, upgrade);
        for _ in 0..CALLS {
            client.ask(&request, 1);
        }
        let threads = core::mem::take(&mut *threads.lock());
        assert_eq!(threads.len(), CALLS);
        assert!(
            threads.iter().all(|thread| *thread == threads[0]),
            "one serving thread answers the connection; upgrade={upgrade}"
        );
    }
    drop(server);
}

/// Slow calls occupy the connection's slots together; excess calls wait for a slot and are all
/// answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ws_slow_calls_of_one_write_run_in_parallel() {
    const CALLS: usize = 16;
    const PARALLELISM: usize = 4;
    const TOGETHER: usize = 4;
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let (started, mut ready) = mpsc::channel(CALLS);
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
        &Weak::new(),
        bind(&configuration(), &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        crate::rpc::answer::memo(module, &["state_call"]),
        Vec::new(),
        None,
        Arc::new(Semaphore::new(PARALLELISM)),
        PARALLELISM,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
    )
    .unwrap();
    let address = server.listen_addrs()[0];
    let mut socket =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    written(&mut socket, UPGRADE.replace("{host}", &address.to_string()).as_bytes()).await;
    let mut received = Vec::new();
    let head = upgraded(&mut socket, &mut received).await;
    assert!(received.starts_with(b"HTTP/1.1 101 "));
    let _ = received.drain(..head);
    let requests = (0..CALLS)
        .flat_map(|id| {
            text(format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"state_call","params":["Core_version","0x"]}}"#).as_bytes())
        })
        .collect::<Vec<_>>();
    written(&mut socket, &requests).await;
    for _ in 0..TOGETHER {
        wait::completed("a parallel RPC call has entered", ready.recv()).await.unwrap();
    }
    assert_eq!(running.load(Ordering::SeqCst), TOGETHER);
    release.add_permits(TOGETHER);
    let mut ids = Vec::new();
    let mut completed = 0;
    let answered = AtomicUsize::new(0);
    wait::value(
        "every parallel RPC request has its answer",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} of {CALLS} answers received", answered.load(Ordering::Relaxed)),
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
                if ids.len() == CALLS {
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
    assert_eq!(ids, (0..CALLS as u64).collect::<Vec<_>>(), "every answer pairs by id");
    assert_eq!(completed, CALLS);
    assert_eq!(most.load(Ordering::SeqCst), TOGETHER);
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
        &Weak::new(),
        bind(&configuration(), &tokio::runtime::Handle::current()).unwrap(),
        None,
        &tokio::runtime::Handle::current(),
        module,
        Vec::new(),
        None,
        Arc::new(Semaphore::new(4)),
        2,
        crate::sockets::FIRST_REQUEST,
        SeedableRandomState::fixed(),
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
    const PING: [u8; 2] = [0x89, 0];
    // reason: a client's frames are masked; a zero key leaves the empty payload as it is.
    const PONG: [u8; 6] = [0x8A, 0x80, 0, 0, 0, 0];
    const TEXT: [u8; 6] = [0x81, 0x80, 0, 0, 0, 0];
    const CLOSE: [u8; 4] = [0x88, 2, 0x03, 0xE8];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let methods = Arc::new(Methods::from(RpcModule::new(())));
    let shared = Arc::new(Shared {
        pool: Arc::new(Semaphore::new(4)),
        input: input().unwrap(),
        answers: answers().unwrap(),
        answer_slots: Arc::new(Semaphore::new(8)),
        memoized: Arc::default(),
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
        sockets: crate::sockets::Sockets::new(
            4,
            4,
            crate::sockets::FIRST_REQUEST,
            SeedableRandomState::fixed(),
        ),
        idle: Default::default(),
        rate_limit: None,
        trust_proxy_headers: false,
        whitelist: Vec::new(),
    });
    let (_stop, stopping) = watch::channel(false);
    for answer in [None, Some(TEXT), Some(PONG)] {
        let mut client = TcpStream::connect(address).await.unwrap();
        let opened = tokio::time::Instant::now();
        let (stream, peer) = listener.accept().await.unwrap();
        // This test starts below HTTP's upgrade, which normally supplies the input
        // completion credit from which the session transfers its control storage.
        let mut read = input::Buffer::default();
        read.admit(
            &shared.input,
            input::completion(endpoint.input_limit()),
            &core::cell::Cell::new(false),
        )
        .await
        .unwrap();
        let connection = Connection {
            stream,
            read,
            out: Output::default(),
            endpoint: Arc::clone(&endpoint),
            shared: Arc::clone(&shared),
            methods: Arc::clone(&methods),
            peer,
            stop: stopping.clone(),
            last: framing::Last::default(),
            parking: idle::Parking::default(),
            socket: endpoint.sockets.admit(&peer.ip()).unwrap(),
            _open: Open(Arc::new(AtomicUsize::new(1))),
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
                    let close = INACTIVE + (u32::try_from(MISSED).unwrap() - 1) * KEEPALIVE;
                    let mut received = Vec::new();
                    // reason: a session that is never closed fails here, not hangs.
                    let _ =
                        tokio::time::timeout(close + KEEPALIVE, client.read_to_end(&mut received))
                            .await
                            .unwrap()
                            .unwrap();
                    // reason: the pings at the handshake and at each period before the last miss,
                    // then the close at that miss, as jsonrpsee's inactivity check closes.
                    let pings = PING
                        .repeat(usize::try_from(close.as_secs() / KEEPALIVE.as_secs()).unwrap());
                    assert_eq!(received, [&pings[..], &CLOSE[..]].concat());
                    assert_eq!(opened.elapsed(), close);
                    served.await.unwrap();
                    return;
                };
                let lively = async {
                    // reason: a frame within each `INACTIVE` keeps the session, through many
                    // periods past the silent client's close.
                    for _ in 0..8 {
                        client.write_all(&frame).await.unwrap();
                        tokio::time::sleep(INACTIVE - KEEPALIVE / 2).await;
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

/// A WebSocket session's task future, which an idle WebSocket connection holds, stays small.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_session_future_stays_small() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    let (stream, peer) =
        wait::completed("the RPC peer is accepted", listener.accept()).await.unwrap();
    let mut module = RpcModule::new(());
    let _ = module.register_method("trivial", |_, _, _| "ok").unwrap();
    let methods = Arc::new(Methods::from(module));
    let shared = Arc::new(Shared {
        pool: Arc::new(Semaphore::new(4)),
        input: input().unwrap(),
        answers: answers().unwrap(),
        answer_slots: Arc::new(Semaphore::new(8)),
        memoized: Arc::default(),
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
        sockets: crate::sockets::Sockets::new(
            4,
            4,
            crate::sockets::FIRST_REQUEST,
            SeedableRandomState::fixed(),
        ),
        idle: Default::default(),
        rate_limit: None,
        trust_proxy_headers: false,
        whitelist: Vec::new(),
    });
    let (_stop, stopping) = watch::channel(false);
    let connection = |stream: std::net::TcpStream| Connection {
        stream: TcpStream::from_std(stream).unwrap(),
        read: input::Buffer::default(),
        out: Output::default(),
        endpoint: Arc::clone(&endpoint),
        shared: Arc::clone(&shared),
        methods: Arc::clone(&methods),
        peer,
        stop: stopping.clone(),
        last: framing::Last::default(),
        parking: idle::Parking::default(),
        socket: endpoint.sockets.admit(&peer.ip()).unwrap(),
        _open: Open(Arc::new(AtomicUsize::new(1))),
    };
    let http = connection(stream.into_std().unwrap()).serve();
    drop(http);
    let other =
        wait::completed("the RPC socket connects", TcpStream::connect(address)).await.unwrap();
    let connection = connection(
        wait::completed("the RPC peer is accepted", listener.accept())
            .await
            .unwrap()
            .0
            .into_std()
            .unwrap(),
    );
    let calls = connection.calls(jsonrpsee::core::server::ConnectionId(0), None);
    drop(calls);
    let session = websocket::serve(connection, jsonrpsee::core::server::ConnectionId(0), None);
    let session_bytes = size_of_val(&session);
    drop(session);
    // reason: measured 1,936 plus 10 %; an idle WebSocket holds its session's future
    // and nothing of the HTTP connection's.
    assert!(session_bytes <= 2_130, "a WebSocket session's future holds {session_bytes} bytes");
    drop((client, other));
}
