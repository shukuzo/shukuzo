pub(crate) mod input;
mod places;
use core::net::SocketAddr;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use jsonrpsee::RpcModule;
use jsonrpsee::core::server::Methods;
use rustix::net::sockopt;
use sc_service::config::RpcBatchRequestConfig;
use serde_json::{Value, json};
use shukuzo_core::memory::Budget;
use shukuzo_test_utils::wait;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;

use crate::rpc::server::connection::{self, Chunk, Connection, Open, Output};
use crate::rpc::server::input::Buffer;
use crate::rpc::server::{Cors, Endpoint, Shared, Thread, framing};
use crate::sockets::{self, Sockets};

const ADMISSION_MAXIMUM: usize = 64 << 10;

pub(crate) struct Owner {
    open: Arc<AtomicUsize>,
    stop: watch::Sender<bool>,
}

impl Owner {
    pub(crate) fn stop(&self) {
        let _ = self.stop.send_replace(true);
    }
}

#[global_allocator]
static ALLOCATOR: shukuzo_test_utils::allocations::Counting<std::alloc::System> =
    shukuzo_test_utils::allocations::Counting(std::alloc::System);

fn endpoint(port: u16) -> Arc<Endpoint> {
    Arc::new(Endpoint {
        port,
        hosts: false,
        cors: Cors::Any,
        deny_unsafe: sc_rpc_api::DenyUnsafe::No,
        max_body: crate::rpc::server::MEGABYTE as usize,
        max_response: crate::rpc::server::MEGABYTE as usize,
        batch: RpcBatchRequestConfig::Unlimited,
        max_subscriptions: 1,
        message_buffer: 1,
        rate_limit: None,
        trust_proxy_headers: false,
        whitelist: Vec::new(),
    })
}

#[tokio::test]
async fn lost_worker_fails_the_acceptor() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let _client = TcpStream::connect(address).await.unwrap();
    let methods = Arc::new(Methods::default());
    let (_stop, stopping) = watch::channel(false);
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    drop(receiver);
    let error = crate::rpc::server::accept(
        listener.into_std().unwrap(),
        endpoint(address.port()),
        shared_with(Arc::new(Sockets::new(1, Duration::from_secs(1)))),
        Arc::downgrade(&methods),
        Arc::from([Thread { sender, open: Arc::default() }]),
        stopping,
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "JSON-RPC worker stopped");
}

pub(crate) fn shared_with(sockets: Arc<Sockets>) -> Arc<Shared> {
    let root = crate::rpc::server::tests::input().unwrap();
    let eth_filters = Arc::new(
        Budget::try_new(crate::rpc::eth::filters::FILTER_BUDGET_BYTES)
            .expect("positive filter cap"),
    );
    Arc::new(Shared {
        pool: Arc::new(crate::rpc::concurrency::Pool::new(4, None)),
        width: 4,
        budget: crate::rpc::server::tests::budgets(root),
        eth_filters,
        sockets,
        pool_exempt: Arc::default(),
        ids: Arc::new(sc_rpc_server::RandomStringIdProvider::new(crate::rpc::server::ID_LENGTH)),
        node: tokio::runtime::Handle::current(),
        connections: AtomicUsize::new(0),
        metrics: None,
        entries: Arc::new(Vec::new()),
    })
}

pub(crate) fn connection(
    stream: TcpStream,
    peer: SocketAddr,
    timeout: Duration,
) -> (Connection, Owner) {
    let endpoint = endpoint(stream.local_addr().unwrap().port());
    let shared = shared_with(Arc::new(Sockets::new(1, timeout)));
    let socket = shared.sockets.admit().unwrap();
    let (stop, stopping) = watch::channel(false);
    let open = Arc::new(AtomicUsize::new(1));
    (
        Connection {
            stream,
            read: Buffer::default(),
            output: Output::default(),
            endpoint,
            shared,
            methods: Arc::new(Methods::from(RpcModule::new(()))),
            peer,
            stop: stopping,
            parking: sockets::idle::Parking::default(),
            socket,
            open: Open(Arc::clone(&open)),
        },
        Owner { open, stop },
    )
}

fn request(id: u32) -> Vec<u8> {
    let body = format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"echo"}}"#);
    format!(
        "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
         content-length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn http(timeout: Duration) -> (Connection, TcpStream, Owner) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    client.write_all(&request(1)).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, owner) = connection(stream, peer, timeout);
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    connection.methods = Arc::new(Methods::from(module));
    (connection, client, owner)
}

pub(crate) async fn answer(client: &mut TcpStream, received: &mut Vec<u8>) -> Value {
    wait::completed("the HTTP response completes", async {
        loop {
            let mut headers = [httparse::EMPTY_HEADER; 16];
            let mut response = httparse::Response::new(&mut headers);
            if let httparse::Status::Complete(head) = response.parse(received).unwrap() {
                assert_eq!(response.code, Some(200));
                let length = response
                    .headers
                    .iter()
                    .find(|header| header.name.eq_ignore_ascii_case("content-length"))
                    .unwrap();
                let length = core::str::from_utf8(length.value).unwrap().parse::<usize>().unwrap();
                if received.len() >= head + length {
                    let answer = serde_json::from_slice(&received[head..head + length]).unwrap();
                    let _ = received.drain(..head + length);
                    return answer;
                }
            }
            let read = client.read_buf(received).await.unwrap();
            assert_ne!(read, 0, "the HTTP connection closed before its response");
        }
    })
    .await
}

/// Lets `period` pass on the paused clock while nothing waits on a socket, so no readiness
/// races the clock's jump to the next timer.
async fn idle(period: Duration) {
    tokio::time::pause();
    tokio::time::sleep(period).await;
    tokio::time::resume();
}

#[tokio::test]
async fn incomplete_http_requests_keep_the_input_deadline() {
    let (connection, mut client, owner) = http(Duration::from_millis(500)).await;
    let shared = Arc::clone(&connection.shared);
    let open = Arc::clone(&owner.open);
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(async move {
            let mut received = Vec::new();
            assert_eq!(
                answer(&mut client, &mut received).await,
                json!({"jsonrpc":"2.0", "id":1, "result":"ok"})
            );
            assert!(shared.sockets.admit().is_none());
            let next = request(2);
            client.write_all(&next[..next.len() - 1]).await.unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut received))
                .await
                .expect("a completed HTTP request removed the next request's deadline")
                .unwrap();
            assert_eq!(received, b"");
            tokio::time::timeout(Duration::from_secs(3), served).await.unwrap().unwrap();
            assert_eq!(open.load(Ordering::Relaxed), 0);
            assert!(shared.sockets.admit().is_some());
        })
        .await;
}

#[tokio::test]
async fn idle_http_connections_release_their_places_when_the_client_closes() {
    let (connection, mut client, owner) = http(sockets::FIRST_REQUEST).await;
    let shared = Arc::clone(&connection.shared);
    let open = Arc::clone(&owner.open);
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(async move {
            assert_eq!(
                answer(&mut client, &mut Vec::new()).await,
                json!({"jsonrpc":"2.0", "id":1, "result":"ok"})
            );
            idle(Duration::from_secs(60)).await;
            assert!(!served.is_finished());
            assert!(shared.sockets.admit().is_none());
            drop(client);
            wait::completed("the connection ends after its client closes", served).await.unwrap();
            assert_eq!(open.load(Ordering::Relaxed), 0);
            assert!(shared.sockets.admit().is_some());
        })
        .await;
}

#[tokio::test]
async fn http_keep_alive_answers_a_second_request_after_sixty_seconds() {
    let (connection, mut client, _owner) = http(sockets::FIRST_REQUEST).await;
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(async move {
            let mut received = Vec::new();
            assert_eq!(
                answer(&mut client, &mut received).await,
                json!({"jsonrpc":"2.0", "id":1, "result":"ok"})
            );
            idle(Duration::from_secs(60)).await;
            client.write_all(&request(2)).await.unwrap();
            assert_eq!(
                answer(&mut client, &mut received).await,
                json!({"jsonrpc":"2.0", "id":2, "result":"ok"})
            );
            drop(client);
            wait::completed("the connection ends after its client closes", served).await.unwrap();
        })
        .await;
}

#[tokio::test]
async fn http_admission_drains_earlier_output() {
    let root = Arc::new(
        Budget::try_new(9 * ADMISSION_MAXIMUM + 8 * crate::rpc::answer::SMALL_BYTES).unwrap(),
    );
    let held = root.charge(7 * ADMISSION_MAXIMUM).unwrap();
    let payload = "x".repeat(20 << 10);
    let expected = json!({"jsonrpc":"2.0", "id":1, "result":payload});
    let page =
        crate::rpc::server::Entry::Native(Arc::new(move |_, _, writer| writer.value(&payload)));
    let mut module = RpcModule::new(());
    let _ = module.register_method("system_name", |_, _, _| "sdk").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
    Arc::get_mut(&mut connection.endpoint).unwrap().max_response = ADMISSION_MAXIMUM;
    let shared = Arc::get_mut(&mut connection.shared).unwrap();
    shared.budget = crate::rpc::server::tests::budgets(Arc::clone(&root));
    connection.methods = Arc::new(Methods::from(module));
    shared.entries = Arc::new(vec![("page", page)]);
    let mut pipeline = Vec::new();
    for (id, method) in [(1, "page"), (2, "system_name"), (3, "page")] {
        let body = json!({"jsonrpc":"2.0", "id":id, "method":method}).to_string();
        pipeline.extend_from_slice(format!(
            "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len(),
        ).as_bytes());
    }
    client.write_all(&pipeline).await.unwrap();
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(async move {
            let mut received = Vec::new();
            assert_eq!(answer(&mut client, &mut received).await, expected);
            assert_eq!(
                answer(&mut client, &mut received).await,
                json!({"jsonrpc":"2.0", "id":2, "result":"sdk"})
            );
            let mut third = expected;
            third["id"] = 3.into();
            assert_eq!(answer(&mut client, &mut received).await, third);
            drop(client);
            wait::completed("the pipelined HTTP connection ends", served).await.unwrap();
            drop(held);
            assert_eq!(root.remaining(), root.limit());
        })
        .await;
}

#[tokio::test]
async fn pipelined_input_preserves_disconnect_cancellation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let (_stop, mut stopped) = watch::channel(false);
    let (owner, mut dropped) = tokio::sync::oneshot::channel::<()>();
    let call = async move {
        let _owner = owner;
        core::future::pending::<()>().await;
    };
    let root = crate::rpc::server::tests::budgets(crate::rpc::server::tests::input().unwrap());
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(connection::in_flight(
        &stream,
        &mut stopped,
        crate::rpc::server::MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        call,
        &mut queued,
        &mut output,
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    client.write_all(&request(2)).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), stream.peek(&mut [0])).await.unwrap().unwrap(),
        1
    );
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    drop(client);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), waiting)
            .await
            .expect("pipelined input detached the call from its connection"),
        connection::InFlight::PeerClosed
    );
    assert_eq!(dropped.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed));
    assert_eq!(queued, request(2));
}

#[tokio::test]
async fn pipelined_input_preserves_stop_cancellation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let (stop, mut stopped) = watch::channel(false);
    let (owner, mut dropped) = tokio::sync::oneshot::channel::<()>();
    let call = async move {
        let _owner = owner;
        core::future::pending::<()>().await;
    };
    let root = crate::rpc::server::tests::budgets(crate::rpc::server::tests::input().unwrap());
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(connection::in_flight(
        &stream,
        &mut stopped,
        crate::rpc::server::MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        call,
        &mut queued,
        &mut output,
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    client.write_all(&request(2)).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), stream.peek(&mut [0])).await.unwrap().unwrap(),
        1
    );
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let _ = stop.send_replace(true);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), waiting)
            .await
            .expect("pipelined input detached the call from server shutdown"),
        connection::InFlight::Aborted
    );
    assert_eq!(dropped.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed));
}

#[tokio::test]
async fn pipelined_input_keeps_the_completed_call_and_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let (_stop, mut stopped) = watch::channel(false);
    let (answer, ready) = tokio::sync::oneshot::channel();
    let call = async move { ready.await.unwrap() };
    let root = crate::rpc::server::tests::budgets(crate::rpc::server::tests::input().unwrap());
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(connection::in_flight(
        &stream,
        &mut stopped,
        crate::rpc::server::MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        call,
        &mut queued,
        &mut output,
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let expected = request(2);
    client.write_all(&expected).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), stream.peek(&mut [0])).await.unwrap().unwrap(),
        1
    );
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let result = json!({"jsonrpc":"2.0", "id":1, "result":"ok"});
    answer.send(result.clone()).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), waiting).await.unwrap(),
        connection::InFlight::Answered(result)
    );
    assert_eq!(queued, expected);
}

#[tokio::test]
async fn pipelined_input_overflow_cancels_before_allocating_past_its_limit() {
    for maximum in [1, crate::rpc::server::input::READ_BYTES + 7] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let (_stop, mut stopped) = watch::channel(false);
        let (owner, mut dropped) = tokio::sync::oneshot::channel::<()>();
        let call = async move {
            let _owner = owner;
            core::future::pending::<()>().await;
        };
        let input = vec![b'x'; maximum + 1];
        let root = crate::rpc::server::tests::budgets(crate::rpc::server::tests::input().unwrap());
        let mut queued = Buffer::default();
        let mut output = Output::default();
        let waiting = connection::in_flight(
            &stream,
            &mut stopped,
            maximum,
            &root,
            call,
            &mut queued,
            &mut output,
        );
        let sending = async { client.write_all(&input).await.unwrap() };
        let (_, ended) =
            tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(sending, waiting) })
                .await
                .expect("unlike the SDK's unbounded pipeline, excess input must cancel the call");
        assert_eq!(ended, connection::InFlight::Aborted);
        assert!(queued.bytes().capacity() <= maximum);
        assert!(queued.bytes().len() <= maximum);

        assert_eq!(dropped.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed));
    }
}

#[test]
fn default_input_completion_fits_the_shared_ceiling() {
    assert_eq!(crate::cli::RPC_MAX_CONNECTIONS, 10_000);
    assert_eq!(crate::cli::RPC_MAX_REQUEST_MEGABYTES, 15);
    let maximum = crate::cli::RPC_MAX_REQUEST_MEGABYTES as usize
        * crate::rpc::server::MEGABYTE as usize
        + framing::HEAD_BYTES;
    assert_eq!(maximum, 16_146_432);
    let root = crate::rpc::server::tests::input().unwrap();
    assert!(crate::rpc::server::input::completion(maximum) <= root.limit());
}

#[test]
fn pipelined_input_buffers_drop_with_their_connection() {
    shukuzo_test_utils::process::alone(|| {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let exercise = async || {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            let (stream, peer) = listener.accept().await.unwrap();
            let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
            let mut module = RpcModule::new(());
            let _ = module
                .register_async_method("echo", async |_, _, _| {
                    core::future::pending::<&'static str>().await
                })
                .unwrap();
            connection.methods = Arc::new(Methods::from(module));
            let input = vec![b'x'; connection.endpoint.input_limit()];
            let local = tokio::task::LocalSet::new();
            let served = local.spawn_local(connection.serve());
            local
                .run_until(async {
                    let sending = async {
                        client.write_all(&request(1)).await.unwrap();
                        client.write_all(&input).await.unwrap();
                        client.shutdown().await.unwrap();
                    };
                    let (_, ended) = tokio::time::timeout(Duration::from_secs(3), async {
                        tokio::join!(sending, served)
                    })
                    .await
                    .unwrap();
                    ended.unwrap();
                })
                .await;
        };
        runtime.block_on(exercise());
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        runtime.block_on(exercise());
        let allocations = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(allocations.allocations, allocations.frees, "{allocations:?}");
    });
}

#[tokio::test]
async fn pipelined_http_requests_answer_in_order() {
    for chunked in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let body = " \n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"echo\"}\t";
        let first = if chunked {
            format!(
                "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
                 transfer-encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                body.len()
            )
        } else {
            format!(
                "POST / HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\n\r\n{body}",
                body.len()
            )
        };
        client.write_all(first.as_bytes()).await.unwrap();
        client.write_all(&request(2)).await.unwrap();
        let (stream, peer) = listener.accept().await.unwrap();
        let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
        let mut module = RpcModule::new(());
        let _ = module
            .register_async_method("echo", async |_, _, _| {
                tokio::task::yield_now().await;
                "ok"
            })
            .unwrap();
        connection.methods = Arc::new(Methods::from(module));
        let local = tokio::task::LocalSet::new();
        let served = local.spawn_local(connection.serve());
        local
            .run_until(async move {
                let mut received = Vec::new();
                for id in [1, 2] {
                    assert_eq!(
                        answer(&mut client, &mut received).await,
                        json!({"jsonrpc":"2.0", "id":id, "result":"ok"})
                    );
                }
                drop(client);
                tokio::time::timeout(Duration::from_secs(3), served).await.unwrap().unwrap();
            })
            .await;
    }
}

#[tokio::test]
async fn pipelined_health_proxy_preserves_disconnect_cancellation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    client.write_all(b"GET /health HTTP/1.1\r\nhost: localhost\r\n\r\n").await.unwrap();
    client.write_all(&request(2)).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
    let shared = Arc::clone(&connection.shared);
    let started = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::clone(&started);
    let active = Arc::new(AtomicUsize::new(0));
    let running = Arc::clone(&active);
    let mut module = RpcModule::new(());
    let _ = module
        .register_async_method("system_health", move |_, _, _| {
            let entered = Arc::clone(&entered);
            let running = Arc::clone(&running);
            async move {
                let _ = running.fetch_add(1, Ordering::Relaxed);
                let _active = sp_core::defer::DeferGuard::new(move || {
                    let _ = running.fetch_sub(1, Ordering::Relaxed);
                });
                entered.notify_one();
                core::future::pending::<Value>().await
            }
        })
        .unwrap();
    connection.methods = Arc::new(Methods::from(module));
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(async move {
            tokio::time::timeout(Duration::from_secs(3), started.notified()).await.unwrap();
            assert_eq!(active.load(Ordering::Relaxed), 1);
            drop(client);
            tokio::time::timeout(Duration::from_secs(3), served).await.unwrap().unwrap();
            assert_eq!(active.load(Ordering::Relaxed), 0);
            assert!(shared.sockets.admit().is_some());
        })
        .await;
}

/// A loopback connection whose server send buffer and client receive buffer are set, which turns
/// off the kernel's autotuning: macOS grows a buffer it sizes itself once the writer meets
/// `WouldBlock`. Returns the client, the server's stream and peer, and the bytes both buffers hold
/// once connected, when macOS has raised them to a few segments.
pub(crate) async fn fixed_buffers() -> (TcpStream, TcpStream, SocketAddr, usize) {
    let listener = TcpSocket::new_v4().unwrap();
    listener.set_send_buffer_size(1024).unwrap();
    listener.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let listener = listener.listen(1).unwrap();
    let client = TcpSocket::new_v4().unwrap();
    client.set_recv_buffer_size(1024).unwrap();
    let client = client.connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let send = sockopt::socket_send_buffer_size(&stream).unwrap();
    let receive = sockopt::socket_recv_buffer_size(&client).unwrap();
    (client, stream, peer, send + receive)
}

#[tokio::test(start_paused = true)]
async fn stalled_http_output_releases_its_connection() {
    let (client, stream, peer, held) = fixed_buffers().await;
    let (mut connection, owner) = connection(stream, peer, sockets::FIRST_REQUEST);
    let shared = Arc::clone(&connection.shared);
    let open = Arc::clone(&owner.open);
    assert!(shared.sockets.admit().is_none());
    connection.socket.requested();
    connection.output.push(Chunk::Bytes(vec![0; 6 * held]));
    // What the buffers take may go out at the slowest pace allowed.
    let pace = u32::try_from(held / connection::MIN_DRAIN_BYTES_PER_SEC).unwrap();
    let bound = sockets::KEEPALIVE_TIMEOUT * 2 + Duration::from_secs(1) * pace;
    let written = tokio::time::timeout(bound, connection.flushed())
        .await
        .expect("a client withholding reads kept the HTTP flush alive");
    assert!(!written);
    assert!(
        futures::poll!(Box::pin(connection.flushed())).is_ready(),
        "a failed flush must not start another wait"
    );
    assert_eq!(open.load(Ordering::Relaxed), 1);
    drop(connection);
    assert_eq!(open.load(Ordering::Relaxed), 0);
    assert!(shared.sockets.admit().is_some());
    drop(client);
}

/// A client that reads its output slower than `KEEPALIVE_TIMEOUT` allows for the whole, but never
/// stops, receives all of it.
#[tokio::test(start_paused = true)]
async fn slow_http_output_is_written_whole() {
    let (mut client, stream, peer, held) = fixed_buffers().await;
    let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
    connection.output.push(Chunk::Bytes(vec![7; 5 * held]));
    connection.socket.requested();
    // reason: beside a blocking task the paused clock moves in `advance` alone. It would otherwise
    // jump to the flush's deadline while bytes are under way between the sockets.
    let (_running, ended) = tokio::sync::oneshot::channel::<()>();
    let _task = tokio::task::spawn_blocking(move || ended.blocking_recv());
    let started = tokio::time::Instant::now();
    let reading = async {
        let mut buffer = vec![0; held];
        for _ in 0..5 {
            tokio::time::advance(sockets::KEEPALIVE_TIMEOUT / 4).await;
            let _ = client.read_exact(&mut buffer).await.unwrap();
            assert!(buffer.iter().all(|byte| *byte == 7));
        }
    };
    let writing = async { assert!(connection.flushed().await) };
    let ((), ()) = tokio::join!(writing, reading);
    assert!(started.elapsed() > sockets::KEEPALIVE_TIMEOUT);
}

#[tokio::test]
async fn completed_http_output_keeps_every_response_byte() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
    let head = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n";
    let body = b"ok";
    let expected = [&head[..], &body[..]].concat();
    connection.output.bytes().extend_from_slice(head);
    connection.output.push(Chunk::Bytes(body.to_vec()));
    connection.socket.requested();
    assert!(tokio::time::timeout(Duration::from_secs(3), connection.flushed()).await.unwrap());
    assert!(connection.output.is_empty());
    drop(connection);
    let mut received = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, expected);
}

#[tokio::test]
async fn request_target_length_refuses_only_beyond_the_limit_with_http_414() {
    for length in [65_533, 65_534] {
        let target = format!("/{}", "x".repeat(length - 1));
        let mut buffer = format!("GET {target} HTTP/1.1\r\n\r\n").into_bytes();
        let pending = framing::head(&mut buffer, framing::HostFilter::On).unwrap().unwrap();
        assert_eq!(pending.head.method, Some(framing::Method::Get));
        assert_eq!(pending.head.path, framing::Path::Rpc);
        assert_eq!(buffer, b"");
    }
    let (mut connection, _client, _owner) = http(sockets::FIRST_REQUEST).await;
    for length in [65_535, 65_536] {
        let target = format!("/{}", "x".repeat(length - 1));
        let mut buffer = format!("GET {target} HTTP/1.1\r\n\r\n").into_bytes();
        let refusal = framing::head(&mut buffer, framing::HostFilter::On).unwrap_err();
        assert_eq!(refusal, framing::HeadRefusal::TargetTooLong);
        connection.refuse(refusal);
        assert_eq!(
            connection.output.bytes().as_slice(),
            b"HTTP/1.1 414 URI Too Long\r\nconnection: close\r\ncontent-length: 0\r\n\r\n",
        );
        connection.output.bytes().clear();
    }
}

/// Fills `connection.output` until `Sent` charges `budget` by more than `at_least`, returning the
/// bytes written to the kernel.
async fn fill_send_charge(
    connection: &mut Connection,
    budget: &Arc<Budget>,
    total: usize,
    at_least: usize,
) -> usize {
    let chunk = vec![0_u8; crate::listener::SOCKET_BUFFER_BYTES];
    let mut wrote = 0;
    for _ in 0..20 {
        while total - budget.remaining() <= at_least {
            connection.output.push(Chunk::Bytes(chunk.clone()));
            let pending = connection.output.pending();
            connection.output.write(&connection.stream).unwrap();
            let sent = pending - connection.output.pending();
            wrote += sent;
            if sent == 0 {
                break;
            }
        }
        if total - budget.remaining() > at_least {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    connection.output.abandon();
    assert!(
        total - budget.remaining() > at_least,
        "expected a send-buffer charge above {at_least}"
    );
    wrote
}

#[tokio::test]
async fn http_in_flight_and_admitted_settle_acknowledged_send_charges() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    sockopt::set_socket_send_buffer_size(&stream, 1 << 20).unwrap();
    let (mut connection, _owner) = connection(stream, peer, sockets::FIRST_REQUEST);
    let root = Arc::clone(&connection.shared.budget.root);
    let start_remaining = root.remaining();
    connection.output = Output::new(&root);

    // 1. An acknowledged send charge settles while a deferred call runs in `in_flight`.
    let wrote = fill_send_charge(&mut connection, &root, start_remaining, 0).await;
    let mut received = vec![0_u8; wrote];
    let _ = client.read_exact(&mut received).await.unwrap();
    let settle_in_flight = async {
        while root.remaining() < start_remaining {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        connection::in_flight(
            &connection.stream,
            &mut connection.stop,
            connection.endpoint.input_limit(),
            &connection.shared.budget,
            settle_in_flight,
            &mut connection.read,
            &mut connection.output,
        ),
    )
    .await
    .expect("in_flight must settle acknowledged send charges");
    assert!(matches!(outcome, connection::InFlight::Answered(())));
    assert_eq!(root.remaining(), start_remaining);

    // 2. `admitted` settles an acknowledged send charge instead of deadlocking on `budget.root`.
    let allowance = ADMISSION_MAXIMUM + 1;
    let wrote = fill_send_charge(&mut connection, &root, start_remaining, allowance).await;
    let large_free = root.remaining().saturating_sub(shukuzo_workers::budget::SMALL_RESERVE_BYTES);
    let _hold = root.charge(large_free).unwrap();
    let mut received = vec![0_u8; wrote];
    let _ = client.read_exact(&mut received).await.unwrap();
    let mut admitting = core::pin::pin!(connection.admitted(allowance));
    assert!(futures::poll!(admitting.as_mut()).is_pending());
    let admitted = tokio::time::timeout(Duration::from_secs(3), admitting)
        .await
        .expect("admitted must settle acknowledged send charges on root");
    assert!(admitted);
}
