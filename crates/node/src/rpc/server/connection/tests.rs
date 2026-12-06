mod input;
mod places;
use crate::rpc::server::connection::{Chunk, Connection, Open, Output, WRITE_BYTES};
use crate::rpc::server::input::Buffer;
use crate::rpc::server::{Cors, Endpoint, ID_LENGTH, MEGABYTE, Shared, framing};
use crate::sockets::{FIRST_REQUEST, KEEPALIVE_TIMEOUT, Sockets};
use core::net::SocketAddr;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use jsonrpsee::RpcModule;
use jsonrpsee::core::server::Methods;
use sc_service::config::RpcBatchRequestConfig;
use serde_json::{Value, json};
use shukuzo_core::memory::Budget;
use shukuzo_test_utils::wait;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Semaphore, watch};

#[global_allocator]
static ALLOCATOR: shukuzo_test_utils::allocations::Counting<std::alloc::System> =
    shukuzo_test_utils::allocations::Counting(std::alloc::System);

fn endpoint(port: u16, sockets: Sockets) -> Arc<Endpoint> {
    Arc::new(Endpoint {
        port,
        hosts: false,
        cors: Cors::Any,
        deny_unsafe: sc_rpc_api::DenyUnsafe::No,
        max_body: MEGABYTE as usize,
        max_response: MEGABYTE as usize,
        batch: RpcBatchRequestConfig::Unlimited,
        max_subscriptions: 1,
        message_buffer: 1,
        sockets,
        idle: Default::default(),
        rate_limit: None,
        trust_proxy_headers: false,
        whitelist: Vec::new(),
    })
}

fn shared() -> Arc<Shared> {
    Arc::new(Shared {
        pool: Arc::new(Semaphore::new(4)),
        input: crate::rpc::server::input().unwrap(),
        answers: crate::rpc::server::answers().unwrap(),
        answer_slots: Arc::new(Semaphore::new(8)),
        registrations: Arc::new(crate::rpc::answer::RegisteredMethods::default()),
        ids: Arc::new(sc_rpc_server::RandomStringIdProvider::new(ID_LENGTH)),
        node: tokio::runtime::Handle::current(),
        connections: AtomicUsize::new(0),
        metrics: None,
        entries: Arc::new(Vec::new()),
    })
}

fn connection(
    stream: TcpStream,
    peer: SocketAddr,
    timeout: Duration,
) -> (Connection, watch::Sender<bool>) {
    let endpoint = endpoint(
        stream.local_addr().unwrap().port(),
        Sockets::new(1, 1, timeout, shukuzo_store::SeedableRandomState::fixed()),
    );
    let socket = endpoint.sockets.admit(&peer.ip()).unwrap();
    let (stop, stopping) = watch::channel(false);
    (
        Connection {
            stream,
            read: Buffer::default(),
            out: Output::default(),
            endpoint,
            shared: shared(),
            methods: Arc::new(Methods::from(RpcModule::new(()))),
            peer,
            stop: stopping,
            last: framing::Last::default(),
            parking: crate::rpc::server::idle::Parking::default(),
            socket,
            _open: Open(Arc::new(AtomicUsize::new(1))),
        },
        stop,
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

async fn http(timeout: Duration) -> (Connection, TcpStream, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    client.write_all(&request(1)).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, stop) = connection(stream, peer, timeout);
    let mut module = RpcModule::new(());
    let _ = module.register_method("echo", |_, _, _| "ok").unwrap();
    connection.methods = Arc::new(Methods::from(module));
    (connection, client, stop)
}

async fn answer(client: &mut TcpStream, received: &mut Vec<u8>) -> Value {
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
async fn refused_worker_handoff_returns_the_open_count() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let endpoint = endpoint(
        address.port(),
        Sockets::new(1, 1, FIRST_REQUEST, shukuzo_store::SeedableRandomState::fixed()),
    );
    let methods = Arc::new(Methods::from(RpcModule::new(())));
    let (_stop, stopping) = watch::channel(false);
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    drop(receiver);
    let open = Arc::new(AtomicUsize::new(0));
    let worker = super::super::Thread { sender, open: Arc::clone(&open) };
    super::super::accept(
        listener.into_std().unwrap(),
        Arc::clone(&endpoint),
        Arc::downgrade(&methods),
        Arc::from([worker]),
        stopping,
    )
    .await
    .unwrap();
    assert_eq!(open.load(Ordering::Relaxed), 0);
    assert!(endpoint.sockets.admit(&address.ip()).is_some());
    drop(client);
}

#[tokio::test]
async fn incomplete_http_requests_keep_the_input_deadline() {
    let (connection, mut client, _stop) = http(Duration::from_millis(500)).await;
    let endpoint = Arc::clone(&connection.endpoint);
    let open = Arc::clone(&connection._open.0);
    let peer = connection.peer;
    let local = tokio::task::LocalSet::new();
    let served = local.spawn_local(connection.serve());
    local
        .run_until(async move {
            let mut received = Vec::new();
            assert_eq!(
                answer(&mut client, &mut received).await,
                json!({"jsonrpc":"2.0", "id":1, "result":"ok"})
            );
            assert!(endpoint.sockets.admit(&peer.ip()).is_none());
            let next = request(2);
            client.write_all(&next[..next.len() - 1]).await.unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut received))
                .await
                .expect("a completed HTTP request removed the next request's deadline")
                .unwrap();
            assert_eq!(received, b"");
            tokio::time::timeout(Duration::from_secs(3), served).await.unwrap().unwrap();
            assert_eq!(open.load(Ordering::Relaxed), 0);
            assert!(endpoint.sockets.admit(&peer.ip()).is_some());
        })
        .await;
}

#[tokio::test]
async fn idle_http_connections_release_their_places_when_the_client_closes() {
    let (connection, mut client, _stop) = http(FIRST_REQUEST).await;
    let endpoint = Arc::clone(&connection.endpoint);
    let open = Arc::clone(&connection._open.0);
    let peer = connection.peer;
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
            assert!(endpoint.sockets.admit(&peer.ip()).is_none());
            drop(client);
            wait::completed("the connection ends after its client closes", served).await.unwrap();
            assert_eq!(open.load(Ordering::Relaxed), 0);
            assert!(endpoint.sockets.admit(&peer.ip()).is_some());
        })
        .await;
}

#[tokio::test]
async fn http_keep_alive_answers_a_second_request_after_sixty_seconds() {
    let (connection, mut client, _stop) = http(FIRST_REQUEST).await;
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
    use crate::rpc::answer::{Blocking, Registrations, SMALL_BYTES};
    const MAXIMUM: usize = 64 << 10;
    let root = Arc::new(Budget::new(9 * MAXIMUM + 8 * SMALL_BYTES).unwrap());
    let held = root.charge(7 * MAXIMUM).unwrap();
    let payload = "x".repeat(20 << 10);
    let expected = json!({"jsonrpc":"2.0", "id":1, "result":payload});
    let mut module = RpcModule::try_from(Blocking {
        name: "page",
        producer: Arc::new(move |_, _, writer| writer.value(&payload)),
    })
    .unwrap();
    let _ = module.register_method("system_name", |_, _, _| "sdk").unwrap();
    let registrations = module.extensions_mut().remove::<Registrations>().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
    Arc::get_mut(&mut connection.endpoint).unwrap().max_response = MAXIMUM;
    let shared = Arc::get_mut(&mut connection.shared).unwrap();
    shared.answers = Arc::clone(&root);
    connection.methods = Arc::new(Methods::from(module));
    shared.registrations = Arc::new(registrations.by_name(&connection.methods));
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
            assert_eq!(root.remaining_shared(), root.limit());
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
    let root = crate::rpc::server::input().unwrap();
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(crate::rpc::server::connection::in_flight(
        &stream,
        &mut stopped,
        &mut queued,
        &mut output,
        MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        call,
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
        None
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
    let root = crate::rpc::server::input().unwrap();
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(crate::rpc::server::connection::in_flight(
        &stream,
        &mut stopped,
        &mut queued,
        &mut output,
        MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        call,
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
        None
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
    let root = crate::rpc::server::input().unwrap();
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(crate::rpc::server::connection::in_flight(
        &stream,
        &mut stopped,
        &mut queued,
        &mut output,
        MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        call,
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
    assert_eq!(tokio::time::timeout(Duration::from_secs(3), waiting).await.unwrap(), Some(result));
    assert_eq!(queued, expected);
}

#[tokio::test]
async fn pipelined_input_allocates_nothing_without_pipeline_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let (_stop, mut stopped) = watch::channel(false);
    let (answer, ready) = tokio::sync::oneshot::channel();
    let root = crate::rpc::server::input().unwrap();
    let mut queued = Buffer::default();
    let mut output = Output::default();
    let mut waiting = Box::pin(crate::rpc::server::connection::in_flight(
        &stream,
        &mut stopped,
        &mut queued,
        &mut output,
        MEGABYTE as usize + framing::HEAD_BYTES,
        &root,
        async move { ready.await.unwrap() },
    ));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    answer.send(7).unwrap();
    assert_eq!(tokio::time::timeout(Duration::from_secs(3), waiting).await.unwrap(), Some(7));
    assert_eq!(queued.bytes().capacity(), 0);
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
        let root = crate::rpc::server::input().unwrap();
        let mut queued = Buffer::default();
        let mut output = Output::default();
        let waiting = crate::rpc::server::connection::in_flight(
            &stream,
            &mut stopped,
            &mut queued,
            &mut output,
            maximum,
            &root,
            call,
        );
        let sending = async { client.write_all(&input).await.unwrap() };
        let (_, ended) =
            tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(sending, waiting) })
                .await
                .expect("unlike the SDK's unbounded pipeline, excess input must cancel the call");
        assert_eq!(ended, None);
        assert!(queued.bytes().capacity() <= maximum);
        assert!(queued.bytes().len() <= maximum);

        assert_eq!(dropped.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed));
    }
}

#[test]
fn default_input_completion_fits_the_shared_ceiling() {
    let cli = crate::cli::Cli::try_from_iter(["shukuzo", "--chain", "chain.json"]).unwrap();
    let crate::cli::Subcommand::Run(run) = cli.command else {
        panic!("service command");
    };
    let flags = &run.rpc_params;
    assert_eq!(flags.rpc_max_connections, 10_000);
    assert_eq!(flags.rpc_max_request_size, 15);
    let maximum = flags.rpc_max_request_size as usize * MEGABYTE as usize + framing::HEAD_BYTES;
    assert_eq!(maximum, 16_146_432);
    assert!(crate::rpc::server::input::completion(maximum) <= crate::rpc::server::INPUT_BYTES);
    assert_eq!(crate::rpc::server::INPUT_BYTES, 536_870_912);
}

#[test]
fn pipelined_input_peak_counts_freed_temporary_buffers() {
    let source = vec![b'x'; 32 * 1024];
    let observed = shukuzo_test_utils::allocations::peak(8192);
    {
        let _small = core::hint::black_box(vec![b'x'; 4096]);
        assert_eq!(observed.live(), 0);
        assert_eq!(observed.bytes(), 0);
    }
    {
        let _copy = core::hint::black_box(source.clone());
    }
    assert_eq!(observed.live(), 0);
    assert_eq!(observed.bytes(), source.len());
    let mut growing = vec![b'x'; 8192];
    growing.reserve_exact(24 * 1024);
    assert_eq!(growing.capacity(), source.len());
    assert_eq!(observed.live(), source.len() as isize);
    assert_eq!(observed.bytes(), source.len());
    drop(growing);
    assert_eq!(observed.live(), 0);
    assert_eq!(observed.bytes(), source.len());
}

#[test]
fn pipelined_input_buffers_drop_with_their_connection() {
    shukuzo_test_utils::process::alone(|| {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let exercise = async || {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            let (stream, peer) = listener.accept().await.unwrap();
            let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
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
        let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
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
    let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
    let endpoint = Arc::clone(&connection.endpoint);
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
            assert!(endpoint.sockets.admit(&peer.ip()).is_some());
        })
        .await;
}

/// A loopback connection whose server send buffer and client receive buffer are set, which turns
/// off the kernel's autotuning: macOS grows a buffer it sizes itself once the writer meets
/// `WouldBlock`. Returns the client, the server's stream and peer, and the bytes both buffers hold.
async fn fixed_buffers() -> (TcpStream, TcpStream, SocketAddr, usize) {
    let listener = TcpSocket::new_v4().unwrap();
    listener.set_send_buffer_size(1024).unwrap();
    let send = listener.send_buffer_size().unwrap() as usize;
    listener.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let listener = listener.listen(1).unwrap();
    let client = TcpSocket::new_v4().unwrap();
    client.set_recv_buffer_size(1024).unwrap();
    let receive = client.recv_buffer_size().unwrap() as usize;
    let client = client.connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    (client, stream, peer, send + receive)
}

#[tokio::test(start_paused = true)]
async fn stalled_http_output_releases_its_connection() {
    let (client, stream, peer, _) = fixed_buffers().await;
    let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
    let endpoint = Arc::clone(&connection.endpoint);
    let open = Arc::clone(&connection._open.0);
    assert!(endpoint.sockets.admit(&peer.ip()).is_none());
    connection.socket.requested();
    connection.stream.writable().await.unwrap();
    let filler = vec![0; WRITE_BYTES];
    let full = loop {
        if let Err(error) = connection.stream.try_write(&filler) {
            break error;
        }
    };
    assert_eq!(full.kind(), std::io::ErrorKind::WouldBlock);
    connection.out.push(Chunk::Bytes(filler));
    let written = tokio::time::timeout(KEEPALIVE_TIMEOUT * 2, connection.flushed())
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
    assert!(endpoint.sockets.admit(&peer.ip()).is_some());
    drop(client);
}

/// A client that reads its output slower than `KEEPALIVE_TIMEOUT` allows for the whole, but never
/// stops, receives all of it.
#[tokio::test]
async fn slow_http_output_is_written_whole() {
    let (mut client, stream, peer, held) = fixed_buffers().await;
    let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
    let total = 6 * held;
    connection.out.push(Chunk::Bytes(vec![7; total]));
    connection.socket.requested();
    let started = tokio::time::Instant::now();
    let reading = async {
        let mut received = Vec::new();
        let mut buffer = vec![0; held];
        while received.len() < total {
            if started.elapsed() <= KEEPALIVE_TIMEOUT {
                tokio::time::sleep(KEEPALIVE_TIMEOUT / 4).await;
            }
            let read = client.read(&mut buffer).await.unwrap();
            received.extend_from_slice(buffer.get(..read).unwrap());
        }
        received
    };
    let (written, received) = tokio::join!(connection.flushed(), reading);
    assert!(written);
    assert_eq!(received, vec![7; total]);
    assert!(started.elapsed() > KEEPALIVE_TIMEOUT);
}

#[tokio::test]
async fn completed_http_output_keeps_every_response_byte() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (mut connection, _stop) = connection(stream, peer, FIRST_REQUEST);
    let head = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n";
    let body = b"ok";
    let expected = [&head[..], &body[..]].concat();
    connection.out.bytes().extend_from_slice(head);
    connection.out.push(Chunk::Bytes(body.to_vec()));
    connection.socket.requested();
    assert!(tokio::time::timeout(Duration::from_secs(3), connection.flushed()).await.unwrap());
    assert!(connection.out.is_empty());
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
        let pending =
            framing::Last::default().head(&mut buffer, framing::HostFilter::On).unwrap().unwrap();
        assert_eq!(pending.head.method, Some(framing::Method::Get));
        assert_eq!(pending.head.path, framing::Path::Rpc);
        assert_eq!(buffer, b"");
    }
    let (mut connection, _client, _stop) = http(FIRST_REQUEST).await;
    for length in [65_535, 65_536] {
        let target = format!("/{}", "x".repeat(length - 1));
        let mut buffer = format!("GET {target} HTTP/1.1\r\n\r\n").into_bytes();
        let refusal =
            framing::Last::default().head(&mut buffer, framing::HostFilter::On).unwrap_err();
        assert_eq!(refusal, framing::Refusal::TargetTooLong);
        connection.refuse(refusal);
        assert_eq!(
            connection.out.bytes().as_slice(),
            b"HTTP/1.1 414 URI Too Long\r\nconnection: close\r\ncontent-length: 0\r\n\r\n",
        );
        connection.out.bytes().clear();
    }
}
