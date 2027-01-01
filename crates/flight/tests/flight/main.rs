use core::net::SocketAddr;
use core::time::Duration;
use std::io;
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::Arc;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandGetTableTypes, CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightData, FlightDescriptor, Ticket};
use futures::TryStreamExt as _;
use http_body_util::BodyExt as _;
use prost::Message as _;
use shukuzo_allocator::Allocator;
use shukuzo_node::boundary::flight::{Caller, FlightLanes, FlightLease};
use shukuzo_node::rpc::server::Cors;
use shukuzo_node::{service, sockets};
use shukuzo_sql::boundary::{AnswerFrame, QueryPayload, ReadGate, Task, Terminal};
use shukuzo_sql::flight::{self, Answers, DeclarationKey, Metrics, Server};
use shukuzo_store::Store;
use shukuzo_test_support::{runtime, spec};
use shukuzo_workers::pool::{Limits, Supervisor, channel};
use substrate_prometheus_endpoint::Registry;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tonic::codegen::Service as _;

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

const ROWS: usize = 4096;
const WINDOW: u32 = 4096;
const HTTP2_WINDOW: usize = 256 << 10;
const HTTP2_DEFAULT_WINDOW: usize = 65_535;

#[expect(
    clippy::print_stderr,
    clippy::print_stdout,
    reason = "custom test harness reports pass/fail on standard streams"
)]
fn main() -> ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the zygote role before runtime startup"
    )]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some() {
        return match shukuzo_workers::zygote::run(
            shukuzo_sql::worker::load,
            shukuzo_sql::worker::serve,
        ) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("flight test zygote failed: {error}");
                ExitCode::FAILURE
            }
        };
    }
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        serve_boundary_streams_real_worker_over_boundary_lease().await;
        a_paused_reader_ends_alone().await;
        first_complete_message_keeps_a_stream_open().await;
        answered_streams_keep_the_connection_for_a_later_request().await;
        immediate_follow_up_after_end_or_cancel_sees_released_grant().await;
        a_web_answer_carries_its_trailers_in_the_body().await;
        cors_preflight_and_web_headers_follow_rpc_cors().await;
        every_client_of_many_is_answered().await;
        a_statement_renews_the_declarations_of_the_workers().await;
        a_statement_makes_room_for_a_client_that_waits_for_a_block().await;
    });
    println!("shukuzo-flight integration tests: ok");
    ExitCode::SUCCESS
}

fn store() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let (chain, storage) = shukuzo_store::chain::Request::try_new(
        &spec::small(&[spec::small_genesis()]),
        &runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        None,
        shukuzo_store::sync::testing::observed,
    );
    let genesis = store
        .authority_set()
        .advance(core::slice::from_ref(store.chain().genesis()), None)
        .unwrap()
        .unwrap();
    let rows = shukuzo_store::genesis::rows(storage, sp_storage::StateVersion::V1);
    shukuzo_store::testing::bootstrap(&store, rows, &genesis);
    (directory, store)
}

async fn server_over(
    store: Arc<Store>,
    metrics: Option<Metrics>,
) -> (Server, tokio::task::JoinHandle<()>, shukuzo_flight::flight::LocalFlight) {
    let (server, supervisor, loopback, _pool, _started) =
        server_with_budget(store, 2 << 30, metrics).await;
    (server, supervisor, loopback)
}

async fn start_pool<F: FnMut() + Send + 'static>(
    store: &Arc<Store>,
    query_memory: usize,
    key: DeclarationKey,
    mut renewed: F,
) -> (
    shukuzo_workers::pool::Pool<DeclarationKey>,
    shukuzo_workers::pool::Started,
    tokio::task::JoinHandle<()>,
    ReadGate,
    tokio::runtime::Handle,
) {
    let cpus = core::num::NonZeroUsize::new(2).unwrap();
    let reads = ReadGate::new(cpus);
    let blocking = tokio::runtime::Handle::current();
    let limits = Limits {
        query_memory,
        query_bytes: flight::QUERY_BYTES,
        stack_bytes: flight::STACK_BYTES,
        call_bytes: shukuzo_sql::boundary::CALL_BYTES,
        cpus,
        pre_fork: 2,
    };
    let (pool, supervisor): (_, Supervisor<DeclarationKey>) = channel(&limits, key).unwrap();
    let loader = flight::DeclarationLoader::new(Arc::clone(store), reads.clone(), blocking.clone());
    let (started, running) = supervisor.start(|key| loader.load(key)).await.unwrap();
    let task = tokio::spawn(async move {
        let _ = running.run(|key| loader.load(key), |_| renewed(), &mut io::sink()).await;
    });
    (pool, started, task, reads, blocking)
}

async fn server_with_budget(
    store: Arc<Store>,
    query_memory: usize,
    metrics: Option<Metrics>,
) -> (
    Server,
    tokio::task::JoinHandle<()>,
    shukuzo_flight::flight::LocalFlight,
    shukuzo_workers::pool::Pool<DeclarationKey>,
    shukuzo_workers::pool::Started,
) {
    let key = flight::declaration_key(&store).unwrap();
    let (pool, started, task, reads, blocking) = start_pool(&store, query_memory, key, || {}).await;
    // One test holds five statements at once.
    let (server, loopback) =
        shukuzo_flight::flight::loopback_server(store, pool.clone(), reads, blocking, 5, metrics);
    (server, task, loopback, pool, started)
}

async fn start(
    server: Server,
    first_request: Duration,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        shukuzo_flight::flight::serve_serving(vec![listener], server, first_request).await;
    });
    (address, task)
}

async fn start_with_cors(
    server: Server,
    first_request: Duration,
    cors: Cors,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let places = Arc::new(sockets::Sockets::new(32, first_request));
    let [budget, inputs] =
        [64 << 20, 32 << 20].map(|bytes| Arc::new(flight::Budget::try_new(bytes).unwrap()));
    let task = tokio::spawn(async move {
        shukuzo_flight::flight::serve_shared(
            vec![listener],
            server,
            first_request,
            places,
            budget,
            inputs,
            cors,
        )
        .await;
    });
    (address, task)
}

async fn write_frame(socket: &mut TcpStream, kind: u8, flags: u8, stream: u32, bytes: &[u8]) {
    let length = u32::try_from(bytes.len()).unwrap().to_be_bytes();
    let mut header = [0_u8; 9];
    header[..3].copy_from_slice(&length[1..]);
    header[3] = kind;
    header[4] = flags;
    header[5..9].copy_from_slice(&stream.to_be_bytes());
    socket.write_all(&header).await.unwrap();
    socket.write_all(bytes).await.unwrap();
}

async fn headers(socket: &mut TcpStream, method: &str, stream: u32) {
    let path = format!("/arrow.flight.protocol.FlightService/{method}");
    let mut headers = vec![0x83, 0x86, 0x04, u8::try_from(path.len()).unwrap()];
    headers.extend_from_slice(path.as_bytes());
    headers
        .extend_from_slice(b"\x01\x09localhost\x0f\x10\x10application/grpc\x00\x02te\x08trailers");
    write_frame(socket, 1, 4, stream, &headers).await;
}

async fn read_frame(socket: &mut TcpStream) -> io::Result<(u8, u8, Vec<u8>)> {
    let mut header = [0_u8; 9];
    let _ = socket.read_exact(&mut header).await?;
    let length =
        (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
    let mut bytes = vec![0; length];
    let _ = socket.read_exact(&mut bytes).await?;
    Ok((header[3], header[4], bytes))
}

async fn acknowledge(socket: &mut TcpStream, kind: u8, flags: u8, bytes: &[u8]) {
    if kind == 4 && flags & 1 == 0 {
        write_frame(socket, 4, 1, 0, &[]).await;
    }
    if kind == 6 && flags & 1 == 0 {
        write_frame(socket, 6, 1, 0, bytes).await;
    }
}

async fn open(address: SocketAddr) -> TcpStream {
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await.unwrap();
    write_frame(&mut socket, 4, 0, 0, &[]).await;
    socket
}

async fn call<M: prost::Message>(socket: &mut TcpStream, method: &str, stream: u32, message: &M) {
    headers(socket, method, stream).await;
    let mut payload = vec![0];
    payload.extend_from_slice(&u32::try_from(message.encoded_len()).unwrap().to_be_bytes());
    message.encode(&mut payload).unwrap();
    write_frame(socket, 0, 0x01, stream, &payload).await;
}

async fn response(socket: &mut TcpStream, mut data: Vec<u8>) -> Vec<u8> {
    loop {
        let (kind, flags, bytes) = read_frame(socket).await.unwrap();
        acknowledge(socket, kind, flags, &bytes).await;
        if kind == 0 {
            data.extend_from_slice(&bytes);
        }
        if matches!(kind, 0 | 1) && flags & 1 != 0 {
            return data;
        }
    }
}

fn messages<M: prost::Message + Default>(mut bytes: &[u8]) -> Vec<M> {
    let mut decoded = Vec::new();
    while !bytes.is_empty() {
        let length = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        decoded.push(M::decode(&bytes[5..5 + length]).unwrap());
        bytes = &bytes[5 + length..];
    }
    decoded
}

fn series(rows: usize) -> FlightDescriptor {
    sql_descriptor(&format!("SELECT i FROM generate_series(1, {rows}) AS series(i)"))
}

async fn row_count(received: &[u8]) -> usize {
    let data = messages::<FlightData>(received);
    let batches = FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(
        data.into_iter().map(Ok),
    ));
    let rows = batches
        .try_fold(0_usize, |rows, batch| core::future::ready(Ok(rows + batch.num_rows())))
        .await;
    rows.unwrap()
}

async fn paced(socket: &mut TcpStream) -> Vec<u8> {
    let window = HTTP2_DEFAULT_WINDOW;
    let update = u32::try_from(window).unwrap().to_be_bytes();
    let mut interval = tokio::time::interval(sockets::KEEPALIVE_TIMEOUT / 2);
    let _ = interval.tick().await;
    let mut data = Vec::new();
    loop {
        let (kind, flags, bytes) = read_frame(socket).await.unwrap();
        acknowledge(socket, kind, flags, &bytes).await;
        if kind == 0 {
            data.extend_from_slice(&bytes);
            if data.len().is_multiple_of(window) {
                let _ = interval.tick().await;
                write_frame(socket, 8, 0, 0, &update).await;
                write_frame(socket, 8, 0, 1, &update).await;
            }
        }
        if matches!(kind, 0 | 1) && flags & 1 != 0 {
            return data;
        }
    }
}

async fn ping(socket: &mut TcpStream) {
    write_frame(socket, 6, 0, 0, b"complete").await;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (kind, flags, bytes) = read_frame(socket).await.unwrap();
            acknowledge(socket, kind, flags, &bytes).await;
            if kind == 6 && flags == 1 {
                assert_eq!(bytes, b"complete");
                return;
            }
        }
    })
    .await
    .expect("the HTTP/2 connection did not answer its ping");
}

async fn closed(socket: &mut TcpStream) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match read_frame(socket).await {
                Ok((kind, flags, bytes)) => {
                    acknowledge(socket, kind, flags, &bytes).await;
                }
                Err(error) => {
                    assert!(
                        matches!(
                            error.kind(),
                            io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                        ),
                        "{error}"
                    );
                    return;
                }
            }
        }
    })
    .await
    .expect("the Flight socket outlived its first-request deadline");
}

async fn serve_boundary_streams_real_worker_over_boundary_lease() {
    let (_directory, store) = store();
    let (server, supervisor_task, loopback) = server_over(store, None).await;
    let (address, serving) = start(server, sockets::FIRST_REQUEST).await;

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightServiceClient::new(channel);
    let info = client.get_flight_info(series(ROWS)).await.unwrap().into_inner();
    let ticket = info.endpoint.first().unwrap().ticket.clone().unwrap();
    let stream = client.do_get(ticket).await.unwrap().into_inner();
    let batches = FlightRecordBatchStream::new_from_flight_data(stream.map_err(Into::into));
    let total = batches
        .try_fold(0_usize, |rows, batch| core::future::ready(Ok(rows + batch.num_rows())))
        .await
        .unwrap();
    assert_eq!(total, ROWS);

    drop(client);
    serving.abort();
    let _ = serving.await;
    drop(loopback);
    let _ = supervisor_task.await;
}

async fn a_paused_reader_ends_alone() {
    let (_directory, store) = store();
    let registry = Registry::default();
    let metrics = Metrics::register(&registry).unwrap();
    let ended = async |statements| {
        let count = || {
            registry
                .gather()
                .iter()
                .find(|family| family.get_name() == "shukuzo_sql_statement_seconds")
                .unwrap()
                .get_metric()[0]
                .get_histogram()
                .get_sample_count()
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while count() != statements {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a DoGet still holds its statement, or ended before it was read");
    };
    let (server, supervisor, loopback) = server_over(store, Some(metrics)).await;
    let (address, task) = start(server, sockets::FIRST_REQUEST).await;
    let mut socket = open(address).await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .initial_stream_window_size(WINDOW);
    let mut channel = endpoint.connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel.clone());
    let rows = 6 * ROWS;
    let descriptor = series(rows);
    let info = client.get_flight_info(descriptor.clone()).await.unwrap().into_inner();
    let ticket = info.endpoint.first().unwrap().ticket.clone().unwrap();
    let paused = client.do_get(ticket.clone()).await.unwrap().into_inner();
    let paused_web = web(&mut channel, &ticket).await;
    let reset = client.do_get(ticket.clone()).await.unwrap().into_inner();
    let opened = tokio::time::Instant::now();
    let schema = client.get_schema(descriptor.clone()).await.unwrap().into_inner();
    assert!(!schema.schema.is_empty());
    ended(0).await;
    drop(reset);
    ended(1).await;

    // The other calls of its connection, many short ones and a long one.
    let others = async || {
        let short = (0..32).map(async |_| {
            let answer = client.clone().get_schema(descriptor.clone()).await;
            assert_eq!(answer.unwrap().into_inner(), schema);
        });
        let long = async {
            let answer = client.clone().do_get(ticket.clone()).await.unwrap().into_inner();
            let batches = FlightRecordBatchStream::new_from_flight_data(answer.map_err(Into::into));
            let batches = batches.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), rows);
        };
        let _: (Vec<()>, ()) = tokio::join!(futures::future::join_all(short), long);
    };
    others().await;
    call(&mut socket, "DoGet", 1, &ticket).await;
    let received = shukuzo_test_utils::wait::completed(
        "DoGet finishes as the reader grants a window at a time",
        paced(&mut socket),
    )
    .await;
    assert_eq!(row_count(&received).await, rows);
    tokio::time::sleep_until(opened + sockets::KEEPALIVE + Duration::from_secs(1)).await;
    ended(5).await;
    others().await;
    let status = paused.try_collect::<Vec<_>>().await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        status.message(),
        format!(
            "The client took no more than {HTTP2_WINDOW} bytes of this result in {} seconds, so the node ended it.",
            sockets::KEEPALIVE_TIMEOUT.as_secs()
        )
    );
    // Trailers would be one more message for a client that takes none.
    let _reset = paused_web.into_body().collect().await.unwrap_err();
    others().await;
    drop((client, channel));
    task.abort();
    let _ = task.await;
    drop(loopback);
    let _ = supervisor.await;
}

async fn first_complete_message_keeps_a_stream_open() {
    let (_directory, store) = store();
    let first_request = Duration::from_millis(500);
    let (server, supervisor, loopback) = server_over(store, None).await;
    let descriptor = FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
    let expected =
        server.get_schema(tonic::Request::new(descriptor.clone())).await.unwrap().into_inner();
    let (address, task) = start(server, first_request).await;
    for method in ["GetSchema", "DoPut", "ListActions", "Handshake", "DoExchange"] {
        let mut socket = open(address).await;
        headers(&mut socket, method, 1).await;
        let payload = match method {
            "GetSchema" => descriptor.encode_to_vec(),
            "DoPut" => {
                FlightData { flight_descriptor: Some(descriptor.clone()), ..Default::default() }
                    .encode_to_vec()
            }
            "ListActions" | "Handshake" | "DoExchange" => Vec::new(),
            _ => unreachable!("a Flight method selected above"),
        };
        let mut message = vec![0];
        message.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
        message.extend_from_slice(&payload);
        for chunk in message.chunks(2) {
            write_frame(&mut socket, 0, 0, 1, chunk).await;
        }
        ping(&mut socket).await;
        let mut incomplete = open(address).await;
        ping(&mut incomplete).await;
        closed(&mut incomplete).await;
        ping(&mut socket).await;
    }
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
    let channel = tokio::time::timeout(Duration::from_secs(3), endpoint.connect())
        .await
        .expect("the Flight connection did not open")
        .unwrap();
    let mut client = FlightServiceClient::new(channel);
    for after_deadline in [false, true] {
        if after_deadline {
            let mut incomplete = open(address).await;
            ping(&mut incomplete).await;
            closed(&mut incomplete).await;
        }
        let result =
            tokio::time::timeout(Duration::from_secs(3), client.get_schema(descriptor.clone()))
                .await
                .expect("a complete Flight request lost its connection")
                .unwrap()
                .into_inner();
        assert_eq!(result, expected);
    }
    let mut mixed = descriptor;
    mixed.path.push(String::new());
    for error in [
        client.get_schema(mixed.clone()).await.unwrap_err(),
        client.get_flight_info(mixed).await.unwrap_err(),
    ] {
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Flight SQL requires a command descriptor");
    }
    drop(client);
    task.abort();
    let _ = task.await;
    drop(loopback);
    let _ = supervisor.await;
}

async fn answered_streams_keep_the_connection_for_a_later_request() {
    let (_directory, store) = store();
    let (server, supervisor, loopback) = server_over(store, None).await;
    let descriptor = FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
    let expected =
        server.get_schema(tonic::Request::new(descriptor.clone())).await.unwrap().into_inner();
    let (address, task) = start(server, Duration::from_millis(500)).await;
    for method in ["Handshake", "DoExchange", "Unknown"] {
        let mut socket = open(address).await;
        headers(&mut socket, method, 1).await;
        ping(&mut socket).await;
        let mut incomplete = open(address).await;
        ping(&mut incomplete).await;
        closed(&mut incomplete).await;
        ping(&mut socket).await;

        call(&mut socket, "GetSchema", 3, &descriptor).await;
        let received =
            tokio::time::timeout(Duration::from_secs(3), response(&mut socket, Vec::new()))
                .await
                .expect("an answered Flight stream lost its connection's later request");
        let [answer] = messages::<arrow_flight::SchemaResult>(&received).try_into().unwrap();
        assert_eq!(answer, expected);
    }
    task.abort();
    let _ = task.await;
    drop(loopback);
    let _ = supervisor.await;
}

fn sql_descriptor(sql: &str) -> FlightDescriptor {
    FlightDescriptor::new_cmd(
        CommandStatementQuery { query: String::from(sql), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    )
}

async fn drain_do_get(
    stream: &mut <Server as arrow_flight::flight_service_server::FlightService>::DoGetStream,
) -> Result<usize, tonic::Status> {
    let mut batches = 0_usize;
    loop {
        match stream.try_next().await {
            Ok(Some(item)) => {
                if !item.data_body.is_empty() {
                    batches += 1;
                }
            }
            Ok(None) => return Ok(batches),
            Err(status) if status.code() == tonic::Code::Ok => return Ok(batches),
            Err(error) => return Err(error),
        }
    }
}

async fn immediate_follow_up_after_end_or_cancel_sees_released_grant() {
    let (_directory, store) = store();
    // 512 MiB leaves ~320 MiB free for one worker, enough for an 80 MiB repeat, while a lingering
    // previous worker's ~178 MiB slot drops free memory below it and refuses the follow-up.
    let budget = 512 << 20;
    let follow_up_sql = "SELECT length(repeat('a', 80000000)) AS n";
    let stream_sql = "SELECT 1 AS n";

    // Part 1: end-of-stream on DoGet and admission error release the grant before replying.
    let (server, supervisor, loopback, pool, started) =
        server_with_budget(Arc::clone(&store), budget, None).await;
    let idle_free = started.pool - 2 * shukuzo_workers::pool::charge(started.image).unwrap();
    let info = server
        .get_flight_info(tonic::Request::new(sql_descriptor(stream_sql)))
        .await
        .unwrap()
        .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let follow_up_info = server
        .get_flight_info(tonic::Request::new(sql_descriptor(follow_up_sql)))
        .await
        .expect("follow-up must fit in an idle 512 MiB pool")
        .into_inner();
    let follow_up_ticket = follow_up_info.endpoint[0].ticket.clone().unwrap();
    for round in 0..12 {
        let mut stream =
            server.do_get(tonic::Request::new(ticket.clone())).await.unwrap().into_inner();
        let _ = drain_do_get(&mut stream).await.unwrap();
        let free_after_end = pool.free_bytes();
        assert!(
            free_after_end >= idle_free,
            "round {round}: grant still held after DoGet end ({free_after_end} < {idle_free})"
        );
        let mut follow_up = server
            .do_get(tonic::Request::new(follow_up_ticket.clone()))
            .await
            .unwrap()
            .into_inner();
        let batches = drain_do_get(&mut follow_up).await.unwrap_or_else(|error| {
            panic!("round {round}: follow-up after DoGet end refused: {error}")
        });
        assert!(batches > 0, "round {round}: follow-up returned no data");

        // Admission error (unknown block) must also release the acquired slot before replying.
        let mut bad = tonic::Request::new(sql_descriptor(stream_sql));
        let _ = bad.metadata_mut().insert("shukuzo-at", "999999".parse().unwrap());
        let bad_err = server.get_flight_info(bad).await.unwrap_err();
        assert_eq!(bad_err.code(), tonic::Code::NotFound, "{bad_err}");
        let free_after_err = pool.free_bytes();
        assert!(
            free_after_err >= idle_free,
            "round {round}: grant still held after admission error ({free_after_err} < {idle_free})"
        );
    }
    drop(server);
    drop(loopback);
    drop(pool);
    let _ = supervisor.await;

    // Part 2: cancelling an active Flight lease releases the worker and grant before Reply 2.
    let key = flight::declaration_key(&store).unwrap();
    let (pool, started, supervisor_task, reads, blocking) =
        start_pool(&store, budget, key, || {}).await;
    let cancel_idle_free = started.pool - 2 * shukuzo_workers::pool::charge(started.image).unwrap();
    let pool_check = pool.clone();
    let admit = shukuzo_flight::flight::admitter(Arc::clone(&store), pool, reads, blocking);
    let (lane, node) = UnixStream::pair().unwrap();
    let lane_task = service::spawn_flight_lane(node, Arc::clone(&admit));
    let lanes = Arc::new(FlightLanes::try_new(vec![lane], None, Arc::new(|_| {})).unwrap());
    let start = async |task: &Task| {
        let FlightLease { worker, ending, .. } =
            lanes.open(&Caller::New(None), None).await.unwrap();
        let mut answers = Answers::new(worker, Arc::default());
        answers.send(task).await.unwrap();
        (answers.read().await.unwrap(), answers, ending)
    };
    let sql = |text| QueryPayload::Sql { sql: String::from(text), parameters: Vec::new() };
    let cancel_task = Task::Execute {
        query: sql("SELECT i, repeat('a', 1024) AS pad FROM generate_series(1, 200000) AS t(i)"),
    };
    let follow_up_task = Task::Describe { query: sql(follow_up_sql) };
    for round in 0..12 {
        let cancelled = start(&cancel_task).await;
        assert!(
            matches!(cancelled.0, AnswerFrame::FlightData(_)),
            "round {round}: cancelled statement did not produce a first frame"
        );
        drop(cancelled);
        // The node has ended the statement once the lane serves the next one.
        let unknown = flight::BlockTarget::Number(999_999);
        drop(lanes.open(&Caller::New(None), Some(&unknown)).await.unwrap_err());
        let free = pool_check.free_bytes();
        assert!(
            free >= cancel_idle_free,
            "round {round}: grant still held after cancel ({free} < {cancel_idle_free})"
        );

        let (answer, answers, ending) = start(&follow_up_task).await;
        drop(answers);
        let ending = ending.wait().await.unwrap();
        assert!(
            matches!(answer, AnswerFrame::End(Terminal::Schema(_))),
            "round {round}: follow-up after cancel refused (ending={ending:?}, answer={answer:?})"
        );
    }
    lane_task.abort();
    drop((admit, pool_check));
    let _ = supervisor_task.await;
}

/// Sends `ticket` as a gRPC-Web `DoGet`, optionally carrying an `Origin` header.
async fn web_from(
    channel: &mut tonic::transport::Channel,
    ticket: &Ticket,
    origin: Option<&str>,
) -> http::Response<tonic::body::Body> {
    let mut message = vec![0];
    message.extend_from_slice(&u32::try_from(ticket.encoded_len()).unwrap().to_be_bytes());
    ticket.encode(&mut message).unwrap();
    let mut builder = http::Request::post("/arrow.flight.protocol.FlightService/DoGet")
        .header("content-type", "application/grpc-web");
    if let Some(origin) = origin {
        builder = builder.header(http::header::ORIGIN, origin);
    }
    let request =
        builder.body(tonic::body::Body::new(http_body_util::Full::from(message))).unwrap();
    core::future::poll_fn(|cx| channel.poll_ready(cx)).await.unwrap();
    let answer = channel.call(request).await.unwrap();
    assert_eq!(answer.headers()["content-type"], "application/grpc-web+proto");
    answer
}

/// Sends `ticket` as a gRPC-Web `DoGet`.
async fn web(
    channel: &mut tonic::transport::Channel,
    ticket: &Ticket,
) -> http::Response<tonic::body::Body> {
    web_from(channel, ticket, None).await
}

/// Sends a browser CORS `OPTIONS` preflight for Flight SQL `DoGet`.
async fn preflight(
    channel: &mut tonic::transport::Channel,
    origin: Option<&str>,
) -> http::Response<tonic::body::Body> {
    let mut builder = http::Request::builder()
        .method(http::Method::OPTIONS)
        .uri("/arrow.flight.protocol.FlightService/DoGet")
        .header(http::header::ACCESS_CONTROL_REQUEST_METHOD, "POST");
    if let Some(origin) = origin {
        builder = builder.header(http::header::ORIGIN, origin);
    }
    let request = builder.body(tonic::body::Body::empty()).unwrap();
    core::future::poll_fn(|cx| channel.poll_ready(cx)).await.unwrap();
    channel.call(request).await.unwrap()
}

/// The trailers in the last message of a gRPC-Web answer and whether data messages preceded them.
async fn web_trailers(answer: http::Response<tonic::body::Body>) -> (bool, String) {
    let body = answer.into_body().collect().await.unwrap();
    assert!(body.trailers().is_none());
    let body = body.to_bytes();
    let mut frames = Vec::new();
    let mut rest = body.as_ref();
    while let Some(([kind, length @ ..], next)) = rest.split_first_chunk::<5>() {
        let length = usize::try_from(u32::from_be_bytes(*length)).unwrap();
        let (frame, next) = next.split_at_checked(length).unwrap();
        frames.push((*kind, frame));
        rest = next;
    }
    assert_eq!(rest, b"");
    let (trailers, has_data) = match frames[..] {
        [(0, _schema), .., (0x80, trailers)] => (trailers, true),
        [(0x80, trailers)] => (trailers, false),
        _ => panic!("unexpected gRPC-Web frame sequence: {frames:?}"),
    };
    (has_data, String::from_utf8(trailers.to_vec()).unwrap())
}

async fn a_web_answer_carries_its_trailers_in_the_body() {
    let (_directory, store) = store();
    let (server, supervisor, loopback) = server_over(store, None).await;
    let (address, task) = start(server, sockets::FIRST_REQUEST).await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
    let mut channel = endpoint.connect().await.unwrap();
    for (sql, expect_data, status, detail) in [
        (
            "SELECT 1 / i FROM generate_series(1, 2) AS series(i)",
            true,
            "grpc-status: 0\r\n",
            "shukuzo-cost: ",
        ),
        (
            "SELECT 1 / (i - 1) FROM generate_series(1, 2) AS series(i)",
            false,
            "grpc-status: 3\r\n",
            "grpc-message: ",
        ),
        (
            "SELECT 1 / (i - 9000) FROM generate_series(1, 9000) AS series(i)",
            true,
            "grpc-status: 3\r\n",
            "grpc-message: ",
        ),
    ] {
        let answer = web(&mut channel, &Ticket::new(sql_descriptor(sql).cmd)).await;
        let (has_data, trailers) = web_trailers(answer).await;
        assert_eq!(has_data, expect_data, "{sql}: {trailers}");
        assert!(trailers.contains(status) && trailers.contains(detail), "{trailers}");
    }
    drop(channel);
    task.abort();
    let _ = task.await;
    drop(loopback);
    let _ = supervisor.await;
}

async fn check_cors_policy(address: SocketAddr, cases: &[(Option<&str>, Option<&str>)]) {
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
    let mut channel = endpoint.connect().await.unwrap();
    let ok_ticket = Ticket::new(sql_descriptor("SELECT 1").cmd);
    let bad_ticket = Ticket::new(b"not-a-protobuf-any".to_vec());

    for &(origin, expected_allow) in cases {
        let options = preflight(&mut channel, origin).await;
        assert_eq!(options.status(), http::StatusCode::NO_CONTENT);
        assert_eq!(
            options.headers()[http::header::VARY],
            "origin, access-control-request-method, access-control-request-headers"
        );
        match expected_allow {
            Some(expected) => {
                assert_eq!(options.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN], expected);
                assert_eq!(options.headers()[http::header::ACCESS_CONTROL_ALLOW_METHODS], "POST");
                assert_eq!(
                    options.headers()[http::header::ACCESS_CONTROL_ALLOW_HEADERS],
                    "content-type, x-grpc-web, x-user-agent, shukuzo-at, grpc-accept-encoding, grpc-timeout"
                );
                assert_eq!(options.headers()[http::header::ACCESS_CONTROL_MAX_AGE], "86400");
            }
            None => {
                for header in [
                    http::header::ACCESS_CONTROL_ALLOW_ORIGIN,
                    http::header::ACCESS_CONTROL_ALLOW_METHODS,
                    http::header::ACCESS_CONTROL_ALLOW_HEADERS,
                    http::header::ACCESS_CONTROL_MAX_AGE,
                ] {
                    assert!(
                        options.headers().get(&header).is_none(),
                        "{header}: {:?}",
                        options.headers()
                    );
                }
            }
        }
        assert!(options.into_body().collect().await.unwrap().to_bytes().is_empty());

        let post = web_from(&mut channel, &ok_ticket, origin).await;
        assert_eq!(post.status(), http::StatusCode::OK);
        match expected_allow {
            Some(expected) => {
                assert_eq!(post.headers()[http::header::VARY], "origin");
                assert_eq!(post.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN], expected);
                assert_eq!(
                    post.headers()[http::header::ACCESS_CONTROL_EXPOSE_HEADERS],
                    "grpc-status, grpc-message, shukuzo-cost"
                );
            }
            None => {
                for header in [
                    http::header::VARY,
                    http::header::ACCESS_CONTROL_ALLOW_ORIGIN,
                    http::header::ACCESS_CONTROL_EXPOSE_HEADERS,
                ] {
                    assert!(
                        post.headers().get(&header).is_none(),
                        "{header}: {:?}",
                        post.headers()
                    );
                }
            }
        }
        let (has_data, trailers) = web_trailers(post).await;
        assert!(has_data && trailers.contains("grpc-status: 0\r\n"), "{trailers}");

        // Early header-only refusal keeps CORS expose headers so browsers can read grpc-status.
        if let Some(expected) = expected_allow {
            let refused = web_from(&mut channel, &bad_ticket, origin).await;
            assert_eq!(refused.headers()[http::header::VARY], "origin");
            assert_eq!(refused.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN], expected);
            assert_eq!(
                refused.headers()[http::header::ACCESS_CONTROL_EXPOSE_HEADERS],
                "grpc-status, grpc-message, shukuzo-cost"
            );
            assert!(refused.headers().contains_key("grpc-status"), "{:?}", refused.headers());
            let _ = refused.into_body().collect().await.unwrap();
        }
    }
}

async fn cors_preflight_and_web_headers_follow_rpc_cors() {
    let (_directory, store) = store();
    let (server, supervisor, loopback) = server_over(store, None).await;
    let (any_address, any_task) =
        start_with_cors(server.clone(), sockets::FIRST_REQUEST, Cors::Any).await;
    let listed = Cors::try_new(Some(&[
        String::from("https://allowed.example"),
        String::from("http://localhost:*"),
    ]))
    .unwrap();
    let (listed_address, listed_task) =
        start_with_cors(server, sockets::FIRST_REQUEST, listed).await;

    check_cors_policy(any_address, &[(Some("https://any.example"), Some("*")), (None, None)]).await;
    check_cors_policy(
        listed_address,
        &[
            (Some("https://allowed.example"), Some("https://allowed.example")),
            (Some("http://localhost:5173"), Some("http://localhost:5173")),
            (Some("https://blocked.example"), None),
            (None, None),
        ],
    )
    .await;

    any_task.abort();
    listed_task.abort();
    let _ = any_task.await;
    let _ = listed_task.await;
    drop(loopback);
    let _ = supervisor.await;
}

async fn every_client_of_many_is_answered() {
    let (_directory, store) = store();
    let (server, supervisor, loopback) = server_over(store, None).await;
    let (address, task) = start(server, sockets::FIRST_REQUEST).await;
    let clients = (0..256).map(async |_| {
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
        let mut client = FlightServiceClient::new(endpoint.connect().await.unwrap());
        let ticket = Ticket::new(sql_descriptor("SELECT 1").cmd);
        let answer = client.do_get(ticket).await.unwrap().into_inner();
        let batches = FlightRecordBatchStream::new_from_flight_data(answer.map_err(Into::into));
        assert_eq!(batches.try_collect::<Vec<_>>().await.unwrap().len(), 1);
    });
    let _: Vec<()> = futures::future::join_all(clients).await;
    task.abort();
    let _ = task.await;
    drop(loopback);
    let _ = supervisor.await;
}

async fn a_statement_renews_the_declarations_of_the_workers() {
    let (_directory, store) = store();
    let (renewals, mut renewed) = tokio::sync::mpsc::unbounded_channel();
    let renewal = move || renewals.send(()).unwrap();
    let (pool, _, supervisor, reads, blocking) = start_pool(&store, 2 << 30, None, renewal).await;
    let (server, loopback) =
        shukuzo_flight::flight::loopback_server(store, pool, reads, blocking, 5, None);
    let ticket = Ticket::new(sql_descriptor("SELECT count(*) FROM blocks").cmd);
    let mut answer = server.do_get(tonic::Request::new(ticket)).await.unwrap().into_inner();
    assert_eq!(drain_do_get(&mut answer).await.unwrap(), 1);
    tokio::time::timeout(Duration::from_secs(15), renewed.recv()).await.unwrap().unwrap();
    drop((server, loopback));
    let _ = supervisor.await;
}

async fn a_statement_makes_room_for_a_client_that_waits_for_a_block() {
    let (_directory, store) = store();
    let (pool, _, supervisor, reads, blocking) = start_pool(&store, 2 << 30, None, || {}).await;
    let admit = shukuzo_flight::flight::admitter(store, pool, reads, blocking);
    let (lane, node) = UnixStream::pair().unwrap();
    let lane_task = service::spawn_flight_lane(node, admit);
    let block = Some(Duration::from_millis(100));
    let lanes = FlightLanes::try_new(vec![lane], block, Arc::new(|_| {})).unwrap();
    let server = shukuzo_flight::flight::remote_server(lanes, flight::STACK_BYTES, None);
    let (address, task) = start(server, sockets::FIRST_REQUEST).await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
    let ask = async |client: &str, sql: &str| {
        let mut request = tonic::Request::new(Ticket::new(sql_descriptor(sql).cmd));
        let _ = request.metadata_mut().insert("x-forwarded-for", client.parse().unwrap());
        let mut client = FlightServiceClient::new(endpoint.connect().await.unwrap());
        client.do_get(request).await.unwrap().into_inner()
    };
    // The proxy that wrote the last address runs beside the server.
    let mut long =
        ask("192.0.2.9, 192.0.2.1", "SELECT * FROM generate_series(1, 1000000000000)").await;
    assert!(long.message().await.unwrap().is_some());
    let short = async {
        let short = ask("192.0.2.9, 192.0.2.2", "SELECT 1").await;
        short.try_collect::<Vec<_>>().await.unwrap()
    };
    let (answer, ended) = tokio::join!(short, long.try_for_each(async |_| Ok(())));
    assert_ne!(answer, []);
    let ended = ended.unwrap_err();
    assert_eq!(ended.code(), tonic::Code::Unavailable, "{ended}");
    assert!(ended.message().contains("for a query worker, try it again"), "{ended}");
    task.abort();
    let _ = task.await;
    lane_task.abort();
    let _ = supervisor.await;
}
