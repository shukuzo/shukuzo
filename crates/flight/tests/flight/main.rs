use core::net::SocketAddr;
use core::time::Duration;
use std::io;
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::Arc;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandGetTableTypes, CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightData, FlightDescriptor};
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_allocator::Allocator;
use shukuzo_node::boundary::wire::{self, FlightEnding, FlightExecReply, FlightExit};
use shukuzo_node::boundary::{BoundaryClient, BoundaryPool};
use shukuzo_node::sockets;
use shukuzo_sql::boundary::{
    AnswerFrame, Delivered, Failure, FlightFrame, Publication, ReadGate, Task,
};
use shukuzo_sql::flight::{self, DeclarationKey, Metrics, Server};
use shukuzo_store::Store;
use shukuzo_store::frame::{self, Frames};
use shukuzo_test_support::{runtime, spec};
use shukuzo_workers::pool::{Limits, Supervisor, channel};
use substrate_prometheus_endpoint::Registry;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

const ROWS: usize = 4096;
const WINDOW: u32 = 4096;
const HTTP2_WINDOW: usize = 65_535;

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
        unread_flight_output_releases_its_statement().await;
        first_complete_message_keeps_a_stream_open().await;
        answered_streams_keep_the_connection_for_a_later_request().await;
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
) -> (Server, tokio::task::JoinHandle<()>) {
    let cpus = core::num::NonZeroUsize::new(2).unwrap();
    let reads = ReadGate::new(cpus);
    let blocking = tokio::runtime::Handle::current();
    let limits = Limits {
        query_memory: 2 << 30,
        query_bytes: flight::QUERY_BYTES,
        stack_bytes: flight::STACK_BYTES,
        call_bytes: shukuzo_sql::boundary::CALL_BYTES,
        cpus,
        pre_fork: 2,
    };
    let key: DeclarationKey = flight::declaration_key(&store).unwrap();
    let (pool, supervisor): (_, Supervisor<DeclarationKey>) = channel(&limits, key).unwrap();
    let loader =
        flight::DeclarationLoader::new(Arc::clone(&store), reads.clone(), blocking.clone());
    let (_started, running) = supervisor.start(|key| loader.load(key)).await.unwrap();
    let task = tokio::spawn(async move {
        let _ = running.run(|key| loader.load(key), |_| {}, &mut io::sink()).await;
    });
    (Server::new(store, pool, reads, blocking, metrics), task)
}

async fn start(
    server: Server,
    first_request: Duration,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        shukuzo_flight::flight::serve_serving(vec![listener], server, first_request).await.unwrap();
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
    FlightDescriptor::new_cmd(
        CommandStatementQuery {
            query: format!("SELECT i FROM generate_series(1, {rows}) AS series(i)"),
            transaction_id: None,
        }
        .as_any()
        .encode_to_vec(),
    )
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
    let window = HTTP2_WINDOW;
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
    let cpus = core::num::NonZeroUsize::new(2).unwrap();
    let reads = ReadGate::new(cpus);
    let blocking = tokio::runtime::Handle::current();
    let limits = Limits {
        query_memory: 2 << 30,
        query_bytes: flight::QUERY_BYTES,
        stack_bytes: flight::STACK_BYTES,
        call_bytes: shukuzo_sql::boundary::CALL_BYTES,
        cpus,
        pre_fork: 2,
    };
    let key: DeclarationKey = flight::declaration_key(&store).unwrap();
    let (pool, supervisor): (_, Supervisor<DeclarationKey>) = channel(&limits, key).unwrap();
    let loader =
        flight::DeclarationLoader::new(Arc::clone(&store), reads.clone(), blocking.clone());
    let (_started, running) = supervisor.start(|key| loader.load(key)).await.unwrap();
    let supervisor_task = tokio::spawn(async move {
        let _ = running.run(|key| loader.load(key), |_| {}, &mut io::sink()).await;
    });

    let (fast_client, _fast_server) = UnixStream::pair().unwrap();
    let (control_client, _control_server) = UnixStream::pair().unwrap();
    let (flight_client, flight_server) = UnixStream::pair().unwrap();
    let boundary_pool = BoundaryPool::try_new(
        vec![fast_client],
        vec![control_client],
        vec![flight_client],
        Arc::new(|_| {}),
    )
    .unwrap();
    let boundary = BoundaryClient::new(Arc::new(boundary_pool));

    // Minimal N-side Flight lease relay connecting BoundaryPool to real workers::Pool + serve_call.
    let node_store = Arc::clone(&store);
    let node_pool = pool.clone();
    let node_reads = reads.clone();
    let node_blocking = blocking.clone();
    let node_relay = tokio::task::spawn_blocking(move || {
        let socket = Arc::new(flight_server);
        let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
        for _ in 0..2 {
            let Some(wire::Request::FlightExec(exec)) =
                shukuzo_node::boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected FlightExec");
            };
            let call = node_blocking.block_on(node_pool.acquire()).unwrap();
            let forms = shukuzo_sql::boundary::forms_for(
                &node_store,
                &call.request,
                shukuzo_workers::pool::Request::socket,
            );
            let publication = Publication::capture(
                node_store.read_view(),
                exec.head.as_ref(),
                forms,
                node_reads.clone(),
            )
            .unwrap()
            .unwrap();
            let head = publication.head();
            let (relay_node, relay_serving) = UnixStream::pair().unwrap();
            shukuzo_node::boundary::reply_flight_open(
                &mut frames,
                Ok((&FlightExecReply { head }, relay_serving.as_fd())),
            )
            .unwrap();
            drop(relay_serving);
            let relay_node = Arc::new(relay_node);
            let task = frame::read_request::<Task>(
                &relay_node,
                shukuzo_sql::boundary::MAX_REQUEST_BYTES,
                &mut Default::default(),
            )
            .unwrap()
            .unwrap();
            let mut relay_frames = Frames::new(Arc::clone(&relay_node), |sock| sock);
            let (tx, mut rx) = mpsc::channel(1);
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
            let worker_sock = Arc::clone(&call.request);
            let serve_handle = node_blocking.spawn_blocking(move || {
                let _ = shukuzo_sql::boundary::serve_call(
                    worker_sock,
                    shukuzo_workers::pool::Request::socket,
                    publication,
                    &task,
                    &tx,
                    &ready_rx,
                );
            });
            while let Some(item) = node_blocking.block_on(rx.recv()) {
                match item {
                    Delivered::FlightData { data, charge } => {
                        let frame = AnswerFrame::FlightData(FlightFrame::from_flight_data(&data));
                        drop(data);
                        drop(charge);
                        let _ = ready_tx.try_send(());
                        relay_frames.reply::<AnswerFrame, Failure>(Ok(&frame)).unwrap();
                    }
                    Delivered::End(terminal) => {
                        relay_frames
                            .reply::<AnswerFrame, Failure>(Ok(&AnswerFrame::End(terminal)))
                            .unwrap();
                        break;
                    }
                }
            }
            drop(ready_tx);
            drop(relay_frames);
            drop(relay_node);
            node_blocking.block_on(serve_handle).unwrap();
            let _ = node_blocking.block_on(call.status);
            shukuzo_node::boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
            )
            .unwrap();
        }
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = tokio::spawn(async move {
        shukuzo_flight::flight::serve_boundary(
            vec![listener],
            boundary,
            1,
            Some(flight::STACK_BYTES),
            None,
            sockets::FIRST_REQUEST,
        )
        .await
        .unwrap();
    });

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
    node_relay.await.unwrap();
    drop(pool);
    let _ = supervisor_task.await;
}

async fn unread_flight_output_releases_its_statement() {
    let (_directory, store) = store();
    let registry = Registry::default();
    let metrics = Metrics::register(&registry).unwrap();
    let ended = || {
        registry
            .gather()
            .iter()
            .find(|family| family.get_name() == "shukuzo_sql_statement_seconds")
            .unwrap()
            .get_metric()[0]
            .get_histogram()
            .get_sample_count()
    };
    let (server, supervisor) = server_over(store, Some(metrics)).await;
    let (address, task) = start(server, sockets::FIRST_REQUEST).await;
    let mut socket = open(address).await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .initial_stream_window_size(WINDOW);
    let channel = endpoint.connect().await.unwrap();
    let mut client = FlightServiceClient::new(channel);
    let rows = 6 * ROWS;
    let descriptor = series(rows);
    let info = client.get_flight_info(descriptor.clone()).await.unwrap().into_inner();
    let ticket = info.endpoint.first().unwrap().ticket.clone().unwrap();
    let stalled = client.do_get(ticket.clone()).await.unwrap().into_inner();
    let reset = client.do_get(ticket.clone()).await.unwrap().into_inner();
    let schema = client.get_schema(descriptor).await.unwrap().into_inner();
    assert!(!schema.schema.is_empty());
    assert_eq!(ended(), 0);
    call(&mut socket, "DoGet", 1, &ticket).await;
    let received = shukuzo_test_utils::wait::completed(
        "DoGet finishes as the reader grants a window at a time",
        paced(&mut socket),
    )
    .await;
    assert_eq!(row_count(&received).await, rows);
    assert_eq!(ended(), 3, "an unread DoGet still holds its statement");
    let status = stalled.try_collect::<Vec<_>>().await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        status.message(),
        format!(
            "The client took no more than {HTTP2_WINDOW} bytes of this result in {} seconds, so the node ended it.",
            sockets::KEEPALIVE_TIMEOUT.as_secs()
        )
    );
    drop(reset);
    drop(client);
    task.abort();
    let _ = task.await;
    let _ = supervisor.await;
}

async fn first_complete_message_keeps_a_stream_open() {
    let (_directory, store) = store();
    let first_request = Duration::from_millis(500);
    let (server, supervisor) = server_over(store, None).await;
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
    let _ = supervisor.await;
}

async fn answered_streams_keep_the_connection_for_a_later_request() {
    let (_directory, store) = store();
    let (server, supervisor) = server_over(store, None).await;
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

        headers(&mut socket, "GetSchema", 3).await;
        let payload = descriptor.encode_to_vec();
        let mut message = vec![0];
        message.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
        message.extend_from_slice(&payload);
        write_frame(&mut socket, 0, 1, 3, &message).await;
        let received =
            tokio::time::timeout(Duration::from_secs(3), response(&mut socket, Vec::new()))
                .await
                .expect("an answered Flight stream lost its connection's later request");
        let [answer] = messages::<arrow_flight::SchemaResult>(&received).try_into().unwrap();
        assert_eq!(answer, expected);
    }
    task.abort();
    let _ = task.await;
    let _ = supervisor.await;
}
