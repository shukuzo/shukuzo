use core::net::SocketAddr;
use core::time::Duration;
use std::io;
use std::process::ExitCode;
use std::sync::Arc;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandGetTableTypes, CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo};
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_allocator::Allocator;
use shukuzo_node::sockets;
use shukuzo_sql::boundary::ReadGate;
use shukuzo_sql::flight::{self, DeclarationKey, Metrics, Server};
use shukuzo_store::Store;
use shukuzo_test_support::{runtime, spec};
use shukuzo_workers::pool::{Limits, Supervisor, channel};
use substrate_prometheus_endpoint::Registry;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

const ROWS: usize = 4096;
const WINDOW: u32 = 4096;
const HTTP2_WINDOW: usize = 65_535;
const AGE: Duration = Duration::from_secs(600);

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
        connection_age_drains_a_query_already_in_flight().await;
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
    age: Duration,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        shukuzo_flight::flight::serve(vec![listener], server, first_request, age, 16 << 20)
            .await
            .unwrap();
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

async fn connection_age_drains_a_query_already_in_flight() {
    let (_directory, store) = store();
    let (server, supervisor) = server_over(store, None).await;
    let age = Duration::from_secs(5);
    assert!(age < sockets::KEEPALIVE);
    let (address, task) = start(server, sockets::FIRST_REQUEST, age).await;
    let mut socket = open(address).await;
    let settings = [4_u16.to_be_bytes().as_slice(), &WINDOW.to_be_bytes()].concat();
    write_frame(&mut socket, 4, 0, 0, &settings).await;
    let descriptor = series(ROWS);
    call(&mut socket, "GetFlightInfo", 1, &descriptor).await;
    let planned = shukuzo_test_utils::wait::completed(
        "Flight returns the SQL query ticket",
        response(&mut socket, Vec::new()),
    )
    .await;
    let [info]: [FlightInfo; 1] = messages::<FlightInfo>(&planned).try_into().unwrap();
    let ticket = info.endpoint.first().unwrap().ticket.as_ref().unwrap();
    call(&mut socket, "DoGet", 3, ticket).await;
    let mut received = shukuzo_test_utils::wait::completed("DoGet starts streaming", async {
        loop {
            let (kind, flags, bytes) = read_frame(&mut socket).await.unwrap();
            acknowledge(&mut socket, kind, flags, &bytes).await;
            assert!(kind != 1 || flags & 1 == 0, "DoGet ended before streaming");
            if kind == 0 {
                assert_ne!(bytes.as_slice(), b"", "the first DoGet DATA frame");
                assert_eq!(flags & 1, 0, "DoGet ended before the connection aged");
                return bytes;
            }
        }
    })
    .await;
    shukuzo_test_utils::wait::completed("the aging Flight connection sends GOAWAY", async {
        loop {
            let (kind, flags, bytes) = read_frame(&mut socket).await.unwrap();
            acknowledge(&mut socket, kind, flags, &bytes).await;
            assert!(!matches!(kind, 0 | 1) || flags & 1 == 0, "DoGet ended before GOAWAY");
            if kind == 0 {
                received.extend_from_slice(&bytes);
            }
            if kind == 7 {
                assert_eq!(bytes.get(4..8).unwrap(), &[0; 4]);
                break;
            }
        }
    })
    .await;
    assert!(received.len() <= WINDOW as usize);
    write_frame(&mut socket, 8, 0, 3, &(64_u32 << 10).to_be_bytes()).await;
    let received = shukuzo_test_utils::wait::completed(
        "the in-flight DoGet completes after GOAWAY",
        response(&mut socket, received),
    )
    .await;
    assert_eq!(row_count(&received).await, ROWS);
    task.abort();
    let _ = task.await;
    let _ = supervisor.await;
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
    let (address, task) = start(server, sockets::FIRST_REQUEST, AGE).await;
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
    let (address, task) = start(server, first_request, AGE).await;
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
    let (address, task) = start(server, Duration::from_millis(500), AGE).await;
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
