use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::io;
use std::sync::Arc;
use std::time::SystemTime;

use arrow_flight::flight_service_server::FlightServiceServer;
use futures::{StreamExt as _, stream};
use http_body_util::BodyExt as _;
use hyper::body::Body as _;
use shukuzo_sql::flight::{
    CONNECTION_QUERIES, Clock, Connection, MAX_CONNECTIONS, MAX_MESSAGE_BYTES, MAX_TICKETS, Server,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tonic::body::Body;
use tonic::codegen::Service;
use tonic::server::NamedService;
use tonic::transport::server::Connected;

/// Open connections per peer address; a connection beyond its address's share answers its calls
/// with the refusal until its first-request deadline.
pub const PEER_CONNECTIONS: usize = 4;
// reason: one address's connections hold at most half the process's unused tickets and query
// pools, and a sixteenth of its connections, so another address is always served.
const _: () = assert!(PEER_CONNECTIONS * CONNECTION_QUERIES * 2 <= MAX_TICKETS);
const _: () = assert!(PEER_CONNECTIONS * 16 <= MAX_CONNECTIONS);
/// Connections open at once beyond their addresses' shares, as many as the addresses that can
/// hold a whole share at once; one address may take them all.
const REFUSALS: usize = MAX_CONNECTIONS / PEER_CONNECTIONS;
/// Concurrent HTTP/2 streams per Flight connection.
const STREAMS: u32 = 64;

/// Accepts the next connection on any of `listeners`, of which there is at least one.
async fn accept(listeners: &[TcpListener]) -> (TcpStream, core::net::SocketAddr) {
    loop {
        let ((socket, peer), ..) = futures::future::select_all(
            listeners.iter().map(|listener| Box::pin(crate::listener::accept(listener))),
        )
        .await;
        // reason: tonic's own incoming sets this, and small request-response frames need it;
        // a connection whose socket refuses it is dropped like any other per-connection failure.
        match socket.set_nodelay(true) {
            Ok(()) => return (socket, peer),
            Err(error) => {
                let cause: &dyn core::error::Error = &error;
                tracing::debug!(error = cause, "TCP_NODELAY failed, connection dropped");
            }
        }
    }
}

struct Socket {
    io: TcpStream,
    /// None for a connection beyond its address's share, which answers every call with the
    /// refusal.
    served: Option<Served>,
    /// The socket's places and its first-request deadline.
    socket: crate::sockets::Socket,
}

/// A served connection and the timer that expires its unused tickets.
#[clippy::has_significant_drop]
struct Served {
    connection: Arc<Connection>,
    expiry: tokio::task::JoinHandle<()>,
}

#[derive(Clone)]
struct Requests {
    service: FlightServiceServer<Server>,
}

/// Bytes of a gRPC message prefix: one flag byte and a big-endian u32 payload length.
const PREFIX_BYTES: usize = 5;

enum Message {
    Prefix { bytes: [u8; PREFIX_BYTES], read: usize },
    Remaining(usize),
}

impl Message {
    const EMPTY: Self = Self::Prefix { bytes: [0; PREFIX_BYTES], read: 0 };

    fn append(&mut self, data: &[u8]) -> bool {
        match self {
            Self::Prefix { bytes, read } => {
                let count = data.len().min(bytes.len() - *read);
                // reason: the shorter side bounds the loop on purpose; `data` may end before the
                // prefix is full, and `count` records how many bytes were copied.
                for (slot, byte) in bytes.iter_mut().skip(*read).zip(data) {
                    *slot = *byte;
                }
                *read += count;
                if *read < bytes.len() {
                    return false;
                }
                // reason: gRPC prefixes each message with one flag byte and a big-endian u32
                // payload length; completion needs only that wire length.
                let length = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
                let length = usize::try_from(length).expect("a 32-bit length fits in usize");
                *self = Self::Remaining(length.saturating_sub(data.len() - count));
            }
            Self::Remaining(remaining) => *remaining = remaining.saturating_sub(data.len()),
        }
        matches!(self, Self::Remaining(0))
    }
}

impl Requests {
    fn new(server: Server) -> Self {
        Self {
            service: FlightServiceServer::new(server).max_decoding_message_size(MAX_MESSAGE_BYTES),
        }
    }

    fn request(mut request: http::Request<Body>) -> (http::Request<Body>, Option<Arc<Connection>>) {
        let _ = request.extensions_mut().insert(Clock::new(|| {
            #[expect(clippy::disallowed_methods, reason = "the node owns Flight's ticket clock")]
            SystemTime::now()
        }));
        // reason: `call` attaches the served socket's connection to each request.
        let connection = request
            .extensions()
            .get::<Arc<Connection>>()
            .expect("the Flight socket attaches its connection");
        if connection.requested() {
            return (request, None);
        }
        let connection = Arc::clone(connection);
        let mut message = Some((Arc::clone(&connection), Message::EMPTY));
        let request = request.map(|body| {
            Body::new(body.map_frame(move |frame| {
                if let Some((held, pending)) = &mut message
                    && (held.requested()
                        || frame.data_ref().is_some_and(|data| pending.append(data)))
                {
                    held.request();
                    message = None;
                }
                frame
            }))
        });
        (request, Some(connection))
    }

    fn response(
        response: http::Response<Body>,
        connection: Arc<Connection>,
    ) -> http::Response<Body> {
        if connection.requested() {
            return response;
        }
        // reason: a completed answer proves request progress even when its handler reads no
        // message.
        if response.body().is_end_stream() {
            connection.request();
            return response;
        }
        let mut pending = Some(connection);
        response.map(|body| {
            Body::new(body.map_frame(move |frame| {
                if let Some(held) = &pending
                    && (held.requested() || frame.trailers_ref().is_some())
                {
                    held.request();
                    pending = None;
                }
                frame
            }))
        })
    }
}

impl NamedService for Requests {
    const NAME: &'static str = <FlightServiceServer<Server> as NamedService>::NAME;
}

impl Service<http::Request<Body>> for Requests {
    type Response = http::Response<Body>;
    type Error = core::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::<http::Request<Body>>::poll_ready(&mut self.service, cx)
    }

    fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
        // reason: serve accepts only Socket, whose Connected value Tonic attaches to each request.
        let attached = req.extensions_mut().remove::<Option<Arc<Connection>>>();
        let Some(served) = attached.expect("the Flight socket attaches its connection") else {
            return Box::pin(core::future::ready(Ok(refused().into_http())));
        };
        let _ = req.extensions_mut().insert(served);
        let (request, connection) = Self::request(req);
        let response = self.service.call(request);
        match connection {
            Some(connection) => Box::pin(async move {
                response.await.map(|response| Self::response(response, connection))
            }),
            None => response,
        }
    }
}

/// The answer to every call on a connection beyond its address's share.
fn refused() -> tonic::Status {
    tonic::Status::resource_exhausted(format!(
        "this address has {PEER_CONNECTIONS} Flight connections open, the most one address may \
         hold; send this call over one of them, each holds {CONNECTION_QUERIES} queries at once, \
         or close one and connect again"
    ))
}

fn sockets(
    first_request: Duration,
    hasher: shukuzo_store::SeedableRandomState,
) -> crate::sockets::Sockets {
    crate::sockets::Sockets::new(MAX_CONNECTIONS, PEER_CONNECTIONS, first_request, hasher)
}

/// Serves Flight on `listeners` until the transport fails.
///
/// A connection without a complete gRPC message or completed response within `first_request`
/// closes. At `age`, the HTTP/2 connection drains its active streams before closing. A
/// disconnected socket drops prepared handles and unused tickets. Dropping `DoGet` drops its query.
pub async fn serve(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    age: Duration,
    prepared_bytes: usize,
    hasher: shukuzo_store::SeedableRandomState,
) -> Result<(), tonic::transport::Error> {
    let sockets = Arc::new(sockets(first_request, hasher));
    let refusals = Arc::new(tokio::sync::Semaphore::new(REFUSALS));
    let incoming = stream::unfold(listeners, move |listeners| {
        let sockets = Arc::clone(&sockets);
        let refusals = Arc::clone(&refusals);
        async move {
            let socket = admitted(&listeners, &sockets, &refusals, prepared_bytes).await;
            Some((Ok::<_, io::Error>(socket), listeners))
        }
    });
    let builder =
        tonic::transport::Server::builder().max_connection_age(age).max_concurrent_streams(STREAMS);
    builder
        .http2_keepalive_interval(Some(crate::sockets::KEEPALIVE))
        .http2_keepalive_timeout(Some(crate::sockets::KEEPALIVE_TIMEOUT))
        .add_service(Requests::new(server))
        .serve_with_incoming(incoming.boxed())
        .await
}

/// The next accepted connection that a place admits or one of `refusals` answers.
async fn admitted(
    listeners: &[TcpListener],
    sockets: &crate::sockets::Sockets,
    refusals: &Arc<tokio::sync::Semaphore>,
    prepared_bytes: usize,
) -> Socket {
    loop {
        let (io, address) = accept(listeners).await;
        // reason: a held place bounds the memory held by prepared statements.
        if let Some(socket) = sockets.admit(&address.ip()) {
            let connection = Arc::new(Connection::new(prepared_bytes));
            let expiry = expire(Arc::downgrade(&connection));
            return Socket { io, served: Some(Served { connection, expiry }), socket };
        }
        // reason: a gRPC status reaches a client only on a stream, so a connection beyond its
        // address's share is told at its first call; a socket the listener's limit refuses, or
        // one beyond every refusal place, closes unread.
        if let Some(socket) = sockets.refusal(&address.ip(), refusals) {
            return Socket { io, served: None, socket };
        }
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        self.expiry.abort();
    }
}

/// The timer owns no connection; a socket drop aborts an idle timer immediately.
#[expect(clippy::disallowed_types, reason = "the timer must not keep its connection alive")]
fn expire(connection: std::sync::Weak<Connection>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Some(owner) = connection.upgrade() else { return };
            let (deadline, changed) = owner.deadline();
            let changed = changed.notified_owned();
            drop(owner);
            let Some(deadline) = deadline else {
                changed.await;
                continue;
            };
            #[expect(
                clippy::disallowed_methods,
                reason = "the node owns the Flight ticket expiry clock"
            )]
            let now = SystemTime::now();
            let delay = match deadline.duration_since(now) {
                Ok(delay) => delay,
                Err(_) => Duration::ZERO,
            };
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep(delay) => {
                    #[expect(clippy::disallowed_methods, reason = "the node supplies Flight's expiry clock")]
                    if let Some(current) = connection.upgrade() { current.expire(SystemTime::now()); }
                }
            }
        }
    })
}

impl Connected for Socket {
    type ConnectInfo = Option<Arc<Connection>>;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.served.as_ref().map(|served| Arc::clone(&served.connection))
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.served.as_ref().is_some_and(|served| served.connection.requested()) {
            self.socket.requested();
        } else if self.socket.poll_expired(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "no Flight request before the first-request deadline",
            )));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use core::net::{IpAddr, Ipv4Addr, SocketAddr};
    use core::time::Duration;
    use std::io;
    use std::sync::Arc;
    use std::time::SystemTime;

    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::flight_service_server::FlightService as _;
    use arrow_flight::sql::{CommandGetTableTypes, CommandStatementQuery, ProstMessageExt as _};
    use arrow_flight::{FlightData, FlightDescriptor, FlightInfo};
    use bytes::Bytes;
    use futures::TryStreamExt as _;
    use http::HeaderMap;
    use http_body_util::{BodyExt as _, Full, StreamBody};
    use hyper::body::Body as _;
    use prost::Message as _;
    use shukuzo_sql::flight::Server;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tonic::body::Body;
    use tonic::codegen::Service as _;

    use crate::flight::{PEER_CONNECTIONS, REFUSALS, Requests, sockets};

    async fn body(chunks: &[Bytes], trailers: Option<HeaderMap>) -> Body {
        let mut frames = Vec::new();
        for chunk in chunks {
            frames.push(Full::new(chunk.clone()).frame().await.unwrap().unwrap());
        }
        let data =
            StreamBody::new(futures::stream::iter(frames.into_iter().map(Ok::<_, tonic::Status>)));
        match trailers {
            Some(trailers) => {
                Body::new(data.with_trailers(core::future::ready(Some(Ok(trailers)))))
            }
            None => Body::new(data),
        }
    }

    fn request(
        body: Body,
        method: &str,
        connection: &Arc<shukuzo_sql::flight::Connection>,
    ) -> http::Request<Body> {
        let mut request = http::Request::builder()
            .method("POST")
            .uri(format!("/arrow.flight.protocol.FlightService/{method}"))
            .header("content-type", "application/grpc")
            .body(body)
            .unwrap();
        let _ = request.extensions_mut().insert(Arc::clone(connection));
        let _ = request.extensions_mut().insert(Some(Arc::clone(connection)));
        request
    }

    #[test]
    fn message_completion_follows_the_prefix_and_payload() {
        for bytes in [&[0, 0, 0, 0, 0][..], &[1, 0, 0, 0, 3, b'a', b'b', b'c'][..]] {
            for split in 0..=bytes.len() {
                let mut message = crate::flight::Message::EMPTY;
                assert_eq!(message.append(&bytes[..split]), split == bytes.len());
                assert!(message.append(&bytes[split..]));
            }
            let mut message = crate::flight::Message::EMPTY;
            for (index, byte) in bytes.iter().enumerate() {
                assert_eq!(message.append(core::slice::from_ref(byte)), index + 1 == bytes.len());
            }
        }
    }

    #[tokio::test]
    async fn message_frames_are_unchanged_and_later_requests_map_none() {
        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let chunks = [
            Bytes::from_static(&[0, 0]),
            Bytes::from_static(&[0, 0, 3, b'a']),
            Bytes::from_static(b"bc"),
            Bytes::from_static(b"later"),
        ];
        let trailers = HeaderMap::from_iter([(
            http::header::HeaderName::from_static("client-trailer"),
            http::HeaderValue::from_static("unchanged"),
        )]);
        for later in [false, true] {
            let input = body(&chunks, if later { None } else { Some(trailers.clone()) }).await;
            let mut body =
                Requests::request(request(input, "GetSchema", &connection)).0.into_body();
            for (index, expected) in chunks.iter().enumerate() {
                let frame = body.frame().await.unwrap().unwrap();
                let data = frame.data_ref().unwrap();
                assert_eq!(data, expected);
                assert_eq!(data.as_ptr(), expected.as_ptr());
                assert_eq!(connection.requested(), later || index >= 2);
                assert_eq!(
                    Arc::strong_count(&connection),
                    if later || index >= 2 { 1 } else { 2 },
                    "the observer drops its connection when the message completes"
                );
            }
            if !later {
                let frame = body.frame().await.unwrap().unwrap();
                assert_eq!(frame.trailers_ref(), Some(&trailers));
            }
            assert!(body.frame().await.is_none());
        }
    }

    #[tokio::test]
    async fn response_completion_marks_at_headers_or_final_trailers() {
        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let chunks = [Bytes::from_static(b"first"), Bytes::from_static(b"last")];
        let trailers = HeaderMap::from_iter([(
            http::header::HeaderName::from_static("grpc-status"),
            http::HeaderValue::from_static("0"),
        )]);
        for later in [false, true] {
            let response = http::Response::builder()
                .header("content-type", "application/grpc")
                .body(body(&chunks, Some(trailers.clone())).await)
                .unwrap();
            let mut response = Requests::response(response, Arc::clone(&connection));
            assert_eq!(response.headers()["content-type"], "application/grpc");
            assert_eq!(connection.requested(), later);
            assert_eq!(Arc::strong_count(&connection), if later { 1 } else { 2 });
            for expected in &chunks {
                let frame = response.body_mut().frame().await.unwrap().unwrap();
                let data = frame.data_ref().unwrap();
                assert_eq!(data, expected);
                assert_eq!(data.as_ptr(), expected.as_ptr());
                assert_eq!(connection.requested(), later);
            }
            let frame = response.body_mut().frame().await.unwrap().unwrap();
            assert_eq!(frame.trailers_ref(), Some(&trailers));
            assert!(connection.requested());
            assert_eq!(Arc::strong_count(&connection), 1);
            assert!(response.body_mut().frame().await.is_none());
        }
        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let response = Requests::response(
            tonic::Status::unimplemented("unsupported").into_http(),
            Arc::clone(&connection),
        );
        assert_eq!(response.headers()["grpc-status"], "12");
        assert!(response.body().is_end_stream());
        assert!(connection.requested());
        assert_eq!(Arc::strong_count(&connection), 1);

        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let mut response = Requests::response(
            http::Response::new(body(&chunks, Some(trailers)).await),
            Arc::clone(&connection),
        );
        assert!(response.body_mut().frame().await.unwrap().unwrap().is_data());
        assert!(!connection.requested());
        drop(response);
        assert!(!connection.requested());
        assert_eq!(Arc::strong_count(&connection), 1);
    }

    #[tokio::test]
    async fn empty_bodies_and_trailers_keep_the_flight_answers() {
        let (_directory, store, _) = crate::tests::closing_store();
        let head = Arc::new(shukuzo_sql::session::Head::new(store));
        let mut plain = arrow_flight::flight_service_server::FlightServiceServer::new(Server::new(
            Arc::clone(&head),
            64 << 20,
            1,
            None,
        ));
        let mut observed = Requests::new(Server::new(head, 64 << 20, 1, None));
        for method in ["GetSchema", "DoPut", "Handshake", "DoExchange"] {
            for trailers in [false, true] {
                let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
                let input = async || {
                    if trailers { body(&[], Some(HeaderMap::new())).await } else { Body::empty() }
                };
                let before = tokio::time::timeout(
                    Duration::from_secs(3),
                    plain.call(request(input().await, method, &connection)),
                )
                .await
                .unwrap()
                .unwrap();
                let after = tokio::time::timeout(
                    Duration::from_secs(3),
                    observed.call(request(input().await, method, &connection)),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(before.status(), after.status());
                assert_eq!(before.headers(), after.headers());
                let before =
                    tokio::time::timeout(Duration::from_secs(3), before.into_body().collect())
                        .await
                        .unwrap()
                        .unwrap();
                let after =
                    tokio::time::timeout(Duration::from_secs(3), after.into_body().collect())
                        .await
                        .unwrap()
                        .unwrap();
                assert_eq!(before.trailers(), after.trailers());
                assert_eq!(before.to_bytes(), after.to_bytes());
                assert!(connection.requested());
            }
        }
    }

    #[tokio::test]
    async fn answered_streams_end_the_first_request_wait_without_reading_messages() {
        let (_directory, store, _) = crate::tests::closing_store();
        let head = Arc::new(shukuzo_sql::session::Head::new(store));
        let mut plain = arrow_flight::flight_service_server::FlightServiceServer::new(Server::new(
            Arc::clone(&head),
            64 << 20,
            1,
            None,
        ));
        let mut observed = Requests::new(Server::new(head, 64 << 20, 1, None));
        for method in ["Handshake", "DoExchange", "Unknown"] {
            let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
            let message = Bytes::from_static(&[0, 0, 0, 0, 0]);
            let before = tokio::time::timeout(
                Duration::from_secs(3),
                plain.call(request(
                    body(core::slice::from_ref(&message), None).await,
                    method,
                    &connection,
                )),
            )
            .await
            .unwrap()
            .unwrap();
            let after = tokio::time::timeout(
                Duration::from_secs(3),
                observed.call(request(body(&[message], None).await, method, &connection)),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(connection.requested());
            assert_eq!(before.status(), after.status());
            assert_eq!(before.headers(), after.headers());
            let before = tokio::time::timeout(Duration::from_secs(3), before.into_body().collect())
                .await
                .unwrap()
                .unwrap();
            let after = tokio::time::timeout(Duration::from_secs(3), after.into_body().collect())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(before.trailers(), after.trailers());
            assert_eq!(before.to_bytes(), after.to_bytes());
            assert!(connection.requested());
        }
    }

    const AGE: Duration = Duration::from_secs(600);

    async fn start(
        server: Server,
        first_request: Duration,
        age: Duration,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            crate::flight::serve(
                vec![listener],
                server,
                first_request,
                age,
                16 << 20,
                shukuzo_store::SeedableRandomState::fixed(),
            )
            .await
            .unwrap();
        });
        (address, task)
    }

    async fn write_frame(socket: &mut TcpStream, kind: u8, flags: u8, stream: u32, bytes: &[u8]) {
        let length = u32::try_from(bytes.len()).unwrap().to_be_bytes();
        let mut header = [0; 9];
        header[..3].copy_from_slice(&length[1..]);
        header[3] = kind;
        header[4] = flags;
        header[5..].copy_from_slice(&stream.to_be_bytes());
        socket.write_all(&header).await.unwrap();
        socket.write_all(bytes).await.unwrap();
    }

    async fn headers(socket: &mut TcpStream, method: &str, stream: u32) {
        let path = format!("/arrow.flight.protocol.FlightService/{method}");
        // reason: HPACK static entries 3, 6, 4, 1 and 31 name POST, http, :path,
        // :authority and content-type; the literal strings use no Huffman coding.
        let mut headers = vec![0x83, 0x86, 0x04, u8::try_from(path.len()).unwrap()];
        headers.extend_from_slice(path.as_bytes());
        headers.extend_from_slice(
            b"\x01\x09localhost\x0f\x10\x10application/grpc\x00\x02te\x08trailers",
        );
        write_frame(socket, 1, 4, stream, &headers).await;
    }

    async fn read_frame(socket: &mut TcpStream) -> io::Result<(u8, u8, Vec<u8>)> {
        let mut header = [0; 9];
        let _ = socket.read_exact(&mut header).await?;
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let mut bytes = vec![0; length];
        let _ = socket.read_exact(&mut bytes).await?;
        Ok((header[3], header[4], bytes))
    }

    async fn acknowledge(socket: &mut TcpStream, kind: u8, flags: u8, bytes: &[u8]) {
        if kind == 4 && flags == 0 {
            write_frame(socket, 4, 1, 0, &[]).await;
        } else if kind == 6 && flags == 0 {
            assert_eq!(bytes.len(), 8);
            write_frame(socket, 6, 1, 0, bytes).await;
        }
    }

    async fn open(address: SocketAddr) -> TcpStream {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await.unwrap();
        write_frame(&mut socket, 4, 0, 0, &[]).await;
        socket
    }

    async fn call<M: prost::Message>(
        socket: &mut TcpStream,
        method: &str,
        stream: u32,
        request: &M,
    ) {
        headers(socket, method, stream).await;
        let mut message = vec![0];
        message.extend_from_slice(&u32::try_from(request.encoded_len()).unwrap().to_be_bytes());
        request.encode(&mut message).unwrap();
        write_frame(socket, 0, 1, stream, &message).await;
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
            let (&[compressed, first, second, third, fourth], rest) =
                bytes.split_first_chunk().unwrap();
            assert_eq!(compressed, 0);
            let length = u32::from_be_bytes([first, second, third, fourth]) as usize;
            let (message, rest) = rest.split_at_checked(length).unwrap();
            decoded.push(M::decode(message).unwrap());
            bytes = rest;
        }
        decoded
    }

    #[tokio::test]
    async fn connection_age_drains_a_query_already_in_flight() {
        const ROWS: usize = 4096;
        const WINDOW: u32 = 4096;
        let (_directory, store, _) = crate::tests::closing_store();
        let server =
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None);
        let age = Duration::from_secs(5);
        assert!(age < crate::sockets::KEEPALIVE);
        let (address, task) = start(server, crate::sockets::FIRST_REQUEST, age).await;
        let mut socket = open(address).await;
        // reason: SETTINGS_INITIAL_WINDOW_SIZE stalls DoGet until the client returns credit.
        let settings = [4_u16.to_be_bytes().as_slice(), &WINDOW.to_be_bytes()].concat();
        write_frame(&mut socket, 4, 0, 0, &settings).await;
        let descriptor = FlightDescriptor::new_cmd(
            CommandStatementQuery {
                query: format!("SELECT i FROM generate_series(1, {ROWS}) AS series(i)"),
                transaction_id: None,
            }
            .as_any()
            .encode_to_vec(),
        );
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
        let data = messages::<FlightData>(&received);
        let batches = FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(
            data.into_iter().map(Ok),
        ));
        let rows = batches
            .try_fold(0_usize, |rows, batch| core::future::ready(Ok(rows + batch.num_rows())))
            .await;
        assert_eq!(rows.unwrap(), ROWS);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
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

    /// HTTP/2 ping exchanges do not complete a Flight request.
    #[tokio::test]
    async fn first_request_deadline_requires_a_complete_message() {
        let (_directory, store, _) = crate::tests::closing_store();
        let first_request = Duration::from_millis(500);
        let (address, task) = start(
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None),
            first_request,
            AGE,
        )
        .await;
        for method in ["GetSchema", "DoPut"] {
            for partial in [false, true] {
                let mut socket = open(address).await;
                headers(&mut socket, method, 1).await;
                if partial {
                    // reason: the uncompressed gRPC message declares twenty bytes but supplies one.
                    write_frame(&mut socket, 0, 0, 1, &[0, 0, 0, 0, 20, 10]).await;
                }
                ping(&mut socket).await;
                closed(&mut socket).await;
            }
        }
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
        let channel = tokio::time::timeout(Duration::from_secs(3), endpoint.connect())
            .await
            .expect("the expired Flight connections kept their places")
            .unwrap();
        let mut client = FlightServiceClient::new(channel);
        let descriptor =
            FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
        let _ = tokio::time::timeout(Duration::from_secs(3), client.get_schema(descriptor))
            .await
            .expect("a new Flight connection was not served")
            .unwrap();
        drop(client);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn first_complete_message_keeps_a_stream_open() {
        let (_directory, store, _) = crate::tests::closing_store();
        let (address, task) = start(
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None),
            Duration::from_millis(500),
            AGE,
        )
        .await;
        for method in ["GetSchema", "DoPut", "ListActions", "Handshake", "DoExchange"] {
            let mut socket = open(address).await;
            headers(&mut socket, method, 1).await;
            let descriptor =
                FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
            let payload = match method {
                "GetSchema" => descriptor.encode_to_vec(),
                "DoPut" => FlightData { flight_descriptor: Some(descriptor), ..Default::default() }
                    .encode_to_vec(),
                "ListActions" | "Handshake" | "DoExchange" => Vec::new(),
                // reason: the loop names exactly these five Flight methods.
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
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn answered_streams_keep_the_connection_for_a_later_request() {
        let (_directory, store, _) = crate::tests::closing_store();
        let server =
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None);
        let descriptor =
            FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
        let mut request = tonic::Request::new(descriptor.clone());
        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let _ = request.extensions_mut().insert(connection);
        let expected = server.get_schema(request).await.unwrap().into_inner();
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
            let answer = tokio::time::timeout(Duration::from_secs(3), async {
                let mut received = Vec::new();
                let mut message = crate::flight::Message::EMPTY;
                loop {
                    let (kind, flags, bytes) = read_frame(&mut socket).await.unwrap();
                    acknowledge(&mut socket, kind, flags, &bytes).await;
                    if kind == 0 {
                        received.extend_from_slice(&bytes);
                        if message.append(&bytes) {
                            assert_eq!(received[0], 0);
                            return arrow_flight::SchemaResult::decode(&received[5..]).unwrap();
                        }
                    }
                }
            })
            .await
            .expect("an answered Flight stream lost its connection's later request");
            assert_eq!(answer, expected);
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn complete_request_keeps_its_connection_and_schema() {
        let (_directory, store, _) = crate::tests::closing_store();
        let first_request = Duration::from_millis(500);
        let server =
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None);
        let descriptor =
            FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
        let mut request = tonic::Request::new(descriptor.clone());
        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let _ = request.extensions_mut().insert(connection);
        let expected = server.get_schema(request).await.unwrap().into_inner();
        let (address, task) = start(server, first_request, AGE).await;
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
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
        drop(client);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    /// The socket's timer expires a ticket with no subsequent request or DoGet.
    #[tokio::test]
    async fn timer_expires_unused_ticket() {
        let (_directory, store, _) = crate::tests::closing_store();
        let server =
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None);
        let connection = Arc::new(shukuzo_sql::flight::Connection::new(16 << 20));
        let descriptor = FlightDescriptor::new_cmd(
            CommandStatementQuery { query: "SELECT 1".into(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        );
        let mut request = tonic::Request::new(descriptor);
        let _ = request.extensions_mut().insert(Arc::clone(&connection));
        let _ = request
            .extensions_mut()
            .insert(shukuzo_sql::flight::Clock::new(|| SystemTime::UNIX_EPOCH));
        let _ = shukuzo_test_utils::wait::completed(
            "the unused ticket is created",
            server.get_flight_info(request),
        )
        .await
        .unwrap();
        let (_, changed) = connection.deadline();
        shukuzo_test_utils::wait::completed(
            "the first ticket deadline is announced",
            changed.notified(),
        )
        .await;
        let notified = changed.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        let mut timer = crate::flight::expire(Arc::downgrade(&connection));
        shukuzo_test_utils::wait::value(
            "the unused ticket expires",
            shukuzo_test_utils::process::PROGRESS,
            || format!("ticket deadline: {:?}", connection.deadline().0),
            async { format!("ticket expiry task ended: {:?}", (&mut timer).await) },
            notified,
        )
        .await;
        assert_eq!(connection.deadline().0, None);
        drop(connection);
        timer.abort();
        assert!(
            shukuzo_test_utils::wait::completed("the expiry task stops", timer)
                .await
                .unwrap_err()
                .is_cancelled()
        );
    }

    async fn client(address: SocketAddr) -> FlightServiceClient<tonic::transport::Channel> {
        let endpoint =
            tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
        let channel = tokio::time::timeout(Duration::from_secs(3), endpoint.connect())
            .await
            .expect("the Flight connection did not open")
            .unwrap();
        FlightServiceClient::new(channel)
    }

    async fn schema(
        client: &mut FlightServiceClient<tonic::transport::Channel>,
    ) -> Result<(), tonic::Status> {
        let descriptor =
            FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec());
        tokio::time::timeout(Duration::from_secs(3), client.get_schema(descriptor))
            .await
            .expect("the Flight call was not answered")
            .map(drop)
    }

    #[tokio::test]
    async fn flight_answers_a_connection_beyond_its_share_with_the_refusal() {
        let (_directory, store, _) = crate::tests::closing_store();
        let (address, task) = start(
            Server::new(Arc::new(shukuzo_sql::session::Head::new(store)), 64 << 20, 1, None),
            Duration::from_millis(500),
            AGE,
        )
        .await;
        let mut held = Vec::new();
        for _ in 0..PEER_CONNECTIONS {
            let mut client = client(address).await;
            schema(&mut client).await.unwrap();
            held.push(client);
        }
        let refused = schema(&mut client(address).await).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
        assert_eq!(refused.message(), crate::flight::refused().message());

        let mut beyond = open(address).await;
        ping(&mut beyond).await;
        closed(&mut beyond).await;

        drop(held.pop());
        shukuzo_test_utils::wait::eventually(
            "the full peer retakes its released place",
            shukuzo_test_utils::process::PROGRESS,
            || String::from("the next connection is refused"),
            core::future::pending(),
            async || match schema(&mut client(address).await).await {
                Ok(()) => true,
                Err(status) => {
                    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
                    false
                }
            },
        )
        .await;
        drop(held);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn flight_refusals_hold_no_place_and_are_bounded() {
        let sockets =
            sockets(crate::sockets::FIRST_REQUEST, shukuzo_store::SeedableRandomState::fixed());
        let places = Arc::new(tokio::sync::Semaphore::new(REFUSALS));
        let (full, other) = (IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V4(Ipv4Addr::from(1)));
        let mut held =
            (0..PEER_CONNECTIONS).map(|_| sockets.admit(&full).unwrap()).collect::<Vec<_>>();
        assert!(sockets.admit(&full).is_none());
        let _other = sockets.admit(&other).unwrap();
        assert!(
            sockets.refusal(&other, &places).is_none(),
            "an address below its share is refused"
        );
        let free = sockets.permits().available_permits();
        let mut refusals =
            (0..REFUSALS).map(|_| sockets.refusal(&full, &places).unwrap()).collect::<Vec<_>>();
        assert_eq!(sockets.permits().available_permits(), free);
        assert!(sockets.refusal(&full, &places).is_none());

        drop(held.pop().unwrap());
        held.push(sockets.admit(&full).unwrap());
        drop(refusals.pop().unwrap());
        refusals.push(sockets.refusal(&full, &places).unwrap());
    }

    #[tokio::test]
    async fn flight_connection_limit_counts_distinct_peer_addresses() {
        let sockets =
            sockets(crate::sockets::FIRST_REQUEST, shukuzo_store::SeedableRandomState::fixed());
        let address = |number| IpAddr::V4(Ipv4Addr::from(number));
        let mut held = (1..=shukuzo_sql::flight::MAX_CONNECTIONS)
            .map(|number| sockets.admit(&address(number as u32)).unwrap())
            .collect::<Vec<_>>();
        let other = address(u32::MAX);
        assert!(sockets.admit(&other).is_none());

        drop(held.pop().unwrap());
        let replacement = sockets.admit(&other).unwrap();
        assert!(sockets.admit(&other).is_none());
        assert!(sockets.admit(&address(1)).is_none());
        drop(replacement);
        held.push(sockets.admit(&address(1)).unwrap());
        assert_eq!(held.len(), shukuzo_sql::flight::MAX_CONNECTIONS);
        assert!(sockets.admit(&other).is_none());

        drop(held);
        let held = (1..=shukuzo_sql::flight::MAX_CONNECTIONS)
            .map(|number| sockets.admit(&address(number as u32)).unwrap())
            .collect::<Vec<_>>();
        assert!(sockets.admit(&other).is_none());
        drop(held);
    }
}
