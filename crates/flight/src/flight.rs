//! Flight SQL connections, request deadlines and HTTP/2 streams.

use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::VecDeque;
use std::io;
use std::sync::{self, Arc};

use arrow_flight::flight_service_server::FlightServiceServer;
use futures::{StreamExt as _, stream};
use hyper::body::{Bytes, Frame};
use shukuzo_node::{listener, sockets};
use shukuzo_sql::flight::{self, Server};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::Service;
use tonic::server::NamedService;
use tonic::transport::server::Connected;

/// Concurrent HTTP/2 streams per Flight connection.
const STREAMS: usize = 64;
/// The refusal when a stream does not fit the shared input budget.
const INPUT_FULL: &str = "Flight input memory is full";

struct Connection {
    inputs: Arc<Semaphore>,
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's tasks set the flag while the timer reads it"
    )]
    requested: AtomicBool,
}

impl Connection {
    fn new(inputs: Arc<Semaphore>) -> Self {
        Self {
            inputs,
            #[expect(
                clippy::disallowed_types,
                reason = "the flag that the `requested` field declares"
            )]
            requested: AtomicBool::new(false),
        }
    }

    fn request(&self) {
        // reason: the flag publishes only itself; the reader acts on the flag alone.
        self.requested.store(true, Ordering::Release);
    }

    fn requested(&self) -> bool {
        // reason: pairs with the store in `request`; no other memory depends on the flag.
        self.requested.load(Ordering::Acquire)
    }
}

/// Accepts the next connection on any of `listeners`, of which there is at least one.
async fn accept(listeners: &[TcpListener]) -> TcpStream {
    // Bound: each pass consumes one accepted connection.
    loop {
        let ((socket, _), ..) = futures::future::select_all(
            listeners.iter().map(|listener| Box::pin(listener::accept(listener))),
        )
        .await;
        // reason: tonic's own incoming sets this, and small request-response frames need it;
        // a connection whose socket refuses it is dropped like any other per-connection failure.
        match socket.set_nodelay(true) {
            Ok(()) => return socket,
            Err(error) => {
                let cause: &dyn core::error::Error = &error;
                tracing::debug!(error = cause, "TCP_NODELAY failed, connection dropped");
            }
        }
    }
}

struct Socket {
    io: TcpStream,
    connection: Arc<Connection>,
    outputs: Arc<Outputs>,
    deadline: Pin<Box<Sleep>>,
    #[expect(dead_code, reason = "the socket returns its connection memory on drop")]
    memory: OwnedSemaphorePermit,
}

#[derive(Clone)]
struct Requests {
    service: FlightServiceServer<Server>,
    first_request: Duration,
}

#[clippy::has_significant_drop]
struct Charge {
    connection: Arc<Connection>,
    #[expect(
        clippy::disallowed_types,
        reason = "the request grows the count the last owner returns"
    )]
    bytes: AtomicUsize,
}

impl Charge {
    fn grow(&self, bytes: usize) -> Result<(), Status> {
        let count = u32::try_from(bytes).expect("a Flight request fits in u32");
        let Ok(permit) = self.connection.inputs.try_acquire_many(count) else {
            return Err(Status::resource_exhausted(INPUT_FULL));
        };
        permit.forget();
        // reason: the count publishes no other memory.
        let _ = self.bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.connection.inputs.add_permits(*self.bytes.get_mut());
    }
}

struct Input {
    body: Body,
    memory: Arc<Charge>,
    deadline: Pin<Box<Sleep>>,
    first_request: Duration,
}

struct Piece {
    data: Box<[u8]>,
    #[expect(dead_code, reason = "HTTP/2 keeps the stream charged until it drops the last piece")]
    memory: Arc<Charge>,
}

// plainstyle-allow(banned-trait-impl): `bytes::Bytes::from_owner` requires `AsRef<[u8]>` on the piece that holds the charge.
impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

struct Answer {
    body: Body,
    remaining: Bytes,
}

struct Blocked {
    key: usize,
    until: Instant,
    answer: Answer,
}

const _: () = assert!(
    size_of::<Blocked>() == size_of::<usize>() + size_of::<Instant>() + size_of::<Answer>(),
    "a queued answer has no padding between its key, deadline and contents"
);

#[derive(Default)]
struct Pending {
    blocked: VecDeque<Blocked>,
    idle: Option<Waker>,
}

#[derive(Default)]
struct Outputs {
    #[expect(
        clippy::disallowed_types,
        reason = "the socket can take an answer while hyper waits for stream credit"
    )]
    pending: sync::Mutex<Pending>,
}

impl Outputs {
    fn lock(&self) -> sync::MutexGuard<'_, Pending> {
        match self.pending.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn park(&self, key: usize, answer: Answer) {
        let wake = {
            let mut pending_guard = self.lock();
            let until = Instant::now() + sockets::KEEPALIVE_TIMEOUT;
            pending_guard.blocked.push_back(Blocked { key, until, answer });
            pending_guard.idle.take()
        };
        if let Some(waker) = wake {
            waker.wake();
        }
    }

    fn take(&self, key: usize) -> Option<Answer> {
        let mut pending_guard = self.lock();
        let blocked = &mut pending_guard.blocked;
        let index = blocked.iter().rposition(|entry| entry.key == key)?;
        Some(blocked.remove(index)?.answer)
    }
}

#[clippy::has_significant_drop]
struct Output {
    active: Option<Answer>,
    outputs: Arc<Outputs>,
    memory: Arc<Charge>,
}

impl Output {
    // The stream owns its charge until hyper drops it, even after its answer expires.
    fn key(&self) -> usize {
        Arc::as_ptr(&self.memory).addr()
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if self.active.is_none() {
            let _ = self.outputs.take(self.key());
        }
    }
}

impl hyper::body::Body for Input {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(Status::deadline_exceeded(format!(
                "Flight request was not complete after {} seconds.",
                self.first_request.as_secs_f64()
            )))));
        }
        let Some(frame) = core::task::ready!(Pin::new(&mut self.body).poll_frame(cx)) else {
            return Poll::Ready(None);
        };
        let frame = frame?;
        if let Some(data) = frame.data_ref() {
            // reason: only this request grows the charge. Trailers follow all DATA.
            let held = self.memory.bytes.load(Ordering::Relaxed);
            if held + data.len() > STREAM_BYTES + flight::MAX_MESSAGE_BYTES {
                return Poll::Ready(Some(Err(flight::request_too_large())));
            }
            self.memory.grow(data.len())?;
        } else if let Some(trailers) = frame.trailers_ref() {
            // h2 0.4.20 frame/headers.rs:1032-1040 counts each decoded field.
            let bytes = trailers.iter().map(|(name, value)| name.as_str().len() + value.len() + 32);
            self.memory.grow(bytes.sum())?;
        }
        Poll::Ready(Some(Ok(frame)))
    }
}

impl hyper::body::Body for Output {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = &mut *self;
        if this.active.is_none() {
            this.active = this.outputs.take(this.key());
        }
        let Some(answer) = &mut this.active else {
            let status = Status::deadline_exceeded(format!(
                "The client took no more than {WINDOW} bytes of this result in {} seconds, so the node ended it.",
                sockets::KEEPALIVE_TIMEOUT.as_secs()
            ));
            let mut trailers = http::HeaderMap::new();
            status.add_header(&mut trailers)?;
            return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
        };
        if answer.remaining.is_empty() {
            let Some(frame) = core::task::ready!(Pin::new(&mut answer.body).poll_frame(cx)) else {
                return Poll::Ready(None);
            };
            match frame?.into_data() {
                Ok(data) => answer.remaining = data,
                Err(frame) => return Poll::Ready(Some(Ok(frame))),
            }
        }
        let data = answer.remaining.split_to(WINDOW.min(answer.remaining.len()));
        // A queued piece must not keep a whole encoded batch alive after the statement ends.
        let data = Bytes::from_owner(Piece {
            data: Box::from(data.as_ref()),
            memory: Arc::clone(&this.memory),
        });
        let parked = this.active.take().expect("the active answer supplied the data");
        this.outputs.park(this.key(), parked);
        Poll::Ready(Some(Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.active.as_ref().is_some_and(|answer| answer.body.is_end_stream())
    }
}

impl Requests {
    fn new(server: Server, first_request: Duration) -> Self {
        Self {
            service: FlightServiceServer::new(server)
                .max_decoding_message_size(flight::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(flight::MAX_RESULT_BYTES),
            first_request,
        }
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
        let (connection, outputs) = req
            .extensions_mut()
            .remove::<<Socket as Connected>::ConnectInfo>()
            .expect("the Flight socket attaches its connection");
        connection.request();
        let charge = Charge {
            connection,
            #[expect(
                clippy::disallowed_types,
                reason = "the count that the `bytes` field declares"
            )]
            bytes: AtomicUsize::new(0),
        };
        if let Err(status) = charge.grow(STREAM_BYTES) {
            return Box::pin(core::future::ready(Ok(status.into_http())));
        }
        let memory = Arc::new(charge);
        let request = req.map(|body| Input {
            body,
            memory: Arc::clone(&memory),
            deadline: Box::pin(tokio::time::sleep(self.first_request)),
            first_request: self.first_request,
        });
        let response = self.service.call(request);
        Box::pin(async move {
            let response = response.await?;
            Ok(response.map(|body| {
                Body::new(Output {
                    active: Some(Answer { body, remaining: Bytes::new() }),
                    outputs,
                    memory,
                })
            }))
        })
    }
}

/// Serves Flight on `listeners` until the transport fails.
///
/// A connection has `first_request` to start a request. Each stream has that long to send its
/// request body. At `age`, the HTTP/2 connection drains its active streams before closing. Dropping
/// `DoGet` drops its query, as does waiting for stream credit for [`sockets::KEEPALIVE_TIMEOUT`].
///
/// # Errors
///
/// Returns the transport error if the server fails.
pub async fn serve(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    age: Duration,
    input_bytes: usize,
) -> Result<(), tonic::transport::Error> {
    let inputs = Arc::new(Semaphore::new(input_bytes));
    let incoming = stream::unfold(listeners, move |listeners| {
        let inputs = Arc::clone(&inputs);
        async move {
            let socket = admitted(&listeners, &inputs, first_request).await;
            Some((Ok::<_, io::Error>(socket), listeners))
        }
    });
    let streams = u32::try_from(STREAMS).expect("the HTTP/2 stream limit fits in u32");
    let window = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
    let headers = u32::try_from(HEADER_LIST).expect("the header list limit fits in u32");
    let builder = tonic::transport::Server::builder()
        .max_connection_age(age)
        .max_concurrent_streams(streams)
        .initial_connection_window_size(window)
        .initial_stream_window_size(window)
        .http2_max_header_list_size(headers);
    builder
        .http2_keepalive_interval(Some(sockets::KEEPALIVE))
        .http2_keepalive_timeout(Some(sockets::KEEPALIVE_TIMEOUT))
        .add_service(Requests::new(server, first_request))
        .serve_with_incoming(incoming.boxed())
        .await
}

/// Hyper 1.11.1 proto/h2/server.rs:39,75,142. Tonic exposes no send buffer setting.
pub const SEND_BUFFER_BYTES: usize = 400 << 10;
// Hyper body/incoming.rs:242 returns connection and stream credit as DATA is polled.
const WINDOW: usize = 65_535;
// h2 0.4.20 codec/framed_read.rs:193 limits each decoded header list.
const HEADER_LIST: usize = 8 << 10;
// Tonic 0.14.9 codec/mod.rs:50, decode.rs:161 and encode.rs:70.
const CODEC_BYTES: usize = 8 << 10;
// The request and response share one charge with Arc's strong and weak counts.
const CHARGE_BYTES: usize = size_of::<Charge>() + 2 * size_of::<usize>();
// Hyper waits with one piece while HTTP/2 drains the previous one.
const PIECE_BYTES: usize = 2 * WINDOW;
const STREAM_BYTES: usize = 2 * CODEC_BYTES
    + HEADER_LIST
    + size_of::<Input>()
    + size_of::<Output>()
    + size_of::<Sleep>()
    + CHARGE_BYTES
    + PIECE_BYTES;

// tokio-util 0.7.16 framed_impl.rs:25,51 and h2 0.4.20 framed_write.rs:67,96.
const READ_BUFFER: usize = 8 << 10;
const WRITE_BUFFER: usize = 16 << 10;
// h2 hpack/decoder.rs:161,367 and hpack/encoder.rs:227.
const DECODE_BUFFER: usize = 4 << 10;
const HEADER_TABLE: usize = 4 << 10;
// The queue retains room for its peak even after those streams have ended.
const OUTPUT_BYTES: usize =
    size_of::<Outputs>() + 2 * size_of::<usize>() + STREAMS * size_of::<Blocked>();
const CONNECTION_BYTES: usize = WINDOW
    + READ_BUFFER
    + WRITE_BUFFER
    + DECODE_BUFFER
    + 2 * HEADER_TABLE
    + OUTPUT_BYTES
    + size_of::<Socket>()
    + size_of::<Connection>()
    + size_of::<Sleep>();

async fn admitted(
    listeners: &[TcpListener],
    inputs: &Arc<Semaphore>,
    first_request: Duration,
) -> Socket {
    let bytes = u32::try_from(CONNECTION_BYTES).expect("connection memory fits in u32");
    let memory = Arc::clone(inputs)
        .acquire_many_owned(bytes)
        .await
        .expect("the server keeps its input budget open");
    let io = accept(listeners).await;
    Socket {
        io,
        connection: Arc::new(Connection::new(Arc::clone(inputs))),
        outputs: Arc::default(),
        deadline: Box::pin(tokio::time::sleep(first_request)),
        memory,
    }
}

impl Connected for Socket {
    type ConnectInfo = (Arc<Connection>, Arc<Outputs>);

    fn connect_info(&self) -> Self::ConnectInfo {
        (Arc::clone(&self.connection), Arc::clone(&self.outputs))
    }
}

impl Socket {
    fn poll_output(&mut self, cx: &mut Context<'_>) {
        let mut pending_guard = self.outputs.lock();
        // Bound: each pass removes an expired answer or waits for the oldest of STREAMS.
        while let Some(first) = pending_guard.blocked.front() {
            let until = first.until;
            // An earlier wake is harmless when the reader has already taken that piece.
            if self.deadline.deadline() <= until && self.deadline.as_mut().poll(cx).is_pending() {
                return;
            }
            if until > Instant::now() {
                self.deadline.as_mut().reset(until);
            } else {
                let expired = pending_guard.blocked.pop_front();
                drop(pending_guard);
                drop(expired);
                pending_guard = self.outputs.lock();
            }
        }
        let _ = pending_guard.idle.get_or_insert_with(|| cx.waker().clone());
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.connection.requested() && self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "no Flight request before the first-request deadline",
            )));
        }
        self.poll_output(cx);
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_output(cx);
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_output(cx);
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_output(cx);
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::sync::Arc;

    use arrow_flight::Empty;
    use bytes::Bytes;
    use futures::StreamExt as _;
    use http::HeaderMap;
    use http_body_util::{BodyExt as _, Full, StreamBody};
    use hyper::body::Frame;
    use prost::Message as _;
    use shukuzo_node::sockets;
    use shukuzo_sql::boundary::ReadGate;
    use shukuzo_sql::flight::{self, DeclarationKey, Server};
    use shukuzo_store::Store;
    use shukuzo_test_support::{runtime, spec};
    use shukuzo_workers::pool::{Limits, Supervisor};
    use tokio::net::{TcpListener, TcpStream};
    use tonic::body::Body;
    use tonic::codegen::Service as _;

    use crate::flight::{Connection, Outputs, Requests};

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

    fn idle_server(store: Arc<Store>) -> (Server, Supervisor<DeclarationKey>) {
        let cpus = core::num::NonZeroUsize::MIN;
        let limits = Limits {
            query_memory: 2 << 30,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes: flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 1,
        };
        let key = flight::declaration_key(&store).unwrap();
        let (pool, supervisor) = shukuzo_workers::pool::channel(&limits, key).unwrap();
        let server =
            Server::new(store, pool, ReadGate::new(cpus), tokio::runtime::Handle::current(), None);
        (server, supervisor)
    }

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

    fn request(body: Body, method: &str, connection: &Arc<Connection>) -> http::Request<Body> {
        let mut request = http::Request::builder()
            .method("POST")
            .uri(format!("/arrow.flight.protocol.FlightService/{method}"))
            .header("content-type", "application/grpc")
            .body(body)
            .unwrap();
        let _ =
            request.extensions_mut().insert((Arc::clone(connection), Arc::<Outputs>::default()));
        request
    }

    #[tokio::test]
    async fn empty_bodies_and_trailers_keep_the_flight_answers() {
        let (_directory, store) = store();
        let (plain_server, _sup_a) = idle_server(Arc::clone(&store));
        let (obs_server, _sup_b) = idle_server(store);
        let mut plain = arrow_flight::flight_service_server::FlightServiceServer::new(plain_server);
        let mut observed = Requests::new(obs_server, sockets::FIRST_REQUEST);
        let methods = &["GetSchema", "DoPut", "Handshake", "DoExchange"][..];
        let message = [Bytes::from_static(&[0, 0, 0, 0, 0])];
        for (methods, chunks, trailers) in [
            (methods, &[][..], false),
            (methods, &[][..], true),
            (&["Handshake", "DoExchange", "Unknown"][..], &message[..], false),
        ] {
            for &method in methods {
                let connection =
                    Arc::new(Connection::new(Arc::new(tokio::sync::Semaphore::new(16 << 20))));
                let input = async || {
                    if chunks.is_empty() && !trailers {
                        Body::empty()
                    } else {
                        body(chunks, trailers.then(HeaderMap::new)).await
                    }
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
                if !chunks.is_empty() {
                    assert!(connection.requested());
                }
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
    async fn accept_waits_for_connection_memory() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let listeners = [listener];
        let inputs = Arc::new(tokio::sync::Semaphore::new(crate::flight::CONNECTION_BYTES));
        let first = TcpStream::connect(address).await.unwrap();
        let held = crate::flight::admitted(&listeners, &inputs, sockets::FIRST_REQUEST).await;
        let second = TcpStream::connect(address).await.unwrap();
        let next = crate::flight::admitted(&listeners, &inputs, sockets::FIRST_REQUEST);
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        drop(held);
        let accepted =
            shukuzo_test_utils::wait::completed("the queued socket is admitted", next).await;
        assert_eq!(accepted.io.peer_addr().unwrap(), second.local_addr().unwrap());
        drop(first);
    }

    #[tokio::test]
    async fn partial_bodies_share_input_memory_until_the_deadline() {
        let (_directory, store) = store();
        let (server, _supervisor) = idle_server(store);
        let mut service = Requests::new(server, Duration::from_millis(500));
        let stream = crate::flight::STREAM_BYTES;
        let prefix = Bytes::from_static(&[0, 0, 64, 0, 0]);
        let data = Bytes::from(vec![0; 8192]);
        let budget = 3 * (stream + prefix.len()) + 2 * data.len();
        let inputs = Arc::new(tokio::sync::Semaphore::new(budget));
        let connection = Arc::new(Connection::new(Arc::clone(&inputs)));
        let mut partial = |method| {
            let frames = futures::stream::iter([prefix.clone(), data.clone()])
                .map(|bytes| Ok::<_, tonic::Status>(Frame::data(bytes)))
                .chain(futures::stream::pending());
            service.call(request(Body::new(StreamBody::new(frames)), method, &connection))
        };
        let mut schema = partial("GetSchema");
        let mut upload = partial("DoPut");
        assert!(futures::poll!(&mut schema).is_pending());
        assert!(futures::poll!(&mut upload).is_pending());
        assert_eq!(inputs.available_permits(), stream + prefix.len());
        let refused = partial("GetSchema").await.unwrap();
        assert_eq!(refused.headers()["grpc-status"], "8");
        assert_eq!(
            tonic::Status::from_header_map(refused.headers()).unwrap().message(),
            "Flight input memory is full"
        );
        assert_eq!(inputs.available_permits(), stream + prefix.len());
        for parked in [schema, upload] {
            let response = parked.await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "4");
        }
        assert_eq!(inputs.available_permits(), budget);
        let empty = Empty {};
        let mut message = vec![0];
        message.extend_from_slice(&u32::try_from(empty.encoded_len()).unwrap().to_be_bytes());
        empty.encode(&mut message).unwrap();
        let mut trailers = HeaderMap::new();
        let _ = trailers.insert("x-id", "abc".parse().unwrap());
        let input = body(&[Bytes::from(message)], Some(trailers)).await;
        let answer = service.call(request(input, "ListActions", &connection)).await.unwrap();
        let available = budget
            - stream
            - empty.encoded_len()
            - tonic::codec::HEADER_SIZE
            - ("x-id".len() + "abc".len() + 32);
        assert_eq!(inputs.available_permits(), available);
        let result = answer.into_body().collect().await.unwrap();
        assert_eq!(result.trailers().unwrap()["grpc-status"], "0");
        assert_eq!(inputs.available_permits(), available);
        drop(result);
        assert_eq!(inputs.available_permits(), budget);
    }
}
