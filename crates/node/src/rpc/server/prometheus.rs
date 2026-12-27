use core::error::Error;
use core::net::SocketAddr;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll};
use core::time::Duration;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, Shared, WeakShared};
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _, TryFutureExt as _};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use jsonrpsee::core::BoxError;
use parking_lot::Mutex;
use shukuzo_core::memory::Budget;
use substrate_prometheus_endpoint::Registry;
use substrate_prometheus_endpoint::prometheus::{Encoder as _, TextEncoder};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};

use crate::boundary::BoundaryClient;
use crate::boundary::wire::MetricsGatherRequest;
use crate::listener::{self, CleanClose, SendCap};
use crate::rpc::concurrency;
use crate::rpc::server::connection::ChargedChunk;

/// Scrapers hold their places between requests; excess sockets close before HTTP parsing.
const MAX_CONNECTIONS: usize = 64;
/// HTTP/2 requests per admitted socket, including requests waiting to scrape.
const STREAMS: u16 = 64;

#[cfg(test)]
mod tests;

/// What a request path asks for.
#[derive(Clone, Copy)]
enum Route {
    Metrics,
    Missing,
}

/// The metrics as text, or why there are none.
type Collecting = BoxFuture<'static, Result<Bytes, Arc<dyn Error + Send + Sync>>>;

struct Scrape {
    registry: Registry,
    boundary: BoundaryClient,
    root: Arc<Budget>,
    serving: Arc<Semaphore>,
    collecting: Arc<Semaphore>,
    /// The latest snapshot, while a request waits for it.
    snapshot: Mutex<Option<WeakShared<Collecting>>>,
}

fn encode_metrics(registry: &Registry, boundary: &BoundaryClient) -> Result<Vec<u8>, BoxError> {
    let mut bytes = boundary.call(MetricsGatherRequest)?;
    TextEncoder::new().encode(&registry.gather(), &mut bytes)?;
    Ok(bytes)
}

impl Scrape {
    fn new(
        registry: Registry,
        boundary: BoundaryClient,
        root: Arc<Budget>,
        serving: Arc<Semaphore>,
    ) -> Self {
        let collecting = Arc::new(Semaphore::new(1));
        Self { registry, boundary, root, serving, collecting, snapshot: Mutex::new(None) }
    }

    async fn bytes(&self, route: Route) -> Result<Bytes, BoxError> {
        let Route::Metrics = route else { return Ok(Bytes::from_static(b"Not found.")) };
        let snapshot = self.snapshot();
        Ok(snapshot.await?)
    }

    /// The snapshot being collected, or a new one.
    fn snapshot(&self) -> Shared<Collecting> {
        let mut latest = self.snapshot.lock();
        if let Some(snapshot) = latest.as_ref().and_then(WeakShared::upgrade)
            && snapshot.peek().is_none()
        {
            return snapshot;
        }
        let collected = collect(
            self.registry.clone(),
            self.boundary.clone(),
            Arc::clone(&self.root),
            Arc::clone(&self.serving),
            Arc::clone(&self.collecting),
        );
        let snapshot = collected.map_err(Arc::from).boxed().shared();
        *latest = snapshot.downgrade();
        snapshot
    }
}

/// Collects the metrics, whose text stays charged until its last reader has it.
async fn collect(
    registry: Registry,
    boundary: BoundaryClient,
    root: Arc<Budget>,
    serving: Arc<Semaphore>,
    collecting: Arc<Semaphore>,
) -> Result<Bytes, BoxError> {
    let collecting = concurrency::owned_permit(&collecting).await;
    let serving = serving.acquire().await;
    let mut bytes = crate::blocking::run(move || {
        // reason: a collector panic must unwind into the join and the listener's supervisor.
        let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
        let _collecting_guard = collecting;
        let _serving_guard = serving;
        encode_metrics(&registry, &boundary)
    })
    .await??;
    if bytes.capacity() > bytes.len().saturating_add(64 << 10) {
        bytes.shrink_to_fit();
    }
    let charge = tokio::time::timeout(
        crate::sockets::KEEPALIVE_TIMEOUT,
        root.charge_wait(bytes.capacity().saturating_add(size_of::<ChargedChunk>())),
    )
    .await??;
    Ok(Bytes::from_owner(ChargedChunk { bytes, charge }))
}

pub(crate) fn bind(address: &SocketAddr) -> io::Result<std::net::TcpListener> {
    // reason: a non-optional listener either binds or returns its error.
    Ok(listener::bind("Prometheus", "--prometheus-port", address, listener::Presence::Required)?
        .expect("a non-optional listener yields a socket"))
}

/// Hyper's stream futures arrive at their listener, which polls and drops all of them itself.
#[derive(Clone)]
struct Executor(mpsc::Sender<BoxFuture<'static, ()>>);

impl<F: Future + Send + 'static> hyper::rt::Executor<F> for Executor
where
    F::Output: Send,
{
    fn execute(&self, fut: F) {
        // reason: dropping a stream future cancels its stream when the listener has stopped or
        // its bounded control capacity is full.
        self.0
            .try_send(
                async move {
                    let _ = fut.await;
                }
                .boxed(),
            )
            .unwrap_or(());
    }
}

/// Runs one connection until it ends or one of its outputs misses its deadline.
async fn drive<Connection: Future<Output = Result<(), BoxError>>>(
    connection: Connection,
    mut waiting: mpsc::Receiver<tokio::time::Timeout<oneshot::Receiver<()>>>,
) {
    tokio::pin!(connection);
    let mut streams = FuturesUnordered::new();
    // Bound: one output starts or ends a wait until timeout or connection close.
    loop {
        tokio::select! {
            ended = &mut connection => {
                if let Err(error) = ended {
                    tracing::debug!(target: "prometheus", "Prometheus connection ended: {error}");
                }
                break;
            }
            Some(output) = waiting.recv(), if streams.len() < usize::from(STREAMS) => streams.push(output),
            Some(ended) = streams.next() => {
                if ended.is_err() {
                    tracing::debug!(target: "prometheus", "Prometheus connection ended: output deadline");
                    break;
                }
            }
        }
    }
}

/// Serves the node's metrics followed by the serving process's local registry.
pub async fn serve_remote(
    listener: std::net::TcpListener,
    registry: Registry,
    boundary: BoundaryClient,
    root: Arc<Budget>,
    first_request: Duration,
    serving: Arc<Semaphore>,
) -> Result<(), BoxError> {
    let listener = TcpListener::from_std(listener)?;
    let scrape = Arc::new(Scrape::new(registry, boundary, root, serving));
    let sockets = crate::sockets::Sockets::new(MAX_CONNECTIONS, first_request);
    let (sender, mut receiver) = mpsc::channel(MAX_CONNECTIONS * usize::from(STREAMS));
    let mut server = hyper_util::server::conn::auto::Builder::new(Executor(sender));
    let _ = server.http1().timer(TokioTimer::new()).header_read_timeout(first_request);
    let _ = server
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(u32::from(STREAMS))
        .keep_alive_interval(crate::sockets::KEEPALIVE)
        .keep_alive_timeout(crate::sockets::KEEPALIVE_TIMEOUT);
    let mut tasks = FuturesUnordered::new();
    // reason: keep the accept retry delay while the listener services other connections.
    let mut accepted = core::pin::pin!(listener::accept_with(
        &listener,
        SendCap::Buffer(listener::SOCKET_BUFFER_BYTES),
    ));
    // Bound: one socket or task event at a time until the task manager stops the listener.
    loop {
        tokio::select! {
            (io, _) = accepted.as_mut() => {
                accepted.set(listener::accept_with(
                    &listener,
                    SendCap::Buffer(listener::SOCKET_BUFFER_BYTES),
                ));
                let Some(socket) = sockets.admit() else {
                    continue;
                };
                let progress = Arc::new(Progress::default());
                let io = Socket {
                    io,
                    socket,
                    progress: Arc::clone(&progress),
                    writing: None,
                    closing: CleanClose::default(),
                };
                let scrape = Arc::clone(&scrape);
                let (outputs, waiting) = mpsc::channel(usize::from(STREAMS));
                let service = hyper::service::service_fn(move |request: http::Request<Incoming>| {
                    let active = progress.request(request.version());
                    let answer = answer(request, Arc::clone(&scrape), outputs.clone());
                    async move {
                        let _active_guard = active;
                        answer.await
                    }
                });
                let connection = server.serve_connection(TokioIo::new(io), service).into_owned();
                tasks.push(drive(connection, waiting).boxed());
            }
            Some(task) = receiver.recv() => tasks.push(task),
            Some(()) = tasks.next() => {}
        }
    }
}

async fn answer(
    request: http::Request<Incoming>,
    scrape: Arc<Scrape>,
    outputs: mpsc::Sender<tokio::time::Timeout<oneshot::Receiver<()>>>,
) -> Result<http::Response<Full<Bytes>>, BoxError> {
    let head = request.method() == http::Method::HEAD;
    let route = if request.uri().path() == "/metrics" { Route::Metrics } else { Route::Missing };
    drop(request);
    let output = outputs
        .try_reserve()
        .map_err(|_full| BoxError::from("Prometheus response channel full"))?;
    let mut response = http::Response::builder();
    match route {
        Route::Metrics => {
            response =
                response.header(http::header::CONTENT_TYPE, TextEncoder::new().format_type());
        }
        Route::Missing => response = response.status(http::StatusCode::NOT_FOUND),
    }
    let bytes = scrape.bytes(route).await?;
    let bytes = if head {
        // reason: HTTP/2 forbids DATA for HEAD, while Content-Length describes the GET body.
        response = response.header(http::header::CONTENT_LENGTH, bytes.len());
        Bytes::new()
    } else {
        bytes
    };
    let bytes = if bytes.is_empty() {
        bytes
    } else {
        let (held, released) = oneshot::channel();
        output.send(tokio::time::timeout(crate::sockets::KEEPALIVE_TIMEOUT, released));
        Bytes::from_owner(Output { bytes, held })
    };
    Ok(response.body(Full::new(bytes))?)
}

/// Hyper retains DATA while awaiting stream capacity, so completion follows the last byte owner.
struct Output {
    bytes: Bytes,
    #[expect(dead_code, reason = "the drop signals hyper finished holding the response bytes")]
    held: oneshot::Sender<()>,
}

// plainstyle-allow(banned-trait-impl): `bytes::Bytes::from_owner` takes the output as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for Output {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Default)]
struct Progress {
    #[expect(
        clippy::disallowed_types,
        reason = "hyper's tasks set the flag while the socket reads it"
    )]
    requested: AtomicBool,
    #[expect(
        clippy::disallowed_types,
        reason = "hyper's tasks set the flag while the socket reads it"
    )]
    http2: AtomicBool,
    #[expect(
        clippy::disallowed_types,
        reason = "request guards count while the socket reads the count"
    )]
    active: AtomicUsize,
}

impl Progress {
    fn request(
        self: &Arc<Self>,
        version: http::Version,
    ) -> sp_core::defer::DeferGuard<impl FnOnce() + Send + 'static + use<>> {
        // reason: the flag is read alone; no other memory depends on it.
        self.http2.store(version == http::Version::HTTP_2, Ordering::Relaxed);
        // reason: the socket that swaps the flag sees the request that set it.
        self.requested.store(true, Ordering::Release);
        // reason: the count orders the flag stores before the zero check of the flush.
        let _ = self.active.fetch_add(1, Ordering::AcqRel);
        let progress = Arc::clone(self);
        sp_core::defer::DeferGuard::new(move || {
            // reason: the decrement publishes the finished request to the flush that reads zero.
            let _ = progress.active.fetch_sub(1, Ordering::AcqRel);
        })
    }
}

struct Socket {
    io: TcpStream,
    socket: crate::sockets::Socket,
    progress: Arc<Progress>,
    writing: Option<Pin<Box<tokio::time::Sleep>>>,
    closing: CleanClose,
}

impl Socket {
    fn requested(&mut self) {
        // reason: the swap takes the request flag and sees what the request wrote before setting it.
        if self.progress.requested.swap(false, Ordering::AcqRel) {
            self.socket.requested();
        }
    }

    fn poll_writing(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let deadline = self
            .writing
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(crate::sockets::KEEPALIVE_TIMEOUT)));
        if deadline.as_mut().poll(cx).is_ready() {
            // plainstyle-allow(io-error-constructor): moving this into `AsyncWrite` would repeat it in three methods.
            Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, "Prometheus output deadline")))
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.requested();
        let this = self.as_mut().get_mut();
        if this.socket.poll_expired(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Prometheus input deadline",
            )));
        }
        Pin::new(&mut this.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        std::task::ready!(self.poll_writing(cx))?;
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        std::task::ready!(self.poll_writing(cx))?;
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(self.poll_writing(cx))?;
        std::task::ready!(Pin::new(&mut self.io).poll_flush(cx))?;
        self.writing = None;
        self.requested();
        // reason: the protocol flag stands alone; the count read sees the finished requests' writes.
        if !self.progress.http2.load(Ordering::Relaxed)
            && self.progress.active.load(Ordering::Acquire) == 0
        {
            self.socket.waiting();
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        this.closing.poll(&mut this.io, crate::sockets::KEEPALIVE_TIMEOUT, cx)
    }
}
