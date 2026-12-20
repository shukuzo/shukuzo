use core::net::SocketAddr;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll};
use core::time::Duration;
use core::{error, fmt};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use jsonrpsee::core::BoxError;
use substrate_prometheus_endpoint::Registry;
use substrate_prometheus_endpoint::prometheus::{self, Encoder as _, TextEncoder};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinError;

use crate::boundary::wire::MetricsGatherRequest;
use crate::boundary::{BoundaryClient, BoundaryError};
use crate::rpc::concurrency;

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

struct Scrape {
    registry: Registry,
    boundary: BoundaryClient,
    serving: Arc<Semaphore>,
    collecting: Arc<Semaphore>,
}

#[derive(Debug)]
enum ScrapeError {
    Boundary(BoundaryError),
    Encode(prometheus::Error),
    Http(http::Error),
    Join(JoinError),
    OutputsFull,
    Utf8(core::str::Utf8Error),
}

impl fmt::Display for ScrapeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boundary(source) => fmt::Display::fmt(source, f),
            Self::Encode(source) => fmt::Display::fmt(source, f),
            Self::Http(source) => fmt::Display::fmt(source, f),
            Self::Join(source) => fmt::Display::fmt(source, f),
            Self::OutputsFull => f.write_str("Prometheus response channel full"),
            Self::Utf8(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl error::Error for ScrapeError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Boundary(source) => Some(source),
            Self::Encode(source) => Some(source),
            Self::Http(source) => Some(source),
            Self::Join(source) => Some(source),
            Self::OutputsFull => None,
            Self::Utf8(source) => Some(source),
        }
    }
}

impl From<BoundaryError> for ScrapeError {
    fn from(source: BoundaryError) -> Self {
        Self::Boundary(source)
    }
}

impl From<prometheus::Error> for ScrapeError {
    fn from(source: prometheus::Error) -> Self {
        Self::Encode(source)
    }
}

impl From<http::Error> for ScrapeError {
    fn from(source: http::Error) -> Self {
        Self::Http(source)
    }
}

impl From<JoinError> for ScrapeError {
    fn from(source: JoinError) -> Self {
        Self::Join(source)
    }
}

impl From<core::str::Utf8Error> for ScrapeError {
    fn from(source: core::str::Utf8Error) -> Self {
        Self::Utf8(source)
    }
}

fn header_family_name(line: &str) -> Option<&str> {
    let rest = match line.strip_prefix("# HELP ") {
        Some(rest) => Some(rest),
        None => line.strip_prefix("# TYPE "),
    };
    rest.and_then(|value| value.split_ascii_whitespace().next())
}

fn series_key(line: &str) -> Option<&str> {
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let mut in_labels = false;
    let mut in_quotes = false;
    let mut escaped = false;
    for (index, &byte) in line.as_bytes().iter().enumerate() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_quotes = false;
            }
        } else if in_labels {
            if byte == b'"' {
                in_quotes = true;
            } else if byte == b'}' {
                return line.get(..=index);
            }
        } else if byte == b'{' {
            in_labels = true;
        } else if byte.is_ascii_whitespace() {
            return line.get(..index);
        }
    }
    None
}

fn family_sample_lines(
    family: &prometheus::proto::MetricFamily,
    existing_series: &BTreeSet<&str>,
) -> Result<Vec<u8>, ScrapeError> {
    let mut encoded = Vec::new();
    TextEncoder::new().encode(core::slice::from_ref(family), &mut encoded)?;
    let text = core::str::from_utf8(&encoded)?;
    let mut samples = Vec::new();
    for line in text.lines() {
        if let Some(series) = series_key(line)
            && !existing_series.contains(series)
        {
            samples.extend_from_slice(line.as_bytes());
            samples.push(b'\n');
        }
    }
    Ok(samples)
}

fn append_merged_remote(remote: &str, shared: &mut BTreeMap<String, Vec<u8>>, bytes: &mut Vec<u8>) {
    let mut current: Option<&str> = None;
    for line in remote.lines() {
        if let Some(name) = header_family_name(line) {
            if let Some(previous) = current
                && previous != name
                && let Some(extra) = shared.remove(previous)
            {
                bytes.extend_from_slice(&extra);
            }
            current = Some(name);
        }
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
    }
    if let Some(previous) = current
        && let Some(extra) = shared.remove(previous)
    {
        bytes.extend_from_slice(&extra);
    }
}

fn encode_metrics(
    registry: &Registry,
    boundary: &BoundaryClient,
    bytes: &mut Vec<u8>,
) -> Result<(), ScrapeError> {
    let remote_bytes = boundary.call(MetricsGatherRequest)?;
    let remote = core::str::from_utf8(&remote_bytes)?;
    let mut remote_families = BTreeSet::new();
    let mut remote_series = BTreeSet::new();
    for line in remote.lines() {
        if let Some(name) = header_family_name(line) {
            let _ = remote_families.insert(name);
        } else if let Some(series) = series_key(line) {
            let _ = remote_series.insert(series);
        }
    }
    let mut shared: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut local_only = Vec::new();
    for family in registry.gather() {
        if remote_families.contains(family.get_name()) {
            let samples = family_sample_lines(&family, &remote_series)?;
            if !samples.is_empty() {
                shared
                    .entry(String::from(family.get_name()))
                    .or_insert(Vec::new())
                    .extend_from_slice(&samples);
            }
        } else {
            local_only.push(family);
        }
    }
    if !remote.is_empty() {
        append_merged_remote(remote, &mut shared, bytes);
    }
    TextEncoder::new().encode(&local_only, bytes)?;
    Ok(())
}

impl Scrape {
    fn new(registry: Registry, boundary: BoundaryClient, serving: Arc<Semaphore>) -> Self {
        Self { registry, boundary, serving, collecting: Arc::new(Semaphore::new(1)) }
    }

    async fn bytes(
        &self,
        route: Route,
    ) -> Result<(Bytes, Option<OwnedSemaphorePermit>), ScrapeError> {
        let Route::Metrics = route else {
            let _serving_guard = concurrency::owned_permit(&self.serving).await;
            return Ok((Bytes::from_static(b"Not found."), None));
        };
        let collecting = concurrency::owned_permit(&self.collecting).await;
        let serving = concurrency::owned_permit(&self.serving).await;
        let registry = self.registry.clone();
        let boundary = self.boundary.clone();
        crate::blocking::run(move || {
            // reason: a collector panic must unwind into the join and the listener's supervisor.
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            let _serving_guard = serving;
            let mut bytes = Vec::new();
            encode_metrics(&registry, &boundary, &mut bytes)?;
            Ok((Bytes::from(bytes), Some(collecting)))
        })
        .await?
    }
}

pub(crate) fn bind(address: &SocketAddr) -> io::Result<std::net::TcpListener> {
    // reason: a non-optional listener either binds or returns its error.
    Ok(crate::listener::bind(
        "Prometheus",
        "--prometheus-port",
        address,
        crate::listener::Presence::Required,
    )?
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

/// Serves Prometheus metrics over an inherited listener, merging remote node exposition gathered
/// via `MetricsGather` with the serving process's local `registry`.
pub async fn serve_remote(
    listener: std::net::TcpListener,
    registry: Registry,
    boundary: BoundaryClient,
    first_request: Duration,
    serving: Arc<Semaphore>,
) -> Result<(), BoxError> {
    let listener = TcpListener::from_std(listener)?;
    let scrape = Arc::new(Scrape::new(registry, boundary, serving));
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
    let mut accepted = core::pin::pin!(crate::listener::accept(&listener));
    // Bound: one socket or task event at a time until the task manager stops the listener.
    loop {
        tokio::select! {
            (io, _) = accepted.as_mut() => {
                accepted.set(crate::listener::accept(&listener));
                let Some(socket) = sockets.admit() else {
                    continue;
                };
                let progress = Arc::new(Progress::default());
                let io = Socket {
                    io,
                    socket,
                    progress: Arc::clone(&progress),
                    writing: None,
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
                let connection = server
                    .serve_connection_with_upgrades(TokioIo::new(io), service)
                    .into_owned();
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
) -> Result<http::Response<Full<Bytes>>, ScrapeError> {
    let head = request.method() == http::Method::HEAD;
    let route = if request.uri().path() == "/metrics" { Route::Metrics } else { Route::Missing };
    drop(request);
    let output = outputs.try_reserve().map_err(|_full| ScrapeError::OutputsFull)?;
    let mut response = http::Response::builder();
    match route {
        Route::Metrics => {
            response =
                response.header(http::header::CONTENT_TYPE, TextEncoder::new().format_type());
        }
        Route::Missing => response = response.status(http::StatusCode::NOT_FOUND),
    }
    let (bytes, collecting) = scrape.bytes(route).await?;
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
        Bytes::from_owner(Output { bytes, held, collecting })
    };
    Ok(response.body(Full::new(bytes))?)
}

/// Hyper retains DATA while awaiting stream capacity, so completion follows the last byte owner.
struct Output {
    bytes: Bytes,
    #[expect(dead_code, reason = "the drop signals hyper finished holding the response bytes")]
    held: oneshot::Sender<()>,
    #[expect(
        dead_code,
        reason = "the drop releases the collection permit after the response bytes"
    )]
    collecting: Option<OwnedSemaphorePermit>,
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
        if self.socket.poll_expired(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Prometheus input deadline",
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
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
