use bytes::Bytes;
use core::net::SocketAddr;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll};
use core::time::Duration;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use jsonrpsee::core::BoxError;
use std::io;
use std::sync::Arc;
use substrate_prometheus_endpoint::prometheus::{Encoder as _, TextEncoder};
use substrate_prometheus_endpoint::{Error, Registry};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// Scrapers hold their places between requests; excess sockets close before HTTP parsing.
const MAX_CONNECTIONS: usize = 64;
/// HTTP/2 requests per admitted socket, including requests waiting to scrape.
const STREAMS: u16 = 64;
#[expect(
    clippy::as_conversions,
    reason = "const fn: `From` is not callable in a constant, and usize is at least 16 bits wide"
)]
const TASKS: usize = MAX_CONNECTIONS * STREAMS as usize;

#[cfg(test)]
mod tests;

/// The registry and its listening socket, bound before the store opens.
pub(crate) struct Bound {
    listener: TcpListener,
    registry: Registry,
}

/// What a request path asks for.
#[derive(Clone, Copy)]
enum Route {
    Metrics,
    Missing,
}

struct Scrape {
    registry: Registry,
    serving: Arc<Semaphore>,
    collecting: Arc<Semaphore>,
}

impl Scrape {
    fn new(registry: Registry, serving: Arc<Semaphore>) -> Self {
        Self { registry, serving, collecting: Arc::new(Semaphore::new(1)) }
    }

    async fn bytes(&self, route: Route) -> Result<(Bytes, Option<OwnedSemaphorePermit>), Error> {
        let Route::Metrics = route else {
            let _serving_guard =
                Arc::clone(&self.serving).acquire_owned().await.map_err(io::Error::other)?;
            return Ok((Bytes::from_static(b"Not found."), None));
        };
        let collecting =
            Arc::clone(&self.collecting).acquire_owned().await.map_err(io::Error::other)?;
        let serving = Arc::clone(&self.serving).acquire_owned().await.map_err(io::Error::other)?;
        let registry = self.registry.clone();
        crate::blocking::run(move || {
            // reason: a collector panic must unwind into the join and the listener's supervisor.
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            let _serving_guard = serving;
            let mut bytes = Vec::new();
            TextEncoder::new().encode(&registry.gather(), &mut bytes).map_err(io::Error::other)?;
            Ok((Bytes::from(bytes), Some(collecting)))
        })
        .await
        .map_err(io::Error::other)?
    }
}

pub(crate) fn bind(address: &SocketAddr, registry: Registry) -> io::Result<Bound> {
    // reason: a non-optional listener either binds or returns its error.
    let listener =
        crate::listener::listen("Prometheus", address, crate::listener::Presence::Required)?
            .expect("a non-optional listener yields a socket");
    Ok(Bound { listener, registry })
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
async fn drive(
    connection: impl Future<Output = Result<(), BoxError>>,
    mut waiting: mpsc::Receiver<tokio::time::Timeout<oneshot::Receiver<()>>>,
) {
    tokio::pin!(connection);
    let mut streams = FuturesUnordered::new();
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

impl Bound {
    /// The address the listener took, which is where a port of 0 resolved.
    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub(crate) async fn serve(
        self,
        first_request: Duration,
        serving: Arc<Semaphore>,
        hasher: shukuzo_store::SeedableRandomState,
    ) -> Result<(), BoxError> {
        let bound = self.local_addr()?;
        let scrape = Arc::new(Scrape::new(self.registry, serving));
        let sockets =
            crate::sockets::Sockets::new(MAX_CONNECTIONS, MAX_CONNECTIONS, first_request, hasher);
        let (sender, mut receiver) = mpsc::channel(TASKS);
        let mut server = hyper_util::server::conn::auto::Builder::new(Executor(sender));
        let _ = server.http1().timer(TokioTimer::new()).header_read_timeout(first_request);
        let _ = server
            .http2()
            .timer(TokioTimer::new())
            .max_concurrent_streams(u32::from(STREAMS))
            .keep_alive_interval(crate::sockets::KEEPALIVE)
            .keep_alive_timeout(crate::sockets::KEEPALIVE_TIMEOUT);
        let mut tasks = FuturesUnordered::new();
        tracing::info!(target: "prometheus", "Prometheus exporter started at {} with at most {MAX_CONNECTIONS} open sockets and one scrape at a time; incomplete HTTP input closes after {first_request:?}", bound);
        // reason: keep the accept retry delay while the listener services other connections.
        let mut accepted = core::pin::pin!(crate::listener::accept(&self.listener));
        loop {
            tokio::select! {
                (io, address) = accepted.as_mut() => {
                    accepted.set(crate::listener::accept(&self.listener));
                    let Some(socket) = sockets.admit(&address.ip()) else {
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
}

async fn answer(
    request: http::Request<Incoming>,
    scrape: Arc<Scrape>,
    outputs: mpsc::Sender<tokio::time::Timeout<oneshot::Receiver<()>>>,
) -> Result<http::Response<Full<Bytes>>, Error> {
    let head = request.method() == http::Method::HEAD;
    let route = if request.uri().path() == "/metrics" { Route::Metrics } else { Route::Missing };
    drop(request);
    let output = outputs.try_reserve().map_err(io::Error::other)?;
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
        Bytes::from_owner(Output { bytes, _held: held, _collecting: collecting })
    };
    Ok(response.body(Full::new(bytes))?)
}

/// Hyper retains DATA while awaiting stream capacity, so completion follows the last byte owner.
struct Output {
    bytes: Bytes,
    _held: oneshot::Sender<()>,
    _collecting: Option<OwnedSemaphorePermit>,
}

// claim(banned-trait-impl): `Bytes::from_owner` accepts only an `AsRef<[u8]>` owner.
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
