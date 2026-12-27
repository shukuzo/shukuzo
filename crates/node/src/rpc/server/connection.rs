//! One accepted connection, served by one task on one serving thread: HTTP/1.1 requests read,
//! answered and written in order until the connection closes or upgrades to a WebSocket. A
//! deferred call owns its body while the connection receives bounded next input. Every answer
//! outside JSON-RPC is the one the SDK's layers give
//! (`sc-rpc-server` `lib.rs:239-262`: host filter, health proxy, CORS, then jsonrpsee).

use crate::rpc::concurrency;
use crate::rpc::server::call::{self, Calls};
use crate::rpc::server::framing::{
    self, Body, BodyRefusal, Ended, HeadRefusal, HostFilter, Method, Path, Pending, Version,
};
use crate::rpc::server::input::{self, Buffer};
use crate::rpc::server::metrics::Limiter;
use crate::rpc::server::{Budgets, CorsHeaders, Endpoint, Shared};
use crate::sockets::idle::Parking;
#[expect(
    clippy::disallowed_types,
    reason = "`Calls` keeps its extensions in a `RefCell`, which is built here"
)]
use core::cell::RefCell;
use core::convert::Infallible;
use core::net::SocketAddr;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::VecDeque;
use std::io::IoSlice;
use std::sync::Arc;

use jsonrpsee::Extensions;
use jsonrpsee::core::server::{ConnectionId, MethodResponse, Methods};
use jsonrpsee::types::error::ErrorCode;
use jsonrpsee::types::{ErrorObject, Id, Response, ResponseSuccess};
use sc_rpc_api::system::helpers::Health;
use shukuzo_core::memory::{Budget, Charge};
use tokio::net::TcpStream;
use tokio::sync::watch;

/// Queued output past which a connection writes before it answers more.
pub(crate) const WRITE_BYTES: usize = 64 * 1024;
/// Minimum sustained transfer rate (16 KiB/s) required to keep extending a body or output deadline
/// past the first `KEEPALIVE_TIMEOUT` window.
pub(crate) const MIN_DRAIN_BYTES_PER_SEC: usize = 16 << 10;
/// Minimum retained chunk queue capacity before shrinking an empty `Output`.
const MIN_QUEUE_CAPACITY: usize = 16;
/// The most chunks one vectored write hands the kernel.
const SLICES: usize = 16;
/// An HTTP answer's body up to this length is copied behind its head, so the answers to the
/// requests of one read leave in one write; a longer one is queued as it is, never copied.
const COPIED_BYTES: usize = 8192;
/// The room `Output::bytes` keeps for one answer's head and a small body.
const ANSWER_BYTES: usize = 512;
/// The most bytes of a WebSocket frame header a server writes: two, and an eight-byte length.
const MAX_HEADER_BYTES: usize = 10;
/// The SDK's health proxy call (`middleware/node_health.rs:36`).
const HEALTH_CALL: &[u8] = br#"{"jsonrpc":"2.0","method":"system_health","id":0}"#;
const JSON: &[u8] = b"application/json; charset=utf-8";
const TEXT: &[u8] = b"text/plain";
/// tower-http's default `Vary` (`cors/vary.rs`), one value, as its header line.
pub(crate) const VARY: &[u8] =
    b"vary: origin, access-control-request-method, access-control-request-headers\r\n";

/// Whether a transfer that started at `started` and has moved `bytes` keeps pace with
/// `MIN_DRAIN_BYTES_PER_SEC` after the initial `KEEPALIVE_TIMEOUT` grace window.
pub(crate) fn keeps_pace(started: tokio::time::Instant, bytes: usize) -> bool {
    let elapsed = started.elapsed();
    if elapsed < crate::sockets::KEEPALIVE_TIMEOUT {
        return true;
    }
    let required = elapsed
        .as_millis()
        .saturating_mul(u128::try_from(MIN_DRAIN_BYTES_PER_SEC).unwrap_or(u128::MAX))
        / 1_000;
    u128::try_from(bytes).unwrap_or(u128::MAX) >= required
}

/// Unlocks `SO_RCVBUF` to `UNLOCKED_RECV_BUFFER_BYTES` against `root` when not already unlocked.
pub(crate) fn unlock_recv(stream: &TcpStream, root: &Arc<Budget>, slot: &mut Option<Charge>) {
    if slot.is_some() {
        return;
    }
    let Some(charge) = root.charge_spare(crate::listener::UNLOCKED_RECV_BUFFER_BYTES) else {
        return;
    };
    if crate::listener::unlock_recv_buffer(stream).is_ok() {
        *slot = Some(charge);
    }
}

/// Restores `SO_RCVBUF` to `SOCKET_BUFFER_BYTES` and releases any unlocked receive-buffer credit.
pub(crate) fn pin_recv(stream: &TcpStream, slot: &mut Option<Charge>) {
    if slot.take().is_some() {
        drop(crate::listener::pin_recv_buffer(stream));
    }
}

/// Owned bytes paired with a direct root `Budget` charge; field order frees bytes before charge.
pub(crate) struct ChargedChunk {
    pub bytes: Vec<u8>,
    #[expect(dead_code, reason = "dropping the charge returns queued bytes to the root budget")]
    pub charge: Charge,
}

// plainstyle-allow(banned-trait-impl): `bytes::Bytes::from_owner` takes the chunk as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for ChargedChunk {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// One piece of queued output: a WebSocket frame header kept inline, or owned bytes moved in
/// whole, a response string never copied.
pub(crate) enum Chunk {
    Header { bytes: [u8; MAX_HEADER_BYTES], length: u8 },
    Bytes(Vec<u8>),
    Owned(bytes::Bytes),
}

impl Chunk {
    pub(crate) const fn charged_metadata() -> usize {
        size_of::<ChargedChunk>()
    }

    pub(crate) fn charged(bytes: Vec<u8>, charge: Charge) -> Self {
        Self::Owned(bytes::Bytes::from_owner(ChargedChunk { bytes, charge }))
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Header { bytes, length } => bytes
                .get(..usize::from(*length))
                .expect("a frame header's length is at most its ten bytes"),
            Self::Bytes(bytes) => bytes,
            Self::Owned(bytes) => bytes,
        }
    }
}

const _: () = assert!(
    size_of::<Chunk>() <= 5 * size_of::<usize>(),
    "a queued chunk is at most five words: the owned bytes and their tag",
);

impl From<Vec<u8>> for Chunk {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<bytes::Bytes> for Chunk {
    fn from(bytes: bytes::Bytes) -> Self {
        Self::Owned(bytes)
    }
}

/// Output waiting for the socket, in order: queued chunks, then the bytes written in place.
#[derive(Default)]
pub(crate) struct Output {
    chunks: VecDeque<Chunk>,
    /// Bytes written after the last chunk, queued as one chunk before anything else.
    open: Vec<u8>,
    /// Bytes of the first chunk already written.
    written: usize,
    /// The first chunk continues a frame whose header is written.
    continues: bool,
    queued: usize,
    sent: crate::listener::Sent,
}

impl Output {
    /// Nothing queued on a connection whose answers `budget` holds.
    pub(crate) fn new(budget: &Arc<Budget>) -> Self {
        Self { sent: crate::listener::Sent::new(budget), ..Self::default() }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.chunks.is_empty() && self.open.is_empty()
    }

    /// At least `WRITE_BYTES` wait for the socket.
    pub(crate) fn full(&self) -> bool {
        self.pending() >= WRITE_BYTES
    }

    pub(crate) fn pending(&self) -> usize {
        self.queued + self.open.len()
    }

    pub(crate) fn push(&mut self, chunk: Chunk) {
        self.close();
        let length = chunk.as_slice().len();
        if length > 0 {
            self.queued += length;
            self.chunks.push_back(chunk);
        }
    }

    /// The bytes written in place after everything queued, with room for one answer.
    pub(crate) fn bytes(&mut self) -> &mut Vec<u8> {
        self.open.reserve(ANSWER_BYTES);
        &mut self.open
    }

    /// Writes what the socket takes without waiting.
    pub(crate) fn write(&mut self, stream: &TcpStream) -> std::io::Result<()> {
        self.write_pending(stream).map(drop)
    }

    /// Writes what the socket takes and returns the number of bytes still queued.
    pub(crate) fn write_pending(&mut self, stream: &TcpStream) -> std::io::Result<usize> {
        self.close();
        // Bound: each write drains queued bytes or returns on a stall or error.
        while !self.chunks.is_empty() {
            let mut slices = [IoSlice::new(&[]); SLICES];
            let mut count = 0;
            // reason: the `SLICES` slots bound the loop on purpose; later chunks wait for the next pass.
            for (index, (slot, chunk)) in slices.iter_mut().zip(&self.chunks).enumerate() {
                let bytes = chunk.as_slice();
                *slot = IoSlice::new(if index == 0 {
                    bytes
                        .get(self.written..)
                        .expect("the bytes written stay within the first chunk")
                } else {
                    bytes
                });
                count += 1;
            }
            let ready =
                slices.get(..count).expect("the loop fills at most as many slices as exist");
            let mut wrote = match stream.try_write_vectored(ready) {
                // plainstyle-allow(io-error-constructor): a new variant would need mapping back to `WriteZero`.
                Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::WriteZero)),
                Ok(wrote) => wrote,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    return Ok(self.queued);
                }
                Err(error) => return Err(error),
            };
            self.queued -= wrote;
            self.sent.wrote(stream, wrote);
            // Bound: each pass removes a written chunk or ends at a partial write.
            while wrote > 0 {
                // reason: the kernel wrote no more than the slices held.
                let first = self.chunks.front().expect("written bytes were queued");
                let left = first.as_slice().len() - self.written;
                if wrote >= left {
                    wrote -= left;
                    self.written = 0;
                    self.continues = matches!(
                        self.chunks.pop_front(),
                        Some(Chunk::Header { bytes: _, length: _ })
                    );
                } else {
                    self.written += wrote;
                    wrote = 0;
                }
            }
        }
        if self.chunks.is_empty() && self.chunks.capacity() > MIN_QUEUE_CAPACITY {
            self.chunks = VecDeque::new();
        }
        Ok(0)
    }

    /// Follows what the kernel keeps of the answers while nothing is written.
    pub(crate) async fn settled(&mut self, stream: &TcpStream) -> Infallible {
        core::future::poll_fn(|context| self.sent.poll_settled(stream, context)).await
    }

    /// Writes everything queued, then follows what the kernel keeps of the answers.
    pub(crate) async fn flush_then_settle(
        &mut self,
        stream: &TcpStream,
    ) -> std::io::Result<Infallible> {
        self.flush(stream).await?;
        match self.settled(stream).await {}
    }

    /// Drops what is queued but the chunk whose writing has begun: one frame, or the whole
    /// frames answered in place together.
    pub(crate) fn abandon(&mut self) {
        self.open = Vec::new();
        let begun = if self.written > 0 || self.continues {
            match self.chunks.front() {
                Some(Chunk::Header { bytes: _, length: _ }) => 2,
                Some(Chunk::Bytes(_) | Chunk::Owned(_)) => 1,
                None => 0,
            }
        } else {
            0
        };
        self.chunks.truncate(begun);
        if self.chunks.is_empty() && self.chunks.capacity() > MIN_QUEUE_CAPACITY {
            self.chunks = VecDeque::new();
        }
        self.queued =
            self.chunks.iter().map(|chunk| chunk.as_slice().len()).sum::<usize>() - self.written;
    }

    /// Writes everything queued while the client drains at least `MIN_DRAIN_BYTES_PER_SEC`
    /// after the first `KEEPALIVE_TIMEOUT` window; fails on stall or timeout.
    pub(crate) async fn flush(&mut self, stream: &TcpStream) -> std::io::Result<()> {
        let started = tokio::time::Instant::now();
        let mut total: usize = 0;
        let mut deadline = started + crate::sockets::KEEPALIVE_TIMEOUT;
        // Bound: each write drains bytes or keeps the same stall deadline until timeout.
        while !self.is_empty() {
            let Ok(ready) = tokio::time::timeout_at(deadline, stream.writable()).await else {
                // plainstyle-allow(io-error-constructor): a new variant would need mapping back to `TimedOut`.
                return Err(std::io::Error::from(std::io::ErrorKind::TimedOut));
            };
            ready?;
            let before = self.pending();
            self.write(stream)?;
            let wrote = before - self.pending();
            if wrote > 0 {
                total = total.saturating_add(wrote);
                if keeps_pace(started, total) {
                    deadline = tokio::time::Instant::now() + crate::sockets::KEEPALIVE_TIMEOUT;
                }
            }
        }
        Ok(())
    }

    /// Queues the bytes written in place as one chunk.
    fn close(&mut self) {
        if !self.open.is_empty() {
            self.queued += self.open.len();
            self.chunks.push_back(Chunk::Bytes(core::mem::take(&mut self.open)));
        }
    }
}

/// The open-connection count of the serving thread a connection runs on, released at its end.
#[clippy::has_significant_drop]
#[expect(
    clippy::disallowed_types,
    reason = "every connection of the thread updates the one count its accept loop reads"
)]
pub(crate) struct Open(pub Arc<AtomicUsize>);

impl Open {
    #[expect(
        clippy::disallowed_types,
        reason = "the acceptor gives the connection a guard on the thread's open count"
    )]
    pub(crate) fn new(count: &Arc<AtomicUsize>) -> Self {
        let open = Self(Arc::clone(count));
        // reason: the count is a statistic; no other memory is published through it.
        let _ = open.0.fetch_add(1, Ordering::Relaxed);
        open
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        // reason: the count is a statistic; no other memory is published through it.
        let _ = self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One accepted connection's socket and buffers, and what it answers from.
///
/// Field order unregisters the idle connection and releases its socket permit before EOF.
#[clippy::has_significant_drop]
pub(crate) struct Connection {
    pub read: Buffer,
    pub output: Output,
    pub endpoint: Arc<Endpoint>,
    pub shared: Arc<Shared>,
    pub methods: Arc<Methods>,
    pub peer: SocketAddr,
    pub stop: watch::Receiver<bool>,
    pub parking: Parking,
    /// The socket's place, taken at accept, and its first-request deadline.
    pub socket: crate::sockets::Socket,
    pub stream: TcpStream,
    #[expect(
        dead_code,
        reason = "the drop returns the connection's place in its thread's open count"
    )]
    pub open: Open,
}

/// What follows one answered request.
enum Next {
    Request,
    Close,
    /// Stalled, aborted, or peer-dropped request: close immediately without `clean_close` (`RST`).
    Abort,
    /// The handshake succeeded: what follows the request's end is a WebSocket's.
    Upgrade(#[expect(dead_code, reason = "it proves that the request left the buffer")] Ended),
}

impl Next {
    fn after(ended: &Ended) -> Self {
        if ended.keep_alive() { Self::Request } else { Self::Close }
    }
}

/// A JSON-RPC answer: a response, or an invalid body.
enum Answer {
    Response(Option<call::Reply>),
    /// The body is neither a single call nor a batch.
    Invalid,
}

/// Outcome of an in-flight HTTP call while watching for stop, flush stall, or peer close.
#[derive(Debug, PartialEq, Eq)]
enum InFlight<T> {
    Answered(T),
    PeerClosed,
    Aborted,
}

/// How the client's bytes arrived.
enum Filled {
    More,
    /// Clean EOF at a request boundary.
    Closed,
    /// Timeout, socket error, stop, flush stall, or mid-request EOF.
    Aborted,
}

impl Connection {
    /// The connection's calls, built once: its extensions, admission and limits.
    #[expect(
        clippy::disallowed_types,
        reason = "builds the `RefCell` of the extensions that `Calls` declares"
    )]
    pub(crate) fn calls(
        &self,
        id: ConnectionId,
        subscriptions: Option<call::Subscriptions>,
        paused: Option<watch::Receiver<bool>>,
    ) -> Calls {
        let connection = concurrency::Connection::new(
            Arc::clone(&self.shared.pool),
            self.endpoint.message_buffer,
        )
        .with_pause(paused);
        let mut extensions = Extensions::new();
        let _ = extensions.insert(self.endpoint.deny_unsafe);
        let _ = extensions.insert(id);
        let _ = extensions.insert(crate::rpc::eth::filters::Owner {
            maximum: crate::cast::widen_u32_to_usize(self.endpoint.max_subscriptions),
            budget: Arc::clone(&self.shared.eth_filters),
        });
        let _ = extensions.insert(connection.clone());
        let transport = if subscriptions.is_some() {
            crate::rpc::server::metrics::Transport::Ws
        } else {
            crate::rpc::server::metrics::Transport::Http
        };
        Calls {
            methods: Arc::clone(&self.methods),
            entries: Arc::clone(&self.shared.entries),
            extensions: RefCell::new(extensions),
            connection,
            width: self.shared.width,
            answers: Arc::clone(&self.shared.budget.root),
            pool_exempt: Arc::clone(&self.shared.pool_exempt),
            id,
            max_response: self.endpoint.max_response,
            batch: self.endpoint.batch,
            subscriptions,
            node: self.shared.node.clone(),
            metrics: self.shared.metrics.clone(),
            transport,
        }
    }

    /// Writes queued output unless it stalls (`Output::flush`): whether it was written.
    pub(crate) async fn flushed(&mut self) -> bool {
        let written = tokio::select! {
            biased;
            _ = self.stop.wait_for(|stopped| *stopped) => false,
            written = self.output.flush(&self.stream) => written.is_ok(),
        };
        if !written {
            self.output = Output::default();
        }
        written
    }

    /// Serves HTTP requests until the connection closes or upgrades.
    pub(crate) async fn serve(mut self) {
        // reason: the id only tells connections apart; no other memory is published through it.
        let id = ConnectionId(self.shared.connections.fetch_add(1, Ordering::Relaxed));
        let calls = self.calls(id, None, None);
        // Every request of the connection and its WebSocket draw on one limiter.
        let limiter = self.endpoint.rate_limit.map(|limit| Box::new(Limiter::per_minute(limit)));
        let mut clean = false;
        // Bound: read or serve one request at a time until close, stop or upgrade.
        loop {
            if self.read.bytes().is_empty() {
                self.read = Buffer::default();
            }
            let maximum = self.endpoint.input_limit();
            if self.read.needs_admission() && !self.admitted(self.read.http_credit(maximum)).await {
                break;
            }
            let filter = if self.endpoint.hosts { HostFilter::On } else { HostFilter::Off };
            let pending = match framing::head(self.read.bytes_mut(), filter) {
                Ok(Some(pending)) => pending,
                Ok(None) => match self.fill(maximum, self.read.http_credit(maximum)).await {
                    Filled::More => continue,
                    Filled::Closed => {
                        clean = true;
                        break;
                    }
                    Filled::Aborted => break,
                },
                Err(refusal) => {
                    self.refuse(refusal);
                    clean = true;
                    break;
                }
            };
            // A skipped body may need one more immediate read.
            let capacity = self.read.next_capacity(maximum);
            if !self.admitted(input::completion_for(pending.header_bytes, capacity)).await {
                break;
            }
            let limited = limiter.is_some() && self.endpoint.limits(&pending.head, &self.peer);
            let applied = limiter.as_deref().filter(|_| limited);
            let next = self.request(pending, &calls, applied).await;
            if self.read.bytes().is_empty() && !matches!(&next, Next::Upgrade(_)) {
                self.read = Buffer::default();
            }
            match next {
                Next::Request if self.output.full() => {
                    if !self.flushed().await {
                        return;
                    }
                }
                Next::Request => {}
                Next::Close => {
                    self.read = Buffer::default();
                    clean = true;
                    break;
                }
                Next::Abort => {
                    self.read = Buffer::default();
                    return;
                }
                Next::Upgrade(_) => {
                    drop(calls);
                    return self.serve_websocket(id, limiter.filter(|_| limited)).await;
                }
            }
        }
        if clean {
            self.finish_clean().await;
        }
    }

    /// Serves the WebSocket of an answered handshake.
    async fn serve_websocket(mut self, id: ConnectionId, limiter: Option<Box<Limiter>>) {
        if self.admitted(self.read.upgrade_credit()).await {
            // reason: the session is a task of its own, so an idle WebSocket holds no HTTP
            // connection's task beside its own.
            let session = crate::rpc::server::websocket::serve(self, id, limiter);
            drop(tokio::task::spawn_local(session));
        }
    }

    async fn finish_clean(&mut self) {
        if !self.flushed().await || *self.stop.borrow() {
            return;
        }
        tokio::select! {
            biased;
            _ = self.stop.wait_for(|stopped| *stopped) => {}
            never = self.output.settled(&self.stream) => match never {},
            () = crate::listener::clean_close(
                &self.stream,
                crate::sockets::KEEPALIVE_TIMEOUT,
            ) => {}
        }
    }

    /// Writes what is queued, then waits for more request bytes; `Closed` on clean EOF at a
    /// request boundary, `Aborted` on socket error, stop, flush stall, or input deadline.
    #[expect(
        clippy::disallowed_types,
        reason = "the receive future sets the flag through a shared reference while this task reads it"
    )]
    async fn fill(&mut self, maximum: usize, allowance: usize) -> Filled {
        if !self.flushed().await {
            return Filled::Aborted;
        }
        // reason: idle keep-alive sockets own no request buffer. A partial request still
        // has a deadline once its input reaches the buffer.
        if !self.read.bytes().is_empty() {
            self.socket.waiting();
        }
        let waiting = self.socket.is_waiting();
        let paused = core::cell::Cell::new(false);
        let received = self.read.receive(
            &self.stream,
            input::Room { maximum, credit: allowance },
            &mut [],
            &self.shared.budget,
            &paused,
            |cx| {
                if waiting {
                    input::ready(&self.stream, cx)
                } else {
                    self.parking.poll_ready(
                        self.shared.sockets.idle(),
                        &self.peer,
                        &self.stream,
                        cx,
                    )
                }
            },
        );
        tokio::select! {
            biased;
            _ = self.stop.wait_for(|stopped| *stopped) => Filled::Aborted,
            () = self.socket.expired() => Filled::Aborted,
            never = self.output.settled(&self.stream) => match never {},
            read = received => match read {
                Ok(1..) => Filled::More,
                Ok(0) if self.read.bytes().is_empty() && !self.parking.evicted() => Filled::Closed,
                Ok(0) | Err(_) => Filled::Aborted,
            },
        }
    }

    /// Drain queued output before waiting for credit under the input deadline.
    #[expect(
        clippy::disallowed_types,
        reason = "the admit future sets the flag through a shared reference while this task reads it"
    )]
    async fn admitted(&mut self, allowance: usize) -> bool {
        if self.read.admitted(allowance) {
            return true;
        }
        if !self.flushed().await {
            return false;
        }
        if self.read.needs_admission()
            && framing::Queued::default()
                .end(self.read.bytes(), self.endpoint.input_limit())
                .is_some_and(|end| end <= self.read.bytes().len())
        {
            // A complete queued request is waiting for allocation authority, not its sender.
            self.socket.requested();
        } else {
            self.socket.waiting();
        }
        let paused = core::cell::Cell::new(false);
        tokio::select! {
            biased;
            _ = self.stop.wait_for(|stopped| *stopped) => false,
            () = self.socket.expired() => false,
            never = self.output.settled(&self.stream) => match never {},
            admitted = self.read.admit(&self.shared.budget,
                allowance, &paused) => admitted.is_ok(),
        }
    }

    /// The answer to a head hyper refuses, after which the connection closes.
    fn refuse(&mut self, refusal: HeadRefusal) {
        let status = match refusal {
            HeadRefusal::Head => http::StatusCode::BAD_REQUEST,
            HeadRefusal::HeadTooLarge => http::StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            HeadRefusal::TargetTooLong => http::StatusCode::URI_TOO_LONG,
        };
        let output = self.output.bytes();
        framing::status(output, status, Version::Http11);
        framing::end(output, Some("close"), Some(0));
    }

    /// Answers one request whose head is read, in the SDK's layer order.
    async fn request(
        &mut self,
        mut pending: Pending,
        calls: &Calls,
        limiter: Option<&Limiter>,
    ) -> Next {
        let endpoint = Arc::clone(&self.endpoint);
        if endpoint.hosts
            && let Some(next) = self.host_refusal(&mut pending)
        {
            return next;
        }
        if pending.head.path != Path::Rpc {
            return self.health(pending, calls, limiter).await;
        }
        if pending.head.method == Some(Method::Options) {
            let next = Next::after(&self.skip(&mut pending));
            let output = self.output.bytes();
            framing::status(output, http::StatusCode::OK, pending.head.version);
            endpoint.cors(&pending.head, output, CorsHeaders::Preflight);
            framing::end(output, connection(&pending.head, &next), Some(0));
            return next;
        }
        if let Some(upgrade) = pending.upgrade.take() {
            if !endpoint.upgrades(&pending.head) {
                return self.origin_refusal(&mut pending);
            }
            return self.upgrade(&mut pending, &upgrade);
        }
        if let Some(next) = self.unsupported(&mut pending) {
            return next;
        }
        let body = match self.request_body(&mut pending).await {
            Ok(body) => body,
            Err(next) => return next,
        };
        self.socket.requested();
        let next = if pending.head.keep_alive { Next::Request } else { Next::Close };
        let answer = match self.answered(&mut pending, &body, calls, limiter).await {
            InFlight::Answered(answer) => answer,
            InFlight::PeerClosed => return Next::Close,
            InFlight::Aborted => return Next::Abort,
        };
        match answer {
            Answer::Invalid => self.json(
                &pending,
                http::StatusCode::BAD_REQUEST,
                Chunk::from(parse_error().into_bytes()),
                next,
            ),
            Answer::Response(answer) => {
                let reply = match answer {
                    Some(answer) => answer.into_bytes(),
                    None => bytes::Bytes::new(),
                };
                self.json(&pending, http::StatusCode::OK, Chunk::from(reply), next)
            }
        }
    }

    /// The answer to a request whose Host the endpoint refuses; `None` when it is allowed.
    fn host_refusal(&mut self, pending: &mut Pending) -> Option<Next> {
        let (status, content_type, body) = match authority(&pending.head) {
            None => (http::StatusCode::BAD_REQUEST, JSON, parse_error().into_bytes()),
            Some(authority) if !self.endpoint.allows(&authority) => (
                http::StatusCode::FORBIDDEN,
                TEXT,
                Vec::from(b"Provided Host header is not whitelisted.\n"),
            ),
            Some(_) => return None,
        };
        // reason: hyper names no connection state answering an upgrade request it does
        // not switch (rig, `WebSocket upgrade from a refused Host`).
        let upgrade = pending.upgrade.is_some();
        let next = Next::after(&self.skip(pending));
        let connection = if upgrade { None } else { connection(&pending.head, &next) };
        let output = self.output.bytes();
        framing::status(output, status, pending.head.version);
        framing::header(output, "content-type", content_type);
        framing::end(output, connection, Some(body.len()));
        self.send(pending, Chunk::from(body));
        Some(next)
    }

    /// The answer to an upgrade request whose Origin the endpoint refuses.
    fn origin_refusal(&mut self, pending: &mut Pending) -> Next {
        let next = Next::after(&self.skip(pending));
        let body = b"Provided Origin is not allowed.\n";
        let output = self.output.bytes();
        framing::status(output, http::StatusCode::FORBIDDEN, pending.head.version);
        framing::header(output, "content-type", TEXT);
        framing::end(output, None, Some(body.len()));
        self.send(pending, Chunk::from(Vec::from(body)));
        next
    }

    /// The answer to a request that is not a JSON POST; `None` for one.
    fn unsupported(&mut self, pending: &mut Pending) -> Option<Next> {
        let (status, body): (_, &[u8]) = match (pending.head.method, pending.head.json) {
            (Some(Method::Post), true) => return None,
            (Some(Method::Post), false) => (
                http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
                b"Supplied content type is not allowed. Content-Type: application/json is required\n",
            ),
            (Some(Method::Get | Method::Head | Method::Options) | None, _) => (
                http::StatusCode::METHOD_NOT_ALLOWED,
                b"Used HTTP Method is not allowed. POST is required\n",
            ),
        };
        let next = Next::after(&self.skip(pending));
        Some(self.plain(pending, status, body, next))
    }

    /// The body of a POST request, or the next step where it is refused or the client ended.
    async fn request_body(&mut self, pending: &mut Pending) -> Result<Body, Next> {
        if pending.continue_owed {
            pending.continue_owed = false;
            self.output.bytes().extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
        }
        match self.body(pending).await {
            Ok(Some(body)) => Ok(body),
            Ok(None) => Err(Next::Abort),
            Err(BodyRefusal::TooLarge) => {
                let max =
                    u32::try_from(self.endpoint.max_body).expect("the request bound is a u32");
                let answer = MethodResponse::error(
                    Id::Null,
                    jsonrpsee::types::error::reject_too_big_request(max),
                );
                Err(self.json(
                    pending,
                    http::StatusCode::PAYLOAD_TOO_LARGE,
                    Chunk::from(answer.into_result().into_bytes()),
                    Next::Close,
                ))
            }
            Err(BodyRefusal::Body) => {
                let answer =
                    MethodResponse::error(Id::Null, ErrorObject::from(ErrorCode::InternalError));
                Err(self.json(
                    pending,
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    Chunk::from(answer.into_result().into_bytes()),
                    Next::Close,
                ))
            }
        }
    }

    /// The answer to a request body held in the read buffer, or how the connection ended while a
    /// deferred call ran.
    async fn answered(
        &mut self,
        pending: &mut Pending,
        body: &Body,
        calls: &Calls,
        limiter: Option<&Limiter>,
    ) -> InFlight<Answer> {
        let inline = {
            let input = body.bytes(self.read.bytes());
            call::shape(input).map(|(shape, bytes)| {
                (input.len() - bytes.len(), calls.inline(shape, bytes, limiter))
            })
        };
        match inline {
            None => {
                body.leave(self.read.bytes_mut());
                InFlight::Answered(Answer::Invalid)
            }
            Some((offset, call::Inline::Deferred(shape))) => {
                let length = body.buffered();
                pending.input =
                    Some(self.read.workspace(2 * pending.header_bytes + input::OWNED_BYTES));
                let mut work = self.read.workspace(length + input::OWNED_BYTES);
                let queued = self.read.tail(length);
                self.read.seal(0);
                let input = core::mem::take(&mut self.read);
                self.read = queued;
                let request_body = input
                    .bytes()
                    .get(offset..length)
                    .expect("the request body lies within the input taken for the call");
                let answer = match in_flight(
                    &self.stream,
                    &mut self.stop,
                    self.endpoint.input_limit(),
                    &self.shared.budget,
                    Box::into_pin(Box::write(
                        Box::new_uninit(),
                        calls.answer(shape, request_body, limiter, Some(&mut work)),
                    )),
                    &mut self.read,
                    &mut self.output,
                )
                .await
                {
                    InFlight::Answered(answer) => answer,
                    InFlight::PeerClosed => return InFlight::PeerClosed,
                    InFlight::Aborted => return InFlight::Aborted,
                };
                drop(input);
                InFlight::Answered(Answer::Response(answer))
            }
            Some((_, call::Inline::Answered(answer))) => {
                body.leave(self.read.bytes_mut());
                InFlight::Answered(Answer::Response(answer))
            }
        }
    }

    /// The health proxy's answers (`middleware/node_health.rs:78-156`), outside CORS.
    async fn health(
        &mut self,
        mut pending: Pending,
        calls: &Calls,
        limiter: Option<&Limiter>,
    ) -> Next {
        let next = Next::after(&self.skip(&mut pending));
        pending.input = Some(self.read.workspace(2 * pending.header_bytes + input::OWNED_BYTES));
        let tail = self.read.bytes().len();
        self.read.seal(tail);
        if self.read.bytes().is_empty() || matches!(&next, Next::Close) {
            self.read = Buffer::default();
        }
        let (status, body) = if pending.head.method != Some(Method::Get) {
            (http::StatusCode::METHOD_NOT_ALLOWED, Vec::new())
        } else {
            // reason: the proxy's call is this socket's, which holds its connection already.
            let health = match call::shape(HEALTH_CALL) {
                Some((shape, bytes)) => {
                    match in_flight(
                        &self.stream,
                        &mut self.stop,
                        self.endpoint.input_limit(),
                        &self.shared.budget,
                        Box::into_pin(Box::write(
                            Box::new_uninit(),
                            calls.answer(shape, bytes, limiter, None),
                        )),
                        &mut self.read,
                        &mut self.output,
                    )
                    .await
                    {
                        InFlight::Answered(answer) => answer,
                        InFlight::PeerClosed => return Next::Close,
                        // reason: the server stopped or a socket error occurred while the proxy's
                        // call ran; the call is dropped.
                        InFlight::Aborted => return Next::Abort,
                    }
                }
                // reason: the proxy's own call is a single request.
                None => unreachable!("a single call"),
            };
            // reason: the SDK's proxy answers 500 for any answer that is not a health result.
            let health = health.and_then(health_result);
            match (pending.head.path, health) {
                (Path::Health, Some(health)) => match serde_json::to_vec(&health) {
                    Ok(body) => (http::StatusCode::OK, body),
                    Err(_) => (http::StatusCode::INTERNAL_SERVER_ERROR, Vec::new()),
                },
                (Path::Readiness, Some(health))
                    if (!health.is_syncing && health.peers > 0) || !health.should_have_peers =>
                {
                    (http::StatusCode::OK, Vec::new())
                }
                _ => (http::StatusCode::INTERNAL_SERVER_ERROR, Vec::new()),
            }
        };
        let output = self.output.bytes();
        framing::status(output, status, pending.head.version);
        framing::header(output, "content-type", JSON);
        framing::end(output, connection(&pending.head, &next), Some(body.len()));
        self.send(&pending, Chunk::from(body));
        next
    }

    /// The WebSocket handshake by soketto, answered through CORS: 101 and the switch, or
    /// jsonrpsee's 200 refusal text on a connection that stays HTTP (`server.rs:1128-1131`).
    fn upgrade(&mut self, pending: &mut Pending, request: &http::Request<()>) -> Next {
        let ended = self.skip(pending);
        let mut handshake = soketto::handshake::http::Server::new();
        match handshake.receive_request(request) {
            Ok(response) => {
                let output = self.output.bytes();
                framing::status(output, response.status(), pending.head.version);
                for (name, value) in response.headers() {
                    framing::header(output, name.as_str(), value.as_bytes());
                }
                self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
                framing::end(output, None, None);
                Next::Upgrade(ended)
            }
            Err(error) => {
                let next = Next::after(&ended);
                let body = format!("Could not upgrade connection: {error}").into_bytes();
                let output = self.output.bytes();
                framing::status(output, http::StatusCode::OK, pending.head.version);
                self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
                framing::end(output, connection(&pending.head, &next), Some(body.len()));
                self.send(pending, Chunk::from(body));
                next
            }
        }
    }

    /// Queues the body after its head; it is left out answering HEAD, whose head still gives
    /// its length (hyper's `Server::encode`).
    fn send(&mut self, pending: &Pending, body: Chunk) {
        if pending.head.method == Some(Method::Head) {
            return;
        }
        if let Chunk::Bytes(bytes) = &body
            && bytes.len() <= COPIED_BYTES
        {
            self.output.bytes().extend_from_slice(bytes);
            return;
        }
        self.output.push(body);
    }

    /// A `text/plain` answer through CORS.
    fn plain(
        &mut self,
        pending: &Pending,
        status: http::StatusCode,
        body: &[u8],
        next: Next,
    ) -> Next {
        let output = self.output.bytes();
        framing::status(output, status, pending.head.version);
        framing::header(output, "content-type", TEXT);
        self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
        framing::end(output, connection(&pending.head, &next), Some(body.len()));
        self.send(pending, Chunk::from(Vec::from(body)));
        next
    }

    /// A JSON answer through CORS.
    fn json(
        &mut self,
        pending: &Pending,
        status: http::StatusCode,
        body: Chunk,
        next: Next,
    ) -> Next {
        let output = self.output.bytes();
        framing::status(output, status, pending.head.version);
        framing::header(output, "content-type", JSON);
        self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
        framing::end(output, connection(&pending.head, &next), Some(body.as_slice().len()));
        self.send(pending, body);
        next
    }

    /// The request's whole body; `None` when the client ended first.
    async fn body(&mut self, pending: &mut Pending) -> Result<Option<Body>, BodyRefusal> {
        let mut unlocked: Option<Charge> = None;
        let result = self.body_loop(pending, &mut unlocked).await;
        pin_recv(&self.stream, &mut unlocked);
        result
    }

    async fn body_loop(
        &mut self,
        pending: &mut Pending,
        unlocked: &mut Option<Charge>,
    ) -> Result<Option<Body>, BodyRefusal> {
        let started = tokio::time::Instant::now();
        let mut received = 0;
        // Bound: each read adds input until the body ends, refusal, stop or EOF.
        loop {
            if let Some(body) = pending.body(self.read.bytes_mut(), self.endpoint.max_body)? {
                return Ok(Some(body));
            }
            let limit = pending.read_limit(self.endpoint.input_limit());
            let (capacity, large) = match pending.length {
                framing::Length::Fixed(length) => (
                    limit,
                    length > crate::cast::widen_usize_to_u64(crate::listener::SOCKET_BUFFER_BYTES)
                        && length <= crate::cast::widen_usize_to_u64(self.endpoint.max_body),
                ),
                framing::Length::Chunked(_) => (
                    self.read.next_capacity(limit),
                    self.read.bytes().len() > crate::listener::SOCKET_BUFFER_BYTES,
                ),
            };
            // Decoding left the body's own bytes alone, so only those extend the deadline.
            let arrived = self.read.bytes().len();
            if large && arrived > received && keeps_pace(started, arrived) {
                self.socket.requested();
            }
            received = arrived;
            self.socket.waiting();
            let allowance = input::completion_for(pending.header_bytes, capacity);
            if large {
                if !self.admitted(allowance).await {
                    return Ok(None);
                }
                unlock_recv(&self.stream, &self.shared.budget.root, unlocked);
            }
            match self.fill(limit, allowance).await {
                Filled::More => {}
                Filled::Closed | Filled::Aborted => return Ok(None),
            }
        }
    }

    /// Reads past the body of a request answered without it, as hyper drains one its service
    /// dropped (`Conn::poll_drain_or_close_read`): from what has arrived and one read that does
    /// not wait. A client withholding the body until a `100 Continue` that is not sent is not read.
    fn skip(&mut self, pending: &mut Pending) -> Ended {
        let mut body = pending.body(self.read.bytes_mut(), self.endpoint.max_body);
        if matches!(body, Ok(None))
            && !pending.continue_owed
            && matches!(
                self.read.try_receive(&self.stream, self.endpoint.input_limit(), &mut []),
                Ok(1..)
            )
        {
            body = pending.body(self.read.bytes_mut(), self.endpoint.max_body);
        }
        self.socket.requested();
        pending.end(self.read.bytes_mut(), &body)
    }
}

/// The request's authority as jsonrpsee's host filter reads it
/// (`middleware/http/authority.rs:99-121`): the Host header's and the target's, equal where both
/// are given.
fn authority(head: &framing::Head) -> Option<Authority> {
    let header = head.host.as_deref().map(Authority::parse);
    let target = head.authority.as_deref().map(Authority::parse);
    match (header, target) {
        (Some(Some(header)), Some(Some(target))) => {
            if header == target {
                Some(header)
            } else {
                None
            }
        }
        (Some(Some(header)), _) => Some(header),
        (_, Some(Some(target))) => Some(target),
        _ => None,
    }
}

/// A call and its bounded next-input queue: EOF, a read failure, excess input or server stop
/// drops the call. Earlier output drains during the wait; queued input remains for the next request.
#[expect(
    clippy::disallowed_types,
    reason = "the receive future sets the flag through a shared reference while this task reads it"
)]
async fn in_flight<F: Future>(
    stream: &TcpStream,
    stop: &mut watch::Receiver<bool>,
    maximum: usize,
    budgets: &Budgets,
    call: F,
    queued: &mut Buffer,
    output: &mut Output,
) -> InFlight<F::Output> {
    if queued.bytes().is_empty() {
        *queued = Buffer::default();
    }
    let written = output.flush_then_settle(stream);
    tokio::pin!(call, written);
    let mut disconnected = std::pin::pin!(input::closed(stream));
    let paused = core::cell::Cell::new(false);
    let mut next = framing::Queued::default();
    // Bound: flush once and read ahead one request until reply, stop or disconnect.
    loop {
        let end = next.end(queued.bytes(), maximum);
        let complete = end.is_some_and(|end| queued.bytes().len() >= end);
        let limit = match end {
            Some(end) => end.min(maximum),
            None => maximum,
        };
        let room = input::Room { maximum: limit, credit: queued.http_credit(limit) };
        tokio::select! {
            biased;
            answer = &mut call => return InFlight::Answered(answer),
            _ = stop.wait_for(|stopped| *stopped) => return InFlight::Aborted,
            result = &mut written => match result {
                Ok(never) => match never {},
                Err(_) => return InFlight::Aborted,
            },
            _ = &mut disconnected => return InFlight::PeerClosed,
            received = queued.receive(stream, room, &mut [], budgets, &paused,
                |cx| input::ready(stream, cx)), if !complete =>
                match received {
                    Ok(0) => return InFlight::PeerClosed,
                    Err(_) => return InFlight::Aborted,
                    Ok(_) => {}
                },
        }
    }
}

/// The health result in the proxy call's answer; `None` for any answer that is not one.
fn health_result(answer: call::Reply) -> Option<Health> {
    match serde_json::from_slice::<Response<'_, Health>>(&answer.into_bytes()) {
        Ok(response) => match ResponseSuccess::try_from(response) {
            Ok(success) => Some(success.result),
            Err(_) => None,
        },
        Err(_) => None,
    }
}

/// hyper's `connection` header: `close` ending an HTTP/1.1 exchange, `keep-alive` keeping an
/// HTTP/1.0 one.
fn connection(head: &framing::Head, next: &Next) -> Option<&'static str> {
    match (head.version, matches!(next, Next::Close)) {
        (Version::Http11, true) => Some("close"),
        (Version::Http10, false) => Some("keep-alive"),
        (Version::Http11, false) | (Version::Http10, true) => None,
    }
}

/// jsonrpsee's parse error answer.
fn parse_error() -> String {
    MethodResponse::error(Id::Null, ErrorObject::from(ErrorCode::ParseError)).into_result()
}

/// jsonrpsee's `Port` of an authority (`middleware/http/authority.rs:58-67`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Port {
    Default,
    Any,
    Fixed(u16),
}

/// jsonrpsee's `Authority`: a host and its port.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Authority {
    pub host: String,
    pub port: Port,
}

impl Authority {
    /// `Authority::try_from(&str)` (`authority.rs:70-93`); `None` where it errs. A Host value
    /// and a target's authority carry no scheme, so no default port is folded.
    fn parse(value: &str) -> Option<Self> {
        let uri: http::Uri = match value.parse() {
            Ok(uri) => uri,
            Err(_) => return None,
        };
        let authority = uri.authority()?;
        let host = authority.host();
        let after_host = authority
            .as_str()
            .get(host.len()..)
            .expect("an authority is ASCII and no shorter than its host");
        let port = match after_host.split_once(':') {
            Some((_, "*")) => Port::Any,
            Some((_, port)) => match port.parse() {
                Ok(port) => Port::Fixed(port),
                Err(_) => return None,
            },
            None => Port::Default,
        };
        Some(Self { host: String::from(host), port })
    }
}

#[cfg(test)]
pub(crate) mod tests;
