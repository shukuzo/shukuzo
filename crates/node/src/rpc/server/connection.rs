//! One accepted connection, served by one task on one serving thread: HTTP/1.1 requests read,
//! answered and written in order until the connection closes or upgrades to a WebSocket. A
//! deferred call owns its body while the connection receives bounded next input. Every answer
//! outside JSON-RPC is the one the SDK's layers give
//! (`sc-rpc-server` `lib.rs:239-262`: host filter, health proxy, CORS, then jsonrpsee).

use crate::rpc::concurrency;
use crate::rpc::server::call::{self, Calls};
use crate::rpc::server::framing::{
    self, Body, HostFilter, Method, Path, Pending, Refusal, Version,
};
use crate::rpc::server::idle::Parking;
use crate::rpc::server::input::{self, Buffer};
use crate::rpc::server::metrics::Limiter;
use crate::rpc::server::{CorsHeaders, Endpoint, Shared};
#[expect(
    clippy::disallowed_types,
    reason = "`Calls` keeps its extensions in a `RefCell`, which is built here"
)]
use core::cell::RefCell;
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
use shukuzo_core::memory::Budget;
use tokio::net::TcpStream;
use tokio::sync::watch;

/// Queued output past which a connection writes before it answers more.
pub(crate) const WRITE_BYTES: usize = 64 * 1024;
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

/// One piece of queued output: a WebSocket frame header kept inline, or owned bytes moved in
/// whole, a response string never copied.
pub(crate) enum Chunk {
    Header { bytes: [u8; MAX_HEADER_BYTES], length: u8 },
    Bytes(Vec<u8>),
    Owned(bytes::Bytes),
}

impl Chunk {
    fn as_slice(&self) -> &[u8] {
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
}

impl Output {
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
        Ok(0)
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
        self.queued =
            self.chunks.iter().map(|chunk| chunk.as_slice().len()).sum::<usize>() - self.written;
    }

    /// Writes everything queued at whatever rate the client reads; fails once the socket takes
    /// no byte for `KEEPALIVE_TIMEOUT`, so only a stalled client is released.
    pub(crate) async fn flush(&mut self, stream: &TcpStream) -> std::io::Result<()> {
        let mut deadline = tokio::time::Instant::now() + crate::sockets::KEEPALIVE_TIMEOUT;
        // Bound: each write drains bytes or keeps the same stall deadline until timeout.
        while !self.is_empty() {
            let Ok(ready) = tokio::time::timeout_at(deadline, stream.writable()).await else {
                // plainstyle-allow(io-error-constructor): a new variant would need mapping back to `TimedOut`.
                return Err(std::io::Error::from(std::io::ErrorKind::TimedOut));
            };
            ready?;
            let before = self.pending();
            self.write(stream)?;
            if self.pending() < before {
                deadline = tokio::time::Instant::now() + crate::sockets::KEEPALIVE_TIMEOUT;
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
/// Dropping a connection unregisters it from the idle list and returns its place before EOF.
#[clippy::has_significant_drop]
pub(crate) struct Connection {
    pub read: Buffer,
    pub output: Output,
    pub endpoint: Arc<Endpoint>,
    pub shared: Arc<Shared>,
    pub methods: Arc<Methods>,
    pub peer: SocketAddr,
    pub stop: watch::Receiver<bool>,
    pub last: framing::Last,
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
    /// The handshake succeeded: the connection is a WebSocket, holding its rate limiter.
    Upgrade(Box<Option<Limiter>>),
}

/// A JSON-RPC answer: a response, or a point entry's answer written to the output from an offset.
enum Answer {
    Response(Option<call::Reply>),
    Written(usize),
    /// The body is neither a single call nor a batch.
    Invalid,
}

/// How the client's bytes arrived.
enum Filled {
    More,
    Ended,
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
            maximum: usize::try_from(self.endpoint.max_subscriptions)
                .expect("the connection subscription limit fits usize"),
            budget: Arc::clone(&self.shared.input),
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
            answers: Arc::clone(&self.shared.answers),
            answer_slots: Arc::clone(&self.shared.answer_slots),
            self_admitted: Arc::clone(&self.shared.self_admitted),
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
        // Bound: read or serve one request at a time until close, stop or upgrade.
        loop {
            if self.read.bytes().is_empty() {
                self.read = Buffer::default();
            }
            if self.read.needs_admission() && !self.admitted().await {
                break;
            }
            let filter = if self.endpoint.hosts { HostFilter::On } else { HostFilter::Off };
            let mut pending = match self.last.head(self.read.bytes_mut(), filter) {
                Ok(Some(pending)) => pending,
                Ok(None) => match self.fill(self.endpoint.input_limit()).await {
                    Filled::More => continue,
                    Filled::Ended => break,
                },
                Err(refusal) => {
                    self.refuse(refusal);
                    break;
                }
            };
            pending.input = self.read.owner().cloned();
            let next = self.request(pending, &calls).await;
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
                    break;
                }
                Next::Upgrade(limiter) => {
                    drop(calls);
                    // reason: the session is a task of its own, so an idle WebSocket holds no
                    // HTTP connection's task beside its own.
                    drop(tokio::task::spawn_local(crate::rpc::server::websocket::serve(
                        self, id, *limiter,
                    )));
                    return;
                }
            }
        }
        // reason: a client that has gone takes no answer; the connection ends either way.
        let _ = self.flushed().await;
    }

    /// Writes what is queued, then waits for more request bytes; `Ended` at the client's end, a
    /// socket error, the server's stop, or the input deadline while the request is incomplete.
    #[expect(
        clippy::disallowed_types,
        reason = "the receive future sets the flag through a shared reference while this task reads it"
    )]
    async fn fill(&mut self, maximum: usize) -> Filled {
        if !self.flushed().await {
            return Filled::Ended;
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
            maximum,
            &self.shared.input,
            input::completion(self.endpoint.input_limit()),
            &paused,
            |cx| {
                if waiting {
                    input::poll_peek(&self.stream, cx)
                } else {
                    self.parking.poll_peek(&self.endpoint.idle, &self.peer, &self.stream, cx)
                }
            },
        );
        tokio::select! {
            biased;
            _ = self.stop.wait_for(|stopped| *stopped) => Filled::Ended,
            () = self.socket.expired() => Filled::Ended,
            read = received => match read { Ok(1..) => Filled::More, _ => Filled::Ended },
        }
    }

    /// A retained tail starts its next request with full completion authority, after queued
    /// output drains. Waiting for bytes observes the same absolute deadline and stop.
    #[expect(
        clippy::disallowed_types,
        reason = "the admit future sets the flag through a shared reference while this task reads it"
    )]
    async fn admitted(&mut self) -> bool {
        if !self.flushed().await {
            return false;
        }
        if framing::Queued::default()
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
            admitted = self.read.admit(&self.shared.input,
                input::completion(self.endpoint.input_limit()), &paused) => admitted.is_ok(),
        }
    }

    /// The answer to a head hyper refuses, after which the connection closes.
    fn refuse(&mut self, refusal: Refusal) {
        let status = match refusal {
            Refusal::Head => http::StatusCode::BAD_REQUEST,
            Refusal::HeadTooLarge => http::StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            Refusal::TargetTooLong => http::StatusCode::URI_TOO_LONG,
            // reason: the body refusals follow a head, answered in `request`.
            Refusal::TooLarge | Refusal::Body => unreachable!("a head refusal"),
        };
        let output = self.output.bytes();
        framing::status(output, status, Version::Http11);
        framing::end(output, Some("close"), Some(0));
    }

    /// Answers one request whose head is read, in the SDK's layer order.
    async fn request(&mut self, mut pending: Pending, calls: &Calls) -> Next {
        let endpoint = Arc::clone(&self.endpoint);
        if endpoint.hosts
            && let Some(next) = self.host_refusal(&mut pending)
        {
            return next;
        }
        let limiter = endpoint.limiter(&pending.head, &self.peer);
        if pending.head.path != Path::Rpc {
            return self.health(pending, calls, limiter.as_ref()).await;
        }
        if pending.head.method == Some(Method::Options) {
            let next = self.skip(&mut pending);
            let output = self.output.bytes();
            framing::status(output, http::StatusCode::OK, pending.head.version());
            endpoint.cors(&pending.head, output, CorsHeaders::Preflight);
            framing::end(output, connection(&pending.head, &next), Some(0));
            return next;
        }
        if pending.upgrade.is_some() {
            if !endpoint.upgrades(&pending.head) {
                return self.origin_refusal(&mut pending);
            }
            return self.upgrade(pending, limiter);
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
        let Some(answer) = self.answered(&mut pending, &body, calls, limiter.as_ref()).await else {
            return Next::Close;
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
            Answer::Written(at) => self.written(&pending, at, next),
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
        let next = self.skip(pending);
        let connection = if upgrade { None } else { connection(&pending.head, &next) };
        let output = self.output.bytes();
        framing::status(output, status, pending.head.version());
        framing::header(output, "content-type", content_type);
        framing::end(output, connection, Some(body.len()));
        self.send(pending, Chunk::from(body));
        Some(if matches!(next, Next::Close) { Next::Close } else { Next::Request })
    }

    /// The answer to an upgrade request whose Origin the endpoint refuses.
    fn origin_refusal(&mut self, pending: &mut Pending) -> Next {
        let next = self.skip(pending);
        let body = b"Provided Origin is not allowed.\n";
        let output = self.output.bytes();
        framing::status(output, http::StatusCode::FORBIDDEN, pending.head.version());
        framing::header(output, "content-type", TEXT);
        framing::end(output, None, Some(body.len()));
        self.send(pending, Chunk::from(Vec::from(body)));
        if matches!(next, Next::Close) { Next::Close } else { Next::Request }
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
        let next = self.skip(pending);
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
            Ok(None) => Err(Next::Close),
            Err(Refusal::TooLarge) => {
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
            Err(_) => {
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

    /// The answer to a request body held in the read buffer; `None` where the client ended or
    /// the server stopped while a deferred call ran.
    async fn answered(
        &mut self,
        pending: &mut Pending,
        body: &Body,
        calls: &Calls,
        limiter: Option<&Limiter>,
    ) -> Option<Answer> {
        let inline = {
            let input = body.bytes(self.read.bytes());
            call::shape(input).map(|(shape, bytes)| {
                (
                    shape,
                    input.len() - bytes.len(),
                    calls.inline(shape, bytes, limiter, self.output.bytes()),
                )
            })
        };
        match inline {
            None => {
                consume(&mut self.read, body.buffered());
                Some(Answer::Invalid)
            }
            Some((shape, offset, call::Inline::Deferred)) => {
                let length = body.buffered();
                drop(pending.input.take());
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
                let answer = in_flight(
                    &self.stream,
                    &mut self.stop,
                    self.endpoint.input_limit(),
                    &self.shared.input,
                    Box::into_pin(Box::write(
                        Box::new_uninit(),
                        calls.answer(shape, request_body, limiter, Some(&mut work)),
                    )),
                    &mut self.read,
                    &mut self.output,
                )
                .await?;
                drop(input);
                Some(Answer::Response(answer))
            }
            Some((_, _, call::Inline::Answered(answer))) => {
                consume(&mut self.read, body.buffered());
                Some(Answer::Response(answer))
            }
            Some((_, _, call::Inline::Written(at))) => {
                consume(&mut self.read, body.buffered());
                Some(Answer::Written(at))
            }
        }
    }

    /// Queues the head of an answer written in place from `at`, before the answer.
    fn written(&mut self, pending: &Pending, at: usize, next: Next) -> Next {
        let output = self.output.bytes();
        let length = output.len() - at;
        let end = output.len();
        let template = &mut self.last.answer;
        if template.is_empty() {
            framing::status(template, http::StatusCode::OK, pending.head.version());
            framing::header(template, "content-type", JSON);
            self.endpoint.cors(&pending.head, template, CorsHeaders::Appended);
            if let Some(connection) = connection(&pending.head, &next) {
                framing::header(template, "connection", connection.as_bytes());
            }
            template.extend_from_slice(b"content-length: ");
        }
        output.extend_from_slice(template);
        framing::length_end(output, length);
        // reason: the head, written after the answer whose length it gives, moves before it.
        let head = output.len() - end;
        let written = output.get_mut(at..).expect("the answer starts within the output");
        assert!(head <= written.len());
        #[expect(
            clippy::disallowed_methods,
            reason = "the assertion above bounds the distance by the slice's length"
        )]
        written.rotate_right(head);
        next
    }

    /// The health proxy's answers (`middleware/node_health.rs:78-156`), outside CORS.
    async fn health(
        &mut self,
        mut pending: Pending,
        calls: &Calls,
        limiter: Option<&Limiter>,
    ) -> Next {
        let next = self.skip(&mut pending);
        drop(pending.input.take());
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
                        &self.shared.input,
                        Box::into_pin(Box::write(
                            Box::new_uninit(),
                            calls.answer(shape, bytes, limiter, None),
                        )),
                        &mut self.read,
                        &mut self.output,
                    )
                    .await
                    {
                        Some(answer) => answer,
                        // reason: the client closed or the server stopped while the proxy's
                        // call ran; the call is dropped.
                        None => return Next::Close,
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
        framing::status(output, status, pending.head.version());
        framing::header(output, "content-type", JSON);
        framing::end(output, connection(&pending.head, &next), Some(body.len()));
        self.send(&pending, Chunk::from(body));
        next
    }

    /// The WebSocket handshake by soketto, answered through CORS: 101 and the switch, or
    /// jsonrpsee's 200 refusal text on a connection that stays HTTP (`server.rs:1128-1131`).
    fn upgrade(&mut self, mut pending: Pending, limiter: Option<Limiter>) -> Next {
        let next = self.skip(&mut pending);
        // reason: `upgrade` is kept exactly where soketto recognises the request.
        let request = pending.upgrade.as_ref().expect("an upgrade head carries its request");
        let mut handshake = soketto::handshake::http::Server::new();
        match handshake.receive_request(request) {
            Ok(response) => {
                let output = self.output.bytes();
                framing::status(output, response.status(), pending.head.version());
                for (name, value) in response.headers() {
                    framing::header(output, name.as_str(), value.as_bytes());
                }
                self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
                framing::end(output, None, None);
                Next::Upgrade(Box::new(limiter))
            }
            Err(error) => {
                let body = format!("Could not upgrade connection: {error}").into_bytes();
                let output = self.output.bytes();
                framing::status(output, http::StatusCode::OK, pending.head.version());
                self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
                framing::end(output, connection(&pending.head, &next), Some(body.len()));
                self.send(&pending, Chunk::from(body));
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
        framing::status(output, status, pending.head.version());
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
        framing::status(output, status, pending.head.version());
        framing::header(output, "content-type", JSON);
        self.endpoint.cors(&pending.head, output, CorsHeaders::Appended);
        framing::end(output, connection(&pending.head, &next), Some(body.as_slice().len()));
        self.send(pending, body);
        next
    }

    /// The request's whole body; `None` when the client ended first.
    async fn body(&mut self, pending: &mut Pending) -> Result<Option<Body>, Refusal> {
        // Bound: each read adds input until the body ends, refusal, stop or EOF.
        loop {
            if let Some(body) = pending.body(self.read.bytes_mut(), self.endpoint.max_body)? {
                return Ok(Some(body));
            }
            self.socket.waiting();
            if matches!(
                self.fill(pending.read_limit(self.endpoint.input_limit())).await,
                Filled::Ended
            ) {
                return Ok(None);
            }
        }
    }

    /// Reads past the body of a request answered without it, as hyper drains one its service
    /// dropped (`Conn::poll_drain_or_close_read`): from what has arrived and one read that does
    /// not wait, else `Close`. A client withholding the body until a `100 Continue` that is not
    /// sent is closed unread.
    fn skip(&mut self, pending: &mut Pending) -> Next {
        if pending.continue_owed {
            return Next::Close;
        }
        let mut read = false;
        // Bound: check buffered input, then check again after at most one read.
        loop {
            match pending.body(self.read.bytes_mut(), self.endpoint.max_body) {
                Ok(Some(body)) => {
                    consume(&mut self.read, body.buffered());
                    self.socket.requested();
                    return if pending.head.keep_alive { Next::Request } else { Next::Close };
                }
                Ok(None) if !read => {
                    read = true;
                    if !matches!(
                        self.read.try_receive(&self.stream, self.endpoint.input_limit()),
                        Ok(1..)
                    ) {
                        return Next::Close;
                    }
                }
                Ok(None) | Err(_) => return Next::Close,
            }
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.parking = Parking::default();
        self.socket.release();
    }
}

/// Removes the first `length` bytes of `read`, a body that has been read from it.
fn consume(read: &mut Buffer, length: usize) {
    assert!(length <= read.bytes().len());
    #[expect(
        clippy::disallowed_methods,
        reason = "the assertion above bounds the range by the buffer's length"
    )]
    let _ = read.bytes_mut().drain(..length);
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
    root: &Arc<Budget>,
    call: F,
    queued: &mut Buffer,
    output: &mut Output,
) -> Option<F::Output> {
    let allowance = input::completion(maximum);
    if queued.bytes().is_empty() {
        *queued = Buffer::default();
    }
    let mut writing = !output.is_empty();
    let written = output.flush(stream);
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
        tokio::select! {
            biased;
            answer = &mut call => return Some(answer),
            _ = stop.wait_for(|stopped| *stopped) => return None,
            result = &mut written, if writing => {
                if result.is_err() { return None; }
                writing = false;
            }
            _ = &mut disconnected => return None,
            received = queued.receive(stream, limit, root, allowance, &paused,
                |cx| input::poll_peek(stream, cx)), if !complete =>
                match received { Ok(0) | Err(_) => return None, Ok(_) => {} },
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
    match (head.http11, matches!(next, Next::Close)) {
        (true, true) => Some("close"),
        (false, false) => Some("keep-alive"),
        (true, false) | (false, true) => None,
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
