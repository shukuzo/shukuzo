//! An upgraded connection's WebSocket (RFC 6455), on the task that served its handshake: frames
//! parsed and unmasked in place in the read buffer, `Sync` calls answered in place in arrival
//! order, every other call run beside them under the connection's admission and answered when
//! it finishes, the subscription sink drained into the same output, and soketto's and
//! jsonrpsee's control rules (`soketto` 0.8.1 `connection.rs:212-430`, jsonrpsee-server 0.24.11
//! `transport/ws.rs`).

use crate::rpc::server::Budgets;
use crate::rpc::server::call::{self, Calls, Inline, MessageError, Reply, Shape};
use crate::rpc::server::connection::{Chunk, Connection};
use crate::rpc::server::input::{self, Buffer, Receipt};
use crate::rpc::server::metrics::Limiter;
#[expect(
    clippy::disallowed_types,
    reason = "the receive branch and the loop body of one task share the pause flag and the first observed byte, and a select branch cannot borrow them mutably"
)]
use core::cell::Cell;
use core::pin::Pin;
use core::task::Poll;
use std::sync::Arc;

use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use jsonrpsee::core::server::{ConnectionId, MethodResponse};
use jsonrpsee::types::error::ErrorCode;
use jsonrpsee::types::{ErrorObject, Id};
use shukuzo_core::memory::{Budget, Charge};

/// Static JSON-RPC fallback sent only when even the root small reserve is exhausted.
const REFUSAL_FALLBACK: &[u8] = br#"{"jsonrpc":"2.0","error":{"code":-32009,"message":"Server is busy, try again later"},"id":null}"#;

/// soketto's bound on one frame's payload (`base.rs:333`), refused as a protocol error.
const FRAME_BYTES: u64 = 256 * 1024 * 1024;
/// RFC 6455's bound on a control frame's payload.
const CONTROL_BYTES: usize = 125;
const HEADER_BYTES: usize = 14;
/// Bytes of a frame's masking key.
const MASK_BYTES: usize = 4;
/// Bytes of the longest header of an unmasked frame.
const UNMASKED_HEADER_BYTES: usize = 10;
/// The seven-bit length that announces a sixteen-bit length.
const LENGTH_16: u8 = 126;
/// The seven-bit length that announces a sixty-four-bit length.
const LENGTH_64: u8 = 127;
pub(crate) const CONTROL_INPUT_BYTES: usize = HEADER_BYTES + CONTROL_BYTES;
/// The close code of a server that ends a connection normally.
const NORMAL: u16 = 1000;
/// RFC 6455's close code of a message too big to process.
const MESSAGE_TOO_BIG: u16 = 1009;
/// The SDK's keepalive (sc-rpc-server `lib.rs:175-178`, jsonrpsee-server `transport/ws.rs:277-330`):
/// at each ping a session that received nothing for this long has missed one, and its
/// `MISSED`th miss closes it 1000.
pub(crate) const INACTIVE: core::time::Duration = core::time::Duration::from_secs(60);
pub(crate) const MISSED: usize = 3;

const CONTINUE: u8 = 0x0;
const TEXT: u8 = 0x1;
const BINARY: u8 = 0x2;
const CLOSE: u8 = 0x8;
const PING: u8 = 0x9;
const PONG: u8 = 0xA;

/// Input and its retained decoding workspace move together into a deferred call.
struct Message {
    body: Buffer,
    work: Arc<Receipt>,
}

#[expect(
    clippy::disallowed_types,
    reason = "the loop and the receive branch of one task share the first observed byte of incomplete input"
)]
type Observed = Cell<Option<tokio::time::Instant>>;

fn observed(input: &Observed) {
    if input.get().is_none() {
        let started = tokio::time::Instant::now();
        input.set(Some(started));
    }
}

/// A call that waits or runs beside the connection: its answer and its message's bytes.
type Running<'calls> = Pin<Box<dyn Future<Output = (Option<Reply>, usize)> + 'calls>>;

/// The calls that wait or run beside the connection, made by the first.
type Waiting<'calls> = Option<FuturesUnordered<Running<'calls>>>;

/// How the connection ends.
enum End {
    /// The server sends a close frame of this code.
    Close(u16),
    /// The client's close is answered, already queued.
    Answered,
    /// Output stalled, input expired, or subscriber lagged past budget: drop immediately (`RST`).
    Stalled,
    /// The socket ended.
    Gone,
}

/// Serves the WebSocket until either side closes it or the server stops; at the stop its running
/// and waiting calls are dropped and it closes 1000.
pub(crate) async fn serve(
    mut connection: Connection,
    id: ConnectionId,
    limiter: Option<Box<Limiter>>,
) {
    // reason: the handshake's answer leaves whole before any frame, so a stop never sends
    // frames to a client still reading HTTP.
    // reason: boxed, as the flush at the end is, so the session's own state holds neither.
    if !Box::pin(connection.flushed()).await {
        return;
    }
    let opened = connection.shared.metrics.as_ref().map(|metrics| metrics.opened());
    let (output_full, paused) = tokio::sync::watch::channel(false);
    let calls = calls(&connection, id, paused);
    let end = drive(&mut connection, &calls, limiter.as_deref(), &output_full).await;
    // reason: the closed receiver ends the connection's subscriptions now, not after the flush.
    drop(calls);
    finish(&mut connection, end, opened).await;
}

async fn drive(
    connection: &mut Connection,
    calls: &Calls,
    limiter: Option<&Limiter>,
    output_full: &tokio::sync::watch::Sender<bool>,
) -> End {
    let endpoint = Arc::clone(&connection.endpoint);
    // reason: a WebSocket's calls hold its subscriptions.
    let subscriptions =
        calls.subscriptions.as_ref().expect("a WebSocket connection's calls hold subscriptions");
    let mut running: Waiting<'_> = None;
    let mut session = Session::new(connection.read.control(CONTROL_INPUT_BYTES));
    let mut pacing = Pacing::new(&mut connection.output);
    // reason: one wait for the stop, registered once for the session, not once per wait.
    let mut stopped = std::pin::pin!(stopped(connection.stop.clone()));
    let mut refused = std::pin::pin!(subscriptions.refused());
    // Bound: one socket, timer or call event at a time until close, expiry or server stop.
    let end = loop {
        let pending = match prepare(
            connection,
            calls,
            &mut running,
            &mut session,
            limiter,
            endpoint.max_body,
            &mut pacing,
        ) {
            Ok(pending) => pending,
            Err(end) => break end,
        };
        let full = pending >= crate::rpc::server::connection::WRITE_BYTES;
        let _ = output_full.send_if_modified(|was| core::mem::replace(was, full) != full);
        let holding = session.holding(endpoint.max_body);
        let buffered = connection.read.bytes().len();
        // reason: a pong held behind full output is queued once the socket takes more, even
        // where the write above took all of it.
        let writing = pending != 0 || session.pong.is_some();
        tokio::select! {
            biased;
            () = &mut stopped => break End::Close(NORMAL),
            () = &mut refused => break End::Stalled,
            // reason: the timers come before the socket and the calls, which a busy client keeps
            // ready, so its pings and their deadlines are never starved.
            () = core::future::poll_fn(|context| {
                pacing.was_paused |= pacing.paused.get();
                poll_input_deadline(
                    &pacing.data,
                    &pacing.paused,
                    buffered,
                    &mut pacing.last_data,
                    &mut connection.socket,
                    context,
                )
            }) => break End::Stalled,
            _ = pacing.ping.tick(), if !pacing.paused.get() && !holding => {
                subscriptions.reconcile();
                if let Err(end) = pacing.ping(&mut connection.output) { break end; }
            }
            // reason: already-running calls must complete even when output is full so they release
            // pool permits and answer headroom; `calls.connection.ready()` pauses new work.
            Some((answer, length)) = next_answer(&mut running), if running.as_ref().is_some_and(|running| !running.is_empty()) => {
                session.waiting -= length;
                queue(&mut connection.output, answer);
            }
            Some(message) = core::future::poll_fn(|context| subscriptions.poll_message(context, endpoint.max_response)), if !full => {
                if let Some(end) = streamed(message, &mut connection.output) { break end; }
            }
            never = connection.output.settled(&connection.stream) => match never {},
            ready = writable(&connection.stream, &mut pacing.output), if writing => {
                if let Err(end) = ready { break end; }
                if let Err(end) = pacing.write(&mut connection.output, &connection.stream) { break end; }
            }
            received = session.receive(&mut connection.read, &connection.stream, &connection.shared.budget,
                endpoint.max_body, &pacing.paused, &pacing.data), if !holding => {
                pacing.heard = tokio::time::Instant::now();
                if let Some(end) = answered(received, &mut connection.output, &mut session) { break end; }
            }
        }
    };
    crate::rpc::server::connection::pin_recv(&connection.stream, &mut session.recv_unlocked);
    connection.read = Buffer::default();
    end
}

/// Whether incomplete input has expired. A connection that waits for credit and holds none keeps no
/// other waiting, so its deadline starts with the grant.
#[expect(
    clippy::disallowed_types,
    reason = "the loop and the receive branch of one task share the pause flag"
)]
fn poll_input_deadline(
    data: &Observed,
    paused: &Cell<bool>,
    buffered: usize,
    last_data: &mut Option<tokio::time::Instant>,
    socket: &mut crate::sockets::Socket,
    context: &mut core::task::Context<'_>,
) -> Poll<()> {
    if paused.get() && buffered == 0 {
        data.set(Some(tokio::time::Instant::now()));
        socket.requested();
        return Poll::Pending;
    }
    if let Some(started) = data.get() {
        if *last_data != Some(started) {
            *last_data = Some(started);
            socket.requested();
        }
        socket.waiting_since(started);
    }
    socket.poll_expired(context)
}

/// The calls of a WebSocket connection, holding its subscriptions.
fn calls(
    connection: &Connection,
    id: ConnectionId,
    paused: tokio::sync::watch::Receiver<bool>,
) -> Calls {
    let endpoint = &connection.endpoint;
    let calls = connection.calls(
        id,
        Some(call::Subscriptions::new(
            endpoint.max_subscriptions,
            Arc::clone(&connection.shared.ids),
            endpoint.max_response,
            Arc::clone(&connection.shared.budget.root),
        )),
        Some(paused),
    );
    crate::rpc::server::observe_subscription(&calls);
    calls
}

async fn stopped(mut stop: tokio::sync::watch::Receiver<bool>) {
    let _stopped_guard = stop.wait_for(|stopped| *stopped).await;
}

/// Waits for a write or the deadline of the queued output.
fn writable(
    stream: &tokio::net::TcpStream,
    stalled: &mut Option<Pin<Box<tokio::time::Sleep>>>,
) -> impl Future<Output = Result<(), End>> {
    core::future::poll_fn(move |context| {
        if let Some(deadline) = stalled
            && deadline.as_mut().poll(context).is_ready()
        {
            return Poll::Ready(Err(End::Stalled));
        }
        stream.poll_write_ready(context).map_err(|_| End::Gone)
    })
}

fn next_answer(running: &mut Waiting<'_>) -> impl Future<Output = Option<(Option<Reply>, usize)>> {
    core::future::poll_fn(move |context| match running {
        Some(running) => running.poll_next_unpin(context),
        None => Poll::Ready(None),
    })
}

/// Queues a subscription's message, or ends the connection where it is too large or over budget.
fn streamed(
    message: Result<Chunk, MessageError>,
    writer: &mut crate::rpc::server::connection::Output,
) -> Option<End> {
    match message {
        Ok(message) => frame(writer, TEXT, message),
        Err(MessageError::TooLarge) => return Some(End::Close(MESSAGE_TOO_BIG)),
        Err(MessageError::BudgetExhausted) => return Some(End::Stalled),
    }
    None
}

/// Acts on what the session received: a control frame is answered, and a close ends the connection.
fn answered(
    received: Result<Received, End>,
    writer: &mut crate::rpc::server::connection::Output,
    session: &mut Session,
) -> Option<End> {
    let (opcode, start, end) = match received {
        Err(end) => return Some(end),
        Ok(Received::Bytes) => return None,
        Ok(Received::Control { opcode, start, end }) => (opcode, start, end),
    };
    let payload =
        session.input.bytes.get(start..end).expect("a received control frame lies in its input");
    match opcode {
        PING if writer.full() => session.pong = Some(Vec::from(payload)),
        PING => frame(writer, PONG, Chunk::from(Vec::from(payload))),
        PONG => {}
        CLOSE => return Some(closing(writer, payload)),
        _ => unreachable!("a validated control frame"),
    }
    session.consume(end);
    None
}

/// The timers and flags the serving loop shares with its receive branch.
struct Pacing {
    #[expect(
        clippy::disallowed_types,
        reason = "the loop and the receive branch of one task share the pause flag"
    )]
    paused: Cell<bool>,
    data: Observed,
    last_data: Option<tokio::time::Instant>,
    was_paused: bool,
    ping: tokio::time::Interval,
    /// When pending output closes the session unless the socket keeps pace, none while nothing is
    /// pending.
    output: Option<Pin<Box<tokio::time::Sleep>>>,
    drain_started: Option<tokio::time::Instant>,
    drained_bytes: usize,
    /// When the session last received input.
    heard: tokio::time::Instant,
    /// The pings at which the session had received nothing for `INACTIVE`, never reset, as
    /// jsonrpsee counts them.
    missed: usize,
}

impl Pacing {
    fn new(writer: &mut crate::rpc::server::connection::Output) -> Self {
        // reason: the SDK pings at once (jsonrpsee `ws.rs:209-215`); the interval's first tick is a
        // period later.
        frame(writer, PING, Chunk::from(Vec::new()));
        let mut ping = tokio::time::interval(crate::sockets::KEEPALIVE);
        // reason: ticks a stalled thread missed are not periods the client was idle; they are
        // skipped, so a data message read late is never followed by inactivity it did not have.
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping.reset();
        #[expect(
            clippy::disallowed_types,
            reason = "the loop and the receive branch of one task share the pause flag"
        )]
        let paused = Cell::new(false);
        Self {
            paused,
            data: Observed::new(None),
            last_data: None,
            was_paused: false,
            ping,
            output: None,
            drain_started: None,
            drained_bytes: 0,
            heard: tokio::time::Instant::now(),
            missed: 0,
        }
    }

    fn ping(&mut self, writer: &mut crate::rpc::server::connection::Output) -> Result<(), End> {
        if self.heard.elapsed() >= INACTIVE {
            self.missed += 1;
            if self.missed == MISSED {
                return Err(End::Close(NORMAL));
            }
        }
        frame(writer, PING, Chunk::from(Vec::new()));
        Ok(())
    }

    fn write(
        &mut self,
        writer: &mut crate::rpc::server::connection::Output,
        stream: &tokio::net::TcpStream,
    ) -> Result<usize, End> {
        if let Some(deadline) = &self.output {
            let deadline = deadline.deadline();
            return self.write_window(writer, stream, deadline);
        }
        let Ok(pending) = writer.write_pending(stream) else { return Err(End::Gone) };
        if pending != 0 {
            self.written(0, pending);
        }
        Ok(pending)
    }

    fn write_window(
        &mut self,
        writer: &mut crate::rpc::server::connection::Output,
        stream: &tokio::net::TcpStream,
        deadline: tokio::time::Instant,
    ) -> Result<usize, End> {
        if tokio::time::Instant::now() >= deadline {
            return Err(End::Stalled);
        }
        let before = writer.pending();
        let Ok(pending) = writer.write_pending(stream) else { return Err(End::Gone) };
        self.written(before - pending, pending);
        Ok(pending)
    }

    /// Settles the output deadline after a write: extended while the client keeps pace with
    /// `MIN_DRAIN_BYTES_PER_SEC` past the initial `KEEPALIVE_TIMEOUT` window.
    fn written(&mut self, written: usize, pending: usize) {
        if pending == 0 {
            self.output = None;
            self.drain_started = None;
            self.drained_bytes = 0;
            return;
        }
        let now = tokio::time::Instant::now();
        let deadline = now + crate::sockets::KEEPALIVE_TIMEOUT;
        match &mut self.output {
            Some(stalled) => {
                if written > 0 {
                    let started = *self.drain_started.get_or_insert(now);
                    self.drained_bytes = self.drained_bytes.saturating_add(written);
                    if crate::rpc::server::connection::keeps_pace(started, self.drained_bytes) {
                        stalled.as_mut().reset(deadline);
                    }
                }
            }
            None => {
                self.drain_started = Some(now);
                self.drained_bytes = written;
                self.output = Some(Box::pin(tokio::time::sleep_until(deadline)));
            }
        }
    }
}

/// Reads the frames in the buffer and settles the state before the next wait: pauses, the
/// socket's deadline, held pongs and one write of the answers.
fn prepare<'calls>(
    connection: &mut Connection,
    calls: &'calls Calls,
    running: &mut Waiting<'calls>,
    session: &mut Session,
    limiter: Option<&'calls Limiter>,
    max_body: usize,
    pacing: &mut Pacing,
) -> Result<usize, End> {
    if !connection.read.bytes().is_empty() {
        observed(&pacing.data);
    }
    frames(
        &mut connection.read,
        &mut connection.output,
        calls,
        running,
        session,
        max_body,
        limiter,
    )?;
    let holding = session.holding(max_body);
    if pacing.paused.get() || holding {
        pacing.was_paused = true;
    } else if pacing.was_paused {
        // reason: the peer could not be heard while the server paused reading.
        pacing.heard = tokio::time::Instant::now();
        pacing.was_paused = false;
    }
    let between_messages =
        !session.fragmented && session.discard == 0 && connection.read.bytes().is_empty();
    if between_messages {
        crate::rpc::server::connection::pin_recv(&connection.stream, &mut session.recv_unlocked);
        session.upload = None;
    }
    // reason: unread messages held at the bound are not input the client withholds.
    if holding || between_messages && session.probed == 0 {
        pacing.data.set(None);
        pacing.last_data = None;
    }
    if let Some(started) = pacing.data.get() {
        if pacing.last_data != Some(started) {
            pacing.last_data = Some(started);
            connection.socket.requested();
        }
        connection.socket.waiting_since(started);
    } else if !pacing.paused.get() {
        connection.socket.requested();
    }
    // reason: an idle connection holds no read buffer, as an idle HTTP connection holds none.
    if connection.read.bytes().is_empty() && !session.fragmented {
        connection.read = Buffer::default();
    }
    if !connection.output.full()
        && let Some(pong) = session.pong.take()
    {
        frame(&mut connection.output, PONG, Chunk::from(pong));
    }
    // reason: the answers to every frame of one read leave in one write, before the wait.
    if connection.output.is_empty() {
        Ok(0)
    } else {
        pacing.write(&mut connection.output, &connection.stream)
    }
}

/// Closes the connection as `end` says and records its close.
async fn finish(connection: &mut Connection, end: End, opened: Option<std::time::Instant>) {
    if let End::Close(code) = end {
        // reason: a closing server sends nothing after the frame in progress but its close.
        connection.output.abandon();
        frame(&mut connection.output, CLOSE, Chunk::from(Vec::from(code.to_be_bytes())));
    }
    let clean = matches!(end, End::Answered | End::Close(_)) && !*connection.stop.borrow();
    if !matches!(end, End::Gone | End::Stalled) {
        // reason: a client that stalls the close's output has gone (`Output::flush`).
        let flushed = Box::pin(connection.output.flush(&connection.stream)).await.is_ok();
        if clean && flushed {
            tokio::select! {
                biased;
                _ = connection.stop.wait_for(|stopped| *stopped) => {}
                never = connection.output.settled(&connection.stream) => match never {},
                () = crate::listener::clean_close(
                    &connection.stream,
                    crate::sockets::KEEPALIVE_TIMEOUT,
                ) => {}
            }
        }
    }
    if let (Some(metrics), Some(opened)) = (&connection.shared.metrics, opened) {
        metrics.closed(opened);
    }
}

/// The receiving state between reads.
struct Session {
    /// Whether fragments of a message are arriving.
    fragmented: bool,
    /// Its unmasked fragments.
    message: usize,
    /// Payload bytes still to drop of a frame over the message bound.
    discard: usize,
    /// What the waiting and running calls hold: their messages' bytes and their futures'.
    waiting: usize,
    /// The payload of the latest ping not yet answered, held while output is full: RFC 6455
    /// 5.5.3 lets a pong answer only the most recent ping.
    pong: Option<Vec<u8>>,
    /// The first bytes of `input` in use: what one read brought of the next frames.
    probed: usize,
    input: Control,
    /// Receive-buffer unlock credit held while a large message (`> 64 KiB`) is arriving.
    recv_unlocked: Option<Charge>,
    upload: Option<Upload>,
}

/// A large message that is arriving: since when, and how much of its payload has.
struct Upload {
    started: tokio::time::Instant,
    payload: usize,
}

impl Upload {
    /// Moves the input deadline where more of the payload has arrived at pace.
    fn progress(&mut self, payload: usize, data: &Observed) {
        if payload > self.payload
            && crate::rpc::server::connection::keeps_pace(self.started, payload)
        {
            data.set(Some(tokio::time::Instant::now()));
        }
        self.payload = payload;
    }
}

/// Free the control allocation before returning its credit.
struct Control {
    bytes: Box<[u8; CONTROL_INPUT_BYTES]>,
    #[expect(
        dead_code,
        reason = "the drop returns the control buffer's credit after its allocation"
    )]
    credit: Receipt,
}

enum Received {
    Bytes,
    /// A control frame whose payload lies between `start` and `end` of the control input.
    Control {
        opcode: u8,
        start: usize,
        end: usize,
    },
}

impl Session {
    /// Whether the waiting calls hold the message bound, so no further message is read.
    const fn holding(&self, max_message: usize) -> bool {
        self.waiting >= max_message
    }

    fn new(credit: Receipt) -> Self {
        Self {
            fragmented: false,
            message: 0,
            discard: 0,
            waiting: 0,
            pong: None,
            probed: 0,
            input: Control { bytes: Box::new([0; CONTROL_INPUT_BYTES]), credit },
            recv_unlocked: None,
            upload: None,
        }
    }

    /// Stop at the current frame's end, so moving a message never copies another message.
    fn frame_credit(&self, header: &Header, maximum: usize, read: &Buffer) -> (usize, usize) {
        let length = self.message + header.payload();
        if length > maximum {
            // The header alone lets frames refuse the message and discard its payload.
            let end = self.message + header.size;
            return (end, 2 * end);
        }
        let end = length + header.size;
        let credit = if header.fin {
            end.max(read.bytes().capacity()) + input::websocket_workspace(length)
        } else {
            // Only the final fragment can dispatch. Until then cover replacement growth.
            2 * end
        };
        (end, credit)
    }

    /// Idle control frames use their retained protocol allocation, so a full input account cannot keep
    /// a peer from answering keepalive. Only a data frame obtains body completion credit.
    #[expect(
        clippy::disallowed_types,
        reason = "the loop and this branch of one task share the pause flag"
    )]
    async fn receive(
        &mut self,
        read: &mut Buffer,
        stream: &tokio::net::TcpStream,
        budgets: &Budgets,
        maximum: usize,
        paused: &Cell<bool>,
        data: &Observed,
    ) -> Result<Received, End> {
        if read.bytes().len() == self.message && self.discard == 0 {
            let received =
                core::future::poll_fn(|context| self.probe(stream, data, context)).await?;
            if let Received::Control { opcode: _, start: _, end: _ } = received {
                return Ok(received);
            }
            let header = Header::parse(self.probed()).expect("probe completed the data header");
            let total_payload = self.message.saturating_add(header.payload());
            let (limit, allowance) = self.frame_credit(&header, maximum, read);
            let Ok(()) = read.admit(budgets, allowance, paused).await else {
                return Err(End::Gone);
            };
            let arrived = self.probed.min(limit - self.message);
            let frame = self.probed().get(..arrived).expect("a part of the probed bytes");
            let Ok(()) = read.append(frame, limit) else { return Err(End::Gone) };
            self.consume(arrived);
            if header.fin && self.probed > 0 {
                // The bytes left begin a message of their own.
                data.set(None);
            }
            if total_payload > crate::listener::SOCKET_BUFFER_BYTES && total_payload <= maximum {
                crate::rpc::server::connection::unlock_recv(
                    stream,
                    &budgets.root,
                    &mut self.recv_unlocked,
                );
                let upload = self.upload.get_or_insert_with(|| Upload {
                    started: tokio::time::Instant::now(),
                    payload: 0,
                });
                upload.progress(read.bytes().len() - header.size, data);
            }
            return Ok(Received::Bytes);
        }
        let pending = read.bytes().get(self.message..).expect("the message is buffered");
        let (limit, allowance, whole) = if self.discard > 0 {
            crate::rpc::server::connection::pin_recv(stream, &mut self.recv_unlocked);
            self.upload = None;
            (self.discard, 2 * self.discard.min(input::READ_BYTES), true)
        } else if let Some(header) = Header::parse(pending) {
            let (limit, allowance) = self.frame_credit(&header, maximum, read);
            (limit, allowance, true)
        } else {
            // An upgrade can leave a partial header, including an empty final continuation.
            let limit = self.message + Header::needed(pending);
            (limit, limit + input::websocket_workspace(self.message), false)
        };
        let room = input::Room { maximum: limit, credit: allowance };
        let beyond: &mut [u8] = if whole { &mut *self.input.bytes } else { &mut [] };
        let before = read.bytes().len();
        let received = read
            .receive(stream, room, beyond, budgets, paused, |cx| input::ready(stream, cx))
            .await;
        match received {
            Ok(0) | Err(_) => Err(End::Gone),
            Ok(bytes) => {
                self.probed = bytes - (read.bytes().len() - before);
                let frame = read.bytes().get(self.message..).expect("the message is buffered");
                if let (Some(upload), Some(header)) = (&mut self.upload, Header::parse(frame)) {
                    upload.progress(read.bytes().len() - header.size, data);
                }
                Ok(Received::Bytes)
            }
        }
    }

    /// Reads up to a data frame's header or a whole control frame, with what follows it.
    /// Progress lives in the session because other select branches may cancel reception.
    fn probe(
        &mut self,
        stream: &tokio::net::TcpStream,
        data: &Observed,
        context: &mut core::task::Context<'_>,
    ) -> Poll<Result<Received, End>> {
        // Bound: read one header and any control payload, yielding on stalled reads.
        loop {
            let begun = self.probed().first().is_some_and(|first| first & 0x8 == 0);
            let unobserved = begun && data.get().is_none();
            if unobserved {
                observed(data);
            }
            if let Some(header) = Header::parse(self.probed()) {
                header.validate()?;
                if header.opcode & 0x8 == 0 {
                    return Poll::Ready(Ok(Received::Bytes));
                }
                let (start, end) = (header.size, header.size + header.payload());
                if self.probed >= end {
                    return Poll::Ready(Ok(self.control(&header, start, end)));
                }
            }
            if unobserved {
                // Register the absolute incomplete-input deadline even when the next header
                // byte is not ready and reception returns Pending below.
                context.waker().wake_by_ref();
            }
            std::task::ready!(stream.poll_read_ready(context)).map_err(|_| End::Gone)?;
            let unread =
                self.input.bytes.get_mut(self.probed..).expect("the probed bytes lie in the input");
            match input::read_arrived(stream, &mut [std::io::IoSliceMut::new(unread)]) {
                Ok(0) => return Poll::Ready(Err(End::Gone)),
                Ok(bytes) => self.probed += bytes,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(_) => return Poll::Ready(Err(End::Gone)),
            }
        }
    }

    fn probed(&self) -> &[u8] {
        self.input.bytes.get(..self.probed).expect("the probed bytes lie in the control input")
    }

    /// Drops the first `length` probed bytes.
    fn consume(&mut self, length: usize) {
        #[expect(
            clippy::disallowed_methods,
            reason = "the probed bytes lie in the control input, and `length` of them are used"
        )]
        self.input.bytes.copy_within(length..self.probed, 0);
        self.probed -= length;
    }

    /// The control frame whose payload has all arrived, unmasked in place.
    fn control(&mut self, header: &Header, start: usize, end: usize) -> Received {
        if let Some(mask) = header.mask {
            let payload = self
                .input
                .bytes
                .get_mut(start..end)
                .expect("a received control frame lies in its input");
            unmask(payload, mask);
        }
        Received::Control { opcode: header.opcode, start, end }
    }
}

/// Handles every complete frame in `read`, then drops the bytes it used.
fn frames<'calls>(
    read: &mut Buffer,
    writer: &mut crate::rpc::server::connection::Output,
    calls: &'calls Calls,
    running: &mut Waiting<'calls>,
    session: &mut Session,
    max_message: usize,
    limiter: Option<&'calls Limiter>,
) -> Result<(), End> {
    // Bound: consume frames or discarded bytes until input runs short or the queue fills.
    loop {
        // reason: at the bound the next message stays unread until a waiting call ends, as the
        // SDK's server stops reading while its calls fill the connection's buffer.
        let between_messages = session.message == 0 && !session.fragmented && session.discard == 0;
        if between_messages && session.holding(max_message) {
            return Ok(());
        }
        if session.discard > 0 {
            let dropped = session.discard.min(read.bytes().len());
            remove(read.bytes_mut(), 0..dropped);
            session.discard -= dropped;
            if session.discard > 0 {
                return Ok(());
            }
        }
        let pending =
            read.bytes().get(session.message..).expect("the message lies in the read buffer");
        let Some(header) = Header::parse(pending) else { return Ok(()) };
        header.validate()?;
        let control = header.opcode & 0x8 != 0;
        let length = header.payload();
        if !control && session.message + length > max_message {
            let consumed = session.message + header.size;
            remove(read.bytes_mut(), 0..consumed);
            session.message = 0;
            session.fragmented = false;
            let arrived = session.probed.min(length);
            session.consume(arrived);
            session.discard = length - arrived;
            let max = u32::try_from(max_message).expect("the request bound is a u32");
            let error = MethodResponse::error(
                Id::Null,
                jsonrpsee::types::error::reject_too_big_request(max),
            );
            refuse(writer, calls, running, session, error, 0);
            continue;
        }
        let start = session.message + header.size;
        let end = start + length;
        let Some(payload) = read.bytes_mut().get_mut(start..end) else { return Ok(()) };
        if let Some(mask) = header.mask {
            unmask(payload, mask);
        }
        match (header.fin, header.opcode, session.fragmented) {
            (_, PING, _) if writer.full() => session.pong = Some(Vec::from(&*payload)),
            (_, PING, _) => frame(writer, PONG, Chunk::from(Vec::from(&*payload))),
            (_, PONG, _) => {}
            (_, CLOSE, _) => return Err(closing(writer, payload)),
            (fin, CONTINUE, true) | (fin, TEXT | BINARY, false) => {
                // Compact frame headers in place. A fragmented message has one allocation,
                // which the JSON parser borrows and a deferred call takes unchanged.
                let at = session.message;
                #[expect(
                    clippy::disallowed_methods,
                    reason = "get_mut above proved start..end lies in the buffer, and at is at most start"
                )]
                read.bytes_mut().copy_within(start..end, at);
                session.message += length;
                remove(read.bytes_mut(), session.message..end);
                if fin {
                    dispatch(read, writer, calls, running, session, limiter);
                } else {
                    session.fragmented = true;
                }
                continue;
            }
            _ => return Err(End::Close(NORMAL)),
        }
        // Control frames can arrive between fragments; remove only their own wire bytes.
        remove(read.bytes_mut(), session.message..end);
    }
}

/// Removes `range` from `read`.
///
/// # Panics
///
/// When `range` is not within `read`.
fn remove(read: &mut Vec<u8>, range: core::ops::Range<usize>) {
    #[expect(
        clippy::disallowed_methods,
        reason = "the panic of drain on a range outside the vector is this function's documented one"
    )]
    let _ = read.drain(range);
}

/// Answers the complete message at the front of `read`, in place or as a waiting call.
fn dispatch<'calls>(
    read: &mut Buffer,
    writer: &mut crate::rpc::server::connection::Output,
    calls: &'calls Calls,
    running: &mut Waiting<'calls>,
    session: &mut Session,
    limiter: Option<&'calls Limiter>,
) {
    session.fragmented = false;
    let length = session.message;
    session.message = 0;
    let message = read.bytes().get(..length).expect("a complete message lies in the read buffer");
    let Some((shape, body)) = call::shape(message) else {
        refuse(writer, calls, running, session, parse_error(), length);
        remove(read.bytes_mut(), 0..length);
        return;
    };
    let shape = if writer.full() {
        shape
    } else {
        match calls.inline(shape, body, limiter) {
            Inline::Answered(answer) => {
                queue(writer, answer);
                remove(read.bytes_mut(), 0..length);
                return;
            }
            Inline::Deferred(deferred) => deferred,
        }
    };
    let start = length - body.len();
    let work = read.workspace(input::websocket_workspace(length));
    let mut owned = read.message(length);
    owned.seal(0);
    remove(owned.bytes_mut(), 0..start);
    wait(calls, running, session, shape, Message { body: owned, work }, limiter);
}

/// XORs `payload` with `mask` from its first byte, eight bytes at a time.
fn unmask(payload: &mut [u8], mask: [u8; MASK_BYTES]) {
    let [one, two, three, four] = mask;
    let word = u64::from_le_bytes([one, two, three, four, one, two, three, four]);
    let (words, rest) = payload.as_chunks_mut::<8>();
    for bytes in words {
        *bytes = (u64::from_le_bytes(*bytes) ^ word).to_le_bytes();
    }
    // reason: the tail has at most seven bytes and the repeated mask word has eight.
    for (byte, key) in rest.iter_mut().zip(word.to_le_bytes()) {
        *byte ^= key;
    }
}

/// The answer to the client's close: its code echoed, 1002 for a code RFC 6455 forbids, an
/// empty close for none; a reason that is not UTF-8 is a protocol error (`close_answer`).
fn closing(writer: &mut crate::rpc::server::connection::Output, payload: &[u8]) -> End {
    let Some((code, reason)) = payload.split_first_chunk::<2>() else {
        frame(writer, CLOSE, Chunk::from(Vec::new()));
        return End::Answered;
    };
    if core::str::from_utf8(reason).is_err() {
        return End::Close(NORMAL);
    }
    let code = u16::from_be_bytes(*code);
    let code = match code {
        1000..=1003 | 1007..=1011 | 1012 | 1013 | 1015 | 3000..=4999 => code,
        _ => 1002,
    };
    frame(writer, CLOSE, Chunk::from(Vec::from(code.to_be_bytes())));
    End::Answered
}

/// Queues `body` as a call that waits for admission and runs beside the connection.
fn wait<'calls>(
    calls: &'calls Calls,
    running: &mut Waiting<'calls>,
    session: &mut Session,
    shape: Shape,
    mut message: Message,
    limiter: Option<&'calls Limiter>,
) {
    let extra = match &shape {
        Shape::Returned(returned) => returned.bytes_capacity(),
        Shape::Single | Shape::Batch | Shape::Pending { id: _, point: _ } => 0,
    };
    let length = message.body.bytes().len().saturating_add(extra);
    hold(
        running,
        session,
        async move || {
            calls.answer(shape, message.body.bytes(), limiter, Some(&mut message.work)).await
        },
        length,
    );
}

/// Queues a refusal's answer, or holds it as a waiting call while output is full.
fn refuse<'calls>(
    writer: &mut crate::rpc::server::connection::Output,
    calls: &'calls Calls,
    running: &mut Waiting<'calls>,
    session: &mut Session,
    answer: MethodResponse,
    bytes: usize,
) {
    let cost = bytes.max(answer.as_result().len());
    let reply = charge_refusal(&calls.answers, answer);
    if writer.full() {
        hold(
            running,
            session,
            async move || {
                calls.connection.ready().await;
                Some(reply)
            },
            cost,
        );
        return;
    }
    queue(writer, Some(reply));
}

fn charge_refusal(answers: &Arc<Budget>, answer: MethodResponse) -> Reply {
    let raw = answer.into_result().into_bytes();
    let total = raw.capacity().saturating_add(Chunk::charged_metadata());
    match answers.try_charge(total) {
        Ok(charge) => Reply::Refusal(Chunk::charged(raw, charge)),
        Err(_) => Reply::Refusal(Chunk::from(bytes::Bytes::from_static(REFUSAL_FALLBACK))),
    }
}

/// Holds `call`, of a message of `bytes`, among the waiting calls; once they hold the message
/// bound in bytes and futures the session reads no further message until one ends (`frames`).
fn hold<'calls, Call: Future<Output = Option<Reply>> + 'calls, Make: FnOnce() -> Call + 'calls>(
    running: &mut Waiting<'calls>,
    session: &mut Session,
    call: Make,
    bytes: usize,
) {
    let cost = bytes + size_of::<Call>();
    session.waiting += cost;
    // The future is built in its allocation: one built first stays whole on the stack through the
    // allocation failure path and is copied in full, though only its captures are written.
    let future = Box::write(Box::new_uninit(), async move { (call().await, cost) });
    running.get_or_insert_with(FuturesUnordered::new).push(Box::into_pin(future));
}

/// Queues a call's answer as a text frame and then honours its completion sender
/// (`ws.rs:166-184`); a subscription's answer is already in its sink.
fn queue(writer: &mut crate::rpc::server::connection::Output, answer: Option<Reply>) {
    match answer {
        Some(Reply::Native(answer)) => {
            let success = answer.is_success();
            let (bytes, notify) = answer.into_parts();
            frame(writer, TEXT, Chunk::from(bytes));
            if let Some(notify) = notify {
                notify.notify(success);
            }
        }
        Some(Reply::Batch(answers)) => frame(writer, TEXT, Chunk::from(answers)),
        Some(Reply::Refusal(chunk)) => frame(writer, TEXT, chunk),
        Some(Reply::Subscription { bytes: _, success: _ }) | None => {}
    }
}

/// One unmasked final frame.
fn frame(writer: &mut crate::rpc::server::connection::Output, opcode: u8, payload: Chunk) {
    let length = payload.as_slice().len();
    let (bytes, size) = header(opcode, length);
    // reason: control frames stay in one chunk; an owned answer stays with its allocation charge.
    if let Chunk::Bytes(payload) = &payload
        && length <= CONTROL_BYTES
    {
        let mut whole = Vec::with_capacity(size + length);
        whole.extend_from_slice(bytes.get(..size).expect("a header size is within its bytes"));
        whole.extend_from_slice(payload);
        writer.push(Chunk::Bytes(whole));
        return;
    }
    writer.push(Chunk::Header {
        bytes,
        // reason: a header is at most 10 bytes.
        length: u8::try_from(size).expect("a header is at most ten bytes"),
    });
    writer.push(payload);
}

/// The header of an unmasked final frame of `length` payload bytes, and its size.
fn header(opcode: u8, length: usize) -> ([u8; UNMASKED_HEADER_BYTES], usize) {
    let first = 0x80 | opcode;
    if let Ok(short) = u8::try_from(length)
        && short < LENGTH_16
    {
        return ([first, short, 0, 0, 0, 0, 0, 0, 0, 0], 2);
    }
    if let Ok(short) = u16::try_from(length) {
        let [high, low] = short.to_be_bytes();
        return ([first, LENGTH_16, high, low, 0, 0, 0, 0, 0, 0], 4);
    }
    let long = u64::try_from(length).expect("a length fits a u64");
    let [one, two, three, four, five, six, seven, eight] = long.to_be_bytes();
    ([first, LENGTH_64, one, two, three, four, five, six, seven, eight], 10)
}

fn parse_error() -> MethodResponse {
    MethodResponse::error(Id::Null, ErrorObject::from(ErrorCode::ParseError))
}

/// A frame's header.
struct Header {
    fin: bool,
    reserved: bool,
    opcode: u8,
    mask: Option<[u8; MASK_BYTES]>,
    length: u64,
    /// The header's bytes.
    size: usize,
}

impl Header {
    /// The header at the start of `bytes`, `None` until it has arrived.
    fn parse(bytes: &[u8]) -> Option<Self> {
        let (&first, &second) = (bytes.first()?, bytes.get(1)?);
        let (length, mut size) = match second & 0x7F {
            LENGTH_16 => {
                let length = bytes.get(2..)?.first_chunk::<2>()?;
                (u64::from(u16::from_be_bytes(*length)), 4)
            }
            LENGTH_64 => {
                let length = bytes.get(2..)?.first_chunk::<8>()?;
                (u64::from_be_bytes(*length), 10)
            }
            short => (u64::from(short), 2),
        };
        let mask = if second & 0x80 != 0 {
            let mask = *bytes.get(size..)?.first_chunk::<MASK_BYTES>()?;
            size += MASK_BYTES;
            Some(mask)
        } else {
            None
        };
        Some(Self {
            fin: first & 0x80 != 0,
            reserved: first & 0x70 != 0,
            opcode: first & 0x0F,
            mask,
            length,
            size,
        })
    }

    fn needed(bytes: &[u8]) -> usize {
        let Some(second) = bytes.get(1) else { return 2 };
        let length = match second & 0x7F {
            LENGTH_16 => 4,
            LENGTH_64 => 10,
            _ => 2,
        };
        length + if second & 0x80 != 0 { 4 } else { 0 }
    }

    fn validate(&self) -> Result<(), End> {
        let refused = self.reserved
            || matches!(self.opcode, 0x3..=0x7 | 0xB..=0xF)
            || self.length > FRAME_BYTES;
        let bad_control = self.opcode & 0x8 != 0
            && (!self.fin || self.length > crate::cast::widen_usize_to_u64(CONTROL_BYTES));
        if refused || bad_control {
            return Err(End::Close(NORMAL));
        }
        Ok(())
    }

    /// The payload's length: a validated frame's is within the frame bound.
    fn payload(&self) -> usize {
        usize::try_from(self.length).expect("a validated frame length fits a usize")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use jsonrpsee::RpcModule;
    use jsonrpsee::core::server::{ConnectionId, MethodResponse};
    use jsonrpsee::types::{ErrorCode, ErrorObjectOwned, Id, Params};
    use shukuzo_test_utils::wait;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpSocket, TcpStream};

    use crate::rpc::server::call::{Calls, Reply, Shape, Subscriptions};
    use crate::rpc::server::connection::{self, Output};
    use crate::rpc::server::metrics::Transport;
    use crate::rpc::server::outlet;

    /// All pings are already in one read. The last arrives behind full output and the
    /// client sends nothing more to wake the writer.
    #[tokio::test]
    async fn a_ping_behind_full_output_is_answered_without_further_input() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, peer) = listener.accept().await.unwrap();
        socket.writable().await.unwrap();
        let (mut connection, _stop) =
            connection::tests::connection(socket, peer, crate::sockets::FIRST_REQUEST);
        connection
            .read
            .admit(
                &connection.shared.budget,
                crate::rpc::server::input::websocket_completion(connection.endpoint.max_body),
                &Default::default(),
            )
            .await
            .unwrap();
        let input = connection.read.bytes_mut();
        let mut expected = vec![0x89, 0];
        while expected.len() < connection::WRITE_BYTES {
            input.extend([0x89, 0xFD, 0, 0, 0, 0]);
            input.extend([1; 125]);
            expected.extend([0x8A, 125]);
            expected.extend([1; 125]);
        }
        input.extend([0x89, 0x81, 0, 0, 0, 0, b'x']);
        expected.extend([0x8A, 1, b'x']);
        let mut received = vec![0; expected.len()];
        let _ = wait::value(
            "the held pong follows the drained output",
            wait::ANSWER,
            || "no further input".to_owned(),
            async {
                crate::rpc::server::websocket::serve(connection, ConnectionId(0), None).await;
                "the WebSocket closed".to_owned()
            },
            client.read_exact(&mut received),
        )
        .await
        .unwrap();
        assert_eq!(received, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_whole_message_outwaits_a_full_account() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, peer) = listener.accept().await.unwrap();
        let (mut connection, _stop) =
            connection::tests::connection(socket, peer, crate::sockets::FIRST_REQUEST);
        let mut module = RpcModule::new(());
        let _ = module.register_method("system_name", |_, _, _| "Shukuzo").unwrap();
        connection.methods = Arc::new(module.into());
        let root = Arc::new(shukuzo_core::memory::Budget::try_new(4 << 20).unwrap());
        Arc::get_mut(&mut connection.shared).unwrap().budget =
            crate::rpc::server::tests::budgets(Arc::clone(&root));
        let control = crate::rpc::server::websocket::CONTROL_INPUT_BYTES;
        connection
            .read
            .admit(&connection.shared.budget, control, &Default::default())
            .await
            .unwrap();
        let occupied = root.charge(root.remaining()).unwrap();
        let request = text_frame(br#"{"jsonrpc":"2.0","id":1,"method":"system_name"}"#);
        client.write_all(&request).await.unwrap();
        let answer = br#"{"jsonrpc":"2.0","id":1,"result":"Shukuzo"}"#;
        // The first ping, and the answer's frame.
        let mut received = vec![0; 2 + 2 + answer.len()];
        let exchanged = async {
            tokio::time::sleep(2 * crate::sockets::FIRST_REQUEST).await;
            assert_eq!(root.waiting(), 1);
            drop(occupied);
            let _ = client.read_exact(&mut received).await.unwrap();
        };
        tokio::select! {
            () = crate::rpc::server::websocket::serve(connection, ConnectionId(0), None) => {
                panic!("the WebSocket closed")
            }
            () = exchanged => {}
        }
        assert!(received.ends_with(answer));
    }

    /// Pending output's deadline holds while the socket takes nothing and restarts at any byte
    /// it takes, however much is still pending.
    #[tokio::test(start_paused = true)]
    async fn pending_output_closes_only_when_nothing_drains() {
        let mut output = Output::default();
        let mut pacing = crate::rpc::server::websocket::Pacing::new(&mut output);
        let opened = tokio::time::Instant::now();
        pacing.written(0, 100);
        tokio::time::advance(crate::sockets::KEEPALIVE_TIMEOUT / 2).await;
        pacing.written(0, 100);
        assert_eq!(
            pacing.output.as_ref().unwrap().deadline(),
            opened + crate::sockets::KEEPALIVE_TIMEOUT
        );
        pacing.written(1, 99 + 1000);
        assert_eq!(
            pacing.output.as_ref().unwrap().deadline(),
            tokio::time::Instant::now() + crate::sockets::KEEPALIVE_TIMEOUT
        );
        tokio::time::advance(crate::sockets::KEEPALIVE_TIMEOUT / 2).await;
        pacing.written(1099, 0);
        assert!(pacing.output.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn queued_output_expires_independently_of_keepalive() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let mut output = Output::default();
        let mut pacing = crate::rpc::server::websocket::Pacing::new(&mut output);
        pacing.written(0, output.pending());
        pacing.paused.set(true);
        tokio::time::advance(crate::sockets::KEEPALIVE_TIMEOUT).await;
        assert!(matches!(
            pacing.write(&mut output, &socket),
            Err(crate::rpc::server::websocket::End::Stalled)
        ));
        assert!(!output.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_websocket_whose_client_takes_no_texts_ends() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, peer) = listener.accept().await.unwrap();
        let (mut connection, _stop) =
            connection::tests::connection(socket, peer, crate::sockets::FIRST_REQUEST);
        let ended = Arc::new(tokio::sync::Notify::new());
        let mut module = RpcModule::from_arc(Arc::clone(&ended));
        let _ = module
            .register_subscription("sub", "item", "unsub", async |_, pending, ended, ext| {
                let sink = pending.accept().await.unwrap();
                let text = "x".repeat(outlet::ROOM_BYTES);
                let raw = serde_json::value::to_raw_value(&text).unwrap();
                while crate::rpc::subscriptions::send(&sink, &raw, &outlet::of(&ext)).await {}
                ended.notify_one();
            })
            .unwrap();
        connection.methods = Arc::new(module.into());
        let control = crate::rpc::server::websocket::CONTROL_INPUT_BYTES;
        connection
            .read
            .admit(&connection.shared.budget, control, &Default::default())
            .await
            .unwrap();
        client.write_all(&text_frame(br#"{"jsonrpc":"2.0","id":1,"method":"sub"}"#)).await.unwrap();
        let since = tokio::time::Instant::now();
        crate::rpc::server::websocket::serve(connection, ConnectionId(0), None).await;
        let elapsed = since.elapsed();
        assert!(elapsed >= crate::sockets::KEEPALIVE_TIMEOUT, "{elapsed:?}");
        assert!(elapsed < crate::sockets::KEEPALIVE, "{elapsed:?}");
        ended.notified().await;
    }

    #[tokio::test]
    async fn sdk_subscription_reply_keeps_its_charge_through_output() {
        let mut module = RpcModule::new(());
        let _ = module
            .register_subscription(
                "state_subscribeStorage",
                "state_storage",
                "state_unsubscribeStorage",
                async move |_, pending, _, _| {
                    drop(pending.accept().await);
                },
            )
            .unwrap();
        let mut calls = crate::rpc::server::call::tests::calls(module, Vec::new(), 4 << 20);
        calls.transport = Transport::Ws;
        calls.subscriptions = Some(Subscriptions::new(
            1,
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            4 << 20,
            Arc::clone(&calls.answers),
        ));
        let root = Arc::clone(&calls.answers);
        let body = serde_json::json!({
            "jsonrpc":"2.0", "id":"x".repeat(1 << 20),
            "method":"state_subscribeStorage", "params":[[]],
        })
        .to_string();
        let reply = wait::completed(
            "the SDK accepts the subscription",
            calls.answer(Shape::Single, body.as_bytes(), None, None),
        )
        .await
        .unwrap();
        let expected = match &reply {
            Reply::Subscription { bytes, success } => {
                assert!(*success);
                bytes.to_vec()
            }
            Reply::Native(_) | Reply::Batch(_) | Reply::Refusal(_) => {
                panic!("an SDK subscription response")
            }
        };
        let mut output = Output::default();
        crate::rpc::server::websocket::queue(&mut output, Some(reply));
        let charged = root.limit() - root.remaining();
        assert!(
            charged >= expected.len(),
            "the SDK channel retains {} reply bytes but charges only {charged}",
            expected.len()
        );
        assert!(
            charged <= 3 * expected.len() + 4096,
            "unused SDK workspace stayed charged: {charged}"
        );
        let subscriptions = calls.subscriptions.as_ref().unwrap();
        let message = wait::completed(
            "the SDK reply leaves its channel",
            core::future::poll_fn(|context| {
                subscriptions.poll_message(context, calls.max_response)
            }),
        )
        .await
        .unwrap()
        .unwrap();
        crate::rpc::server::websocket::frame(
            &mut output,
            crate::rpc::server::websocket::TEXT,
            message,
        );
        let charged = root.limit() - root.remaining();
        assert!(charged >= expected.len());
        assert!(
            charged <= expected.len() + 4096,
            "the SDK original remained after delivery: {charged}"
        );

        let listener = TcpSocket::new_v4().unwrap();
        listener.set_send_buffer_size(1024).unwrap();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(1).unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        wait::completed("the subscription output socket is writable", socket.writable())
            .await
            .unwrap();
        output.write(&socket).unwrap();
        assert!(!output.is_empty(), "the large reply must remain partly queued");
        assert!(root.limit() - root.remaining() >= expected.len());
        let (header, size) = crate::rpc::server::websocket::header(
            crate::rpc::server::websocket::TEXT,
            expected.len(),
        );
        let mut framed = Vec::from(&header[..size]);
        framed.extend_from_slice(&expected);
        let received = async {
            let mut bytes = vec![0; framed.len()];
            let _ = client.read_exact(&mut bytes).await.unwrap();
            assert_eq!(bytes, framed);
            client.shutdown().await.unwrap();
        };
        wait::completed(
            "the charged subscription reply finishes writing",
            futures::future::join(output.flush(&socket), received),
        )
        .await
        .0
        .unwrap();
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn subscription_channel_matches_ids_and_releases_each_owner() {
        let error =
            ErrorObjectOwned::owned(4003, "rejected\"\n", Some(serde_json::json!([null, true])));
        let rejected = error.clone();
        let mut module = RpcModule::new(());
        let _ = module
            .register_subscription(
                "state_subscribeStorage",
                "state_storage",
                "state_unsubscribeStorage",
                move |params, pending, _, _| {
                    let rejected = rejected.clone();
                    async move {
                        match params.one::<Option<bool>>().unwrap() {
                            Some(true) => drop(pending.accept().await),
                            Some(false) => pending.reject(rejected).await,
                            None => drop(pending),
                        }
                    }
                },
            )
            .unwrap();
        let mut calls = crate::rpc::server::call::tests::calls(module, Vec::new(), 4096);
        calls.subscriptions = Some(Subscriptions::new(
            32,
            Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
            4096,
            Arc::clone(&calls.answers),
        ));
        let root = Arc::clone(&calls.answers);
        let subscriptions = calls.subscriptions.as_ref().unwrap();
        let mut original = Vec::new();
        let mut output = Output::default();
        for id in [
            Id::Null,
            Id::Number(1),
            Id::Number(10),
            Id::Str("quote\"\n\u{d55c}".into()),
            Id::Number(1),
        ] {
            for accepted in [Some(true), Some(false), None] {
                let body = serde_json::json!({"jsonrpc":"2.0", "id":id,
                    "method":"state_subscribeStorage", "params":[accepted]})
                .to_string();
                let reply = wait::completed(
                    "the subscription callback finishes",
                    calls.answer(Shape::Single, body.as_bytes(), None, None),
                )
                .await
                .unwrap();
                match accepted {
                    Some(accepted) => {
                        let Reply::Subscription { bytes, success } = &reply else {
                            panic!("an SDK subscription response")
                        };
                        assert_eq!(*success, accepted);
                        if !accepted {
                            assert_eq!(
                                bytes.as_ref(),
                                MethodResponse::subscription_error(id.clone(), error.clone())
                                    .as_result()
                                    .as_bytes()
                            );
                        }
                        let message = core::future::poll_fn(|context| {
                            subscriptions.poll_message(context, calls.max_response)
                        });
                        let message = wait::completed(
                            "a charged acknowledgement leaves its channel",
                            message,
                        )
                        .await
                        .unwrap()
                        .unwrap();
                        assert_eq!(message.as_slice(), bytes.as_ref());
                        crate::rpc::server::websocket::frame(
                            &mut output,
                            crate::rpc::server::websocket::TEXT,
                            message,
                        );
                        original.push(reply);
                    }
                    None => {
                        let Reply::Native(answer) = reply else {
                            panic!("a dropped pending subscription answers a budgeted error")
                        };
                        assert!(!answer.is_success());
                        let expected = MethodResponse::error(id.clone(), ErrorCode::InternalError);
                        let (bytes, notify) = answer.into_parts();
                        assert_eq!(bytes.as_ref(), expected.as_result().as_bytes());
                        assert!(notify.is_none());
                        crate::rpc::server::websocket::queue(
                            &mut output,
                            Some(Reply::Batch(bytes)),
                        );
                    }
                }
            }
        }
        drop(output);
        assert!(
            root.remaining() < root.limit(),
            "the SDK's original copies still own their charges"
        );
        let mut output = Output::default();
        for reply in original {
            crate::rpc::server::websocket::queue(&mut output, Some(reply));
        }
        assert!(output.is_empty());
        assert_eq!(root.remaining(), root.limit());
    }

    #[tokio::test]
    async fn native_websocket_output_keeps_its_charge() {
        let entries = crate::rpc::answer::tests::native_entries();
        let crate::rpc::server::Entry::Native(producer) = &entries[0].1 else {
            panic!("a native entry")
        };
        let response = crate::rpc::answer::tests::response(4096, &Id::Number(1));
        let budget = Arc::clone(response.budget());
        let answer = crate::rpc::answer::native(
            producer,
            Id::Number(1),
            Params::new(Some(r#"[{"Ok":null}]"#)),
            response,
            jsonrpsee::Extensions::new(),
        )
        .await
        .unwrap();
        let mut output = Output::default();
        crate::rpc::server::websocket::queue(&mut output, Some(Reply::Native(answer)));
        assert!(budget.remaining() < budget.bytes());
        drop(output);
        assert_eq!(budget.remaining(), budget.bytes());
    }

    const FULL_MAXIMUM: usize = 2 << 20;
    const FILL_BYTES: usize = 1 << 20;
    const RELEASE_WAIT: core::time::Duration = core::time::Duration::from_secs(2);

    async fn stalled_connection(
        module: RpcModule<()>,
        mut entries: crate::rpc::server::Entries,
        answers: Arc<shukuzo_core::memory::Budget>,
        pool_exempt: &[&'static str],
    ) -> (
        TcpStream,
        connection::tests::Owner,
        connection::Connection,
        Arc<tokio::sync::Notify>,
        usize,
    ) {
        let filled = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&filled);
        entries.push((
            "fill",
            crate::rpc::server::call::tests::point_entry(move |_, output| {
                output.reserve_exact(FILL_BYTES + 3);
                output.push(b'"');
                output.resize(output.len() + FILL_BYTES, b'x');
                output.push(b'"');
                notify.notify_one();
                Ok(())
            }),
        ));
        let (client, stream, peer, _) = connection::tests::fixed_buffers().await;
        let (mut connection, owner) =
            connection::tests::connection(stream, peer, crate::sockets::FIRST_REQUEST);
        connection.socket.requested();
        let endpoint = Arc::get_mut(&mut connection.endpoint).unwrap();
        endpoint.max_response = FULL_MAXIMUM;
        endpoint.message_buffer = 4;
        endpoint.max_subscriptions = 4;
        let shared = Arc::get_mut(&mut connection.shared).unwrap();
        shared.pool = Arc::new(crate::rpc::concurrency::Pool::new(1, None));
        shared.budget = crate::rpc::server::tests::budgets(answers);
        shared.entries = Arc::new(entries);
        shared.pool_exempt =
            Arc::new(crate::rpc::answer::PoolExempt(pool_exempt.iter().copied().collect()));
        connection.methods = Arc::new(jsonrpsee::core::server::Methods::from(module));
        connection
            .read
            .admit(
                &connection.shared.budget,
                crate::rpc::server::input::websocket_completion(connection.endpoint.max_body),
                &Default::default(),
            )
            .await
            .unwrap();
        connection.stream.writable().await.unwrap();
        let mut junk = 0;
        for _ in 0..3 {
            for chunk in [&[0_u8; 4096][..], &[0_u8][..]] {
                while let Ok(written) = connection.stream.try_write(chunk) {
                    junk += written;
                }
            }
            tokio::time::sleep(core::time::Duration::from_millis(10)).await;
        }
        assert!(junk > 0, "socket buffer was filled");
        (client, owner, connection, filled, junk)
    }

    fn text_frame(payload: &[u8]) -> Vec<u8> {
        crate::rpc::server::tests::wire::frame(
            crate::rpc::server::tests::wire::Fin::Final,
            1,
            payload,
        )
    }

    #[tokio::test]
    async fn a_native_call_returns_its_permit_and_allowance_behind_full_output() {
        let allowance = crate::rpc::answer::Request::allowance(
            FULL_MAXIMUM,
            0,
            crate::rpc::answer::Rendering::Native,
        );
        let answers = Arc::new(
            shukuzo_core::memory::Budget::try_new(
                allowance + FILL_BYTES + 17 * crate::rpc::answer::SMALL_BYTES,
            )
            .unwrap(),
        );
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release, gate) = futures::channel::oneshot::channel::<()>();
        let gate = futures::FutureExt::shared(gate);
        let signal = Arc::clone(&entered);
        let producer: Arc<crate::rpc::answer::Producer> = Arc::new(move |_, _, writer| {
            writer.bytes(&[0; crate::rpc::answer::SMALL_BYTES])?;
            signal.notify_one();
            futures::executor::block_on(gate.clone()).unwrap();
            Ok(())
        });
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (mut client, owner, connection, filled, _) = stalled_connection(
                    RpcModule::new(()),
                    vec![("work", crate::rpc::server::Entry::Native(producer))],
                    Arc::clone(&answers),
                    &[],
                )
                .await;
                let pool = Arc::clone(&connection.shared.pool);
                let mut served = local.spawn_local(crate::rpc::server::websocket::serve(
                    connection,
                    ConnectionId(0),
                    None,
                ));
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":1,"method":"work"}"#))
                    .await
                    .unwrap();
                wait::completed("the native worker holds its allowance", entered.notified()).await;
                assert_eq!(pool.calls().available_permits(), 0);
                let _ = answers.charge(allowance).unwrap_err();
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":99,"method":"fill"}"#))
                    .await
                    .unwrap();
                wait::completed("output fills past WRITE_BYTES", filled.notified()).await;
                release.send(()).unwrap();
                wait::eventually(
                    "native call returns permit and allowance",
                    RELEASE_WAIT,
                    || {
                        format!(
                            "permits={}, remaining={}",
                            pool.calls().available_permits(),
                            answers.remaining()
                        )
                    },
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || {
                        pool.calls().available_permits() == 1 && answers.charge(allowance).is_ok()
                    },
                )
                .await;
                assert!(answers.remaining() < answers.limit());
                owner.stop();
                drop(client);
                served.await.unwrap();
                assert_eq!(answers.remaining(), answers.limit());
            })
            .await;
    }

    #[tokio::test]
    async fn subscribes_parked_at_accept_behind_full_output_do_not_block_a_second_connection() {
        let allowance = crate::rpc::answer::Request::allowance(
            FULL_MAXIMUM,
            0,
            crate::rpc::answer::Rendering::Native,
        );
        let answers = Arc::new(
            shukuzo_core::memory::Budget::try_new(
                allowance + FILL_BYTES + 32 * crate::rpc::answer::SMALL_BYTES,
            )
            .unwrap(),
        );
        let primer_accepted = Arc::new(tokio::sync::Notify::new());
        let fill_channel = Arc::new(tokio::sync::Notify::new());
        let channel_full = Arc::new(tokio::sync::Notify::new());
        let parked = Arc::new(tokio::sync::Barrier::new(3));
        let proceed_accept = Arc::new(tokio::sync::Notify::new());
        let mut module = RpcModule::new(());
        let (accepted, fill, full) =
            (Arc::clone(&primer_accepted), Arc::clone(&fill_channel), Arc::clone(&channel_full));
        let _ = module
            .register_subscription("primer", "item", "unprimer", move |_, pending, _, _| {
                let (accepted, fill, full) =
                    (Arc::clone(&accepted), Arc::clone(&fill), Arc::clone(&full));
                async move {
                    let Ok(sink) = pending.accept().await else { return };
                    accepted.notify_one();
                    fill.notified().await;
                    let message = jsonrpsee::SubscriptionMessage::from_json(&"fill").unwrap();
                    let _ = sink.send(message).await;
                    full.notify_one();
                    sink.closed().await;
                }
            })
            .unwrap();
        let (entered, gate) = (Arc::clone(&parked), Arc::clone(&proceed_accept));
        let _ = module
            .register_subscription("sub", "item", "unsub", move |_, pending, _, _| {
                let (entered, gate) = (Arc::clone(&entered), Arc::clone(&gate));
                async move {
                    let _ = entered.wait().await;
                    gate.notified().await;
                    drop(pending.accept().await);
                }
            })
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (mut client, owner, mut connection, filled, _) =
                    stalled_connection(module, Vec::new(), Arc::clone(&answers), &[]).await;
                Arc::get_mut(&mut connection.endpoint).unwrap().message_buffer = 1;
                let pool = Arc::new(crate::rpc::concurrency::Pool::new(2, None));
                Arc::get_mut(&mut connection.shared).unwrap().pool = Arc::clone(&pool);
                let served = local.spawn_local(crate::rpc::server::websocket::serve(
                    connection,
                    ConnectionId(0),
                    None,
                ));
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":1,"method":"primer"}"#))
                    .await
                    .unwrap();
                wait::completed("primer subscription accepted", primer_accepted.notified()).await;
                let mut frame_bytes = text_frame(br#"{"jsonrpc":"2.0","id":2,"method":"sub"}"#);
                frame_bytes
                    .extend_from_slice(&text_frame(br#"{"jsonrpc":"2.0","id":3,"method":"sub"}"#));
                frame_bytes
                    .extend_from_slice(&text_frame(br#"{"jsonrpc":"2.0","id":99,"method":"fill"}"#));
                client.write_all(&frame_bytes).await.unwrap();
                let _ =
                    wait::completed("both subscribes entered before accept", parked.wait()).await;
                wait::completed("output fills past WRITE_BYTES", filled.notified()).await;
                fill_channel.notify_one();
                wait::completed("subscription channel is full", channel_full.notified()).await;
                proceed_accept.notify_waiters();

                let mut second_module = RpcModule::new(());
                let _ = second_module
                    .register_async_method("pool_call", async |_, _, _| "ok")
                    .unwrap();
                let mut other =
                    crate::rpc::server::call::tests::calls(second_module, Vec::new(), FULL_MAXIMUM);
                other.connection = crate::rpc::concurrency::Connection::new(Arc::clone(&pool), 2);
                other.answers = Arc::clone(&answers);
                let reply = wait::completed(
                    "second connection pool call is served while first connection subscribes park at accept",
                    other.answer(
                        Shape::Single,
                        br#"{"jsonrpc":"2.0","id":7,"method":"pool_call"}"#,
                        None,
                        None,
                    ),
                )
                .await
                .unwrap();
                assert_eq!(
                    reply.into_bytes().as_ref(),
                    br#"{"jsonrpc":"2.0","id":7,"result":"ok"}"#
                );
                assert_eq!(pool.calls().available_permits(), 2);
                drop(answers.charge(allowance).unwrap());

                owner.stop();
                drop(client);
                served.await.unwrap();
                assert_eq!(answers.remaining(), answers.limit());
            })
            .await;
    }

    #[tokio::test]
    async fn a_batch_returns_its_permit_and_allowance_behind_full_output() {
        let allowance = crate::rpc::answer::Request::allowance(
            FULL_MAXIMUM,
            0,
            crate::rpc::answer::Rendering::Native,
        );
        let answers = Arc::new(
            shukuzo_core::memory::Budget::try_new(
                allowance + FILL_BYTES + 32 * crate::rpc::answer::SMALL_BYTES,
            )
            .unwrap(),
        );
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release, gate) = futures::channel::oneshot::channel::<()>();
        let gate = futures::FutureExt::shared(gate);
        let signal = Arc::clone(&entered);
        let work: Arc<crate::rpc::answer::Producer> = Arc::new(move |_, _, writer| {
            writer.bytes(&[0; crate::rpc::answer::SMALL_BYTES])?;
            signal.notify_one();
            futures::executor::block_on(gate.clone()).unwrap();
            Ok(())
        });
        let after_started = Arc::new(tokio::sync::Semaphore::new(0));
        let counted = Arc::clone(&after_started);
        let mut module = RpcModule::new(());
        let _ = module
            .register_async_method("after", move |_, _, extensions| {
                let counted = Arc::clone(&counted);
                async move {
                    let connection =
                        extensions.get::<crate::rpc::concurrency::Connection>().unwrap().clone();
                    let _permits = connection.acquire().await;
                    counted.add_permits(1);
                    "done"
                }
            })
            .unwrap();
        let _ = module.register_async_method("later", async |_, _, _| "ok").unwrap();
        let chunk = |_: Params<'_>, output: &mut Vec<u8>| {
            output.push(b'"');
            output.resize(output.len() + 2 * crate::rpc::answer::SMALL_BYTES, b'a');
            output.push(b'"');
            Ok(())
        };
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (mut client, owner, connection, filled, junk) = stalled_connection(
                    module,
                    vec![
                        ("chunk", crate::rpc::server::call::tests::point_entry(chunk)),
                        ("work", crate::rpc::server::Entry::Native(work)),
                    ],
                    Arc::clone(&answers),
                    &["after"],
                )
                .await;
                let pool = Arc::clone(&connection.shared.pool);
                let input = Arc::clone(&connection.shared.budget.root);
                let mut served = local.spawn_local(crate::rpc::server::websocket::serve(
                    connection,
                    ConnectionId(0),
                    None,
                ));
                client
                    .write_all(&text_frame(br#"[{"jsonrpc":"2.0","id":1,"method":"chunk"},{"jsonrpc":"2.0","id":2,"method":"work"},{"jsonrpc":"2.0","id":3,"method":"after"}]"#))
                    .await
                    .unwrap();
                wait::completed("the batch element holds its allowance and permit", entered.notified())
                    .await;
                assert_eq!(pool.calls().available_permits(), 0);
                let _ = answers.charge(allowance).unwrap_err();
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":99,"method":"fill"}"#))
                    .await
                    .unwrap();
                wait::completed("output fills past WRITE_BYTES", filled.notified()).await;
                release.send(()).unwrap();
                wait::eventually(
                    "batch trims allowance and releases permit between elements",
                    RELEASE_WAIT,
                    || format!("permits={}, remaining={}", pool.calls().available_permits(), answers.remaining()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || pool.calls().available_permits() == 1 && answers.charge(allowance).is_ok(),
                )
                .await;
                let input_before = input.remaining();
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":4,"method":"later"}"#))
                    .await
                    .unwrap();
                wait::eventually(
                    "later call is parked while batch stays paused behind full output",
                    RELEASE_WAIT,
                    || format!("input_remaining={}, before={input_before}", input.remaining()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || input.remaining() < input_before,
                )
                .await;
                assert_eq!(pool.calls().available_permits(), 1);
                assert_eq!(after_started.available_permits(), 0);
                assert!(answers.remaining() < answers.limit());
                drop(answers.charge(allowance).unwrap());

                let mut drained = vec![0; junk];
                let _ = client.read_exact(&mut drained).await.unwrap();
                let mut bytes = Vec::new();
                let mut at = 0;
                let mut frames = Vec::new();
                wait::completed("drained batch and later replies arrive", async {
                    let mut chunk = [0_u8; 4096];
                    while frames.len() < 3 {
                        let read = client.read(&mut chunk).await.unwrap();
                        assert!(read > 0, "server closed before answering");
                        bytes.extend_from_slice(&chunk[..read]);
                        at = crate::rpc::server::tests::wire::frames_from(&bytes, at, &mut frames);
                    }
                })
                .await;
                assert_eq!(after_started.available_permits(), 1);
                owner.stop();
                drop(client);
                served.await.unwrap();
                assert_eq!(answers.remaining(), answers.limit());
            })
            .await;
    }

    #[tokio::test]
    async fn a_waiting_call_releases_its_pool_permit_behind_full_output() {
        let started = Arc::new(tokio::sync::Semaphore::new(0));
        let mut module = RpcModule::new(());
        let counted = Arc::clone(&started);
        let _ = module
            .register_async_method("waiting", move |_, _, _| {
                let counted = Arc::clone(&counted);
                async move {
                    counted.add_permits(1);
                    "ok"
                }
            })
            .unwrap();
        let answers = crate::rpc::server::tests::input().unwrap();
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (mut client, owner, connection, filled, _) =
                    stalled_connection(module, Vec::new(), Arc::clone(&answers), &[]).await;
                let pool = Arc::clone(&connection.shared.pool);
                let mut served = local.spawn_local(crate::rpc::server::websocket::serve(
                    connection,
                    ConnectionId(0),
                    None,
                ));
                let held = Arc::clone(pool.calls()).acquire_owned().await.unwrap();
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":1,"method":"waiting"}"#))
                    .await
                    .unwrap();
                wait::eventually(
                    "waiting call enters admission and parks on the pool",
                    RELEASE_WAIT,
                    || format!("remaining={}", answers.remaining()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || answers.remaining() < answers.limit(),
                )
                .await;
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":99,"method":"fill"}"#))
                    .await
                    .unwrap();
                wait::completed("output fills past WRITE_BYTES", filled.notified()).await;
                drop(held);
                wait::eventually(
                    "pool permit is free behind full output",
                    RELEASE_WAIT,
                    || format!("permits={}", pool.calls().available_permits()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || pool.calls().available_permits() == 1,
                )
                .await;
                assert_eq!(started.available_permits(), 0);
                owner.stop();
                drop(client);
                served.await.unwrap();
                assert_eq!(answers.remaining(), answers.limit());
            })
            .await;
    }

    #[tokio::test]
    async fn a_connection_with_full_output_starts_no_further_call() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let queued = Arc::new(tokio::sync::Semaphore::new(0));
        let mut module = RpcModule::new(());
        let (signal, gate, counted) =
            (Arc::clone(&entered), Arc::clone(&release), Arc::clone(&queued));
        let _ = module
            .register_async_method("running", move |_, _, _| {
                let (signal, gate) = (Arc::clone(&signal), Arc::clone(&gate));
                async move {
                    signal.notify_one();
                    gate.notified().await;
                    "first"
                }
            })
            .unwrap();
        let _ = module
            .register_async_method("queued", move |_, _, _| {
                let counted = Arc::clone(&counted);
                async move {
                    counted.add_permits(1);
                    "queued"
                }
            })
            .unwrap();
        let answers = crate::rpc::server::tests::input().unwrap();
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (mut client, owner, connection, filled, junk) =
                    stalled_connection(module, Vec::new(), Arc::clone(&answers), &[]).await;
                let pool = Arc::clone(&connection.shared.pool);
                let input = Arc::clone(&connection.shared.budget.root);
                let mut served = local.spawn_local(crate::rpc::server::websocket::serve(
                    connection,
                    ConnectionId(0),
                    None,
                ));
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":1,"method":"running"}"#))
                    .await
                    .unwrap();
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":2,"method":"queued"}"#))
                    .await
                    .unwrap();
                wait::completed("running call holds the pool permit", entered.notified()).await;
                wait::eventually(
                    "queued call enters admission behind running",
                    RELEASE_WAIT,
                    || format!("used={}", answers.limit() - answers.remaining()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || {
                        answers.limit() - answers.remaining() >= 2 * crate::rpc::answer::SMALL_BYTES
                    },
                )
                .await;
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":99,"method":"fill"}"#))
                    .await
                    .unwrap();
                wait::completed("output fills past WRITE_BYTES", filled.notified()).await;
                release.notify_one();
                wait::eventually(
                    "running call releases the pool permit",
                    RELEASE_WAIT,
                    || format!("permits={}", pool.calls().available_permits()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || pool.calls().available_permits() == 1,
                )
                .await;
                let input_before = input.remaining();
                client
                    .write_all(&text_frame(br#"{"jsonrpc":"2.0","id":4,"method":"queued"}"#))
                    .await
                    .unwrap();
                wait::eventually(
                    "later call is read and parked behind full output",
                    RELEASE_WAIT,
                    || format!("input_remaining={}, before={input_before}", input.remaining()),
                    async {
                        let _ = (&mut served).await;
                        "serve exited".to_owned()
                    },
                    async || input.remaining() < input_before,
                )
                .await;
                assert_eq!(pool.calls().available_permits(), 1);
                assert_eq!(queued.available_permits(), 0);

                let mut drained = vec![0; junk];
                let _ = client.read_exact(&mut drained).await.unwrap();
                let mut bytes = Vec::new();
                let mut at = 0;
                let mut frames = Vec::new();
                wait::completed("drained replies arrive", async {
                    let mut chunk = [0_u8; 4096];
                    while frames.len() < 4 {
                        let read = client.read(&mut chunk).await.unwrap();
                        assert!(read > 0, "server closed before answering");
                        bytes.extend_from_slice(&chunk[..read]);
                        at = crate::rpc::server::tests::wire::frames_from(&bytes, at, &mut frames);
                    }
                })
                .await;
                let ids: Vec<u64> = frames
                    .iter()
                    .map(|frame| {
                        serde_json::from_slice::<serde_json::Value>(&frame.payload).unwrap()["id"]
                            .as_u64()
                            .unwrap()
                    })
                    .collect();
                assert_eq!(&ids[..2], &[99, 1]);
                let mut tail = ids[2..].to_vec();
                tail.sort_unstable();
                assert_eq!(tail, [2, 4]);
                assert_eq!(queued.available_permits(), 2);
                owner.stop();
                drop(client);
                served.await.unwrap();
                assert_eq!(answers.remaining(), answers.limit());
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn slow_drip_output_below_min_drain_rate_stalls() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let mut output = Output::default();
        let mut pacing = crate::rpc::server::websocket::Pacing::new(&mut output);
        pacing.written(0, 1 << 20);
        // First byte within the initial KEEPALIVE_TIMEOUT grace window extends the deadline.
        let step = crate::sockets::KEEPALIVE_TIMEOUT - core::time::Duration::from_millis(100);
        tokio::time::advance(step).await;
        pacing.written(1, (1 << 20) - 1);
        let extended = pacing.output.as_ref().unwrap().deadline();
        // Once past KEEPALIVE_TIMEOUT total elapsed, a 1 B trickle is far below 16 KiB/s and
        // must NOT extend the deadline again.
        tokio::time::advance(step).await;
        pacing.written(1, (1 << 20) - 2);
        assert_eq!(pacing.output.as_ref().unwrap().deadline(), extended);
        tokio::time::advance(core::time::Duration::from_millis(100)).await;
        assert!(matches!(
            pacing.write(&mut output, &socket),
            Err(crate::rpc::server::websocket::End::Stalled)
        ));
    }

    #[tokio::test]
    async fn memory_bounds_subscriptions() {
        let mut module = RpcModule::new(());
        let _ = module
            .register_subscription("sub", "item", "unsub", async |_, pending, _, _| {
                if let Ok(sink) = pending.accept().await {
                    sink.closed().await;
                }
            })
            .unwrap();
        let root = Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
        let make_calls = || {
            let mut calls =
                crate::rpc::server::call::tests::calls(module.clone(), Vec::new(), 4096);
            calls.transport = Transport::Ws;
            calls.answers = Arc::clone(&root);
            calls.subscriptions = Some(Subscriptions::new(
                u32::MAX,
                Arc::new(sc_rpc_server::RandomStringIdProvider::new(16)),
                4096,
                Arc::clone(&root),
            ));
            calls
        };
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"sub","params":[]}"#;
        let subscribe = async |calls: &Calls| {
            let reply = calls.answer(Shape::Single, body, None, None).await.unwrap();
            let Reply::Subscription { success: true, bytes: _ } = reply else {
                return Some(reply.into_bytes());
            };
            let subscriptions = calls.subscriptions.as_ref().unwrap();
            let sent = core::future::poll_fn(|context| subscriptions.poll_message(context, 4096));
            let _ = sent.await.unwrap().unwrap();
            None
        };
        let (first, second) = (make_calls(), make_calls());
        let mut opened = 0;
        // Bound: each subscription holds a part of the root.
        let refused = loop {
            if let Some(refused) = subscribe(&first).await {
                break refused;
            }
            opened += 1;
        };
        assert!(opened > 1);
        let refusal: serde_json::Value = serde_json::from_slice(&refused).unwrap();
        drop(refused);
        let busy = ErrorObjectOwned::from(crate::rpc::RpcError::Busy);
        assert_eq!(refusal["error"], serde_json::to_value(busy).unwrap());
        // Once the first connection closes, the second can subscribe.
        drop(first);
        assert!(subscribe(&second).await.is_none());
        drop(second);
        wait::completed("subscription tasks return every root byte", async {
            while root.remaining() != root.limit() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}
