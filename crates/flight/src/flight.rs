//! Flight SQL connections, request deadlines, HTTP/2 streams, and serving-child boundary transport.

use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::VecDeque;
use std::io;
use std::sync::{self, Arc};

use arrow_flight::FlightData;
use arrow_flight::flight_service_server::FlightServiceServer;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use hyper::body::{Bytes, Frame};
use shukuzo_node::boundary::wire::{
    FlightEnding, FlightExecRequest, FlightExit, WireError, WireRefusal,
};
use shukuzo_node::boundary::{BoundaryClient, BoundaryError, FlightCancel, FlightLease};
use shukuzo_node::{listener, sockets};
use shukuzo_sql::boundary::{AnswerFrame, Failure, FlightWire, QueryPayload, Task, Terminal};
use shukuzo_sql::flight::{
    self, BlockTarget, DataStream, H256, HistogramTimer, Metrics, Refusal, Server, SingleFuture,
    StatementBackend,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Instant, Sleep};
use tonic::body::Body;
use tonic::codegen::Service;
use tonic::server::NamedService;
use tonic::transport::server::Connected;
use tonic::{Code, Status};

/// Concurrent HTTP/2 streams per Flight connection.
const STREAMS: usize = 64;
/// The refusal when a stream does not fit the shared input budget.
const INPUT_FULL: &str = "Flight input memory is full";
// Hyper body/incoming.rs:242 returns connection and stream credit as DATA is polled.
const WINDOW: usize = 65_535;
// h2 0.4.20 codec/framed_read.rs:193 limits each decoded header list.
const HEADER_LIST: usize = 8 << 10;
// Tonic 0.14.9 codec/mod.rs:50, decode.rs:161 and encode.rs:70.
const CODEC_BYTES: usize = 8 << 10;
const CHARGE_BYTES: usize = size_of::<InputCharge>() + 2 * size_of::<usize>();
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
const DECODE_BUFFER: usize = 4 << 10;
const HEADER_TABLE: usize = 4 << 10;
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

/// RAII guard that signals non-blocking Flight cancellation on drop unless disarmed.
///
/// Owns the oneshot receiver before `open_flight` delivers its `FlightCancel`, closing the
/// receiver on drop and cancelling any handle already buffered inside it so no disconnect window
/// exists between `cancel_tx.send` and arming.
#[clippy::has_significant_drop]
struct CancelOnDrop {
    slot: CancelSlot,
}

enum CancelSlot {
    Pending(oneshot::Receiver<FlightCancel>),
    Armed(FlightCancel),
    Done,
}

impl CancelOnDrop {
    const fn new(rx: oneshot::Receiver<FlightCancel>) -> Self {
        Self { slot: CancelSlot::Pending(rx) }
    }

    async fn wait_armed(&mut self) {
        if let CancelSlot::Pending(rx) = &mut self.slot {
            self.slot = match rx.await {
                Ok(cancel) => CancelSlot::Armed(cancel),
                Err(_) => CancelSlot::Done,
            };
        }
    }

    fn disarm(&mut self) {
        self.slot = CancelSlot::Done;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        match core::mem::replace(&mut self.slot, CancelSlot::Done) {
            CancelSlot::Pending(mut rx) => {
                rx.close();
                if let Ok(cancel) = rx.try_recv() {
                    cancel.cancel();
                }
            }
            CancelSlot::Armed(cancel) => cancel.cancel(),
            CancelSlot::Done => {}
        }
    }
}

/// Serving-child statement backend executing Flight SQL over [`BoundaryClient::open_flight`].
struct BoundaryBackend {
    boundary: BoundaryClient,
    permits: Arc<Semaphore>,
    flight_slots: usize,
    stack_bytes: Option<usize>,
    blocking: tokio::runtime::Handle,
}

impl BoundaryBackend {
    fn new(
        boundary: BoundaryClient,
        flight_slots: usize,
        stack_bytes: Option<usize>,
        blocking: tokio::runtime::Handle,
    ) -> Self {
        Self {
            boundary,
            permits: Arc::new(Semaphore::new(flight_slots)),
            flight_slots,
            stack_bytes,
            blocking,
        }
    }

    async fn acquire_slot(&self) -> Result<OwnedSemaphorePermit, Status> {
        if self.flight_slots == 0 {
            return Err(Status::unavailable("Flight SQL is disabled"));
        }
        Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_closed| Status::unavailable("Flight SQL server is closed"))
    }
}

fn boundary_error_status(error: BoundaryError) -> Status {
    match error {
        BoundaryError::Remote(WireError::EmptyPublication) => {
            Status::failed_precondition("store has no committed finalized head")
        }
        BoundaryError::Remote(WireError::FlightCancelled) => {
            Status::cancelled("Flight statement cancelled before admission")
        }
        BoundaryError::Remote(WireError::Blockchain(blockchain)) => {
            Status::invalid_argument(format!("{blockchain}"))
        }
        BoundaryError::Remote(WireError::StateDiscarded { hash }) => {
            Status::failed_precondition(format!("State already discarded for {hash:#x}"))
        }
        BoundaryError::Remote(WireError::Limit) => {
            Status::resource_exhausted("node call memory limit exceeded")
        }
        BoundaryError::Remote(other) => Status::internal(format!("{other}")),
        BoundaryError::Unsupported => Status::unavailable("Flight SQL is disabled"),
        BoundaryError::Frame(frame_error) => Status::unavailable(format!("{frame_error}")),
        BoundaryError::ReadOnly => Status::internal("read-only boundary"),
    }
}

fn wire_refusal(refusal: &WireRefusal) -> Refusal {
    Refusal {
        asked_bytes: usize::try_from(refusal.asked_bytes).expect("asked bytes fit usize"),
        limit_bytes: usize::try_from(refusal.limit_bytes).expect("limit bytes fit usize"),
        free_bytes: usize::try_from(refusal.free_bytes).expect("free bytes fit usize"),
        query_memory: usize::try_from(refusal.query_memory).expect("query memory fits usize"),
    }
}

fn ending_status(
    ending: &FlightEnding,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
) -> Status {
    let refusal = ending.refusal.as_ref().map(wire_refusal);
    match ending.exit {
        FlightExit::Exited(code) => {
            flight::exited_status(code, refusal.as_ref(), stack_bytes, metrics)
        }
        FlightExit::Signaled(signal) => flight::signaled_status(signal),
        FlightExit::Preempted => flight::preempted_status(refusal.as_ref()),
        FlightExit::Stopped => flight::stopped_status(),
    }
}

fn cancel_lease(lease: FlightLease) {
    if let Err(error) = lease.cancel() {
        let cause: &dyn core::error::Error = &error;
        tracing::debug!(error = cause, "Flight lease cancel Reply 2 failed");
    }
}

fn run_single_blocking(
    boundary: &BoundaryClient,
    at: Option<&BlockTarget>,
    task: &Task,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
) -> Result<(Terminal, H256), Status> {
    let pending = boundary
        .open_flight(&FlightExecRequest { head: at.copied() })
        .map_err(boundary_error_status)?;
    let cancel = pending.cancel_handle();
    if cancel_tx.send(cancel).is_err() {
        drop(pending);
        return Err(boundary_error_status(BoundaryError::Remote(WireError::FlightCancelled)));
    }
    let lease = pending.admitted().map_err(boundary_error_status)?;
    let head = lease.head().1;
    let worker = match lease.worker().try_clone() {
        Ok(socket) => socket,
        Err(error) => {
            return Err(finish_or_cancel_status(lease, Failure::from(error), stack_bytes, metrics));
        }
    };
    let mut wire = FlightWire::new(worker);
    if let Err(error) = wire.send_task(task) {
        return Err(finish_or_cancel_status(lease, error, stack_bytes, metrics));
    }
    match wire.next_answer() {
        Ok(Some(AnswerFrame::End(Terminal::Refusal { code, message }))) => {
            if let Err(error) = lease.finish() {
                return Err(boundary_error_status(error));
            }
            Err(Status::new(Code::from_i32(code), message))
        }
        Ok(Some(AnswerFrame::End(terminal))) => {
            if let Err(error) = lease.finish() {
                return Err(boundary_error_status(error));
            }
            Ok((terminal, head))
        }
        Ok(Some(AnswerFrame::FlightData(_))) => {
            cancel_lease(lease);
            Err(Status::internal("unexpected FlightData frame on metadata call"))
        }
        Ok(None) => Err(finish_after_eof_status(lease, stack_bytes, metrics)),
        Err(error) => Err(finish_or_cancel_status(lease, error, stack_bytes, metrics)),
    }
}

fn finish_after_eof_status(
    lease: FlightLease,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
) -> Status {
    match lease.finish() {
        Ok(ending) => ending_status(&ending, stack_bytes, metrics),
        Err(error) => boundary_error_status(error),
    }
}

fn finish_or_cancel_status(
    lease: FlightLease,
    error: Failure,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
) -> Status {
    if matches!(error, Failure::Closed) {
        return finish_after_eof_status(lease, stack_bytes, metrics);
    }
    cancel_lease(lease);
    flight::failure_status(error)
}

enum StreamEvent {
    FlightData(Box<FlightData>),
    End(Terminal),
    Failed(Status),
}

fn run_stream_blocking(
    boundary: &BoundaryClient,
    at: Option<&BlockTarget>,
    task: &Task,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
    tx: &mpsc::Sender<StreamEvent>,
) {
    let pending = match boundary.open_flight(&FlightExecRequest { head: at.copied() }) {
        Ok(pending) => pending,
        Err(error) => {
            // reason: the receiver dropped when the Flight client disconnected.
            tx.blocking_send(StreamEvent::Failed(boundary_error_status(error))).unwrap_or(());
            return;
        }
    };
    let cancel = pending.cancel_handle();
    if cancel_tx.send(cancel).is_err() {
        drop(pending);
        return;
    }
    let lease = match pending.admitted() {
        Ok(lease) => lease,
        Err(error) => {
            // reason: the receiver dropped when the Flight client disconnected.
            tx.blocking_send(StreamEvent::Failed(boundary_error_status(error))).unwrap_or(());
            return;
        }
    };
    let worker = match lease.worker().try_clone() {
        Ok(socket) => socket,
        Err(error) => {
            let status = finish_or_cancel_status(lease, Failure::from(error), stack_bytes, metrics);
            // reason: the receiver dropped when the Flight client disconnected.
            tx.blocking_send(StreamEvent::Failed(status)).unwrap_or(());
            return;
        }
    };
    let mut wire = FlightWire::new(worker);
    if let Err(error) = wire.send_task(task) {
        let status = finish_or_cancel_status(lease, error, stack_bytes, metrics);
        // reason: the receiver dropped when the Flight client disconnected.
        tx.blocking_send(StreamEvent::Failed(status)).unwrap_or(());
        return;
    }
    // Bound: reads one framed FlightData or Terminal message per iteration until Terminal, EOF, or cancel.
    loop {
        match wire.next_answer() {
            Ok(Some(AnswerFrame::FlightData(frame))) => match frame.into_flight_data() {
                Ok(data) => {
                    if tx.blocking_send(StreamEvent::FlightData(data)).is_err() {
                        cancel_lease(lease);
                        return;
                    }
                }
                Err(error) => {
                    let status = finish_or_cancel_status(lease, error, stack_bytes, metrics);
                    // reason: the receiver dropped when the Flight client disconnected.
                    tx.blocking_send(StreamEvent::Failed(status)).unwrap_or(());
                    return;
                }
            },
            Ok(Some(AnswerFrame::End(terminal))) => {
                // reason: the receiver may have dropped right as the final frame arrived.
                tx.blocking_send(StreamEvent::End(terminal)).unwrap_or(());
                if let Err(error) = lease.finish() {
                    let cause: &dyn core::error::Error = &error;
                    tracing::debug!(error = cause, "Flight lease finish Reply 2 failed");
                }
                return;
            }
            Ok(None) => {
                let status = finish_after_eof_status(lease, stack_bytes, metrics);
                // reason: the receiver dropped when the Flight client disconnected.
                tx.blocking_send(StreamEvent::Failed(status)).unwrap_or(());
                return;
            }
            Err(error) => {
                let status = finish_or_cancel_status(lease, error, stack_bytes, metrics);
                // reason: the receiver dropped when the Flight client disconnected.
                tx.blocking_send(StreamEvent::Failed(status)).unwrap_or(());
                return;
            }
        }
    }
}

struct RemoteStream {
    rx: mpsc::Receiver<StreamEvent>,
    cancel_guard: CancelOnDrop,
    #[expect(dead_code, reason = "timers record duration when the active stream drops")]
    timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    done: bool,
}

impl RemoteStream {
    async fn next_item(mut self) -> Option<(Result<FlightData, Status>, Self)> {
        if self.done {
            return None;
        }
        self.cancel_guard.wait_armed().await;
        match self.rx.recv().await {
            Some(StreamEvent::FlightData(data)) => Some((Ok(*data), self)),
            Some(StreamEvent::End(Terminal::Cost { blocks, bytes, peak })) => {
                self.cancel_guard.disarm();
                self.done = true;
                Some((Err(flight::trailers_status(blocks, bytes, peak)), self))
            }
            Some(StreamEvent::End(Terminal::Done)) => {
                self.cancel_guard.disarm();
                self.done = true;
                None
            }
            Some(StreamEvent::End(Terminal::Refusal { code, message })) => {
                self.cancel_guard.disarm();
                self.done = true;
                Some((Err(Status::new(Code::from_i32(code), message)), self))
            }
            Some(StreamEvent::End(_)) => {
                self.cancel_guard.disarm();
                self.done = true;
                Some((Err(Status::internal("unexpected terminal frame on DoGet")), self))
            }
            Some(StreamEvent::Failed(status)) => {
                self.cancel_guard.disarm();
                self.done = true;
                Some((Err(status), self))
            }
            None => {
                self.cancel_guard.disarm();
                self.done = true;
                Some((Err(Status::internal("query worker terminated without exit status")), self))
            }
        }
    }
}

impl StatementBackend for BoundaryBackend {
    fn run_single_with_head(
        &self,
        at: Option<&BlockTarget>,
        task: Task,
        metrics: Option<Arc<Metrics>>,
    ) -> SingleFuture {
        let boundary = self.boundary.clone();
        let permits = Arc::clone(&self.permits);
        let flight_slots = self.flight_slots;
        let stack_bytes = self.stack_bytes;
        let blocking = self.blocking.clone();
        let at = at.copied();
        Box::pin(async move {
            let backend = Self { boundary, permits, flight_slots, stack_bytes, blocking };
            let permit = backend.acquire_slot().await?;
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let mut cancel_guard = CancelOnDrop::new(cancel_rx);
            let client = backend.boundary.clone();
            let handle = backend.blocking.spawn_blocking(move || {
                let _permit_guard = permit;
                run_single_blocking(
                    &client,
                    at.as_ref(),
                    &task,
                    stack_bytes,
                    metrics.as_deref(),
                    cancel_tx,
                )
            });
            cancel_guard.wait_armed().await;
            let result = handle.await.map_err(|error| Status::internal(format!("{error}")))?;
            cancel_guard.disarm();
            result
        })
    }

    fn execute(
        &self,
        at: Option<&BlockTarget>,
        query: QueryPayload,
        metrics: Option<Arc<Metrics>>,
        timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    ) -> DataStream {
        let boundary = self.boundary.clone();
        let permits = Arc::clone(&self.permits);
        let flight_slots = self.flight_slots;
        let stack_bytes = self.stack_bytes;
        let blocking = self.blocking.clone();
        let at = at.copied();
        let stream = stream::once(async move {
            let backend = Self { boundary, permits, flight_slots, stack_bytes, blocking };
            let permit = backend.acquire_slot().await?;
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let (tx, rx) = mpsc::channel(1);
            let client = backend.boundary.clone();
            let task = Task::Execute { query };
            drop(backend.blocking.spawn_blocking(move || {
                let _permit_guard = permit;
                run_stream_blocking(
                    &client,
                    at.as_ref(),
                    &task,
                    stack_bytes,
                    metrics.as_deref(),
                    cancel_tx,
                    &tx,
                );
            }));
            let active = RemoteStream {
                rx,
                cancel_guard: CancelOnDrop::new(cancel_rx),
                timers,
                done: false,
            };
            Ok::<_, Status>(stream::unfold(active, RemoteStream::next_item))
        })
        .try_flatten();
        Box::pin(stream)
    }
}

/// Builds a Flight SQL [`Server`] for the serving child over [`BoundaryClient::open_flight`].
///
/// `flight_slots` matches `LaneCounts.flight` (0 disables SQL serving).
pub fn remote_server(
    boundary: BoundaryClient,
    flight_slots: usize,
    stack_bytes: Option<usize>,
    metrics: Option<Metrics>,
    blocking: tokio::runtime::Handle,
) -> Server {
    Server::from_backend(
        Arc::new(BoundaryBackend::new(boundary, flight_slots, stack_bytes, blocking)),
        metrics,
    )
}

#[derive(Default)]
struct Connection {
    inputs: Option<Arc<Semaphore>>,
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's tasks set the flag while the timer reads it"
    )]
    requested: AtomicBool,
}

impl Connection {
    fn new(inputs: Option<Arc<Semaphore>>) -> Self {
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

#[clippy::has_significant_drop]
struct InputCharge {
    inputs: Arc<Semaphore>,
    #[expect(
        clippy::disallowed_types,
        reason = "the request grows the count the last owner returns"
    )]
    bytes: AtomicUsize,
}

impl InputCharge {
    fn new(inputs: Arc<Semaphore>) -> Self {
        Self {
            inputs,
            #[expect(
                clippy::disallowed_types,
                reason = "the count that the `bytes` field declares"
            )]
            bytes: AtomicUsize::new(0),
        }
    }

    fn grow(&self, bytes: usize) -> Result<(), Status> {
        let count = u32::try_from(bytes).expect("a Flight request fits in u32");
        let Ok(permit) = self.inputs.try_acquire_many(count) else {
            return Err(Status::resource_exhausted(INPUT_FULL));
        };
        permit.forget();
        // reason: the count publishes no other memory.
        let _ = self.bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
}

impl Drop for InputCharge {
    fn drop(&mut self) {
        self.inputs.add_permits(*self.bytes.get_mut());
    }
}

struct Socket {
    io: TcpStream,
    connection: Arc<Connection>,
    outputs: Arc<Outputs>,
    deadline: Pin<Box<Sleep>>,
    #[expect(dead_code, reason = "returns the connection's input budget permit on drop")]
    memory: Option<OwnedSemaphorePermit>,
}

#[derive(Clone)]
struct Requests {
    service: FlightServiceServer<Server>,
    first_request: Duration,
}

struct Input {
    body: Body,
    received: usize,
    memory: Option<Arc<InputCharge>>,
    deadline: Pin<Box<Sleep>>,
    first_request: Duration,
}

struct Answer {
    body: Body,
    remaining: Bytes,
}

struct Blocked {
    key: u64,
    until: Instant,
    answer: Answer,
}

const _: () =
    assert!(size_of::<Blocked>() <= 128, "Blocked stream entries stay compact in Pending");

#[derive(Default)]
struct Pending {
    next_key: u64,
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

    fn allocate_key(&self) -> u64 {
        let mut pending = self.lock();
        let key = pending.next_key;
        pending.next_key = pending.next_key.wrapping_add(1);
        key
    }

    fn park(&self, key: u64, answer: Answer) {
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

    fn take(&self, key: u64) -> Option<Answer> {
        let mut pending_guard = self.lock();
        let blocked = &mut pending_guard.blocked;
        let index = blocked.iter().rposition(|entry| entry.key == key)?;
        Some(blocked.remove(index)?.answer)
    }
}

#[clippy::has_significant_drop]
struct Output {
    key: u64,
    active: Option<Answer>,
    outputs: Arc<Outputs>,
    #[expect(dead_code, reason = "returns the stream's input budget permit on drop")]
    memory: Option<Arc<InputCharge>>,
}

impl Drop for Output {
    fn drop(&mut self) {
        if self.active.is_none() {
            let _ = self.outputs.take(self.key);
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
            let next = self.received.saturating_add(data.len());
            if next > flight::MAX_MESSAGE_BYTES {
                return Poll::Ready(Some(Err(flight::request_too_large())));
            }
            if let Some(memory) = &self.memory {
                memory.grow(data.len())?;
            }
            self.received = next;
        } else if let Some(trailers) = frame.trailers_ref()
            && let Some(memory) = &self.memory
        {
            // h2 0.4.20 frame/headers.rs:1032-1040 counts each decoded field.
            let bytes = trailers.iter().map(|(name, value)| name.as_str().len() + value.len() + 32);
            memory.grow(bytes.sum())?;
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
            this.active = this.outputs.take(this.key);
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
        let data = Bytes::copy_from_slice(&data);
        let parked = this.active.take().expect("the active answer supplied the data");
        this.outputs.park(this.key, parked);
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
        let memory = match connection.inputs.as_ref() {
            Some(inputs) => {
                let charge = Arc::new(InputCharge::new(Arc::clone(inputs)));
                if let Err(status) = charge.grow(STREAM_BYTES) {
                    return Box::pin(core::future::ready(Ok(status.into_http())));
                }
                Some(charge)
            }
            None => None,
        };
        let request = req.map(|body| Input {
            body,
            received: 0,
            memory: memory.clone(),
            deadline: Box::pin(tokio::time::sleep(self.first_request)),
            first_request: self.first_request,
        });
        let response = self.service.call(request);
        Box::pin(async move {
            let response = response.await?;
            let key = outputs.allocate_key();
            Ok(response.map(|body| {
                Body::new(Output {
                    key,
                    active: Some(Answer { body, remaining: Bytes::new() }),
                    outputs,
                    memory,
                })
            }))
        })
    }
}

async fn next_socket(
    state: (Vec<TcpListener>, Duration, Option<Arc<Semaphore>>),
) -> Option<(Result<Socket, io::Error>, (Vec<TcpListener>, Duration, Option<Arc<Semaphore>>))> {
    let (listeners, first_request, inputs) = state;
    let memory = match inputs.as_ref() {
        Some(budget) => {
            let bytes = u32::try_from(CONNECTION_BYTES).expect("connection memory fits in u32");
            Some(
                Arc::clone(budget)
                    .acquire_many_owned(bytes)
                    .await
                    .expect("the server keeps its input budget open"),
            )
        }
        None => None,
    };
    let io = accept(&listeners).await;
    let socket = Socket {
        io,
        connection: Arc::new(Connection::new(inputs.clone())),
        outputs: Arc::default(),
        deadline: Box::pin(tokio::time::sleep(first_request)),
        memory,
    };
    Some((Ok(socket), (listeners, first_request, inputs)))
}

async fn serve_with_limits(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    age: Option<Duration>,
    inputs: Option<Arc<Semaphore>>,
) -> Result<(), tonic::transport::Error> {
    let incoming = stream::unfold((listeners, first_request, inputs), next_socket);
    let streams = u32::try_from(STREAMS).expect("the HTTP/2 stream limit fits in u32");
    let window = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
    let headers = u32::try_from(HEADER_LIST).expect("the header list limit fits in u32");
    let mut builder = tonic::transport::Server::builder()
        .max_concurrent_streams(streams)
        .initial_connection_window_size(window)
        .initial_stream_window_size(window)
        .http2_max_header_list_size(headers);
    if let Some(age) = age {
        builder = builder.max_connection_age(age);
    }
    builder
        .http2_keepalive_interval(Some(sockets::KEEPALIVE))
        .http2_keepalive_timeout(Some(sockets::KEEPALIVE_TIMEOUT))
        .add_service(Requests::new(server, first_request))
        .serve_with_incoming(incoming.boxed())
        .await
}

/// Serves Flight SQL on `listeners` inside the serving process until the transport fails.
///
/// A connection has `first_request` to start a request and each stream has that long to finish
/// sending its request body. Dropping `DoGet` drops its query, as does waiting for stream credit
/// for [`sockets::KEEPALIVE_TIMEOUT`].
///
/// # Errors
///
/// Returns the transport error if the server fails.
pub async fn serve_serving(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
) -> Result<(), tonic::transport::Error> {
    serve_with_limits(listeners, server, first_request, None, None).await
}

/// Serves Flight SQL on `listeners` in the serving child over [`BoundaryClient::open_flight`].
///
/// # Errors
///
/// Returns the transport error if the server fails.
pub async fn serve_boundary(
    listeners: Vec<TcpListener>,
    boundary: BoundaryClient,
    flight_slots: usize,
    stack_bytes: Option<usize>,
    metrics: Option<Metrics>,
    first_request: Duration,
) -> Result<(), tonic::transport::Error> {
    let server = remote_server(
        boundary,
        flight_slots,
        stack_bytes,
        metrics,
        tokio::runtime::Handle::current(),
    );
    serve_serving(listeners, server, first_request).await
}

/// Serves Flight on `listeners` with a connection age cap and shared input memory budget.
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
    serve_with_limits(
        listeners,
        server,
        first_request,
        Some(age),
        Some(Arc::new(Semaphore::new(input_bytes))),
    )
    .await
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
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use core::time::Duration;
    use std::io::Read as _;
    use std::os::fd::{AsFd as _, OwnedFd};
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;
    use std::thread;

    use arrow_flight::flight_service_server::FlightService as _;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _, TicketStatementQuery};
    use arrow_flight::{Empty, FlightData, FlightDescriptor, Ticket};
    use bytes::Bytes;
    use futures::StreamExt as _;
    use http::HeaderMap;
    use http_body_util::{BodyExt as _, Full, StreamBody};
    use hyper::body::Frame;
    use prost::Message as _;
    use shukuzo_node::boundary::wire::{
        self, FlightEnding, FlightExecReply, FlightExit, WireError, WireRefusal,
    };
    use shukuzo_node::boundary::{
        self, BoundaryClient, BoundaryError, BoundaryPool, BoundaryTransport, CallLane,
        PendingFlightHandle,
    };
    use shukuzo_node::sockets;
    use shukuzo_sql::boundary::{AnswerFrame, Failure, FlightFrame, ReadGate, Task, Terminal};
    use shukuzo_sql::flight::{self, BlockTarget, DeclarationKey, H256, Metrics, Server};
    use shukuzo_store::Store;
    use shukuzo_store::frame::{self, Frames};
    use shukuzo_test_support::{runtime, spec};
    use shukuzo_workers::pool::{Limits, Supervisor};
    use substrate_prometheus_endpoint::Registry;
    use tonic::body::Body;
    use tonic::codegen::Service as _;
    use tonic::{Code, Request};

    use crate::flight::{Connection, Outputs, Requests, remote_server};

    fn read_task(socket: &UnixStream) -> Option<Task> {
        frame::read_request::<Task>(
            socket,
            shukuzo_sql::boundary::MAX_REQUEST_BYTES,
            &mut Default::default(),
        )
        .unwrap()
    }

    fn send_answer(frames: &mut Frames<UnixStream>, answer: &AnswerFrame) {
        frames.reply::<AnswerFrame, Failure>(Ok(answer)).unwrap();
    }

    fn sql_ticket(sql: &str) -> Ticket {
        let cmd = CommandStatementQuery { query: String::from(sql), transaction_id: None }
            .as_any()
            .encode_to_vec();
        let mut handle = vec![0_u8];
        prost::encode_length_delimiter(cmd.len(), &mut handle).unwrap();
        handle.extend_from_slice(&cmd);
        let query = TicketStatementQuery { statement_handle: Bytes::from(handle) };
        Ticket::new(query.as_any().encode_to_vec())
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

    fn boundary_with_flight_slots(
        slots: usize,
    ) -> (BoundaryClient, Vec<UnixStream>, Vec<UnixStream>, Vec<UnixStream>) {
        let (fast_client, fast_server) = UnixStream::pair().unwrap();
        let (control_client, control_server) = UnixStream::pair().unwrap();
        let mut flight_clients = Vec::with_capacity(slots);
        let mut flight_servers = Vec::with_capacity(slots);
        for _ in 0..slots {
            let (client, server) = UnixStream::pair().unwrap();
            flight_clients.push(client);
            flight_servers.push(server);
        }
        let pool = BoundaryPool::try_new(
            vec![fast_client],
            vec![control_client],
            flight_clients,
            Arc::new(|_| {}),
        )
        .unwrap();
        (
            BoundaryClient::new(Arc::new(pool)),
            vec![fast_server],
            vec![control_server],
            flight_servers,
        )
    }

    fn sql_descriptor(sql: &str) -> Request<FlightDescriptor> {
        Request::new(FlightDescriptor::new_cmd(
            CommandStatementQuery { query: String::from(sql), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        ))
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
                let connection = Arc::new(Connection::default());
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
    async fn partial_bodies_time_out_without_refusing_other_clients() {
        let (_directory, store) = store();
        let (server, _supervisor) = idle_server(store);
        let mut service = Requests::new(server, Duration::from_millis(300));
        let prefix = Bytes::from_static(&[0, 0, 64, 0, 0]);
        let data = Bytes::from(vec![0; 8192]);
        let stalled_connection = Arc::new(Connection::default());
        let healthy_connection = Arc::new(Connection::default());
        let mut partial = |method| {
            let frames = futures::stream::iter([prefix.clone(), data.clone()])
                .map(|bytes| Ok::<_, tonic::Status>(Frame::data(bytes)))
                .chain(futures::stream::pending());
            service.call(request(Body::new(StreamBody::new(frames)), method, &stalled_connection))
        };
        let mut schema = partial("GetSchema");
        let mut upload = partial("DoPut");
        assert!(futures::poll!(&mut schema).is_pending());
        assert!(futures::poll!(&mut upload).is_pending());

        // Another client succeeds immediately while partial bodies are parked (no global INPUT_BYTES semaphore).
        let empty = Empty {};
        let mut message = vec![0];
        message.extend_from_slice(&u32::try_from(empty.encoded_len()).unwrap().to_be_bytes());
        empty.encode(&mut message).unwrap();
        let input = body(&[Bytes::from(message)], None).await;
        let answer =
            service.call(request(input, "ListActions", &healthy_connection)).await.unwrap();
        let result = answer.into_body().collect().await.unwrap();
        assert_eq!(result.trailers().unwrap()["grpc-status"], "0");

        for parked in [schema, upload] {
            let response = parked.await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "4");
        }
    }

    #[tokio::test]
    async fn remote_server_maps_empty_cancel_preempted_stack_and_streaming() {
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let flight_socket = flight_servers.into_iter().next().unwrap();
        let cancelled_before_reply_one = Arc::new(AtomicUsize::new(0));
        let cancelled_flag = Arc::clone(&cancelled_before_reply_one);
        let queued_entered = Arc::new(tokio::sync::Notify::new());
        let queued_notify = Arc::clone(&queued_entered);

        let node_thread = thread::spawn(move || {
            let socket = Arc::new(flight_socket);
            let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

            // 1. EmptyPublication -> no FD.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected EmptyPublication FlightExec");
            };
            boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();

            // 2. Cancel-before-Reply-1 -> reads FLIGHT_CANCEL_PREFIX and replies FlightCancelled.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected queued FlightExec");
            };
            queued_notify.notify_one();
            let mut cancel = [0_u8; 4];
            (&*socket).read_exact(&mut cancel).unwrap();
            assert_eq!(cancel, boundary::FLIGHT_CANCEL_PREFIX);
            let _ = cancelled_flag.fetch_add(1, Ordering::SeqCst);
            boundary::reply_flight_open(&mut frames, Err(&WireError::FlightCancelled)).unwrap();

            // 3. Preempted + 4-figure WireRefusal -> ResourceExhausted.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected Preempted FlightExec");
            };
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (10, H256::repeat_byte(0x10)) },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            drop(worker_serving);
            assert!(matches!(read_task(&worker_node), Some(Task::Describe { .. })));
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding {
                    exit: FlightExit::Preempted,
                    refusal: Some(WireRefusal {
                        asked_bytes: 128 << 20,
                        limit_bytes: 256 << 20,
                        free_bytes: 32 << 20,
                        query_memory: 1 << 30,
                    }),
                },
            )
            .unwrap();

            // 4. Stack limit exit -> InvalidArgument + stack_refusals counter.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected stack FlightExec");
            };
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (11, H256::repeat_byte(0x11)) },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            drop(worker_serving);
            let _ = read_task(&worker_node);
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding {
                    exit: FlightExit::Exited(shukuzo_workers::zygote::EXIT_STACK),
                    refusal: None,
                },
            )
            .unwrap();

            // 5. Describe -> GetFlightInfo ticket + DoGet streaming FlightData + Cost trailer.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected Describe FlightExec");
            };
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (12, H256::repeat_byte(0x12)) },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            drop(worker_serving);
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Describe { .. })));
            let mut worker_frames = Frames::new(Arc::clone(&worker_node), |sock| sock);
            send_answer(&mut worker_frames, &AnswerFrame::End(Terminal::Schema(vec![1, 2, 3])));
            drop(worker_frames);
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
            )
            .unwrap();

            // 6. DoGet streaming one FlightData + Terminal::Cost.
            let Some(wire::Request::FlightExec(exec)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected DoGet FlightExec");
            };
            assert_eq!(exec.head, Some(BlockTarget::Hash(H256::repeat_byte(0x12))));
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (12, H256::repeat_byte(0x12)) },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            drop(worker_serving);
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { .. })));
            let mut worker_frames = Frames::new(Arc::clone(&worker_node), |sock| sock);
            send_answer(
                &mut worker_frames,
                &AnswerFrame::FlightData(FlightFrame::from_flight_data(&FlightData {
                    data_header: Bytes::from_static(b"hdr"),
                    data_body: Bytes::from_static(b"body"),
                    ..Default::default()
                })),
            );
            send_answer(
                &mut worker_frames,
                &AnswerFrame::End(Terminal::Cost { blocks: 3, bytes: 4096, peak: Some(8192) }),
            );
            drop(worker_frames);
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
            )
            .unwrap();
        });

        let registry = Registry::new();
        let metrics = Metrics::register(&registry).unwrap();
        let server = remote_server(
            boundary,
            1,
            Some(flight::STACK_BYTES),
            Some(metrics),
            tokio::runtime::Handle::current(),
        );

        // 1. EmptyPublication.
        let empty = server.get_schema(sql_descriptor("SELECT 1")).await.unwrap_err();
        assert_eq!(empty.code(), Code::FailedPrecondition);

        // 2. Disconnect before Reply 1 cancels queued admission cleanly.
        {
            let queued = server.get_schema(sql_descriptor("SELECT 2"));
            tokio::pin!(queued);
            let entered = queued_entered.notified();
            tokio::pin!(entered);
            tokio::select! {
                _ = &mut queued => panic!("queued call should wait for Reply 1"),
                () = &mut entered => {}
            }
        }
        shukuzo_test_utils::wait::until(
            "cancel prefix reaches node before Reply 1",
            Duration::from_secs(3),
            || String::from("FLIGHT_CANCEL_PREFIX not received"),
            || cancelled_before_reply_one.load(Ordering::SeqCst) == 1,
        );

        // 3. Preempted + 4-figure WireRefusal -> ResourceExhausted with preemption wording.
        let preempted = server.get_schema(sql_descriptor("SELECT 3")).await.unwrap_err();
        assert_eq!(preempted.code(), Code::ResourceExhausted);
        assert!(preempted.message().contains("preempted"), "{preempted}");
        for figure in [
            (128_u64 << 20).to_string(),
            (256_u64 << 20).to_string(),
            (32_u64 << 20).to_string(),
            (1_u64 << 30).to_string(),
        ] {
            assert!(preempted.message().contains(&figure), "{preempted}");
        }

        // 4. Stack exit -> InvalidArgument + stack_refusals counter incremented.
        let stack = server.get_schema(sql_descriptor("SELECT 4")).await.unwrap_err();
        assert_eq!(stack.code(), Code::InvalidArgument);
        assert!(stack.message().contains(&flight::STACK_BYTES.to_string()), "{stack}");
        let refusals = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_sql_stack_refusals_total")
            .unwrap()
            .get_metric()[0]
            .get_counter()
            .get_value();
        assert_eq!(refusals as u64, 1);

        // 5 & 6. GetFlightInfo + DoGet streaming + shukuzo-cost trailer.
        let info = server.get_flight_info(sql_descriptor("SELECT 5")).await.unwrap().into_inner();
        assert_eq!(info.schema.as_ref(), &[1, 2, 3]);
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let mut stream = server.do_get(Request::new(ticket)).await.unwrap().into_inner();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.data_header.as_ref(), b"hdr");
        assert_eq!(first.data_body.as_ref(), b"body");
        let trailer = stream.next().await.unwrap().unwrap_err();
        assert_eq!(trailer.code(), Code::Ok);
        let cost = flight::cost_line(Some(trailer.metadata())).unwrap();
        assert!(cost.contains("3 blocks"), "{cost}");
        assert!(stream.next().await.is_none());

        node_thread.join().unwrap();
    }

    #[tokio::test]
    async fn disabled_flight_slots_refuse_without_blocking() {
        let (boundary, _fast, _control, _flight) = boundary_with_flight_slots(0);
        let server = remote_server(
            boundary,
            0,
            Some(flight::STACK_BYTES),
            None,
            tokio::runtime::Handle::current(),
        );
        let error = server.get_schema(sql_descriptor("SELECT 1")).await.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
    }

    #[tokio::test]
    async fn waiting_clients_release_semaphore_on_disconnect_without_opening_flight() {
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let flight_socket = flight_servers.into_iter().next().unwrap();
        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let opened_calls = Arc::new(AtomicUsize::new(0));
        let opened_count = Arc::clone(&opened_calls);

        let node_thread = thread::spawn(move || {
            let mut first_tx = Some(first_tx);
            let socket = Arc::new(flight_socket);
            let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
            // Expect exactly 2 FlightExec calls (Client 1 + Client 3); disconnected Client 2 never reaches N.
            for call in 0..2 {
                let Some(wire::Request::FlightExec(_)) =
                    boundary::read_request(&socket, &mut Default::default()).unwrap()
                else {
                    panic!("expected FlightExec {call}");
                };
                let _ = opened_count.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    let _ = first_tx.take().unwrap().send(());
                    release_rx.recv().unwrap();
                }
                boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication))
                    .unwrap();
            }
        });

        let server = remote_server(
            boundary,
            1,
            Some(flight::STACK_BYTES),
            None,
            tokio::runtime::Handle::current(),
        );

        let first = tokio::spawn({
            let server = server.clone();
            async move { server.get_schema(sql_descriptor("SELECT 1")).await }
        });
        first_rx.await.unwrap();

        // Client 2 waits on the 1-slot async semaphore and disconnects before Client 1 completes.
        {
            let waiter = server.get_schema(sql_descriptor("SELECT 2"));
            tokio::pin!(waiter);
            assert!(futures::poll!(&mut waiter).is_pending());
        }

        // Release Client 1; Client 3 then runs cleanly and total FlightExec requests seen by N is 2.
        release_tx.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap_err().code(), Code::FailedPrecondition);
        assert_eq!(
            server.get_schema(sql_descriptor("SELECT 3")).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        node_thread.join().unwrap();
        assert_eq!(opened_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn dropping_do_get_after_reply_one_cancels_and_reuses_slot() {
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let flight_socket = flight_servers.into_iter().next().unwrap();
        let (admitted_tx, admitted_rx) = tokio::sync::oneshot::channel();
        let cancelled = Arc::new(AtomicUsize::new(0));
        let cancelled_flag = Arc::clone(&cancelled);

        let node_thread = thread::spawn(move || {
            let socket = Arc::new(flight_socket);
            let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected DoGet FlightExec");
            };
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (1, H256::repeat_byte(0x01)) },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            drop(worker_serving);
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { .. })));
            let _ = admitted_tx.send(());

            let mut cancel = [0_u8; 4];
            (&*socket).read_exact(&mut cancel).unwrap();
            assert_eq!(cancel, boundary::FLIGHT_CANCEL_PREFIX);
            let _ = cancelled_flag.fetch_add(1, Ordering::SeqCst);
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Stopped, refusal: None },
            )
            .unwrap();

            // Reuse the same slot for a follow-up request.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected follow-up FlightExec");
            };
            boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
        });

        let server = remote_server(
            boundary,
            1,
            Some(flight::STACK_BYTES),
            None,
            tokio::runtime::Handle::current(),
        );
        {
            let mut stream =
                server.do_get(Request::new(sql_ticket("SELECT 1"))).await.unwrap().into_inner();
            let next = stream.next();
            tokio::pin!(next);
            tokio::select! {
                _ = &mut next => panic!("stream should wait for first FlightData"),
                res = admitted_rx => res.unwrap(),
            }
        }
        shukuzo_test_utils::wait::until(
            "drop after Reply 1 sends cancel prefix",
            Duration::from_secs(3),
            || String::from("FLIGHT_CANCEL_PREFIX not received"),
            || cancelled.load(Ordering::SeqCst) == 1,
        );
        let follow_up = server.get_schema(sql_descriptor("SELECT 2")).await.unwrap_err();
        assert_eq!(follow_up.code(), Code::FailedPrecondition);
        node_thread.join().unwrap();
    }

    #[tokio::test]
    async fn cancelling_do_get_mid_stream_sends_cancel_and_reuses_slot() {
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let flight_socket = flight_servers.into_iter().next().unwrap();
        let cancelled = Arc::new(AtomicUsize::new(0));
        let cancelled_flag = Arc::clone(&cancelled);

        let node_thread = thread::spawn(move || {
            let socket = Arc::new(flight_socket);
            let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected DoGet FlightExec");
            };
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (2, H256::repeat_byte(0x02)) },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            drop(worker_serving);
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { .. })));
            let mut worker_frames = Frames::new(Arc::clone(&worker_node), |sock| sock);
            send_answer(
                &mut worker_frames,
                &AnswerFrame::FlightData(FlightFrame::from_flight_data(&FlightData {
                    data_header: Bytes::from_static(b"part1"),
                    data_body: Bytes::from_static(b"rows"),
                    ..Default::default()
                })),
            );

            let mut cancel = [0_u8; 4];
            (&*socket).read_exact(&mut cancel).unwrap();
            assert_eq!(cancel, boundary::FLIGHT_CANCEL_PREFIX);
            let _ = cancelled_flag.fetch_add(1, Ordering::SeqCst);
            drop(worker_frames);
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Stopped, refusal: None },
            )
            .unwrap();

            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected follow-up FlightExec");
            };
            boundary::reply_flight_open(&mut frames, Err(&WireError::EmptyPublication)).unwrap();
        });

        let server = remote_server(
            boundary,
            1,
            Some(flight::STACK_BYTES),
            None,
            tokio::runtime::Handle::current(),
        );
        {
            let mut stream =
                server.do_get(Request::new(sql_ticket("SELECT 1"))).await.unwrap().into_inner();
            let first = stream.next().await.unwrap().unwrap();
            assert_eq!(first.data_header.as_ref(), b"part1");
        }
        shukuzo_test_utils::wait::until(
            "mid-stream drop sends cancel prefix",
            Duration::from_secs(3),
            || String::from("FLIGHT_CANCEL_PREFIX not received"),
            || cancelled.load(Ordering::SeqCst) == 1,
        );
        let follow_up = server.get_schema(sql_descriptor("SELECT 2")).await.unwrap_err();
        assert_eq!(follow_up.code(), Code::FailedPrecondition);
        node_thread.join().unwrap();
    }

    struct PanickingOnceTransport {
        panicked: AtomicBool,
    }

    impl BoundaryTransport for PanickingOnceTransport {
        fn exchange(
            &self,
            _encoded_request: &[u8],
            _lane: CallLane,
        ) -> Result<Vec<u8>, BoundaryError> {
            Err(BoundaryError::Unsupported)
        }

        fn exchange_with_fd(
            &self,
            _encoded_request: &[u8],
            _lane: CallLane,
        ) -> Result<(Vec<u8>, OwnedFd), BoundaryError> {
            Err(BoundaryError::Unsupported)
        }

        fn open_flight(
            &self,
            _encoded_request: &[u8],
        ) -> Result<Box<dyn PendingFlightHandle>, BoundaryError> {
            if self.panicked.swap(true, Ordering::SeqCst) {
                return Err(BoundaryError::Remote(WireError::EmptyPublication));
            }
            panic!("injected stream blocking panic");
        }
    }

    #[tokio::test]
    async fn panic_in_run_stream_blocking_closes_stream_and_releases_slot() {
        let boundary = BoundaryClient::new(Arc::new(PanickingOnceTransport {
            panicked: AtomicBool::new(false),
        }));
        let server = remote_server(
            boundary,
            1,
            Some(flight::STACK_BYTES),
            None,
            tokio::runtime::Handle::current(),
        );
        let mut stream =
            server.do_get(Request::new(sql_ticket("SELECT 1"))).await.unwrap().into_inner();
        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(error.code(), Code::Internal);
        assert!(stream.next().await.is_none());

        let follow_up = server.get_schema(sql_descriptor("SELECT 2")).await.unwrap_err();
        assert_eq!(follow_up.code(), Code::FailedPrecondition);
    }
}
