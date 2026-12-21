//! Flight SQL connections, request deadlines, HTTP/2 streams, and serving-child boundary transport.

use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::VecDeque;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::{self, Arc};

use arrow_flight::FlightData;
use arrow_flight::flight_service_server::FlightServiceServer;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use hyper::body::{Bytes, Frame};
use shukuzo_node::boundary::wire::{
    FlightEnding, FlightExecRequest, FlightExit, WireBlockchainError, WireError, WireRefusal,
};
use shukuzo_node::boundary::{BoundaryClient, BoundaryError, FlightCancel, FlightLease};
use shukuzo_node::service::{self, AdmittedFlight, FlightAdmitter};
use shukuzo_node::{listener, sockets};
use shukuzo_sql::boundary::{
    AnswerFrame, Failure, FlightWire, Publication, QueryPayload, ReadGate, Task, Terminal,
};
use shukuzo_sql::flight::{
    self, BlockTarget, DataStream, DeclarationKey, H256, HistogramTimer, Metrics, Refusal, Server,
    SingleFuture, StatementBackend,
};
use shukuzo_store::Store;
use shukuzo_workers::pool::{self, Pool};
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
const STREAMS: usize = 128;
// Hyper body/incoming.rs:242 returns connection and stream credit as DATA is polled.
const WINDOW: usize = 256 << 10;
// h2 0.4.20 codec/framed_read.rs:193 limits each decoded header list.
const HEADER_LIST: usize = 8 << 10;
/// Maximum lifetime of one Flight SQL HTTP/2 connection before graceful GOAWAY.
const CONNECTION_AGE: Duration = Duration::from_secs(3600);

/// Guard aborting the node-side Flight call task if cancelled before normal completion.
#[clippy::has_significant_drop]
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn failure_to_wire_error(error: Failure) -> WireError {
    let status = flight::failure_status(error);
    let message = String::from(status.message());
    match status.code() {
        Code::NotFound => WireError::Blockchain(WireBlockchainError::UnknownBlock(message)),
        Code::InvalidArgument => WireError::InvalidRequest(message),
        Code::ResourceExhausted => WireError::Limit,
        Code::Unavailable => WireError::Blockchain(WireBlockchainError::Backend(message)),
        Code::FailedPrecondition => WireError::EmptyPublication,
        Code::Ok
        | Code::Cancelled
        | Code::Unknown
        | Code::DeadlineExceeded
        | Code::AlreadyExists
        | Code::PermissionDenied
        | Code::Aborted
        | Code::OutOfRange
        | Code::Unimplemented
        | Code::Internal
        | Code::DataLoss
        | Code::Unauthenticated => WireError::Internal(message),
    }
}

async fn release_call(call: pool::Call) {
    drop((call.status, call.request));
    // reason: `released` closes when the last `Request` drops and never carries a value.
    call.released.await.unwrap_or(());
}

async fn finish_flight_call(
    call: pool::Call,
    serve_done: tokio::task::JoinHandle<()>,
    cancel_rx: oneshot::Receiver<()>,
) -> Result<FlightEnding, WireError> {
    let abort_guard = AbortOnDrop(serve_done.abort_handle());
    let mut status = call.status;
    tokio::select! {
        biased;
        _ = cancel_rx => {
            drop(status);
            abort_guard.0.abort();
            // reason: wait for the cancelled bridge task to drop its request clone.
            serve_done.await.unwrap_or(());
            drop(call.request);
            // reason: `released` closes when the last `Request` drops after reap.
            call.released.await.unwrap_or(());
            Err(WireError::FlightCancelled)
        }
        outcome = &mut status => {
            let result = match outcome {
                Ok(ending) => Ok(service::map_worker_ending(&ending)),
                Err(_) => Ok(FlightEnding { exit: FlightExit::Stopped, refusal: None }),
            };
            // reason: wait for any final `AnswerFrame` to flush before closing the
            // bridge socket and sending Reply 2.
            serve_done.await.unwrap_or(());
            drop(call.request);
            // reason: `released` closes when the last `Request` drops after reap.
            call.released.await.unwrap_or(());
            result
        }
    }
}

/// Builds the node-side [`FlightAdmitter`] bridging `FlightExec` leases onto `pool` and
/// `shukuzo_sql::boundary::serve_flight_call` on `blocking`.
pub fn admitter(
    store: Arc<Store>,
    pool: Pool<DeclarationKey>,
    reads: ReadGate,
    blocking: tokio::runtime::Handle,
) -> FlightAdmitter {
    Arc::new(move |requested, mut cancel_rx| {
        let store = Arc::clone(&store);
        let pool = pool.clone();
        let reads = reads.clone();
        let blocking = blocking.clone();
        Box::pin(async move {
            let (server_stream, client_stream) = UnixStream::pair().map_err(|error| {
                WireError::Internal(format!("create flight socketpair: {error}"))
            })?;
            let call = tokio::select! {
                biased;
                acquired = pool.acquire() => match acquired {
                    Some(call) => call,
                    None => {
                        return Err(WireError::Blockchain(WireBlockchainError::Backend(
                            String::from("query worker pool is closed"),
                        )));
                    }
                },
                _ = &mut cancel_rx => return Err(WireError::FlightCancelled),
            };
            let forms =
                shukuzo_sql::boundary::forms_for(&store, &call.request, pool::Request::socket);
            let capture = blocking.spawn_blocking(move || {
                Publication::capture(store.read_view(), requested.as_ref(), forms, reads)
            });
            let publication = tokio::select! {
                biased;
                _ = &mut cancel_rx => {
                    release_call(call).await;
                    return Err(WireError::FlightCancelled);
                }
                captured = capture => match captured {
                    Ok(Ok(Some(publication))) => publication,
                    Ok(Ok(None)) => {
                        release_call(call).await;
                        return Err(WireError::EmptyPublication);
                    }
                    Ok(Err(error)) => {
                        release_call(call).await;
                        return Err(failure_to_wire_error(error));
                    }
                    Err(error) => {
                        release_call(call).await;
                        return Err(WireError::Internal(format!("capture publication: {error}")));
                    }
                },
            };
            let head = publication.head();
            let worker_socket = Arc::clone(&call.request);
            let serve_done = tokio::spawn(async move {
                let (Ok(()) | Err(_)) = shukuzo_sql::boundary::serve_flight_call(
                    worker_socket,
                    pool::Request::socket,
                    server_stream,
                    publication,
                    blocking,
                )
                .await;
            });
            let ending = Box::pin(finish_flight_call(call, serve_done, cancel_rx));
            Ok(AdmittedFlight { head, worker: OwnedFd::from(client_stream), ending })
        })
    })
}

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
#[derive(Clone)]
struct BoundaryBackend {
    boundary: BoundaryClient,
    permits: Option<Arc<Semaphore>>,
    stack_bytes: usize,
    blocking: tokio::runtime::Handle,
}

impl BoundaryBackend {
    fn new(
        boundary: BoundaryClient,
        flight_slots: usize,
        stack_bytes: usize,
        blocking: tokio::runtime::Handle,
    ) -> Self {
        Self {
            boundary,
            permits: if flight_slots > 0 {
                Some(Arc::new(Semaphore::new(flight_slots)))
            } else {
                None
            },
            stack_bytes,
            blocking,
        }
    }

    async fn acquire_slot(&self) -> Result<OwnedSemaphorePermit, Status> {
        let Some(permits) = &self.permits else {
            return Err(Status::unavailable("Flight SQL is disabled"));
        };
        Arc::clone(permits)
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
            Status::cancelled("Flight statement cancelled")
        }
        BoundaryError::Remote(WireError::Blockchain(WireBlockchainError::UnknownBlock(
            message,
        ))) => Status::not_found(message),
        BoundaryError::Remote(WireError::Blockchain(WireBlockchainError::Backend(message))) => {
            Status::unavailable(message)
        }
        BoundaryError::Remote(WireError::Blockchain(blockchain)) => {
            Status::invalid_argument(format!("{blockchain}"))
        }
        BoundaryError::Remote(WireError::InvalidRequest(message)) => {
            Status::invalid_argument(message)
        }
        BoundaryError::Remote(WireError::StateDiscarded { hash }) => {
            Status::failed_precondition(format!("State already discarded for {hash:#x}"))
        }
        BoundaryError::Remote(WireError::Limit) => {
            Status::resource_exhausted("node call memory limit exceeded")
        }
        BoundaryError::Remote(WireError::Internal(message)) => Status::internal(message),
        BoundaryError::Remote(other) => Status::internal(format!("{other}")),
        BoundaryError::Unsupported => Status::unavailable("Flight SQL is disabled"),
        BoundaryError::Frame(frame_error) => Status::unavailable(format!("{frame_error}")),
        BoundaryError::ReadOnly => Status::internal("read-only boundary"),
    }
}

fn wire_refusal(refusal: &WireRefusal) -> Refusal {
    Refusal {
        held: usize::try_from(refusal.held).expect("held bytes fit usize"),
        needed: usize::try_from(refusal.needed).expect("needed bytes fit usize"),
        free: usize::try_from(refusal.free).expect("free bytes fit usize"),
        budget: usize::try_from(refusal.budget).expect("budget bytes fit usize"),
    }
}

fn ending_status(ending: &FlightEnding, stack_bytes: usize, metrics: Option<&Metrics>) -> Status {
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
    match lease.cancel() {
        Ok(_) | Err(BoundaryError::Remote(WireError::FlightCancelled)) => {}
        Err(error) => {
            let cause: &dyn core::error::Error = &error;
            tracing::debug!(error = cause, "Flight lease cancel Reply 2 failed");
        }
    }
}

fn open_statement_worker(
    boundary: &BoundaryClient,
    at: Option<&BlockTarget>,
    stack_bytes: usize,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
) -> Result<Option<(FlightLease, UnixStream)>, Status> {
    let pending = boundary
        .open_flight(&FlightExecRequest { head: at.copied() })
        .map_err(boundary_error_status)?;
    if cancel_tx.send(pending.cancel_handle()).is_err() {
        drop(pending);
        return Ok(None);
    }
    let lease = pending.admitted().map_err(boundary_error_status)?;
    let worker = match lease.worker().try_clone() {
        Ok(socket) => socket,
        Err(error) => {
            return Err(finish_or_cancel_status(lease, Failure::from(error), stack_bytes, metrics));
        }
    };
    Ok(Some((lease, worker)))
}

fn run_single_blocking(
    boundary: &BoundaryClient,
    at: Option<&BlockTarget>,
    task: &Task,
    stack_bytes: usize,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
) -> Result<(Terminal, H256), Status> {
    let Some((lease, worker)) =
        open_statement_worker(boundary, at, stack_bytes, metrics, cancel_tx)?
    else {
        return Err(boundary_error_status(BoundaryError::Remote(WireError::FlightCancelled)));
    };
    let head = lease.head().1;
    let answer = {
        let mut wire = FlightWire::new(worker);
        wire.send_task(task).and_then(|()| wire.next_answer())
    };
    match answer {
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
    stack_bytes: usize,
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
    stack_bytes: usize,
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

enum StreamOutcome {
    Done(Terminal),
    Cancelled,
    Eof,
    Failed(Failure),
}

fn stream_worker_frames(
    worker: UnixStream,
    task: &Task,
    tx: &mpsc::Sender<StreamEvent>,
    ready: &sync::mpsc::Receiver<()>,
) -> StreamOutcome {
    let mut wire = FlightWire::new(worker);
    if let Err(error) = wire.send_task(task) {
        return StreamOutcome::Failed(error);
    }
    // Bound: reads one framed FlightData or Terminal message per iteration until Terminal, EOF, or cancel.
    loop {
        match wire.next_answer() {
            Ok(Some(AnswerFrame::FlightData(frame))) => match frame.into_flight_data() {
                Ok(data) => {
                    if tx.blocking_send(StreamEvent::FlightData(data)).is_err()
                        || ready.recv().is_err()
                    {
                        return StreamOutcome::Cancelled;
                    }
                    if let Err(error) = wire.ack_frame() {
                        return StreamOutcome::Failed(error);
                    }
                }
                Err(error) => return StreamOutcome::Failed(error),
            },
            Ok(Some(AnswerFrame::End(terminal))) => return StreamOutcome::Done(terminal),
            Ok(None) => return StreamOutcome::Eof,
            Err(error) => return StreamOutcome::Failed(error),
        }
    }
}

fn send_stream_failure(tx: &mpsc::Sender<StreamEvent>, status: Status) {
    // reason: the receiver dropped when the Flight client disconnected.
    tx.blocking_send(StreamEvent::Failed(status)).unwrap_or(());
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs the blocking Flight stream loop with its cancel, event, and ack channels"
)]
fn run_stream_blocking(
    boundary: &BoundaryClient,
    at: Option<&BlockTarget>,
    task: &Task,
    stack_bytes: usize,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
    tx: &mpsc::Sender<StreamEvent>,
    ready: &sync::mpsc::Receiver<()>,
) {
    let (lease, worker) = match open_statement_worker(boundary, at, stack_bytes, metrics, cancel_tx)
    {
        Ok(Some(opened)) => opened,
        Ok(None) => return,
        Err(status) => {
            send_stream_failure(tx, status);
            return;
        }
    };
    match stream_worker_frames(worker, task, tx, ready) {
        StreamOutcome::Done(terminal) => match lease.finish() {
            Ok(_) => {
                // reason: the receiver may have dropped right as the final frame arrived.
                tx.blocking_send(StreamEvent::End(terminal)).unwrap_or(());
            }
            Err(error) => send_stream_failure(tx, boundary_error_status(error)),
        },
        StreamOutcome::Cancelled => cancel_lease(lease),
        StreamOutcome::Eof => {
            send_stream_failure(tx, finish_after_eof_status(lease, stack_bytes, metrics));
        }
        StreamOutcome::Failed(error) => {
            send_stream_failure(tx, finish_or_cancel_status(lease, error, stack_bytes, metrics));
        }
    }
}

struct RemoteStream {
    rx: mpsc::Receiver<StreamEvent>,
    ready: sync::mpsc::SyncSender<()>,
    ack_pending: bool,
    cancel_guard: CancelOnDrop,
    #[expect(dead_code, reason = "timers record duration when the active stream drops")]
    timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    done: bool,
}

impl RemoteStream {
    async fn next_item(mut self) -> Option<(Result<FlightData, Status>, Self)> {
        if self.ack_pending {
            self.ack_pending = false;
            // reason: a closed receiver means the blocking reader already stopped.
            self.ready.try_send(()).unwrap_or(());
        }
        if self.done {
            return None;
        }
        self.cancel_guard.wait_armed().await;
        let status = match self.rx.recv().await {
            Some(StreamEvent::FlightData(data)) => {
                self.ack_pending = true;
                return Some((Ok(*data), self));
            }
            Some(StreamEvent::End(Terminal::Done)) => {
                self.cancel_guard.disarm();
                self.done = true;
                return None;
            }
            Some(StreamEvent::End(Terminal::Cost { blocks, bytes, peak })) => {
                flight::trailers_status(blocks, bytes, peak)
            }
            Some(StreamEvent::End(Terminal::Refusal { code, message })) => {
                Status::new(Code::from_i32(code), message)
            }
            Some(StreamEvent::End(_)) => Status::internal("unexpected terminal frame on DoGet"),
            Some(StreamEvent::Failed(status)) => status,
            None => Status::internal("query worker terminated without exit status"),
        };
        self.cancel_guard.disarm();
        self.done = true;
        Some((Err(status), self))
    }
}

impl StatementBackend for BoundaryBackend {
    fn run_single_with_head(
        &self,
        at: Option<&BlockTarget>,
        task: Task,
        metrics: Option<Arc<Metrics>>,
    ) -> SingleFuture {
        let backend = self.clone();
        let at = at.copied();
        Box::pin(async move {
            let permit = backend.acquire_slot().await?;
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let mut cancel_guard = CancelOnDrop::new(cancel_rx);
            let client = backend.boundary.clone();
            let stack_bytes = backend.stack_bytes;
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
        let backend = self.clone();
        let at = at.copied();
        let stream = stream::once(async move {
            let permit = backend.acquire_slot().await?;
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let (tx, rx) = mpsc::channel(1);
            let (ready_tx, ready_rx) = sync::mpsc::sync_channel(1);
            let client = backend.boundary.clone();
            let stack_bytes = backend.stack_bytes;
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
                    &ready_rx,
                );
            }));
            let active = RemoteStream {
                rx,
                ready: ready_tx,
                ack_pending: false,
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
    stack_bytes: usize,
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
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's tasks set the flag while the timer reads it"
    )]
    requested: AtomicBool,
}

impl Connection {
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
}

#[derive(Clone)]
struct Requests {
    service: FlightServiceServer<Server>,
    first_request: Duration,
}

struct Input {
    body: Body,
    received: usize,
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
            self.received = next;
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
        let piece = if answer.remaining.is_empty() {
            let Some(frame) = core::task::ready!(Pin::new(&mut answer.body).poll_frame(cx)) else {
                return Poll::Ready(None);
            };
            match frame?.into_data() {
                Ok(data) if data.len() <= WINDOW => data,
                Ok(mut data) => {
                    let piece = data.split_to(WINDOW);
                    answer.remaining = data;
                    piece
                }
                Err(frame) => return Poll::Ready(Some(Ok(frame))),
            }
        } else if answer.remaining.len() <= WINDOW {
            core::mem::take(&mut answer.remaining)
        } else {
            answer.remaining.split_to(WINDOW)
        };
        // Copy every yielded piece: tonic reuses a growing BytesMut across frames, so any uncopied
        // slice can pin the largest encoded batch in h2's send queue after the statement ends.
        let data = Bytes::copy_from_slice(&piece);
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
        let request = req.map(|body| Input {
            body,
            received: 0,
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
                })
            }))
        })
    }
}

async fn next_socket(
    state: (Vec<TcpListener>, Duration),
) -> Option<(Result<Socket, io::Error>, (Vec<TcpListener>, Duration))> {
    let (listeners, first_request) = state;
    let io = accept(&listeners).await;
    let socket = Socket {
        io,
        connection: Arc::new(Connection::default()),
        outputs: Arc::default(),
        deadline: Box::pin(tokio::time::sleep(first_request)),
    };
    Some((Ok(socket), (listeners, first_request)))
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
    serve_with_age(listeners, server, first_request, CONNECTION_AGE).await
}

async fn serve_with_age(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    connection_age: Duration,
) -> Result<(), tonic::transport::Error> {
    let incoming = stream::unfold((listeners, first_request), next_socket);
    let streams = u32::try_from(STREAMS).expect("the HTTP/2 stream limit fits in u32");
    let window = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
    let headers = u32::try_from(HEADER_LIST).expect("the header list limit fits in u32");
    let builder = tonic::transport::Server::builder()
        .max_concurrent_streams(streams)
        .initial_connection_window_size(window)
        .initial_stream_window_size(window)
        .http2_max_header_list_size(headers)
        .max_connection_age(connection_age);
    builder
        .http2_keepalive_interval(Some(sockets::KEEPALIVE))
        .http2_keepalive_timeout(Some(sockets::KEEPALIVE_TIMEOUT))
        .add_service(Requests::new(server, first_request))
        .serve_with_incoming(incoming.boxed())
        .await
}

/// Holds the in-process loopback boundary sockets and async Flight-lane tasks returned by
/// [`loopback_server`].
#[clippy::has_significant_drop]
pub struct LocalFlight {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    #[expect(dead_code, reason = "keeps dummy non-Flight boundary sockets open while serving")]
    other_lanes: Vec<UnixStream>,
}

impl Drop for LocalFlight {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Wires the production [`admitter`], async Flight boundary lanes, [`shukuzo_node::boundary::BoundaryPool`],
/// and [`remote_server`] over in-process Unix socketpairs for integration tests and benchmarks.
///
/// # Panics
///
/// Panics if the OS cannot create the loopback socketpairs.
pub fn loopback_server(
    store: Arc<Store>,
    pool: Pool<DeclarationKey>,
    reads: ReadGate,
    blocking: tokio::runtime::Handle,
    flight_slots: usize,
    metrics: Option<Metrics>,
) -> (Server, LocalFlight) {
    let slots = flight_slots.max(1);
    let stack_bytes = pool.serving().stack_bytes();
    let admit = admitter(store, pool, reads, blocking.clone());
    let (fast_c, fast_s) = UnixStream::pair().expect("create loopback fast socketpair");
    let (ctrl_c, ctrl_s) = UnixStream::pair().expect("create loopback control socketpair");
    let mut flight_clients = Vec::with_capacity(slots);
    let mut tasks = Vec::with_capacity(slots);
    for _ in 0..slots {
        let (client, server) = UnixStream::pair().expect("create loopback flight socketpair");
        flight_clients.push(client);
        let _guard = blocking.enter();
        tasks.push(service::spawn_flight_lane(server, Arc::clone(&admit)));
    }
    let boundary_pool = shukuzo_node::boundary::BoundaryPool::try_new(
        vec![fast_c],
        vec![ctrl_c],
        flight_clients,
        Arc::new(|_| {}),
    )
    .expect("construct loopback BoundaryPool with valid sockets");
    let boundary = BoundaryClient::new(Arc::new(boundary_pool));
    let server = remote_server(boundary, slots, stack_bytes, metrics, blocking);
    (server, LocalFlight { tasks, other_lanes: vec![fast_s, ctrl_s] })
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
    use shukuzo_sql::boundary::{AnswerFrame, Failure, FlightFrame, Task, Terminal};
    use shukuzo_sql::flight::{self, BlockTarget, H256, Metrics, Server};
    use shukuzo_store::frame::{self, Frames};
    use substrate_prometheus_endpoint::Registry;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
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

    fn idle_server() -> (Server, Vec<UnixStream>, Vec<UnixStream>) {
        let (boundary, fast, control, _flight) = boundary_with_flight_slots(0);
        let server = remote_server(
            boundary,
            0,
            flight::STACK_BYTES,
            None,
            tokio::runtime::Handle::current(),
        );
        (server, fast, control)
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
        let (plain_server, _fa, _ca) = idle_server();
        let (obs_server, _fb, _cb) = idle_server();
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
        let (server, _fast, _control) = idle_server();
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
                        held: 256 << 20,
                        needed: 128 << 20,
                        free: 32 << 20,
                        budget: 1 << 30,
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
            let mut ack = [0_u8; 1];
            (&*worker_node).read_exact(&mut ack).unwrap();
            assert_eq!(ack, [1_u8]);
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
            flight::STACK_BYTES,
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
            flight::STACK_BYTES,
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
            flight::STACK_BYTES,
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
            flight::STACK_BYTES,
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
            flight::STACK_BYTES,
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

        fn notify_fatal(&self, _error: &BoundaryError) {}
    }

    #[tokio::test]
    async fn panic_in_run_stream_blocking_closes_stream_and_releases_slot() {
        let boundary = BoundaryClient::new(Arc::new(PanickingOnceTransport {
            panicked: AtomicBool::new(false),
        }));
        let server = remote_server(
            boundary,
            1,
            flight::STACK_BYTES,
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

    #[tokio::test]
    async fn admitter_reports_closed_pool_as_unavailable() {
        let (chain, _) = shukuzo_store::chain::Request::try_new(
            &shukuzo_test_support::spec::small(&[shukuzo_test_support::spec::small_genesis()]),
            &shukuzo_test_support::runtime::executor(),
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
        let cpus = core::num::NonZeroUsize::new(1).unwrap();
        let limits = shukuzo_workers::pool::Limits {
            query_memory: 2 << 30,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes: flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 1,
        };
        let (pool, supervisor) = shukuzo_workers::pool::channel(&limits, None).unwrap();
        drop(supervisor);
        let admit = crate::flight::admitter(
            store,
            pool,
            shukuzo_sql::boundary::ReadGate::new(cpus),
            tokio::runtime::Handle::current(),
        );
        let (_cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
        let error = match admit(None, cancel_rx).await {
            Ok(_) => panic!("closed pool must not admit a statement"),
            Err(error) => error,
        };
        let status = crate::flight::boundary_error_status(BoundaryError::Remote(error));
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        assert!(status.message().contains("closed"), "{status}");
    }

    async fn write_http2_frame(
        socket: &mut tokio::net::TcpStream,
        kind: u8,
        flags: u8,
        stream: u32,
        bytes: &[u8],
    ) {
        let length = u32::try_from(bytes.len()).unwrap().to_be_bytes();
        let mut header = [0_u8; 9];
        header[..3].copy_from_slice(&length[1..]);
        header[3] = kind;
        header[4] = flags;
        header[5..9].copy_from_slice(&stream.to_be_bytes());
        socket.write_all(&header).await.unwrap();
        socket.write_all(bytes).await.unwrap();
    }

    async fn read_http2_frame(
        socket: &mut tokio::net::TcpStream,
    ) -> std::io::Result<(u8, u8, Vec<u8>)> {
        let mut header = [0_u8; 9];
        let _ = socket.read_exact(&mut header).await?;
        let length =
            (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
        let mut bytes = vec![0; length];
        let _ = socket.read_exact(&mut bytes).await?;
        Ok((header[3], header[4], bytes))
    }

    #[tokio::test]
    async fn connection_age_sends_goaway_and_drains_in_flight_stream() {
        assert_eq!(crate::flight::CONNECTION_AGE, Duration::from_secs(3600));
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let flight_socket = flight_servers.into_iter().next().unwrap();
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel::<()>(1);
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
            let mut ack = [0_u8; 1];
            (&*worker_node).read_exact(&mut ack).unwrap();
            finish_rx.recv().unwrap();
            send_answer(&mut worker_frames, &AnswerFrame::End(Terminal::Done));
            drop(worker_frames);
            drop(worker_node);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
            )
            .unwrap();
        });

        let server = remote_server(
            boundary,
            1,
            flight::STACK_BYTES,
            None,
            tokio::runtime::Handle::current(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let serving = tokio::spawn(async move {
            crate::flight::serve_with_age(
                vec![listener],
                server,
                sockets::FIRST_REQUEST,
                Duration::from_millis(300),
            )
            .await
            .unwrap();
        });

        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await.unwrap();
        write_http2_frame(&mut socket, 4, 0, 0, &[]).await;

        let ticket = sql_ticket("SELECT 1");
        let path = "/arrow.flight.protocol.FlightService/DoGet";
        let mut headers = vec![0x83, 0x86, 0x04, u8::try_from(path.len()).unwrap()];
        headers.extend_from_slice(path.as_bytes());
        headers.extend_from_slice(
            b"\x01\x09localhost\x0f\x10\x10application/grpc\x00\x02te\x08trailers",
        );
        write_http2_frame(&mut socket, 1, 4, 1, &headers).await;
        let mut payload = vec![0];
        payload.extend_from_slice(&u32::try_from(ticket.encoded_len()).unwrap().to_be_bytes());
        ticket.encode(&mut payload).unwrap();
        write_http2_frame(&mut socket, 0, 0x01, 1, &payload).await;

        // Read until the first DATA frame arrives so the stream is actively in flight.
        loop {
            let (kind, flags, _) = read_http2_frame(&mut socket).await.unwrap();
            if kind == 4 && flags & 1 == 0 {
                write_http2_frame(&mut socket, 4, 1, 0, &[]).await;
            }
            if kind == 0 {
                assert_eq!(flags & 1, 0, "DoGet ended before connection aged");
                break;
            }
        }

        // Wait for the aging connection to send a clean HTTP/2 GOAWAY frame.
        let goaway = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let (kind, flags, bytes) = read_http2_frame(&mut socket).await.unwrap();
                if kind == 4 && flags & 1 == 0 {
                    write_http2_frame(&mut socket, 4, 1, 0, &[]).await;
                } else if kind == 6 && flags & 1 == 0 {
                    write_http2_frame(&mut socket, 6, 1, 0, &bytes).await;
                } else if kind == 7 {
                    return bytes;
                }
            }
        })
        .await
        .expect("aging Flight connection must send GOAWAY");
        assert_eq!(goaway.get(4..8).unwrap(), &[0; 4], "GOAWAY error code must be NO_ERROR");

        // Release the in-flight DoGet and verify it still finishes cleanly after GOAWAY.
        finish_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let (kind, flags, bytes) = read_http2_frame(&mut socket).await.unwrap();
                if kind == 6 && flags & 1 == 0 {
                    write_http2_frame(&mut socket, 6, 1, 0, &bytes).await;
                }
                if matches!(kind, 0 | 1) && flags & 1 != 0 {
                    return;
                }
            }
        })
        .await
        .expect("in-flight DoGet must drain cleanly after GOAWAY");

        drop(socket);
        serving.abort();
        let _ = serving.await;
        node_thread.join().unwrap();
    }

    struct TrackedBytes {
        data: Vec<u8>,
        dropped: Arc<AtomicBool>,
    }

    impl AsRef<[u8]> for TrackedBytes {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    impl Drop for TrackedBytes {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn output_copies_chunks_without_pinning_backing_buffer() {
        assert_eq!(crate::flight::STREAMS, 128);
        assert_eq!(crate::flight::WINDOW, 256 << 10);

        let small_dropped = Arc::new(AtomicBool::new(false));
        let small = Bytes::from_owner(TrackedBytes {
            data: vec![0x5A_u8; 4096],
            dropped: Arc::clone(&small_dropped),
        });
        let small_start = small.as_ptr().addr();
        let small_end = small_start + 4096;
        let outputs = Arc::new(Outputs::default());
        let mut small_output = crate::flight::Output {
            key: outputs.allocate_key(),
            active: Some(crate::flight::Answer {
                body: Body::new(Full::new(small).map_err(|never| match never {})),
                remaining: Bytes::new(),
            }),
            outputs: Arc::clone(&outputs),
        };
        let chunk = small_output.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(chunk.len(), 4096);
        assert!(
            !(small_start..small_end).contains(&chunk.as_ptr().addr()),
            "single-window chunk must copy so shared encoder buffers are never pinned"
        );
        assert!(
            small_dropped.load(Ordering::Acquire),
            "backing single-window buffer must drop immediately after chunk is polled"
        );
        assert_eq!(chunk[0], 0x5A);
        assert!(small_output.frame().await.is_none());

        let total = crate::flight::WINDOW + 64;
        let large_dropped = Arc::new(AtomicBool::new(false));
        let large = Bytes::from_owner(TrackedBytes {
            data: vec![0xA5_u8; total],
            dropped: Arc::clone(&large_dropped),
        });
        let large_start = large.as_ptr().addr();
        let large_end = large_start + total;
        let mut large_output = crate::flight::Output {
            key: outputs.allocate_key(),
            active: Some(crate::flight::Answer {
                body: Body::new(Full::new(large).map_err(|never| match never {})),
                remaining: Bytes::new(),
            }),
            outputs,
        };
        let first = large_output.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(first.len(), crate::flight::WINDOW);
        let first_addr = first.as_ptr().addr();
        assert!(
            !(large_start..large_end).contains(&first_addr),
            "first chunk of multi-window frame must copy to avoid pinning"
        );
        assert!(!large_dropped.load(Ordering::Acquire));

        let second = large_output.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(second.len(), 64);
        let second_addr = second.as_ptr().addr();
        assert!(
            !(large_start..large_end).contains(&second_addr),
            "final chunk of multi-window frame must copy to avoid pinning"
        );
        assert!(
            large_dropped.load(Ordering::Acquire),
            "backing multi-window buffer must drop immediately after final chunk is polled"
        );
        assert_eq!(first[0], 0xA5);
        assert_eq!(second[0], 0xA5);
        assert!(large_output.frame().await.is_none());
    }
}
