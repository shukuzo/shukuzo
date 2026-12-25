//! Flight SQL connections, request deadlines, HTTP/2 streams, and serving-child boundary transport.

use core::marker::PhantomData;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::{self, Arc};

use arrow_flight::flight_service_server::{FlightService as _, FlightServiceServer};
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo, Ticket};
use futures::{Stream, StreamExt as _, TryStreamExt as _, stream};
use hyper::body::{Bytes, Frame};
use shukuzo_node::boundary::wire::{
    FlightEnding, FlightExecRequest, FlightExit, WireBlockchainError, WireError, WireRefusal,
};
use shukuzo_node::boundary::{BoundaryClient, BoundaryError, FlightCancel, FlightLease};
use shukuzo_node::listener::{self, CleanClose, SendCap};
use shukuzo_node::service::{self, AdmittedFlight, FlightAdmitter};
use shukuzo_node::sockets::{self, Sockets};
use shukuzo_sql::boundary::{
    AnswerFrame, Failure, Publication, QueryPayload, ReadGate, Task, Terminal,
};
use shukuzo_sql::flight::{
    self, Answers, BlockTarget, Budget, DataStream, DeclarationKey, H256, HistogramTimer, Memory,
    Metrics, Refusal, Server, SingleFuture, StatementBackend,
};
use shukuzo_store::Store;
use shukuzo_workers::pool::{self, Pool};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Instant, Sleep};
use tonic::body::Body;
use tonic::codec::{self, BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{BoxFuture, Service};
use tonic::server::{Grpc, NamedService, ServerStreamingService, UnaryService};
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
/// Time the streams of an aged connection have to finish after its GOAWAY.
const CONNECTION_GRACE: Duration = Duration::from_secs(10);
/// Longest a yielded piece may wait for its client before the whole connection closes. HTTP/2
/// holds the piece where only the end of the connection frees it, so the answer's own shorter
/// deadline cannot.
const PIECE_WAIT: Duration = sockets::KEEPALIVE;
/// Statements that may wait for a Flight slot at once, one connection's streams.
const QUEUED: usize = STREAMS;
/// Longest a statement waits for a Flight slot.
const SLOT_WAIT: Duration = Duration::from_secs(30);
/// Request and reply bytes a server without a shared budget may hold.
const MEMORY: usize = 512 << 20;
const FLIGHT_INFO: &str = "/arrow.flight.protocol.FlightService/GetFlightInfo";
const DO_GET: &str = "/arrow.flight.protocol.FlightService/DoGet";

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
    queue: Arc<Semaphore>,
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
            queue: Arc::new(Semaphore::new(QUEUED)),
            stack_bytes,
            blocking,
        }
    }

    async fn acquire_slot(&self) -> Result<OwnedSemaphorePermit, Status> {
        let Some(permits) = &self.permits else {
            return Err(Status::unavailable("Flight SQL is disabled"));
        };
        let _place_guard = self.queue.try_acquire().map_err(|_full| {
            Status::unavailable(format!("{QUEUED} Flight SQL statements are already waiting"))
        })?;
        tokio::time::timeout(SLOT_WAIT, Arc::clone(permits).acquire_owned())
            .await
            .map_err(|_elapsed| {
                Status::unavailable(format!(
                    "no Flight SQL slot was free within {} seconds",
                    SLOT_WAIT.as_secs()
                ))
            })?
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
    cancel_tx: oneshot::Sender<FlightCancel>,
) -> Result<Option<FlightLease>, Status> {
    let pending = boundary
        .open_flight(&FlightExecRequest { head: at.copied() })
        .map_err(boundary_error_status)?;
    if cancel_tx.send(pending.cancel_handle()).is_err() {
        drop(pending);
        return Ok(None);
    }
    pending.admitted().map(Some).map_err(boundary_error_status)
}

fn run_single_blocking(
    boundary: &BoundaryClient,
    at: Option<&BlockTarget>,
    task: &Task,
    reply: &Memory,
    stack_bytes: usize,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
) -> Result<(Terminal, H256), Status> {
    let Some(lease) = open_statement_worker(boundary, at, cancel_tx)? else {
        return Err(boundary_error_status(BoundaryError::Remote(WireError::FlightCancelled)));
    };
    let head = lease.head().1;
    let answer = Answers::send(lease.worker(), task, reply).and_then(|mut answers| answers.read());
    match answer {
        Ok(Some(AnswerFrame::End(terminal))) => {
            finish_answered(lease, terminal).map(|answered| (answered, head))
        }
        Ok(Some(AnswerFrame::FlightData(_))) => {
            cancel_lease(lease);
            Err(Status::internal("unexpected FlightData frame on metadata call"))
        }
        Ok(None) => Err(finish_after_eof_status(lease, stack_bytes, metrics)),
        Err(error) => Err(finish_or_cancel_status(lease, error, stack_bytes, metrics)),
    }
}

/// Ends the lease of a worker that answered `terminal`. When the pool refused it memory, that is
/// why the statement failed, whatever the worker made of the failed mapping.
fn finish_answered(lease: FlightLease, terminal: Terminal) -> Result<Terminal, Status> {
    let ending = lease.finish().map_err(boundary_error_status)?;
    let Terminal::Refusal { code, message } = terminal else { return Ok(terminal) };
    Err(match ending.refusal.as_ref().map(wire_refusal) {
        Some(refusal) => flight::exhausted_status(Some(&refusal)),
        None => Status::new(Code::from_i32(code), message),
    })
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
    worker: &UnixStream,
    task: &Task,
    reply: &Memory,
    tx: &mpsc::Sender<StreamEvent>,
    ready: &sync::mpsc::Receiver<()>,
) -> StreamOutcome {
    let mut answers = match Answers::send(worker, task, reply) {
        Ok(answers) => answers,
        Err(error) => return StreamOutcome::Failed(error),
    };
    // Bound: reads one framed FlightData or Terminal message per iteration until Terminal, EOF, or cancel.
    loop {
        match answers.read() {
            Ok(Some(AnswerFrame::FlightData(frame))) => match frame.into_flight_data() {
                Ok(data) => {
                    if let Err(error) = answers.encoding(&data) {
                        return StreamOutcome::Failed(error);
                    }
                    if tx.blocking_send(StreamEvent::FlightData(data)).is_err()
                        || ready.recv().is_err()
                    {
                        return StreamOutcome::Cancelled;
                    }
                    if let Err(error) = answers.acknowledge() {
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
    reply: &Memory,
    stack_bytes: usize,
    metrics: Option<&Metrics>,
    cancel_tx: oneshot::Sender<FlightCancel>,
    tx: &mpsc::Sender<StreamEvent>,
    ready: &sync::mpsc::Receiver<()>,
) {
    let lease = match open_statement_worker(boundary, at, cancel_tx) {
        Ok(Some(opened)) => opened,
        Ok(None) => return,
        Err(status) => {
            send_stream_failure(tx, status);
            return;
        }
    };
    match stream_worker_frames(lease.worker(), task, reply, tx, ready) {
        StreamOutcome::Done(terminal) => match finish_answered(lease, terminal) {
            Ok(answered) => {
                // reason: the receiver may have dropped right as the final frame arrived.
                tx.blocking_send(StreamEvent::End(answered)).unwrap_or(());
            }
            Err(status) => send_stream_failure(tx, status),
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
        reply: Arc<Memory>,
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
                    &reply,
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
        reply: Arc<Memory>,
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
                    &reply,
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

type AcceptedStream = Pin<Box<dyn Stream<Item = (TcpStream, core::net::SocketAddr)> + Send>>;

/// Keeps one persistent `accept_with` stream per listener so EMFILE retry delays and episode state
/// on one listener survive accepts on sibling listeners.
fn accepting(listeners: Vec<TcpListener>) -> stream::SelectAll<AcceptedStream> {
    stream::select_all(listeners.into_iter().map(|listener| {
        stream::unfold(listener, async move |socket_listener| {
            let accepted = listener::accept_with(
                &socket_listener,
                SendCap::Lowat(listener::SOCKET_BUFFER_BYTES),
            )
            .await;
            Some((accepted, socket_listener))
        })
        .boxed()
    }))
}

/// Accepts the next connection on any of `listeners` that finds a free place in `places`. A
/// connection past the limit is reset.
async fn accept(
    listeners: &mut stream::SelectAll<AcceptedStream>,
    places: &Sockets,
) -> Option<(TcpStream, sockets::Socket)> {
    // Bound: each pass consumes one accepted connection.
    while let Some((io, peer)) = listeners.next().await {
        if let Some(place) = places.admit_or_replace(&peer.ip()).await {
            return Some((io, place));
        }
        tracing::debug!(limit = places.limit(), "connection limit reached, connection dropped");
    }
    None
}

struct Socket {
    io: TcpStream,
    /// Declared after `io`: the place is free only once the descriptor is closed.
    place: sockets::Socket,
    connection: Arc<Connection>,
    outputs: Arc<Outputs>,
    /// Never later than the next deadline of `outputs` or `ends`.
    deadline: Pin<Box<Sleep>>,
    ends: Instant,
    closing: CleanClose,
}

/// What a Flight server allows its connections.
#[derive(Clone)]
struct Policy {
    first_request: Duration,
    sockets: Arc<Sockets>,
    budget: Arc<Budget>,
    age: Duration,
    grace: Duration,
}

#[derive(Clone)]
struct Requests {
    service: FlightServiceServer<Server>,
    server: Server,
    first_request: Duration,
    budget: Arc<Budget>,
}

/// Follows a request's length-prefixed messages through data frames cut anywhere.
///
/// tonic reserves a message's whole declared length once it has read the prefix, so the length is
/// charged before tonic sees the prefix's last byte. The call holds its request's memory until its
/// answer ends, because the statement, its descriptor and its ticket are read from those bytes.
#[derive(Clone, Copy, Default)]
struct Messages {
    prefix: [u8; codec::HEADER_SIZE],
    filled: usize,
    /// Bytes still to come of the message whose prefix is filled.
    left: usize,
    /// Declared bytes of every message so far, prefixes included.
    declared: usize,
}

impl Messages {
    fn measure(mut self, mut data: &[u8]) -> Result<(Self, usize), Status> {
        let mut needed: usize = 0;
        // Bound: each pass consumes a byte of a prefix or the rest of a message or of `data`.
        while let Some((byte, rest)) = data.split_first() {
            if let Some(slot) = self.prefix.get_mut(self.filled) {
                *slot = *byte;
                self.filled += 1;
                data = rest;
                if self.filled < codec::HEADER_SIZE {
                    continue;
                }
                needed = needed.saturating_add(self.declare()?);
            }
            let taken = data.len().min(self.left);
            data = data.get(taken..).unwrap_or(&[]);
            self.left -= taken;
            if self.left == 0 {
                self.filled = 0;
                // The decoded statement copies its text out of a complete message.
                needed = needed.saturating_add(self.length());
            }
        }
        Ok((self, needed))
    }

    fn length(&self) -> usize {
        let [_, length @ ..] = self.prefix;
        usize::try_from(u32::from_be_bytes(length)).expect("u32 fits in usize")
    }

    fn declare(&mut self) -> Result<usize, Status> {
        let length = self.length();
        if length > flight::MAX_MESSAGE_BYTES {
            // The code tonic gives such a message.
            return Err(Status::out_of_range(format!(
                "Flight message too large: {length} bytes, past the limit of {} bytes.",
                flight::MAX_MESSAGE_BYTES
            )));
        }
        let bytes = codec::HEADER_SIZE + length;
        if bytes > flight::MAX_MESSAGE_BYTES - self.declared {
            return Err(flight::request_too_large());
        }
        self.declared += bytes;
        self.left = length;
        Ok(bytes)
    }
}

struct PendingInput {
    frame: Frame<Bytes>,
    next: Messages,
    wait: BoxFuture<flight::Charge, Status>,
}

struct Input {
    body: Body,
    messages: Messages,
    memory: Arc<Memory>,
    pending: Option<PendingInput>,
    deadline: Pin<Box<Sleep>>,
    first_request: Duration,
}

struct Answer {
    body: Body,
    remaining: Bytes,
    /// The call's request and its reply.
    #[expect(dead_code, reason = "the call's memory is released when the answer ends")]
    memory: [Arc<Memory>; 2],
}

/// One copied piece of an answer, charged and timed until HTTP/2 has written or dropped it.
#[clippy::has_significant_drop]
struct Piece {
    data: Vec<u8>,
    key: u64,
    outputs: Arc<Outputs>,
    #[expect(dead_code, reason = "the piece's bytes are released when it drops")]
    memory: Memory,
}

// plainstyle-allow(banned-trait-impl): `Bytes::from_owner` takes the piece as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Piece {
    fn drop(&mut self) {
        let _ = self.outputs.lock().pieces.remove(&self.key);
    }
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
    /// The pieces HTTP/2 holds, oldest first, each with the instant its client is too late.
    pieces: BTreeMap<u64, Instant>,
    idle: Option<Waker>,
}

impl Pending {
    const fn allocate_key(&mut self) -> u64 {
        let key = self.next_key;
        self.next_key = self.next_key.wrapping_add(1);
        key
    }
}

enum Deadline {
    /// The client took too long over this answer, which ends alone.
    Expired(Box<Blocked>),
    /// The connection held a piece for too long, or outlived its age.
    Closed,
    /// Nothing is due before this instant.
    Wait(Instant),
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
        self.lock().allocate_key()
    }

    /// Parks what is left of an answer while the client takes the piece it yielded, and returns
    /// the piece's key.
    fn park(&self, key: u64, left: Option<Answer>) -> u64 {
        let (piece, wake) = {
            let mut pending_guard = self.lock();
            let now = Instant::now();
            let until = now + sockets::KEEPALIVE_TIMEOUT;
            pending_guard.blocked.extend(left.map(|answer| Blocked { key, until, answer }));
            let piece = pending_guard.allocate_key();
            let _ = pending_guard.pieces.insert(piece, now + PIECE_WAIT);
            (piece, pending_guard.idle.take())
        };
        if let Some(waker) = wake {
            waker.wake();
        }
        piece
    }

    /// What the deadlines of a connection that closes at `ends` ask for now. `waker` learns of an
    /// answer parked after the last one left.
    fn next_deadline(&self, ends: Instant, waker: &Waker) -> Deadline {
        let mut pending_guard = self.lock();
        let now = Instant::now();
        if let Some(expired) = pending_guard.blocked.pop_front_if(|first| first.until <= now) {
            return Deadline::Expired(Box::new(expired));
        }
        let piece = pending_guard.pieces.first_key_value().map(|(_, until)| *until);
        let closes = piece.into_iter().fold(ends, Instant::min);
        if closes <= now {
            return Deadline::Closed;
        }
        match pending_guard.blocked.front() {
            Some(first) => Deadline::Wait(closes.min(first.until)),
            None => {
                pending_guard.idle = Some(waker.clone());
                Deadline::Wait(closes)
            }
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
    /// Pending async piece charge while the background grower preempts a query worker.
    charging: Option<BoxFuture<Memory, Status>>,
    /// Set once the answer has yielded all it had, or a status that ended it early.
    done: bool,
    /// Whether the trailers are the answer's last message.
    web: bool,
    outputs: Arc<Outputs>,
    budget: Arc<Budget>,
}

impl Output {
    /// Ends an answer whose headers are already sent.
    fn end(&mut self, status: Status) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.done = true;
        self.active = None;
        self.charging = None;
        // reason: the trailers of a gRPC-Web answer are data, which the client may never take and
        // which may fall inside a message, so an error resets the stream.
        if self.web {
            return Poll::Ready(Some(Err(status)));
        }
        let mut trailers = http::HeaderMap::new();
        status.add_header(&mut trailers)?;
        Poll::Ready(Some(Ok(Frame::trailers(trailers))))
    }

    fn charge_piece(&self, bytes: usize) -> BoxFuture<Memory, Status> {
        let budget = Arc::clone(&self.budget);
        Box::pin(async move { Memory::new_async(&budget, bytes).await })
    }

    fn poll_piece_memory(
        &mut self,
        bytes: usize,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Memory, Status>> {
        if self.charging.is_none() {
            self.charging = Some(self.charge_piece(bytes));
        }
        let wait = self.charging.as_mut().expect("piece charge future was just installed");
        let ready = core::task::ready!(wait.as_mut().poll(cx));
        self.charging = None;
        Poll::Ready(ready)
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if self.active.is_none() {
            let _ = self.outputs.take(self.key);
        }
    }
}

type FramePoll = Poll<Option<Result<Frame<Bytes>, Status>>>;

const GRPC_WEB: &str = "application/grpc-web+proto";

/// The message that carries the trailers of a gRPC-Web answer, which its first byte marks.
fn web_trailers(trailers: &http::HeaderMap) -> Bytes {
    let fields = trailers
        .iter()
        .flat_map(|(name, value)| [name.as_str().as_bytes(), b": ", value.as_bytes(), b"\r\n"]);
    let fields = fields.collect::<Vec<_>>().concat();
    let length = u32::try_from(fields.len()).expect("trailers fit a message");
    Bytes::from([&[0x80][..], &length.to_be_bytes(), &fields].concat())
}

impl Input {
    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Option<FramePoll> {
        let pending = self.pending.as_mut()?;
        match pending.wait.as_mut().poll(cx) {
            Poll::Pending => Some(Poll::Pending),
            Poll::Ready(result) => {
                let PendingInput { frame, next, wait: _ } =
                    self.pending.take().expect("pending input was just polled");
                match result {
                    Ok(charge) => {
                        self.memory.absorb(charge);
                        self.messages = next;
                        Some(Poll::Ready(Some(Ok(frame))))
                    }
                    Err(status) => Some(Poll::Ready(Some(Err(status)))),
                }
            }
        }
    }
}

impl hyper::body::Body for Input {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> FramePoll {
        if self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err(Status::deadline_exceeded(format!(
                "Flight request was not complete after {} seconds.",
                self.first_request.as_secs_f64()
            )))));
        }
        let this = &mut *self;
        if let Some(ready) = this.poll_pending(cx) {
            return ready;
        }
        let Some(frame) = core::task::ready!(Pin::new(&mut this.body).poll_frame(cx)) else {
            return Poll::Ready(None);
        };
        let frame = frame?;
        let Some(data) = frame.data_ref() else { return Poll::Ready(Some(Ok(frame))) };
        let (next, needed) = this.messages.measure(data)?;
        if needed == 0 {
            this.messages = next;
            return Poll::Ready(Some(Ok(frame)));
        }
        let Some(budget) = this.memory.budget() else {
            this.messages = next;
            return Poll::Ready(Some(Ok(frame)));
        };
        let wait = Box::pin(async move { Memory::charge_async(&budget, needed).await });
        this.pending = Some(PendingInput { frame, next, wait });
        this.poll_pending(cx).expect("pending input was just installed")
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
        if this.done {
            return Poll::Ready(None);
        }
        if this.active.is_none() {
            this.active = this.outputs.take(this.key);
        }
        let Some(answer) = &mut this.active else {
            return this.end(Status::deadline_exceeded(format!(
                "The client took no more than {WINDOW} bytes of this result in {} seconds, so the node ended it.",
                sockets::KEEPALIVE_TIMEOUT.as_secs()
            )));
        };
        if answer.remaining.is_empty() {
            let Some(frame) = core::task::ready!(Pin::new(&mut answer.body).poll_frame(cx)) else {
                return Poll::Ready(None);
            };
            match frame?.into_data() {
                Ok(data) => answer.remaining = data,
                Err(frame) if this.web => {
                    let trailers = frame.into_trailers().expect("a frame holds data or trailers");
                    answer.remaining = web_trailers(&trailers);
                }
                Err(frame) => return Poll::Ready(Some(Ok(frame))),
            }
        }
        let bytes = answer.remaining.len().min(WINDOW);
        let ready = this.poll_piece_memory(bytes, cx);
        let memory = match core::task::ready!(ready) {
            Ok(memory) => memory,
            Err(status) => return this.end(status),
        };
        let active = this.active.as_mut().expect("the active answer remained installed");
        // Copy every yielded piece: tonic reuses a growing BytesMut across frames, so any uncopied
        // slice can pin the largest encoded batch in h2's send queue after the statement ends.
        let data = Vec::from(active.remaining.split_to(bytes).as_ref());
        let parked = this.active.take().expect("the active answer supplied the data");
        this.done = parked.remaining.is_empty() && parked.body.is_end_stream();
        let left = if this.done { None } else { Some(parked) };
        let key = this.outputs.park(this.key, left);
        let piece = Piece { data, key, outputs: Arc::clone(&this.outputs), memory };
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(piece)))))
    }

    fn is_end_stream(&self) -> bool {
        self.done
            || self
                .active
                .as_ref()
                .is_some_and(|answer| answer.remaining.is_empty() && answer.body.is_end_stream())
    }
}

/// Encodes each message into a buffer reserved at its exact size, and hands it on before the next.
/// The generated service's codec doubles its buffer as each field is written, past the bytes its
/// reply is charged.
struct Exact<Reply, Message>(PhantomData<fn(Message) -> Reply>);

impl<Reply: prost::Message + 'static, Message: prost::Message + Default + 'static> Codec
    for Exact<Reply, Message>
{
    type Encode = Reply;
    type Decode = Message;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        Self(PhantomData)
    }

    fn decoder(&mut self) -> Self {
        Self(PhantomData)
    }
}

impl<Reply: prost::Message, Message> Encoder for Exact<Reply, Message> {
    type Item = Reply;
    type Error = Status;

    fn encode(&mut self, item: Reply, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.reserve(item.encoded_len());
        item.encode(dst).map_err(|error| Status::internal(format!("{error}")))
    }

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::new(0, 0)
    }
}

impl<Reply, Message: prost::Message + Default> Decoder for Exact<Reply, Message> {
    type Item = Message;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Message>, Status> {
        Message::decode(src).map(Some).map_err(|error| Status::internal(format!("{error}")))
    }
}

/// The methods whose replies can be large.
struct Large(Server);

impl UnaryService<FlightDescriptor> for Large {
    type Response = FlightInfo;
    type Future = BoxFuture<tonic::Response<FlightInfo>, Status>;

    fn call(&mut self, request: tonic::Request<FlightDescriptor>) -> Self::Future {
        let server = self.0.clone();
        Box::pin(async move { server.get_flight_info(request).await })
    }
}

impl ServerStreamingService<Ticket> for Large {
    type Response = FlightData;
    type ResponseStream = DataStream;
    type Future = BoxFuture<tonic::Response<DataStream>, Status>;

    fn call(&mut self, request: tonic::Request<Ticket>) -> Self::Future {
        let server = self.0.clone();
        Box::pin(async move { server.do_get(request).await })
    }
}

fn exact<Reply: prost::Message + 'static, Message: prost::Message + Default + 'static>()
-> Grpc<Exact<Reply, Message>> {
    Grpc::new(Exact(PhantomData))
        .max_decoding_message_size(flight::MAX_MESSAGE_BYTES)
        .max_encoding_message_size(flight::MAX_RESULT_BYTES)
}

impl Requests {
    fn new(server: Server, first_request: Duration, budget: Arc<Budget>) -> Self {
        Self {
            service: FlightServiceServer::new(server.clone())
                .max_decoding_message_size(flight::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(flight::MAX_RESULT_BYTES),
            server,
            first_request,
            budget,
        }
    }

    fn answer(
        &mut self,
        request: http::Request<Input>,
    ) -> BoxFuture<http::Response<Body>, core::convert::Infallible> {
        let large = Large(self.server.clone());
        match request.uri().path() {
            FLIGHT_INFO => Box::pin(async move { Ok(exact().unary(large, request).await) }),
            DO_GET => Box::pin(async move { Ok(exact().server_streaming(large, request).await) }),
            _ => self.service.call(request),
        }
    }
}

impl NamedService for Requests {
    const NAME: &'static str = <FlightServiceServer<Server> as NamedService>::NAME;
}

impl Service<http::Request<Body>> for Requests {
    type Response = http::Response<Body>;
    type Error = core::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::<http::Request<Body>>::poll_ready(&mut self.service, cx)
    }

    fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
        let (connection, outputs) = req
            .extensions_mut()
            .remove::<<Socket as Connected>::ConnectInfo>()
            .expect("the Flight socket attaches its connection");
        connection.request();
        let web = req.headers().get(http::header::CONTENT_TYPE).is_some_and(|content| {
            [GRPC_WEB.as_bytes(), b"application/grpc-web"].contains(&content.as_bytes())
        });
        let budget = Arc::clone(&self.budget);
        let [received, reply] = [(); 2].map(|()| {
            Arc::new(Memory::try_new(&budget, 0).expect("a budget always holds no bytes"))
        });
        let _ = req.extensions_mut().insert(Arc::clone(&reply));
        let memory = [Arc::clone(&received), reply];
        let request = req.map(|body| Input {
            body,
            messages: Messages::default(),
            memory: received,
            pending: None,
            deadline: Box::pin(tokio::time::sleep(self.first_request)),
            first_request: self.first_request,
        });
        let response = self.answer(request);
        Box::pin(async move {
            let mut response = response.await?.map(|body| Output {
                key: outputs.allocate_key(),
                active: Some(Answer { body, remaining: Bytes::new(), memory }),
                charging: None,
                done: false,
                web,
                outputs,
                budget,
            });
            if web {
                let content = http::HeaderValue::from_static(GRPC_WEB);
                let _ = response.headers_mut().insert(http::header::CONTENT_TYPE, content);
            }
            Ok(response.map(Body::new))
        })
    }
}

async fn next_socket(
    state: (stream::SelectAll<AcceptedStream>, Policy),
) -> Option<(Result<Socket, io::Error>, (stream::SelectAll<AcceptedStream>, Policy))> {
    let (mut listeners, policy) = state;
    let (io, place) = accept(&mut listeners, &policy.sockets).await?;
    let ends = Instant::now() + policy.age + policy.grace;
    Some((Ok(Socket::new(io, place, ends)), (listeners, policy)))
}

/// Serves Flight SQL on `listeners` with connections and memory of its own, as
/// [`serve_shared`] does with the process's.
///
/// # Errors
///
/// Returns the transport error if the server fails.
pub async fn serve_serving(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
) -> Result<(), tonic::transport::Error> {
    let connections = usize::try_from(shukuzo_workers::budget::MOST_CONNECTIONS)
        .expect("the connection limit fits usize");
    let sockets = Arc::new(Sockets::new(connections, first_request));
    let budget = Arc::new(Budget::try_new(MEMORY).expect("the default memory is positive"));
    serve_shared(listeners, server, first_request, sockets, budget).await
}

/// Serves Flight SQL on `listeners` inside the serving process until the transport fails.
///
/// Each connection takes a place in `sockets` until it is closed, and starts a request within that
/// pool's timeout. Each stream has `first_request` to finish sending its request body. Request and
/// reply bytes are charged to `budget`, and a call it refuses ends with `RESOURCE_EXHAUSTED`.
/// Dropping `DoGet` drops its query, as does waiting for stream credit for
/// [`sockets::KEEPALIVE_TIMEOUT`].
///
/// # Errors
///
/// Returns the transport error if the server fails.
pub async fn serve_shared(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    sockets: Arc<Sockets>,
    budget: Arc<Budget>,
) -> Result<(), tonic::transport::Error> {
    let (age, grace) = (CONNECTION_AGE, CONNECTION_GRACE);
    serve(listeners, server, Policy { first_request, sockets, budget, age, grace }).await
}

async fn serve(
    listeners: Vec<TcpListener>,
    server: Server,
    policy: Policy,
) -> Result<(), tonic::transport::Error> {
    let requests = Requests::new(server, policy.first_request, Arc::clone(&policy.budget));
    let streams = u32::try_from(STREAMS).expect("the HTTP/2 stream limit fits in u32");
    let window = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
    let headers = u32::try_from(HEADER_LIST).expect("the header list limit fits in u32");
    // tonic never sends GOAWAY once it has a grace period, so the socket enforces the grace.
    let builder = tonic::transport::Server::builder()
        .max_concurrent_streams(streams)
        .initial_connection_window_size(window)
        .initial_stream_window_size(window)
        .http2_max_header_list_size(headers)
        .max_connection_age(policy.age);
    let incoming = stream::unfold((accepting(listeners), policy), next_socket);
    builder
        .http2_keepalive_interval(Some(sockets::KEEPALIVE))
        .http2_keepalive_timeout(Some(sockets::KEEPALIVE_TIMEOUT))
        .add_service(requests)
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
    /// Wraps an accepted connection that closes at `ends` at the latest.
    fn new(io: TcpStream, place: sockets::Socket, ends: Instant) -> Self {
        Self {
            io,
            place,
            connection: Arc::new(Connection::default()),
            outputs: Arc::default(),
            deadline: Box::pin(tokio::time::sleep_until(ends)),
            ends,
            closing: CleanClose::default(),
        }
    }

    /// Ends the answers whose clients took too long, and fails once the connection itself has.
    fn poll_deadlines(&mut self, cx: &mut Context<'_>) -> Result<(), io::ErrorKind> {
        if self.connection.requested() {
            self.place.requested();
        } else if self.place.poll_expired(cx).is_ready() {
            tracing::debug!("no Flight request before the first-request deadline");
            return Err(io::ErrorKind::TimedOut);
        }
        // Bound: each pass removes one of STREAMS expired answers or moves the timer forward.
        loop {
            let next = match self.outputs.next_deadline(self.ends, cx.waker()) {
                Deadline::Wait(next) => next,
                Deadline::Expired(answer) => {
                    drop(answer);
                    continue;
                }
                Deadline::Closed => {
                    tracing::debug!(
                        "the Flight client left output unread or outlived its connection"
                    );
                    return Err(io::ErrorKind::TimedOut);
                }
            };
            // An earlier wake is harmless when the client has already taken that piece.
            if self.deadline.deadline() <= next && self.deadline.as_mut().poll(cx).is_pending() {
                return Ok(());
            }
            self.deadline.as_mut().reset(next);
        }
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_deadlines(cx)?;
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_deadlines(cx)?;
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_deadlines(cx)?;
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_deadlines(cx)?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        this.closing.poll(&mut this.io, sockets::KEEPALIVE_TIMEOUT, cx)
    }
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;
    use core::marker::PhantomData;
    use core::pin::Pin;
    use core::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
    use core::task::{Context, Poll, Waker};
    use core::time::Duration;
    use std::alloc::System;
    use std::io::{ErrorKind, Read as _};
    use std::os::fd::{AsFd as _, OwnedFd};
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;
    use std::thread;

    use arrow_flight::flight_service_server::FlightService as _;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _, TicketStatementQuery};
    use arrow_flight::{Empty, FlightData, FlightDescriptor, FlightInfo, Ticket};
    use bytes::Bytes;
    use futures::StreamExt as _;
    use http::HeaderMap;
    use http_body_util::{BodyExt as _, Full, StreamBody};
    use hyper::body::{Body as _, Frame};
    use prost::Message as _;
    use shukuzo_node::boundary::wire::{
        self, FlightEnding, FlightExecReply, FlightExit, WireError, WireRefusal,
    };
    use shukuzo_node::boundary::{
        self, BoundaryClient, BoundaryError, BoundaryPool, BoundaryTransport, CallLane,
        PendingFlightHandle,
    };
    use shukuzo_node::sockets::{self, Sockets};
    use shukuzo_sql::boundary::{AnswerFrame, Failure, FlightFrame, QueryPayload, Task, Terminal};
    use shukuzo_sql::flight::{
        self, BlockTarget, Budget, H256, Memory, Metrics, Server, StatementBackend as _,
    };
    use shukuzo_store::frame::{self, Frames};
    use shukuzo_test_utils::allocations::{self, Counting, Hooked, Hooks};
    use substrate_prometheus_endpoint::Registry;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::time::Instant;
    use tonic::body::Body;
    use tonic::codegen::Service as _;
    use tonic::{Code, Request};

    use crate::flight::{
        Answer, Blocked, Connection, Exact, Output, Outputs, Policy, Requests, remote_server,
    };

    #[global_allocator]
    static ALLOCATOR: Hooked<System, Serving> = Hooked(Counting(System), Serving);

    thread_local! {
        static SERVING: Cell<bool> = const { Cell::new(false) };
    }
    static LIVE: AtomicIsize = AtomicIsize::new(0);
    static MOST: AtomicIsize = AtomicIsize::new(0);

    /// Follows the large buffers of the threads marked as serving, whichever of them frees one.
    struct Serving;

    impl Serving {
        fn changed(size: usize, sign: isize) {
            if size >= 32 << 10 && SERVING.get() {
                let change = sign * isize::try_from(size).unwrap();
                let live = LIVE.fetch_add(change, Ordering::SeqCst) + change;
                let _ = MOST.fetch_max(live, Ordering::SeqCst);
            }
        }
    }

    impl Hooks for Serving {
        fn allocated(&self, _ptr: usize, size: usize) {
            Self::changed(size, 1);
        }

        fn freed(&self, _ptr: usize, size: usize) {
            Self::changed(size, -1);
        }

        fn reallocated(&self, _old: usize, old_size: usize, _new: usize, new_size: usize) {
            Self::changed(new_size, 1);
            Self::changed(old_size, -1);
        }
    }

    fn budget(bytes: usize) -> Arc<Budget> {
        Arc::new(Budget::try_new(bytes).unwrap())
    }

    fn policy(connections: usize, bytes: usize) -> Policy {
        Policy {
            first_request: sockets::FIRST_REQUEST,
            sockets: Arc::new(Sockets::new(connections, sockets::FIRST_REQUEST)),
            budget: budget(bytes),
            age: crate::flight::CONNECTION_AGE,
            grace: crate::flight::CONNECTION_GRACE,
        }
    }

    fn answer(data: Bytes) -> Answer {
        let body = Body::new(Full::new(data).map_err(|never| match never {}));
        Answer { body, remaining: Bytes::new(), memory: Default::default() }
    }

    fn output(data: Bytes, outputs: &Arc<Outputs>, budget: &Arc<Budget>) -> Output {
        Output {
            key: outputs.allocate_key(),
            active: Some(answer(data)),
            charging: None,
            done: false,
            web: false,
            outputs: Arc::clone(outputs),
            budget: Arc::clone(budget),
        }
    }

    /// The prefix of a message that, with its prefix, is `bytes` long.
    fn prefix(bytes: usize) -> [u8; 5] {
        let mut prefix = [0; 5];
        prefix[1..].copy_from_slice(&u32::try_from(bytes - 5).unwrap().to_be_bytes());
        prefix
    }

    fn message(body: &impl prost::Message) -> Bytes {
        let mut message = prefix(5 + body.encoded_len()).to_vec();
        body.encode(&mut message).unwrap();
        Bytes::from(message)
    }

    /// A request body that sends `chunks` and then stalls.
    fn stalled<Chunks: IntoIterator<Item = Bytes, IntoIter: Send + 'static>>(
        chunks: Chunks,
    ) -> Body {
        let frames = chunks.into_iter().map(|bytes| Ok::<_, tonic::Status>(Frame::data(bytes)));
        Body::new(StreamBody::new(futures::stream::iter(frames).chain(futures::stream::pending())))
    }

    /// Once this returns, the serving side holds its descriptor. macOS breaks a socket whose last
    /// other descriptor closes while that one is still in flight, so its copy is dropped after.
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
        let mut observed = Requests::new(obs_server, sockets::FIRST_REQUEST, budget(1 << 20));
        let methods =
            &["GetFlightInfo", "DoGet", "GetSchema", "DoPut", "Handshake", "DoExchange"][..];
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
        let budget = budget(9 << 20);
        let mut service = Requests::new(server, Duration::from_millis(300), Arc::clone(&budget));
        let stalled_connection = Arc::new(Connection::default());
        let mut partial = |method| {
            let chunks = [Bytes::copy_from_slice(&prefix(4 << 20)), Bytes::from(vec![0; 8192])];
            service.call(request(stalled(chunks), method, &stalled_connection))
        };
        let mut schema = partial("GetSchema");
        let mut upload = partial("DoPut");
        assert!(futures::poll!(&mut schema).is_pending());
        assert!(futures::poll!(&mut upload).is_pending());
        assert_eq!(budget.remaining(), 1 << 20);
        let refused = partial("GetSchema").await.unwrap();
        assert_eq!(refused.headers()["grpc-status"], "8");
        assert_eq!(budget.remaining(), 1 << 20);

        // Another client's small request still fits beside the parked bodies.
        let input = body(&[message(&Empty {})], None).await;
        let answer = service
            .call(request(input, "ListActions", &Arc::new(Connection::default())))
            .await
            .unwrap();
        let result = answer.into_body().collect().await.unwrap();
        assert_eq!(result.trailers().unwrap()["grpc-status"], "0");
        drop(result);

        for parked in [schema, upload] {
            let response = parked.await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "4");
        }
        assert_eq!(budget.remaining(), budget.limit());
    }

    #[tokio::test]
    async fn prefixes_cut_anywhere_are_charged_before_tonic_reads_them() {
        let (server, _fast, _control) = idle_server();
        let budget = budget(16 << 20);
        let mut service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let connection = Arc::new(Connection::default());
        let mut call =
            |chunks: Vec<Bytes>| service.call(request(stalled(chunks), "DoPut", &connection));
        let first =
            message(&FlightData { app_metadata: vec![7; 100].into(), ..Default::default() });
        let text = first.len() - 5;
        let sent = [&first[..], &prefix(3 << 20)].concat();
        for size in [1, 4, 5, 6, sent.len()] {
            let chunks: Vec<_> = sent.chunks(size).map(Bytes::copy_from_slice).collect();
            let mut received = Vec::new();
            let mut messages = crate::flight::Messages::default();
            let mut read = |messages: &mut crate::flight::Messages, data: &[u8]| {
                let (next, needed) = messages.measure(data)?;
                received.push(Memory::try_new(&budget, needed)?);
                *messages = next;
                Ok::<(), tonic::Status>(())
            };
            let (last, before) = chunks.split_last().unwrap();
            for chunk in before {
                read(&mut messages, chunk).unwrap();
            }
            if !before.is_empty() {
                assert_eq!(budget.limit() - budget.remaining(), first.len() + text);
            }
            read(&mut messages, last).unwrap();
            assert_eq!(budget.limit() - budget.remaining(), first.len() + text + (3 << 20));
            // The two messages together may not pass the limit of one.
            let status = read(&mut messages, &vec![0; (3 << 20) - 5])
                .and_then(|()| read(&mut messages, &prefix(1 << 20)));
            assert_eq!(status.unwrap_err().code(), Code::ResourceExhausted);
        }
        let peak_guard = allocations::peak(1 << 20);
        let oversized = call(vec![Bytes::from_static(&[0, 255, 255, 255, 255])]).await.unwrap();
        assert_eq!(oversized.headers()["grpc-status"], "11");
        assert_eq!(peak_guard.bytes(), 0);
    }

    #[tokio::test]
    async fn a_refused_web_call_holds_no_more_than_its_trailers() {
        let budget = budget(1 << 24);
        let (server, _fast, _control) = idle_server();
        let mut service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let sql = "x".repeat(1 << 20);
        let body = body(&[message(&sql_ticket(&sql))], None).await;
        let mut request = request(body, "DoGet", &Arc::default());
        let web = http::HeaderValue::from_static(crate::flight::GRPC_WEB);
        let _ = request.headers_mut().insert(http::header::CONTENT_TYPE, web);
        let mut answer = service.call(request).await.unwrap().into_body();
        // HTTP/2 holds the frame, and with it the body, until the client grants a window.
        let trailers = answer.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(trailers.starts_with(&[0x80]) && answer.is_end_stream());
        assert_eq!(budget.limit() - budget.remaining(), trailers.len());
        drop(trailers);
        assert_eq!(budget.remaining(), budget.limit());
    }

    #[tokio::test]
    async fn partial_prefixes_reserve_no_more_than_the_budget() {
        let limit = 40 << 20;
        let admitted = limit / flight::MAX_MESSAGE_BYTES;
        for (connections, streams) in [(16, 64), (2, 128)] {
            let (server, _fast, _control) = idle_server();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let policy = policy(connections, limit);
            let budget = Arc::clone(&policy.budget);
            // The server runs on this test's thread, whose large allocations are tonic's messages.
            let peak_guard = allocations::peak(1 << 20);
            let serving = tokio::spawn(crate::flight::serve(vec![listener], server, policy));
            let mut clients = Vec::new();
            for _ in 0..connections {
                let mut socket = open(address).await;
                for stream in 0..streams {
                    let stream = 2 * stream + 1;
                    write_http2_frame(&mut socket, 1, 4, stream, &headers("GetSchema")).await;
                    let message = prefix(flight::MAX_MESSAGE_BYTES);
                    write_http2_frame(&mut socket, 0, 0, stream, &message).await;
                }
                clients.push(socket);
            }
            let refused = AtomicUsize::new(0);
            let expected = connections * usize::try_from(streams).unwrap() - admitted;
            let reads = futures::future::join_all(clients.iter_mut().map(async |socket| {
                loop {
                    let (kind, flags, _) = read_http2_frame(socket).await.unwrap();
                    if kind == 1 && flags & 1 != 0 {
                        let _ = refused.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
            let all = async {
                while refused.load(Ordering::Relaxed) < expected {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(8), async {
                tokio::select! {
                    ended = reads => drop::<Vec<()>>(ended),
                    () = all => {}
                }
            })
            .await
            .expect("every call past the budget is refused");
            assert_eq!(refused.load(Ordering::Relaxed), expected);
            assert_eq!(budget.limit() - budget.remaining(), admitted * flight::MAX_MESSAGE_BYTES);
            assert!(peak_guard.bytes() > limit / 2);
            assert!(peak_guard.bytes() <= limit, "{} bytes were live", peak_guard.bytes());
            drop(clients);
            tokio::time::timeout(Duration::from_secs(3), async {
                while budget.remaining() < budget.limit() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("closed connections release their requests");
            serving.abort();
            let _ = serving.await;
        }
    }

    #[tokio::test]
    async fn queued_statements_keep_their_request_charged() {
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let blocking = tokio::runtime::Handle::current();
        let server = remote_server(boundary, 1, flight::STACK_BYTES, None, blocking);
        let budget = budget(1 << 20);
        let mut service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let connection = Arc::new(Connection::default());
        let message = message(sql_descriptor("SELECT 1").get_ref());
        let mut calls = Vec::new();
        for method in ["GetFlightInfo", "GetSchema"] {
            let input = body(core::slice::from_ref(&message), None).await;
            let mut call = service.call(request(input, method, &connection));
            assert!(futures::poll!(&mut call).is_pending());
            calls.push(call);
        }
        assert_eq!(budget.limit() - budget.remaining(), 2 * (2 * message.len() - 5));
        // The node never answers the statement that has the slot.
        drop(calls);
        assert_eq!(budget.remaining(), budget.limit());
        drop(flight_servers);
    }

    /// A worker that outlives a refused mapping words it itself, and only the pool knows why.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_mapping_reaches_the_client_with_the_figures_of_the_pool() {
        let (boundary, _fast, _control, mut flight_servers) = boundary_with_flight_slots(1);
        let node = Arc::new(flight_servers.remove(0));
        let serving = thread::spawn(move || {
            let mut frames = Frames::new(Arc::clone(&node), |sock| sock);
            let refusal = WireRefusal { held: 200, needed: 100, free: 50, budget: 1000 };
            for refusal in [None, None, Some(refusal), Some(refusal)] {
                let _ = boundary::read_request(&node, &mut Default::default()).unwrap().unwrap();
                let (worker_node, worker_serving) = UnixStream::pair().unwrap();
                let head = FlightExecReply { head: (1, H256::repeat_byte(1)) };
                boundary::reply_flight_open(&mut frames, Ok((&head, worker_serving.as_fd())))
                    .unwrap();
                let worker = Arc::new(worker_node);
                let _ = frame::read_request::<Task>(
                    &worker,
                    shukuzo_sql::boundary::MAX_REQUEST_BYTES,
                    &mut Default::default(),
                )
                .unwrap();
                let answer = AnswerFrame::End(Terminal::Refusal {
                    code: Code::Internal.into(),
                    message: String::from("cannot create module"),
                });
                Frames::new(worker, |sock| sock)
                    .reply::<AnswerFrame, Failure>(Ok(&answer))
                    .unwrap();
                let ending = FlightEnding { exit: FlightExit::Exited(0), refusal };
                boundary::reply_flight_ending(&mut frames, &ending).unwrap();
            }
        });
        let blocking = tokio::runtime::Handle::current();
        let backend =
            crate::flight::BoundaryBackend::new(boundary, 1, flight::STACK_BYTES, blocking);
        let query = || QueryPayload::Sql { sql: String::from("SELECT 1"), parameters: Vec::new() };
        for (code, message) in [
            (Code::Internal, "cannot create module"),
            (
                Code::ResourceExhausted,
                "query memory exhausted: the statement holds 200 bytes and needs 100 more; \
                 50 of the 1000-byte budget are free",
            ),
        ] {
            let reply = || Arc::new(Memory::default());
            let task = Task::Describe { query: query() };
            let single = backend.run_single_with_head(None, task, reply(), None).await;
            let mut stream = backend.execute(None, query(), reply(), None, (None, None));
            for status in [single.unwrap_err(), stream.next().await.unwrap().unwrap_err()] {
                assert_eq!((status.code(), status.message()), (code, message));
            }
        }
        serving.join().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_statements_are_bounded_in_number_and_time() {
        let (boundary, _fast, _control, _flight) = boundary_with_flight_slots(1);
        let blocking = tokio::runtime::Handle::current();
        let backend =
            crate::flight::BoundaryBackend::new(boundary, 1, flight::STACK_BYTES, blocking);
        let running = backend.acquire_slot().await.unwrap();
        let mut waiting: Vec<_> =
            (0..crate::flight::QUEUED).map(|_| Box::pin(backend.acquire_slot())).collect();
        for wait in &mut waiting {
            assert!(futures::poll!(wait).is_pending());
        }
        assert_eq!(backend.acquire_slot().await.unwrap_err().code(), Code::Unavailable);
        drop(running);
        let running = waiting.remove(0).await.unwrap();
        let started = Instant::now();
        for wait in waiting {
            assert_eq!(wait.await.unwrap_err().code(), Code::Unavailable);
        }
        assert_eq!(started.elapsed(), crate::flight::SLOT_WAIT);
        drop(running);
        drop(backend.acquire_slot().await.unwrap());
    }

    #[tokio::test]
    async fn flight_info_encodes_into_one_exact_buffer() {
        let text = |byte| Bytes::from(vec![byte; 3 << 20]);
        let info = FlightInfo::new()
            .with_descriptor(FlightDescriptor::new_cmd(text(1)))
            .with_endpoint(arrow_flight::FlightEndpoint::new().with_ticket(Ticket::new(text(2))));
        let expected = message(&info);
        let peak_guard = allocations::peak(1 << 20);
        let mut encoded = core::pin::pin!(tonic::codec::EncodeBody::new_server(
            Exact::<FlightInfo, FlightDescriptor>(PhantomData),
            futures::stream::iter([Ok(info)]),
            None,
            Default::default(),
            Some(flight::MAX_RESULT_BYTES),
        ));
        let data = encoded.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(peak_guard.bytes(), expected.len());
        assert!(data == expected);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replies_past_the_budget_are_refused_before_they_take_memory() {
        let limit = 72 << 20;
        let calls = 8;
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(calls);
        let rows = |bytes| {
            let data = FlightData { data_body: vec![1; bytes].into(), ..Default::default() };
            AnswerFrame::FlightData(FlightFrame::from_flight_data(&data))
        };
        let schema = AnswerFrame::End(Terminal::Schema(vec![2; 1 << 20]));
        let answers = Arc::new((schema, [rows(3 << 20), rows(flight::MAX_RESULT_BYTES - 64)]));
        let nodes: Vec<_> = flight_servers
            .into_iter()
            .map(|socket| {
                let answers = Arc::clone(&answers);
                thread::spawn(move || {
                    let socket = Arc::new(socket);
                    let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
                    // Bound: ends when the serving side closes the socket.
                    loop {
                        match boundary::read_request(&socket, &mut Default::default()) {
                            Ok(Some(_)) => {}
                            Ok(None) => return,
                            // The cancel prefix of a call that was refused.
                            Err(_) => continue,
                        }
                        let (worker_node, worker_serving) = UnixStream::pair().unwrap();
                        let head = FlightExecReply { head: (1, H256::repeat_byte(1)) };
                        boundary::reply_flight_open(
                            &mut frames,
                            Ok((&head, worker_serving.as_fd())),
                        )
                        .unwrap();
                        // A call refused before its task is seen only once this copy is closed.
                        drop(worker_serving);
                        let worker = Arc::new(worker_node);
                        let mut replies = Frames::new(Arc::clone(&worker), |sock| sock);
                        let task = frame::read_request::<Task>(
                            &worker,
                            shukuzo_sql::boundary::MAX_REQUEST_BYTES,
                            &mut Default::default(),
                        );
                        let sent = match &task {
                            Ok(Some(Task::Execute { query: _ })) => &answers.1[..],
                            Ok(Some(_)) => core::slice::from_ref(&answers.0),
                            Ok(None) | Err(_) => &[],
                        };
                        for answer in sent {
                            // The call has ended when the worker's socket is closed.
                            if replies.reply::<AnswerFrame, Failure>(Ok(answer)).is_err()
                                || !matches!((&*worker).read(&mut [0]), Ok(1))
                            {
                                break;
                            }
                        }
                        let ending = FlightEnding { exit: FlightExit::Exited(0), refusal: None };
                        let _ = boundary::reply_flight_ending(&mut frames, &ending);
                    }
                })
            })
            .collect();

        let serving = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .on_thread_start(|| SERVING.set(true))
            .enable_all()
            .build()
            .unwrap();
        let server =
            remote_server(boundary, calls, flight::STACK_BYTES, None, serving.handle().clone());
        let budget = budget(limit);
        let service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let sql = "a".repeat(2 << 20);
        let info = message(sql_descriptor(&sql).get_ref());
        let fetch = message(&sql_ticket("SELECT 1"));
        // Each client reads what it is sent up to the last piece, and then stalls.
        let (done, held) = tokio::sync::watch::channel(false);
        let (ended_tx, mut ended) = tokio::sync::mpsc::channel(calls);
        let mut next = async || {
            let status = tokio::time::timeout(Duration::from_secs(20), ended.recv()).await;
            status.expect("every call is answered or refused").unwrap()
        };
        for call in 0..calls {
            let (method, message, least) = match call % 2 {
                0 => ("GetFlightInfo", info.clone(), 4 << 20),
                _ => ("DoGet", fetch.clone(), 10 << 20),
            };
            let (mut service, mut held) = (service.clone(), held.clone());
            let ended = ended_tx.clone();
            drop(serving.spawn(async move {
                let input = Body::new(Full::new(message).map_err(|never| match never {}));
                let connection = Arc::new(Connection::default());
                let response = service.call(request(input, method, &connection)).await.unwrap();
                let mut status = response.headers().get("grpc-status").cloned();
                let mut body = response.into_body();
                let mut bytes = 0;
                while bytes < least
                    && status.is_none()
                    && let Some(frame) = body.frame().await
                {
                    match frame.unwrap().into_data() {
                        Ok(data) => bytes += data.len(),
                        Err(frame) => {
                            status = frame.into_trailers().unwrap().get("grpc-status").cloned();
                        }
                    }
                }
                ended.send(status).await.unwrap();
                let _ = held.wait_for(|done| *done).await;
            }));
            // Calls that start together can all refuse each other, so the first one runs alone.
            if call == 0 {
                assert_eq!(next().await, None);
            }
        }
        let mut refused = 0;
        for _ in 1..calls {
            if let Some(status) = next().await {
                assert_eq!(status, "8");
                refused += 1;
            }
        }
        assert!((1..calls).contains(&refused), "{refused} of {calls} calls were refused");
        let most = usize::try_from(MOST.load(Ordering::SeqCst)).unwrap();
        assert!((limit / 4..=limit).contains(&most), "{most} bytes were live");
        done.send(true).unwrap();
        drop(service);
        for node in nodes {
            node.join().unwrap();
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while budget.remaining() < limit {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("ended calls release their memory");
        serving.shutdown_background();
    }

    /// A served socket and its client, with the pool's only place taken.
    async fn socket(
        ends: Duration,
    ) -> (crate::flight::Socket, tokio::net::TcpStream, Arc<Sockets>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let places = Arc::new(Sockets::new(1, sockets::FIRST_REQUEST));
        let mut listeners = crate::flight::accepting(vec![listener]);
        let (client, accepted) = tokio::join!(
            async { tokio::net::TcpStream::connect(address).await.unwrap() },
            crate::flight::accept(&mut listeners, &places)
        );
        let (io, place) = accepted.unwrap();
        (crate::flight::Socket::new(io, place, Instant::now() + ends), client, places)
    }

    #[tokio::test]
    async fn unread_output_and_age_end_the_connection() {
        let (mut socket, _client, _places) = socket(Duration::from_secs(100)).await;
        tokio::time::pause();
        let cx = &mut Context::from_waker(Waker::noop());
        let budget = budget(1 << 20);
        let data = Bytes::from(vec![1; crate::flight::WINDOW + 1]);
        let mut read = output(data.clone(), &socket.outputs, &budget);
        let mut unread = output(data, &socket.outputs, &budget);
        socket.connection.request();

        drop(read.frame().await.unwrap().unwrap());
        let piece = unread.frame().await.unwrap().unwrap();
        tokio::time::advance(sockets::KEEPALIVE_TIMEOUT).await;
        socket.poll_deadlines(cx).unwrap();
        // Both answers have ended, and the unread piece alone is still charged.
        assert_eq!(budget.limit() - budget.remaining(), crate::flight::WINDOW);
        for output in [&mut read, &mut unread] {
            let trailers = output.frame().await.unwrap().unwrap().into_trailers().unwrap();
            assert_eq!(trailers["grpc-status"], "4");
        }
        tokio::time::advance(crate::flight::PIECE_WAIT - sockets::KEEPALIVE_TIMEOUT).await;
        assert_eq!(socket.poll_deadlines(cx), Err(ErrorKind::TimedOut));
        drop(piece);
        assert_eq!(budget.remaining(), budget.limit());
        socket.poll_deadlines(cx).unwrap();

        tokio::time::advance(Duration::from_secs(100)).await;
        assert_eq!(socket.poll_deadlines(cx), Err(ErrorKind::TimedOut));
    }

    #[tokio::test]
    async fn an_answer_expiring_at_any_instant_ends_alone() {
        let (mut socket, _client, _places) = socket(Duration::from_secs(100)).await;
        let cx = &mut Context::from_waker(Waker::noop());
        socket.connection.request();
        let budget = budget(1 << 20);
        let data = Bytes::from(vec![1; 2 * crate::flight::WINDOW]);
        let mut sibling = output(data, &socket.outputs, &budget);
        assert!(sibling.frame().await.unwrap().unwrap().is_data());
        for wait in 0..5_000 {
            let until = Instant::now() + Duration::from_nanos(wait);
            let expiring = Blocked { key: u64::MAX, until, answer: answer(Bytes::new()) };
            socket.outputs.lock().blocked.push_front(expiring);
            // The clock passes `until` before, between or within these calls.
            while socket.outputs.lock().blocked.len() > 1 {
                socket.poll_deadlines(cx).unwrap();
            }
        }
        assert!(sibling.frame().await.unwrap().unwrap().is_data());
    }

    #[tokio::test]
    async fn listeners_share_places_held_until_a_clean_close_ends() {
        let (mut served, client, places) = socket(Duration::from_secs(100)).await;
        assert_eq!(places.available(), 0);
        assert!(futures::poll!(Box::pin(served.shutdown())).is_pending());
        assert_eq!(places.available(), 0);
        drop(client);
        served.shutdown().await.unwrap();
        drop(served);
        assert_eq!(places.available(), 1);

        let (server, _fast, _control) = idle_server();
        let mut listeners = Vec::new();
        let mut addresses = Vec::new();
        for _ in 0..2 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addresses.push(listener.local_addr().unwrap());
            listeners.push(listener);
        }
        let policy = policy(1, 1 << 20);
        let places = Arc::clone(&policy.sockets);
        let serving = tokio::spawn(crate::flight::serve(listeners, server, policy));
        let mut first = open(addresses[0]).await;
        let _ = read_http2_frame(&mut first).await.unwrap();
        let mut second = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
        assert!(!matches!(second.read(&mut [0]).await, Ok(1..)));
        let _ = read_http2_frame(&mut first).await.unwrap();
        drop(first);
        tokio::time::timeout(Duration::from_secs(3), async {
            while places.available() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a closed connection frees its place");
        let _ = read_http2_frame(&mut open(addresses[1]).await).await.unwrap();
        serving.abort();
        let _ = serving.await;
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
            assert!(matches!(read_task(&worker_node), Some(Task::Describe { query: _ })));
            drop(worker_serving);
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
            let _ = read_task(&worker_node);
            drop(worker_serving);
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
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Describe { query: _ })));
            drop(worker_serving);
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
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { query: _ })));
            drop(worker_serving);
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
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { query: _ })));
            drop(worker_serving);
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
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { query: _ })));
            drop(worker_serving);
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

    async fn open(address: core::net::SocketAddr) -> tokio::net::TcpStream {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await.unwrap();
        write_http2_frame(&mut socket, 4, 0, 0, &[]).await;
        socket
    }

    fn headers(method: &str) -> Vec<u8> {
        let path = format!("/arrow.flight.protocol.FlightService/{method}");
        let mut headers = vec![0x83, 0x86, 0x04, u8::try_from(path.len()).unwrap()];
        headers.extend_from_slice(path.as_bytes());
        headers.extend_from_slice(
            b"\x01\x09localhost\x0f\x10\x10application/grpc\x00\x02te\x08trailers",
        );
        headers
    }

    #[tokio::test]
    async fn connection_age_sends_goaway_and_drains_in_flight_stream() {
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
            let worker_node = Arc::new(worker_node);
            assert!(matches!(read_task(&worker_node), Some(Task::Execute { query: _ })));
            drop(worker_serving);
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
            let policy = Policy { age: Duration::from_millis(300), ..policy(1, 1 << 20) };
            crate::flight::serve(vec![listener], server, policy).await.unwrap();
        });

        let mut socket = open(address).await;
        write_http2_frame(&mut socket, 1, 4, 1, &headers("DoGet")).await;
        write_http2_frame(&mut socket, 0, 0x01, 1, &message(&sql_ticket("SELECT 1"))).await;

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
        let small_dropped = Arc::new(AtomicBool::new(false));
        let small = Bytes::from_owner(TrackedBytes {
            data: vec![0x5A_u8; 4096],
            dropped: Arc::clone(&small_dropped),
        });
        let small_start = small.as_ptr().addr();
        let small_end = small_start + 4096;
        let outputs = Arc::new(Outputs::default());
        let budget = budget(1 << 20);
        let mut small_output = output(small, &outputs, &budget);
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
        let mut large_output = output(large, &outputs, &budget);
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

        // Each piece is charged until it drops, however its answer fares.
        drop((small_output, large_output));
        assert_eq!(budget.limit() - budget.remaining(), 4096 + total);
        drop((chunk, first, second));
        assert_eq!(budget.remaining(), budget.limit());

        // A refused answer ends in its trailers, with the rest of its bytes unsent.
        let mut refused = output(Bytes::from(vec![0; total]), &outputs, &budget);
        assert!(refused.frame().await.unwrap().unwrap().is_data());
        assert!(!refused.is_end_stream());
        let held = Memory::try_new(&budget, budget.remaining()).unwrap();
        let trailers = refused.frame().await.unwrap().unwrap().into_trailers().unwrap();
        assert_eq!(trailers["grpc-status"], "8");
        drop(held);
        assert!(refused.is_end_stream());
        assert!(refused.frame().await.is_none());
    }

    #[tokio::test]
    async fn input_and_output_await_background_grower_before_yielding() {
        let budget = Arc::new(
            Budget::with_account(
                1 << 20,
                |_bytes| Err(flight::MemoryError::Exhausted),
                |_bytes| {},
            )
            .unwrap()
            .with_grower(),
        );
        let mut cx = Context::from_waker(Waker::noop());

        // Input yields Pending while the grower runs, then delivers the frame once granted.
        let payload = message(&sql_ticket("SELECT 1"));
        let memory = Arc::new(Memory::try_new(&budget, 0).unwrap());
        let mut input = crate::flight::Input {
            body: Body::new(Full::new(payload.clone()).map_err(|never| match never {})),
            messages: crate::flight::Messages::default(),
            memory: Arc::clone(&memory),
            pending: None,
            deadline: Box::pin(tokio::time::sleep(sockets::FIRST_REQUEST)),
            first_request: sockets::FIRST_REQUEST,
        };
        assert!(Pin::new(&mut input).poll_frame(&mut cx).is_pending());
        assert!(
            budget.step_grower(|_target| true).is_some(),
            "input must trigger background grower"
        );
        let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut input).poll_frame(&mut cx) else {
            panic!("granted grower must release pending input frame");
        };
        assert_eq!(frame.into_data().unwrap(), payload);
        drop((input, memory));

        // Output piece charging yields Pending while the grower runs, then delivers the piece.
        let outputs = Arc::new(Outputs::default());
        let mut answer_output = output(Bytes::from(vec![0x7E_u8; 4096]), &outputs, &budget);
        assert!(Pin::new(&mut answer_output).poll_frame(&mut cx).is_pending());
        assert!(
            budget.step_grower(|_target| true).is_some(),
            "output must trigger background grower"
        );
        let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut answer_output).poll_frame(&mut cx) else {
            panic!("granted grower must release pending output piece");
        };
        assert_eq!(frame.into_data().unwrap().len(), 4096);
    }
}
