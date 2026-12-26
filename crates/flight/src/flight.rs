//! Flight SQL connections, request deadlines, HTTP/2 streams, and serving-child boundary transport.

use core::future;
use core::marker::PhantomData;
use core::pin::{Pin, pin};
use core::time::Duration;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::{self, Arc};

use arrow_flight::flight_service_server::{FlightService as _, FlightServiceServer};
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo, Ticket};
use bytes::Bytes;
use futures::{Stream, StreamExt as _, TryFutureExt as _, TryStreamExt as _, stream};
use h2::server::SendResponse;
use h2::{Ping, PingPong, Reason, SendStream};
use http_body::{Body as _, Frame};
use http_body_util::{BodyExt as _, StreamBody};
use shukuzo_node::boundary::wire::{
    FlightEnding, FlightExecRequest, FlightExit, WireBlockchainError, WireError, WireRefusal,
};
use shukuzo_node::boundary::{BoundaryClient, BoundaryError, FlightCancel, FlightLease};
use shukuzo_node::listener::{self, SendCap};
use shukuzo_node::service::{self, AdmittedFlight, FlightAdmitter};
use shukuzo_node::sockets::{self, Sockets};
use shukuzo_sql::boundary::{
    AnswerFrame, Failure, Publication, Publications, QueryPayload, ReadGate, Task, Terminal,
};
use shukuzo_sql::flight::{
    self, Answers, BlockTarget, Budget, Call, DataStream, DeclarationKey, H256, HistogramTimer,
    Memory, Metrics, Refusal, Server, SingleFuture, StatementBackend,
};
use shukuzo_store::Store;
use shukuzo_workers::pool::{self, Pool};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::Instant;
use tonic::body::Body;
use tonic::codec::{self, BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::{BoxFuture, Service as _};
use tonic::server::{Grpc, ServerStreamingService, UnaryService};
use tonic::{Code, Status};

/// Concurrent HTTP/2 streams per Flight connection.
const STREAMS: usize = 128;
/// Bytes a request may send ahead of the reader, and bytes of an answer HTTP/2 may hold.
const WINDOW: usize = 256 << 10;
/// Bytes of an answer's piece. The next one is copied while HTTP/2 writes the last.
const PIECE: usize = WINDOW / 2;
// h2 0.4.20 codec/framed_read.rs:193 limits each decoded header list.
const HEADER_LIST: usize = 8 << 10;
/// What one open call holds beside its messages: its stream, its task and its futures.
const CALL_BYTES: usize = 16 << 10;
/// What a call counts as holding when it asks for its request's memory. Many may wait for a slot,
/// and together they leave the reserve of small requests free.
const WAITING: usize = shukuzo_workers::budget::SMALL_RESERVE_BYTES;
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
    drop((call.returned, call.status, call.request));
    // reason: `released` closes when the last `Request` drops and never carries a value.
    call.released.await.unwrap_or(());
}

async fn finish_flight_call(
    request: Arc<pool::Request>,
    mut status: oneshot::Receiver<pool::Ending>,
    released: oneshot::Receiver<()>,
    serve_done: tokio::task::JoinHandle<Result<(), Failure>>,
    cancel_rx: oneshot::Receiver<()>,
) -> Result<FlightEnding, WireError> {
    let abort_guard = AbortOnDrop(serve_done.abort_handle());
    tokio::select! {
        biased;
        _ = cancel_rx => {
            drop(status);
            abort_guard.0.abort();
            // reason: wait for the cancelled bridge task to drop its request clone.
            drop(serve_done.await);
            drop(request);
            // reason: `released` closes when the last `Request` drops after reap.
            released.await.unwrap_or(());
            Err(WireError::FlightCancelled)
        }
        outcome = &mut status => {
            let result = match outcome {
                Ok(ending) => Ok(service::map_worker_ending(&ending)),
                Err(_) => Ok(FlightEnding { exit: FlightExit::Stopped, refusal: None }),
            };
            // reason: wait for any final `AnswerFrame` to flush before closing the
            // bridge socket and sending Reply 2.
            drop(serve_done.await);
            drop(request);
            // reason: `released` closes when the last `Request` drops after reap.
            released.await.unwrap_or(());
            result
        }
    }
}

/// The publication a statement at `requested` starts from. Only one that is not kept is read, on
/// `blocking`.
async fn published(
    publications: Arc<Publications>,
    requested: Option<&BlockTarget>,
    blocking: &tokio::runtime::Handle,
) -> Result<Publication, WireError> {
    if let Some(publication) = publications.kept(requested) {
        return Ok(publication);
    }
    let requested = requested.copied();
    match blocking.spawn_blocking(move || publications.capture(requested.as_ref())).await {
        Ok(Ok(Some(publication))) => Ok(publication),
        Ok(Ok(None)) => Err(WireError::EmptyPublication),
        Ok(Err(error)) => Err(failure_to_wire_error(error)),
        Err(error) => Err(WireError::Internal(format!("capture publication: {error}"))),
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
    let publications = Arc::new(Publications::new(store, reads));
    Arc::new(move |requested, mut cancel_rx| {
        let publications = Arc::clone(&publications);
        let pool = pool.clone();
        let blocking = blocking.clone();
        Box::pin(async move {
            let (server_stream, client_stream) =
                shukuzo_platform::socket::pair().map_err(|error| {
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
            // reason: only a free worker's statement takes its head, which waiting would age.
            let publication = tokio::select! {
                biased;
                _ = &mut cancel_rx => Err(WireError::FlightCancelled),
                publication = published(publications, requested.as_ref(), &blocking) => publication,
            };
            let publication = match publication {
                Ok(publication) => publication,
                Err(error) => {
                    drop((call.returned, call.status, call.request));
                    // reason: `released` closes when the last `Request` drops and never carries a
                    // value.
                    call.released.await.unwrap_or(());
                    return Err(error);
                }
            };
            let head = publication.head();
            let worker_socket = Arc::clone(&call.request);
            let returned = call.returned;
            let served = shukuzo_sql::boundary::serve_flight_call(
                worker_socket,
                server_stream,
                publication,
                blocking,
            );
            // reason: the pool may have let the worker go already.
            let served = served.map_ok(|()| returned.send(()).unwrap_or(()));
            let serve_done = tokio::spawn(served);
            let ending = Box::pin(finish_flight_call(
                call.request,
                call.status,
                call.released,
                serve_done,
                cancel_rx,
            ));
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

    /// Waits for a slot. The statements of one connection come one at a time, so that a connection
    /// with many of them holds no other back.
    async fn acquire_slot(&self, call: &Call) -> Result<OwnedSemaphorePermit, Status> {
        let Some(permits) = &self.permits else {
            return Err(Status::unavailable("Flight SQL is disabled"));
        };
        let _turn_guard = call.turn.lock().await;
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
        call: Arc<Call>,
        metrics: Option<Arc<Metrics>>,
    ) -> SingleFuture {
        let backend = self.clone();
        let at = at.copied();
        Box::pin(async move {
            let permit = backend.acquire_slot(&call).await?;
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
                    &call.reply,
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
        call: Arc<Call>,
        metrics: Option<Arc<Metrics>>,
        timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    ) -> DataStream {
        let backend = self.clone();
        let at = at.copied();
        let stream = stream::once(async move {
            let permit = backend.acquire_slot(&call).await?;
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
                    &call.reply,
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

/// Reads one request, whose messages are charged before tonic sees them.
struct Input {
    body: h2::RecvStream,
    messages: Messages,
    call: Arc<Call>,
    first_request: Duration,
    deadline: Instant,
}

struct Answer {
    body: Body,
    /// What is left of the body's last data.
    remaining: Bytes,
    /// Whether the trailers are the answer's last message.
    web: bool,
    budget: Arc<Budget>,
    #[expect(dead_code, reason = "the call's memory is released when the answer ends")]
    call: Arc<Call>,
}

enum Part {
    /// Data copied out of the answer, and what it is charged.
    Data { data: Vec<u8>, memory: Memory },
    /// The end of the answer, without trailers if they were its last message.
    Trailers(http::HeaderMap),
}

/// One copied piece of an answer, held until HTTP/2 has written or dropped it.
#[clippy::has_significant_drop]
struct Piece {
    data: Vec<u8>,
    #[expect(dead_code, reason = "the piece's bytes are released when it drops")]
    memory: Memory,
    #[expect(dead_code, reason = "the piece's room is released when it drops")]
    room: OwnedSemaphorePermit,
}

// plainstyle-allow(banned-trait-impl): `Bytes::from_owner` takes the piece as its owner and requires `AsRef<[u8]>`.
impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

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
    async fn receive(&mut self) -> Result<Option<Bytes>, Status> {
        let Some(data) = self.body.data().await else { return Ok(None) };
        let data = data.map_err(|error| Status::from_error(Box::new(error)))?;
        let (next, needed) = self.messages.measure(&data)?;
        if let Some(budget) = self.call.request.budget().filter(|_| needed > 0) {
            self.call.request.absorb(Memory::charge_async(&budget, WAITING, needed).await?);
        }
        self.messages = next;
        // reason: the credit is refused only once the connection has ended.
        self.body.flow_control().release_capacity(data.len()).unwrap_or(());
        Ok(Some(data))
    }

    async fn next(&mut self) -> Result<Option<Bytes>, Status> {
        match tokio::time::timeout_at(self.deadline, self.receive()).await {
            Ok(received) => received,
            Err(_) => Err(Status::deadline_exceeded(format!(
                "Flight request was not complete after {} seconds.",
                self.first_request.as_secs_f64()
            ))),
        }
    }

    fn into_body(self) -> Body {
        Body::new(StreamBody::new(stream::try_unfold(self, async |mut input| {
            Ok::<_, Status>(input.next().await?.map(|data| (Frame::data(data), input)))
        })))
    }
}

impl Answer {
    async fn next(&mut self) -> Result<Part, Status> {
        // Bound: each pass takes one frame of the body, which ends.
        while self.remaining.is_empty() {
            let Some(frame) = self.body.frame().await.transpose()? else {
                return Ok(Part::Trailers(http::HeaderMap::new()));
            };
            match frame.into_data() {
                Ok(data) => self.remaining = data,
                Err(frame) => {
                    let trailers = frame.into_trailers().expect("a frame holds data or trailers");
                    if !self.web {
                        return Ok(Part::Trailers(trailers));
                    }
                    self.remaining = web_trailers(&trailers);
                    // tonic's body gives out the bytes of a message it refused after its trailers.
                    self.body = Body::empty();
                }
            }
        }
        let bytes = self.remaining.len().min(PIECE);
        let memory = Memory::new_async(&self.budget, bytes).await?;
        // Copy every piece: tonic reuses a growing BytesMut across frames, so any uncopied slice
        // can pin the largest encoded batch in h2's send queue after the statement ends.
        let data = Vec::from(self.remaining.split_to(bytes).as_ref());
        Ok(Part::Data { data, memory })
    }

    /// Sends the answer, and ends once HTTP/2 has let go of its pieces.
    async fn reply(self, head: http::Response<()>, mut respond: SendResponse<Bytes>) {
        let ended = self.body.is_end_stream();
        let Ok(mut stream) = respond.send_response(head, ended) else { return };
        if ended {
            return;
        }
        let room = Arc::new(Semaphore::new(WINDOW));
        if self.send(&mut stream, &room).await.is_none() {
            return;
        }
        // A client can take back credit that the last pieces already have, and they would wait
        // with its connection.
        let all = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
        if tokio::time::timeout(sockets::KEEPALIVE, room.acquire_many(all)).await.is_err() {
            stream.send_reset(Reason::CANCEL);
        }
    }

    /// Sends the whole body, or as much as its client takes in time and then why it ended.
    /// `None` once the stream is reset.
    async fn send(mut self, stream: &mut SendStream<Bytes>, room: &Arc<Semaphore>) -> Option<()> {
        // Bound: each pass sends one piece of the answer, which ends.
        let ended = loop {
            let next = tokio::select! {
                next = self.next() => next,
                _ = future::poll_fn(|cx| stream.poll_reset(cx)) => return None,
            };
            match next {
                Ok(Part::Data { data, memory }) => {
                    let sent = send_piece(stream, data, memory, Arc::clone(room));
                    match tokio::time::timeout(sockets::KEEPALIVE_TIMEOUT, sent).await {
                        Ok(sent) => sent?,
                        Err(_) => {
                            break Err(Status::deadline_exceeded(format!(
                                "The client took no more than {WINDOW} bytes of this result in {} seconds, so the node ended it.",
                                sockets::KEEPALIVE_TIMEOUT.as_secs()
                            )));
                        }
                    }
                }
                Ok(Part::Trailers(trailers)) => break Ok(trailers),
                Err(status) => break Err(status),
            }
        };
        let trailers = match ended {
            Ok(trailers) => trailers,
            // reason: the trailers of a gRPC-Web answer are data, which the client may never take
            // and which may fall inside a message, so an error resets the stream.
            Err(_) if self.web => {
                stream.send_reset(Reason::INTERNAL_ERROR);
                return None;
            }
            Err(status) => {
                let mut trailers = http::HeaderMap::new();
                status.add_header(&mut trailers).ok()?;
                trailers
            }
        };
        if trailers.is_empty() {
            stream.send_data(Bytes::new(), true).ok()
        } else {
            stream.send_trailers(trailers).ok()
        }
    }
}

/// Hands one piece to HTTP/2 as the client gives credit for it. `None` once the stream is reset.
async fn send_piece(
    stream: &mut SendStream<Bytes>,
    data: Vec<u8>,
    memory: Memory,
    room: Arc<Semaphore>,
) -> Option<()> {
    let bytes = u32::try_from(data.len()).expect("a piece fits in u32");
    let room = room.acquire_many_owned(bytes).await.expect("the room is never closed");
    let mut rest = Bytes::from_owner(Piece { data, memory, room });
    // Bound: each pass sends a part of the piece or waits for credit.
    while !rest.is_empty() {
        stream.reserve_capacity(rest.len());
        // `poll_capacity` does not report what is left of credit it has reported before.
        let credit = stream.capacity().min(rest.len());
        if credit == 0 {
            let _ = future::poll_fn(|cx| stream.poll_capacity(cx)).await?.ok()?;
        } else {
            stream.send_data(rest.split_to(credit), false).ok()?;
        }
    }
    Some(())
}

/// Ends once the client leaves a ping unanswered.
async fn silent(mut pings: PingPong) {
    // Bound: ends with the connection, whose pings fail.
    loop {
        tokio::time::sleep(sockets::KEEPALIVE).await;
        let pong = tokio::time::timeout(sockets::KEEPALIVE_TIMEOUT, pings.ping(Ping::opaque()));
        if !matches!(pong.await, Ok(Ok(_))) {
            return;
        }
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

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::new(0, 0)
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
        request: http::Request<Body>,
    ) -> BoxFuture<http::Response<Body>, core::convert::Infallible> {
        let large = Large(self.server.clone());
        match request.uri().path() {
            FLIGHT_INFO => Box::pin(async move { Ok(exact().unary(large, request).await) }),
            DO_GET => Box::pin(async move { Ok(exact().server_streaming(large, request).await) }),
            _ => self.service.call(request),
        }
    }

    /// Answers one request. The end of the connection resets the stream, which ends the call.
    async fn call(
        mut self,
        request: http::Request<h2::RecvStream>,
        mut respond: SendResponse<Bytes>,
        turn: Arc<tokio::sync::Mutex<()>>,
    ) {
        let web = request.headers().get(http::header::CONTENT_TYPE).is_some_and(|content| {
            [GRPC_WEB.as_bytes(), b"application/grpc-web"].contains(&content.as_bytes())
        });
        let budget = Arc::clone(&self.budget);
        let [received, reply] =
            [(); 2].map(|()| Memory::try_new(&budget, 0).expect("a budget always holds no bytes"));
        let call = Arc::new(Call { request: received, reply, turn });
        let mut request = request.map(|body| {
            Input {
                body,
                messages: Messages::default(),
                call: Arc::clone(&call),
                first_request: self.first_request,
                deadline: Instant::now() + self.first_request,
            }
            .into_body()
        });
        let _ = request.extensions_mut().insert(Arc::clone(&call));
        let answer = self.answer(request);
        let admitted = async {
            match Memory::charge_async(&budget, WAITING, CALL_BYTES).await {
                Ok(charge) => {
                    call.request.absorb(charge);
                    let Ok(response) = answer.await;
                    response
                }
                Err(status) => status.into_http(),
            }
        };
        let mut response = tokio::select! {
            response = admitted => response,
            _ = future::poll_fn(|cx| respond.poll_reset(cx)) => return,
        };
        if web {
            let content = http::HeaderValue::from_static(GRPC_WEB);
            let _ = response.headers_mut().insert(http::header::CONTENT_TYPE, content);
        }
        let (head, body) = response.into_parts();
        Answer { body, remaining: Bytes::new(), web, budget, call }
            .reply(http::Response::from_parts(head, ()), respond)
            .await;
    }

    /// Serves one connection. `io` closes before `place` is free.
    async fn connection(self, mut place: sockets::Socket, mut io: TcpStream) {
        let streams = u32::try_from(STREAMS).expect("the HTTP/2 stream limit fits in u32");
        let window = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
        let headers = u32::try_from(HEADER_LIST).expect("the header list limit fits in u32");
        let mut builder = h2::server::Builder::new();
        let handshake = builder
            .max_concurrent_streams(streams)
            .initial_connection_window_size(window)
            .initial_window_size(window)
            .max_header_list_size(headers)
            .handshake(&mut io);
        let mut connection = tokio::select! {
            opened = handshake => match opened {
                Ok(connection) => connection,
                Err(_) => return,
            },
            () = place.expired() => return,
        };
        let turn = Arc::default();
        let pings = connection.ping_pong().expect("the pings are taken once");
        let mut silent = pin!(silent(pings));
        // Bound: each pass starts one call of the connection.
        loop {
            tokio::select! {
                accepted = connection.accept() => {
                    let Some(Ok((request, respond))) = accepted else { break };
                    place.requested();
                    drop(tokio::spawn(self.clone().call(request, respond, Arc::clone(&turn))));
                }
                () = place.expired() => return,
                () = &mut silent => return,
            }
        }
        drop(connection);
        listener::clean_close(&mut io, sockets::KEEPALIVE_TIMEOUT).await;
    }
}

/// Serves Flight SQL on `listeners` with connections and memory of its own, as
/// [`serve_shared`] does with the process's.
pub async fn serve_serving(listeners: Vec<TcpListener>, server: Server, first_request: Duration) {
    let connections = usize::try_from(shukuzo_workers::budget::MOST_CONNECTIONS)
        .expect("the connection limit fits usize");
    let sockets = Arc::new(Sockets::new(connections, first_request));
    let budget = Arc::new(Budget::try_new(MEMORY).expect("the default memory is positive"));
    serve_shared(listeners, server, first_request, sockets, budget).await;
}

/// Serves Flight SQL on `listeners` inside the serving process.
///
/// Each connection takes a place in `sockets` until it is closed, and starts a request within that
/// pool's timeout. Each stream has `first_request` to finish sending its request body. Request and
/// reply bytes are charged to `budget`, and a call it refuses ends with `RESOURCE_EXHAUSTED`.
/// Dropping `DoGet` drops its query, as does waiting for stream credit for
/// [`sockets::KEEPALIVE_TIMEOUT`].
pub async fn serve_shared(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    sockets: Arc<Sockets>,
    budget: Arc<Budget>,
) {
    let requests = Requests::new(server, first_request, budget);
    let mut listeners = accepting(listeners);
    // Bound: each pass serves one accepted connection.
    while let Some((io, place)) = accept(&mut listeners, &sockets).await {
        drop(tokio::spawn(requests.clone().connection(place, io)));
    }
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

#[cfg(test)]
mod tests {
    use core::cell::Cell;
    use core::marker::PhantomData;
    use core::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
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
    use h2::Reason;
    use h2::client::{ResponseFuture, SendRequest};
    use h2::server::SendResponse;
    use http::HeaderMap;
    use http_body::Frame;
    use http_body_util::{BodyExt as _, Full, StreamBody};
    use prost::Message as _;
    use rustix::event::{PollFd, PollFlags};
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
        self, BlockTarget, Budget, Call, H256, Memory, Metrics, Server, StatementBackend as _,
    };
    use shukuzo_store::frame::{self, Frames};
    use shukuzo_test_utils::allocations::{self, Counting, Hooked, Hooks};
    use substrate_prometheus_endpoint::Registry;
    use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
    use tonic::body::Body;
    use tonic::codegen::Service as _;
    use tonic::{Code, Request};

    use crate::flight::{Answer, Exact, Part, Requests, remote_server};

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

    fn answer(data: Bytes, web: bool, budget: &Arc<Budget>) -> Answer {
        let body = Body::new(Full::new(data).map_err(|never| match never {}));
        let (remaining, call) = (Bytes::new(), Arc::default());
        Answer { body, remaining, web, budget: Arc::clone(budget), call }
    }

    /// The next piece of `answer`, and its charge.
    async fn piece(answer: &mut Answer) -> (Vec<u8>, Memory) {
        let Ok(Part::Data { data, memory }) = answer.next().await else {
            panic!("the answer ended before its data");
        };
        (data, memory)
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

    /// Answers each call of one HTTP/2 connection with `reply`.
    fn answering<
        Reply: Future<Output = ()> + Send + 'static,
        Replying: Fn(http::Request<h2::RecvStream>, SendResponse<Bytes>) -> Reply + Send + 'static,
    >(
        io: tokio::io::DuplexStream,
        reply: Replying,
    ) {
        drop(tokio::spawn(async move {
            let mut connection = h2::server::handshake(io).await.unwrap();
            while let Some(Ok((request, respond))) = connection.accept().await {
                drop(tokio::spawn(reply(request, respond)));
            }
        }));
    }

    /// A client whose calls `service` answers.
    async fn client(service: &Requests) -> SendRequest<Bytes> {
        let (near, far) = tokio::io::duplex(64 << 10);
        let (service, turn) = (service.clone(), Arc::default());
        answering(far, move |request, respond| {
            service.clone().call(request, respond, Arc::clone(&turn))
        });
        connect(near).await
    }

    async fn connect<Io: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        io: Io,
    ) -> SendRequest<Bytes> {
        let (client, connection) = h2::client::handshake(io).await.unwrap();
        drop(tokio::spawn(connection));
        client
    }

    fn request(method: &str) -> http::Request<()> {
        http::Request::builder()
            .method("POST")
            .uri(format!("http://localhost/arrow.flight.protocol.FlightService/{method}"))
            .header("content-type", "application/grpc")
            .body(())
            .unwrap()
    }

    /// Sends a call with `data`, which ends its request if `whole`. Dropping the stream resets a
    /// request that has not ended.
    async fn send(
        client: &SendRequest<Bytes>,
        method: &str,
        data: Bytes,
        whole: bool,
    ) -> (ResponseFuture, h2::SendStream<Bytes>) {
        let mut ready = client.clone().ready().await.unwrap();
        let (answer, mut stream) = ready.send_request(request(method), false).unwrap();
        stream.send_data(data, whole).unwrap();
        (answer, stream)
    }

    /// The data and the trailers of an answer.
    async fn read(mut body: h2::RecvStream) -> (Vec<u8>, Option<HeaderMap>) {
        let mut received = Vec::new();
        while let Some(data) = body.data().await {
            let data = data.unwrap();
            body.flow_control().release_capacity(data.len()).unwrap();
            received.extend_from_slice(&data);
        }
        (received, body.trailers().await.unwrap())
    }

    fn listening(
        listeners: Vec<tokio::net::TcpListener>,
        server: Server,
        connections: usize,
        budget: &Arc<Budget>,
    ) -> (Arc<Sockets>, tokio::task::JoinHandle<()>) {
        let places = Arc::new(Sockets::new(connections, sockets::FIRST_REQUEST));
        let serving = crate::flight::serve_shared(
            listeners,
            server,
            sockets::FIRST_REQUEST,
            Arc::clone(&places),
            Arc::clone(budget),
        );
        (places, tokio::spawn(serving))
    }

    async fn until<Reached: Fn() -> bool>(what: &str, reached: Reached) {
        let waited = tokio::time::timeout(Duration::from_secs(8), async {
            while !reached() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        waited.await.expect(what);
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
        let (served, _fb, _cb) = idle_server();
        let mut plain = arrow_flight::flight_service_server::FlightServiceServer::new(plain_server);
        let service = Requests::new(served, sockets::FIRST_REQUEST, budget(1 << 20));
        let client = client(&service).await;
        let methods =
            &["GetFlightInfo", "DoGet", "GetSchema", "DoPut", "Handshake", "DoExchange"][..];
        for (methods, data, trailers) in [
            (methods, Bytes::new(), false),
            (methods, Bytes::new(), true),
            (&["Handshake", "DoExchange", "Unknown"][..], Bytes::from_static(&[0; 5]), false),
        ] {
            for &method in methods {
                let last = trailers.then(|| Frame::trailers(HeaderMap::new()));
                let frames: Vec<_> = [Frame::data(data.clone())].into_iter().chain(last).collect();
                let frames = frames.into_iter().map(Ok::<_, tonic::Status>);
                let input = Body::new(StreamBody::new(futures::stream::iter(frames)));
                let expected = plain.call(request(method).map(|()| input)).await.unwrap();
                let (answer, mut stream) = send(&client, method, data.clone(), !trailers).await;
                if trailers {
                    stream.send_trailers(HeaderMap::new()).unwrap();
                }
                let answer = answer.await.unwrap();
                assert_eq!(answer.status(), expected.status());
                assert_eq!(answer.headers(), expected.headers());
                let expected = expected.into_body().collect().await.unwrap();
                let (received, trailers) = read(answer.into_body()).await;
                assert_eq!(trailers.as_ref(), expected.trailers());
                assert_eq!(received, expected.to_bytes());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn partial_bodies_time_out_without_refusing_other_clients() {
        let (server, _fast, _control) = idle_server();
        let budget = budget(9 << 20);
        let service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let stalled = client(&service).await;
        let partial = async |method| {
            let data = [&prefix(4 << 20)[..], &[0; 8192]].concat();
            send(&stalled, method, data.into(), false).await
        };
        let parked = [partial("GetSchema").await, partial("DoPut").await];
        let free = (1 << 20) - 2 * crate::flight::CALL_BYTES;
        until("both bodies are charged", || budget.remaining() == free).await;
        let (refused, _stream) = partial("GetSchema").await;
        assert_eq!(refused.await.unwrap().headers()["grpc-status"], "8");
        assert_eq!(budget.remaining(), free);

        // Another client's small request still fits beside the parked bodies.
        let other = client(&service).await;
        let (answer, _stream) = send(&other, "ListActions", message(&Empty {}), true).await;
        let (_, trailers) = read(answer.await.unwrap().into_body()).await;
        assert_eq!(trailers.unwrap()["grpc-status"], "0");

        for (answer, _stream) in parked {
            assert_eq!(answer.await.unwrap().headers()["grpc-status"], "4");
        }
        assert_eq!(budget.remaining(), budget.limit());
    }

    #[tokio::test]
    async fn prefixes_cut_anywhere_are_charged_before_tonic_reads_them() {
        let (server, _fast, _control) = idle_server();
        let budget = budget(16 << 20);
        let service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let client = client(&service).await;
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
        let sent = Bytes::from_static(&[0, 255, 255, 255, 255]);
        let (oversized, _stream) = send(&client, "DoPut", sent, false).await;
        assert_eq!(oversized.await.unwrap().headers()["grpc-status"], "11");
        assert_eq!(peak_guard.bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_nobody_takes_ends_alone() {
        // Within the credit a client gives at first.
        let bytes = 60 << 10;
        let budget = budget(1 << 20);
        let shared = Arc::clone(&budget);
        let (near, far) = tokio::io::duplex(1 << 10);
        answering(far, move |request, respond| {
            let web = request.uri().path().ends_with("Web");
            answer(vec![1; bytes].into(), web, &shared).reply(http::Response::new(()), respond)
        });
        let (mut client, mut connection) = h2::client::handshake(near).await.unwrap();

        // The client takes back the credit of a piece that HTTP/2 already holds.
        let (held, _) = client.send_request(request("DoGet"), true).unwrap();
        let held = tokio::select! {
            answer = held => answer.unwrap(),
            ended = &mut connection => panic!("the connection ended: {ended:?}"),
        };
        connection.set_initial_window_size(0).unwrap();
        drop(tokio::spawn(connection));
        tokio::time::sleep(sockets::KEEPALIVE_TIMEOUT).await;
        assert_eq!(budget.limit() - budget.remaining(), bytes);
        tokio::time::sleep(sockets::KEEPALIVE).await;
        assert_eq!(budget.remaining(), budget.limit());
        let mut body = held.into_body();
        let reset = loop {
            if let Err(error) = body.data().await.expect("the answer is reset") {
                break error;
            }
        };
        assert_eq!(reset.reason(), Some(Reason::CANCEL));

        // Its connection still answers, though it gives the next calls no credit at all.
        let (answer, _) = client.send_request(request("DoGet"), true).unwrap();
        let (received, trailers) = read(answer.await.unwrap().into_body()).await;
        assert_eq!(received, [0_u8; 0]);
        assert_eq!(trailers.unwrap()["grpc-status"], "4");
        assert_eq!(budget.remaining(), budget.limit());
        let (answer, _) = client.send_request(request("Web"), true).unwrap();
        let reset = answer.await.unwrap().into_body().data().await.unwrap().unwrap_err();
        assert_eq!(reset.reason(), Some(Reason::INTERNAL_ERROR));
        assert_eq!(budget.remaining(), budget.limit());
    }

    #[tokio::test]
    async fn partial_prefixes_reserve_no_more_than_the_budget() {
        let limit = 42 << 20;
        let call = crate::flight::CALL_BYTES + flight::MAX_MESSAGE_BYTES;
        for (connections, streams) in [(16, 64), (2, 128)] {
            let (server, _fast, _control) = idle_server();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let budget = budget(limit);
            // The server runs on this test's thread, whose large allocations are tonic's messages.
            let peak_guard = allocations::peak(1 << 20);
            let (_places, serving) = listening(vec![listener], server, connections, &budget);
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
            let calls = connections * usize::try_from(streams).unwrap();
            let reads = futures::future::join_all(clients.iter_mut().map(async |socket| {
                loop {
                    let (kind, flags, _) = read_http2_frame(socket).await.unwrap();
                    if kind == 1 && flags & 1 != 0 {
                        let _ = refused.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
            let all = async {
                // Bound: ends when every call is refused or holds its message, or in 8 seconds.
                while limit - budget.remaining() != (calls - refused.load(Ordering::Relaxed)) * call
                {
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
            assert!(peak_guard.bytes() > limit / 2);
            assert!(peak_guard.bytes() <= limit, "{} bytes were live", peak_guard.bytes());
            drop(clients);
            let whole = || budget.remaining() == budget.limit();
            until("closed connections release their requests", whole).await;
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
        let service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let client = client(&service).await;
        let message = message(sql_descriptor("SELECT 1").get_ref());
        let call = crate::flight::CALL_BYTES + 2 * message.len() - 5;
        let held = |calls| budget.limit() - budget.remaining() == calls * call;
        let mut calls = Vec::new();
        for method in ["GetFlightInfo", "GetSchema"] {
            calls.push(send(&client, method, message.clone(), true).await);
            until("a waiting statement is charged", || held(calls.len())).await;
        }
        // The node never answers the statement that has the slot, whose thread keeps its text.
        drop(calls);
        until("a cancelled call releases its request", || held(1)).await;
        drop(flight_servers);
        until("the end of its thread releases the statement", || held(0)).await;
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
            let call = Arc::<Call>::default;
            let task = Task::Describe { query: query() };
            let single = backend.run_single_with_head(None, task, call(), None).await;
            let mut stream = backend.execute(None, query(), call(), None, (None, None));
            for status in [single.unwrap_err(), stream.next().await.unwrap().unwrap_err()] {
                assert_eq!((status.code(), status.message()), (code, message));
            }
        }
        serving.join().unwrap();
    }

    #[tokio::test]
    async fn a_connection_with_many_statements_holds_no_other_back() {
        let (boundary, _fast, _control, _flight) = boundary_with_flight_slots(1);
        let blocking = tokio::runtime::Handle::current();
        let backend =
            crate::flight::BoundaryBackend::new(boundary, 1, flight::STACK_BYTES, blocking);
        let [busy, other] = [(); 2].map(|()| Call::default());
        let running = backend.acquire_slot(&busy).await.unwrap();
        let mut many: Vec<_> =
            (0..crate::flight::STREAMS).map(|_| Box::pin(backend.acquire_slot(&busy))).collect();
        let mut one = Box::pin(backend.acquire_slot(&other));
        for wait in many.iter_mut().chain([&mut one]) {
            assert!(futures::poll!(wait).is_pending());
        }
        drop(running);
        drop(many.remove(0).await.unwrap());
        for wait in &mut many {
            assert!(futures::poll!(wait).is_pending());
        }
        assert!(futures::poll!(one).is_ready());
        for wait in many {
            drop(wait.await.unwrap());
        }
    }

    #[tokio::test]
    async fn waiting_statements_are_bounded_by_the_memory_they_hold() {
        let (boundary, _fast, _control, flight_servers) = boundary_with_flight_slots(1);
        let blocking = tokio::runtime::Handle::current();
        let server = remote_server(boundary, 1, flight::STACK_BYTES, None, blocking);
        let connections = 8;
        let methods = [
            ("DoGet", message(&sql_ticket("SELECT 1"))),
            ("GetFlightInfo", message(sql_descriptor("SELECT 1").get_ref())),
        ];
        let calls =
            methods.each_ref().map(|(_, sent)| crate::flight::CALL_BYTES + 2 * sent.len() - 5);
        let limit = connections / 2 * crate::flight::STREAMS * calls.iter().sum::<usize>();
        let reserve = shukuzo_workers::budget::SMALL_RESERVE_BYTES;
        let budget = shukuzo_node::rpc::server::root_budget(limit + reserve).unwrap();
        let service = Requests::new(server.clone(), sockets::FIRST_REQUEST, Arc::clone(&budget));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // The server runs on this test's thread.
        let held = allocations::peak(1);
        let (_places, serving) = listening(vec![listener], server, connections, &budget);
        let mut clients = Vec::new();
        for (method, message) in methods.iter().cycle().take(connections) {
            let mut socket = open(address).await;
            for stream in 0..u32::try_from(crate::flight::STREAMS).unwrap() {
                let stream = 2 * stream + 1;
                write_http2_frame(&mut socket, 1, 4, stream, &headers(method)).await;
                write_http2_frame(&mut socket, 0, 1, stream, message).await;
            }
            clients.push(socket);
        }
        let full = || budget.remaining() <= reserve;
        until("every statement within the memory waits", full).await;
        assert!(held.live() <= isize::try_from(limit).unwrap(), "{} bytes are live", held.live());

        let (refused, _stream) = send(&client(&service).await, "DoGet", Bytes::new(), true).await;
        let refused = refused.await.unwrap();
        assert_eq!(refused.headers()["grpc-status"], "8");
        assert!(refused.headers()["grpc-message"].to_str().unwrap().contains("in%20use"));
        drop(clients);
        serving.abort();
        let _ = serving.await;
        drop(flight_servers);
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
            futures::stream::iter([Ok(info.clone())]),
            None,
            Default::default(),
            Some(flight::MAX_RESULT_BYTES),
        ));
        let data = encoded.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(peak_guard.bytes(), expected.len());
        assert!(data == expected);

        // A gRPC-Web answer past the limit is its trailers and nothing more.
        let body = Body::new(tonic::codec::EncodeBody::new_server(
            Exact::<FlightInfo, FlightDescriptor>(PhantomData),
            futures::stream::iter([Ok(info)]),
            None,
            Default::default(),
            Some(expected.len() - 6),
        ));
        let mut refused = Answer { body, ..answer(Bytes::new(), true, &budget(1 << 20)) };
        assert!(piece(&mut refused).await.0.starts_with(&[0x80]));
        let end = refused.next().await;
        assert!(matches!(end, Ok(Part::Trailers(trailers)) if trailers.is_empty()));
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
                        // The call sends its task or its cancel, and macOS empties a passed socket
                        // that nobody holds before it is received.
                        let ends = [&worker_node, &*socket];
                        let mut ends = ends.map(|end| PollFd::new(end, PollFlags::IN));
                        let _ = rustix::event::poll(&mut ends, None).unwrap();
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
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let accepting = {
            let _guard = serving.enter();
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            listening(vec![listener], server, calls, &budget).1
        };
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
            let (ended, mut held) = (ended_tx.clone(), held.clone());
            drop(tokio::spawn(async move {
                let client = connect(tokio::net::TcpStream::connect(address).await.unwrap()).await;
                let (answer, _stream) = send(&client, method, message, true).await;
                let answer = answer.await.unwrap();
                let mut status = answer.headers().get("grpc-status").cloned();
                let mut body = answer.into_body();
                let mut bytes = 0;
                while bytes < least && status.is_none() {
                    if let Some(data) = body.data().await {
                        let data = data.unwrap();
                        body.flow_control().release_capacity(data.len()).unwrap();
                        bytes += data.len();
                    } else {
                        status = body.trailers().await.unwrap().unwrap().remove("grpc-status");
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
        accepting.abort();
        for node in nodes {
            node.join().unwrap();
        }
        until("ended calls release their memory", || budget.remaining() == limit).await;
        serving.shutdown_background();
    }

    #[tokio::test]
    async fn listeners_share_places_held_until_a_clean_close_ends() {
        let (server, _fast, _control) = idle_server();
        let mut listeners = Vec::new();
        let mut addresses = Vec::new();
        for _ in 0..2 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addresses.push(listener.local_addr().unwrap());
            listeners.push(listener);
        }
        let (places, serving) = listening(listeners, server, 1, &budget(1 << 20));
        let free = || places.available() == 1;
        let mut first = open(addresses[0]).await;
        let _ = read_http2_frame(&mut first).await.unwrap();
        let mut second = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
        assert!(!matches!(second.read(&mut [0]).await, Ok(1..)));

        // A client reads why its connection ended, and gives the place back by closing its side.
        write_http2_frame(&mut first, 0, 0, 0, &[]).await;
        let mut last = 0;
        let end = loop {
            match read_http2_frame(&mut first).await {
                Ok((kind, ..)) => last = kind,
                Err(error) => break error.kind(),
            }
        };
        assert_eq!((last, end), (7, ErrorKind::UnexpectedEof));
        assert!(!free());
        drop(first);
        until("a closed connection frees its place", free).await;

        let mut old = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
        old.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        // reason: the refusal may reset the connection.
        let refused = async { drop(old.read_to_end(&mut Vec::new()).await) };
        tokio::time::timeout(sockets::FIRST_REQUEST / 2, refused).await.expect("HTTP/1.1 waits");
        until("a refused connection frees its place", free).await;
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
    async fn pieces_are_copied_without_pinning_the_backing_buffer() {
        let total = crate::flight::PIECE + 64;
        let dropped = Arc::new(AtomicBool::new(false));
        let backing = TrackedBytes { data: vec![0xA5; total], dropped: Arc::clone(&dropped) };
        let budget = budget(1 << 20);
        let mut copied = answer(Bytes::from_owner(backing), false, &budget);
        let first = piece(&mut copied).await;
        assert!(!dropped.load(Ordering::Acquire));
        let second = piece(&mut copied).await;
        assert!(dropped.load(Ordering::Acquire));
        assert_eq!((first.0.len(), second.0.len()), (crate::flight::PIECE, 64));
        assert!(first.0.iter().chain(&second.0).all(|byte| *byte == 0xA5));
        assert!(matches!(copied.next().await, Ok(Part::Trailers(_))));

        // Each piece is charged until it drops, however its answer fares.
        drop(copied);
        assert_eq!(budget.limit() - budget.remaining(), total);
        drop((first, second));
        assert_eq!(budget.remaining(), budget.limit());

        let mut refused = answer(vec![0; total].into(), false, &budget);
        let _first = piece(&mut refused).await;
        let _held = Memory::try_new(&budget, budget.remaining()).unwrap();
        let Err(status) = refused.next().await else { panic!("the budget has no room") };
        assert_eq!(status.code(), Code::ResourceExhausted);
    }

    #[tokio::test]
    async fn answers_and_requests_await_the_background_grower() {
        let budget = Arc::new(
            Budget::with_account(
                1 << 20,
                |_bytes| Err(flight::MemoryError::Exhausted),
                |_bytes| {},
            )
            .unwrap()
            .with_grower(),
        );
        let grown = || budget.step_grower(|_target| true).is_some();

        let mut waiting = answer(vec![0x7E; 4096].into(), false, &budget);
        let mut next = Box::pin(piece(&mut waiting));
        assert!(futures::poll!(&mut next).is_pending());
        assert!(grown(), "a piece must trigger the background grower");
        assert_eq!(next.await.0.len(), 4096);

        let (server, _fast, _control) = idle_server();
        let service = Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(&budget));
        let client = client(&service).await;
        let (answer, _stream) = send(&client, "ListActions", message(&Empty {}), true).await;
        until("the call triggers the background grower", grown).await;
        until("its message triggers the background grower", grown).await;
        assert!(!answer.await.unwrap().headers().contains_key("grpc-status"));
    }
}
