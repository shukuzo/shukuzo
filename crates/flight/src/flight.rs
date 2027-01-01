//! Flight SQL connections, request deadlines, HTTP/2 streams, and serving-child boundary transport.

use core::future;
use core::marker::PhantomData;
use core::net::{IpAddr, Ipv6Addr};
use core::ops::ControlFlow;
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicU8, Ordering};
use core::task::{Context, Poll, ready};
use core::time::Duration;
use std::io::{self, IoSlice};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use arrow_flight::flight_service_server::{FlightService as _, FlightServiceServer};
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo, Ticket};
use bytes::Bytes;
use futures::{Stream, StreamExt as _, TryFutureExt as _, TryStreamExt as _, stream};
use h2::server::SendResponse;
use h2::{Ping, PingPong, Reason, SendStream};
use http_body::{Body as _, Frame};
use http_body_util::{BodyExt as _, StreamBody};
use shukuzo_node::boundary::BoundaryError;
use shukuzo_node::boundary::flight::{Caller, FlightLanes, FlightLease, FlightOutcome};
use shukuzo_node::boundary::wire::{
    FlightEnding, FlightExit, WireBlockchainError, WireError, WireRefusal,
};
use shukuzo_node::listener::{self, SendCap, Sent};
use shukuzo_node::rpc::server::Cors;
use shukuzo_node::service::{self, AdmittedFlight, FlightAdmitter};
use shukuzo_node::sockets::{self, Sockets, idle};
use shukuzo_sql::boundary::{
    AnswerFrame, Failure, Publication, Publications, QueryPayload, ReadGate, Task, Terminal,
};
use shukuzo_sql::flight::{
    self, Answers, BlockTarget, Budget, Call, Charge, DataStream, DeclarationKey, H256,
    HistogramTimer, Memory, MemoryError, Metrics, Refusal, Server, SingleFuture, StatementBackend,
};
use shukuzo_store::Store;
use shukuzo_workers::pool::{self, Pool};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;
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
/// What HTTP/2 holds for a connection beside its calls and the headers it remembers.
const CONNECTION: usize = 64 << 10;
/// Largest `BytesMut` allocation `h2`'s frame reader reaches under frame pipelining (65,568 bytes,
/// rounded to jemalloc's 80 KiB size class).
const PINNED: usize = 80 << 10;
/// Largest `BytesMut` allocation `h2`'s frame reader reaches while every frame is at most
/// [`SMALL_FRAME`] bytes.
const SMALL_BUFFER: usize = 16 << 10;
/// Largest frame payload that cannot double `h2`'s initial 8 KiB read buffer past 16 KiB.
const SMALL_FRAME: usize = 4 << 10;
/// Maximum HPACK dynamic-table entries that can retain a read buffer (`:path` takes at least 37
/// of 4,096 bytes).
const MAX_PINNED: usize = 4_096 / 37;
/// Worst-case memory `h2`'s header table and active read buffer can retain on one connection.
const HEADERS: usize = (MAX_PINNED + 1) * PINNED;
/// Length of the HTTP/2 client connection preface.
const PREFACE_BYTES: usize = 24;
/// Length of an HTTP/2 frame header.
const FRAME_HEADER_BYTES: usize = 9;
/// What a call counts as holding when it asks for its request's memory. Many may wait for a slot,
/// and together they leave the reserve of small requests free.
const WAITING: usize = shukuzo_workers::budget::SMALL_RESERVE_BYTES;
/// Request and reply bytes a server without a shared budget may hold, half of them requests.
const MEMORY: usize = 512 << 20;
/// Maximum pre-first-frame internal retries when a statement worker is preempted for serving memory.
const PREEMPTION_RETRIES: usize = 3;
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
            // reason: wait for the cancelled call to drop its request clone.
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
            // reason: the call's last read ends before Reply 2.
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
    let publications = Arc::new(Publications::new(store, pool.clone(), reads));
    Arc::new(move |request, mut cancel_rx| {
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
                acquired = pool.acquire(request.admitted) => match acquired {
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
                publication = published(publications, request.head.as_ref(), &blocking) => publication,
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
            let admitted = call.admitted;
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
            Ok(AdmittedFlight { head, admitted, worker: OwnedFd::from(client_stream), ending })
        })
    })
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
        BoundaryError::Ended { ran: _, waited: _ } => Status::unavailable(format!("{error}")),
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

fn record_preemption(metrics: Option<&Metrics>) {
    if let Some(metrics) = metrics {
        metrics.record_preemption();
    }
}

fn ending_status(ending: &FlightEnding, stack_bytes: usize, metrics: Option<&Metrics>) -> Status {
    let refusal = ending.refusal.as_ref().map(wire_refusal);
    match ending.exit {
        FlightExit::Exited(code) => {
            flight::exited_status(code, refusal.as_ref(), stack_bytes, metrics)
        }
        FlightExit::Signaled(signal) => flight::signaled_status(signal),
        FlightExit::Preempted => {
            record_preemption(metrics);
            flight::preempted_status(refusal.as_ref())
        }
        FlightExit::Stopped => flight::stopped_status(),
    }
}

/// Serving-child statement backend whose workers the node lends over [`FlightLanes`].
#[derive(Clone)]
struct BoundaryBackend {
    lanes: Arc<FlightLanes>,
    stack_bytes: usize,
}

/// A statement whose worker has its task. Dropping it cancels the statement.
struct Statement {
    head: H256,
    answers: Answers,
    ending: FlightOutcome,
    stack_bytes: usize,
    metrics: Option<Arc<Metrics>>,
}

const _: () =
    assert!(size_of::<Statement>() <= 256, "statement state boxed in First::Data stays compact");

enum First {
    Data { data: Box<FlightData>, rest: Box<Statement> },
    Terminal { terminal: Terminal, head: H256 },
}

fn terminal_stream_end(terminal: &Terminal) -> Result<(), Status> {
    match *terminal {
        Terminal::Done => Ok(()),
        Terminal::Cost { blocks, bytes, peak } => Err(flight::trailers_status(blocks, bytes, peak)),
        Terminal::Refusal { code: _, message: _ }
        | Terminal::Schema(_)
        | Terminal::Prepared { dataset: _, parameters: _ } => {
            Err(Status::internal("unexpected terminal frame on DoGet"))
        }
    }
}

impl BoundaryBackend {
    /// Opens a worker, sends `task`, and reads its first frame, retrying pre-first-frame serving
    /// preemptions up to [`PREEMPTION_RETRIES`] times while preserving the statement's line place
    /// and pool admission order.
    async fn open_first(
        &self,
        target: Option<&BlockTarget>,
        task: &Task,
        call: Arc<Call>,
        metrics: Option<Arc<Metrics>>,
    ) -> Result<First, Status> {
        let mut caller = Caller::New(call.client);
        let mut retries: usize = 0;
        // Bound: runs at most `1 + PREEMPTION_RETRIES` attempts before returning.
        loop {
            let FlightLease { head: leased_head, admitted, place, worker, ending } =
                self.lanes.open(&caller, target).await.map_err(boundary_error_status)?;
            let mut statement = Statement {
                head: leased_head.1,
                answers: Answers::new(worker, Arc::clone(&call)),
                ending,
                stack_bytes: self.stack_bytes,
                metrics: metrics.clone(),
            };
            let first = match statement.answers.send(task).await {
                Ok(()) => statement.read().await,
                Err(error) => Err(error),
            };
            let error = match first {
                Ok(ControlFlow::Continue(data)) => {
                    return Ok(First::Data { data, rest: Box::new(statement) });
                }
                Ok(ControlFlow::Break(terminal)) => {
                    let reply_head = statement.head;
                    let terminal = statement.answered(terminal).await?;
                    return Ok(First::Terminal { terminal, head: reply_head });
                }
                Err(error) => error,
            };
            if !matches!(error, Failure::Closed) {
                return Err(flight::failure_status(error));
            }
            drop(statement.answers);
            let ended = statement.ending.wait().await.map_err(boundary_error_status)?;
            if ended.exit != FlightExit::Preempted || retries >= PREEMPTION_RETRIES {
                return Err(ending_status(&ended, self.stack_bytes, metrics.as_deref()));
            }
            record_preemption(metrics.as_deref());
            // Release any reply charge while waiting in line for the retry worker.
            call.reply.resize_async(0).await?;
            caller = Caller::Retry { place, admitted };
            retries += 1;
        }
    }
}

impl Statement {
    /// The next message, or how the statement ended.
    async fn read(&mut self) -> Result<ControlFlow<Terminal, Box<FlightData>>, Failure> {
        match self.answers.read().await? {
            AnswerFrame::FlightData(frame) => {
                let data = frame.into_flight_data()?;
                self.answers.encoding(&data).await?;
                Ok(ControlFlow::Continue(data))
            }
            AnswerFrame::End(terminal) => Ok(ControlFlow::Break(terminal)),
        }
    }

    /// Ends the lease of a worker that answered `terminal`. When the pool refused it memory, that
    /// is why the statement failed, whatever the worker made of the failed mapping.
    async fn answered(self, terminal: Terminal) -> Result<Terminal, Status> {
        drop(self.answers);
        let ended = self.ending.wait().await.map_err(boundary_error_status)?;
        if ended.exit == FlightExit::Preempted {
            record_preemption(self.metrics.as_deref());
        }
        let Terminal::Refusal { code, message } = terminal else { return Ok(terminal) };
        Err(match (ended.exit, ended.refusal.as_ref().map(wire_refusal)) {
            (FlightExit::Preempted, _) | (_, None) => Status::new(Code::from_i32(code), message),
            (_, Some(refusal)) => flight::exhausted_status(Some(&refusal)),
        })
    }

    /// Why a statement failed. The node knows how a worker ended that closed without a word.
    async fn failed(self, error: Failure) -> Status {
        if !matches!(error, Failure::Closed) {
            return flight::failure_status(error);
        }
        drop(self.answers);
        match self.ending.wait().await {
            Ok(ending) => ending_status(&ending, self.stack_bytes, self.metrics.as_deref()),
            Err(unknown) => boundary_error_status(unknown),
        }
    }

    async fn next(mut self) -> Result<Option<(FlightData, Self)>, Status> {
        let terminal = match self.read().await {
            Ok(ControlFlow::Continue(data)) => return Ok(Some((*data, self))),
            Ok(ControlFlow::Break(terminal)) => self.answered(terminal).await?,
            Err(error) => return Err(self.failed(error).await),
        };
        terminal_stream_end(&terminal)?;
        Ok(None)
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
        let target = at.copied();
        Box::pin(async move {
            let first = backend.open_first(target.as_ref(), &task, call, metrics).await?;
            match first {
                First::Terminal { terminal, head } => Ok((terminal, head)),
                First::Data { data: _, rest: _ } => {
                    Err(Status::internal("unexpected FlightData frame on metadata call"))
                }
            }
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
        let target = at.copied();
        let task = Task::Execute { query };
        Box::pin(
            async move {
                let first = backend.open_first(target.as_ref(), &task, call, metrics).await?;
                let initial = match first {
                    First::Data { data, rest } => Some((Some(*data), *rest, timers)),
                    First::Terminal { terminal, head: _ } => {
                        terminal_stream_end(&terminal)?;
                        None
                    }
                };
                Ok(stream::try_unfold(initial, async |current| {
                    let Some((pending, running, timed)) = current else { return Ok(None) };
                    if let Some(data) = pending {
                        return Ok(Some((data, Some((None, running, timed)))));
                    }
                    let next = running.next().await?;
                    Ok(next.map(|(data, rest)| (data, Some((None, rest, timed)))))
                }))
            }
            .try_flatten_stream(),
        )
    }
}

/// Builds the serving child's Flight SQL [`Server`] over the workers lent on `lanes`.
pub fn remote_server(lanes: FlightLanes, stack_bytes: usize, metrics: Option<Metrics>) -> Server {
    Server::from_backend(Arc::new(BoundaryBackend { lanes: Arc::new(lanes), stack_bytes }), metrics)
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
) -> Option<(TcpStream, IpAddr, sockets::Socket)> {
    // Bound: each pass consumes one accepted connection.
    while let Some((io, peer)) = listeners.next().await {
        if let Some(place) = places.admit_or_replace(&peer.ip()).await {
            return Some((io, peer.ip(), place));
        }
        tracing::debug!(limit = places.limit(), "connection limit reached, connection dropped");
    }
    None
}

const READ_IDLE: u8 = 1;
const FLUSHED: u8 = 2;

/// Whether the connection's reader is idle at a frame boundary and its writer has flushed.
#[expect(
    clippy::disallowed_types,
    reason = "tracks quiescent flags written by `Client` and read by `connection` on one task"
)]
#[derive(Default)]
struct Quiescent(AtomicU8);

impl Quiescent {
    fn clear(&self) {
        // reason: only the connection task polls `Client` and reads these flags, never concurrently.
        self.0.store(0, Ordering::Relaxed);
    }

    fn mark(&self, flag: u8) {
        // reason: only the connection task polls `Client` and reads these flags, never concurrently.
        let _ = self.0.fetch_or(flag, Ordering::Relaxed);
    }

    fn unmark(&self, flag: u8) {
        // reason: only the connection task polls `Client` and reads these flags, never concurrently.
        let _ = self.0.fetch_and(!flag, Ordering::Relaxed);
    }

    fn is_ready(&self) -> bool {
        // reason: only the connection task polls `Client` and reads these flags, never concurrently.
        self.0.load(Ordering::Relaxed) == READ_IDLE | FLUSHED
    }
}

/// Classification of one complete plain `HEADERS` block for HPACK dynamic-table accounting.
enum HeaderBlock {
    /// Resized the dynamic table to 0 after acknowledging `SETTINGS(HEADER_TABLE_SIZE = 0)`.
    Zeroed,
    /// Contains only indexed or non-indexed representations; inserts nothing into the table.
    Unindexed,
    /// May insert into the dynamic table.
    Indexed,
}

/// Advances `bytes` past an HPACK prefix integer of `prefix` bits and returns its value.
fn hpack_int(bytes: &mut &[u8], prefix: u8) -> Option<usize> {
    let (&first, rest) = bytes.split_first()?;
    *bytes = rest;
    let mask = 1_u8.checked_shl(u32::from(prefix))? - 1;
    let mut value = usize::from(first & mask);
    if value < usize::from(mask) {
        return Some(value);
    }
    let mut shift: u32 = 0;
    // Bound: each pass consumes one continuation byte from `bytes`.
    while let Some((&byte, tail)) = bytes.split_first() {
        *bytes = tail;
        let part = usize::from(byte & 0x7F).checked_shl(shift)?;
        value = value.checked_add(part)?;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
    None
}

fn hpack_string(bytes: &mut &[u8]) -> Option<()> {
    let len = hpack_int(bytes, 7)?;
    let (_, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(())
}

/// State of `h2`'s HPACK dynamic table for this connection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DynamicTable {
    /// Client has not acknowledged `SETTINGS(HEADER_TABLE_SIZE = 0)`.
    Default,
    /// Client acknowledged settings; a leading `SizeUpdate(0)` zeroes the table permanently.
    SettingsAcked,
    /// Dynamic table size is permanently zeroed.
    Zeroed,
}

/// Kind of payload currently being skipped in the HTTP/2 frame stream.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Payload {
    NonHeaders,
    CheckZero,
    Headers,
}

/// Position in the client's HTTP/2 byte stream, tracking frame boundaries and whether frames may
/// pin read buffers in `h2`'s HPACK dynamic table.
struct Frames {
    preface: usize,
    header: [u8; FRAME_HEADER_BYTES],
    header_len: usize,
    payload_left: usize,
    payload: Payload,
    table: DynamicTable,
    in_headers: bool,
    large_frame: bool,
    retained: usize,
}

impl Frames {
    const START: Self = Self {
        preface: PREFACE_BYTES,
        header: [0; FRAME_HEADER_BYTES],
        header_len: 0,
        payload_left: 0,
        payload: Payload::NonHeaders,
        table: DynamicTable::Default,
        in_headers: false,
        large_frame: false,
        retained: 0,
    };

    const fn at_boundary(&self) -> bool {
        let between_frames = self.preface == 0 && self.header_len == 0 && self.payload_left == 0;
        between_frames && !self.in_headers
    }

    const fn target(&self) -> usize {
        let extra = if self.large_frame {
            self.retained + PINNED
        } else {
            self.retained.saturating_sub(SMALL_BUFFER)
        };
        let clamped = if extra < HEADERS { extra } else { HEADERS };
        CONNECTION + clamped
    }

    fn inspect_headers(&self, mut block: &[u8]) -> HeaderBlock {
        let mut can_resize = self.table == DynamicTable::SettingsAcked;
        // Bound: each pass consumes one HPACK representation from `block`.
        while let Some(&first) = block.first() {
            if first & 0x80 != 0 {
                can_resize = false;
                if hpack_int(&mut block, 7).is_none() {
                    return HeaderBlock::Indexed;
                }
            } else if first & 0x40 != 0 {
                return HeaderBlock::Indexed;
            } else if first & 0x20 != 0 {
                let Some(size) = hpack_int(&mut block, 5) else { return HeaderBlock::Indexed };
                if can_resize && size == 0 {
                    return HeaderBlock::Zeroed;
                }
            } else {
                can_resize = false;
                let Some(index) = hpack_int(&mut block, 4) else { return HeaderBlock::Indexed };
                if index == 0 && hpack_string(&mut block).is_none() {
                    return HeaderBlock::Indexed;
                }
                if hpack_string(&mut block).is_none() {
                    return HeaderBlock::Indexed;
                }
            }
        }
        HeaderBlock::Unindexed
    }

    fn consume_payload(&mut self, bytes: &mut &[u8]) -> bool {
        if self.payload == Payload::CheckZero {
            self.payload = Payload::Headers;
            if bytes.first() == Some(&0x20) {
                self.table = DynamicTable::Zeroed;
                self.retained = 0;
            }
        }
        let pinned = self.payload == Payload::Headers && self.table != DynamicTable::Zeroed;
        let skip = bytes.len().min(self.payload_left);
        self.payload_left -= skip;
        if self.payload_left == 0 {
            self.payload = Payload::NonHeaders;
        }
        *bytes = bytes.get(skip..).unwrap_or(&[]);
        pinned
    }

    fn consume_headers_frame(
        &mut self,
        bytes: &mut &[u8],
        len: usize,
        flags: u8,
        stream: u32,
    ) -> bool {
        let plain = !self.in_headers && stream != 0 && flags & 0x28 == 0;
        let end_headers = flags & 0x04 != 0;
        self.in_headers = !end_headers;
        if self.table == DynamicTable::Zeroed {
            return false;
        }
        let inline = plain && end_headers && len > 0;
        if inline && let Some((block, rest)) = bytes.split_at_checked(len) {
            *bytes = rest;
            self.payload_left = 0;
            return match self.inspect_headers(block) {
                HeaderBlock::Zeroed => {
                    self.table = DynamicTable::Zeroed;
                    self.retained = 0;
                    false
                }
                HeaderBlock::Unindexed => false,
                HeaderBlock::Indexed => true,
            };
        }
        if plain && self.table == DynamicTable::SettingsAcked && len > 0 {
            self.payload = Payload::CheckZero;
            false
        } else {
            self.payload = Payload::Headers;
            true
        }
    }

    fn consume_frame(&mut self, bytes: &mut &[u8]) -> bool {
        let take = bytes.len().min(FRAME_HEADER_BYTES - self.header_len);
        let Some((head, tail)) = bytes.split_at_checked(take) else { return false };
        if let Some(slot) = self.header.get_mut(self.header_len..) {
            // reason: `head` has length `take <= slot.len()`, so `head` bounds the loop.
            for (target, &byte) in slot.iter_mut().zip(head) {
                *target = byte;
            }
        }
        self.header_len += take;
        *bytes = tail;
        if self.header_len < FRAME_HEADER_BYTES {
            return false;
        }
        self.header_len = 0;
        let [l0, l1, l2, kind, flags, s0, s1, s2, s3] = self.header;
        let len = (usize::from(l0) << 16_u32) | (usize::from(l1) << 8_u32) | usize::from(l2);
        let stream = u32::from_be_bytes([s0, s1, s2, s3]) & 0x7FFF_FFFF;
        if len > SMALL_FRAME {
            self.large_frame = true;
        }
        self.payload_left = len;
        self.payload = Payload::NonHeaders;
        match kind {
            4 if flags & 0x01 != 0 && len == 0 && stream == 0 => {
                if self.table == DynamicTable::Default {
                    self.table = DynamicTable::SettingsAcked;
                }
                false
            }
            1 => self.consume_headers_frame(bytes, len, flags, stream),
            9 => {
                self.in_headers = flags & 0x04 == 0;
                if self.table == DynamicTable::Zeroed {
                    false
                } else {
                    self.payload = Payload::Headers;
                    true
                }
            }
            _ => false,
        }
    }

    fn observe(&mut self, mut bytes: &[u8]) {
        let mut may_pin = false;
        // Bound: each pass consumes at least one byte from `bytes`.
        while !bytes.is_empty() {
            if self.preface > 0 {
                let skip = bytes.len().min(self.preface);
                self.preface -= skip;
                bytes = bytes.get(skip..).unwrap_or(&[]);
            } else if self.payload_left > 0 {
                may_pin |= self.consume_payload(&mut bytes);
            } else {
                may_pin |= self.consume_frame(&mut bytes);
            }
        }
        if may_pin && self.table != DynamicTable::Zeroed {
            let buffer = if self.large_frame { PINNED } else { SMALL_BUFFER };
            self.retained = (self.retained + buffer).min(MAX_PINNED * PINNED);
        }
    }
}

/// What HTTP/2 keeps of the bytes that a client sends.
struct Received {
    places: Arc<Sockets>,
    peer: IpAddr,
    budgets: [Arc<Budget>; 2],
    held: [Charge; 2],
    frames: Frames,
    more: Option<BoxFuture<[Charge; 2], MemoryError>>,
}

impl Received {
    fn shrink(&mut self, whole: usize) {
        for held in &mut self.held {
            held.shrink(held.bytes().saturating_sub(whole));
        }
    }

    fn observe(&mut self, bytes: &[u8]) {
        self.frames.observe(bytes);
        let whole = self.frames.target();
        let [held_inputs, _] = &self.held;
        if whole < held_inputs.bytes() {
            self.shrink(whole);
        }
    }

    /// Ready once the connection holds memory for what has come.
    fn poll_charged(&mut self, context: &mut Context<'_>) -> Poll<Result<(), MemoryError>> {
        let whole = self.frames.target();
        let [held_inputs, held_budget] = &mut self.held;
        let own = held_inputs.bytes();
        if whole <= own {
            self.shrink(whole);
            self.more = None;
            return Poll::Ready(Ok(()));
        }
        let missing = whole - own;
        let [inputs, budget] = &self.budgets;
        if self.more.is_none()
            && let Ok(input_charge) = inputs.try_charge_for(own, missing)
            && let Ok(budget_charge) = budget.try_charge_for(own, missing)
        {
            held_inputs.absorb(input_charge);
            held_budget.absorb(budget_charge);
            return Poll::Ready(Ok(()));
        }
        let more = match &mut self.more {
            Some(more) => more,
            None => {
                let (places, peer, budgets) =
                    (Arc::clone(&self.places), self.peer, self.budgets.clone());
                self.more.insert(Box::pin(async move {
                    room(&places, &peer, &budgets, own, missing).await
                }))
            }
        };
        let result = ready!(more.as_mut().poll(context));
        self.more = None;
        let added = result?;
        // reason: each budget has one charge on either side.
        for (held, chunk) in self.held.iter_mut().zip(added) {
            held.absorb(chunk);
        }
        Poll::Ready(Ok(()))
    }
}

/// Charges `bytes` of a connection to both budgets without holding one while waiting on the other.
/// Where either is full, idle Flight connections make room until both admit or none remain.
async fn room(
    places: &Sockets,
    peer: &IpAddr,
    budgets: &[Arc<Budget>; 2],
    own: usize,
    bytes: usize,
) -> Result<[Charge; 2], MemoryError> {
    let [inputs, budget] = budgets;
    if !inputs.can_admit_for(own, bytes) || !budget.can_admit_for(own, bytes) {
        return Err(MemoryError::Exhausted);
    }
    // Bound: each pass either admits both budgets or evicts one idle Flight connection.
    loop {
        if let Ok(input_charge) = inputs.try_charge_for(own, bytes) {
            if let Ok(budget_charge) = budget.try_charge_for(own, bytes) {
                return Ok([input_charge, budget_charge]);
            }
            drop(input_charge);
            if let Ok(budget_charge) = budget.charge_async_for(own, bytes).await
                && let Ok(charged_inputs) = inputs.try_charge_for(own, bytes)
            {
                return Ok([charged_inputs, budget_charge]);
            }
        }
        let Some(released) = places.close_oldest_flight(peer) else {
            return Err(MemoryError::Exhausted);
        };
        released.wait().await;
    }
}

/// A client's socket as HTTP/2 uses it, with its part of what the kernel keeps charged.
struct Client<'io> {
    io: &'io mut TcpStream,
    sent: &'io mut Sent,
    idle: &'io idle::Registered,
    quiescent: &'io Quiescent,
    received: Received,
}

impl AsyncRead for Client<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Self { io, sent, idle, quiescent, received } = &mut *self;
        quiescent.unmark(READ_IDLE);
        if idle.is_parked() {
            if io.poll_read_ready(cx)?.is_pending() {
                quiescent.mark(READ_IDLE);
                return Poll::Pending;
            }
            if !idle.resume() {
                return Poll::Ready(Ok(()));
            }
        }
        // HTTP/2 always waits for the client's next frame, and so for its acknowledgements.
        let Poll::Pending = sent.poll_settled(io, cx);
        if let Err(error) = ready!(received.poll_charged(cx)) {
            return Poll::Ready(Err(io::Error::other(error)));
        }
        let before = buf.filled().len();
        match Pin::new(&mut **io).poll_read(cx, buf) {
            Poll::Pending => {
                if received.frames.at_boundary() {
                    quiescent.mark(READ_IDLE);
                }
                Poll::Pending
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {
                received.observe(buf.filled().get(before..).unwrap_or(&[]));
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncWrite for Client<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let Self { io, sent, idle: _, quiescent, received: _ } = &mut *self;
        quiescent.unmark(FLUSHED);
        let wrote = ready!(Pin::new(&mut **io).poll_write_vectored(cx, bufs))?;
        sent.wrote(io, wrote);
        let Poll::Pending = sent.poll_settled(io, cx);
        Poll::Ready(Ok(wrote))
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Self { io, sent, idle: _, quiescent, received: _ } = &mut *self;
        let Poll::Pending = sent.poll_settled(io, cx);
        ready!(Pin::new(&mut **io).poll_flush(cx))?;
        quiescent.mark(FLUSHED);
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.io).poll_shutdown(cx)
    }
}

/// Polls `connection` for the next incoming stream, parking `parkable` once no calls or streams
/// are active, the reader is idle at a frame boundary, and all buffered frames have flushed.
async fn accept_next(
    connection: &mut h2::server::Connection<Client<'_>, Bytes>,
    parkable: Option<&idle::Registered>,
    quiescent: &Quiescent,
) -> Option<Result<(http::Request<h2::RecvStream>, SendResponse<Bytes>), h2::Error>> {
    future::poll_fn(|cx| {
        quiescent.clear();
        let poll = connection.poll_accept(cx);
        let ready = poll.is_pending() && !connection.has_streams() && quiescent.is_ready();
        if ready
            && let Some(idle) = parkable
            && !idle.is_parked()
        {
            idle.park();
        }
        poll
    })
    .await
}

#[derive(Clone)]
struct Requests {
    service: FlightServiceServer<Server>,
    server: Server,
    first_request: Duration,
    budget: Arc<Budget>,
    /// The account of all requests, which leaves the answers their part of `budget`.
    inputs: Arc<Budget>,
    cors: Cors,
}

/// Reads one request, and gives tonic each message once all of it has arrived.
///
/// tonic reserves a message's whole declared length once it has read the prefix. A message that is
/// still arriving is charged the room it has here instead. The call holds its request's memory
/// until its answer ends, because the statement, its descriptor and its ticket are read from those
/// bytes.
struct Input {
    body: h2::RecvStream,
    /// What is left of the last data.
    data: Bytes,
    /// The message that is arriving, behind its prefix.
    message: Vec<u8>,
    /// Bytes of every message before it, prefixes included.
    received: usize,
    call: Arc<Call>,
    first_request: Duration,
    deadline: Instant,
}

fn cut(mut message: Bytes) -> impl Stream<Item = Result<Frame<Bytes>, Status>> {
    let prefix = message.split_to(message.len().min(codec::HEADER_SIZE));
    stream::iter([prefix, message].map(|data| Ok(Frame::data(data))))
}

/// The client of a request, whose last proxy is trusted if it runs on this machine. An IPv6
/// client is its /64, which one subscriber has.
fn client(peer: &IpAddr, headers: &http::HeaderMap) -> IpAddr {
    let peer = peer.to_canonical();
    let last = headers.get_all("x-forwarded-for").iter().next_back();
    let last = last.and_then(|addresses| addresses.to_str().ok());
    let named = last
        .and_then(|addresses| addresses.rsplit(',').next())
        .and_then(|address| address.trim_ascii().parse::<IpAddr>().ok())
        .filter(|_| peer.is_loopback());
    match named.unwrap_or(peer).to_canonical() {
        IpAddr::V6(address) => {
            IpAddr::from(Ipv6Addr::from_bits(address.to_bits() & !u128::from(u64::MAX)))
        }
        address @ IpAddr::V4(_) => address,
    }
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
const PREFLIGHT_VARY: &str =
    "origin, access-control-request-method, access-control-request-headers";
const ALLOW_HEADERS: &str =
    "content-type, x-grpc-web, x-user-agent, shukuzo-at, grpc-accept-encoding, grpc-timeout";
const EXPOSE_HEADERS: &str = "grpc-status, grpc-message, shukuzo-cost";

fn preflight_response(origin: Option<http::HeaderValue>) -> http::Response<()> {
    let mut head = http::Response::new(());
    *head.status_mut() = http::StatusCode::NO_CONTENT;
    let headers = head.headers_mut();
    let _ = headers.insert(http::header::VARY, http::HeaderValue::from_static(PREFLIGHT_VARY));
    if let Some(allowed) = origin {
        let _ = headers.insert(http::header::ACCESS_CONTROL_ALLOW_ORIGIN, allowed);
        let _ = headers.insert(
            http::header::ACCESS_CONTROL_ALLOW_METHODS,
            http::HeaderValue::from_static("POST"),
        );
        let _ = headers.insert(
            http::header::ACCESS_CONTROL_ALLOW_HEADERS,
            http::HeaderValue::from_static(ALLOW_HEADERS),
        );
        let _ = headers
            .insert(http::header::ACCESS_CONTROL_MAX_AGE, http::HeaderValue::from_static("86400"));
    }
    head
}

fn add_cors_headers(headers: &mut http::HeaderMap, allowed: http::HeaderValue) {
    let _ = headers.insert(http::header::VARY, http::HeaderValue::from_static("origin"));
    let _ = headers.insert(http::header::ACCESS_CONTROL_ALLOW_ORIGIN, allowed);
    let _ = headers.insert(
        http::header::ACCESS_CONTROL_EXPOSE_HEADERS,
        http::HeaderValue::from_static(EXPOSE_HEADERS),
    );
}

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
    /// The bytes of the message starting at `bytes`, or of its prefix while fewer have arrived.
    fn whole(&self, bytes: &[u8]) -> Result<usize, Status> {
        let Some([_, length @ ..]) = bytes.first_chunk::<{ codec::HEADER_SIZE }>() else {
            return Ok(codec::HEADER_SIZE);
        };
        let length = usize::try_from(u32::from_be_bytes(*length)).expect("u32 fits in usize");
        if length > flight::MAX_MESSAGE_BYTES {
            // The code tonic gives such a message.
            return Err(Status::out_of_range(format!(
                "Flight message too large: {length} bytes, past the limit of {} bytes.",
                flight::MAX_MESSAGE_BYTES
            )));
        }
        let whole = codec::HEADER_SIZE + length;
        if whole > flight::MAX_MESSAGE_BYTES - self.received {
            return Err(flight::request_too_large());
        }
        Ok(whole)
    }

    async fn read_data(&mut self) -> Result<bool, Status> {
        // Bound: skips empty DATA frames until bytes arrive or the stream ends.
        while self.data.is_empty() {
            let Some(data) = self.body.data().await else { return Ok(false) };
            self.data = data.map_err(|error| Status::from_error(Box::new(error)))?;
        }
        Ok(true)
    }

    async fn receive(&mut self) -> Result<Option<Bytes>, Status> {
        if self.message.is_empty() {
            if !self.read_data().await? {
                return Ok(None);
            }
            if self.data.len() >= codec::HEADER_SIZE {
                let whole = self.whole(&self.data)?;
                if self.data.len() >= whole {
                    // One copy in the message plus tonic's copy of its payload.
                    self.call.receive(WAITING, 2 * whole - codec::HEADER_SIZE).await?;
                    // reason: the credit is refused only once the connection has ended.
                    self.body.flow_control().release_capacity(whole).unwrap_or(());
                    self.received += whole;
                    return Ok(Some(self.data.split_to(whole)));
                }
            }
        }
        // Bound: each pass takes data of the request, which ends.
        loop {
            let whole = self.whole(&self.message)?;
            let missing = whole - self.message.len();
            if missing == 0 {
                // tonic copies the message, and the decoded statement its text out of the copy.
                self.call.receive(WAITING, whole - codec::HEADER_SIZE).await?;
                self.received += whole;
                return Ok(Some(Bytes::from(core::mem::take(&mut self.message))));
            }
            if !self.read_data().await? {
                return Err(Status::internal("Unexpected EOF decoding stream."));
            }
            let part = self.data.split_to(missing.min(self.data.len()));
            let (length, room) = (self.message.len() + part.len(), self.message.capacity());
            if length > room {
                let more = length.max(2 * room).min(whole) - room;
                self.call.receive(WAITING, more).await?;
                self.message.reserve_exact(room + more - self.message.len());
            }
            // reason: the credit is refused only once the connection has ended.
            self.body.flow_control().release_capacity(part.len()).unwrap_or(());
            self.message.extend_from_slice(&part);
        }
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
        let messages = stream::try_unfold(self, async |mut input| {
            Ok::<_, Status>(input.next().await?.map(|message| (message, input)))
        });
        // The prefix goes first, so that tonic makes room for the message before it copies it.
        Body::new(StreamBody::new(messages.map_ok(cut).try_flatten()))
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
    fn new(
        server: Server,
        first_request: Duration,
        budget: Arc<Budget>,
        inputs: Arc<Budget>,
        cors: Cors,
    ) -> Self {
        Self {
            service: FlightServiceServer::new(server.clone())
                .max_decoding_message_size(flight::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(flight::MAX_RESULT_BYTES),
            server,
            first_request,
            budget,
            inputs,
            cors,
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
        peer: &IpAddr,
    ) {
        let origin = self.cors.allow(request.headers().get(http::header::ORIGIN));
        if request.method() == http::Method::OPTIONS {
            // reason: the peer closed or reset the stream before the preflight reply went out.
            drop(respond.send_response(preflight_response(origin), true).ok());
            return;
        }
        let client = Some(client(peer, request.headers()));
        let web = request.headers().get(http::header::CONTENT_TYPE).is_some_and(|content| {
            [GRPC_WEB.as_bytes(), b"application/grpc-web"].contains(&content.as_bytes())
        });
        let budget = Arc::clone(&self.budget);
        let [received, held, reply] = [&self.inputs, &budget, &budget]
            .map(|budget| Memory::try_new(budget, 0).expect("a budget always holds no bytes"));
        let call = Arc::new(Call { request: [received, held], reply, client });
        let mut request = request.map(|body| {
            Input {
                body,
                data: Bytes::new(),
                message: Vec::new(),
                received: 0,
                call: Arc::clone(&call),
                first_request: self.first_request,
                deadline: Instant::now() + self.first_request,
            }
            .into_body()
        });
        let _ = request.extensions_mut().insert(Arc::clone(&call));
        let answer = self.answer(request);
        let admitted = async {
            match call.receive(WAITING, CALL_BYTES).await {
                Ok(()) => {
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
        if let Some(allowed) = origin {
            add_cors_headers(response.headers_mut(), allowed);
        }
        let (head, body) = response.into_parts();
        Answer { body, remaining: Bytes::new(), web, budget, call }
            .reply(http::Response::from_parts(head, ()), respond)
            .await;
    }

    /// Serves one connection. Drops happen in the order calls, HTTP/2 state, socket, place.
    async fn connection(
        self,
        places: Arc<Sockets>,
        mut place: sockets::Socket,
        peer: &IpAddr,
        mut io: TcpStream,
    ) {
        let mut sent = Sent::new(&self.budget);
        let clean = {
            let idle = places.register(peer);
            let quiescent = Quiescent::default();
            let budgets = [&self.inputs, &self.budget].map(Arc::clone);
            let held = budgets
                .each_ref()
                .map(|budget| budget.charge(0).expect("a budget always holds no bytes"));
            let received =
                Received { places, peer: *peer, budgets, held, frames: Frames::START, more: None };
            let handshake = http2_builder().handshake(Client {
                io: &mut io,
                sent: &mut sent,
                idle: &idle,
                quiescent: &quiescent,
                received,
            });
            let mut connection = tokio::select! {
                opened = handshake => match opened {
                    Ok(connection) => connection,
                    Err(_) => return,
                },
                () = place.expired() => return,
            };
            let pings = connection.ping_pong().expect("the pings are taken once");
            let mut silent = pin!(silent(pings));
            let mut calls = JoinSet::new();
            // Bound: each pass starts or ends one call of the connection.
            let graceful = loop {
                let parkable = if calls.is_empty() { Some(&idle) } else { None };
                tokio::select! {
                    // First, for it also writes what is left of the last answer.
                    biased;
                    accepted = accept_next(&mut connection, parkable, &quiescent) => {
                        match accepted {
                            Some(Ok((request, respond))) => {
                                place.requested();
                                let (requests, peer) = (self.clone(), *peer);
                                drop(calls.spawn(async move {
                                    requests.call(request, respond, &peer).await;
                                }));
                            }
                            Some(Err(_)) | None => break !idle.chosen(),
                        }
                    }
                    Some(_) = calls.join_next() => {}
                    () = idle.replaced() => break false,
                    () = place.expired() => break false,
                    () = &mut silent => break false,
                }
            };
            let _ = idle.resume();
            calls.shutdown().await;
            graceful
        };
        if clean {
            listener::clean_close(&io, sockets::KEEPALIVE_TIMEOUT).await;
        }
        drop(sent);
        drop(io);
        drop(place);
    }
}

fn http2_builder() -> h2::server::Builder {
    let streams = u32::try_from(STREAMS).expect("the HTTP/2 stream limit fits in u32");
    let window = u32::try_from(WINDOW).expect("the HTTP/2 window fits in u32");
    let headers = u32::try_from(HEADER_LIST).expect("the header list limit fits in u32");
    let mut builder = h2::server::Builder::new();
    let _ = builder
        .header_table_size(0)
        .max_concurrent_streams(streams)
        .initial_connection_window_size(window)
        .initial_window_size(window)
        .max_header_list_size(headers);
    builder
}

/// Serves Flight SQL on `listeners` with connections and memory of its own, as
/// [`serve_shared`] does with the process's.
pub async fn serve_serving(listeners: Vec<TcpListener>, server: Server, first_request: Duration) {
    let connections = usize::try_from(shukuzo_workers::budget::MOST_CONNECTIONS)
        .expect("the connection limit fits usize");
    let sockets = Arc::new(Sockets::new(connections, first_request));
    let [budget, inputs] = [MEMORY, MEMORY / 2]
        .map(|bytes| Arc::new(Budget::try_new(bytes).expect("the default memory is positive")));
    serve_shared(listeners, server, first_request, sockets, budget, inputs, Cors::Any).await;
}

/// Serves Flight SQL on `listeners` inside the serving process.
///
/// Each connection takes a place in `sockets` until it is closed, and starts a request within that
/// pool's timeout. Each stream has `first_request` to finish sending its request body. Request and
/// reply bytes are charged to `budget`, of which requests hold as much as `inputs` has, and a call
/// that either refuses ends with `RESOURCE_EXHAUSTED`.
/// Dropping `DoGet` drops its query, as does waiting for stream credit for
/// [`sockets::KEEPALIVE_TIMEOUT`].
pub async fn serve_shared(
    listeners: Vec<TcpListener>,
    server: Server,
    first_request: Duration,
    sockets: Arc<Sockets>,
    budget: Arc<Budget>,
    inputs: Arc<Budget>,
    cors: Cors,
) {
    let requests = Requests::new(server, first_request, budget, inputs, cors);
    let mut listeners = accepting(listeners);
    // Bound: each pass serves one accepted connection.
    while let Some((io, peer, place)) = accept(&mut listeners, &sockets).await {
        let (requests, places) = (requests.clone(), Arc::clone(&sockets));
        drop(tokio::spawn(async move { requests.connection(places, place, &peer, io).await }));
    }
}

/// The in-process Flight-lane tasks of [`loopback_server`], which end with it.
#[clippy::has_significant_drop]
pub struct LocalFlight(Vec<tokio::task::JoinHandle<()>>);

impl Drop for LocalFlight {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// Wires the production [`admitter`], the lanes of both sides and [`remote_server`] over
/// in-process Unix socketpairs in the current runtime, for integration tests and benchmarks.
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
    let stack_bytes = pool.stack_bytes();
    let admit = admitter(store, pool, reads, blocking);
    let mut sockets = Vec::new();
    let mut tasks = Vec::new();
    for _ in 0..flight_slots.max(1) {
        let (lane, node) = UnixStream::pair().expect("a socket pair for each loopback lane");
        sockets.push(lane);
        tasks.push(service::spawn_flight_lane(node, Arc::clone(&admit)));
    }
    let lanes = FlightLanes::try_new(sockets, None, Arc::new(|_| {}))
        .expect("the loopback has one lane or more");
    (remote_server(lanes, stack_bytes, metrics), LocalFlight(tasks))
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;
    use core::marker::PhantomData;
    use core::net::{IpAddr, Ipv4Addr};
    use core::pin::Pin;
    use core::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
    use core::task::Poll;
    use core::time::Duration;
    use std::alloc::System;
    use std::io::{ErrorKind, IoSlice, Read as _};
    use std::os::fd::AsFd as _;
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
    use parity_scale_codec::Encode as _;
    use prost::Message as _;
    use rustix::event::{PollFd, PollFlags};
    use shukuzo_node::boundary::flight::FlightLanes;
    use shukuzo_node::boundary::wire::{
        self, FlightEnding, FlightExecReply, FlightExit, WireError, WireRefusal,
    };
    use shukuzo_node::boundary::{self, BoundaryError};
    use shukuzo_node::listener::{self, Sent};
    use shukuzo_node::rpc::server::Cors;
    use shukuzo_node::sockets::{self, Sockets};
    use shukuzo_sql::boundary::{AnswerFrame, FlightFrame, QueryPayload, Task, Terminal};
    use shukuzo_sql::flight::{
        self, BlockTarget, Budget, Call, H256, Memory, Metrics, Server, StatementBackend as _,
    };
    use shukuzo_store::frame::{self, FrameError, Frames, Wire};
    use shukuzo_test_utils::allocations::{self, Counting, Hooked, Hooks};
    use substrate_prometheus_endpoint::Registry;
    use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
    use tonic::body::Body;
    use tonic::codegen::Service as _;
    use tonic::{Code, Request};

    use crate::flight::{Answer, Client, Exact, Part, Requests, remote_server};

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

    /// Serves requests that may hold all of `budget`.
    fn requests(server: Server, budget: &Arc<Budget>) -> Requests {
        let inputs = self::budget(budget.limit());
        Requests::new(server, sockets::FIRST_REQUEST, Arc::clone(budget), inputs, Cors::Any)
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
        let service = service.clone();
        let peer = IpAddr::from(Ipv4Addr::LOCALHOST);
        answering(far, move |request, respond| {
            let service = service.clone();
            async move { service.call(request, respond, &peer).await }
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
        [budget, inputs]: [&Arc<Budget>; 2],
    ) -> (Arc<Sockets>, tokio::task::JoinHandle<()>) {
        let places = Arc::new(Sockets::new(connections, sockets::FIRST_REQUEST));
        let serving = crate::flight::serve_shared(
            listeners,
            server,
            sockets::FIRST_REQUEST,
            Arc::clone(&places),
            Arc::clone(budget),
            Arc::clone(inputs),
            Cors::Any,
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

    fn send_answer(worker: &mut Wire, answer: &AnswerFrame) -> Result<(), FrameError> {
        worker.send_raw(&answer.encode(), flight::MAX_RESULT_BYTES)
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

    fn idle_server() -> (Server, Vec<UnixStream>) {
        let (lanes, nodes) = flight_lanes(1);
        (remote_server(lanes, flight::STACK_BYTES, None), nodes)
    }

    fn flight_lanes(slots: usize) -> (FlightLanes, Vec<UnixStream>) {
        let (lanes, nodes) = (0..slots).map(|_| UnixStream::pair().unwrap()).unzip();
        (FlightLanes::try_new(lanes, None, Arc::new(|_| {})).unwrap(), nodes)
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
        let (plain_server, _plain_server_nodes) = idle_server();
        let (served, _served_nodes) = idle_server();
        let mut plain = arrow_flight::flight_service_server::FlightServiceServer::new(plain_server);
        let service = requests(served, &budget(1 << 20));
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
        let (server, _nodes) = idle_server();
        let budget = budget(9 << 20);
        let service = requests(server, &budget);
        let stalled = client(&service).await;
        let partial = async |method| {
            let data = [&prefix(4 << 20)[..], &[0; (4 << 20) - 6]].concat();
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
    async fn a_message_cut_anywhere_is_charged_as_it_arrives() {
        let (server, _nodes) = idle_server();
        let budget = &budget(16 << 20);
        let service = requests(server, budget);
        let client = client(&service).await;
        let sent = message(&FlightData { app_metadata: vec![7; 100].into(), ..Default::default() });
        for size in [1, 4, 5, 6, sent.len()] {
            let (answer, mut stream) = send(&client, "DoPut", Bytes::new(), false).await;
            for chunk in sent.chunks(size) {
                stream.send_data(Bytes::copy_from_slice(chunk), false).unwrap();
            }
            stream.send_data(Bytes::new(), true).unwrap();
            let whole = answer.await.unwrap();
            let (answer, _stream) = send(&client, "DoPut", sent.clone(), true).await;
            assert_eq!(whole.headers(), answer.await.unwrap().headers());
        }
        let held = |bytes| {
            until("the bytes that arrived are charged", move || {
                budget.limit() - budget.remaining() == crate::flight::CALL_BYTES + bytes
            })
        };
        let peak_guard = allocations::peak(1 << 20);
        let (_answer, mut stream) =
            send(&client, "GetSchema", prefix(4 << 20).to_vec().into(), false).await;
        held(5).await;
        stream.send_data(vec![0; 1000].into(), false).unwrap();
        held(1005).await;
        let sent = Bytes::from_static(&[0, 255, 255, 255, 255]);
        let (oversized, _stream) = send(&client, "DoPut", sent, false).await;
        assert_eq!(oversized.await.unwrap().headers()["grpc-status"], "11");
        assert_eq!(peak_guard.bytes(), 0);

        // The messages of one request together may not pass the limit of one.
        let data = [&message(&FlightDescriptor::default())[..], &prefix(4 << 20)].concat();
        let (refused, _stream) = send(&client, "GetSchema", data.into(), false).await;
        assert_eq!(refused.await.unwrap().headers()["grpc-status"], "8");

        // A truncated prefix ends with an error before tonic can reserve its declared length.
        for truncated in [prefix(4 << 20).to_vec(), vec![0, 0, 63]] {
            let (ended, _stream) = send(&client, "GetSchema", truncated.into(), true).await;
            let ended = ended.await.unwrap();
            assert_eq!(ended.headers()["grpc-status"], "13");
            assert_eq!(peak_guard.bytes(), 0);
        }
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
    async fn queued_statements_keep_their_request_charged() {
        let (lanes, flight_servers) = flight_lanes(1);
        let server = remote_server(lanes, flight::STACK_BYTES, None);
        let budget = budget(1 << 20);
        let service = requests(server, &budget);
        let client = client(&service).await;
        let message = message(sql_descriptor("SELECT 1").get_ref());
        let call = crate::flight::CALL_BYTES + 2 * message.len() - 5;
        let held = |calls| budget.limit() - budget.remaining() == calls * call;
        let mut calls = Vec::new();
        for method in ["GetFlightInfo", "GetSchema"] {
            calls.push(send(&client, method, message.clone(), true).await);
            until("a waiting statement is charged", || held(calls.len())).await;
        }
        // The node never answers the statement that has the lane.
        drop(calls);
        until("a cancelled call releases its request", || held(0)).await;
        drop(flight_servers);
    }

    /// A worker that outlives a refused mapping words it itself, and only the pool knows why.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_mapping_reaches_the_client_with_the_figures_of_the_pool() {
        let (lanes, mut flight_servers) = flight_lanes(1);
        let node = Arc::new(flight_servers.remove(0));
        let serving = thread::spawn(move || {
            let mut frames = Frames::new(Arc::clone(&node), |sock| sock);
            let refusal = WireRefusal { held: 200, needed: 100, free: 50, budget: 1000 };
            for refusal in [None, None, Some(refusal), Some(refusal)] {
                let _ = boundary::read_request(&node, &mut Default::default()).unwrap().unwrap();
                let (worker_node, worker_serving) = UnixStream::pair().unwrap();
                let head = FlightExecReply { head: (1, H256::repeat_byte(1)), admitted: 1 };
                boundary::reply_flight_open(&mut frames, Ok((&head, worker_serving.as_fd())))
                    .unwrap();
                let mut worker = Wire::new(worker_node);
                let _ = read_task(worker.socket());
                let answer = AnswerFrame::End(Terminal::Refusal {
                    code: Code::Internal.into(),
                    message: String::from("cannot create module"),
                });
                send_answer(&mut worker, &answer).unwrap();
                drop(worker);
                let ending = FlightEnding { exit: FlightExit::Exited(0), refusal };
                boundary::reply_flight_ending(&mut frames, &ending).unwrap();
            }
        });
        let backend = crate::flight::BoundaryBackend {
            lanes: Arc::new(lanes),
            stack_bytes: flight::STACK_BYTES,
        };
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
    async fn waiting_statements_are_bounded_by_the_memory_they_hold() {
        let (lanes, flight_servers) = flight_lanes(1);
        let server = remote_server(lanes, flight::STACK_BYTES, None);
        let connections = 8;
        let methods = [
            ("DoGet", message(&sql_ticket("SELECT 1"))),
            ("GetFlightInfo", message(sql_descriptor("SELECT 1").get_ref())),
        ];
        let calls =
            methods.each_ref().map(|(_, sent)| crate::flight::CALL_BYTES + 2 * sent.len() - 5);
        let limit = connections / 2 * crate::flight::STREAMS * calls.iter().sum::<usize>()
            + connections * crate::flight::CONNECTION;
        let reserve = shukuzo_workers::budget::SMALL_RESERVE_BYTES;
        let [budget, inputs] = [2 * reserve, reserve]
            .map(|beside| shukuzo_node::rpc::server::root_budget(limit + beside).unwrap());
        let service = Requests::new(
            server.clone(),
            sockets::FIRST_REQUEST,
            Arc::clone(&budget),
            Arc::clone(&inputs),
            Cors::Any,
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // The server runs on this test's thread.
        let held = allocations::peak(1);
        let (_places, serving) = listening(vec![listener], server, connections, [&budget, &inputs]);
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
        let full = || inputs.remaining() < reserve + 2 * crate::flight::CALL_BYTES;
        until("every statement within the memory waits", full).await;
        let _rest = Memory::try_new(&inputs, inputs.remaining() - reserve).unwrap();
        let _piece = Memory::new_async(&budget, crate::flight::PIECE).await.unwrap();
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
    async fn a_connection_is_charged_what_it_keeps_of_its_requests() {
        // The path is one for HTTP/2 to remember.
        let headers =
            b"\x83\x86\x44\x01/\x01\x09localhost\x0f\x10\x10application/grpc\x00\x02te\x08trailers";
        let (server, _nodes) = idle_server();
        let limit = 16 << 20;
        let [budget, inputs] = [(); 2].map(|()| budget(limit));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // The server runs on this test's thread, and the client on another.
        let held = allocations::peak(1);
        let (_places, serving) = listening(vec![listener], server, 8, [&budget, &inputs]);
        let (answered, mut answers) = tokio::sync::mpsc::channel(1);
        let calls = async move {
            let mut client = open(address).await;
            // Pipeline unknown frames that double h2's BytesMut to 65,564 bytes before each
            // indexing HEADERS frame, then drain the pinned buffer so the next round allocates anew.
            let zeros = vec![0_u8; 16_384];
            for number in 0..130_u32 {
                let stream = 2 * number + 1;
                let mut burst = Vec::new();
                for len in [0_usize, 16_344, 16_376, 16_371, 16_384] {
                    push_http2_frame(&mut burst, 0x10, 0, 0, zeros.get(..len).unwrap());
                }
                push_http2_frame(&mut burst, 1, 4, stream, headers);
                push_http2_frame(&mut burst, 0, 1, stream, &[]);
                for _ in 0..4 {
                    push_http2_frame(&mut burst, 0x10, 0, 0, zeros.get(..8_183).unwrap());
                }
                push_http2_frame(&mut burst, 6, 0, 0, &[0; 8]);
                client.write_all(&burst).await.unwrap();
                let (mut got_reply, mut got_pong) = (false, false);
                while !(got_reply && got_pong) {
                    let kind = read_http2_frame(&mut client).await.unwrap().0;
                    got_reply |= kind == 1;
                    got_pong |= kind == 6;
                }
                if answered.send(()).await.is_err() {
                    break;
                }
            }
        };
        let client = thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(calls);
        });
        let mut most = 0;
        while answers.recv().await.is_some() {
            let live = usize::try_from(held.live()).unwrap();
            for account in [&budget, &inputs] {
                let charged = limit - account.remaining();
                assert!(live <= charged, "{live} bytes are live, and {charged} are charged");
                assert!(charged <= crate::flight::CONNECTION + crate::flight::HEADERS);
            }
            most = most.max(live);
        }
        assert!(most > 4 << 20, "{most} bytes were live at most");
        client.join().unwrap();
        until("closing the connection releases its charge", || {
            budget.remaining() == limit && inputs.remaining() == limit
        })
        .await;

        // A cooperating client acknowledges header_table_size(0) and keeps only CONNECTION.
        let cooperating = connect(tokio::net::TcpStream::connect(address).await.unwrap()).await;
        let payload = message(&Empty {});
        for _ in 0..200 {
            let (answer, _stream) = send(&cooperating, "ListActions", payload.clone(), true).await;
            let (_, trailers) = read(answer.await.unwrap().into_body()).await;
            assert_eq!(trailers.unwrap()["grpc-status"], "0");
        }
        until("cooperating client keeps only CONNECTION", || {
            limit - budget.remaining() == crate::flight::CONNECTION
                && limit - inputs.remaining() == crate::flight::CONNECTION
        })
        .await;
        drop(cooperating);
        serving.abort();
        let _ = serving.await;
    }

    #[tokio::test]
    async fn connection_memory_evicts_idle_flight_and_survives_grower_refusal() {
        // When budgets are full of idle Flight connections, a new connection evicts one to fit.
        {
            let (server, _nodes) = idle_server();
            let limit = 2 * crate::flight::CONNECTION;
            let [budget, inputs] = [(); 2].map(|()| budget(limit));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (_places, serving) = listening(vec![listener], server, 8, [&budget, &inputs]);
            let mut idle_a = open(address).await;
            ping(&mut idle_a).await;
            let mut idle_b = open(address).await;
            ping(&mut idle_b).await;
            let mut newcomer = open(address).await;
            ping(&mut newcomer).await;
            // reason: the node resets the evicted idle connection.
            drop(idle_a.read_to_end(&mut Vec::new()).await);
            drop((idle_b, newcomer));
            serving.abort();
            let _ = serving.await;
        }

        // A grower refusal while held <= SMALL_RESERVE_BYTES does not kill an active connection.
        let (server, _nodes) = idle_server();
        let limit = 32 << 20;
        let reserve = shukuzo_workers::budget::SMALL_RESERVE_BYTES;
        let root = Arc::new(
            Budget::with_account(
                limit,
                move |bytes| {
                    if bytes <= reserve { Ok(()) } else { Err(flight::MemoryError::Exhausted) }
                },
                |_bytes| {},
            )
            .unwrap()
            .with_grower()
            .with_small(shukuzo_node::rpc::server::small_reserve())
            .unwrap(),
        );
        let grower = thread::spawn({
            let root = Arc::clone(&root);
            move || root.drive_grower(|_target| false)
        });
        let inputs = shukuzo_node::rpc::server::root_budget(limit).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (_places, serving) = listening(vec![listener], server, 8, [&root, &inputs]);
        let mut raw = open(address).await;
        ping(&mut raw).await;
        write_http2_frame(&mut raw, 8, 0, 0, &65_536_u32.to_be_bytes()).await;
        ping(&mut raw).await;
        drop(raw);
        let client = connect(tokio::net::TcpStream::connect(address).await.unwrap()).await;
        let (answer, _stream) = send(&client, "ListActions", message(&Empty {}), true).await;
        assert_eq!(answer.await.unwrap().headers()["grpc-status"], "8");
        drop(client);
        root.stop_grower();
        grower.join().unwrap();
        serving.abort();
        let _ = serving.await;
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
        let serving = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .on_thread_start(|| SERVING.set(true))
            .enable_all()
            .build()
            .unwrap();
        let (server, flight_servers) = {
            let _guard = serving.enter();
            let (lanes, nodes) = flight_lanes(calls);
            (remote_server(lanes, flight::STACK_BYTES, None), nodes)
        };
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
                        let head = FlightExecReply { head: (1, H256::repeat_byte(1)), admitted: 1 };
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
                        let mut worker = Wire::new(worker_node);
                        let task = frame::read_request::<Task>(
                            worker.socket(),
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
                            if send_answer(&mut worker, answer).is_err() {
                                break;
                            }
                        }
                        let ending = FlightEnding { exit: FlightExit::Exited(0), refusal: None };
                        let _ = boundary::reply_flight_ending(&mut frames, &ending);
                    }
                })
            })
            .collect();

        let budget = budget(limit);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let accepting = {
            let _guard = serving.enter();
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            listening(vec![listener], server, calls, [&budget, &self::budget(limit)]).1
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
        let (server, _nodes) = idle_server();
        let mut listeners = Vec::new();
        let mut addresses = Vec::new();
        for _ in 0..2 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            addresses.push(listener.local_addr().unwrap());
            listeners.push(listener);
        }
        let limit = 1 << 20;
        let budget = budget(limit);
        let inputs = self::budget(limit);
        let (places, serving) = listening(listeners, server, 1, [&budget, &inputs]);
        let free = || places.available() == 1;
        // A connection without a call makes room for another, while a partial HEADERS frame or an
        // active call does not.
        let mut idle = open(addresses[0]).await;
        ping(&mut idle).await;
        let mut first = open(addresses[1]).await;
        ping(&mut first).await;
        // reason: the node may reset the connection that it ends.
        drop(idle.read_to_end(&mut Vec::new()).await);
        // Send PING + the first half of a HEADERS frame in one write; receiving PONG proves the
        // server read the partial HEADERS frame and must not re-park or evict the connection.
        let doget = headers("DoGet");
        let mut partial_frame = Vec::new();
        push_http2_frame(&mut partial_frame, 1, 4, 1, &doget);
        let mut with_ping = Vec::new();
        push_http2_frame(&mut with_ping, 6, 0, 0, &[0; 8]);
        with_ping.extend_from_slice(partial_frame.get(..12).unwrap());
        first.write_all(&with_ping).await.unwrap();
        while read_http2_frame(&mut first).await.unwrap().0 != 6 {}
        let mut intruder = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
        assert!(!matches!(intruder.read(&mut [0]).await, Ok(1..)));
        first.write_all(partial_frame.get(12..).unwrap()).await.unwrap();
        ping(&mut first).await;
        let mut second = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
        assert!(!matches!(second.read(&mut [0]).await, Ok(1..)));

        // A client reads why its connection ended; HTTP/2 state drops before clean_close finishes,
        // and clean_close does not stall an arrival on a parked idle mark.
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
        until("HTTP/2 charges release before clean_close finishes", || {
            budget.remaining() == limit && inputs.remaining() == limit
        })
        .await;
        let mut during_close = tokio::net::TcpStream::connect(addresses[1]).await.unwrap();
        let rejected = tokio::time::timeout(Duration::from_secs(1), during_close.read(&mut [0]))
            .await
            .expect("clean_close must not stall eviction");
        assert!(!matches!(rejected, Ok(1..)));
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
        let (lanes, flight_servers) = flight_lanes(1);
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

            // 3. Preempted + 4-figure WireRefusal -> retried up to PREEMPTION_RETRIES preserving
            // `admitted`, then surfaces Unavailable with all attempts counted, also when the worker
            // ended before its task came.
            for (case_admitted, alive) in [(41, true), (42, false)] {
                for attempt in 0..=crate::flight::PREEMPTION_RETRIES {
                    let Some(wire::Request::FlightExec(exec)) =
                        boundary::read_request(&socket, &mut Default::default()).unwrap()
                    else {
                        panic!("expected Preempted FlightExec");
                    };
                    assert_eq!(
                        exec.admitted,
                        if attempt == 0 { None } else { Some(case_admitted) }
                    );
                    let (worker_node, worker_serving) = UnixStream::pair().unwrap();
                    if !alive {
                        worker_node.shutdown(std::net::Shutdown::Both).unwrap();
                    }
                    boundary::reply_flight_open(
                        &mut frames,
                        Ok((
                            &FlightExecReply {
                                head: (10, H256::repeat_byte(0x10)),
                                admitted: case_admitted,
                            },
                            worker_serving.as_fd(),
                        )),
                    )
                    .unwrap();
                    assert_eq!(read_task(&worker_node).is_some(), alive);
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
                }
            }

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
                    &FlightExecReply { head: (11, H256::repeat_byte(0x11)), admitted: 11 },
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
                    &FlightExecReply { head: (12, H256::repeat_byte(0x12)), admitted: 12 },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            let mut worker = Wire::new(worker_node);
            assert!(matches!(read_task(worker.socket()), Some(Task::Describe { query: _ })));
            drop(worker_serving);
            send_answer(&mut worker, &AnswerFrame::End(Terminal::Schema(vec![1, 2, 3]))).unwrap();
            drop(worker);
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
                    &FlightExecReply { head: (12, H256::repeat_byte(0x12)), admitted: 13 },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            let mut worker = Wire::new(worker_node);
            assert!(matches!(read_task(worker.socket()), Some(Task::Execute { query: _ })));
            drop(worker_serving);
            send_answer(
                &mut worker,
                &AnswerFrame::FlightData(FlightFrame::from_flight_data(&FlightData {
                    data_header: Bytes::from_static(b"hdr"),
                    data_body: Bytes::from_static(b"body"),
                    ..Default::default()
                })),
            )
            .unwrap();
            send_answer(
                &mut worker,
                &AnswerFrame::End(Terminal::Cost { blocks: 3, bytes: 4096, peak: Some(8192) }),
            )
            .unwrap();
            drop(worker);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
            )
            .unwrap();
        });

        let registry = Registry::new();
        let metrics = Metrics::register(&registry).unwrap();
        let server = remote_server(lanes, flight::STACK_BYTES, Some(metrics));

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
        until("cancel prefix reaches node before Reply 1", || {
            cancelled_before_reply_one.load(Ordering::SeqCst) == 1
        })
        .await;

        // 3. Preempted + 4-figure WireRefusal -> Unavailable after exhausting retries, counting
        // every preemption attempt in `shukuzo_sql_preemptions_total`.
        for _ in [true, false] {
            let preempted = server.get_schema(sql_descriptor("SELECT 3")).await.unwrap_err();
            assert_eq!(preempted.code(), Code::Unavailable);
            assert!(preempted.message().contains("preempted"), "{preempted}");
            for figure in [
                (128_u64 << 20).to_string(),
                (256_u64 << 20).to_string(),
                (32_u64 << 20).to_string(),
                (1_u64 << 30).to_string(),
            ] {
                assert!(preempted.message().contains(&figure), "{preempted}");
            }
        }
        let preemptions = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_sql_preemptions_total")
            .unwrap()
            .get_metric()[0]
            .get_counter()
            .get_value();
        assert_eq!(preemptions as u64, 2 * (crate::flight::PREEMPTION_RETRIES as u64 + 1));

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
    async fn waiting_clients_release_semaphore_on_disconnect_without_opening_flight() {
        let (lanes, flight_servers) = flight_lanes(1);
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

        let server = remote_server(lanes, flight::STACK_BYTES, None);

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
        let (lanes, flight_servers) = flight_lanes(1);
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
                    &FlightExecReply { head: (1, H256::repeat_byte(0x01)), admitted: 1 },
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

        let server = remote_server(lanes, flight::STACK_BYTES, None);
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
        until("drop after Reply 1 sends cancel prefix", || cancelled.load(Ordering::SeqCst) == 1)
            .await;
        let follow_up = server.get_schema(sql_descriptor("SELECT 2")).await.unwrap_err();
        assert_eq!(follow_up.code(), Code::FailedPrecondition);
        node_thread.join().unwrap();
    }

    #[tokio::test]
    async fn preemption_retries_only_before_first_frame_and_counts_every_preemption() {
        let (lanes, flight_servers) = flight_lanes(1);
        let flight_socket = flight_servers.into_iter().next().unwrap();

        let node_thread = thread::spawn(move || {
            let socket = Arc::new(flight_socket);
            let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);

            // 1. DoGet preempted twice before its first frame, then succeeds on attempt 3 with its
            // original `admitted` preserved.
            for attempt in 0..3 {
                let Some(wire::Request::FlightExec(exec)) =
                    boundary::read_request(&socket, &mut Default::default()).unwrap()
                else {
                    panic!("expected DoGet FlightExec");
                };
                assert_eq!(exec.admitted, if attempt == 0 { None } else { Some(55) });
                let (worker_node, worker_serving) = UnixStream::pair().unwrap();
                boundary::reply_flight_open(
                    &mut frames,
                    Ok((
                        &FlightExecReply { head: (2, H256::repeat_byte(0x02)), admitted: 55 },
                        worker_serving.as_fd(),
                    )),
                )
                .unwrap();
                let mut worker = Wire::new(worker_node);
                assert!(matches!(read_task(worker.socket()), Some(Task::Execute { query: _ })));
                drop(worker_serving);
                if attempt < 2 {
                    drop(worker);
                    boundary::reply_flight_ending(
                        &mut frames,
                        &FlightEnding { exit: FlightExit::Preempted, refusal: None },
                    )
                    .unwrap();
                } else {
                    send_answer(
                        &mut worker,
                        &AnswerFrame::FlightData(FlightFrame::from_flight_data(&FlightData {
                            data_header: Bytes::from_static(b"ok"),
                            data_body: Bytes::from_static(b"rows"),
                            ..Default::default()
                        })),
                    )
                    .unwrap();
                    send_answer(&mut worker, &AnswerFrame::End(Terminal::Done)).unwrap();
                    drop(worker);
                    boundary::reply_flight_ending(
                        &mut frames,
                        &FlightEnding { exit: FlightExit::Exited(0), refusal: None },
                    )
                    .unwrap();
                }
            }

            // 2. DoGet preempted AFTER its first frame must NOT retry and must surface Unavailable.
            let Some(wire::Request::FlightExec(exec)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected mid-stream DoGet FlightExec");
            };
            assert_eq!(exec.admitted, None);
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (3, H256::repeat_byte(0x03)), admitted: 56 },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            let mut worker = Wire::new(worker_node);
            assert!(matches!(read_task(worker.socket()), Some(Task::Execute { query: _ })));
            drop(worker_serving);
            send_answer(
                &mut worker,
                &AnswerFrame::FlightData(FlightFrame::from_flight_data(&FlightData {
                    data_header: Bytes::from_static(b"first"),
                    data_body: Bytes::from_static(b"chunk"),
                    ..Default::default()
                })),
            )
            .unwrap();
            drop(worker);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding { exit: FlightExit::Preempted, refusal: None },
            )
            .unwrap();

            // 3. Terminal::Refusal followed by serving preemption keeps the worker's own status
            // instead of misreporting `query memory exhausted`, and still counts the preemption.
            let Some(wire::Request::FlightExec(_)) =
                boundary::read_request(&socket, &mut Default::default()).unwrap()
            else {
                panic!("expected refusal-then-preempted FlightExec");
            };
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            boundary::reply_flight_open(
                &mut frames,
                Ok((
                    &FlightExecReply { head: (4, H256::repeat_byte(0x04)), admitted: 57 },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            let mut worker = Wire::new(worker_node);
            assert!(matches!(read_task(worker.socket()), Some(Task::Describe { query: _ })));
            drop(worker_serving);
            send_answer(
                &mut worker,
                &AnswerFrame::End(Terminal::Refusal {
                    code: Code::InvalidArgument.into(),
                    message: String::from("bad syntax"),
                }),
            )
            .unwrap();
            drop(worker);
            boundary::reply_flight_ending(
                &mut frames,
                &FlightEnding {
                    exit: FlightExit::Preempted,
                    refusal: Some(WireRefusal { held: 100, needed: 50, free: 10, budget: 1000 }),
                },
            )
            .unwrap();
            assert!(boundary::read_request(&socket, &mut Default::default()).unwrap().is_none());
        });

        let registry = Registry::new();
        let metrics = Metrics::register(&registry).unwrap();
        let server = remote_server(lanes, flight::STACK_BYTES, Some(metrics));

        let mut ok_stream =
            server.do_get(Request::new(sql_ticket("SELECT 1"))).await.unwrap().into_inner();
        let frame = ok_stream.next().await.unwrap().unwrap();
        assert_eq!(frame.data_header.as_ref(), b"ok");
        assert!(ok_stream.next().await.is_none());

        let mut cut_stream =
            server.do_get(Request::new(sql_ticket("SELECT 2"))).await.unwrap().into_inner();
        let first = cut_stream.next().await.unwrap().unwrap();
        assert_eq!(first.data_header.as_ref(), b"first");
        let failure = cut_stream.next().await.unwrap().unwrap_err();
        assert_eq!(failure.code(), Code::Unavailable);

        let syntax = server.get_schema(sql_descriptor("SELECT BAD")).await.unwrap_err();
        assert_eq!(syntax.code(), Code::InvalidArgument);
        assert_eq!(syntax.message(), "bad syntax");

        drop(server);
        node_thread.join().unwrap();
        let preemptions = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_sql_preemptions_total")
            .unwrap()
            .get_metric()[0]
            .get_counter()
            .get_value();
        assert_eq!(preemptions as u64, 4);
    }

    #[tokio::test]
    async fn cancelling_do_get_mid_stream_sends_cancel_and_reuses_slot() {
        let (lanes, flight_servers) = flight_lanes(1);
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
                    &FlightExecReply { head: (2, H256::repeat_byte(0x02)), admitted: 2 },
                    worker_serving.as_fd(),
                )),
            )
            .unwrap();
            let mut worker = Wire::new(worker_node);
            assert!(matches!(read_task(worker.socket()), Some(Task::Execute { query: _ })));
            drop(worker_serving);
            send_answer(
                &mut worker,
                &AnswerFrame::FlightData(FlightFrame::from_flight_data(&FlightData {
                    data_header: Bytes::from_static(b"part1"),
                    data_body: Bytes::from_static(b"rows"),
                    ..Default::default()
                })),
            )
            .unwrap();

            let mut cancel = [0_u8; 4];
            (&*socket).read_exact(&mut cancel).unwrap();
            assert_eq!(cancel, boundary::FLIGHT_CANCEL_PREFIX);
            let _ = cancelled_flag.fetch_add(1, Ordering::SeqCst);
            drop(worker);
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

        let server = remote_server(lanes, flight::STACK_BYTES, None);
        {
            let mut stream =
                server.do_get(Request::new(sql_ticket("SELECT 1"))).await.unwrap().into_inner();
            let first = stream.next().await.unwrap().unwrap();
            assert_eq!(first.data_header.as_ref(), b"part1");
        }
        until("mid-stream drop sends cancel prefix", || cancelled.load(Ordering::SeqCst) == 1)
            .await;
        let follow_up = server.get_schema(sql_descriptor("SELECT 2")).await.unwrap_err();
        assert_eq!(follow_up.code(), Code::FailedPrecondition);
        node_thread.join().unwrap();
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
        let error =
            match admit(wire::FlightExecRequest { head: None, admitted: None }, cancel_rx).await {
                Ok(_) => panic!("closed pool must not admit a statement"),
                Err(error) => error,
            };
        let status = crate::flight::boundary_error_status(BoundaryError::Remote(error));
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        assert!(status.message().contains("closed"), "{status}");
    }

    fn push_http2_frame(output: &mut Vec<u8>, kind: u8, flags: u8, stream: u32, bytes: &[u8]) {
        let [_, l0, l1, l2] = u32::try_from(bytes.len()).unwrap().to_be_bytes();
        let [s0, s1, s2, s3] = stream.to_be_bytes();
        output.extend_from_slice(&[l0, l1, l2, kind, flags, s0, s1, s2, s3]);
        output.extend_from_slice(bytes);
    }

    async fn write_http2_frame(
        socket: &mut tokio::net::TcpStream,
        kind: u8,
        flags: u8,
        stream: u32,
        bytes: &[u8],
    ) {
        let mut frame = Vec::with_capacity(9 + bytes.len());
        push_http2_frame(&mut frame, kind, flags, stream, bytes);
        socket.write_all(&frame).await.unwrap();
    }

    /// Waits until the node has read all that was sent before.
    async fn ping(socket: &mut tokio::net::TcpStream) {
        write_http2_frame(socket, 6, 0, 0, &[0; 8]).await;
        while read_http2_frame(socket).await.unwrap().0 != 6 {}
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
        socket.set_nodelay(true).unwrap();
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

        let (server, _nodes) = idle_server();
        let service = requests(server, &budget);
        let client = client(&service).await;
        let (answer, _stream) = send(&client, "ListActions", message(&Empty {}), true).await;
        until("the call triggers the background grower", grown).await;
        until("its message triggers the background grower", grown).await;
        assert!(!answer.await.unwrap().headers().contains_key("grpc-status"));
    }

    #[tokio::test]
    async fn an_idle_connection_releases_its_send_charge_after_acknowledgement() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(1 << 20).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(8).unwrap();
        let address = listener.local_addr().unwrap();
        let (peer, accepted) =
            tokio::join!(tokio::net::TcpStream::connect(address), listener.accept());
        let (mut peer, (mut io, _)) = (peer.unwrap(), accepted.unwrap());
        let total = 16 << 20;
        let budget = budget(total);
        let mut sent = Sent::new(&budget);
        let places = Arc::new(Sockets::new(1, Duration::from_secs(10)));
        let peer_ip = IpAddr::from(Ipv4Addr::LOCALHOST);
        let idle = places.register(&peer_ip);
        let quiescent = crate::flight::Quiescent::default();
        let recv_budget = self::budget(total);
        let recv_budgets = [Arc::clone(&recv_budget), recv_budget];
        let held = recv_budgets.each_ref().map(|item| item.charge(0).unwrap());
        let mut client = Client {
            io: &mut io,
            sent: &mut sent,
            idle: &idle,
            quiescent: &quiescent,
            received: crate::flight::Received {
                places,
                peer: peer_ip,
                budgets: recv_budgets,
                held,
                frames: crate::flight::Frames::START,
                more: None,
            },
        };
        let chunk = vec![0_u8; listener::SOCKET_BUFFER_BYTES];
        let wrote = Cell::new(0_usize);
        let mut charged = false;
        let mut scratch = [0_u8; 64];

        // Fill past the planned send buffer in HTTP/2's order: poll_read, then write and flush.
        while !charged {
            let step = core::future::poll_fn(|context| {
                let mut buffer = ReadBuf::new(&mut scratch);
                let _ = Pin::new(&mut client).poll_read(context, &mut buffer);
                let slices = [IoSlice::new(&chunk)];
                match Pin::new(&mut client).poll_write_vectored(context, &slices) {
                    Poll::Ready(Ok(bytes)) => {
                        wrote.set(wrote.get() + bytes);
                        let _ = Pin::new(&mut client).poll_flush(context);
                        Poll::Ready(true)
                    }
                    Poll::Pending => Poll::Ready(false),
                    Poll::Ready(Err(error)) => panic!("{error}"),
                }
            })
            .await;
            if !step {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            charged = budget.remaining() < total;
        }

        // One last write/flush arms the timer without polling poll_read afterward; the peer drains
        // and stays quiet, so only the timer armed during write/flush can wake this task.
        let mut armed = false;
        let settled = core::future::poll_fn(|context| {
            if !armed {
                let slices = [IoSlice::new(&chunk)];
                if let Poll::Ready(Ok(bytes)) =
                    Pin::new(&mut client).poll_write_vectored(context, &slices)
                {
                    wrote.set(wrote.get() + bytes);
                }
                let _ = Pin::new(&mut client).poll_flush(context);
                armed = true;
                return Poll::Pending;
            }
            let mut buffer = ReadBuf::new(&mut scratch);
            let _ = Pin::new(&mut client).poll_read(context, &mut buffer);
            if budget.remaining() == total { Poll::Ready(()) } else { Poll::Pending }
        });
        tokio::pin!(settled);
        assert!(futures::poll!(settled.as_mut()).is_pending());
        let mut received = vec![0_u8; wrote.get()];
        let _ = peer.read_exact(&mut received).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), settled).await.expect(
            "the write/flush timer must wake an idle connection to release its send charge",
        );
        drop(peer);
    }

    #[tokio::test]
    async fn preflight_answers_without_call_budget() {
        let listed = Cors::try_new(Some(&[String::from("https://allowed.example")])).unwrap();
        // Preflight succeeds with no worker and a budget holding only `CONNECTION` (`CALL_BYTES`
        // cannot be admitted).
        let (lanes, _servers) = flight_lanes(1);
        let server = remote_server(lanes, flight::STACK_BYTES, None);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let [total, inputs] = [crate::flight::CONNECTION, crate::flight::CONNECTION].map(budget);
        let places = Arc::new(Sockets::new(4, sockets::FIRST_REQUEST));
        let serving = tokio::spawn(crate::flight::serve_shared(
            vec![listener],
            server,
            sockets::FIRST_REQUEST,
            places,
            total,
            inputs,
            listed,
        ));
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let (mut send, connection) = h2::client::handshake(stream).await.unwrap();
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let request = http::Request::builder()
            .method(http::Method::OPTIONS)
            .uri("/arrow.flight.protocol.FlightService/DoGet")
            .header(http::header::ORIGIN, "https://allowed.example")
            .body(())
            .unwrap();
        let (reply, _) = send.send_request(request, true).unwrap();
        let reply = reply.await.unwrap();
        assert_eq!(reply.status(), http::StatusCode::NO_CONTENT);
        assert_eq!(
            reply.headers()[http::header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "https://allowed.example"
        );
        drop(send);
        driver.abort();
        serving.abort();
    }
}
