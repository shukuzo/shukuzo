//! The Arrow Flight SQL service over a store and worker pool.

use core::pin::Pin;
use std::io;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::sync::Arc;

use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::{
    ActionCreatePreparedStatementResult, Any, Command, CommandStatementQuery,
    DoPutPreparedStatementResult, ProstMessageExt as _, TicketStatementQuery,
};
use arrow_flight::{
    Action, ActionType, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, Criteria,
    Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures::{Stream, TryStreamExt as _, stream};
use prost::Message as _;
use prost::bytes::{Buf as _, Bytes};
use shukuzo_core::block::Block;
use shukuzo_core::memory::Charge;
use shukuzo_store::{Store, StoreError};
pub use shukuzo_workers::pool::Refusal;
pub use sp_core::H256;
use sp_runtime::generic::BlockId;
pub use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{Counter, Histogram, Opts, PrometheusError, Registry, U64};
use tokio::sync::mpsc;
use tonic::metadata::{KeyRef, MetadataValue};
use tonic::{Code, Request, Response, Status, Streaming};

use crate::boundary::{self, Delivered, Publication, QueryPayload, ReadGate, Task, Terminal};
use crate::error;
use crate::session::control::Cost;

#[cfg(test)]
pub(crate) mod tests;

/// Initial writable memory floor per admitted worker statement.
pub const QUERY_BYTES: usize = 64 << 20;
/// Main stack limit per worker process, calibrated on x86-64 production builds.
pub const STACK_BYTES: usize = 32 << 20;
/// Largest Flight request message, ticket, or prepared statement handle.
pub const MAX_MESSAGE_BYTES: usize = 4 << 20;
/// Largest single Flight result message forwarded from a worker.
pub const MAX_RESULT_BYTES: usize = 8 << 20;

/// Key identifying the store's latest finalized declaration set for zygote reuse.
pub type DeclarationKey = Option<(u64, [Option<u32>; 2])>;

/// Computes the current finalized declaration key for `store`.
pub fn declaration_key(store: &Arc<Store>) -> Result<DeclarationKey, StoreError> {
    let view = store.read_view();
    let Some((number, _)) = view.head() else { return Ok(None) };
    view.declaration_key(number).map(Some)
}

/// Serves zygote declaration sockets for a [`Store`] on the node's blocking read pool.
#[derive(Debug)]
pub struct DeclarationLoader {
    store: Arc<Store>,
    reads: ReadGate,
    blocking: tokio::runtime::Handle,
}

impl DeclarationLoader {
    /// Creates a declaration loader for `store` gated by `reads` on `blocking`.
    pub const fn new(store: Arc<Store>, reads: ReadGate, blocking: tokio::runtime::Handle) -> Self {
        Self { store, reads, blocking }
    }

    /// Opens a fresh declaration socket pair for a zygote and serves the node end.
    pub fn load(&self, _key: &DeclarationKey) -> io::Result<UnixStream> {
        let (node, zygote) = UnixStream::pair()?;
        let store = Arc::clone(&self.store);
        let reads = self.reads.clone();
        drop(self.blocking.spawn_blocking(move || {
            let (Ok(()) | Err(_)) = boundary::serve_declaration(node, &store, reads);
        }));
        Ok(zygote)
    }
}

/// The served statements and Flight calls, timed in the registry the node's configuration holds,
/// as the store times its operations (`shukuzo_store::metrics`).
#[derive(Debug)]
pub struct Metrics {
    statement: Histogram,
    get_flight_info: Histogram,
    get_schema: Histogram,
    do_get: Histogram,
    do_put: Histogram,
    do_action: Histogram,
    list_actions: Histogram,
    stack_refusals: Counter<U64>,
}

impl Metrics {
    /// Registers the statement, Flight call, and worker stack refusal metrics in `registry`.
    pub fn register(registry: &Registry) -> Result<Self, PrometheusError> {
        let calls = shukuzo_store::metrics::histograms(
            registry,
            "shukuzo_flight_call_seconds",
            "Time of each Flight call served, a DoGet until its stream ends",
            "call",
        )?;
        let stack_refusals = Counter::with_opts(Opts::new(
            "shukuzo_sql_stack_refusals_total",
            "Statements refused after hitting the worker stack guard page",
        ))?;
        registry.register(Box::new(stack_refusals.clone()))?;
        Ok(Self {
            statement: shukuzo_store::metrics::histogram(
                registry,
                "shukuzo_sql_statement_seconds",
                "Time of each served SQL statement, from its call until its result stream ends",
            )?,
            get_flight_info: calls.with_label_values(&["get_flight_info"]),
            get_schema: calls.with_label_values(&["get_schema"]),
            do_get: calls.with_label_values(&["do_get"]),
            do_put: calls.with_label_values(&["do_put"]),
            do_action: calls.with_label_values(&["do_action"]),
            list_actions: calls.with_label_values(&["list_actions"]),
            stack_refusals,
        })
    }
}

/// Block selector carried in `shukuzo-at` metadata and Flight tickets.
pub type BlockTarget = BlockId<Block>;

/// Boxed future returning one single-reply statement's terminal frame and selected head hash.
pub type SingleFuture = Pin<Box<dyn Future<Output = Result<(Terminal, H256), Status>> + Send>>;

/// Boxed stream delivering `FlightData` messages for one `DoGet` statement.
pub type DataStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;

/// Executes Flight SQL statements either against a local worker pool or across the serving boundary.
pub trait StatementBackend: Send + Sync {
    /// Runs one single-reply statement (`Prepare` or `Describe`) and returns its terminal answer and head hash.
    fn run_single_with_head(
        &self,
        at: Option<&BlockId<Block>>,
        task: Task,
        metrics: Option<Arc<Metrics>>,
    ) -> SingleFuture;

    /// Starts one streaming statement (`Execute`) and returns its `FlightData` stream.
    fn execute(
        &self,
        at: Option<&BlockId<Block>>,
        query: QueryPayload,
        metrics: Option<Arc<Metrics>>,
        timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    ) -> DataStream;
}

/// The Flight SQL service: answers SQL and prepared statements over a local or remote backend.
#[derive(Clone)]
pub struct Server {
    inner: Arc<Inner>,
}

struct Inner {
    backend: Arc<dyn StatementBackend>,
    metrics: Option<Arc<Metrics>>,
}

struct LocalBackend {
    store: Arc<Store>,
    pool: shukuzo_workers::pool::Pool<DeclarationKey>,
    reads: ReadGate,
    blocking: tokio::runtime::Handle,
}

impl core::fmt::Debug for Server {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Server").finish_non_exhaustive()
    }
}

impl Server {
    /// Serves Flight SQL over `store` using workers acquired from `pool` and store reads gated by
    /// `reads` on `blocking`.
    pub fn new(
        store: Arc<Store>,
        pool: shukuzo_workers::pool::Pool<DeclarationKey>,
        reads: ReadGate,
        blocking: tokio::runtime::Handle,
        metrics: Option<Metrics>,
    ) -> Self {
        Self::from_backend(Arc::new(LocalBackend { store, pool, reads, blocking }), metrics)
    }

    /// Serves Flight SQL over a pluggable [`StatementBackend`] (such as the serving child's
    /// boundary Flight transport).
    pub fn from_backend(backend: Arc<dyn StatementBackend>, metrics: Option<Metrics>) -> Self {
        Self { inner: Arc::new(Inner { backend, metrics: metrics.map(Arc::new) }) }
    }

    fn timer(&self, operation: fn(&Metrics) -> &Histogram) -> Option<HistogramTimer> {
        self.inner.metrics.as_deref().map(|metrics| operation(metrics).start_timer())
    }

    async fn create_statement(&self, request: &Request<Action>) -> Result<Vec<u8>, Status> {
        let at = at(request.metadata())?;
        let Command::ActionCreatePreparedStatementRequest(statement) =
            command(&request.get_ref().body)?
        else {
            return Err(Status::invalid_argument("expected CreatePreparedStatement request"));
        };
        read_only(statement.transaction_id.as_ref())?;
        let sql = statement.query;
        let terminal =
            self.inner.run_single(at.as_ref(), Task::Prepare { sql: sql.clone() }).await?;
        let Terminal::Prepared { dataset, parameters } = terminal else {
            return Err(Status::internal("unexpected worker answer for CreatePreparedStatement"));
        };
        let handle = statement_handle(sql, &[]);
        let body = ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle.clone(),
            dataset_schema: Bytes::from(dataset),
            parameter_schema: Bytes::from(parameters),
        }
        .as_any()
        .encode_to_vec();
        if tonic::codec::HEADER_SIZE + field_len(body.len()) > MAX_MESSAGE_BYTES
            || ticket_byte_len(handle.len()) > MAX_MESSAGE_BYTES
        {
            return Err(request_too_large());
        }
        Ok(body)
    }
}

impl Inner {
    async fn run_single(
        &self,
        at: Option<&BlockId<Block>>,
        task: Task,
    ) -> Result<Terminal, Status> {
        let (terminal, _) =
            self.backend.run_single_with_head(at, task, self.metrics.clone()).await?;
        Ok(terminal)
    }
}

impl LocalBackend {
    async fn capture(
        &self,
        at: Option<&BlockId<Block>>,
        socket: &Arc<shukuzo_workers::pool::Request>,
    ) -> Result<Publication, Status> {
        let store = Arc::clone(&self.store);
        let reads = self.reads.clone();
        let target = at.copied();
        let forms = boundary::forms_for(&store, socket, shukuzo_workers::pool::Request::socket);
        let captured = self
            .blocking
            .spawn_blocking(move || {
                Publication::capture(store.read_view(), target.as_ref(), forms, reads)
            })
            .await
            .map_err(|error| Status::internal(format!("{error}")))?
            .map_err(|error| Status::from(error::wording(&error.into_error())))?;
        let Some(captured) = captured else {
            return Err(Status::failed_precondition("store has no committed finalized head"));
        };
        Ok(captured)
    }
}

impl StatementBackend for LocalBackend {
    fn run_single_with_head(
        &self,
        at: Option<&BlockId<Block>>,
        task: Task,
        metrics: Option<Arc<Metrics>>,
    ) -> SingleFuture {
        let store = Arc::clone(&self.store);
        let pool = self.pool.clone();
        let reads = self.reads.clone();
        let blocking = self.blocking.clone();
        let at = at.copied();
        Box::pin(async move {
            let backend = Self { store, pool, reads, blocking };
            let Some(call) = backend.pool.acquire().await else {
                return Err(Status::unavailable("query worker pool is closed"));
            };
            let publication = backend.capture(at.as_ref(), &call.request).await?;
            let head = publication.head_hash();
            let (tx, mut rx) = mpsc::channel(1);
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
            let socket = Arc::clone(&call.request);
            drop(backend.blocking.spawn_blocking(move || {
                let (Ok(()) | Err(_)) = boundary::serve_call(
                    socket,
                    shukuzo_workers::pool::Request::socket,
                    publication,
                    &task,
                    &tx,
                    &ready_rx,
                );
            }));
            let received = rx.recv().await;
            drop(ready_tx);
            match received {
                Some(Delivered::End(Terminal::Refusal { code, message })) => {
                    Err(Status::new(Code::from_i32(code), message))
                }
                Some(Delivered::End(terminal)) => Ok((terminal, head)),
                Some(Delivered::FlightData { data: _, charge: _ }) => {
                    Err(Status::internal("unexpected FlightData frame on metadata call"))
                }
                None => {
                    let ending = call.status.await.ok();
                    Err(ending_status(
                        ending.as_ref(),
                        backend.pool.stack_bytes(),
                        metrics.as_deref(),
                    ))
                }
            }
        })
    }

    fn execute(
        &self,
        at: Option<&BlockId<Block>>,
        query: QueryPayload,
        metrics: Option<Arc<Metrics>>,
        timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    ) -> DataStream {
        let store = Arc::clone(&self.store);
        let pool = self.pool.clone();
        let reads = self.reads.clone();
        let blocking = self.blocking.clone();
        let at = at.copied();
        let stream = stream::once(async move {
            let backend = Self { store, pool, reads, blocking };
            let Some(call) = backend.pool.acquire().await else {
                return Err(Status::unavailable("query worker pool is closed"));
            };
            let publication = backend.capture(at.as_ref(), &call.request).await?;
            let (tx, rx) = mpsc::channel(1);
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
            let socket = Arc::clone(&call.request);
            let task = Task::Execute { query };
            drop(backend.blocking.spawn_blocking(move || {
                let (Ok(()) | Err(_)) = boundary::serve_call(
                    socket,
                    shukuzo_workers::pool::Request::socket,
                    publication,
                    &task,
                    &tx,
                    &ready_rx,
                );
            }));
            let active = ActiveStream {
                rx,
                ready: ready_tx,
                held: None,
                status: Some(call.status),
                stack_bytes: backend.pool.stack_bytes(),
                metrics,
                timers,
                done: false,
            };
            Ok::<_, Status>(stream::unfold(active, ActiveStream::next_item))
        })
        .try_flatten();
        Box::pin(stream)
    }
}

fn memory_status(reason: &str, refusal: Option<&Refusal>) -> Status {
    match refusal {
        Some(Refusal { asked_bytes, limit_bytes, free_bytes, query_memory }) => {
            Status::resource_exhausted(format!(
                "{reason}: asked {asked_bytes} bytes, limit {limit_bytes} bytes, \
                 free {free_bytes} bytes, budget {query_memory} bytes"
            ))
        }
        None => Status::resource_exhausted(reason),
    }
}

/// Formats a worker memory exhaustion refusal with its four-figure ledger.
pub fn allocation_status(refusal: Option<&Refusal>) -> Status {
    memory_status("query memory exhausted", refusal)
}

/// Formats a worker memory preemption refusal with its four-figure ledger.
pub fn preempted_status(refusal: Option<&Refusal>) -> Status {
    memory_status("query preempted for serving memory", refusal)
}

/// Maps a worker POSIX exit code and optional refusal ledger to its Flight gRPC status.
pub fn exited_status(
    code: i32,
    refusal: Option<&Refusal>,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
) -> Status {
    if code == shukuzo_allocator::EXIT_ALLOCATION {
        return allocation_status(refusal);
    }
    if code == shukuzo_workers::zygote::EXIT_STACK {
        if let Some(metrics) = metrics {
            metrics.stack_refusals.inc();
        }
        return match stack_bytes {
            Some(limit) => Status::invalid_argument(format!(
                "statement exceeded the {limit}-byte stack limit \
                 (caused by deep nesting or a long chain of operators)"
            )),
            None => Status::invalid_argument(
                "statement exceeded the thread stack limit \
                 (caused by deep nesting or a long chain of operators)",
            ),
        };
    }
    Status::internal(format!("query worker exited abnormally (exit status: {code})"))
}

/// Maps a worker POSIX signal termination to its Flight gRPC status.
pub fn signaled_status(signal: i32) -> Status {
    Status::internal(format!("query worker exited abnormally (signal: {signal})"))
}

/// Maps an unknown worker stop to its Flight gRPC status.
pub fn stopped_status() -> Status {
    Status::internal("query worker terminated without exit status")
}

/// Maps a worker's kernel wait status and node ledger to the exact Flight gRPC status.
fn ending_status(
    ending: Option<&shukuzo_workers::pool::Ending>,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
) -> Status {
    let Some(shukuzo_workers::pool::Ending { status, refusal, preempted }) = ending else {
        return stopped_status();
    };
    if *preempted {
        return preempted_status(refusal.as_ref());
    }
    if let Some(code) = status.code() {
        return exited_status(code, refusal.as_ref(), stack_bytes, metrics);
    }
    match status.signal() {
        Some(signal) => signaled_status(signal),
        None => stopped_status(),
    }
}

/// Formats one boundary [`boundary::Failure`] into its canonical gRPC [`Status`].
pub fn failure_status(error: boundary::Failure) -> Status {
    Status::from(error::wording(&error.into_error()))
}

/// Builds the final `OK` gRPC status carrying the `shukuzo-cost` trailer.
pub fn trailers_status(blocks: u64, bytes: u64, peak: Option<u64>) -> Status {
    trailers(&Cost { blocks, bytes, peak })
}

fn query(request: &Request<FlightDescriptor>) -> Result<QueryPayload, Status> {
    let command = command(&request.get_ref().cmd)?;
    if let Command::CommandPreparedStatementQuery(prepared) = command {
        let (sql, parameters) = prepared_query(prepared.prepared_statement_handle)?;
        return Ok(QueryPayload::Sql { sql, parameters: Vec::from(parameters.as_ref()) });
    }
    statement(command, &Bytes::new(), &request.get_ref().cmd)
}

fn statement(command: Command, row: &Bytes, raw: &[u8]) -> Result<QueryPayload, Status> {
    if let Command::CommandStatementQuery(statement) = command {
        read_only(statement.transaction_id.as_ref())?;
        return Ok(QueryPayload::Sql { sql: statement.query, parameters: Vec::from(row.as_ref()) });
    }
    if !row.is_empty() {
        return Err(Status::invalid_argument("expected a result ticket"));
    }
    Ok(QueryPayload::Discovery(Vec::from(raw)))
}

fn parse_payload(mut bytes: Bytes) -> Result<QueryPayload, Status> {
    let length = prost::decode_length_delimiter(&mut bytes).map_err(|error| invalid(&error))?;
    if bytes.len() < length {
        return Err(Status::invalid_argument("truncated command payload"));
    }
    let raw = bytes.split_to(length);
    let any = Any::decode(raw.as_ref()).map_err(|error| invalid(&error))?;
    let command = Command::try_from(any).map_err(|error| invalid(&error))?;
    statement(command, &bytes, raw.as_ref())
}

fn prepared_query(handle: Bytes) -> Result<(String, Bytes), Status> {
    match parse_payload(handle)? {
        QueryPayload::Sql { sql, parameters } => Ok((sql, Bytes::from(parameters))),
        QueryPayload::Discovery(_) => {
            Err(Status::invalid_argument("expected a prepared statement handle"))
        }
    }
}

const HASH_PREFIX_LEN: usize = 1 + size_of::<H256>();

fn encoded(hash: Option<&H256>, command: &[u8], row: &[u8]) -> Vec<u8> {
    let prefix = if hash.is_some() { HASH_PREFIX_LEN } else { 0 };
    let mut bytes = Vec::with_capacity(
        prefix + prost::length_delimiter_len(command.len()) + command.len() + row.len(),
    );
    if let Some(hash) = hash {
        bytes.push(
            u8::try_from(hash.as_bytes().len()).expect("a block hash fits in one byte of length"),
        );
        bytes.extend_from_slice(hash.as_bytes());
    }
    prost::encode_length_delimiter(command.len(), &mut bytes)
        .expect("a Vec grows to fit its input");
    bytes.extend_from_slice(command);
    bytes.extend_from_slice(row);
    bytes
}

fn statement_handle(sql: String, row: &[u8]) -> Bytes {
    let request =
        CommandStatementQuery { query: sql, transaction_id: None }.as_any().encode_to_vec();
    Bytes::from(encoded(None, &request, row))
}

fn field_len(bytes: usize) -> usize {
    if bytes == 0 { 0 } else { 1 + prost::length_delimiter_len(bytes) + bytes }
}

fn ticket_byte_len(payload_len: usize) -> usize {
    let statement_handle = HASH_PREFIX_LEN + payload_len;
    let ticket_query = field_len(statement_handle);
    let type_url = TicketStatementQuery::default().as_any().type_url.len();
    let any = field_len(type_url) + field_len(ticket_query);
    tonic::codec::HEADER_SIZE + field_len(any)
}

/// The same limit applies to a received request and the ticket issued for a later request.
pub fn request_too_large() -> Status {
    Status::resource_exhausted(format!("Flight request exceeds {MAX_MESSAGE_BYTES} bytes."))
}

/// A length-prefixed block hash followed by a delimited command and its optional bound row.
fn ticket(hash: &H256, query: &QueryPayload, command: &Bytes) -> Result<Ticket, Status> {
    let bytes = match query {
        QueryPayload::Sql { sql, parameters } => {
            let request = CommandStatementQuery { query: sql.clone(), transaction_id: None }
                .as_any()
                .encode_to_vec();
            encoded(Some(hash), &request, parameters)
        }
        QueryPayload::Discovery(_) => encoded(Some(hash), command, &[]),
    };
    let result = TicketStatementQuery { statement_handle: Bytes::from(bytes) };
    let ticket = Ticket::new(result.as_any().encode_to_vec());
    if tonic::codec::HEADER_SIZE + ticket.encoded_len() > MAX_MESSAGE_BYTES {
        return Err(request_too_large());
    }
    Ok(ticket)
}

fn fetch(request: &Ticket) -> Result<(Option<BlockId<Block>>, QueryPayload), Status> {
    let Command::TicketStatementQuery(ticket) = command(&request.ticket)? else {
        return Err(Status::invalid_argument("expected a result ticket"));
    };
    let mut bytes = ticket.statement_handle;
    let Some((&length, rest)) = bytes.split_first() else {
        return Err(Status::invalid_argument("expected a result ticket"));
    };
    let at = match length {
        0 => None,
        32 => {
            let Some((hash, _)) = rest.split_first_chunk::<32>() else {
                return Err(Status::invalid_argument("expected a result ticket"));
            };
            Some(BlockId::Hash(H256::from(*hash)))
        }
        _ => return Err(Status::invalid_argument("expected a result ticket")),
    };
    bytes.advance(1 + usize::from(length));
    Ok((at, parse_payload(bytes)?))
}

/// Only the IPC messages belong to the undecoded binding forwarded to the worker.
fn binding(mut schema: FlightData, mut row: FlightData) -> Bytes {
    schema.flight_descriptor = None;
    schema.app_metadata = Bytes::new();
    row.flight_descriptor = None;
    row.app_metadata = Bytes::new();
    let mut bytes = schema.encode_length_delimited_to_vec();
    bytes.reserve_exact(row.encoded_len() + prost::length_delimiter_len(row.encoded_len()));
    row.encode_length_delimited(&mut bytes).expect("a Vec grows to fit its input");
    Bytes::from(bytes)
}

struct ActiveStream {
    rx: mpsc::Receiver<Delivered>,
    ready: std::sync::mpsc::SyncSender<()>,
    held: Option<Charge>,
    status: Option<tokio::sync::oneshot::Receiver<shukuzo_workers::pool::Ending>>,
    stack_bytes: Option<usize>,
    metrics: Option<Arc<Metrics>>,
    #[expect(dead_code, reason = "timers record duration when the active stream drops")]
    timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    done: bool,
}

impl ActiveStream {
    async fn next_item(mut self) -> Option<(Result<FlightData, Status>, Self)> {
        if self.held.take().is_some() {
            // reason: a closed receiver means the blocking reader already stopped.
            self.ready.try_send(()).unwrap_or(());
        }
        if self.done {
            return None;
        }
        match self.rx.recv().await {
            Some(Delivered::FlightData { data, charge }) => {
                self.held = Some(charge);
                Some((Ok(*data), self))
            }
            Some(Delivered::End(Terminal::Cost { blocks, bytes, peak })) => {
                self.done = true;
                Some((Err(trailers(&Cost { blocks, bytes, peak })), self))
            }
            Some(Delivered::End(Terminal::Done)) => None,
            Some(Delivered::End(Terminal::Refusal { code, message })) => {
                self.done = true;
                Some((Err(Status::new(Code::from_i32(code), message)), self))
            }
            Some(Delivered::End(_)) => {
                self.done = true;
                Some((Err(Status::internal("unexpected terminal frame on DoGet")), self))
            }
            None => {
                self.done = true;
                let ending = match self.status.take() {
                    Some(receiver) => receiver.await.ok(),
                    None => None,
                };
                let status =
                    ending_status(ending.as_ref(), self.stack_bytes, self.metrics.as_deref());
                Some((Err(status), self))
            }
        }
    }
}

#[tonic::async_trait]
impl FlightService for Server {
    type HandshakeStream = Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>;
    type ListFlightsStream = Pin<Box<dyn Stream<Item = Result<FlightInfo, Status>> + Send>>;
    type DoGetStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;
    type DoPutStream = Pin<Box<dyn Stream<Item = Result<PutResult, Status>> + Send>>;
    type DoExchangeStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;
    type DoActionStream = Pin<Box<dyn Stream<Item = Result<arrow_flight::Result, Status>> + Send>>;
    type ListActionsStream = Pin<Box<dyn Stream<Item = Result<ActionType, Status>> + Send>>;

    // plainstyle-allow(accessor-prefix): the method name is `FlightService`'s own.
    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.get_flight_info);
        let at = at(request.metadata())?;
        descriptor(request.get_ref())?;
        let query = query(&request)?;
        let descriptor = request.into_inner();
        let (terminal, head) = self
            .inner
            .backend
            .run_single_with_head(
                at.as_ref(),
                Task::Describe { query: query.clone() },
                self.inner.metrics.clone(),
            )
            .await?;
        let Terminal::Schema(schema) = terminal else {
            return Err(Status::internal("unexpected worker answer for GetFlightInfo"));
        };
        let ticket = ticket(&head, &query, &descriptor.cmd)?;
        let mut info = FlightInfo::new();
        info.schema = Bytes::from(schema);
        Ok(Response::new(
            info.with_descriptor(descriptor)
                .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
                .with_ordered(true),
        ))
    }

    // plainstyle-allow(accessor-prefix): the method name is `FlightService`'s own.
    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.get_schema);
        let at = at(request.metadata())?;
        descriptor(request.get_ref())?;
        let query = query(&request)?;
        let terminal = self.inner.run_single(at.as_ref(), Task::Describe { query }).await?;
        let Terminal::Schema(schema) = terminal else {
            return Err(Status::internal("unexpected worker answer for GetSchema"));
        };
        Ok(Response::new(SchemaResult { schema: Bytes::from(schema) }))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let call_timer = self.timer(|metrics| &metrics.do_get);
        let (at, query) = fetch(request.get_ref())?;
        let statement_timer = if matches!(query, QueryPayload::Sql { sql: _, parameters: _ }) {
            self.timer(|metrics| &metrics.statement)
        } else {
            None
        };
        let stream = self.inner.backend.execute(
            at.as_ref(),
            query,
            self.inner.metrics.clone(),
            (call_timer, statement_timer),
        );
        Ok(Response::new(stream))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.do_put);
        let mut input = request.into_inner();
        let Some(mut first) = input.message().await? else {
            return Err(Status::invalid_argument("parameter stream is empty"));
        };
        let first_bytes = first.encoded_len();
        let Some(descriptor) = first.flight_descriptor.take() else {
            return Err(Status::invalid_argument("parameter stream has no descriptor"));
        };
        self::descriptor(&descriptor)?;
        let Command::CommandPreparedStatementQuery(statement) = command(&descriptor.cmd)? else {
            return Err(Status::unimplemented("only prepared parameter binding accepts DoPut"));
        };
        let (sql, _) = prepared_query(statement.prepared_statement_handle)?;
        let Some(row) = input.message().await? else {
            return Err(Status::invalid_argument("parameters require one Arrow row"));
        };
        if first_bytes.saturating_add(row.encoded_len()) > MAX_MESSAGE_BYTES {
            return Err(request_too_large());
        }
        if input.message().await?.is_some() {
            return Err(Status::invalid_argument(
                "parameters require exactly one Arrow row in one batch",
            ));
        }
        let handle = statement_handle(sql, &binding(first, row));
        let result = PutResult {
            app_metadata: Bytes::from(
                DoPutPreparedStatementResult { prepared_statement_handle: Some(handle.clone()) }
                    .encode_to_vec(),
            ),
        };
        if tonic::codec::HEADER_SIZE + result.encoded_len() > MAX_MESSAGE_BYTES
            || ticket_byte_len(handle.len()) > MAX_MESSAGE_BYTES
        {
            return Err(request_too_large());
        }
        Ok(Response::new(Box::pin(stream::once(async move { Ok(result) }))))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.do_action);
        let action = request.get_ref();
        // plainstyle-allow(raw-identifier): `type` is the field name of the generated `Action`.
        let body = match action.r#type.as_str() {
            "CreatePreparedStatement" => Some(self.create_statement(&request).await?),
            "ClosePreparedStatement" => {
                let Command::ActionClosePreparedStatementRequest(_) = command(&action.body)? else {
                    return Err(Status::invalid_argument(
                        "expected ClosePreparedStatement request",
                    ));
                };
                None
            }
            "CancelFlightInfo" => {
                let _ = CancelFlightInfoRequest::decode(action.body.clone())
                    .map_err(|error| invalid(&error))?;
                Some(CancelFlightInfoResult::new(CancelStatus::NotCancellable).encode_to_vec())
            }
            _ => return Err(Status::unimplemented("unsupported Flight action")),
        };
        Ok(Response::new(Box::pin(stream::iter(
            body.into_iter().map(|body| Ok(arrow_flight::Result::new(body))),
        ))))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.list_actions);
        Ok(Response::new(Box::pin(stream::iter(
            [
                ("CreatePreparedStatement", "Prepare one read-only SQL statement"),
                ("ClosePreparedStatement", "Drop a prepared statement"),
                ("CancelFlightInfo", "Tickets keep no result. Cancel DoGet by dropping its stream"),
            ]
            .into_iter()
            .map(|(name, description)| {
                Ok(ActionType {
                    // plainstyle-allow(raw-identifier): `type` is the field name of the generated `ActionType`.
                    r#type: String::from(name),
                    description: String::from(description),
                })
            }),
        ))))
    }

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::from(error::Refusal::login()))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("This node does not implement ListFlights."))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("This node does not implement PollFlightInfo."))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("read-only Flight SQL does not accept DoExchange"))
    }
}

/// A command descriptor carries no path.
fn descriptor(descriptor: &FlightDescriptor) -> Result<(), Status> {
    // plainstyle-allow(raw-identifier): `type` is the field name of the generated `FlightDescriptor`.
    if descriptor.r#type != i32::from(DescriptorType::Cmd) || !descriptor.path.is_empty() {
        return Err(Status::invalid_argument("Flight SQL requires a command descriptor"));
    }
    Ok(())
}

/// Refuses a transaction; read-only Flight SQL has none.
fn read_only<T>(transaction: Option<&T>) -> Result<(), Status> {
    match transaction {
        Some(_) => Err(Status::from(error::Refusal::transaction())),
        None => Ok(()),
    }
}

fn command(bytes: &Bytes) -> Result<Command, Status> {
    let any = Any::decode(bytes.clone()).map_err(|error| invalid(&error))?;
    Command::try_from(any).map_err(|error| invalid(&error))
}

fn invalid(error: &dyn core::fmt::Display) -> Status {
    Status::invalid_argument(format!("{error}"))
}

const COST: &str = "shukuzo-cost";

/// Tonic sends a stream's final `Err(status)` as trailers, including for OK.
fn trailers(cost: &Cost) -> Status {
    let Cost { blocks, bytes, peak } = cost;
    let json = serde_json::to_vec(&(blocks, bytes, peak))
        .expect("unsigned integers and null are JSON values");
    let mut status = Status::ok("");
    let _ = status.metadata_mut().insert(
        COST,
        MetadataValue::try_from(Bytes::from(json))
            .expect("a JSON array of unsigned integers or null is printable ASCII"),
    );
    status
}

/// Reads the SQL trailer's JSON array of blocks read, bytes fetched and peak bytes held.
pub fn cost_line(trailers: Option<&tonic::metadata::MetadataMap>) -> Result<String, FlightError> {
    let Some(metadata) = trailers.and_then(|values| values.get(COST)) else {
        return Err(FlightError::protocol("missing shukuzo-cost trailer"));
    };
    let (blocks, bytes, peak) = serde_json::from_slice(metadata.as_encoded_bytes())
        .map_err(|error| FlightError::protocol(format!("invalid statement cost: {error}")))?;
    let cost = Cost { blocks, bytes, peak };
    Ok(format!("{cost}"))
}

/// The block a query or discovery request's `shukuzo-at` metadata names, the latest when absent.
/// An unsupported `shukuzo-` name is refused before running the statement, naming the smallest.
fn at(metadata: &tonic::metadata::MetadataMap) -> Result<Option<BlockId<Block>>, Status> {
    let unsupported = metadata
        .keys()
        .map(|key| match key {
            KeyRef::Ascii(key) => key.as_str(),
            KeyRef::Binary(key) => key.as_str(),
        })
        .filter(|name| name.starts_with("shukuzo-") && *name != "shukuzo-at")
        .min();
    if let Some(name) = unsupported {
        return Err(Status::from(error::Refusal::header(name)));
    }
    let Some(value) = metadata.get("shukuzo-at") else { return Ok(None) };
    let value = value.to_str().map_err(|error| Status::invalid_argument(format!("{error}")))?;
    let Some(at) = shukuzo_core::identifier::block_id(value) else {
        return Err(Status::invalid_argument(
            "shukuzo-at requires a UInt32 number or 0x-prefixed 32-byte hash",
        ));
    };
    Ok(Some(at))
}
