//! The Arrow Flight SQL service over a store and worker pool.

use core::net::IpAddr;
use core::pin::Pin;
use std::io;
use std::sync::Arc;

use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::{
    ActionCancelQueryResult, ActionCreatePreparedStatementResult, Any, Command,
    CommandStatementQuery, DoPutPreparedStatementResult, ProstMessageExt as _,
    TicketStatementQuery,
};
use arrow_flight::{
    Action, ActionType, CancelFlightInfoResult, CancelStatus, Criteria, Empty, FlightData,
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, PollInfo,
    PutResult, SchemaResult, Ticket,
};
use bytes::{Buf as _, Bytes};
use futures::{Stream, stream};
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use prost::Message as _;
use shukuzo_core::block::Block;
pub use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::frame::{self, FrameError};
use shukuzo_store::{Store, StoreError};
pub use shukuzo_workers::pool::Refusal;
pub use sp_core::H256;
use sp_runtime::generic::BlockId;
pub use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{Counter, Histogram, Opts, PrometheusError, Registry, U64};
use tokio::io::{AsyncReadExt as _, BufReader};
use tokio::net::UnixStream;
use tonic::metadata::{KeyRef, MetadataValue};
use tonic::{Request, Response, Status, Streaming};

use crate::boundary::{self, AnswerFrame, Failure, QueryPayload, ReadGate, Task, Terminal};
use crate::error;
use crate::session::control::Cost;

#[cfg(test)]
pub(crate) mod tests;

/// Initial writable memory floor per admitted worker statement.
pub const QUERY_BYTES: usize = 24 << 20;
/// Main stack limit per worker process, calibrated on x86-64 production builds.
pub const STACK_BYTES: usize = 32 << 20;
/// Largest Flight request message, ticket, or prepared statement handle.
pub const MAX_MESSAGE_BYTES: usize = 4 << 20;
/// Largest single Flight result message forwarded from a worker.
pub const MAX_RESULT_BYTES: usize = 8 << 20;
/// The read buffer of a statement's worker, in which its small frames arrive together.
const ANSWER_BYTES: usize = 4 << 10;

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
    ///
    /// The zygote of no `key` starts without the declarations, and waits for no compile.
    pub fn load(&self, key: &DeclarationKey) -> io::Result<std::os::unix::net::UnixStream> {
        let (node, zygote) = std::os::unix::net::UnixStream::pair()?;
        let store = Arc::clone(&self.store);
        let reads = key.map(|_| self.reads.clone());
        let blocking = self.blocking.clone();
        drop(tokio::spawn(async move {
            let (Ok(()) | Err(_)) =
                boundary::serve_declaration(node, &store, reads, blocking).await;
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
    preemptions: Counter<U64>,
}

impl Metrics {
    /// Registers the statement, Flight call, worker stack refusal, and preemption metrics in
    /// `registry`.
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
        let preemptions = Counter::with_opts(Opts::new(
            "shukuzo_sql_preemptions_total",
            "Statement preemptions for serving memory, including internal retries",
        ))?;
        registry.register(Box::new(preemptions.clone()))?;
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
            preemptions,
        })
    }

    /// Records one statement preemption for serving memory, including internal retries.
    pub fn record_preemption(&self) {
        self.preemptions.inc();
    }
}

/// Block selector carried in `shukuzo-at` metadata and Flight tickets.
pub type BlockTarget = BlockId<Block>;

/// Boxed future returning one single-reply statement's terminal frame and selected head hash.
pub type SingleFuture = Pin<Box<dyn Future<Output = Result<(Terminal, H256), Status>> + Send>>;

/// Boxed stream delivering `FlightData` messages for one `DoGet` statement.
pub type DataStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>;

/// The memory of one call's request, reply or piece of a reply, released when it drops.
///
/// The default is charged to no budget, for a [`Server`] called without a connection.
#[derive(Debug, Default)]
pub struct Memory(Mutex<Charge>);

impl Memory {
    /// Charges `bytes` to `budget` without blocking on an external preempting grant.
    pub fn try_new(budget: &Arc<Budget>, bytes: usize) -> Result<Self, Status> {
        budget
            .try_charge(bytes)
            .map(|charge| Self(Mutex::new(charge)))
            .map_err(|error| used(&error))
    }

    /// Charges `bytes` to `budget`, awaiting the background grower if installed instead of
    /// blocking the current thread on an external preempting grant.
    pub async fn new_async(budget: &Arc<Budget>, bytes: usize) -> Result<Self, Status> {
        Self::charge_async(budget, 0, bytes).await.map(|charge| Self(Mutex::new(charge)))
    }

    /// Changes what is charged to `bytes`, awaiting the background grower if installed instead of
    /// blocking the current thread on an external preempting grant.
    pub async fn resize_async(&self, bytes: usize) -> Result<(), Status> {
        let (budget, own, extra) = {
            let mut charge = self.0.lock();
            let own = charge.bytes();
            if bytes <= own {
                charge.shrink(own - bytes);
                return Ok(());
            }
            let extra = bytes - own;
            let Some(budget) = charge.budget().cloned() else {
                charge.try_grow(extra).map_err(|error| used(&error))?;
                return Ok(());
            };
            (budget, own, extra)
        };
        let added = Self::charge_async(&budget, own, extra).await?;
        let mut charge = self.0.lock();
        charge.absorb(added);
        let held = charge.bytes();
        if held > bytes {
            charge.shrink(held - bytes);
        }
        Ok(())
    }

    /// Charges `bytes` more from `budget` for an owner of `own` bytes, awaiting the background
    /// grower if installed.
    async fn charge_async(
        budget: &Arc<Budget>,
        own: usize,
        bytes: usize,
    ) -> Result<Charge, Status> {
        budget.charge_async_for(own, bytes).await.map_err(|error| used(&error))
    }
}

fn used(error: &MemoryError) -> Status {
    Status::resource_exhausted(format!("Flight memory is in use: {error}."))
}

/// What a connection attaches to one of its calls.
#[derive(Debug, Default)]
pub struct Call {
    /// The bytes of the request, and what the call holds beside its messages, in the account of
    /// all requests and in the process's.
    pub request: [Memory; 2],
    /// The bytes of the reply.
    pub reply: Memory,
    /// The address whose calls share the workers with those of other addresses.
    pub client: Option<IpAddr>,
}

impl Call {
    /// Charges `bytes` more of the request for an owner of `own` bytes.
    pub async fn receive(&self, own: usize, bytes: usize) -> Result<(), Status> {
        for account in &self.request {
            let Some(budget) = account.0.lock().budget().cloned() else { continue };
            let added = Memory::charge_async(&budget, own, bytes).await?;
            account.0.lock().absorb(added);
        }
        Ok(())
    }
}

fn call(extensions: &tonic::Extensions) -> Arc<Call> {
    match extensions.get::<Arc<Call>>() {
        Some(call) => Arc::clone(call),
        None => Arc::default(),
    }
}

/// The answers of one statement's worker, each charged to the call's reply before it is read.
#[derive(Debug)]
pub struct Answers {
    worker: BufReader<UnixStream>,
    call: Arc<Call>,
    /// The largest encoded message. The encoder keeps a buffer of up to twice its size.
    largest: usize,
}

impl Answers {
    /// Reads what `worker` answers into the reply of `call`.
    pub fn new(worker: UnixStream, call: Arc<Call>) -> Self {
        Self { worker: BufReader::with_capacity(ANSWER_BYTES, worker), call, largest: 0 }
    }

    /// Sends the worker its task.
    pub async fn send(&mut self, task: &Task) -> Result<(), Failure> {
        let encoded = task.encode();
        self.charge(encoded.len()).await?;
        let worker = self.worker.get_mut();
        Ok(frame::write_request_async(worker, &encoded, boundary::MAX_TASK_FRAME_BYTES).await?)
    }

    /// Reads the next answer, `Failure::Closed` once the worker has closed. The last message must
    /// have been encoded and its bytes taken.
    pub async fn read(&mut self) -> Result<AnswerFrame, Failure> {
        let kept = 2 * self.largest;
        // The wait for a worker holds no more than the encoder does.
        self.charge(kept).await?;
        let len = frame::read_request_len_async(&mut self.worker, boundary::MAX_ANSWER_FRAME_BYTES)
            .await?
            .ok_or(Failure::Closed)?;
        // The bytes, and what is decoded from them.
        self.charge(kept + 2 * len).await?;
        let mut bytes = vec![0; len];
        let _ = self.worker.read_exact(&mut bytes).await.map_err(FrameError::from_io)?;
        Ok(frame::decode_reply(&bytes)?)
    }

    /// Charges what encoding `data` takes beside it.
    pub async fn encoding(&mut self, data: &FlightData) -> Result<(), Failure> {
        let bytes = tonic::codec::HEADER_SIZE + data.encoded_len();
        self.largest = self.largest.max(bytes);
        self.charge(2 * (self.largest + bytes)).await
    }

    async fn charge(&self, bytes: usize) -> Result<(), Failure> {
        self.call.reply.resize_async(bytes).await.map_err(|status| Failure::Status {
            code: i32::from(status.code()),
            message: String::from(status.message()),
        })
    }
}

/// Executes Flight SQL statements either against a local worker pool or across the serving boundary.
pub trait StatementBackend: Send + Sync {
    /// Runs one single-reply statement (`Prepare` or `Describe`) and returns its terminal answer
    /// and head hash. `call` still holds the answer's bytes.
    fn run_single_with_head(
        &self,
        at: Option<&BlockId<Block>>,
        task: Task,
        call: Arc<Call>,
        metrics: Option<Arc<Metrics>>,
    ) -> SingleFuture;

    /// Starts one streaming statement (`Execute`) and returns its `FlightData` stream. `call`
    /// holds each message until the next is polled.
    fn execute(
        &self,
        at: Option<&BlockId<Block>>,
        query: QueryPayload,
        call: Arc<Call>,
        metrics: Option<Arc<Metrics>>,
        timers: (Option<HistogramTimer>, Option<HistogramTimer>),
    ) -> DataStream;
}

/// The Flight SQL service: answers SQL and prepared statements over a local or remote backend.
#[derive(Clone)]
pub struct Server {
    backend: Arc<dyn StatementBackend>,
    metrics: Option<Arc<Metrics>>,
}

impl core::fmt::Debug for Server {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Server").finish_non_exhaustive()
    }
}

impl Server {
    /// Serves Flight SQL over one [`StatementBackend`] (the serving child's boundary transport).
    pub fn from_backend(backend: Arc<dyn StatementBackend>, metrics: Option<Metrics>) -> Self {
        Self { backend, metrics: metrics.map(Arc::new) }
    }

    fn timer(&self, operation: fn(&Metrics) -> &Histogram) -> Option<HistogramTimer> {
        self.metrics.as_deref().map(|metrics| operation(metrics).start_timer())
    }

    async fn create_statement(&self, request: Request<Action>) -> Result<Vec<u8>, Status> {
        let at = at(request.metadata())?;
        let call = call(request.extensions());
        let action = request.into_inner().body;
        let sql = created(&action)?;
        let terminal = self.run_single(at.as_ref(), Task::Prepare { sql }, &call).await?;
        let Terminal::Prepared { dataset, parameters } = terminal else {
            return Err(Status::internal("unexpected worker answer for CreatePreparedStatement"));
        };
        // The answer, its message and that message's encoding, each with the statement.
        call.reply.resize_async(3 * (dataset.len() + parameters.len() + action.len())).await?;
        let handle = statement_handle(created(&action)?, &[]);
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

    async fn run_single(
        &self,
        at: Option<&BlockId<Block>>,
        task: Task,
        call: &Arc<Call>,
    ) -> Result<Terminal, Status> {
        let (terminal, _) = self
            .backend
            .run_single_with_head(at, task, Arc::clone(call), self.metrics.clone())
            .await?;
        Ok(terminal)
    }
}

fn memory_status(
    code: tonic::Code,
    reason: &str,
    requester: &str,
    refusal: Option<&Refusal>,
) -> Status {
    let message = match refusal {
        Some(Refusal { held, needed, free, budget }) => format!(
            "{reason}: the statement holds {held} bytes and {requester} {needed} more; \
             {free} of the {budget}-byte budget are free"
        ),
        None => String::from(reason),
    };
    Status::new(code, message)
}

/// Formats a worker memory preemption refusal with its four-figure ledger.
pub fn preempted_status(refusal: Option<&Refusal>) -> Status {
    memory_status(
        tonic::Code::Unavailable,
        "query preempted for serving memory",
        "serving needs",
        refusal,
    )
}

/// Formats a refusal of query memory with its four-figure ledger.
pub fn exhausted_status(refusal: Option<&Refusal>) -> Status {
    memory_status(tonic::Code::ResourceExhausted, "query memory exhausted", "needs", refusal)
}

/// Maps a worker POSIX exit code and optional refusal ledger to its Flight gRPC status.
pub fn exited_status(
    code: i32,
    refusal: Option<&Refusal>,
    stack_bytes: usize,
    metrics: Option<&Metrics>,
) -> Status {
    if code == shukuzo_allocator::EXIT_ALLOCATION {
        return exhausted_status(refusal);
    }
    if code == shukuzo_workers::zygote::EXIT_STACK {
        if let Some(metrics) = metrics {
            metrics.stack_refusals.inc();
        }
        return Status::invalid_argument(format!(
            "statement exceeded the {stack_bytes}-byte stack limit \
             (caused by deep nesting or a long chain of operators)"
        ));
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

/// Formats one boundary [`Failure`] into its canonical gRPC [`Status`].
pub fn failure_status(error: Failure) -> Status {
    Status::from(error::wording(&error.into_error()))
}

/// Builds the final `OK` gRPC status carrying the `shukuzo-cost` trailer.
pub fn trailers_status(blocks: u64, bytes: u64, peak: Option<u64>) -> Status {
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

/// The SQL of a `CreatePreparedStatement` action. The statement takes it while it waits for its
/// answer, and the handle reads it from the action again.
fn created(action: &Bytes) -> Result<String, Status> {
    let Command::ActionCreatePreparedStatementRequest(statement) = command(action)? else {
        return Err(Status::invalid_argument("expected CreatePreparedStatement request"));
    };
    read_only(statement.transaction_id.as_ref())?;
    Ok(statement.query)
}

fn query(raw: &Bytes) -> Result<QueryPayload, Status> {
    let command = command(raw)?;
    if let Command::CommandPreparedStatementQuery(prepared) = command {
        let (sql, parameters) = prepared_query(prepared.prepared_statement_handle)?;
        return Ok(QueryPayload::Sql { sql, parameters });
    }
    statement(command, &Bytes::new(), raw)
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

fn prepared_query(handle: Bytes) -> Result<(String, Vec<u8>), Status> {
    match parse_payload(handle)? {
        QueryPayload::Sql { sql, parameters } => Ok((sql, parameters)),
        QueryPayload::Discovery(_) => {
            Err(Status::invalid_argument("expected a prepared statement handle"))
        }
    }
}

const HASH_PREFIX_LEN: usize = 1 + size_of::<H256>();

/// The delimited `command` and its optional bound row, after `prefix`.
fn encoded(prefix: &[u8], command: &[u8], row: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(
        prefix.len() + prost::length_delimiter_len(command.len()) + command.len() + row.len(),
    );
    bytes.extend_from_slice(prefix);
    prost::encode_length_delimiter(command.len(), &mut bytes)
        .expect("a Vec grows to fit its input");
    bytes.extend_from_slice(command);
    bytes.extend_from_slice(row);
    bytes
}

fn statement_handle(sql: String, row: &[u8]) -> Bytes {
    let request =
        CommandStatementQuery { query: sql, transaction_id: None }.as_any().encode_to_vec();
    Bytes::from(encoded(&[], &request, row))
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

/// A length-prefixed block hash followed by a delimited command and its optional bound row, both
/// taken as `raw` holds them. [`query`] has already refused a command that cannot run.
fn ticket(hash: &H256, raw: &Bytes) -> Result<Ticket, Status> {
    let mut prefix = [0; HASH_PREFIX_LEN];
    let [length, bytes @ ..] = &mut prefix;
    *length = u8::try_from(bytes.len()).expect("a block hash's length fits in a byte");
    *bytes = hash.0;
    let handle = if let Command::CommandPreparedStatementQuery(prepared) = command(raw)? {
        // A prepared statement's handle is the delimited command and row themselves.
        [prefix.as_slice(), &prepared.prepared_statement_handle].concat()
    } else {
        encoded(&prefix, raw, &[])
    };
    let result = TicketStatementQuery { statement_handle: Bytes::from(handle) };
    let ticket = Ticket::new(result.as_any().encode_to_vec());
    if tonic::codec::HEADER_SIZE + ticket.encoded_len() > MAX_MESSAGE_BYTES {
        return Err(request_too_large());
    }
    Ok(ticket)
}

fn fetch(
    metadata: &tonic::metadata::MetadataMap,
    request: &Ticket,
) -> Result<(Option<BlockId<Block>>, QueryPayload), Status> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    let ticket = match command(&request.ticket)? {
        Command::TicketStatementQuery(ticket) => ticket,
        Command::CommandStatementQuery(statement) => {
            read_only(statement.transaction_id.as_ref())?;
            let query = QueryPayload::Sql { sql: statement.query, parameters: Vec::new() };
            return Ok((at(metadata)?, query));
        }
        Command::CommandPreparedStatementQuery(prepared) => {
            let (sql, parameters) = prepared_query(prepared.prepared_statement_handle)?;
            return Ok((at(metadata)?, QueryPayload::Sql { sql, parameters }));
        }
        _ => return Err(Status::invalid_argument("expected a result ticket")),
    };
    let mut bytes = ticket.statement_handle;
    let Some((&length, rest)) = bytes.split_first() else {
        return Err(Status::invalid_argument("expected a result ticket"));
    };
    let at = match usize::from(length) {
        0 => None,
        boundary::HASH_BYTES => {
            let Some((hash, _)) = rest.split_first_chunk::<{ boundary::HASH_BYTES }>() else {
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
        let call = call(request.extensions());
        let descriptor = request.into_inner();
        let query = query(&descriptor.cmd)?;
        let (terminal, head) = self
            .backend
            .run_single_with_head(
                at.as_ref(),
                Task::Describe { query },
                Arc::clone(&call),
                self.metrics.clone(),
            )
            .await?;
        let Terminal::Schema(schema) = terminal else {
            return Err(Status::internal("unexpected worker answer for GetFlightInfo"));
        };
        let answered = schema.len();
        // The ticket is built from two more copies of the command.
        call.reply.resize_async(2 * (answered + descriptor.cmd.len())).await?;
        let ticket = ticket(&head, &descriptor.cmd)?;
        let mut info = FlightInfo::new();
        info.schema = Bytes::from(schema);
        let info = info
            .with_descriptor(descriptor)
            .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
            .with_ordered(true);
        let encoded = info.encoded_len();
        if encoded > MAX_RESULT_BYTES {
            // The code tonic gives such a message, once it has encoded it.
            return Err(Status::out_of_range(format!(
                "Flight reply too large: {encoded} bytes, past the limit of {MAX_RESULT_BYTES} bytes."
            )));
        }
        call.reply.resize_async(answered + tonic::codec::HEADER_SIZE + encoded).await?;
        Ok(Response::new(info))
    }

    // plainstyle-allow(accessor-prefix): the method name is `FlightService`'s own.
    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.get_schema);
        let at = at(request.metadata())?;
        descriptor(request.get_ref())?;
        let call = call(request.extensions());
        let query = query(&request.into_inner().cmd)?;
        let terminal = self.run_single(at.as_ref(), Task::Describe { query }, &call).await?;
        let Terminal::Schema(schema) = terminal else {
            return Err(Status::internal("unexpected worker answer for GetSchema"));
        };
        // The schema and its encoding.
        call.reply.resize_async(2 * schema.len()).await?;
        Ok(Response::new(SchemaResult { schema: Bytes::from(schema) }))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let call_timer = self.timer(|metrics| &metrics.do_get);
        let (at, query) = fetch(request.metadata(), request.get_ref())?;
        let statement_timer = if matches!(query, QueryPayload::Sql { sql: _, parameters: _ }) {
            self.timer(|metrics| &metrics.statement)
        } else {
            None
        };
        let stream = self.backend.execute(
            at.as_ref(),
            query,
            call(request.extensions()),
            self.metrics.clone(),
            (call_timer, statement_timer),
        );
        Ok(Response::new(stream))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.do_put);
        let call = call(request.extensions());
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
        let bound = first_bytes.saturating_add(row.encoded_len());
        if bound > MAX_MESSAGE_BYTES {
            return Err(request_too_large());
        }
        if input.message().await?.is_some() {
            return Err(Status::invalid_argument(
                "parameters require exactly one Arrow row in one batch",
            ));
        }
        // The handle's message and its encoding.
        call.reply.resize_async(2 * bound).await?;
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
            "CreatePreparedStatement" => Some(self.create_statement(request).await?),
            "ClosePreparedStatement" => {
                let Command::ActionClosePreparedStatementRequest(_) = command(&action.body)? else {
                    return Err(Status::invalid_argument(
                        "expected ClosePreparedStatement request",
                    ));
                };
                None
            }
            "CancelFlightInfo" => {
                Some(CancelFlightInfoResult::new(CancelStatus::NotCancellable).encode_to_vec())
            }
            "CancelQuery" => {
                // The older action's results have the numbers of these.
                let result = i32::from(CancelStatus::NotCancellable);
                Some(ActionCancelQueryResult { result }.as_any().encode_to_vec())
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
                ("CancelQuery", "The older name of CancelFlightInfo"),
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
/// Names the request metadata that pins a statement to a block.
pub const AT: &str = "shukuzo-at";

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
        .filter(|name| name.starts_with("shukuzo-") && *name != AT)
        .min();
    if let Some(name) = unsupported {
        return Err(Status::from(error::Refusal::header(name)));
    }
    let Some(value) = metadata.get(AT) else { return Ok(None) };
    let value = value.to_str().map_err(|error| Status::invalid_argument(format!("{error}")))?;
    let Some(at) = shukuzo_core::identifier::block_id(value) else {
        return Err(Status::invalid_argument(format!(
            "{AT} requires a UInt32 number or 0x-prefixed 32-byte hash"
        )));
    };
    Ok(Some(at))
}
