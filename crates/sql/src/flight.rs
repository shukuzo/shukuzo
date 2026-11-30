use crate::error::SqlError;
use crate::session::{Declaration, Depth, Head, Session};
use crate::{status, table};
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, FixedSizeListArray, GenericByteViewArray, ListArray,
    RecordBatch, StringArray, StructArray,
};
use arrow::compute::kernels::comparison::like;
use arrow::datatypes::{ByteViewType, DataType, Field, Fields};
use arrow::ipc::root_as_message_with_opts;
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::metadata::{GetTablesBuilder, SqlInfoDataBuilder};
use arrow_flight::sql::{
    ActionCreatePreparedStatementResult, Any, Command, DoPutPreparedStatementResult,
    ProstMessageExt as _, SqlInfo, SqlSupportedTransaction, TicketStatementQuery,
};
use arrow_flight::{
    Action, ActionType, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, Criteria,
    Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult,
};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use datafusion::catalog::information_schema::InformationSchemaProvider;
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList as _, MemoryCatalogProvider, MemoryCatalogProviderList,
    SchemaProvider,
};
use datafusion::common::metadata::{FieldMetadata, ScalarAndMetadata};
use datafusion::common::{DataFusionError, ParamValues, ScalarValue};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::sqlparser::parser::ParserError;
use either::Either;
use flatbuffers::VerifierOptions;
use futures::{Stream, StreamExt as _, TryStreamExt as _, stream};
use parking_lot::Mutex;
use prost::Message as _;
use prost::bytes::Bytes;
use shukuzo_core::block::Block;
use shukuzo_store::ErrorKind;
use sp_runtime::generic::BlockId;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{Histogram, PrometheusError, Registry};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tonic::metadata::KeyRef;
use tonic::{Request, Response, Status, Streaming};

#[cfg(test)]
mod tests;

/// Prepared statement handles and unused result tickets one Flight connection holds at once.
pub const MAX_HANDLES: usize = 64;
/// Concurrent Flight connections per process; each holds its own handles and stream.
pub const MAX_CONNECTIONS: usize = 64;
/// Unused result tickets per process; each pins a planned query until `DoGet` or disconnect.
pub const MAX_TICKETS: usize = 16;
/// Lifetime of an unused result ticket from the moment its result is ready, independent of the
/// connection age.
pub const TICKET_EXPIRATION: core::time::Duration = core::time::Duration::from_secs(30);
/// Queries one connection holds at once, running results and unused tickets alike.
///
/// The node accepts a bounded share of connections per address, so one address holds at most half of
/// `MAX_TICKETS` and of the query pools.
pub const CONNECTION_QUERIES: usize = 2;
/// The Flight message limit and the combined wire and decoded prepared parameter budget.
pub const MAX_MESSAGE_BYTES: usize = 4 << 20;
/// Declared per-statement bookkeeping allowance; the SQL string and Arrow batch are charged separately.
const PREPARED_OVERHEAD: usize = 4096;

/// Attach one Arc through Tonic Connected; its socket owns the prepared statements
/// and unused tickets. Handles cannot be reused on another connection.
pub struct Connection {
    handles: Mutex<Handles>,
    queries: Arc<Semaphore>,
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's tasks set the flag while the timer reads it"
    )]
    requested: AtomicBool,
    executing: Arc<Semaphore>,
    changed: Arc<tokio::sync::Notify>,
    prepared: Arc<dyn MemoryPool>,
}

impl core::fmt::Debug for Connection {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Connection").finish_non_exhaustive()
    }
}

/// Prepared statements and unused tickets of one connection, counted together.
#[derive(Default)]
struct Handles {
    statements: BTreeMap<u64, PreparedStatement>,
    queries: BTreeMap<u64, (SendableRecordBatchStream, OwnedSemaphorePermit, SystemTime)>,
}

struct PreparedStatement {
    sql: String,
    parameters: ParamValues,
    memory: MemoryReservation,
    parameters_memory: MemoryReservation,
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
}

impl Metrics {
    /// Registers the statement and Flight call histograms in `registry`.
    pub fn register(registry: &Registry) -> Result<Self, PrometheusError> {
        let calls = shukuzo_store::metrics::histograms(
            registry,
            "shukuzo_flight_call_time",
            "Time [s] of each Flight call served, a DoGet until its stream ends",
            "call",
        )?;
        Ok(Self {
            statement: shukuzo_store::metrics::histogram(
                registry,
                "shukuzo_sql_statement_time",
                "Time [s] of each served SQL statement, from its session until its result stream ends",
            )?,
            get_flight_info: calls.with_label_values(&["get_flight_info"]),
            get_schema: calls.with_label_values(&["get_schema"]),
            do_get: calls.with_label_values(&["do_get"]),
            do_put: calls.with_label_values(&["do_put"]),
            do_action: calls.with_label_values(&["do_action"]),
            list_actions: calls.with_label_values(&["list_actions"]),
        })
    }
}

/// The Flight SQL service: answers SQL and prepared statements over one store.
/// Every request carries two extensions its transport inserts: the `Arc<Connection>` of its
/// socket and the node's [`Clock`].
pub struct Server {
    /// The head every query's session starts from.
    head: Arc<Head>,
    metrics: Option<Metrics>,
    ipc_options: IpcWriteOptions,
    bytes: usize,
    query_slots: usize,
    pools: Arc<Semaphore>,
    queries: Arc<Semaphore>,
    /// The admission sojourn bound; none refuses a request whose permits are not free.
    target: Option<core::time::Duration>,
    #[expect(
        clippy::disallowed_types,
        reason = "every connection's handlers draw handle numbers from the one count"
    )]
    sequence: AtomicU64,
    tickets: Arc<Semaphore>,
}

impl core::fmt::Debug for Server {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Server").field("bytes", &self.bytes).finish_non_exhaustive()
    }
}

impl Connection {
    /// Prepared statements receive a separate connection budget from the node.
    pub fn new(bytes: usize) -> Self {
        Self {
            handles: Mutex::default(),
            queries: Arc::new(Semaphore::new(CONNECTION_QUERIES)),
            #[expect(
                clippy::disallowed_types,
                reason = "the flag that the `requested` field declares"
            )]
            requested: AtomicBool::new(false),
            executing: Arc::new(Semaphore::new(1)),
            changed: Arc::new(tokio::sync::Notify::new()),
            prepared: Arc::new(GreedyMemoryPool::new(bytes)),
        }
    }

    /// The earliest unused ticket deadline and its change notification for the node's timer.
    pub fn deadline(&self) -> (Option<SystemTime>, Arc<tokio::sync::Notify>) {
        let handles = self.handles.lock();
        (handles.queries.values().map(|(_, _, expires)| *expires).min(), Arc::clone(&self.changed))
    }

    /// Removes expired tickets without needing another protocol request.
    pub fn expire(&self, now: SystemTime) {
        let mut handles = self.handles.lock();
        let before = handles.queries.len();
        handles.queries.retain(|_, (_, _, expires)| now < *expires);
        if handles.queries.len() != before {
            self.changed.notify_waiters();
        }
    }

    /// Records the connection's first complete gRPC message or completed response.
    pub fn request(&self) {
        // reason: the flag publishes only itself; the reader acts on the flag alone.
        self.requested.store(true, Ordering::Release);
    }

    /// Whether the connection delivered a complete gRPC message or completed a response.
    pub fn requested(&self) -> bool {
        // reason: pairs with the store in `request`; no other memory depends on the flag.
        self.requested.load(Ordering::Acquire)
    }

    #[expect(clippy::disallowed_types, reason = "the server's handle count, shared by connections")]
    fn insert<T>(
        &self,
        sequence: &AtomicU64,
        kind: fn(&mut Handles) -> &mut BTreeMap<u64, T>,
        handle: T,
    ) -> Result<Vec<u8>, Status> {
        let mut handles = self.handles.lock();
        if handles.statements.len() + handles.queries.len() == MAX_HANDLES {
            return Err(Status::resource_exhausted(format!(
                "a Flight connection holds at most {MAX_HANDLES} prepared handles and unused tickets"
            )));
        }
        // reason: a u64 handle sequence cannot wrap within one process.
        let id = sequence.fetch_add(1, Ordering::Relaxed);
        let _ = kind(&mut handles).insert(id, handle);
        Ok(Vec::from(id.to_be_bytes()))
    }

    fn statement(&self, id: &[u8]) -> Result<(String, ParamValues, MemoryReservation), Status> {
        let handles = self.handles.lock();
        let Some(statement) = handles.statements.get(&handle(id)?) else {
            return Err(Status::not_found("prepared statement does not belong to this connection"));
        };
        let memory = statement.memory.new_empty();
        memory
            .try_grow(statement.memory.size() + statement.parameters_memory.size())
            .map_err(|error| sql_error(&error))?;
        Ok((statement.sql.clone(), statement.parameters.clone(), memory))
    }

    #[expect(clippy::disallowed_types, reason = "the server's handle count, shared by connections")]
    fn prepare(&self, sequence: &AtomicU64, sql: String) -> Result<Vec<u8>, Status> {
        let memory = MemoryConsumer::new("Flight prepared statement").register(&self.prepared);
        memory.try_grow(PREPARED_OVERHEAD + sql.capacity()).map_err(|error| sql_error(&error))?;
        let parameters_memory = memory.new_empty();
        self.insert(
            sequence,
            |handles| &mut handles.statements,
            PreparedStatement {
                sql,
                parameters: ParamValues::List(Vec::new()),
                memory,
                parameters_memory,
            },
        )
    }

    fn bind(&self, id: u64, batch: &RecordBatch) -> Result<(), Status> {
        let memory = {
            let handles = self.handles.lock();
            let Some(statement) = handles.statements.get(&id) else {
                return Err(Status::not_found("prepared statement was closed during binding"));
            };
            statement.memory.new_empty()
        };
        let schema = batch.schema();
        let bytes = batch.get_array_memory_size() + schema.fields().size();
        memory.try_grow(bytes).map_err(|error| sql_error(&error))?;
        // reason: a batch holds one column for each field of its schema.
        let pairs = batch.columns().iter().zip(schema.fields());
        let parameters = pairs
            .map(|(column, field)| {
                ScalarValue::try_from_array(column, 0).map(|value| {
                    ScalarAndMetadata::new(value, Some(FieldMetadata::from(field.as_ref())))
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| sql_error(&error))?;
        let mut handles = self.handles.lock();
        let Some(target) = handles.statements.get_mut(&id) else {
            return Err(Status::not_found("prepared statement was closed during binding"));
        };
        target.parameters = ParamValues::List(parameters);
        target.parameters_memory = memory;
        Ok(())
    }
}

impl Server {
    /// Each query this server runs holds its own pool of `bytes`, and at most `queries` are held
    /// at once, unused tickets and running results alike; a query beyond them, or beyond its
    /// connection's `CONNECTION_QUERIES`, is refused. `MAX_TICKETS` bounds unused tickets
    /// across the process. A query whose permits are not free is refused at once unless
    /// `with_serving` supplies a sojourn bound. With `metrics`, it times each statement and call.
    pub fn new(head: Arc<Head>, bytes: usize, queries: usize, metrics: Option<Metrics>) -> Self {
        Self {
            head,
            metrics,
            ipc_options: IpcWriteOptions::default(),
            bytes,
            query_slots: queries,
            pools: Arc::new(Semaphore::new(queries)),
            queries: Arc::new(Semaphore::new(queries)),
            target: None,
            #[expect(
                clippy::disallowed_types,
                reason = "the count that the `sequence` field declares"
            )]
            sequence: AtomicU64::new(0),
            tickets: Arc::new(Semaphore::new(MAX_TICKETS)),
        }
    }

    /// Uses the serving owner's process semaphore and admission sojourn bound. A result stream
    /// acquires its execution permits on first poll and holds them until it ends.
    pub fn with_serving(mut self, queries: Arc<Semaphore>, target: core::time::Duration) -> Self {
        self.queries = queries;
        self.target = Some(target);
        self
    }

    /// One observation of `operation`'s histogram, from now to the timer's drop, where the server
    /// has metrics.
    fn timer(&self, operation: fn(&Metrics) -> &Histogram) -> Option<HistogramTimer> {
        self.metrics.as_ref().map(|metrics| operation(metrics).start_timer())
    }

    /// The `CreatePreparedStatement` action: a handle to the statement of the request `body`.
    fn create_statement(&self, connection: &Connection, body: &[u8]) -> Result<Vec<u8>, Status> {
        let Command::ActionCreatePreparedStatementRequest(statement) = command(body)? else {
            return Err(Status::invalid_argument("expected CreatePreparedStatement request"));
        };
        read_only(statement.transaction_id.as_ref())?;
        let id = connection.prepare(&self.sequence, statement.query)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: Bytes::from(id),
            // reason: FlightSql.proto allows empty dataset and parameter schema bytes, which this server never sends.
            dataset_schema: Bytes::default(),
            parameter_schema: Bytes::default(),
        }
        .as_any()
        .encode_to_vec())
    }

    /// The tables and declarations at the finalized block `at`, the latest when `None`.
    async fn declared(
        &self,
        at: Option<&BlockId<Block>>,
        work: Vec<Arc<OwnedSemaphorePermit>>,
    ) -> Result<Arc<Declaration>, Status> {
        let declared = self.head.declared(at, work).await.map_err(|error| sql_error(&error))?;
        let Some(declared) = declared else {
            return Err(Status::failed_precondition("store has no committed finalized head"));
        };
        Ok(declared)
    }

    /// A session with its own pool and permits shared with its planning and execution tasks.
    async fn session(
        &self,
        connection: &Connection,
        at: Option<&BlockId<Block>>,
        work: Vec<Arc<OwnedSemaphorePermit>>,
    ) -> Result<Session, Status> {
        let held = held(connection)?;
        let Ok(slot) = Arc::clone(&self.pools).try_acquire_owned() else {
            return Err(Status::resource_exhausted(format!(
                "Flight query slot limit {} reached",
                self.query_slots
            )));
        };
        let capacity = [Arc::new(held), Arc::new(slot)];
        let mut permits = work.clone();
        permits.extend(capacity.iter().map(Arc::clone));
        let declared = self.declared(at, permits).await?;
        let pool = Arc::new(GreedyMemoryPool::new(self.bytes));
        self.head
            .served(&declared, pool, work)
            .map(|session| {
                session.with_flight_options(capacity, at).with_control(
                    crate::session::control::StatementControl::new(Some((
                        Arc::clone(&self.queries),
                        Arc::clone(&connection.executing),
                    ))),
                )
            })
            .map_err(|error| sql_error(&error))
    }

    async fn execute(
        &self,
        request: &Request<FlightDescriptor>,
        at: Option<&BlockId<Block>>,
        work: Vec<Arc<OwnedSemaphorePermit>>,
    ) -> Result<SendableRecordBatchStream, Status> {
        let connection = connection(request)?;
        match query(request)? {
            Either::Left((sql, parameters, memory)) => {
                let statement = self.timer(|metrics| &metrics.statement);
                let session = self.session(&connection, at, work.clone()).await?;
                let batches =
                    session.stream(&sql, parameters).await.map_err(|error| sql_error(&error))?;
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    batches.schema(),
                    table::holding(batches, (statement, memory)),
                )))
            }
            Either::Right(command) => {
                // reason: a discovery result is one of the connection's queries until it is
                // read, as a statement's is, so its unused ticket counts against the same share.
                let held = Arc::new(held(&connection)?);
                let mut permits = work.clone();
                permits.push(Arc::clone(&held));
                let batches = self.discovery(command, at, permits).await?;
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    batches.schema(),
                    table::holding(batches, held),
                )))
            }
        }
    }

    async fn discovery(
        &self,
        command: Command,
        at: Option<&BlockId<Block>>,
        work: Vec<Arc<OwnedSemaphorePermit>>,
    ) -> Result<SendableRecordBatchStream, Status> {
        let (batch, declared) = {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "this match consumes an upstream enum"
            )]
            match command {
                Command::CommandGetTableTypes(command) => {
                    let mut builder = command.into_builder();
                    builder.append("VIEW");
                    (builder.build(), self.declared(at, work.clone()).await?)
                }
                Command::CommandGetSqlInfo(command) => {
                    let mut builder = SqlInfoDataBuilder::new();
                    builder.append(SqlInfo::FlightSqlServerName, "Shukuzo");
                    #[expect(
                        clippy::disallowed_macros,
                        reason = "the server reports the version it was built from"
                    )]
                    let version = env!("CARGO_PKG_VERSION");
                    builder.append(SqlInfo::FlightSqlServerVersion, version);
                    builder.append(SqlInfo::FlightSqlServerArrowVersion, arrow::ARROW_VERSION);
                    builder.append(SqlInfo::FlightSqlServerReadOnly, true);
                    builder.append(SqlInfo::FlightSqlServerSql, true);
                    builder.append(SqlInfo::FlightSqlServerSubstrait, false);
                    builder.append(
                        SqlInfo::FlightSqlServerTransaction,
                        i32::from(SqlSupportedTransaction::None),
                    );
                    builder.append(SqlInfo::FlightSqlServerBulkIngestion, false);
                    let data =
                        builder.build().map_err(|error| Status::internal(format!("{error}")))?;
                    (command.into_builder(&data).build(), self.declared(at, work.clone()).await?)
                }
                listing @ (Command::CommandGetCatalogs(_)
                | Command::CommandGetDbSchemas(_)
                | Command::CommandGetTables(_)) => {
                    let declared = self.declared(at, work.clone()).await?;
                    let mut template = self.head.template().clone();
                    // reason: DataFusion supplies SessionConfig::default for an absent builder configuration.
                    let options = &template.config().get_or_insert_default().options().catalog;
                    (catalog(&declared.catalog, &options.default_catalog, listing).await?, declared)
                }
                _ => return Err(Status::unimplemented("unsupported Flight SQL command")),
            }
        };
        let batch = batch.map_err(|error| Status::internal(format!("{error}")))?;
        let status = status::value(&declared.tables, &declared.tables.head, &[]);
        let schema = status::attach(&batch.schema(), &status, None);
        let batch = batch
            .with_schema(Arc::clone(&schema))
            .map_err(|error| Status::internal(format!("{error}")))?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter([Ok(batch)]))))
    }
}

/// One of the connection's `CONNECTION_QUERIES`, held by a running result or an unused ticket.
fn held(connection: &Connection) -> Result<OwnedSemaphorePermit, Status> {
    let Ok(permit) = Arc::clone(&connection.queries).try_acquire_owned() else {
        return Err(Status::resource_exhausted(format!(
            "a Flight connection holds at most {CONNECTION_QUERIES} queries, unused tickets included"
        )));
    };
    Ok(permit)
}

/// The answer to a catalog `command` from the head's declarations.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
async fn catalog(
    declared: &Arc<MemoryCatalogProvider>,
    name: &str,
    command: Command,
) -> Result<Result<RecordBatch, FlightError>, Status> {
    Ok(match command {
        Command::CommandGetCatalogs(command) => {
            let mut builder = command.into_builder();
            builder.append(name);
            builder.build()
        }
        Command::CommandGetDbSchemas(command) => {
            let mut builder = command.into_builder();
            for schema in declared.schema_names() {
                builder.append(name, &schema);
            }
            builder.append(name, "information_schema");
            builder.build()
        }
        Command::CommandGetTables(mut command) => {
            // reason: every Shukuzo relation is a view over imported history, as
            // GetTableTypes states.
            let columns = if command.include_schema { Columns::Included } else { Columns::Omitted };
            let catalog_matches = command.catalog.take().is_none_or(|catalog| catalog == name);
            let views_match = command.table_types.is_empty()
                || command.table_types.iter().any(|table| table == "VIEW");
            let schema_pattern = command.db_schema_filter_pattern.take();
            let table_pattern = command.table_name_filter_pattern.take();
            let mut builder = command.into_builder();
            if catalog_matches && views_match {
                let mut names = declared.schema_names();
                names.push(String::from("information_schema"));
                let names = matching(names, schema_pattern.as_deref())?;
                list_tables(&mut builder, declared, name, names, columns, table_pattern.as_deref())
                    .await?;
            }
            builder.build()
        }
        _ => return Err(Status::unimplemented("unsupported Flight SQL command")),
    })
}

async fn list_tables(
    builder: &mut GetTablesBuilder,
    declared: &Arc<MemoryCatalogProvider>,
    catalog_name: &str,
    schema_names: Vec<String>,
    columns: Columns,
    pattern: Option<&str>,
) -> Result<(), Status> {
    for schema_name in schema_names {
        let schema = if schema_name == "information_schema" {
            let catalogs = MemoryCatalogProviderList::new();
            let catalog: Arc<dyn CatalogProvider> = Arc::<MemoryCatalogProvider>::clone(declared);
            let _ = catalogs.register_catalog(String::from(catalog_name), catalog);
            let schema: Arc<dyn SchemaProvider> =
                Arc::new(InformationSchemaProvider::new(Arc::new(catalogs)));
            Some(schema)
        } else {
            declared.schema(&schema_name)
        };
        let Some(schema) = schema else { continue };
        append_tables(builder, catalog_name, &schema_name, schema.as_ref(), columns, pattern)
            .await?;
    }
    Ok(())
}

/// Whether a `GetTables` answer carries the columns of each relation.
#[derive(Clone, Copy)]
enum Columns {
    /// Each relation states its schema.
    Included,
    /// Each relation states an empty schema.
    Omitted,
}

/// Adds the relations of one schema to a `GetTables` answer.
async fn append_tables(
    builder: &mut GetTablesBuilder,
    catalog: &str,
    schema_name: &str,
    schema: &dyn SchemaProvider,
    columns: Columns,
    pattern: Option<&str>,
) -> Result<(), Status> {
    for table_name in matching(schema.table_names(), pattern)? {
        let columns = match columns {
            Columns::Included => {
                let Some(table) =
                    schema.table(&table_name).await.map_err(|error| sql_error(&error))?
                else {
                    continue;
                };
                table.schema()
            }
            Columns::Omitted => Arc::new(arrow::datatypes::Schema::empty()),
        };
        builder
            .append(catalog, schema_name, &table_name, "VIEW", &columns)
            .map_err(|error| Status::internal(format!("{error}")))?;
    }
    Ok(())
}

fn matching(names: Vec<String>, pattern: Option<&str>) -> Result<Vec<String>, Status> {
    let Some(pattern) = pattern else { return Ok(names) };
    let columns = StringArray::from_iter_values(&names);
    let pattern = StringArray::new_scalar(pattern);
    let matches =
        like(&columns, &pattern).map_err(|error| Status::invalid_argument(format!("{error}")))?;
    let mut output = Vec::new();
    // reason: LIKE produces one flag for each submitted name.
    for (name, matched) in names.into_iter().zip(matches.values().iter()) {
        if matched {
            output.push(name);
        }
    }
    Ok(output)
}

#[expect(
    clippy::type_complexity,
    reason = "SQL, parameters and their memory reservation travel together in the native Either"
)]
fn query(
    request: &Request<FlightDescriptor>,
) -> Result<Either<(String, ParamValues, Option<MemoryReservation>), Command>, Status> {
    let command = descriptor(request.get_ref())?;
    let statement = {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match command {
            Command::CommandStatementQuery(statement) => {
                read_only(statement.transaction_id.as_ref())?;
                (statement.query, ParamValues::List(Vec::new()), None)
            }
            Command::CommandPreparedStatementQuery(statement) => {
                let (sql, parameters, memory) =
                    connection(request)?.statement(&statement.prepared_statement_handle)?;
                (sql, parameters, Some(memory))
            }
            other => return Ok(Either::Right(other)),
        }
    };
    Ok(Either::Left(statement))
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

    // claim(accessor-prefix): the method name is `FlightService`'s own.
    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.get_flight_info);
        let connection = connection(&request)?;
        let clock = clock(&request)?;
        let Ok(ticket) = Arc::clone(&self.tickets).try_acquire_owned() else {
            return Err(Status::unavailable(format!(
                "the process holds at most {MAX_TICKETS} unused result tickets"
            )));
        };
        let at = at(request.metadata())?;
        let work = execution(
            Arc::clone(&self.queries),
            Some(Arc::clone(&connection.executing)),
            self.target,
        )
        .await?;
        let batches = Box::pin(self.execute(&request, at.as_ref(), work)).await?;
        representable(batches.schema().fields(), "", Depth::ROOT)?;
        let mut schema = batches.schema().as_ref().clone();
        // reason: Session and discovery attach result status before a stream enters Flight; the
        // FlightInfo states it once, as its application metadata.
        let status = schema
            .metadata
            .remove(status::STATUS)
            .expect("every query result carries its status in the schema metadata");
        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|error| Status::internal(format!("{error}")))?
            .with_app_metadata(status);
        // reason: a ticket's lifetime starts once its result is ready, so a statement planned
        // longer than the lifetime is still fetched.
        let Some(expires) = clock.now().checked_add(TICKET_EXPIRATION) else {
            return Err(Status::internal("Flight ticket deadline exceeds the node clock range"));
        };
        let id = connection.insert(
            &self.sequence,
            |handles| &mut handles.queries,
            (batches, ticket, expires),
        )?;
        connection.changed.notify_one();
        let result_ticket =
            TicketStatementQuery { statement_handle: Bytes::from(Ticket::encode(&id, expires)?) };
        Ok(Response::new(
            info.with_descriptor(request.into_inner())
                .with_endpoint(
                    FlightEndpoint::new()
                        .with_ticket(arrow_flight::Ticket::new(
                            result_ticket.as_any().encode_to_vec(),
                        ))
                        .with_expiration_time(prost_types::Timestamp::from(expires)),
                )
                .with_ordered(true),
        ))
    }

    // claim(accessor-prefix): the method name is `FlightService`'s own.
    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.get_schema);
        let connection = connection(&request)?;
        let at = at(request.metadata())?;
        let work = execution(
            Arc::clone(&self.queries),
            Some(Arc::clone(&connection.executing)),
            self.target,
        )
        .await?;
        let (schema, _owners) = match query(&request)? {
            Either::Left((sql, parameters, _memory)) => {
                let session = self.session(&connection, at.as_ref(), work.clone()).await?;
                let result =
                    session.schema(&sql, parameters).await.map_err(|error| sql_error(&error))?;
                (Arc::clone(result.fields()), Some(result))
            }
            Either::Right(command) => {
                // reason: a described statement has no result yet, so its schema states no status.
                let mut schema = self
                    .discovery(command, at.as_ref(), work.clone())
                    .await?
                    .schema()
                    .as_ref()
                    .clone();
                let _ = schema.metadata.remove(status::STATUS);
                (Arc::new(schema), None)
            }
        };
        representable(schema.fields(), "", Depth::ROOT)?;
        let result = SchemaResult::try_from(SchemaAsIpc::new(&schema, &self.ipc_options))
            .map_err(|error| Status::internal(format!("{error}")))?;
        Ok(Response::new(result))
    }

    async fn do_get(
        &self,
        request: Request<arrow_flight::Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let call = self.timer(|metrics| &metrics.do_get);
        let connection = connection(&request)?;
        let Command::TicketStatementQuery(ticket) = command(&request.get_ref().ticket)? else {
            return Err(Status::invalid_argument("expected a result ticket"));
        };
        let (id, advertised) = Ticket::decode(&ticket.statement_handle)?;
        let work = execution(
            Arc::clone(&self.queries),
            Some(Arc::clone(&connection.executing)),
            self.target,
        )
        .await?;
        let now = clock(&request)?.now();
        // reason: the held ticket's own deadline decides whether it is served; the handle's
        // deadline only tells a ticket the connection's timer removed from another connection's.
        let held = connection.handles.lock().queries.remove(&id);
        let batches = match held {
            Some((batches, _ticket, expires)) if now < expires => batches,
            Some(_) => return Err(expired()),
            None if now >= advertised => return Err(expired()),
            None => {
                return Err(Status::not_found("unused ticket does not belong to this connection"));
            }
        };
        drop(work);
        Ok(Response::new(Box::pin(table::holding(encode(batches, self.ipc_options.clone()), call))))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.do_put);
        let connection = connection(&request)?;
        let mut input = request.into_inner();
        let Some(first) = input.message().await? else {
            return Err(Status::invalid_argument("parameter stream is empty"));
        };
        let Some(descriptor) = first.flight_descriptor.as_ref() else {
            return Err(Status::invalid_argument("parameter stream has no descriptor"));
        };
        let Command::CommandPreparedStatementQuery(statement) = self::descriptor(descriptor)?
        else {
            return Err(Status::unimplemented("only prepared parameter binding accepts DoPut"));
        };
        let id = handle(&statement.prepared_statement_handle)?;
        if !connection.handles.lock().statements.contains_key(&id) {
            return Err(Status::not_found("prepared statement does not belong to this connection"));
        }
        let data = stream::unfold(
            Parameters { first: Some(first), input, received: 0, decoded: 0, schema: None },
            next_parameter,
        );
        let mut batches = FlightRecordBatchStream::new_from_flight_data(data);
        let Some(batch) = batches.try_next().await.map_err(parameter_error)? else {
            return Err(Status::invalid_argument("parameters require one Arrow row"));
        };
        if batch.num_rows() != 1 || batches.try_next().await.map_err(parameter_error)?.is_some() {
            return Err(Status::invalid_argument(
                "parameters require exactly one Arrow row in one batch",
            ));
        }
        connection.bind(id, &batch)?;
        let result = DoPutPreparedStatementResult { prepared_statement_handle: None };
        Ok(Response::new(Box::pin(stream::once(async move {
            Ok(PutResult { app_metadata: Bytes::from(result.encode_to_vec()) })
        }))))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let _timer_guard = self.timer(|metrics| &metrics.do_action);
        let connection = connection(&request)?;
        let action = request.into_inner();
        // claim(raw-identifier): `type` is the field name of the generated `Action`.
        let body = match action.r#type.as_str() {
            "CreatePreparedStatement" => Some(self.create_statement(&connection, &action.body)?),
            "ClosePreparedStatement" => {
                let Command::ActionClosePreparedStatementRequest(statement) =
                    command(&action.body)?
                else {
                    return Err(Status::invalid_argument(
                        "expected ClosePreparedStatement request",
                    ));
                };
                let id = handle(&statement.prepared_statement_handle)?;
                let mut handles = connection.handles.lock();
                let Some(_statement_guard) = handles.statements.remove(&id) else {
                    return Err(Status::not_found(
                        "prepared statement does not belong to this connection",
                    ));
                };
                if handles.statements.is_empty() {
                    // reason: BTreeMap keeps an empty root; free it before its last charge.
                    handles.statements = BTreeMap::new();
                }
                None
            }
            "CancelFlightInfo" => Some(cancel_tickets(&connection, action.body)?),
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
                (
                    "CancelFlightInfo",
                    "Drop unused result tickets; cancel DoGet by dropping its stream",
                ),
            ]
            .into_iter()
            .map(|(name, description)| {
                Ok(ActionType {
                    // claim(raw-identifier): `type` is the field name of the generated `ActionType`.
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
        Err(Status::unimplemented("Flight authentication handshake is not configured"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("use Flight SQL discovery commands"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("use GetFlightInfo followed by DoGet"))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("read-only Flight SQL does not accept DoExchange"))
    }
}

/// The `CancelFlightInfo` action: drops the unused tickets that the request `body` names.
fn cancel_tickets(connection: &Connection, body: Bytes) -> Result<Vec<u8>, Status> {
    let cancel = CancelFlightInfoRequest::decode(body)
        .map_err(|error| Status::invalid_argument(format!("{error}")))?;
    let Some(info) = cancel.info else {
        return Err(Status::invalid_argument("cancellation requires FlightInfo"));
    };
    let mut ids = Vec::new();
    for endpoint in info.endpoint {
        let Some(ticket) = endpoint.ticket else {
            return Err(Status::invalid_argument("cancellation endpoint has no ticket"));
        };
        let Command::TicketStatementQuery(ticket) = command(&ticket.ticket)? else {
            return Err(Status::invalid_argument("expected a result ticket"));
        };
        ids.push(Ticket::decode(&ticket.statement_handle)?.0);
    }
    let mut handles = connection.handles.lock();
    if ids.is_empty() || !ids.iter().all(|id| handles.queries.contains_key(id)) {
        return Err(Status::not_found("unused ticket does not belong to this connection"));
    }
    for id in ids {
        let _ = handles.queries.remove(&id);
    }
    Ok(CancelFlightInfoResult::new(CancelStatus::Cancelled).encode_to_vec())
}

fn connection<T>(request: &Request<T>) -> Result<Arc<Connection>, Status> {
    let Some(connection) = request.extensions().get::<Arc<Connection>>() else {
        return Err(Status::internal("Flight transport did not attach its connection"));
    };
    Ok(Arc::clone(connection))
}

/// The Flight SQL command a command descriptor carries.
fn descriptor(descriptor: &FlightDescriptor) -> Result<Command, Status> {
    // claim(raw-identifier): `type` is the field name of the generated `FlightDescriptor`.
    if descriptor.r#type != i32::from(DescriptorType::Cmd) {
        return Err(Status::invalid_argument("Flight SQL requires a command descriptor"));
    }
    command(&descriptor.cmd)
}

/// Refuses a transaction; read-only Flight SQL has none.
fn read_only<T>(transaction: Option<&T>) -> Result<(), Status> {
    match transaction {
        Some(_) => Err(Status::unimplemented("read-only Flight SQL has no transactions")),
        None => Ok(()),
    }
}

fn expired() -> Status {
    Status::not_found(format!(
        "unused result ticket expired after {} seconds",
        TICKET_EXPIRATION.as_secs()
    ))
}

fn command(bytes: &[u8]) -> Result<Command, Status> {
    let any = Any::decode(bytes).map_err(|error| Status::invalid_argument(format!("{error}")))?;
    Command::try_from(any).map_err(|error| Status::invalid_argument(format!("{error}")))
}

fn handle(bytes: &[u8]) -> Result<u64, Status> {
    let Ok(bytes) = <[u8; size_of::<u64>()]>::try_from(bytes) else {
        return Err(Status::invalid_argument("Flight handle must contain eight bytes"));
    };
    Ok(u64::from_be_bytes(bytes))
}

/// The decoding state of a parameter stream: its first message, already read, then the rest.
struct Parameters {
    first: Option<FlightData>,
    input: Streaming<FlightData>,
    received: usize,
    decoded: usize,
    schema: Option<arrow::datatypes::Schema>,
}

/// The next checked message of a parameter stream, and the state after it.
async fn next_parameter(
    mut state: Parameters,
) -> Option<(Result<FlightData, FlightError>, Parameters)> {
    let data = match state.first.take() {
        Some(first) => first,
        None => match state.input.next().await? {
            Ok(data) => data,
            Err(status) => return Some((Err(FlightError::from(status)), state)),
        },
    };
    state.received = state.received.saturating_add(data.encoded_len());
    if state.received > MAX_MESSAGE_BYTES {
        let status = Status::resource_exhausted(format!(
            "prepared parameters exceed {MAX_MESSAGE_BYTES} wire bytes"
        ));
        return Some((Err(FlightError::from(status)), state));
    }
    let checked = parameter_data(&data, &mut state.decoded, &mut state.schema)
        .and_then(|()| parameter_budget(state.received, state.decoded));
    Some((checked.map(|()| data).map_err(FlightError::from), state))
}

/// Admission counts bytes held both in the request and as decoded scalar buffers.
fn parameter_budget(wire: usize, decoded: usize) -> Result<(), Status> {
    if wire.saturating_add(decoded) > MAX_MESSAGE_BYTES {
        return Err(Status::resource_exhausted(format!(
            "prepared parameters exceed {MAX_MESSAGE_BYTES} bytes of wire and decoded buffers combined"
        )));
    }
    Ok(())
}

/// Whether `unit` is one of the four time units.
fn time_unit(unit: arrow::ipc::TimeUnit) -> bool {
    matches!(
        unit,
        arrow::ipc::TimeUnit::SECOND
            | arrow::ipc::TimeUnit::MILLISECOND
            | arrow::ipc::TimeUnit::MICROSECOND
            | arrow::ipc::TimeUnit::NANOSECOND
    )
}

fn invalid(error: &dyn core::fmt::Display) -> Status {
    Status::invalid_argument(format!("{error}"))
}

/// Parameters bind flat scalars only, so one received row bounds its own decoded size. The
/// flatbuffer field is classified before any conversion, whose unwraps assume valid enum values.
fn flat(field: &arrow::ipc::Field<'_>) -> bool {
    use arrow::ipc::{DateUnit, IntervalUnit, Precision, TimeUnit, Type};

    field.dictionary().is_none()
        && field.children().is_none_or(|children| children.is_empty())
        && match field.type_type() {
            Type::Null
            | Type::Bool
            | Type::Binary
            | Type::LargeBinary
            | Type::Utf8
            | Type::LargeUtf8 => true,
            Type::Int => field
                .type_as_int()
                .is_some_and(|int| matches!(int.bitWidth(), 8_i32 | 16_i32 | 32_i32 | 64_i32)),
            Type::FloatingPoint => field.type_as_floating_point().is_some_and(|float| {
                matches!(float.precision(), Precision::HALF | Precision::SINGLE | Precision::DOUBLE)
            }),
            Type::FixedSizeBinary => {
                field.type_as_fixed_size_binary().is_some_and(|binary| binary.byteWidth() >= 0_i32)
            }
            Type::Decimal => field.type_as_decimal().is_some_and(|decimal| {
                matches!(decimal.bitWidth(), 32_i32 | 64_i32 | 128_i32 | 256_i32)
                    && u8::try_from(decimal.precision()).is_ok()
                    && i8::try_from(decimal.scale()).is_ok()
            }),
            Type::Date => field
                .type_as_date()
                .is_some_and(|date| matches!(date.unit(), DateUnit::DAY | DateUnit::MILLISECOND)),
            Type::Time => field.type_as_time().is_some_and(|time| {
                matches!(
                    (time.bitWidth(), time.unit()),
                    (32_i32, TimeUnit::SECOND | TimeUnit::MILLISECOND)
                        | (64_i32, TimeUnit::MICROSECOND | TimeUnit::NANOSECOND)
                )
            }),
            Type::Timestamp => {
                field.type_as_timestamp().is_some_and(|timestamp| time_unit(timestamp.unit()))
            }
            Type::Duration => {
                field.type_as_duration().is_some_and(|duration| time_unit(duration.unit()))
            }
            Type::Interval => field.type_as_interval().is_some_and(|interval| {
                matches!(
                    interval.unit(),
                    IntervalUnit::YEAR_MONTH
                        | IntervalUnit::DAY_TIME
                        | IntervalUnit::MONTH_DAY_NANO
                )
            }),
            _ => false,
        }
}

fn parameter_data(
    data: &FlightData,
    decoded: &mut usize,
    schema: &mut Option<arrow::datatypes::Schema>,
) -> Result<(), Status> {
    let options = VerifierOptions {
        max_apparent_size: MAX_MESSAGE_BYTES,
        // reason: flatbuffers VerifierOptions: only the size bound differs from the upstream defaults.
        ..Default::default()
    };
    let message =
        root_as_message_with_opts(&options, &data.data_header).map_err(|error| invalid(&error))?;
    if let Some(received) = message.header_as_schema() {
        return parameter_schema(&received, schema);
    }
    let Some(batch) = message.header_as_record_batch() else {
        return Err(Status::invalid_argument("parameters carry one schema and record batches"));
    };
    if batch.compression().is_some() {
        return Err(Status::invalid_argument("parameters are uncompressed"));
    }
    if batch.length() != 1 {
        return Err(Status::invalid_argument("parameters require one Arrow row"));
    }
    if batch.variadicBufferCounts().is_some_and(|counts| !counts.is_empty()) {
        return Err(Status::invalid_argument("flat parameters have no variadic buffers"));
    }
    let Some(schema) = schema.as_ref() else {
        return Err(Status::invalid_argument("parameters require a schema before their row"));
    };
    let Some(nodes) = batch.nodes() else {
        return Err(Status::invalid_argument("parameter batch has no field nodes"));
    };
    if nodes.len() != schema.fields().len() {
        return Err(Status::invalid_argument("parameter field nodes differ from their schema"));
    }
    let Some(buffers) = batch.buffers() else {
        return Err(Status::invalid_argument("parameter batch has no buffers"));
    };
    for buffer in buffers {
        let start = usize::try_from(buffer.offset()).map_err(|error| invalid(&error))?;
        let length = usize::try_from(buffer.length()).map_err(|error| invalid(&error))?;
        if start.checked_add(length).and_then(|end| data.data_body.get(start..end)).is_none() {
            return Err(Status::invalid_argument("parameter buffer exceeds its body"));
        }
        *decoded = decoded.saturating_add(length);
        if *decoded > MAX_MESSAGE_BYTES {
            return Err(Status::resource_exhausted(format!(
                "prepared parameters exceed {MAX_MESSAGE_BYTES} decoded buffer bytes"
            )));
        }
    }
    check_nodes(schema, &nodes, &buffers)
}

/// Accepts the schema message of a parameter stream when it is the first, flat and in the host's
/// byte order, and keeps it in `schema`.
fn parameter_schema(
    received: &arrow::ipc::Schema<'_>,
    schema: &mut Option<arrow::datatypes::Schema>,
) -> Result<(), Status> {
    // reason: the Flight decoder reads buffers in the host's byte order whatever the schema
    // states, so a schema in the other order would bind other numbers.
    if !received.endianness().equals_to_target_endianness() {
        let host = if arrow::ipc::Endianness::Little.equals_to_target_endianness() {
            arrow::ipc::Endianness::Little
        } else {
            arrow::ipc::Endianness::Big
        };
        return Err(Status::invalid_argument(format!(
            "parameters are in {:?} endian byte order; this node reads {host:?} endian",
            received.endianness()
        )));
    }
    let Some(fields) = received.fields() else {
        return Err(Status::invalid_argument("parameter schema has no fields"));
    };
    if let Some(field) = fields.iter().find(|field| !flat(field)) {
        return Err(Status::invalid_argument(format!(
            "parameter {:?} has type {:?}; parameters bind flat scalar types",
            field.name(),
            field.type_type()
        )));
    }
    if schema.is_some() {
        return Err(Status::invalid_argument("parameters carry one schema"));
    }
    *schema = Some(arrow::ipc::convert::fb_to_schema(*received));
    Ok(())
}

/// Accepts the field nodes and buffers of a parameter row when they fit `schema`'s flat fields.
fn check_nodes(
    schema: &arrow::datatypes::Schema,
    nodes: &flatbuffers::Vector<'_, arrow::ipc::FieldNode>,
    buffers: &flatbuffers::Vector<'_, arrow::ipc::Buffer>,
) -> Result<(), Status> {
    let mut buffers = buffers.iter();
    // reason: the node count was checked equal to the schema's field count.
    for (field, node) in schema.fields().iter().zip(nodes.iter()) {
        if node.length() != 1 || !(0..=1).contains(&node.null_count()) {
            return Err(Status::invalid_argument(
                "parameter field nodes require one row and a valid null count",
            ));
        }
        if field.data_type() == &DataType::Null {
            continue;
        }
        let Some(validity) = buffers.next() else {
            return Err(Status::invalid_argument("parameter field has no validity buffer"));
        };
        if node.null_count() > 0 && validity.length() == 0 {
            return Err(Status::invalid_argument("null parameter has no validity bytes"));
        }
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "the schema admits only flat scalar types, whose other values use one buffer"
        )]
        let values: u8 = match field.data_type() {
            DataType::Binary | DataType::LargeBinary | DataType::Utf8 | DataType::LargeUtf8 => 2,
            _ => 1,
        };
        for _ in 0..values {
            if buffers.next().is_none() {
                return Err(Status::invalid_argument("parameter field has missing buffers"));
            }
        }
    }
    if buffers.next().is_some() {
        return Err(Status::invalid_argument("parameter batch has extra buffers"));
    }
    Ok(())
}

fn parameter_error(error: FlightError) -> Status {
    {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match error {
            FlightError::Tonic(status) => *status,
            other => Status::invalid_argument(format!("{other}")),
        }
    }
}

fn sql_error(error: &DataFusionError) -> Status {
    {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match error.find_root() {
            DataFusionError::ResourcesExhausted(_) => {
                Status::resource_exhausted(shukuzo_core::error::report(error))
            }
            DataFusionError::NotImplemented(_) => {
                Status::unimplemented(shukuzo_core::error::report(error))
            }
            DataFusionError::SQL(source, _)
                if matches!(source.as_ref(), ParserError::RecursionLimitExceeded) =>
            {
                Status::invalid_argument(shukuzo_core::error::report(error))
            }
            DataFusionError::SQL(source, _) => Status::invalid_argument(format!("{source}")),
            DataFusionError::SchemaError(source, _) => {
                Status::invalid_argument(format!("{source}"))
            }
            DataFusionError::Plan(_) | DataFusionError::Configuration(_) => {
                Status::invalid_argument(shukuzo_core::error::report(error))
            }
            DataFusionError::External(source) => external_status(source.as_ref(), error),
            _ => Status::internal(shukuzo_core::error::report(error)),
        }
    }
}

/// The status of an external error by its kind; one that is neither the store's nor the crate's
/// carries no kind, so it is internal.
fn external_status(
    source: &(dyn core::error::Error + Send + Sync + 'static),
    error: &DataFusionError,
) -> Status {
    if let Some(status) = source.downcast_ref::<Status>() {
        status.clone()
    } else if let Some(failure) = source.downcast_ref::<shukuzo_store::StoreError>() {
        kind_status(failure.kind(), failure)
    } else if let Some(failure) = source.downcast_ref::<SqlError>() {
        kind_status(failure.kind(), failure)
    } else {
        Status::internal(shukuzo_core::error::report(error))
    }
}

fn kind_status(kind: ErrorKind, error: &(dyn core::error::Error + 'static)) -> Status {
    let message = shukuzo_core::error::report(error);
    match kind {
        ErrorKind::Unavailable => Status::not_found(message),
        ErrorKind::Request | ErrorKind::Source => Status::invalid_argument(message),
        ErrorKind::Exhausted => Status::resource_exhausted(message),
        ErrorKind::Backend => Status::internal(message),
        ErrorKind::Ended => Status::unavailable(message),
    }
}

/// Copy only view payloads smaller than their backing buffers. The result keeps its query's
/// reservation until the encoder has drained it, before the next source batch is requested.
pub(crate) fn compact(
    batches: impl Stream<Item = Result<RecordBatch, DataFusionError>> + Send + Unpin,
    memory: MemoryReservation,
) -> Pin<Box<impl Stream<Item = Result<RecordBatch, DataFusionError>> + Send>> {
    let rows = stream::try_unfold((batches, memory), async |(mut input, reservation)| {
        let _ = reservation.free();
        let Some(batch) = input.try_next().await? else { return Ok(None) };
        let (parts, mut columns, rows) = batch.into_parts();
        for column in &mut columns {
            *column = compact_array(column, &reservation, Depth::ROOT)?;
        }
        let compacted = RecordBatch::try_new_with_options(
            parts,
            columns,
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        Ok(Some((compacted, (input, reservation))))
    });
    Box::pin(rows)
}

fn compact_array(
    array: &ArrayRef,
    memory: &MemoryReservation,
    depth: Depth,
) -> Result<ArrayRef, DataFusionError> {
    // A column nested deeper than the budget is sent as it is.
    let Some(below) = depth.descend() else { return Ok(Arc::clone(array)) };
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only Shukuzo's native view types and their containers need compaction"
    )]
    match array.data_type() {
        DataType::BinaryView => compact_view(array, array.as_binary_view(), memory),
        DataType::Utf8View => compact_view(array, array.as_string_view(), memory),
        DataType::Struct(fields) => {
            let value = array.as_struct();
            for (index, column) in value.columns().iter().enumerate() {
                let compacted = compact_array(column, memory, below)?;
                if Arc::ptr_eq(column, &compacted) {
                    continue;
                }
                memory.try_grow(size_of_val(value) + fields.len() * size_of::<ArrayRef>())?;
                let mut columns = Vec::from(value.columns());
                let mut tail = columns.iter_mut().skip(index);
                if let Some(slot) = tail.next() {
                    *slot = compacted;
                }
                for rest in tail {
                    *rest = compact_array(rest, memory, below)?;
                }
                return Ok(Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    columns,
                    value.nulls().cloned(),
                    value.len(),
                )?));
            }
            Ok(Arc::clone(array))
        }
        DataType::List(field) => {
            let value = array.as_list::<i32>();
            let values = compact_array(value.values(), memory, below)?;
            if Arc::ptr_eq(&values, value.values()) {
                return Ok(Arc::clone(array));
            }
            memory.try_grow(size_of_val(value))?;
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(field),
                value.offsets().clone(),
                values,
                value.nulls().cloned(),
            )?))
        }
        DataType::FixedSizeList(field, length) => {
            let value = array.as_fixed_size_list();
            let values = compact_array(value.values(), memory, below)?;
            if Arc::ptr_eq(&values, value.values()) {
                return Ok(Arc::clone(array));
            }
            memory.try_grow(size_of_val(value))?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *length,
                values,
                value.nulls().cloned(),
                value.len(),
            )?))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn compact_view<T: ByteViewType>(
    original: &ArrayRef,
    array: &GenericByteViewArray<T>,
    memory: &MemoryReservation,
) -> Result<ArrayRef, DataFusionError> {
    let used = array.total_buffer_bytes_used();
    if used >= array.data_buffers().iter().map(arrow::buffer::Buffer::len).sum() {
        return Ok(Arc::clone(original));
    }
    // reason: Arrow 59.3 gc allocates one view per row and copies each non-inline payload;
    // the null bitmap is shared, but its native Arrow memory size remains charged.
    memory.try_grow(
        size_of_val(array)
            + array.len() * size_of::<u128>()
            + used
            + array.nulls().iter().map(|nulls| nulls.buffer().capacity()).sum::<usize>(),
    )?;
    Ok(Arc::new(array.gc()))
}

/// Takes the request's connection and process capacity within the configured wait.
async fn execution(
    pool: Arc<Semaphore>,
    connection: Option<Arc<Semaphore>>,
    target: Option<core::time::Duration>,
) -> Result<Vec<Arc<OwnedSemaphorePermit>>, Status> {
    let Some(target) = target else { return free_execution(pool, connection) };
    // reason: Tokio's semaphore spends the caller's cooperative budget, and a spent budget
    // would let the sojourn bound elapse while a permit is free.
    let Ok(work) = tokio::time::timeout(
        target,
        tokio::task::coop::unconstrained(wait_execution(pool, connection)),
    )
    .await
    else {
        return Err(Status::unavailable("Flight server is busy"));
    };
    work
}

/// The connection's permit, then the pool's, each only if free now; a refused pool permit
/// returns the connection's.
fn free_execution(
    pool: Arc<Semaphore>,
    connection: Option<Arc<Semaphore>>,
) -> Result<Vec<Arc<OwnedSemaphorePermit>>, Status> {
    let mut work = Vec::new();
    if let Some(connection) = connection {
        work.push(Arc::new(
            connection
                .try_acquire_owned()
                .map_err(|error| refused_execution(&error, "Flight connection closed"))?,
        ));
    }
    work.push(Arc::new(
        pool.try_acquire_owned()
            .map_err(|error| refused_execution(&error, "Flight execution pool closed"))?,
    ));
    Ok(work)
}

fn refused_execution(error: &TryAcquireError, closed: &'static str) -> Status {
    match error {
        TryAcquireError::NoPermits => Status::unavailable("Flight server is busy"),
        TryAcquireError::Closed => Status::unavailable(closed),
    }
}

async fn wait_execution(
    pool: Arc<Semaphore>,
    connection: Option<Arc<Semaphore>>,
) -> Result<Vec<Arc<OwnedSemaphorePermit>>, Status> {
    let mut work = Vec::new();
    if let Some(connection) = connection {
        let Ok(permit) = connection.acquire_owned().await else {
            return Err(Status::unavailable("Flight connection closed"));
        };
        work.push(Arc::new(permit));
    }
    let Ok(permit) = pool.acquire_many_owned(1).await else {
        return Err(Status::unavailable("Flight execution pool closed"));
    };
    work.push(Arc::new(permit));
    Ok(work)
}

fn encode(
    batches: SendableRecordBatchStream,
    options: IpcWriteOptions,
) -> impl Stream<Item = Result<FlightData, Status>> + Send + Unpin {
    FlightDataEncoderBuilder::new()
        .with_options(options)
        .with_schema(batches.schema())
        .with_dictionary_handling(DictionaryHandling::Resend)
        .build(batches.map_err(|error| FlightError::from(sql_error(&error))))
        .map_err(Status::from)
}

/// Refuses a field arrow-flight 59.3 would misdeclare: it states a `LargeList` as a List while
/// sending `LargeList` buffers, which a client can decode into wrong rows.
fn representable(fields: &Fields, path: &str, depth: Depth) -> Result<(), Status> {
    let Some(below) = depth.descend() else {
        return Err(Status::unimplemented(format!(
            "Flight results cannot carry the fields below {path}, which nest too deeply"
        )));
    };
    for field in fields {
        let path =
            if path.is_empty() { field.name().clone() } else { format!("{path}.{}", field.name()) };
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        let children = match field.data_type() {
            DataType::LargeList(_) | DataType::LargeListView(_) => {
                return Err(Status::unimplemented(format!(
                    "Flight results cannot carry the LargeList field {path}; cast it to a List"
                )));
            }
            DataType::List(child)
            | DataType::ListView(child)
            | DataType::FixedSizeList(child, _)
            | DataType::Map(child, _)
            | DataType::RunEndEncoded(_, child) => Fields::from(vec![Arc::clone(child)]),
            DataType::Struct(children) => children.clone(),
            DataType::Union(children, _) => {
                children.iter().map(|(_, child)| Arc::clone(child)).collect()
            }
            DataType::Dictionary(_, value) => {
                Fields::from(vec![Field::new("value", value.as_ref().clone(), true)])
            }
            _ => continue,
        };
        representable(&children, &path, below)?;
    }
    Ok(())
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
        return Err(Status::invalid_argument(format!(
            "unknown request metadata {name}; Flight SQL reads shukuzo-at"
        )));
    }
    let Some(value) = metadata.get("shukuzo-at") else { return Ok(None) };
    let value = value.to_str().map_err(|error| Status::invalid_argument(format!("{error}")))?;
    let Some(at) = crate::identifier::block_id(value) else {
        return Err(Status::invalid_argument(
            "shukuzo-at requires a UInt32 number or 0x-prefixed 32-byte hash",
        ));
    };
    Ok(Some(at))
}

/// The node's wall clock, which its Flight transport attaches to every request: a new ticket's
/// deadline is read from it when the ticket's result is ready, and a fetch compares it.
#[derive(Clone)]
pub struct Clock(Arc<dyn Fn() -> SystemTime + Send + Sync>);

impl core::fmt::Debug for Clock {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("Clock").field(&self.now()).finish()
    }
}

impl Clock {
    /// The clock reading `now`.
    pub fn new<Now: Fn() -> SystemTime + Send + Sync + 'static>(now: Now) -> Self {
        Self(Arc::new(now))
    }

    fn now(&self) -> SystemTime {
        (self.0)()
    }
}

fn clock<T>(request: &Request<T>) -> Result<Clock, Status> {
    let Some(clock) = request.extensions().get::<Clock>() else {
        return Err(Status::internal("Flight node supplied no clock"));
    };
    Ok(clock.clone())
}

/// Nanoseconds in one second; a ticket deadline's sub-second part is below it.
const NANOS_PER_SECOND: u32 = 1_000_000_000;

/// A result ticket's handle: the connection's handle and the deadline its endpoint advertises.
struct Ticket;

impl Ticket {
    fn encode(id: &[u8], expires: SystemTime) -> Result<Vec<u8>, Status> {
        let Ok(since) = expires.duration_since(SystemTime::UNIX_EPOCH) else {
            return Err(Status::internal("Flight ticket deadline precedes the Unix epoch"));
        };
        Ok([id, &since.as_secs().to_be_bytes(), &since.subsec_nanos().to_be_bytes()].concat())
    }

    fn decode(bytes: &[u8]) -> Result<(u64, SystemTime), Status> {
        let Some((id, deadline)) = bytes.split_at_checked(8) else { return Err(refused_handle()) };
        let Some((seconds, nanos)) = deadline.split_at_checked(8) else {
            return Err(refused_handle());
        };
        let Ok(seconds) = <[u8; size_of::<u64>()]>::try_from(seconds) else {
            return Err(refused_handle());
        };
        let seconds = u64::from_be_bytes(seconds);
        let Ok(nanos) = <[u8; size_of::<u32>()]>::try_from(nanos) else {
            return Err(refused_handle());
        };
        let nanos = u32::from_be_bytes(nanos);
        if nanos >= NANOS_PER_SECOND {
            return Err(refused_handle());
        }
        let Some(since) = core::time::Duration::from_secs(seconds)
            .checked_add(core::time::Duration::from_nanos(u64::from(nanos)))
        else {
            return Err(refused_handle());
        };
        let Some(expires) = SystemTime::UNIX_EPOCH.checked_add(since) else {
            return Err(refused_handle());
        };
        Ok((handle(id)?, expires))
    }
}

fn refused_handle() -> Status {
    Status::invalid_argument("result ticket handle must contain twenty bytes")
}
