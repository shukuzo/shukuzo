//! The Arrow Flight SQL service over a store.

use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::task::Poll;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, FixedSizeListArray, GenericByteViewArray, Int32Array,
    ListArray, RecordBatch, StringArray, StringBuilder, StructArray,
};
use arrow::compute::kernels::comparison;
use arrow::datatypes::{ByteViewType, DataType, Field, Fields};
use arrow::ipc::writer::IpcWriteOptions;
use arrow::ipc::{DateUnit, IntervalUnit, Precision, TimeUnit, Type};
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::metadata::{
    GetTablesBuilder, SqlInfoDataBuilder, XdbcTypeInfo, XdbcTypeInfoDataBuilder,
};
use arrow_flight::sql::{
    ActionCreatePreparedStatementResult, Any, Command, CommandGetPrimaryKeys, CommandGetTables,
    CommandStatementQuery, DoPutPreparedStatementResult, Nullable, ProstMessageExt as _,
    Searchable, SqlInfo, SqlSupportedTransaction, TicketStatementQuery, XdbcDataType,
    XdbcDatetimeSubcode,
};
use arrow_flight::{
    Action, ActionType, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, Criteria,
    Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
};
use datafusion::catalog::information_schema::InformationSchemaProvider;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::common::metadata::{FieldMetadata, ScalarAndMetadata};
use datafusion::common::{Constraint, DataFusionError, ScalarValue};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use either::Either;
use flatbuffers::VerifierOptions;
use futures::{Stream, StreamExt as _, TryStreamExt as _, stream};
use parking_lot::Mutex;
use prost::Message as _;
use prost::bytes::{Buf as _, Bytes};
use shukuzo_core::block::Block;
use shukuzo_kernel::limits::Depth;
use sp_runtime::generic::BlockId;
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{Histogram, PrometheusError, Registry};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tonic::metadata::{KeyRef, MetadataValue};
use tonic::{Request, Response, Status, Streaming};

use crate::error::Refusal;
use crate::session::pool::{Account, Charge, Cost, Pool};
use crate::session::{self, Declaration, Driver, Flight, Head, Session};
use crate::{status, table};

#[cfg(test)]
mod tests;

/// Prepared statements one Flight connection holds at once.
pub const MAX_HANDLES: usize = 64;
/// The stack of each thread that plans and runs SQL.
pub const PLANNING_STACK_BYTES: usize = 8 << 20;
/// The refusal when a stream or prepared statement does not fit the shared input budget.
pub const INPUT_FULL: &str = "Flight input memory is full";
/// The Flight request limit and the combined wire and decoded prepared parameter budget.
pub const MAX_MESSAGE_BYTES: usize = 4 << 20;
/// Declared per-statement bookkeeping allowance; the SQL string and Arrow batch are charged separately.
const PREPARED_OVERHEAD: usize = 4096;

/// The prepared statements of one socket, attached through Tonic Connected.
pub struct Connection {
    statements: Mutex<BTreeMap<u64, PreparedStatement>>,
    inputs: Arc<Semaphore>,
    #[expect(
        clippy::disallowed_types,
        reason = "the connection's tasks set the flag while the timer reads it"
    )]
    requested: AtomicBool,
    prepared: Arc<dyn MemoryPool>,
}

impl core::fmt::Debug for Connection {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Connection").finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct Reservation {
    prepared: MemoryReservation,
    #[expect(
        dead_code,
        reason = "the server's input credit returns with the connection's reservation"
    )]
    input: OwnedSemaphorePermit,
}

struct PreparedStatement {
    sql: String,
    binding: Option<(Bytes, Reservation)>,
    memory: Reservation,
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
            "shukuzo_flight_call_seconds",
            "Time of each Flight call served, a DoGet until its stream ends",
            "call",
        )?;
        Ok(Self {
            statement: shukuzo_store::metrics::histogram(
                registry,
                "shukuzo_sql_statement_seconds",
                "Time of each served SQL statement, from its session until its result stream ends",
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
/// Every request carries the extension its transport inserts: the `Arc<Connection>` of its socket.
pub struct Server {
    planning: Arc<Planning>,
    metrics: Option<Metrics>,
    #[expect(
        clippy::disallowed_types,
        reason = "every connection's handlers draw handle numbers from the one count"
    )]
    sequence: AtomicU64,
}

struct Planning {
    head: Arc<Head>,
    ipc_options: IpcWriteOptions,
    bytes: usize,
    queries: Arc<Account>,
    pool: tokio::runtime::Handle,
}

impl core::fmt::Debug for Server {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Server").field("bytes", &self.planning.bytes).finish_non_exhaustive()
    }
}

impl Connection {
    /// A standalone connection with its own input budget.
    pub fn new(bytes: usize) -> Self {
        Self::shared(bytes, Arc::new(Semaphore::new(bytes)))
    }

    /// A connection with a prepared allowance of `bytes` within the server's input budget.
    pub fn shared(bytes: usize, inputs: Arc<Semaphore>) -> Self {
        Self {
            statements: Mutex::default(),
            inputs,
            #[expect(
                clippy::disallowed_types,
                reason = "the flag that the `requested` field declares"
            )]
            requested: AtomicBool::new(false),
            prepared: Arc::new(GreedyMemoryPool::new(bytes)),
        }
    }

    /// Records the start of a Flight request.
    pub fn request(&self) {
        // reason: the flag publishes only itself; the reader acts on the flag alone.
        self.requested.store(true, Ordering::Release);
    }

    /// Whether a Flight request has started on this connection.
    pub fn requested(&self) -> bool {
        // reason: pairs with the store in `request`; no other memory depends on the flag.
        self.requested.load(Ordering::Acquire)
    }

    /// The server's input budget, shared with this connection's prepared statements.
    pub fn inputs(&self) -> &Semaphore {
        &self.inputs
    }

    fn reserve(&self, bytes: usize) -> Result<Reservation, Status> {
        let prepared = MemoryConsumer::new("Flight prepared statement").register(&self.prepared);
        prepared.try_grow(bytes).map_err(|error| sql_error(&error))?;
        let count = u32::try_from(bytes).expect("prepared memory is bounded by its pool");
        let Ok(input) = Arc::clone(&self.inputs).try_acquire_many_owned(count) else {
            return Err(Status::resource_exhausted(INPUT_FULL));
        };
        Ok(Reservation { prepared, input })
    }

    fn statement(&self, id: &[u8]) -> Result<(String, Bytes, Reservation), Status> {
        let statements = self.statements.lock();
        let Some(statement) = statements.get(&handle(id)?) else {
            return Err(Status::not_found("prepared statement does not belong to this connection"));
        };
        let (parameters, bytes) = match &statement.binding {
            Some((row, memory)) => (row.clone(), memory.prepared.size()),
            None => (Bytes::new(), 0),
        };
        let memory = self.reserve(statement.memory.prepared.size() + bytes)?;
        Ok((statement.sql.clone(), parameters, memory))
    }

    #[expect(clippy::disallowed_types, reason = "the server's handle count, shared by connections")]
    fn prepare(&self, sequence: &AtomicU64, sql: String) -> Result<Vec<u8>, Status> {
        let memory = self.reserve(PREPARED_OVERHEAD + sql.capacity())?;
        let mut statements = self.statements.lock();
        if statements.len() == MAX_HANDLES {
            return Err(Status::resource_exhausted(format!(
                "a Flight connection holds at most {MAX_HANDLES} prepared handles"
            )));
        }
        // reason: a u64 handle sequence cannot wrap within one process.
        let id = sequence.fetch_add(1, Ordering::Relaxed);
        let statement = PreparedStatement { sql, binding: None, memory };
        let _ = statements.insert(id, statement);
        Ok(Vec::from(id.to_be_bytes()))
    }

    fn bind(&self, id: u64, binding: (Bytes, usize)) -> Result<(), Status> {
        let (parameters, bytes) = binding;
        let memory = self.reserve(bytes)?;
        let mut statements = self.statements.lock();
        let Some(target) = statements.get_mut(&id) else {
            return Err(Status::not_found("prepared statement was closed during binding"));
        };
        target.binding = Some((parameters, memory));
        Ok(())
    }
}

impl Server {
    /// Each statement has a pool of `bytes` and runs on `pool`. Together the statements share
    /// `query_memory` bytes for their pools, sessions and encoded output.
    pub fn new(
        head: Arc<Head>,
        bytes: usize,
        query_memory: usize,
        metrics: Option<Metrics>,
        pool: tokio::runtime::Handle,
    ) -> Self {
        Self {
            planning: Arc::new(Planning {
                head,
                ipc_options: IpcWriteOptions::default(),
                bytes,
                queries: Arc::new(Account::new(query_memory)),
                pool,
            }),
            metrics,
            #[expect(
                clippy::disallowed_types,
                reason = "the count that the `sequence` field declares"
            )]
            sequence: AtomicU64::new(0),
        }
    }

    /// One observation of `operation`'s histogram, from now to the timer's drop, where the server
    /// has metrics.
    fn timer(&self, operation: fn(&Metrics) -> &Histogram) -> Option<HistogramTimer> {
        self.metrics.as_ref().map(|metrics| operation(metrics).start_timer())
    }

    async fn create_statement(
        &self,
        connection: &Connection,
        request: &Request<Action>,
    ) -> Result<Vec<u8>, Status> {
        let at = at(request.metadata())?;
        let Command::ActionCreatePreparedStatementRequest(statement) =
            command(&request.get_ref().body)?
        else {
            return Err(Status::invalid_argument("expected CreatePreparedStatement request"));
        };
        read_only(statement.transaction_id.as_ref())?;
        let planning = Arc::clone(&self.planning);
        let (sql, dataset_schema, parameter_schema) = join(job(&self.planning.pool, move || {
            let declared = planning.declared(at.as_ref())?;
            let (session, _charge) = planning.session(&declared, at.as_ref())?;
            let schemas = session::runtime()
                .block_on(session.schemas(&statement.query, None))
                .map_err(|error| sql_error(&error))?;
            let (dataset, parameters) = match schemas {
                Some((result, fields)) => (
                    planning.schema_bytes(result.fields())?,
                    planning.schema_bytes(&parameter_fields(fields)?)?,
                ),
                None => (Bytes::new(), Bytes::new()),
            };
            Ok((statement.query, dataset, parameters))
        }))
        .await?;
        let id = connection.prepare(&self.sequence, sql)?;
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: Bytes::from(id),
            dataset_schema,
            parameter_schema,
        }
        .as_any()
        .encode_to_vec())
    }
}

impl Planning {
    fn schema_bytes(&self, schema: &arrow::datatypes::Schema) -> Result<Bytes, Status> {
        representable(schema.fields(), "", session::STATEMENT)?;
        let ipc = SchemaAsIpc::new(schema, &self.ipc_options);
        let result =
            SchemaResult::try_from(ipc).map_err(|error| Status::internal(format!("{error}")))?;
        Ok(result.schema)
    }

    /// The tables and declarations at the finalized block `at`, the latest when `None`.
    fn declared(&self, at: Option<&BlockId<Block>>) -> Result<Arc<Declaration>, Status> {
        let declared = self.head.declared(at).map_err(|error| sql_error(&error))?;
        let Some(declared) = declared else {
            return Err(Status::failed_precondition("store has no committed finalized head"));
        };
        Ok(declared)
    }

    /// A session with its own pool.
    fn session(
        &self,
        declared: &Arc<Declaration>,
        at: Option<&BlockId<Block>>,
    ) -> Result<(Session, Charge), Status> {
        let charge = self.queries.statement().map_err(|error| sql_error(&error))?;
        let session = self
            .head
            .served(declared, Arc::new(Pool::new(self.bytes)))
            .map_err(|error| sql_error(&error))?;
        charge.bind(session.control());
        Ok((session.with_flight_options(at), charge))
    }

    async fn describe(&self, query: Query, declared: &Arc<Declaration>) -> Result<Bytes, Status> {
        match query {
            Either::Left((sql, parameters, _memory)) => {
                let at = BlockId::Hash(declared.tables.head.hash());
                let (session, _charge) = self.session(declared, Some(&at))?;
                let result = session
                    .schema(&sql, values(parameters)?)
                    .await
                    .map_err(|error| sql_error(&error))?;
                self.schema_bytes(result.fields())
            }
            Either::Right(command) => {
                self.schema_bytes(&Self::discovery(command, declared).await?.schema())
            }
        }
    }

    async fn execute(
        &self,
        query: Query,
        declared: &Arc<Declaration>,
    ) -> Result<(SendableRecordBatchStream, Option<(Arc<Flight>, Charge)>), Status> {
        match query {
            Either::Left((sql, parameters, _memory)) => {
                let at = BlockId::Hash(declared.tables.head.hash());
                let (session, charge) = self.session(declared, Some(&at))?;
                let flight = session.flight().expect("a served session has Flight options");
                let batches = session
                    .stream(&sql, values(parameters)?)
                    .await
                    .map_err(|error| sql_error(&error))?;
                Ok((batches, Some((flight, charge))))
            }
            Either::Right(command) => {
                let batch = Self::discovery(command, declared).await?;
                let schema = status::attach(&batch.schema(), &status::value(&declared.tables, &[]));
                let batch = batch
                    .with_schema(Arc::clone(&schema))
                    .map_err(|error| Status::internal(format!("{error}")))?;
                Ok((
                    Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter([Ok(batch)]))),
                    None,
                ))
            }
        }
    }

    async fn discovery(command: Command, declared: &Declaration) -> Result<RecordBatch, Status> {
        let batch = {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "this match consumes an upstream enum"
            )]
            match command {
                Command::CommandGetTableTypes(command) => {
                    let mut builder = command.into_builder();
                    builder.append("VIEW");
                    builder.build()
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
                    command.into_builder(&data).build()
                }
                Command::CommandGetXdbcTypeInfo(command) => type_info(command.data_type),
                Command::CommandGetImportedKeys(_)
                | Command::CommandGetExportedKeys(_)
                | Command::CommandGetCrossReference(_) => Ok(references()),
                listing @ (Command::CommandGetCatalogs(_)
                | Command::CommandGetPrimaryKeys(_)
                | Command::CommandGetDbSchemas(_)
                | Command::CommandGetTables(_)) => catalog(&declared.catalogs, listing).await?,
                other => return Err(Status::from(Refusal::unanswered(other.type_url()))),
            }
        };
        batch.map_err(|error| Status::internal(format!("{error}")))
    }
}

/// SQL type families in the node's vocabulary. XDBC has no code for a list or a struct.
fn type_info(filter: Option<i32>) -> Result<RecordBatch, FlightError> {
    let mut types = XdbcTypeInfoDataBuilder::new();
    for (name, data_type, size) in [
        ("integer", XdbcDataType::XdbcInteger, None),
        ("decimal(39, 0)", XdbcDataType::XdbcDecimal, Some(39_i32)),
        ("text", XdbcDataType::XdbcVarchar, None),
        ("account", XdbcDataType::XdbcVarchar, None),
        ("boolean", XdbcDataType::XdbcBit, None),
        ("timestamp", XdbcDataType::XdbcTimestamp, None),
        ("bytes", XdbcDataType::XdbcVarbinary, None),
        ("bytes(32)", XdbcDataType::XdbcBinary, Some(32_i32)),
        ("list", XdbcDataType::XdbcUnknownType, None),
        ("struct", XdbcDataType::XdbcUnknownType, None),
    ] {
        let timestamp = data_type == XdbcDataType::XdbcTimestamp;
        let decimal = data_type == XdbcDataType::XdbcDecimal;
        let numeric = decimal || data_type == XdbcDataType::XdbcInteger;
        let text = data_type == XdbcDataType::XdbcVarchar;
        let quote = if text { Some(String::from("'")) } else { None };
        let scale = if decimal { Some(0_i32) } else { None };
        types.append(XdbcTypeInfo {
            type_name: String::from(name),
            data_type,
            column_size: size,
            literal_prefix: quote.clone(),
            literal_suffix: quote,
            create_params: None,
            nullable: Nullable::NullabilityNullable,
            case_sensitive: text,
            searchable: if text { Searchable::Full } else { Searchable::Basic },
            unsigned_attribute: None,
            fixed_prec_scale: decimal,
            auto_increment: if numeric { Some(false) } else { None },
            local_type_name: None,
            minimum_scale: scale,
            maximum_scale: scale,
            sql_data_type: if timestamp { XdbcDataType::XdbcDatetime } else { data_type },
            datetime_subcode: if timestamp {
                Some(XdbcDatetimeSubcode::XdbcSubcodeTimestamp)
            } else {
                None
            },
            num_prec_radix: if numeric { Some(10_i32) } else { None },
            interval_precision: None,
        });
    }
    types.build()?.record_batch(filter)
}

/// No declaration states a foreign key. The three reference commands share this schema.
fn references() -> RecordBatch {
    RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::new(vec![
        Field::new("pk_catalog_name", DataType::Utf8, true),
        Field::new("pk_db_schema_name", DataType::Utf8, true),
        Field::new("pk_table_name", DataType::Utf8, false),
        Field::new("pk_column_name", DataType::Utf8, false),
        Field::new("fk_catalog_name", DataType::Utf8, true),
        Field::new("fk_db_schema_name", DataType::Utf8, true),
        Field::new("fk_table_name", DataType::Utf8, false),
        Field::new("fk_column_name", DataType::Utf8, false),
        Field::new("key_sequence", DataType::Int32, false),
        Field::new("fk_key_name", DataType::Utf8, true),
        Field::new("pk_key_name", DataType::Utf8, true),
        Field::new("update_rule", DataType::UInt8, false),
        Field::new("delete_rule", DataType::UInt8, false),
    ])))
}

fn selected(
    catalogs: &Arc<dyn CatalogProviderList>,
    filter: Option<&str>,
) -> impl Iterator<Item = (Arc<dyn CatalogProvider>, String)> {
    let mut names = catalogs.catalog_names();
    if let Some(filter) = filter {
        names.retain(|name| name == filter);
    }
    names.sort_unstable();
    names
        .into_iter()
        .map(move |name| (catalogs.catalog(&name).expect("catalog list is fixed"), name))
}

/// A primary key's positions are in declaration order, which can differ from column order.
async fn primary_keys(
    catalogs: &Arc<dyn CatalogProviderList>,
    command: CommandGetPrimaryKeys,
) -> Result<RecordBatch, Status> {
    let mut names = StringBuilder::new();
    let mut schemas = StringBuilder::new();
    let mut columns = StringBuilder::new();
    let mut sequence = Vec::new();
    for (catalog, name) in selected(catalogs, command.catalog.as_deref()) {
        let mut schema_names = catalog.schema_names();
        schema_names.sort_unstable();
        for schema_name in schema_names {
            if command.db_schema.as_ref().is_some_and(|wanted| *wanted != schema_name) {
                continue;
            }
            let schema = catalog.schema(&schema_name).expect("a statement's schemas are fixed");
            let Some(table) =
                schema.table(&command.table).await.map_err(|error| sql_error(&error))?
            else {
                continue;
            };
            let Some(constraints) = table.constraints() else { continue };
            let Some(key) = constraints
                .iter()
                .filter_map(|constraint| match constraint {
                    Constraint::PrimaryKey(key) => Some(key),
                    Constraint::Unique(_) => None,
                })
                .next()
            else {
                continue;
            };
            let fields = table.schema();
            for (position, &index) in key.iter().enumerate() {
                names.append_value(&name);
                schemas.append_value(&schema_name);
                columns.append_value(fields.field(index).name());
                sequence.push(i32::try_from(position + 1).expect("a key fits in the table schema"));
            }
        }
    }
    let tables: ArrayRef = Arc::new(StringArray::from_iter_values(core::iter::repeat_n(
        &command.table,
        sequence.len(),
    )));
    let names: ArrayRef = Arc::new(names.finish());
    RecordBatch::try_from_iter_with_nullable([
        ("catalog_name", names, true),
        ("db_schema_name", Arc::new(schemas.finish()), true),
        ("table_name", tables, false),
        ("column_name", Arc::new(columns.finish()), false),
        ("key_name", Arc::new(StringArray::new_null(sequence.len())), true),
        ("key_sequence", Arc::new(Int32Array::from(sequence)), false),
    ])
    .map_err(|error| Status::internal(format!("{error}")))
}

/// The answer to a catalog `command` from the head's declarations.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
async fn catalog(
    catalogs: &Arc<dyn CatalogProviderList>,
    command: Command,
) -> Result<Result<RecordBatch, FlightError>, Status> {
    Ok(match command {
        Command::CommandGetCatalogs(command) => {
            let mut builder = command.into_builder();
            for name in catalogs.catalog_names() {
                builder.append(name);
            }
            builder.build()
        }
        Command::CommandGetDbSchemas(command) => {
            let mut builder = command.into_builder();
            for (catalog, name) in selected(catalogs, None) {
                for schema in catalog.schema_names() {
                    builder.append(&name, &schema);
                }
                builder.append(&name, "information_schema");
            }
            builder.build()
        }
        Command::CommandGetPrimaryKeys(command) => Ok(primary_keys(catalogs, command).await?),
        Command::CommandGetTables(command) => return tables(catalogs, command).await,
        other => return Err(Status::from(Refusal::unanswered(other.type_url()))),
    })
}

async fn tables(
    catalogs: &Arc<dyn CatalogProviderList>,
    mut command: CommandGetTables,
) -> Result<Result<RecordBatch, FlightError>, Status> {
    // reason: every Shukuzo relation is a view over imported history, as
    // GetTableTypes states.
    let columns = if command.include_schema { Columns::Included } else { Columns::Omitted };
    let filter = command.catalog.take();
    let views_match =
        command.table_types.is_empty() || command.table_types.iter().any(|table| table == "VIEW");
    let schema_pattern = command.db_schema_filter_pattern.take();
    let table_pattern = command.table_name_filter_pattern.take();
    let mut builder = command.into_builder();
    if !views_match {
        return Ok(builder.build());
    }
    for (catalog, name) in selected(catalogs, filter.as_deref()) {
        let mut names = catalog.schema_names();
        names.push(String::from("information_schema"));
        for schema_name in matching(names, schema_pattern.as_deref())? {
            let schema: Arc<dyn SchemaProvider> = if schema_name == "information_schema" {
                Arc::new(InformationSchemaProvider::new(Arc::clone(catalogs)))
            } else {
                catalog.schema(&schema_name).expect("a statement's schemas are fixed")
            };
            append_tables(
                &mut builder,
                &name,
                &schema_name,
                schema.as_ref(),
                columns,
                table_pattern.as_deref(),
            )
            .await?;
        }
    }
    Ok(builder.build())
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
    let matches = comparison::like(&columns, &pattern)
        .map_err(|error| Status::invalid_argument(format!("{error}")))?;
    let mut output = Vec::new();
    // reason: LIKE produces one flag for each submitted name.
    for (name, matched) in names.into_iter().zip(matches.values().iter()) {
        if matched {
            output.push(name);
        }
    }
    Ok(output)
}

/// The SQL and its bound row, or a discovery command.
type Query = Either<(String, Bytes, Option<Reservation>), Command>;

fn query(request: &Request<FlightDescriptor>) -> Result<Query, Status> {
    let command = command(&request.get_ref().cmd)?;
    if let Command::CommandPreparedStatementQuery(statement) = command {
        let (sql, row, memory) =
            connection(request)?.statement(&statement.prepared_statement_handle)?;
        return Ok(Either::Left((sql, row, Some(memory))));
    }
    statement(command, Bytes::new())
}

fn statement(command: Command, row: Bytes) -> Result<Query, Status> {
    if let Command::CommandStatementQuery(statement) = command {
        read_only(statement.transaction_id.as_ref())?;
        return Ok(Either::Left((statement.query, row, None)));
    }
    if !row.is_empty() {
        return Err(Status::invalid_argument("expected a result ticket"));
    }
    Ok(Either::Right(command))
}

/// The same limit applies to a received request and the ticket issued for a later request.
pub fn request_too_large() -> Status {
    Status::resource_exhausted(format!("Flight request exceeds {MAX_MESSAGE_BYTES} bytes."))
}

/// A length-prefixed block hash followed by a delimited command and its optional bound row.
fn ticket(declared: &Declaration, query: &Query, command: &Bytes) -> Result<Ticket, Status> {
    let hash = declared.tables.head.hash();
    let (command, row) = match query {
        Either::Left((sql, row, Some(_))) => {
            let request = CommandStatementQuery { query: sql.clone(), transaction_id: None };
            (Bytes::from(request.as_any().encode_to_vec()), row.as_ref())
        }
        Either::Left((_, _, None)) | Either::Right(_) => (command.clone(), [].as_slice()),
    };
    let mut bytes = Vec::with_capacity(
        1 + hash.as_bytes().len()
            + prost::length_delimiter_len(command.len())
            + command.len()
            + row.len(),
    );
    bytes.push(
        u8::try_from(hash.as_bytes().len()).expect("a block hash fits in one byte of length"),
    );
    bytes.extend_from_slice(hash.as_bytes());
    prost::encode_length_delimiter(command.len(), &mut bytes)
        .expect("a Vec grows to fit its input");
    bytes.extend_from_slice(&command);
    bytes.extend_from_slice(row);
    let result = TicketStatementQuery { statement_handle: Bytes::from(bytes) };
    let ticket = Ticket::new(result.as_any().encode_to_vec());
    if tonic::codec::HEADER_SIZE + ticket.encoded_len() > MAX_MESSAGE_BYTES {
        return Err(request_too_large());
    }
    Ok(ticket)
}

fn fetch(request: &Ticket) -> Result<(Option<BlockId<Block>>, Query), Status> {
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
            Some(BlockId::Hash(sp_core::H256::from(*hash)))
        }
        _ => return Err(Status::invalid_argument("expected a result ticket")),
    };
    bytes.advance(1 + usize::from(length));
    let any = Any::decode_length_delimited(&mut bytes).map_err(|error| invalid(&error))?;
    let command = Command::try_from(any).map_err(|error| invalid(&error))?;
    Ok((at, statement(command, bytes)?))
}

fn job<T: Send + 'static, F: FnOnce() -> Result<T, Status> + Send + 'static>(
    pool: &tokio::runtime::Handle,
    work: F,
) -> tokio::task::JoinHandle<Result<T, Status>> {
    pool.spawn_blocking(work)
}

async fn join<T>(task: tokio::task::JoinHandle<Result<T, Status>>) -> Result<T, Status> {
    task.await.map_err(|error| Status::internal(format!("{error}")))?
}

fn advance<S: Stream<Item = Result<FlightData, Status>> + Unpin>(
    mut driver: Driver<S>,
    send: &mpsc::UnboundedSender<FlightData>,
) -> Result<Option<Driver<S>>, Status> {
    let mut bytes = 0;
    // Bound: stops when `bytes` reaches `YIELD_THRESHOLD`, the stream ends or the receiver drops.
    while bytes < YIELD_THRESHOLD {
        let Some(item) = driver.next(send.closed()) else { return Ok(None) };
        let data = item?;
        bytes = bytes.saturating_add(data.encoded_len() + tonic::codec::HEADER_SIZE);
        if send.send(data).is_err() {
            return Ok(None);
        }
    }
    Ok(Some(driver))
}

/// The receiver stays with HTTP/2 even while a turn owns the statement.
fn deliver<S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static>(
    pool: tokio::runtime::Handle,
    receive: mpsc::UnboundedReceiver<FlightData>,
    turn: tokio::task::JoinHandle<Result<Option<Driver<S>>, Status>>,
) -> impl Stream<Item = Result<FlightData, Status>> {
    stream::try_unfold((pool, receive, turn), async |(statements, mut channel, mut running)| {
        // Bound: delivers one message or starts the next turn until the statement finishes.
        loop {
            if let Some(data) = channel.recv().await {
                return Ok(Some((data, (statements, channel, running))));
            }
            let Some(driver) = join(running).await? else { return Ok(None) };
            let (send, next) = mpsc::unbounded_channel();
            channel = next;
            running = job(&statements, move || advance(driver, &send));
        }
    })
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
        let planning = Arc::clone(&self.planning);
        let descriptor = request.into_inner();
        let (schema, ticket, descriptor) = join(job(&self.planning.pool, move || {
            let declared = planning.declared(at.as_ref())?;
            let ticket = ticket(&declared, &query, &descriptor.cmd)?;
            let schema = session::runtime().block_on(planning.describe(query, &declared))?;
            Ok((schema, ticket, descriptor))
        }))
        .await?;
        let mut info = FlightInfo::new();
        info.schema = schema;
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
        let planning = Arc::clone(&self.planning);
        let schema = join(job(&self.planning.pool, move || {
            let declared = planning.declared(at.as_ref())?;
            session::runtime().block_on(planning.describe(query, &declared))
        }))
        .await?;
        Ok(Response::new(SchemaResult { schema }))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let call = self.timer(|metrics| &metrics.do_get);
        let (at, query) = fetch(request.get_ref())?;
        let statement =
            if query.is_left() { self.timer(|metrics| &metrics.statement) } else { None };
        let planning = Arc::clone(&self.planning);
        let (send, receive) = mpsc::unbounded_channel();
        let first = job(&self.planning.pool, move || {
            let driver = Driver::plan::<Status, _>(async move {
                let declared = planning.declared(at.as_ref())?;
                let (batches, answer) = Box::pin(planning.execute(query, &declared)).await?;
                representable(batches.schema().fields(), "", session::STATEMENT)?;
                let messages = encode(batches, planning.ipc_options.clone());
                Ok(table::holding(completed(messages, answer), (call, statement)))
            })?;
            advance(driver, &send)
        });
        Ok(Response::new(Box::pin(deliver(self.planning.pool.clone(), receive, first))))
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
        self::descriptor(descriptor)?;
        let Command::CommandPreparedStatementQuery(statement) = command(&descriptor.cmd)? else {
            return Err(Status::unimplemented("only prepared parameter binding accepts DoPut"));
        };
        let id = handle(&statement.prepared_statement_handle)?;
        if !connection.statements.lock().contains_key(&id) {
            return Err(Status::not_found("prepared statement does not belong to this connection"));
        }
        let parameters = Parameters::try_new(&first)?;
        let Some(row) = input.message().await? else {
            return Err(Status::invalid_argument("parameters require one Arrow row"));
        };
        let binding = {
            let batch = parameters.batch(&row)?;
            binding(first, row, &batch)
        };
        if input.message().await?.is_some() {
            return Err(Status::invalid_argument(
                "parameters require exactly one Arrow row in one batch",
            ));
        }
        connection.bind(id, binding)?;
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
        let action = request.get_ref();
        // plainstyle-allow(raw-identifier): `type` is the field name of the generated `Action`.
        let body = match action.r#type.as_str() {
            "CreatePreparedStatement" => Some(self.create_statement(&connection, &request).await?),
            "ClosePreparedStatement" => {
                let Command::ActionClosePreparedStatementRequest(statement) =
                    command(&action.body)?
                else {
                    return Err(Status::invalid_argument(
                        "expected ClosePreparedStatement request",
                    ));
                };
                let id = handle(&statement.prepared_statement_handle)?;
                let mut statements = connection.statements.lock();
                let Some(_statement_guard) = statements.remove(&id) else {
                    return Err(Status::not_found(
                        "prepared statement does not belong to this connection",
                    ));
                };
                if statements.is_empty() {
                    // reason: BTreeMap keeps an empty root; free it before its last charge.
                    *statements = BTreeMap::new();
                }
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
        Err(Status::from(Refusal::login()))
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

fn connection<T>(request: &Request<T>) -> Result<Arc<Connection>, Status> {
    let Some(connection) = request.extensions().get::<Arc<Connection>>() else {
        return Err(Status::internal("Flight transport did not attach its connection"));
    };
    Ok(Arc::clone(connection))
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
        Some(_) => Err(Status::from(Refusal::transaction())),
        None => Ok(()),
    }
}

fn command(bytes: &Bytes) -> Result<Command, Status> {
    let any = Any::decode(bytes.clone()).map_err(|error| invalid(&error))?;
    Command::try_from(any).map_err(|error| invalid(&error))
}

fn handle(bytes: &[u8]) -> Result<u64, Status> {
    let Ok(bytes) = <[u8; size_of::<u64>()]>::try_from(bytes) else {
        return Err(Status::invalid_argument("Flight handle must contain eight bytes"));
    };
    Ok(u64::from_be_bytes(bytes))
}

/// The checked schema message of an upload or a ticket, waiting for its row.
struct Parameters<'data> {
    schema: arrow::ipc::Schema<'data>,
    wire: usize,
}

impl<'data> Parameters<'data> {
    fn try_new(first: &'data FlightData) -> Result<Self, Status> {
        let wire = first.encoded_len();
        let schema = parameter_data(first, &mut 0, None)?
            .expect("the first parameter message carries a schema");
        Ok(Self { schema, wire })
    }

    fn batch(self, row: &FlightData) -> Result<RecordBatch, Status> {
        let wire = self.wire + row.encoded_len();
        let schema = arrow::ipc::convert::fb_to_schema(self.schema);
        let mut decoded = 0;
        let _ = parameter_data(row, &mut decoded, Some(&schema))?;
        parameter_budget(wire, decoded)?;
        let dictionaries = HashMap::with_hasher(schema.metadata().hasher().clone());
        arrow_flight::utils::flight_data_to_arrow_batch(row, Arc::new(schema), &dictionaries)
            .map_err(|error| invalid(&error))
    }
}

/// Only the IPC messages belong to the binding. The descriptor names the connection's handle.
fn binding(mut schema: FlightData, mut row: FlightData, batch: &RecordBatch) -> (Bytes, usize) {
    schema.flight_descriptor = None;
    schema.app_metadata = Bytes::new();
    row.flight_descriptor = None;
    row.app_metadata = Bytes::new();
    let mut bytes = schema.encode_length_delimited_to_vec();
    bytes.reserve_exact(row.encoded_len() + prost::length_delimiter_len(row.encoded_len()));
    row.encode_length_delimited(&mut bytes).expect("a Vec grows to fit its input");
    let held = bytes.capacity() + batch.get_array_memory_size() + batch.schema().fields().size();
    (Bytes::from(bytes), held)
}

fn values(mut bytes: Bytes) -> Result<Vec<ScalarAndMetadata>, Status> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let first = FlightData::decode_length_delimited(&mut bytes).map_err(|error| invalid(&error))?;
    let parameters = Parameters::try_new(&first)?;
    let row = FlightData::decode_length_delimited(&mut bytes).map_err(|error| invalid(&error))?;
    if !bytes.is_empty() {
        return Err(Status::invalid_argument(
            "parameters require exactly one Arrow row in one batch",
        ));
    }
    let batch = parameters.batch(&row)?;
    let schema = batch.schema();
    // reason: a batch holds one column for each field of its schema.
    let pairs = batch.columns().iter().zip(schema.fields());
    pairs
        .map(|(column, field)| {
            ScalarValue::try_from_array(column, 0).map(|value| {
                ScalarAndMetadata::new(value, Some(FieldMetadata::from(field.as_ref())))
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| sql_error(&error))
}

/// Each column in the uploaded row needs a type, so an ordinal cannot be skipped.
fn parameter_fields(
    mut parameters: session::planner::ParameterFields,
) -> Result<arrow::datatypes::Schema, Status> {
    parameter_budget(0, parameters.count.saturating_mul(size_of::<Field>()))?;
    let mut fields = Vec::with_capacity(parameters.inferred.len());
    for ordinal in 1..=parameters.count {
        let id = format!("${ordinal}");
        let Some(field) = parameters.inferred.remove(&ordinal) else {
            return Err(Status::invalid_argument(format!(
                "cannot determine the type of {id}; use it where the statement gives it a type"
            )));
        };
        fields.push(Arc::unwrap_or_clone(field).with_name(id));
    }
    Ok(arrow::datatypes::Schema::new(fields))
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
fn time_unit(unit: TimeUnit) -> bool {
    matches!(
        unit,
        TimeUnit::SECOND | TimeUnit::MILLISECOND | TimeUnit::MICROSECOND | TimeUnit::NANOSECOND
    )
}

fn invalid(error: &dyn core::fmt::Display) -> Status {
    Status::invalid_argument(format!("{error}"))
}

/// Parameters bind flat scalars only, so one received row bounds its own decoded size. The
/// flatbuffer field is classified before any conversion, whose unwraps assume valid enum values.
fn flat(field: &arrow::ipc::Field<'_>) -> bool {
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

fn parameter_data<'data>(
    data: &'data FlightData,
    decoded: &mut usize,
    schema: Option<&arrow::datatypes::Schema>,
) -> Result<Option<arrow::ipc::Schema<'data>>, Status> {
    let options = VerifierOptions {
        max_apparent_size: MAX_MESSAGE_BYTES,
        // reason: flatbuffers VerifierOptions: only the size bound differs from the upstream defaults.
        ..Default::default()
    };
    let message = arrow::ipc::root_as_message_with_opts(&options, &data.data_header)
        .map_err(|error| invalid(&error))?;
    if let Some(received) = message.header_as_schema() {
        parameter_schema(&received)?;
        if schema.is_some() {
            return Err(Status::invalid_argument("parameters carry one schema"));
        }
        return Ok(Some(received));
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
    let Some(schema) = schema else {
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
    check_nodes(schema, &nodes, &buffers)?;
    Ok(None)
}

/// Accepts flat fields in the host's byte order before the client sends its row.
fn parameter_schema(received: &arrow::ipc::Schema<'_>) -> Result<(), Status> {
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
            field.name().unwrap_or(""),
            field.type_type()
        )));
    }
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

/// The status of a statement's failure.
fn sql_error(error: &DataFusionError) -> Status {
    Status::from(crate::error::wording(error))
}

/// Copy only view payloads smaller than their backing buffers. The result keeps its query's
/// reservation until the encoder has drained it, before the next source batch is requested.
pub(crate) fn compact<
    Batches: Stream<Item = Result<RecordBatch, DataFusionError>> + Send + Unpin,
>(
    batches: Batches,
    memory: MemoryReservation,
) -> Pin<Box<impl Stream<Item = Result<RecordBatch, DataFusionError>> + Send>> {
    let rows = stream::try_unfold((batches, memory), async |(mut input, reservation)| {
        let _ = reservation.free();
        let Some(batch) = input.try_next().await? else { return Ok(None) };
        let (parts, mut columns, rows) = batch.into_parts();
        for column in &mut columns {
            *column = compact_array(column, &reservation, session::STATEMENT)?;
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
    // reason: in Arrow 59.3, gc allocates one view per row and copies each non-inline payload.
    // The null bitmap is shared, but its native Arrow memory size remains charged.
    memory.try_grow(
        size_of_val(array)
            + array.len() * size_of::<u128>()
            + used
            + array.nulls().iter().map(|nulls| nulls.buffer().capacity()).sum::<usize>(),
    )?;
    Ok(Arc::new(array.gc()))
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

const COST: &str = "shukuzo-cost";
/// Hyper 1.11.1 proto/h2/server.rs:39,75,142 sets h2's send buffer per stream.
const SEND_BUFFER_BYTES: usize = 400 << 10;
/// Tonic 0.14.7 codec/mod.rs:51 yields a chunk at this size.
const YIELD_THRESHOLD: usize = 32 << 10;

/// Only successful SQL exhaustion has a measurement. Discovery ends with its rows.
fn completed<S: Stream<Item = Result<FlightData, Status>> + Unpin>(
    messages: S,
    answer: Option<(Arc<Flight>, Charge)>,
) -> impl Stream<Item = Result<FlightData, Status>> {
    let mut messages = Some(messages);
    let mut largest = 0;
    stream::poll_fn(move |cx| {
        let Some(input) = &mut messages else { return Poll::Ready(None) };
        let end = match core::task::ready!(input.poll_next_unpin(cx)) {
            None => answer.as_ref().and_then(|(flight, _)| flight.cost.get().map(trailers)),
            Some(Err(error)) => Some(error),
            Some(Ok(data)) => {
                let Some((_, charge)) = &answer else { return Poll::Ready(Some(Ok(data))) };
                let bytes = data.encoded_len() + tonic::codec::HEADER_SIZE;
                largest = largest.max(bytes);
                // Tonic 0.14.7 coalesces up to 32 KiB plus the crossing message; the turn channel,
                // Hyper 1.11.1, h2 0.4.20 across its 400 KiB send buffer and one partly written
                // allocation can each hold one chunk.
                let bound = SEND_BUFFER_BYTES + 4 * (YIELD_THRESHOLD + largest);
                let Err(error) = charge.encode(bytes, bound) else {
                    return Poll::Ready(Some(Ok(data)));
                };
                Some(sql_error(&error))
            }
        };
        messages = None;
        Poll::Ready(end.map(Err))
    })
}

/// Tonic sends a stream's final `Err(status)` as trailers, including for OK.
fn trailers(cost: &Cost) -> Status {
    let Cost { blocks, bytes, peak } = cost;
    let json = serde_json::to_vec(&(blocks, bytes, peak))
        .expect("three unsigned integers are JSON values");
    let mut status = Status::ok("");
    let _ = status.metadata_mut().insert(
        COST,
        MetadataValue::try_from(Bytes::from(json))
            .expect("a JSON array of unsigned integers is printable ASCII"),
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
        return Err(Status::from(Refusal::header(name)));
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
