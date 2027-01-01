//! The query worker half of the node/worker boundary.

use core::fmt;
use std::collections::HashMap;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, Int32Array, OffsetSizeTrait, RecordBatch, StringArray,
    StringBuilder, UInt8Array,
};
use arrow::compute::kernels::comparison;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::encode::{self, DictionaryHandling, FlightDataEncoder, FlightDataEncoderBuilder};
use arrow_flight::error::FlightError;
use arrow_flight::sql::metadata::{
    GetTablesBuilder, SqlInfoDataBuilder, XdbcTypeInfo, XdbcTypeInfoDataBuilder,
};
use arrow_flight::sql::{
    Any, Command, CommandGetPrimaryKeys, CommandGetTables, Nullable, Searchable, SqlInfo,
    SqlSupportedTransaction, XdbcDataType, XdbcDatetimeSubcode,
};
use arrow_flight::{FlightData, SchemaAsIpc, SchemaResult};
use bytes::Bytes;
use datafusion::catalog::information_schema::InformationSchemaProvider;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::common::metadata::{FieldMetadata, ScalarAndMetadata};
use datafusion::common::{Constraint, DataFusionError, ScalarValue, hash_utils};
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions;
use datafusion::physical_expr::simplifier::PhysicalExprSimplifier;
use flatbuffers::VerifierOptions;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_executor::Worker;
use tonic::{Code, Status};

use crate::boundary::{Client, DeclarationInit, Failure, QueryPayload, Results, Task, Terminal};
use crate::error::Refusal;
use crate::session::control::{Cost, StatementControl};
use crate::session::planner::{ParameterFields, VersionPlanner};
use crate::session::{self, Declared, Session};
use crate::tables::Reading;
use crate::{call, flight, status};

/// Failure returned when loading a zygote or serving a worker call.
#[derive(Debug)]
pub enum WorkerError {
    /// Boundary socket framing or protocol error.
    Boundary(Failure),
    /// SQL template or declaration load failure.
    DataFusion(DataFusionError),
    /// Wasmtime worker executor setup failure.
    Wasm(sc_executor_common::error::WasmError),
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boundary(error) => fmt::Display::fmt(&error.clone().into_error(), f),
            Self::DataFusion(error) => fmt::Display::fmt(error, f),
            Self::Wasm(error) => fmt::Display::fmt(error, f),
        }
    }
}

impl core::error::Error for WorkerError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Boundary(_) => None,
            Self::DataFusion(error) => Some(error),
            Self::Wasm(error) => Some(error),
        }
    }
}

impl From<Failure> for WorkerError {
    fn from(error: Failure) -> Self {
        Self::Boundary(error)
    }
}

impl From<DataFusionError> for WorkerError {
    fn from(error: DataFusionError) -> Self {
        Self::DataFusion(error)
    }
}

impl From<sc_executor_common::error::WasmError> for WorkerError {
    fn from(error: sc_executor_common::error::WasmError) -> Self {
        Self::Wasm(error)
    }
}

/// Declaration state built once on the single-threaded zygote and inherited by every forked worker.
pub struct Loaded {
    state: SessionState,
    control: Arc<StatementControl>,
    versions: Arc<VersionPlanner>,
    executor: Arc<parking_lot::Mutex<Worker>>,
    declared: Option<Arc<Declared>>,
}

impl fmt::Debug for Loaded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Loaded")
            .field("declared", &self.declared.as_ref().map(|declared| declared.key))
            .finish_non_exhaustive()
    }
}

/// Loads the SQL session state, Wasmtime runtime, and optional head declarations and their called
/// runtime on the zygote.
///
/// Drops the temporary declaration client before returning so the frozen zygote holds no open
/// connections and no head facts.
pub fn load(socket: UnixStream) -> Result<Loaded, WorkerError> {
    let loaded = load_with(socket, Worker::try_new()?)?;
    warmup(&loaded.state)?;
    Ok(loaded)
}

fn load_with(socket: UnixStream, mut executor: Worker) -> Result<Loaded, WorkerError> {
    session::control::install_tracer();
    let DeclarationInit { ss58_format, client } = Client::connect_declaration(socket)?;
    let control = Arc::new(StatementControl::default());
    let versions = Arc::new(VersionPlanner::default());
    let mut state = session::template(ss58_format, &control, &versions)?;
    let declared = match client {
        Some(client) => {
            let client = Arc::new(client);
            let declared = Arc::new(Declared::load(&client, &versions, Reading::Ahead)?);
            // A head whose runtime does not answer still serves tables, and its calls say why.
            let (Ok(()) | Err(_)) = call::call_head(&client, &mut executor);
            state.register_catalog_list(Arc::clone(&declared.catalogs));
            Some(declared)
        }
        None => None,
    };
    Ok(Loaded {
        state,
        control,
        versions,
        executor: Arc::new(parking_lot::Mutex::new(executor)),
        declared,
    })
}

/// Makes what `DataFusion` keeps once it is made: the statics of a hash join, the thread's buffer for
/// the hashes of a batch and the row on which constants are evaluated. A worker that holds more
/// than its image after a statement serves no other.
fn warmup(state: &SessionState) -> Result<(), WorkerError> {
    let rt = runtime().map_err(|error| DataFusionError::External(Box::new(error)))?;
    rt.block_on(async {
        let sql = "SELECT a.n FROM (VALUES (1)) a(n) JOIN (VALUES (1)) b(n) ON a.n = b.n";
        let logical = state.create_logical_plan(sql).await?;
        let physical = state.create_physical_plan(&logical).await?;
        let stream = datafusion::physical_plan::execute_stream(physical, state.task_ctx())?;
        let schema = stream.schema();
        let mut encoded =
            encoded(schema, stream.map_err(|error| FlightError::from(sql_error(&error))));
        // Bound: drains the finite single-row warmup stream.
        while let Some(item) = encoded.next().await {
            let _ = item.map_err(|error| DataFusionError::External(Box::new(error)))?;
        }
        Ok::<(), DataFusionError>(())
    })?;
    let batch: ArrayRef = Arc::new(UInt8Array::from(vec![0; state.config().batch_size()]));
    hash_utils::with_hashes([&batch], &hash_utils::RandomState::default(), |_| Ok(()))?;
    let _ = PhysicalExprSimplifier::new(&Schema::empty()).simplify(expressions::lit(true))?;
    Ok(())
}

/// Maximum statement reuses one warm worker serves before exiting cleanly.
const MAX_REUSES: usize = 256;

/// Serves one or more statement calls inside a forked worker process.
pub fn serve(loaded: &Loaded, mut socket: UnixStream) -> Result<(), WorkerError> {
    let mut reuses: usize = 0;
    // Bound: each pass serves one statement and exits once any reuse predicate fails
    // or `reuses` reaches `MAX_REUSES`.
    loop {
        let Some(calls) = serve_one(loaded, socket)? else { break };
        if reuses >= MAX_REUSES || !shukuzo_workers::zygote::try_reuse(&calls) {
            break;
        }
        socket = calls;
        reuses += 1;
    }
    Ok(())
}

/// Serves the statement that `socket` brings, and gives `socket` back if it left nothing behind.
fn serve_one(loaded: &Loaded, socket: UnixStream) -> Result<Option<UnixStream>, WorkerError> {
    let (client, task, mut results) = match Client::connect_work(socket) {
        Ok(work) => work,
        Err(Failure::Closed) => return Ok(None),
        Err(error) => return Err(WorkerError::from(error)),
    };
    let client = Arc::new(client);
    let declaration_matches = loaded
        .declared
        .as_ref()
        .is_some_and(|declared| declared.key == client.open().declaration_key);
    let linked = loaded.executor.lock().head().map(|(hash, _)| *hash);
    let outcome = session::control::contained(|| run_task(loaded, &client, &mut results, task));
    loaded.versions.clear();
    loaded.control.reset();
    let clean_completion = matches!(outcome, Ok(Ok(_)));
    let terminal = match outcome {
        Ok(Ok(terminal)) => terminal,
        Ok(Err(status)) => Terminal::Refusal {
            code: i32::from(status.code()),
            message: String::from(status.message()),
        },
        Err(error) => Terminal::Refusal {
            code: i32::from(Code::Internal),
            message: format!("query worker panicked: {}", crate::error::wording(&error)),
        },
    };
    let sent_ok = match results.send_terminal(terminal) {
        Ok(()) => true,
        Err(Failure::Closed) => false,
        Err(error) => return Err(WorkerError::from(error)),
    };
    let calls = Arc::into_inner(client).map(Client::into_socket);
    let head_kept = loaded.executor.lock().head().map(|(hash, _)| *hash) == linked;
    let pool_empty = loaded.state.runtime_env().memory_pool.reserved() == 0;
    let statement_ok = clean_completion && sent_ok && declaration_matches;
    let state_clean = head_kept && pool_empty;
    Ok(calls.filter(|_| statement_ok && state_clean))
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread().event_interval(1).build()
}

fn select_declared(loaded: &Loaded, client: &Arc<Client>) -> Result<Arc<Declared>, Status> {
    if let Some(existing) = &loaded.declared
        && existing.key == client.open().declaration_key
    {
        return Ok(Arc::clone(existing));
    }
    Declared::load(client, &loaded.versions, Reading::Named)
        .map(Arc::new)
        .map_err(|error| sql_error(&error))
}

fn open_session(loaded: &Loaded, declared: Arc<Declared>, client: &Arc<Client>) -> Session {
    let mut state = loaded.state.clone();
    // A write to a clone copies the function maps every statement shares.
    if loaded.declared.as_ref().is_none_or(|existing| existing.key != declared.key) {
        state.register_catalog_list(Arc::clone(&declared.catalogs));
    }
    Session::from_state(
        state,
        Arc::clone(&loaded.control),
        Arc::clone(&loaded.executor),
        declared,
        Arc::clone(client),
    )
}

fn run_prepare(
    loaded: &Loaded,
    declared: Arc<Declared>,
    client: &Arc<Client>,
    rt: &tokio::runtime::Runtime,
    sql: &str,
) -> Result<Terminal, Status> {
    let session = open_session(loaded, declared, client);
    let schemas = rt.block_on(session.schemas(sql, None)).map_err(|error| sql_error(&error))?;
    let (dataset, parameters) = match schemas {
        Some((schema, fields)) => {
            (schema_bytes(&schema)?, schema_bytes(&parameter_fields(fields)?)?)
        }
        None => (Vec::new(), Vec::new()),
    };
    Ok(Terminal::Prepared { dataset, parameters })
}

fn run_describe(
    loaded: &Loaded,
    declared: Arc<Declared>,
    client: &Arc<Client>,
    rt: &tokio::runtime::Runtime,
    query: QueryPayload,
) -> Result<Terminal, Status> {
    let schema = match query {
        QueryPayload::Sql { sql, parameters } => {
            let bound = decode_parameters(Bytes::from(parameters))?;
            let session = open_session(loaded, declared, client);
            let schema =
                rt.block_on(session.schema(&sql, bound)).map_err(|error| sql_error(&error))?;
            schema_bytes(&schema)?
        }
        QueryPayload::Discovery(raw) => {
            let cmd = decode_command(&raw)?;
            let batch = rt.block_on(discovery(cmd, &declared, client))?;
            schema_bytes(&batch.schema())?
        }
    };
    Ok(Terminal::Schema(schema))
}

fn send_flight_data(results: &mut Results, data: &FlightData) -> Result<(), Status> {
    if data.encoded_len() > flight::MAX_RESULT_BYTES {
        return Err(Status::resource_exhausted(format!(
            "Flight result message exceeds {} bytes.",
            flight::MAX_RESULT_BYTES
        )));
    }
    results.send_flight_data(data).map_err(|error| sql_error(&error.into_error()))
}

/// The values that lists with these `offsets` name, out of those their batch shares.
fn listed<Offset: OffsetSizeTrait>(offsets: &[Offset], values: &ArrayRef) -> ArrayRef {
    let [start, end] = [offsets.first(), offsets.last()]
        .map(|offset| offset.expect("lists have one offset more than rows").as_usize());
    values.slice(start, end - start)
}

/// The bytes the rows of `batch`, a slice of one of `whole` rows, take in a message.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match names the nested Arrow layouts")]
fn row_bytes(batch: &RecordBatch, whole: usize) -> Result<usize, FlightError> {
    let mut bytes = 0;
    let mut arrays = Vec::from(batch.columns());
    // Bound: each pass measures one array of the finite nesting of the columns.
    while let Some(array) = arrays.pop() {
        let rows = array.len();
        match array.data_type() {
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                bytes += rows * size_of::<i32>();
                arrays.push(listed(list.offsets(), list.values()));
            }
            DataType::LargeList(_) => {
                let list = array.as_list::<i64>();
                bytes += rows * size_of::<i64>();
                arrays.push(listed(list.offsets(), list.values()));
            }
            DataType::Map(_, _) => {
                let map = array.as_map();
                bytes += rows * size_of::<i32>();
                arrays.extend([map.keys(), map.values()].map(|side| listed(map.offsets(), side)));
            }
            DataType::FixedSizeList(_, _) => {
                arrays.push(Arc::clone(array.as_fixed_size_list().values()));
            }
            DataType::Struct(_) => arrays.extend_from_slice(array.as_struct().columns()),
            // The dictionary itself is a message of its own.
            DataType::Dictionary(_, _) => bytes += rows * size_of::<i64>(),
            // Every message carries all the items, so a cut saves nothing of them.
            DataType::ListView(_) | DataType::LargeListView(_) => bytes += rows * size_of::<u128>(),
            // A slice reports the values of its whole batch.
            DataType::RunEndEncoded(_, _) | DataType::Union(_, _) => {
                let shared = array.to_data().get_slice_memory_size()?;
                bytes += shared / whole * batch.num_rows();
            }
            _ => bytes += array.to_data().get_slice_memory_size()?,
        }
    }
    Ok(bytes)
}

/// Halves `batch` until each part fits a message or is one row.
fn parts(batch: RecordBatch) -> Result<Vec<RecordBatch>, FlightError> {
    let whole = batch.num_rows();
    let mut fitting = Vec::new();
    let mut left = vec![batch];
    // Bound: each pass keeps a part or cuts it into two of fewer rows.
    while let Some(part) = left.pop() {
        let rows = part.num_rows();
        if rows > 1 && row_bytes(&part, whole)? > encode::GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES {
            left.push(part.slice(rows / 2, rows - rows / 2));
            left.push(part.slice(0, rows / 2));
        } else {
            fitting.push(part);
        }
    }
    Ok(fitting)
}

/// Encodes `batches` in messages cut by the size of their rows. The encoder's own cut gives every
/// message as many rows as the next, however large they are.
fn encoded<Batches: futures::Stream<Item = Result<RecordBatch, FlightError>> + Send + 'static>(
    schema: arrow::datatypes::SchemaRef,
    batches: Batches,
) -> FlightDataEncoder {
    let cut = batches
        .map(|batch| batch.and_then(parts))
        .map_ok(|fitting| stream::iter(fitting.into_iter().map(Ok)));
    FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .with_dictionary_handling(DictionaryHandling::Resend)
        .with_max_flight_data_size(usize::MAX)
        .build(cut.try_flatten())
}

fn send_batches<
    Batches: futures::Stream<Item = Result<RecordBatch, FlightError>> + Send + Unpin + 'static,
>(
    results: &mut Results,
    rt: &tokio::runtime::Runtime,
    schema: arrow::datatypes::SchemaRef,
    mut batches: Batches,
) -> Result<(), Status> {
    // Poll until the first non-empty batch (or end of stream) before emitting the schema frame so
    // errors and serving preemptions before any row is produced happen before the client sees any
    // frame.
    // Bound: each pass consumes one batch from the finite statement stream.
    let first = loop {
        match rt.block_on(batches.next()) {
            Some(Ok(batch)) if batch.num_rows() == 0 => {}
            Some(Ok(batch)) => break Some(batch),
            Some(Err(error)) => return Err(Status::from(error)),
            None => break None,
        }
    };
    let mut encoded = encoded(schema, stream::iter(first.map(Ok)).chain(batches));
    // Bound: one IPC message per pass until the finite statement stream ends.
    while let Some(item) = rt.block_on(encoded.next()) {
        send_flight_data(results, &item.map_err(Status::from)?)?;
    }
    Ok(())
}

fn run_execute(
    loaded: &Loaded,
    declared: Arc<Declared>,
    client: &Arc<Client>,
    results: &mut Results,
    rt: &tokio::runtime::Runtime,
    query: QueryPayload,
) -> Result<Terminal, Status> {
    match query {
        QueryPayload::Sql { sql, parameters } => {
            let bound = decode_parameters(Bytes::from(parameters))?;
            let session = open_session(loaded, declared, client);
            let control = Arc::clone(session.control());
            let batches =
                rt.block_on(session.stream(&sql, bound)).map_err(|error| sql_error(&error))?;
            let schema = batches.schema();
            send_batches(
                results,
                rt,
                schema,
                batches.map_err(|error| FlightError::from(sql_error(&error))),
            )?;
            let Cost { blocks, bytes, peak } = Cost::measured(&control);
            Ok(Terminal::Cost { blocks, bytes, peak })
        }
        QueryPayload::Discovery(raw) => {
            let cmd = decode_command(&raw)?;
            let batch = rt.block_on(discovery(cmd, &declared, client))?;
            let schema = status::attach(&batch.schema(), &status::value(client.open(), &[]));
            let batch = batch
                .with_schema(Arc::clone(&schema))
                .map_err(|error| Status::internal(format!("{error}")))?;
            send_batches(results, rt, schema, stream::iter([Ok(batch)]))?;
            Ok(Terminal::Done)
        }
    }
}

fn run_task(
    loaded: &Loaded,
    client: &Arc<Client>,
    results: &mut Results,
    task: Task,
) -> Result<Terminal, Status> {
    let declared = select_declared(loaded, client)?;
    let rt = runtime().map_err(|error| Status::internal(format!("{error}")))?;
    match task {
        Task::Prepare { sql } => run_prepare(loaded, declared, client, &rt, &sql),
        Task::Describe { query } => run_describe(loaded, declared, client, &rt, query),
        Task::Execute { query } => run_execute(loaded, declared, client, results, &rt, query),
    }
}

fn sql_error(error: &DataFusionError) -> Status {
    Status::from(crate::error::wording(error))
}

fn invalid(error: &dyn fmt::Display) -> Status {
    Status::invalid_argument(format!("{error}"))
}

fn schema_bytes(schema: &Schema) -> Result<Vec<u8>, Status> {
    let options = IpcWriteOptions::default();
    let ipc = SchemaAsIpc::new(schema, &options);
    let result =
        SchemaResult::try_from(ipc).map_err(|error| Status::internal(format!("{error}")))?;
    Ok(Vec::from(result.schema.as_ref()))
}

fn decode_command(bytes: &[u8]) -> Result<Command, Status> {
    let any = Any::decode(bytes).map_err(|error| invalid(&error))?;
    Command::try_from(any).map_err(|error| invalid(&error))
}

fn parameter_fields(mut parameters: ParameterFields) -> Result<Schema, Status> {
    let mut fields = Vec::with_capacity(parameters.inferred.len());
    for ordinal in 1..=parameters.count {
        let id = format!("${ordinal}");
        let Some(field) = parameters.inferred.remove(&ordinal) else {
            return Err(Status::invalid_argument(format!("cannot determine the type of {id}")));
        };
        fields.push(Arc::unwrap_or_clone(field).with_name(id));
    }
    Ok(Schema::new(fields))
}

/// Decodes length-delimited `FlightData` schema + 1-row batch messages into scalar parameters.
pub(crate) fn decode_parameters(mut bytes: Bytes) -> Result<Vec<ScalarAndMetadata>, Status> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let first = FlightData::decode_length_delimited(&mut bytes).map_err(|error| invalid(&error))?;
    let row = FlightData::decode_length_delimited(&mut bytes).map_err(|error| invalid(&error))?;
    if !bytes.is_empty() {
        return Err(Status::invalid_argument(
            "parameters require exactly one Arrow row in one batch",
        ));
    }
    let schema = decode_parameter_schema(&first)?;
    let batch = decode_parameter_batch(&row, schema)?;
    let batch_schema = batch.schema();
    let mut values = Vec::with_capacity(batch.num_columns());
    // reason: a batch holds one column for each field of its schema.
    for (column, field) in batch.columns().iter().zip(batch_schema.fields()) {
        let value = ScalarValue::try_from_array(column, 0).map_err(|error| sql_error(&error))?;
        values.push(ScalarAndMetadata::new(value, Some(FieldMetadata::from(field.as_ref()))));
    }
    Ok(values)
}

fn verifier_options() -> VerifierOptions {
    VerifierOptions {
        max_apparent_size: flight::MAX_MESSAGE_BYTES,
        // reason: flatbuffers VerifierOptions: only the size bound differs from upstream defaults.
        ..Default::default()
    }
}

fn decode_parameter_schema(first: &FlightData) -> Result<Schema, Status> {
    let options = verifier_options();
    let message = arrow::ipc::root_as_message_with_opts(&options, &first.data_header)
        .map_err(|error| invalid(&error))?;
    let Some(received) = message.header_as_schema() else {
        return Err(Status::invalid_argument("parameters require a schema before their row"));
    };
    // reason: the Flight decoder reads buffers in host byte order whatever the schema states.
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
    if let Some(fields) = received.fields() {
        check_parameter_fields(&fields)?;
    }
    arrow::ipc::convert::try_fb_to_schema(received).map_err(|error| invalid(&error))
}

fn check_parameter_fields(
    fields: &flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<arrow::ipc::Field<'_>>>,
) -> Result<(), Status> {
    let mut stack: Vec<arrow::ipc::Field<'_>> = fields.iter().collect();
    // Bound: each pop checks one field in the finite Arrow flatbuffer schema tree.
    while let Some(field) = stack.pop() {
        if let Some(binary) = field.type_as_fixed_size_binary()
            && binary.byteWidth() < 0_i32
        {
            return Err(Status::invalid_argument("fixed-size binary width must be nonnegative"));
        }
        if let Some(list) = field.type_as_fixed_size_list()
            && list.listSize() < 0_i32
        {
            return Err(Status::invalid_argument("fixed-size list length must be nonnegative"));
        }
        if let Some(children) = field.children() {
            stack.extend(children.iter());
        }
    }
    Ok(())
}

fn decode_parameter_batch(row: &FlightData, schema: Schema) -> Result<RecordBatch, Status> {
    let options = verifier_options();
    let message = arrow::ipc::root_as_message_with_opts(&options, &row.data_header)
        .map_err(|error| invalid(&error))?;
    let Some(batch) = message.header_as_record_batch() else {
        return Err(Status::invalid_argument("parameters carry one schema and record batches"));
    };
    if batch.length() != 1 {
        return Err(Status::invalid_argument("parameters require one Arrow row"));
    }
    let dictionaries = HashMap::default();
    arrow_flight::utils::flight_data_to_arrow_batch(row, Arc::new(schema), &dictionaries)
        .map_err(|error| invalid(&error))
}

async fn discovery(
    command: Command,
    declared: &Declared,
    client: &Arc<Client>,
) -> Result<RecordBatch, Status> {
    let batch = {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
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
                builder.append(SqlInfo::SqlIdentifierQuoteChar, "\"");
                builder.append(SqlInfo::SqlSearchStringEscape, "\\");
                let data = builder.build().map_err(|error| Status::internal(format!("{error}")))?;
                command.into_builder(&data).build()
            }
            Command::CommandGetXdbcTypeInfo(command) => type_info(command.data_type),
            Command::CommandGetImportedKeys(_)
            | Command::CommandGetExportedKeys(_)
            | Command::CommandGetCrossReference(_) => Ok(references()),
            listing @ (Command::CommandGetCatalogs(_)
            | Command::CommandGetPrimaryKeys(_)
            | Command::CommandGetDbSchemas(_)
            | Command::CommandGetTables(_)) => {
                declared.bind_catalog(client);
                catalog(&declared.catalogs, listing).await?
            }
            other => return Err(Status::from(Refusal::unanswered(other.type_url()))),
        }
    };
    batch.map_err(|error| Status::internal(format!("{error}")))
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
    RecordBatch::new_empty(Arc::new(Schema::new(vec![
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

pub(crate) async fn primary_keys(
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

#[derive(Clone, Copy)]
enum Columns {
    Included,
    Omitted,
}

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
            Columns::Omitted => Arc::new(Schema::empty()),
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

#[cfg(test)]
pub(crate) mod tests {
    use std::os::unix::net::UnixStream;

    use datafusion::catalog::CatalogProviderList;
    use shukuzo_executor::Worker;

    use crate::worker::{Loaded, WorkerError, load_with};

    pub(crate) fn load_in_process(socket: UnixStream) -> Result<Loaded, WorkerError> {
        load_with(socket, Worker::in_process()?)
    }

    pub(crate) fn catalogs(loaded: &Loaded) -> &dyn CatalogProviderList {
        loaded.declared.as_ref().unwrap().catalogs.as_ref()
    }
}
