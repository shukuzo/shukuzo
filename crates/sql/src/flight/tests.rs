use core::pin::Pin;
use core::sync::atomic::AtomicU64;
use core::time::Duration;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, BinaryViewArray, DictionaryArray,
    FixedSizeListArray, Int8Array, ListArray, RecordBatch, StringArray, StringViewArray,
    StructArray, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    DataType, Field, Int8Type, Schema, SchemaRef, UInt32Type, UInt64Type, UnionFields, UnionMode,
};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder, FlightRecordBatchStream};
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService as _, FlightServiceServer};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, Command,
    CommandGetTables, CommandPreparedStatementQuery, CommandStatementQuery,
    DoPutPreparedStatementResult, ProstMessageExt as _,
};
use arrow_flight::{FlightData, FlightDescriptor, Ticket};
use datafusion::common::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{self, ColumnarValue, Volatility};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::parser::DFParserBuilder;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use frame_metadata::{RuntimeMetadata, v14};
use futures::{StreamExt as _, TryStreamExt as _, stream};
use prost::Message;
use scale_info::{TypeDef, TypeInfo};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::pruning::Pruning;
use shukuzo_test_utils::allocations;
use sp_storage::well_known_keys;
use tonic::{Request, Status};

use crate::flight::{self, Connection, Server};
use crate::session::{self, Head};

#[global_allocator]
static ALLOCATOR: allocations::Counting<std::alloc::System> =
    allocations::Counting(std::alloc::System);

mod answers;

fn status(schema: &Schema) -> serde_json::Value {
    serde_json::from_str(&schema.metadata()[crate::status::STATUS]).unwrap()
}

fn encode(
    batches: SendableRecordBatchStream,
    options: IpcWriteOptions,
) -> Pin<Box<dyn futures::Stream<Item = Result<FlightData, Status>> + Send>> {
    Box::pin(flight::encode(batches, options))
}

impl Server {
    pub(crate) async fn assert_pin_refusal(
        store: Arc<shukuzo_store::Store>,
        refusal: DataFusionError,
        expected: tonic::Code,
    ) {
        let mut head = Head::new(store);
        let failure = Arc::new(refusal);
        head.template_mut().scalar_functions().get_or_insert_default().push(Arc::new(
            logical_expr::create_udf(
                "pin_block",
                Vec::new(),
                DataType::UInt32,
                Volatility::Volatile,
                Arc::new(move |_| Err(DataFusionError::Shared(Arc::clone(&failure)))),
            ),
        ));
        let server =
            Self::new(Arc::new(head), 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
        let connection = Arc::new(Connection::new(16 << 20));
        let ticket = tickets(&server, &connection, "SELECT pin_block()", 1).await.pop().unwrap();
        let batches = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
        let status = batches.try_collect::<Vec<_>>().await.unwrap_err();
        assert_eq!(status.code(), expected, "{status}");
        assert!(status.message().contains("client refused to pin the block"), "{status}");
    }

    fn with_ipc_options(mut self, ipc_options: IpcWriteOptions) -> Self {
        Arc::get_mut(&mut self.planning).unwrap().ipc_options = ipc_options;
        self
    }
}

fn connected<T>(value: T, connection: &Arc<Connection>) -> Request<T> {
    let mut request = Request::new(value);
    let _ = request.extensions_mut().insert(Arc::clone(connection));
    request
}

fn describe(connection: &Arc<Connection>, query: &str) -> Request<FlightDescriptor> {
    connected(
        FlightDescriptor::new_cmd(
            CommandStatementQuery { query: query.into(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        ),
        connection,
    )
}

fn create_statement(connection: &Arc<Connection>, sql: &str) -> Request<arrow_flight::Action> {
    let request = ActionCreatePreparedStatementRequest { query: sql.into(), transaction_id: None };
    connected(
        arrow_flight::Action::new("CreatePreparedStatement", request.as_any().encode_to_vec()),
        connection,
    )
}

#[tokio::test]
async fn flight_prepared_schemas_describe_the_query_and_its_parameters() {
    let (_scratch, store) = crate::history::tests::genesis_store_at(0, 10);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let block = Field::new("$1", DataType::UInt32, true);
    let typed = Schema::new(vec![block.clone()]);
    let pair = Schema::new(vec![block.clone(), block.with_name("$2")]);
    let signed = Schema::new(vec![Field::new("$1", DataType::Int64, true)]);
    let zero: &[u32] = &[0];
    for (clause, expected, values, end) in [
        ("WHERE block = 0", Some(&Schema::empty()), &[][..], 1),
        ("WHERE block = $1", Some(&typed), zero, 1),
        ("WHERE block >= $1 AND block < $2", Some(&pair), &[0, 10], 10),
        ("WHERE block >= $1 AND block < $1 + CAST(10 AS INT UNSIGNED)", Some(&typed), zero, 10),
        ("WHERE block < $1 + 10", Some(&signed), zero, 10),
        ("WHERE block >= $1 AND block < $1 + 10", Some(&typed), zero, 10),
        ("WHERE block < $1 + 10 AND block >= $1", Some(&signed), zero, 10),
        ("WHERE block = $1 GROUP BY block, hash HAVING block < $1 + 10", Some(&typed), zero, 1),
        ("WHERE block = $1 ORDER BY (SELECT $1 + 10)", Some(&typed), zero, 1),
        ("WHERE block = $1 AND $1 IS NOT NULL", Some(&typed), zero, 1),
        ("WHERE $1 IS NOT NULL AND block = $1", Some(&typed), zero, 1),
        ("WHERE block = $1 AND $1 IS DISTINCT FROM NULL", Some(&typed), zero, 1),
        ("WHERE ($1 IS DISTINCT FROM NULL) AND block = $1", Some(&typed), zero, 1),
        ("WHERE block = $1 AND $1 = $2 AND block = $2", Some(&pair), &[0, 0], 1),
        ("WHERE $1 = $2 AND block = $1 AND block = $2", Some(&pair), &[0, 0], 1),
        ("WHERE block = $01 AND $1 IS NOT NULL", Some(&typed), zero, 1),
        ("VERSION AS OF $1", None, zero, 1),
    ] {
        let sql = format!("SELECT block, hash FROM blocks {clause}");
        let mut replies =
            server.do_action(create_statement(&connection, &sql)).await.unwrap().into_inner();
        let body = replies.try_next().await.unwrap().unwrap().body;
        let Command::ActionCreatePreparedStatementResult(prepared) =
            flight::command(&body).unwrap()
        else {
            panic!("expected a prepared statement");
        };
        let id = prepared.prepared_statement_handle;
        if let Some(schema) = expected {
            let ipc = arrow_flight::IpcMessage(prepared.parameter_schema);
            assert_eq!(&Schema::try_from(ipc).unwrap(), schema, "{sql}");
        } else {
            assert!(prepared.parameter_schema.is_empty());
            assert!(prepared.dataset_schema.is_empty());
        }
        if !values.is_empty() {
            let batch =
                RecordBatch::try_from_iter(values.iter().enumerate().map(|(index, &value)| {
                    let column: ArrayRef = Arc::new(UInt32Array::from(vec![value]));
                    (format!("${}", index + 1), column)
                }))
                .unwrap();
            bind(&connection, flight::handle(&id).unwrap(), &batch).unwrap();
        }
        let command = CommandPreparedStatementQuery { prepared_statement_handle: id };
        let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
        let request = connected(descriptor, &connection);
        let info = server.get_flight_info(request).await.unwrap().into_inner();
        if expected.is_some() {
            assert_eq!(prepared.dataset_schema, info.schema);
            assert_eq!(info.clone().try_decode_schema().unwrap().fields().len(), 2);
        }
        let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
        let data = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
        let mut batches =
            FlightRecordBatchStream::new_from_flight_data(statement_data(data).map(Ok));
        let batch = batches.try_next().await.unwrap().unwrap();
        let blocks = batch.column(0).as_primitive::<UInt32Type>();
        assert!(blocks.values().iter().copied().eq(0..end), "{sql}: {blocks:?}");
        assert!(batches.try_next().await.unwrap().is_none());
    }
    let limit = session::pool::SESSION_BYTES;
    let tight = Server::new(
        Arc::clone(&server.planning.head),
        server.planning.bytes,
        limit,
        None,
        tokio::runtime::Handle::current(),
    );
    let sql = "SELECT key_0 FROM changes.Ledger.Map WHERE block BETWEEN 1 AND 2";
    let schema = tight.get_schema(describe(&connection, sql)).await.unwrap_err();
    let prepare = tight.do_action(create_statement(&connection, sql)).await.err().unwrap();
    for error in [schema, prepare] {
        assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");
        assert!(error.message().starts_with(&format!(
            "Query memory on this node is {limit} bytes, of which 0 are free. This statement holds {limit} bytes and asked for "
        )), "{error}");
    }
}

#[tokio::test]
async fn flight_refused_preparation_leaves_no_handle() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT missing FROM blocks";
    let expected = server.get_schema(describe(&connection, sql)).await.unwrap_err();
    let error = server.do_action(create_statement(&connection, sql)).await.err().unwrap();
    assert_eq!(error.code(), expected.code());
    assert_eq!(error.message(), expected.message());
    let request = create_statement(&connection, "SELECT block FROM blocks WHERE block = ?");
    let error = server.do_action(request).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), "Unknown placeholder: ?");
    let mut request = create_statement(&connection, "SELECT 1");
    let _ = request.metadata_mut().insert("shukuzo-at", "invalid".parse().unwrap());
    let error = server.do_action(request).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    for (sql, id) in [
        ("SELECT $1", "$1"),
        ("SELECT block FROM blocks WHERE block = $2", "$1"),
        ("SELECT block FROM blocks WHERE block = $1 AND $1 = $2", "$2"),
    ] {
        let error = server.do_action(create_statement(&connection, sql)).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            error.message(),
            format!(
                "cannot determine the type of {id}; use it where the statement gives it a type"
            )
        );
    }
    let limit = flight::MAX_MESSAGE_BYTES / size_of::<Field>();
    for ordinal in [limit + 1, usize::MAX] {
        let request = create_statement(&connection, &format!("SELECT ${ordinal}"));
        let error = server.do_action(request).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    }
    assert!(connection.statements.lock().is_empty());
}

#[tokio::test]
async fn flight_names_the_first_unsupported_header_in_name_order() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let mut request = describe(&connection, "SELECT 1");
    let _ = request
        .metadata_mut()
        .insert("shukuzo-z", tonic::metadata::MetadataValue::from_static("z"));
    let _ = request
        .metadata_mut()
        .insert("shukuzo-a", tonic::metadata::MetadataValue::from_static("a"));

    let error = server.get_schema(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "header shukuzo-a: the node reads one header, shukuzo-at (a block number or hash)."
    );
}

#[tokio::test]
async fn session_charges_its_supplied_pool() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    let declared = head.declared(None).unwrap().unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
    let session = head.served(&declared, Arc::clone(&pool)).unwrap();
    assert!(Arc::ptr_eq(&pool, &session.state().runtime_env().memory_pool));
    assert_eq!(pool.reserved(), 0);
    let mut batches = session.stream("SELECT 7 AS value", Vec::new()).await.unwrap();
    let batch = tokio::time::timeout(Duration::from_secs(3), batches.try_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(pool.reserved() >= batch.get_array_memory_size());
    assert!(pool.reserved() > 0);
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.schema().field(0).name(), "value");
    assert_eq!(
        arrow::array::as_primitive_array::<arrow::datatypes::Int64Type>(batch.column(0).as_ref())
            .value(0),
        7
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), batches.try_next())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    drop((batch, batches));
    assert_eq!(pool.reserved(), 0);
}

/// Direct calls see the status that tonic sends as trailers.
fn statement_data(
    messages: <Server as arrow_flight::flight_service_server::FlightService>::DoGetStream,
) -> impl futures::Stream<Item = FlightData> {
    stream::unfold(messages, async |mut messages| {
        match messages.next().await.expect("a statement ends with its cost") {
            Ok(data) => Some((data, messages)),
            Err(status) => {
                assert_eq!(status.code(), tonic::Code::Ok, "{status}");
                assert!(status.metadata().contains_key(flight::COST));
                assert!(messages.next().await.is_none());
                None
            }
        }
    })
}

#[tokio::test]
async fn flight_completed_reader_returns_capacity_and_preserves_rows() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let session = server.planning.head.session(None, server.planning.bytes).unwrap().unwrap();
    let definition = Arc::clone(&session.state().scalar_functions()["to_timestamp"]);
    drop(session.schema("SELECT 7 AS value", Vec::new()).await.unwrap());
    let info = server
        .get_flight_info(describe(&connection, "SELECT 7 AS value"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(server.planning.queries.held(), 0);
    let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
    let data = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
    let mut batches = FlightRecordBatchStream::new_from_flight_data(statement_data(data).map(Ok));
    let batch = tokio::time::timeout(Duration::from_secs(3), batches.try_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.schema().field(0).name(), "value");
    assert_eq!(
        arrow::array::as_primitive_array::<arrow::datatypes::Int64Type>(batch.column(0).as_ref())
            .value(0),
        7
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(3), batches.try_next())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    drop(batches);
    assert_eq!(server.planning.queries.held(), 0);
    let reused = server.planning.head.session(None, server.planning.bytes).unwrap().unwrap();
    assert!(Arc::ptr_eq(&definition, &reused.state().scalar_functions()["to_timestamp"]));
}

#[tokio::test]
async fn flight_varchar_casts_use_utf8() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT CAST('text' AS VARCHAR) AS value";
    let described = server.get_schema(describe(&connection, sql)).await.unwrap().into_inner();
    assert_eq!(Schema::try_from(described).unwrap().field(0).data_type(), &DataType::Utf8);
    let info = server.get_flight_info(describe(&connection, sql)).await.unwrap().into_inner();
    assert_eq!(info.clone().try_decode_schema().unwrap().field(0).data_type(), &DataType::Utf8);
    let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
    let data = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
    let mut batches = FlightRecordBatchStream::new_from_flight_data(statement_data(data).map(Ok));
    let batch = batches.try_next().await.unwrap().unwrap();
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8);
    let values = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(values.value(0), "text");
    assert!(batches.try_next().await.unwrap().is_none());
}

#[test]
fn flight_prepared_inputs_are_bounded_and_refunded() {
    let connection = Connection::new(16 << 10);
    let pool = Arc::clone(&connection.prepared);
    let sequence = AtomicU64::new(0);
    let id = connection.prepare(&sequence, "x".repeat(10 << 10)).unwrap();
    let held = pool.reserved();
    assert!(held >= 10 << 10);
    assert_eq!(
        connection.prepare(&sequence, "x".repeat(10 << 10)).unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(connection.statement(&id).unwrap_err().code(), tonic::Code::ResourceExhausted);
    assert_eq!(pool.reserved(), held);
    drop(connection);
    assert_eq!(pool.reserved(), 0);
}

fn bind(connection: &Connection, id: u64, batch: &RecordBatch) -> Result<(), Status> {
    let [schema, row] =
        arrow_flight::utils::batches_to_flight_data(&batch.schema(), vec![batch.clone()])
            .unwrap()
            .try_into()
            .unwrap();
    let checked = flight::Parameters::try_new(&schema)?.batch(&row)?;
    connection.bind(id, flight::binding(schema, row, &checked))
}

#[tokio::test]
async fn flight_refuses_a_list_schema_before_its_row() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let id = connection.prepare(&server.sequence, String::from("SELECT $1")).unwrap();
    let command = CommandPreparedStatementQuery { prepared_statement_handle: id.into() };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let mut client = FlightServiceClient::new(FlightServiceServer::new(server));
    let list = ListArray::from_iter_primitive::<UInt32Type, _, _>([Some(vec![Some(7)])]);
    let column: ArrayRef = Arc::new(list);
    let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
    let mut data =
        arrow_flight::utils::batches_to_flight_data(&batch.schema(), vec![batch]).unwrap();
    data[0].flight_descriptor = Some(descriptor);
    let input = stream::iter(data).take(1);
    let error = client.do_put(connected(input, &connection)).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "parameter \"value\" has type List; parameters bind flat scalar types"
    );
}

#[tokio::test]
async fn flight_rejects_malformed_tickets_and_unknown_blocks() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let ticket = |bytes: Vec<u8>| {
        let query = arrow_flight::sql::TicketStatementQuery { statement_handle: bytes.into() };
        connected(Ticket::new(query.as_any().encode_to_vec()), &connection)
    };
    let command = CommandGetTables::default().as_any().encode_length_delimited_to_vec();
    let mut extra = vec![0];
    extra.extend_from_slice(&command);
    extra.push(0);
    let invalid = "expected a result ticket";
    for (bytes, message) in [
        (vec![], invalid),
        (vec![1], invalid),
        (vec![32, 0], invalid),
        (vec![0, 1], "buffer underflow"),
        (extra, invalid),
    ] {
        let error = server.do_get(ticket(bytes)).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
        assert!(error.message().contains(message), "{error}");
    }
    let hash = sp_core::H256::repeat_byte(7);
    let mut unknown = vec![32];
    unknown.extend_from_slice(hash.as_bytes());
    unknown.extend_from_slice(&command);
    let mut stream = server.do_get(ticket(unknown)).await.unwrap().into_inner();
    let error = stream.try_next().await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert!(error.message().contains(&format!("block {hash:#x} is unknown")), "{error}");
}

#[test]
fn flight_prepared_binding_preserves_old_values_on_refusal() {
    let connection = Connection::new(16 << 10);
    let pool = Arc::clone(&connection.prepared);
    let id = connection.prepare(&AtomicU64::new(0), "SELECT $1".into()).unwrap();
    let number = flight::handle(&id).unwrap();
    let batch = |text: String| {
        let values: ArrayRef = Arc::new(StringArray::from(vec![text]));
        RecordBatch::try_from_iter([("value", values)]).unwrap()
    };
    bind(&connection, number, &batch("before".into())).unwrap();
    let held = pool.reserved();
    assert!(bind(&connection, number, &batch("x".repeat(32 << 10))).is_err());
    assert_eq!(pool.reserved(), held);
    let (sql, parameters, memory) = connection.statement(&id).unwrap();
    let parameters = flight::values(parameters).unwrap();
    assert_eq!(parameters[0].value, datafusion::common::ScalarValue::Utf8(Some("before".into())));
    drop(connection);
    assert!(pool.reserved() > 0);
    drop((sql, parameters, memory));
    assert_eq!(pool.reserved(), 0);
}

/// Every decoded message after the schema: its payload and application metadata.
async fn messages(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    codec: Option<arrow::ipc::CompressionType>,
) -> Vec<(DecodedPayload, Vec<u8>)> {
    let input = RecordBatchStreamAdapter::new(schema, stream::iter(batches.into_iter().map(Ok)));
    let options = IpcWriteOptions::default().try_with_compression(codec).unwrap();
    let encoded = encode(Box::pin(input), options).inspect_ok(move |message| {
        let header = arrow::ipc::root_as_message(&message.data_header).unwrap();
        assert_eq!(
            header.version(),
            arrow::ipc::MetadataVersion::V5,
            "every message must use IPC V5"
        );
        let batch = header.header_as_record_batch().or_else(|| {
            header.header_as_dictionary_batch().and_then(|dictionary| dictionary.data())
        });
        if let Some(batch) = batch {
            assert_eq!(
                batch.compression().map(|value| value.codec()),
                codec,
                "every batch must use the selected codec"
            );
        }
    });
    let mut decoded = FlightDataDecoder::new(encoded.map_err(Into::into));
    let first = decoded.next().await.unwrap().unwrap();
    let DecodedPayload::Schema(schema) = first.payload else { panic!("schema message first") };
    assert_eq!(schema.metadata()["shukuzo.status"], "{}");
    assert!(first.inner.app_metadata.is_empty(), "the schema message states status once");
    let mut received = Vec::new();
    while let Some(data) = decoded.try_next().await.unwrap() {
        received.push((data.payload, data.inner.app_metadata.to_vec()));
    }
    received
}

#[tokio::test]
async fn flight_preserves_batch_boundaries_and_dictionaries() {
    let fields = vec![
        Field::new(
            "value",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            true,
        )
        .with_metadata(HashMap::from([("logical".into(), "choice".into())])),
    ];
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([("shukuzo.status".into(), "{}".into())]),
    ));
    let mut batches = Vec::new();
    // reason: the first batch is empty, before any dictionary has been sent; the fifth is a
    // zero-row slice whose dictionary still holds a value, and the last repeats a dictionary.
    for (rows, values) in [
        (0, Vec::<&str>::new()),
        (2, vec!["one", "two"]),
        (0, Vec::new()),
        (2, vec!["three", "four"]),
        (0, vec!["stale"]),
        (2, vec!["three", "four"]),
    ] {
        let keys = Int8Array::from_iter_values((0..rows).map(|key| key as i8));
        let dictionary =
            DictionaryArray::<Int8Type>::try_new(keys, Arc::new(StringArray::from(values)))
                .unwrap();
        let column: ArrayRef = Arc::new(dictionary);
        batches.push(RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap());
    }
    let sent = batches.iter().filter(|batch| batch.num_rows() > 0);
    for codec in [
        None,
        Some(arrow::ipc::CompressionType::LZ4_FRAME),
        Some(arrow::ipc::CompressionType::ZSTD),
    ] {
        let mut received = Vec::new();
        for (payload, metadata) in messages(Arc::clone(&schema), batches.clone(), codec).await {
            assert!(metadata.is_empty(), "data messages carry no application metadata");
            match payload {
                DecodedPayload::RecordBatch(batch) => received.push(batch),
                DecodedPayload::None => panic!("expected a record batch"),
                DecodedPayload::Schema(_) => panic!("one schema message"),
            }
        }
        assert_eq!(received.len(), 3, "a batch without rows sends no message");
        for (actual, expected) in received.iter().zip(sent.clone()) {
            assert_eq!(actual.schema(), schema);
            assert_eq!(actual.columns(), expected.columns());
        }
    }
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("large", DataType::Utf8, false)],
        HashMap::from([("shukuzo.status".into(), "{}".into())]),
    ));
    let large = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec!["a".repeat(3 << 20), "b".repeat(3 << 20)]))],
    )
    .unwrap();
    let mut slices = Vec::new();
    for (payload, metadata) in messages(Arc::clone(&schema), vec![large.clone()], None).await {
        let DecodedPayload::RecordBatch(slice) = payload else { panic!("record batch slices") };
        assert!(metadata.is_empty(), "bounded data messages carry no metadata");
        slices.push(slice);
    }
    // reason: a 6 MiB batch is sliced near the 2 MiB target and concatenates to itself.
    assert_eq!(slices.len(), 2);
    assert_eq!(arrow::compute::concat_batches(&large.schema(), &slices).unwrap(), large);
}

// The storage relation's native `value` schema, including its produced view containers.
type Stored = (String, Vec<u8>, Vec<String>, [String; 1]);

#[tokio::test]
async fn flight_compacts_storage_value_views() {
    let mut registry = scale_info::Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<Stored>()).id;
    let metadata = shukuzo_test_support::runtime::registry_metadata(registry.into());
    let runtime = shukuzo_core::schema::declaration::Runtime::read(&metadata.1).unwrap();
    let wire = runtime.tree(id).unwrap();
    let mut charge = shukuzo_core::memory::Charge::default();
    let decl =
        shukuzo_core::schema::alignment::Declaration::bound("value", &(&wire).into(), &mut charge)
            .unwrap();
    let domain =
        shukuzo_core::schema::alignment::Domain::new_charged(&[decl], &mut charge).unwrap();
    let field = shukuzo_core::schema::view(domain.field());
    let DataType::Struct(fields) = field.data_type() else { panic!("storage value struct") };
    let text = StringViewArray::from(vec!["x".repeat(1 << 20), "selected storage string".into()])
        .slice(1, 1);
    let bytes = BinaryViewArray::from_iter_values([vec![0; 1 << 20], vec![7; 32]]).slice(1, 1);
    let DataType::List(item) = fields[2].data_type() else { panic!("storage sequence") };
    let items = ListArray::new(
        Arc::clone(item),
        OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(text.clone()),
        None,
    );
    let DataType::FixedSizeList(item, size) = fields[3].data_type() else {
        panic!("storage fixed array")
    };
    let fixed = FixedSizeListArray::new(Arc::clone(item), *size, Arc::new(text.clone()), None);
    let payload: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![Arc::new(text), Arc::new(bytes), Arc::new(items), Arc::new(fixed)],
        None,
    ));
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let connection = Arc::new(Connection::new(64 << 20));
    for bytes in [64 << 20, payload.get_array_memory_size()] {
        let mut head = Head::new(Arc::clone(&store));
        let source = Arc::clone(&payload);
        head.template_mut().scalar_functions().get_or_insert_default().push(Arc::new(
            logical_expr::create_udf(
                "payload",
                Vec::new(),
                payload.data_type().clone(),
                Volatility::Volatile,
                Arc::new(move |_| Ok(ColumnarValue::Array(Arc::clone(&source)))),
            ),
        ));
        let server =
            Server::new(Arc::new(head), bytes, 1 << 30, None, tokio::runtime::Handle::current());
        let (mut batches, _control) = server
            .planning
            .execute(
                flight::query(&describe(&connection, "SELECT payload()")).unwrap(),
                &server.planning.declared(None).unwrap(),
            )
            .await
            .unwrap();
        if bytes == payload.get_array_memory_size() {
            let error = batches.try_next().await.unwrap_err();
            assert!(error.to_string().contains("Flight views"), "{error}");
            continue;
        }
        let data =
            encode(batches, IpcWriteOptions::default()).try_collect::<Vec<_>>().await.unwrap();
        let wire: usize = data.iter().map(Message::encoded_len).sum();
        assert!(wire < 4096, "unused storage backing buffers sent: {wire} bytes");
        let mut decoded =
            FlightRecordBatchStream::new_from_flight_data(stream::iter(data.into_iter().map(Ok)));
        let batch = decoded.try_next().await.unwrap().unwrap();
        assert_eq!(batch.column(0).as_ref(), payload.as_ref());
        assert_eq!(batch.column(0).data_type(), field.data_type());
        assert!(batch.schema().metadata().contains_key("shukuzo.status"));
        assert!(decoded.try_next().await.unwrap().is_none());
    }
    let text: ArrayRef = Arc::new(
        StringViewArray::from(vec![
            "x".repeat(8192),
            "ignored prefix string".into(),
            "first selected string".into(),
            "second selected string".into(),
        ])
        .slice(1, 3),
    );
    let item = Arc::new(Field::new("item", DataType::Utf8View, true));
    let nulls = Some(NullBuffer::from(vec![true, false, true]));
    let parents: Vec<ArrayRef> = vec![
        Arc::new(StructArray::new(
            vec![Arc::new(Field::new("prefix", DataType::UInt32, false)), Arc::clone(&item)].into(),
            vec![Arc::new(UInt32Array::from(vec![0, 1, 2])), Arc::clone(&text)],
            nulls.clone(),
        )),
        Arc::new(ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, 1, 2, 3].into()),
            Arc::clone(&text),
            nulls.clone(),
        )),
        Arc::new(FixedSizeListArray::new(item, 1, text, nulls)),
    ];
    let text = StringViewArray::from(vec![
        Some("x".repeat(8192)),
        None,
        Some("selected string beyond twelve bytes".into()),
    ])
    .slice(1, 2);
    let binary =
        BinaryViewArray::from_iter([Some(vec![0; 8192]), None, Some(vec![5; 32])]).slice(1, 2);
    let columns: [Vec<(&str, ArrayRef)>; 4] = [
        vec![("text", Arc::new(text)), ("bytes", Arc::new(binary))],
        vec![("record", parents[0].slice(1, 2))],
        vec![("list", parents[1].slice(1, 2))],
        vec![("fixed", parents[2].slice(1, 2))],
    ];
    for columns in columns {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let schema = Arc::new(
            batch
                .schema()
                .as_ref()
                .clone()
                .with_metadata(HashMap::from([("shukuzo.status".into(), "{}".into())])),
        );
        let batch = batch.with_schema(Arc::clone(&schema)).unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
        let memory = MemoryConsumer::new("test").register(&pool);
        let input =
            RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter([Ok(batch.clone())]));
        let mut compacted = flight::compact(input, memory);
        let result = compacted.try_next().await.unwrap().unwrap();
        assert_eq!(result, batch);
        assert!(result.get_array_memory_size() < 4096);
        if batch.num_columns() == 2 {
            assert!(pool.reserved() >= result.get_array_memory_size());
        }

        assert!(pool.reserved() > 0);
        let received = messages(schema, vec![result], None).await;
        assert_eq!(received.len(), 1);
        let (DecodedPayload::RecordBatch(actual), metadata) = &received[0] else {
            panic!("view batch")
        };
        assert_eq!(actual, &batch);
        assert_eq!(metadata, &Vec::<u8>::new());
        drop(compacted);
        assert_eq!(pool.reserved(), 0);
    }
}

#[test]
fn flight_compaction_refuses_before_copying() {
    let array: ArrayRef = Arc::new(
        StringViewArray::from(vec!["x".repeat(8192), "selected string beyond twelve bytes".into()])
            .slice(1, 1),
    );
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
    let memory = MemoryConsumer::new("test").register(&pool);
    let result = flight::compact_array(&array, &memory, session::STATEMENT).unwrap();
    assert!(memory.size() >= result.get_array_memory_size());
    let required = memory.size();
    drop(memory);
    assert_eq!(pool.reserved(), 0);
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(required - 1));
    let memory = MemoryConsumer::new("test").register(&pool);
    let before = allocations::thread().unwrap();
    let expected = memory.try_grow(required).unwrap_err();
    let refusal = allocations::thread().unwrap().since(before);
    assert_eq!(pool.reserved(), 0);
    let before = allocations::thread().unwrap();
    let error = flight::compact_array(&array, &memory, session::STATEMENT).unwrap_err();
    let calls = allocations::thread().unwrap().since(before);
    assert!(matches!(&error, DataFusionError::ResourcesExhausted(_)));
    assert_eq!(error.to_string(), expected.to_string());
    assert_eq!(calls, refusal, "refused compaction allocated beyond its error");
    assert_eq!(pool.reserved(), 0);

    let charge = result.get_array_memory_size();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(charge));
    let memory = MemoryConsumer::new("compact input").register(&pool);
    memory.try_grow(charge).unwrap();
    let kept = flight::compact_array(&result, &memory, session::STATEMENT).unwrap();
    assert_eq!(kept.as_ref(), result.as_ref());
    assert_eq!(pool.reserved(), charge);
}

#[tokio::test]
async fn flight_compaction_releases_before_next_batch_and_on_drop() {
    let array =
        StringViewArray::from(vec!["x".repeat(8192), "selected string beyond twelve bytes".into()])
            .slice(1, 1);
    let column: ArrayRef = Arc::new(array);
    let batch = RecordBatch::try_from_iter([("text", column)]).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
    let memory = MemoryConsumer::new("test").register(&pool);
    let observed = Arc::clone(&pool);
    let input = stream::iter([batch.clone(), batch]).map(move |batch| {
        assert_eq!(
            observed.reserved(),
            0,
            "previous compaction charge reached the next source poll"
        );
        Ok(batch)
    });
    let input = RecordBatchStreamAdapter::new(
        Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8View, false)])),
        input,
    );
    let mut compacted = flight::compact(input, memory);
    drop(compacted.try_next().await.unwrap().unwrap());
    assert!(pool.reserved() > 0);
    drop(compacted.try_next().await.unwrap().unwrap());
    assert!(pool.reserved() > 0);
    drop(compacted);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn flight_compaction_preserves_zero_column_rows() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));
    let schema = Arc::new(Schema::empty());
    let batch = RecordBatch::try_new_with_options(
        Arc::clone(&schema),
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(3)),
    )
    .unwrap();
    let input = RecordBatchStreamAdapter::new(schema, stream::iter([Ok(batch)]));
    let mut compacted = flight::compact(input, MemoryConsumer::new("test").register(&pool));
    assert_eq!(compacted.try_next().await.unwrap().unwrap().num_rows(), 3);
    assert!(compacted.try_next().await.unwrap().is_none());
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn flight_compaction_refunds_after_a_later_column_fails() {
    let array: ArrayRef = Arc::new(
        StringViewArray::from(vec!["x".repeat(8192), "selected string beyond twelve bytes".into()])
            .slice(1, 1),
    );
    let sizing: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
    let memory = MemoryConsumer::new("test").register(&sizing);
    let _ = flight::compact_array(&array, &memory, session::STATEMENT).unwrap();
    let required = memory.size();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(required));
    let batch =
        RecordBatch::try_from_iter([("first", Arc::clone(&array)), ("second", array)]).unwrap();
    let input = RecordBatchStreamAdapter::new(batch.schema(), stream::iter([Ok(batch)]));
    let mut compacted = flight::compact(input, MemoryConsumer::new("test").register(&pool));
    assert!(matches!(compacted.try_next().await, Err(DataFusionError::ResourcesExhausted(_))));
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn flight_server_uses_ipc_options() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let connection = Arc::new(Connection::new(64 << 20));
    for codec in [
        None,
        Some(arrow::ipc::CompressionType::LZ4_FRAME),
        Some(arrow::ipc::CompressionType::ZSTD),
    ] {
        let options = IpcWriteOptions::default().try_with_compression(codec).unwrap();
        let server = Server::new(
            Arc::new(Head::new(Arc::clone(&store))),
            64 << 20,
            1 << 30,
            None,
            tokio::runtime::Handle::current(),
        )
        .with_ipc_options(options);
        let info = server
            .get_flight_info(describe(&connection, "SELECT 'Flight result' AS value"))
            .await
            .unwrap()
            .into_inner();
        let reader = server
            .do_get(connected(info.endpoint[0].ticket.clone().unwrap(), &connection))
            .await
            .unwrap()
            .into_inner();
        let data = statement_data(reader).collect::<Vec<_>>().await;
        let record = data
            .iter()
            .find_map(|data| {
                let header = arrow::ipc::root_as_message(&data.data_header).unwrap();
                header
                    .header_as_record_batch()
                    .map(|batch| batch.compression().map(|compression| compression.codec()))
            })
            .unwrap();
        assert_eq!(record, codec);
    }
}

/// `count` results of `sql` planned on `connection`, their tickets in the order they were made.
async fn tickets(
    server: &Server,
    connection: &Arc<Connection>,
    sql: &str,
    count: usize,
) -> Vec<Ticket> {
    let mut tickets = Vec::with_capacity(count);
    for _ in 0..count {
        let info = server.get_flight_info(describe(connection, sql)).await.unwrap().into_inner();
        tickets.push(info.endpoint[0].ticket.clone().unwrap());
    }
    tickets
}

/// The results of `tickets`, fetched and each read up to its schema.
async fn readers(
    server: &Server,
    connection: &Arc<Connection>,
    tickets: Vec<Ticket>,
) -> Vec<<Server as arrow_flight::flight_service_server::FlightService>::DoGetStream> {
    let mut readers = Vec::with_capacity(tickets.len());
    for ticket in tickets {
        let mut reader = server.do_get(connected(ticket, connection)).await.unwrap().into_inner();
        let _ = reader.next().await.unwrap().unwrap();
        readers.push(reader);
    }
    readers
}

#[tokio::test]
async fn flight_unread_streams_leave_room_for_a_row() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT * FROM generate_series(1, 16384)";
    let stream = tickets(&server, &connection, sql, 1).await.pop().unwrap();
    shukuzo_test_utils::wait::completed("a row beside 32 unread streams", async {
        let active = readers(&server, &connection, vec![stream; 32]).await;
        assert!(server.planning.queries.held() > active.len() * session::pool::SESSION_BYTES);
        let other = Arc::new(Connection::new(16 << 20));
        let ticket = tickets(&server, &other, "SELECT 7", 1).await.pop().unwrap();
        let data = server.do_get(connected(ticket, &other)).await.unwrap().into_inner();
        let mut batches =
            FlightRecordBatchStream::new_from_flight_data(statement_data(data).map(Ok));
        let row = batches.try_next().await.unwrap().unwrap();
        assert_eq!(row.column(0).as_primitive::<arrow::datatypes::Int64Type>().values(), &[7]);
        assert!(batches.try_next().await.unwrap().is_none());
        drop(active);
        while server.planning.queries.held() > 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(server.planning.queries.held(), 0);
    })
    .await;
}

#[tokio::test]
async fn dropping_an_answer_releases_a_pending_read() {
    let wire = std::thread::current().id();
    let (started, mut polling) = tokio::sync::mpsc::channel(2);
    let (held, released) = tokio::sync::oneshot::channel::<()>();
    let (resume, paused) = std::sync::mpsc::channel::<()>();
    let messages = stream::once(async move {
        let _held = held;
        let mut inputs = tokio::task::JoinSet::new();
        let paused = Arc::new(parking_lot::Mutex::new(paused));
        for _ in 0..2 {
            let wait = Arc::clone(&paused);
            let start = started.clone();
            let _ = inputs.spawn(async move {
                start.try_send(std::thread::current().id()).unwrap();
                let _ = wait.lock().recv();
            });
        }
        core::future::pending().await
    });
    let pool = tokio::runtime::Handle::current();
    let (send, receive) = tokio::sync::mpsc::unbounded_channel();
    let turn = flight::job(&pool, move || {
        let driver =
            session::Driver::plan(core::future::ready(Ok::<_, Status>(Box::pin(messages))))?;
        flight::advance(driver, &send)
    });
    let mut answer = Box::pin(flight::deliver(pool, receive, turn));
    assert!(futures::poll!(answer.next()).is_pending());
    assert_ne!(polling.recv().await.unwrap(), wire);
    drop(answer);
    drop(resume);
    assert!(shukuzo_test_utils::wait::completed("the pending read ends", released).await.is_err());
    assert_eq!(polling.len(), 0);
}

#[test]
fn flight_statements_share_query_memory() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let column = 8192 * size_of::<i64>();
    let held = session::pool::SESSION_BYTES + column;
    let limit = 2 * held;
    let runtime = session::runtime();
    let server =
        Server::new(Arc::new(Head::new(store)), column * 2, limit, None, runtime.handle().clone());
    let declared = server.planning.declared(None).unwrap();
    let reserve = || {
        let (session, charge) = server.planning.session(&declared, None).unwrap();
        (MemoryConsumer::new("column").register(session.control().pool()), charge)
    };
    let first = reserve();
    let (next, charge) = reserve();
    first.0.try_grow(column).unwrap();
    next.try_grow(column).unwrap();
    let error = flight::sql_error(&next.try_grow(column).unwrap_err());
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        error.message(),
        format!(
            "Query memory on this node is {limit} bytes, of which 0 are free. This statement holds {held} bytes and asked for {column} more."
        )
    );
    let error = flight::sql_error(&charge.encode(column, column).unwrap_err());
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    let session = session::pool::SESSION_BYTES;
    assert_eq!(
        error.message(),
        format!(
            "Query memory on this node is {limit} bytes, of which 0 are free. This statement's session and encoded answer hold {session} bytes and asked for {column} more."
        )
    );
    drop(first);
    next.try_grow(column).unwrap();
    let both = next.free();
    charge.encode(column, column).unwrap();
    let error = flight::sql_error(&next.try_grow(both).unwrap_err());
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        error.message(),
        format!(
            "the statement held {column} of the {both} bytes a statement holds, {column} of them in encoded answer, when column asked for {both} more. Read fewer blocks or fewer columns."
        )
    );
}

#[tokio::test]
async fn flight_aggregate_evaluates_operators_only_once_read() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let calls = Arc::new(AtomicU64::new(0));
    let observed = Arc::clone(&calls);
    let wire = std::thread::current().id();
    let mut head = Head::new(store);
    head.template_mut().scalar_functions().get_or_insert_default().push(Arc::new(
        logical_expr::create_udf(
            "observe_operator",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Volatile,
            Arc::new(move |arguments| {
                assert_ne!(std::thread::current().id(), wire);
                let _ = observed.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
                Ok(arguments[0].clone())
            }),
        ),
    ));
    let server =
        Server::new(Arc::new(head), 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
    let connection = Arc::new(Connection::new(16 << 20));
    for sql in [
        "SELECT observe_operator(1) AS value",
        "SELECT value FROM generate_series(1, 8192) AS t(value) UNION ALL SELECT observe_operator(2) AS value",
        "SELECT sum(value) FROM (SELECT observe_operator(1) AS value UNION ALL SELECT observe_operator(2) AS value)",
    ] {
        calls.store(0, core::sync::atomic::Ordering::SeqCst);
        let info = server.get_flight_info(describe(&connection, sql)).await.unwrap().into_inner();
        assert_eq!(
            calls.load(core::sync::atomic::Ordering::SeqCst),
            0,
            "an operator evaluated during GetFlightInfo: {sql}"
        );
        let mut delivery = server
            .do_get(connected(info.endpoint[0].ticket.clone().unwrap(), &connection))
            .await
            .unwrap()
            .into_inner();
        if sql.contains("generate_series") {
            let _ = delivery.next().await.unwrap().unwrap();
            // reason: a second turn would start independently of the reader asking past one chunk.
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                calls.load(core::sync::atomic::Ordering::SeqCst),
                0,
                "an operator beyond the first chunk evaluated before the reader asked: {sql}"
            );
        }
        statement_data(delivery).for_each(|_| core::future::ready(())).await;
        assert!(calls.load(core::sync::atomic::Ordering::SeqCst) > 0, "{sql}");
    }
}

/// A parameter schema in the other byte order is refused: its numbers would otherwise be read in
/// the host's order and bind other values.
#[test]
fn flight_parameters_of_the_other_byte_order_are_refused() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let name = builder.create_string("value");
    let int = {
        let mut int = arrow::ipc::IntBuilder::new(&mut builder);
        int.add_bitWidth(32);
        int.add_is_signed(true);
        int.finish()
    };
    let children = builder.create_vector::<flatbuffers::WIPOffset<arrow::ipc::Field<'_>>>(&[]);
    let field = {
        let mut field = arrow::ipc::FieldBuilder::new(&mut builder);
        field.add_name(name);
        field.add_nullable(false);
        field.add_type_type(arrow::ipc::Type::Int);
        // plainstyle-allow(trailing-underscore): `add_type_` is the generated flatbuffers setter of arrow's IPC schema.
        field.add_type_(int.as_union_value());
        field.add_children(children);
        field.finish()
    };
    let fields = builder.create_vector(&[field]);
    let other = if arrow::ipc::Endianness::Little.equals_to_target_endianness() {
        arrow::ipc::Endianness::Big
    } else {
        arrow::ipc::Endianness::Little
    };
    let schema = {
        let mut schema = arrow::ipc::SchemaBuilder::new(&mut builder);
        schema.add_endianness(other);
        schema.add_fields(fields);
        schema.finish()
    };
    let message = {
        let mut message = arrow::ipc::MessageBuilder::new(&mut builder);
        message.add_version(arrow::ipc::MetadataVersion::V5);
        message.add_header_type(arrow::ipc::MessageHeader::Schema);
        message.add_header(schema.as_union_value());
        message.finish()
    };
    builder.finish(message, None);
    let data =
        FlightData { data_header: builder.finished_data().to_vec().into(), ..Default::default() };
    let refused = flight::parameter_data(&data, &mut 0, None).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert!(
        refused.message().contains(&format!("parameters are in {other:?} endian byte order")),
        "{refused}"
    );
}

#[tokio::test]
async fn flight_rejects_a_nested_large_list_before_issuing_a_ticket() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let mut head = Head::new(store);
    let list = DataType::LargeList(Arc::new(Field::new("item", DataType::Utf8, true)));
    let nested = DataType::Struct(vec![Field::new("inner", list, true)].into());
    let value = arrow::array::new_null_array(&nested, 1);
    head.template_mut().scalar_functions().get_or_insert_default().push(Arc::new(
        logical_expr::create_udf(
            "nested",
            Vec::new(),
            nested,
            Volatility::Volatile,
            Arc::new(move |_| Ok(ColumnarValue::Array(Arc::clone(&value)))),
        ),
    ));
    let server =
        Server::new(Arc::new(head), 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
    let connection = Arc::new(Connection::new(16 << 20));
    let query = "SELECT nested() AS result";
    for error in [
        server.get_schema(describe(&connection, query)).await.unwrap_err(),
        server.get_flight_info(describe(&connection, query)).await.unwrap_err(),
    ] {
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(
            error.message(),
            "Flight results cannot carry the LargeList field result.inner; cast it to a List"
        );
    }
    assert_eq!(server.planning.queries.held(), 0);
}

#[test]
fn flight_refuses_large_lists_through_every_container() {
    let item = Arc::new(Field::new("item", DataType::Utf8, true));
    for (list, refused) in [
        (DataType::List(Arc::clone(&item)), false),
        (DataType::ListView(Arc::clone(&item)), false),
        (DataType::LargeList(Arc::clone(&item)), true),
        (DataType::LargeListView(Arc::clone(&item)), true),
    ] {
        let child = Arc::new(Field::new("inner", list.clone(), true));
        let allowed = Arc::new(Field::new("allowed", DataType::UInt8, true));
        let fields = vec![Arc::clone(&allowed), Arc::clone(&child)];
        let union = UnionFields::try_new([3, 7], fields.clone()).unwrap();
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![Arc::new(Field::new("key", DataType::Utf8, false)), Arc::clone(&child)].into(),
            ),
            false,
        ));
        for (container, path) in [
            (list.clone(), "result"),
            (DataType::List(Arc::clone(&child)), "result.inner"),
            (DataType::ListView(Arc::clone(&child)), "result.inner"),
            (DataType::FixedSizeList(Arc::clone(&child), 2), "result.inner"),
            (DataType::Map(entries, false), "result.entries.inner"),
            (
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    child,
                ),
                "result.inner",
            ),
            (DataType::Struct(fields.clone().into()), "result.inner"),
            (DataType::Union(union.clone(), UnionMode::Dense), "result.inner"),
            (DataType::Union(union, UnionMode::Sparse), "result.inner"),
            (DataType::Dictionary(Box::new(DataType::Int8), Box::new(list)), "result.value"),
            (
                DataType::Dictionary(
                    Box::new(DataType::Int8),
                    Box::new(DataType::Struct(fields.into())),
                ),
                "result.value.inner",
            ),
        ] {
            let schema = Schema::new(vec![
                Field::new("allowed_root", DataType::UInt8, true),
                Field::new("result", container, true),
            ]);
            let result = flight::representable(schema.fields(), "", session::STATEMENT);
            if refused {
                let status = result.unwrap_err();
                assert_eq!(status.code(), tonic::Code::Unimplemented);
                assert_eq!(
                    status.message(),
                    format!(
                        "Flight results cannot carry the LargeList field {path}; cast it to a List"
                    )
                );
            } else {
                result.unwrap();
            }
        }
    }
}

fn int32_parameter_batch(length: i64, null_count: i64, variadic: Option<&[i64]>) -> FlightData {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let nodes = builder.create_vector(&[arrow::ipc::FieldNode::new(length, null_count)]);
    let buffers =
        builder.create_vector(&[arrow::ipc::Buffer::new(0, 0), arrow::ipc::Buffer::new(0, 4)]);
    let variadic = variadic.map(|counts| builder.create_vector(counts));
    let batch = {
        let mut batch = arrow::ipc::RecordBatchBuilder::new(&mut builder);
        batch.add_length(length);
        batch.add_nodes(nodes);
        batch.add_buffers(buffers);
        if let Some(counts) = variadic {
            batch.add_variadicBufferCounts(counts);
        }
        batch.finish()
    };
    let message = {
        let mut message = arrow::ipc::MessageBuilder::new(&mut builder);
        message.add_version(arrow::ipc::MetadataVersion::V5);
        message.add_header_type(arrow::ipc::MessageHeader::RecordBatch);
        message.add_header(batch.as_union_value());
        message.add_bodyLength(4);
        message.finish()
    };
    builder.finish(message, None);
    FlightData {
        data_header: builder.finished_data().to_vec().into(),
        data_body: 7_i32.to_ne_bytes().to_vec().into(),
        ..Default::default()
    }
}

#[test]
fn flight_parameters_refuse_missing_validity() {
    for (data, message) in [
        (int32_parameter_batch(1, 1, None), "null parameter has no validity bytes"),
        (int32_parameter_batch(1, 0, Some(&[0])), "flat parameters have no variadic buffers"),
    ] {
        let schema = Schema::new(vec![Field::new("value", DataType::Int32, true)]);
        let refused = flight::parameter_data(&data, &mut 0, Some(&schema)).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        assert_eq!(refused.message(), message);
    }
}

#[tokio::test]
async fn parameter_header_mutations_return_a_flight_status() {
    let column: ArrayRef = Arc::new(arrow::array::Int32Array::from(vec![7_i32]));
    let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
    let stream = RecordBatchStreamAdapter::new(batch.schema(), stream::iter([Ok(batch)]));
    let messages =
        encode(Box::pin(stream), IpcWriteOptions::default()).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(messages.len(), 2);
    let schema = flight::parameter_data(&messages[0], &mut 0, None)
        .unwrap()
        .map(arrow::ipc::convert::fb_to_schema);
    let _ = flight::parameter_data(&messages[1], &mut 0, schema.as_ref()).unwrap();
    for (index, message) in messages.iter().enumerate() {
        let mut refused = 0_usize;
        for offset in 0..message.data_header.len() {
            for mask in [1_u8, 128, 255] {
                let mut header = Vec::from(message.data_header.as_ref());
                header[offset] ^= mask;
                let mut candidate = message.clone();
                candidate.data_header = prost::bytes::Bytes::from(header);
                let schema = if index == 0 { None } else { schema.as_ref() };
                if let Err(error) = flight::parameter_data(&candidate, &mut 0, schema) {
                    assert!(matches!(
                        error.code(),
                        tonic::Code::InvalidArgument | tonic::Code::ResourceExhausted
                    ));
                    refused += 1;
                }
            }
        }
        assert!(refused > 0, "message {index}");
    }
}

#[test]
fn flight_parameters_refuse_row_counts_without_allocating_their_rows() {
    let mut allocated = Vec::new();
    for length in [2, i64::MAX] {
        let data = int32_parameter_batch(length, 0, None);
        let schema = Schema::new(vec![Field::new("value", DataType::Int32, true)]);
        let before = allocations::thread().unwrap();
        let refused = flight::parameter_data(&data, &mut 0, Some(&schema)).unwrap_err();
        let calls = allocations::thread().unwrap().since(before);
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        assert_eq!(refused.message(), "parameters require one Arrow row");
        allocated.push(calls.bytes);
    }
    assert_eq!(allocated[0], allocated[1]);
}

#[tokio::test]
async fn flight_parameters_preserve_flat_scalar_values() {
    let null: ArrayRef = Arc::new(arrow::array::NullArray::new(1));
    let batch = RecordBatch::try_from_iter([
        ("null", null),
        ("number", Arc::new(arrow::array::Int32Array::from(vec![7]))),
        ("missing", Arc::new(arrow::array::Int32Array::from(vec![None]))),
        ("boolean", Arc::new(arrow::array::BooleanArray::from(vec![true]))),
        ("text", Arc::new(StringArray::from(vec!["value"]))),
        ("binary", Arc::new(BinaryArray::from(vec![b"value".as_slice()]))),
        ("large_text", Arc::new(arrow::array::LargeStringArray::from(vec!["value"]))),
    ])
    .unwrap();
    let input = RecordBatchStreamAdapter::new(batch.schema(), stream::iter([Ok(batch.clone())]));
    let mut schema = None;
    let mut bytes = 0;
    let data = encode(Box::pin(input), IpcWriteOptions::default()).map(move |data| {
        let data = data.map_err(arrow_flight::error::FlightError::from)?;
        if let Some(received) = flight::parameter_data(&data, &mut bytes, schema.as_ref())
            .map_err(arrow_flight::error::FlightError::from)?
        {
            schema = Some(arrow::ipc::convert::fb_to_schema(received));
        }
        Ok(data)
    });
    let mut batches = FlightRecordBatchStream::new_from_flight_data(data);
    assert_eq!(batches.try_next().await.unwrap().unwrap(), batch);
    assert!(batches.try_next().await.unwrap().is_none());
}

/// `head`, `step` repeated and `tail`, then `filler` where the steps leave one token over, in
/// exactly `tokens` tokens.
fn statement_of(tokens: usize, head: &str, step: &str, tail: &str, filler: &str) -> String {
    let count = |sql: &str| {
        Tokenizer::new(&GenericDialect, sql)
            .tokenize()
            .unwrap()
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .count()
    };
    let fixed = count(&format!("{head}{tail}"));
    let steps = (tokens - fixed) / count(step);
    let mut sql = format!("{head}{}{tail}", step.repeat(steps));
    if count(&sql) + 1 == tokens {
        sql.push_str(filler);
    }
    assert_eq!(count(&sql), tokens, "{head} {step} {tail}");
    sql
}

/// Whether the parser's recursion limit, the session's, refuses `sql`.
fn too_deep(sql: &str) -> bool {
    match DFParserBuilder::new(sql).build().unwrap().parse_statements() {
        Ok(_) => false,
        Err(DataFusionError::SQL(error, _))
            if matches!(*error, ParserError::RecursionLimitExceeded) =>
        {
            true
        }
        Err(error) => panic!("{error}"),
    }
}

/// Statements of `tokens` tokens building the deepest trees: a chain of binary operators, a
/// left-associated tree as deep as the chain is long, in each clause that plans and runs it, and
/// inside the deepest unary operators and parentheses the parser's recursion limit lets through,
/// one level less than it refuses.
fn deepest(tokens: usize) -> Vec<String> {
    let chains = [
        ("SELECT 0", "+0", "", " v"),
        ("SELECT block FROM blocks WHERE block=1", " OR block=0", "", ""),
        ("SELECT block FROM blocks ORDER BY block", "+block", "", " DESC"),
        (
            "SELECT block FROM blocks WHERE block IN \
             (SELECT block FROM blocks ORDER BY block",
            "+block",
            ")",
            "",
        ),
        ("SELECT key_0 FROM changes.Ledger.Map WHERE block BETWEEN 1", "+0", " AND 2", ""),
    ];
    let nestings = [("SELECT ", "- ", "0", "", "+0", " v"), ("SELECT ", "(", "0", ")", "+0", " v")];
    let mut statements: Vec<String> = chains
        .into_iter()
        .map(|(head, step, tail, filler)| statement_of(tokens, head, step, tail, filler))
        .collect();
    for (prefix, opening, innermost, closing, step, filler) in nestings {
        let at = |depth: usize| {
            let head = format!("{prefix}{}{innermost}", opening.repeat(depth));
            statement_of(tokens, &head, step, &closing.repeat(depth), filler)
        };
        let depth = (0..).find(|depth| too_deep(&at(depth + 1))).unwrap();
        statements.push(at(depth));
    }
    statements
}

#[test]
fn flight_statements_at_the_token_bound_complete_on_a_serving_stack() {
    shukuzo_test_utils::process::alone(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(flight::PLANNING_STACK_BYTES)
            .enable_all()
            .build()
            .unwrap();
        let served = runtime.spawn(async {
            let (_scratch, store) = crate::history::tests::genesis_store(4);
            let server = Server::new(
                Arc::new(Head::new(store)),
                64 << 20,
                1 << 30,
                None,
                tokio::runtime::Handle::current(),
            );
            let connection = Arc::new(Connection::new(16 << 20));
            let limit = usize::from(session::MAX_STATEMENT_TOKENS);
            let mut statements = deepest(limit);
            let commented = format!("{}\n-- {}", statements[0], "0+".repeat(limit));
            statements.push(commented);
            for sql in statements {
                let info =
                    server.get_flight_info(describe(&connection, &sql)).await.unwrap().into_inner();
                let reader = server
                    .do_get(connected(info.endpoint[0].ticket.clone().unwrap(), &connection))
                    .await
                    .unwrap()
                    .into_inner();
                let messages = statement_data(reader).collect::<Vec<_>>().await;
                assert!(!messages.is_empty(), "{sql:.80}");
            }
        });
        runtime.block_on(served).unwrap();
    });
}

#[tokio::test]
async fn flight_refuses_statements_past_the_token_bound_before_parsing() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let limit = usize::from(session::MAX_STATEMENT_TOKENS);
    let unparsable =
        server.get_schema(describe(&connection, &"FROM ".repeat(limit))).await.unwrap_err();
    assert_eq!(unparsable.code(), tonic::Code::InvalidArgument);
    let addition = "0+".repeat(1_000) + "0";
    let predicate = "block=0 OR ".repeat(1_000) + "block=1";
    let past = deepest(limit).into_iter().map(|sql| (sql + " FROM", limit + 1)).chain([
        ("FROM ".repeat(limit + 1), limit + 1),
        (format!("SELECT * FROM keys({addition})"), 2007),
        (format!("SELECT {addition} AS value"), 2004),
        (format!("SELECT block FROM blocks WHERE {predicate}"), 4008),
    ]);
    for (sql, tokens) in past {
        let refused = server.get_schema(describe(&connection, &sql)).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted, "{sql:.80}");
        assert_eq!(
            refused.message(),
            format!(
                "the statement has {tokens} tokens; a statement has at most {}.",
                session::MAX_STATEMENT_TOKENS
            )
        );
    }
    let oversized =
        server.get_schema(describe(&connection, &"0+".repeat(2 << 20))).await.unwrap_err();
    assert_eq!(oversized.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        oversized.message(),
        format!(
            "the statement is {} bytes; a statement has at most {}. Pass long values as parameters.",
            4 << 20,
            session::max_statement_bytes()
        )
    );
}

async fn marker_ticket(
    server: &Arc<Server>,
    connection: &Arc<Connection>,
    descriptor: &FlightDescriptor,
    marker: ArrayRef,
) -> arrow_flight::FlightInfo {
    let expected = marker.data_type().clone();
    let batch = RecordBatch::try_from_iter([("marker", marker)]).unwrap();
    let mut messages =
        arrow_flight::utils::batches_to_flight_data(&batch.schema(), vec![batch]).unwrap();
    messages[0].flight_descriptor = Some(descriptor.clone());
    let mut client = FlightServiceClient::new(FlightServiceServer::from_arc(Arc::clone(server)));
    let mut replies =
        client.do_put(connected(stream::iter(messages), connection)).await.unwrap().into_inner();
    let reply = replies.message().await.unwrap().unwrap();
    let result = DoPutPreparedStatementResult::decode(reply.app_metadata).unwrap();
    assert!(result.prepared_statement_handle.is_none());
    assert!(replies.message().await.unwrap().is_none());
    let reply = server.get_schema(connected(descriptor.clone(), connection)).await.unwrap();
    let schema = Schema::try_from(reply.into_inner()).unwrap();
    assert_eq!(schema.field(1).data_type(), &expected);
    assert_eq!(server.planning.queries.held(), 0);
    let info = server
        .get_flight_info(connected(descriptor.clone(), connection))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.clone().try_decode_schema().unwrap(), schema);
    info
}

#[tokio::test]
async fn temporal_prepared_ticket_survives_rebind_head_and_schema_requests() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
    );
    let state = BTreeMap::from([(Vec::from(well_known_keys::CODE), code)]);
    let (_directory, store, headers, mut authority, _) = crate::history::tests::runtimes::setup(
        &[state.clone(), state.clone()],
        serde_json::json!({}),
        serde_json::json!({}),
        0,
    );
    let mut head = Head::new(Arc::clone(&store));
    let hook = Arc::new(crate::tables::tests::BeforeHistory(parking_lot::Mutex::new(Some(
        Box::new(|| {}),
    ))));
    let config = head.template_mut().config().take().unwrap();
    *head.template_mut().config() = Some(config.with_extension(Arc::clone(&hook)));
    let server = Arc::new(Server::new(
        Arc::new(head),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    ));
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT max(block) AS head, $1 AS marker FROM blocks WHERE header <> X''";
    let id = connection.prepare(&server.sequence, String::from(sql)).unwrap();
    let command = CommandPreparedStatementQuery { prepared_statement_handle: id.into() };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let old =
        marker_ticket(&server, &connection, &descriptor, Arc::new(StringArray::from(vec!["old"])))
            .await;
    assert!(hook.0.lock().is_some());
    crate::history::tests::runtimes::append(&store, &mut authority, &headers[1], &state, &state);
    let new =
        marker_ticket(&server, &connection, &descriptor, Arc::new(UInt32Array::from(vec![33])))
            .await;
    assert!(hook.0.lock().is_some());
    let close = ActionClosePreparedStatementRequest {
        prepared_statement_handle: command.prepared_statement_handle,
    };
    let action =
        arrow_flight::Action::new("ClosePreparedStatement", close.as_any().encode_to_vec());
    let mut replies = server.do_action(connected(action, &connection)).await.unwrap().into_inner();
    assert!(replies.try_next().await.unwrap().is_none());
    assert_eq!(
        server.get_schema(connected(descriptor, &connection)).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    let other = Arc::new(Connection::new(16 << 20));
    for (info, expected, marker) in [
        (old, 0, datafusion::common::ScalarValue::from("old")),
        (new, 1, datafusion::common::ScalarValue::from(33_u32)),
    ] {
        assert!(info.app_metadata.is_empty());
        let schema = info.clone().try_decode_schema().unwrap();
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        for source in [&other, &connection] {
            let reader =
                server.do_get(connected(ticket.clone(), source)).await.unwrap().into_inner();
            let mut batches =
                FlightRecordBatchStream::new_from_flight_data(statement_data(reader).map(Ok));
            let row = batches.try_next().await.unwrap().unwrap();
            assert!(hook.0.lock().is_none());
            assert_eq!(row.schema().fields(), schema.fields());
            assert_eq!(status(&row.schema())["head"]["number"], expected);
            assert_eq!(
                arrow::array::as_primitive_array::<UInt32Type>(row.column(0)).value(0),
                expected
            );
            assert_eq!(row.num_rows(), 1);
            assert_eq!(
                datafusion::common::ScalarValue::try_from_array(row.column(1), 0).unwrap(),
                marker
            );
            assert!(batches.try_next().await.unwrap().is_none());
        }
    }
}

#[test]
fn temporal_parameter_limit_counts_wire_and_decoded_bytes_together() {
    let limit = flight::MAX_MESSAGE_BYTES;
    flight::parameter_budget(limit / 2, limit / 2).unwrap();
    let error = flight::parameter_budget(limit / 2, limit / 2 + 1).unwrap_err();
    assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        error.message(),
        format!("prepared parameters exceed {limit} bytes of wire and decoded buffers combined")
    );
}

struct BackfillFixture {
    source: shukuzo_test_utils::directory::Scratch,
    target: shukuzo_test_utils::directory::Scratch,
    sender: Arc<shukuzo_store::Store>,
    receiver: Arc<shukuzo_store::Store>,
    proven: shukuzo_store::verify::Proven,
    body: sp_runtime::OpaqueExtrinsic,
}

fn backfill_fixture() -> BackfillFixture {
    let metadata = shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Measure",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Measure",
            entries: vec![v14::StorageEntryMetadata {
                name: "Reading",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(scale_info::meta_type::<u64>()),
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 1,
    }]);
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Measure", "Reading"));
    let state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
        ),
        (key, parity_scale_codec::Encode::encode(&73_u64)),
    ]);
    let body = sp_runtime::OpaqueExtrinsic::from_bytes(&parity_scale_codec::Encode::encode(&vec![
        4_u8, 1, 2, 3,
    ]))
    .unwrap();
    let states = vec![state; 4];
    let bodies = [Vec::new(), Vec::new(), vec![body.clone()], Vec::new()];
    let (source, sender, proven, document) = crate::history::tests::closed(
        Vec::from(&states[1..]),
        [bodies[1].clone(), bodies[2].clone(), bodies[3].clone()],
        None,
        &[],
    );
    let headers = proven.blocks().iter().map(|block| block.header().clone()).collect::<Vec<_>>();
    let (target, receiver) =
        crate::history::tests::peer(&document, &headers, &states, &bodies, 2, |_| {
            Pruning::default()
        });
    BackfillFixture { source, target, sender, receiver, proven, body }
}

#[tokio::test]
async fn temporal_same_head_backfill_does_not_enter_the_current_statement() {
    let BackfillFixture { source: _source, target: _target, sender, receiver, proven, body } =
        backfill_fixture();
    let at = sp_runtime::generic::BlockId::Number(4095);
    let head = Head::new(Arc::clone(&receiver));
    let sql = "SELECT b.block, b.extrinsic, p.value FROM extrinsics b CROSS JOIN Measure.Reading VERSION AS OF 4095 p WHERE b.block = 4094";
    let fixed = head.session(Some(&at), 64 << 20).unwrap().unwrap();
    let before = fixed.stream(sql, Vec::new()).await.unwrap().try_next().await.unwrap_err();
    let expected = "extrinsics: no history is kept at block 4094; `shukuzo status` names the history this store keeps";
    assert_eq!(crate::error::wording(&before).to_string(), expected);
    let initial = receiver.head();
    let revision = receiver.revision();
    let server =
        Server::new(Arc::new(head), 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
    let connection = Arc::new(Connection::new(16 << 20));
    let request = || {
        let mut request = describe(&connection, sql);
        let _ = request
            .metadata_mut()
            .insert("shukuzo-at", tonic::metadata::MetadataValue::from_static("4095"));
        request
    };
    let schema =
        Schema::try_from(server.get_schema(request()).await.unwrap().into_inner()).unwrap();
    assert_eq!(schema.field(2).data_type(), &DataType::UInt64);
    assert_eq!(server.planning.queries.held(), 0);
    let during = server.get_flight_info(request()).await.unwrap().into_inner();
    let ticket = during.endpoint[0].ticket.clone().unwrap();
    let mut reader = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
    let _ = reader.next().await.unwrap().unwrap();
    assert_eq!(receiver.revision(), revision);
    let _ = shukuzo_store::close::testing::copy_test(
        &sender,
        &receiver,
        &Kind::Storage(Storage::Changes(Entry::Extrinsics)),
        4093,
        proven.budget().unwrap(),
    )
    .unwrap();
    assert_eq!(receiver.head(), initial);
    assert!(receiver.revision() > revision);
    let error = reader.try_collect::<Vec<_>>().await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert_eq!(error.message(), expected);
    assert_eq!(server.planning.queries.held(), 0);

    read_backfilled_ticket(&server, &connection, request(), &schema).await;
    let head = receiver.finalized(None).unwrap().unwrap();
    let captured = receiver.blocks(&head, 4094..=4094, None).unwrap();
    assert_eq!(
        captured.bodies(4094..=4094, &mut Default::default()).unwrap()[&4094],
        [parity_scale_codec::Encode::encode(&body)]
    );
}

async fn read_backfilled_ticket(
    server: &Server,
    connection: &Arc<Connection>,
    request: Request<FlightDescriptor>,
    schema: &Schema,
) {
    let after = server.get_flight_info(request).await.unwrap().into_inner();
    assert_eq!(&after.clone().try_decode_schema().unwrap(), schema);
    assert!(after.app_metadata.is_empty());
    let reader = server
        .do_get(connected(after.endpoint[0].ticket.clone().unwrap(), connection))
        .await
        .unwrap()
        .into_inner();
    let mut batches = FlightRecordBatchStream::new_from_flight_data(statement_data(reader).map(Ok));
    let row = batches.try_next().await.unwrap().unwrap();
    assert_eq!(row.schema().fields(), schema.fields());
    assert_eq!(status(&row.schema())["head"]["number"], 4095_u32);
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
    assert_eq!(row.column(1).as_primitive::<UInt32Type>().values(), &[0]);
    assert_eq!(row.column(2).as_primitive::<UInt64Type>().values(), &[73]);
    assert!(batches.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn temporal_flight_names_parser_recursion_limit() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = format!("SELECT {}0{}", "(".repeat(64), ")".repeat(64));
    let refusal = server.get_schema(describe(&connection, &sql)).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::InvalidArgument);
    assert!(refusal.message().contains("SQL parser recursion depth limit 50"), "{refusal}");
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only this declared type is selected")]
struct Invalid {
    first: u32,
    second: u32,
}

#[tokio::test]
async fn discovery_filters_names_before_building_fields() {
    let mut document = shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Pallet",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Pallet",
            entries: vec![
                v14::StorageEntryMetadata {
                    name: "Broken",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Invalid>()),
                    default: Vec::new(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Good",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
                    default: Vec::new(),
                    docs: Vec::new(),
                },
            ],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }]);
    let RuntimeMetadata::V14(metadata) = &mut document.1 else { panic!("V14 declaration") };
    let invalid = metadata
        .types
        .types
        .iter_mut()
        .find(|entry| entry.ty.path.segments.last().is_some_and(|name| name == "Invalid"))
        .unwrap();
    let TypeDef::Composite(invalid) = &mut invalid.ty.type_def else { panic!("struct") };
    invalid.fields[1].name = Some(String::from("first"));

    let state = BTreeMap::from([(
        Vec::from(well_known_keys::CODE),
        shukuzo_test_support::runtime::metadata_code(1, 1, document),
    )]);
    let states = [state.clone(), state];
    let (_scratch, store, headers, mut authority, _) = crate::history::tests::runtimes::setup(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        4093,
    );
    crate::history::tests::runtimes::append(
        &store,
        &mut authority,
        &headers[1],
        &states[0],
        &states[1],
    );
    let head = Arc::new(Head::new(store));
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let mut columns = session.stream(
        "SELECT table_name, column_name FROM information_schema.columns WHERE table_catalog = 'chain' AND table_schema = 'Pallet' AND (table_name LIKE 'G_od' OR table_name = 'Missing') ORDER BY ordinal_position",
        Vec::new(),
    ).await.unwrap();
    let result = columns.try_next().await.unwrap().unwrap();
    assert!(columns.try_next().await.unwrap().is_none());
    drop(columns);
    let columns = result;
    assert_eq!(columns.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("Good"); 3]);
    assert_eq!(
        columns.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("block"), Some("timestamp"), Some("value")]
    );

    let server = Server::new(head, 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
    let connection = Arc::new(Connection::new(16 << 20));
    for (schema, table, names) in [
        ("Pallet", "G_od", vec![Some("Good")]),
        ("Pallet", "GOOD", Vec::new()),
        ("information_schema", "tables", vec![Some("tables")]),
    ] {
        let descriptor = FlightDescriptor::new_cmd(
            CommandGetTables {
                catalog: Some(String::from("chain")),
                db_schema_filter_pattern: Some(String::from(schema)),
                table_name_filter_pattern: Some(String::from(table)),
                table_types: vec![String::from("VIEW")],
                include_schema: true,
            }
            .as_any()
            .encode_to_vec(),
        );
        let info =
            server.get_flight_info(connected(descriptor, &connection)).await.unwrap().into_inner();
        let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
        let stream = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
        let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
            stream.map_err(arrow_flight::error::FlightError::from),
        )
        .try_collect()
        .await
        .unwrap();
        let actual = batches
            .iter()
            .flat_map(|batch| batch.column(2).as_string::<i32>().iter())
            .collect::<Vec<_>>();
        assert_eq!(actual, names, "{schema}.{table}");
    }
}

#[test]
fn flight_parameter_error_names_field_plainly() {
    let schema = Schema::new(vec![Field::new(
        "x",
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
        true,
    )]);
    let data =
        FlightData::from(arrow_flight::SchemaAsIpc::new(&schema, &IpcWriteOptions::default()));
    let refused = flight::parameter_data(&data, &mut 0, None).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert!(refused.message().starts_with(r#"parameter "x" has type "#), "{refused}");
    assert!(!refused.message().contains("Some("), "{refused}");
}

#[tokio::test]
async fn flight_delivers_schema_while_first_batch_is_blocked() {
    let (_scratch, store) = crate::history::tests::genesis_store(4);
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::sync_channel::<()>(1);
    let mut entered = Some(entered);
    let mut head = Head::new(store);
    let hook = Arc::new(crate::tables::tests::BeforeHistory(parking_lot::Mutex::new(Some(
        Box::new(move || {
            if let Some(signal) = entered.take() {
                let _ = signal.send(());
            }
            let _ = wait.recv();
        }),
    ))));
    let config = head.template_mut().config().take().unwrap();
    *head.template_mut().config() = Some(config.with_extension(hook));
    let server =
        Server::new(Arc::new(head), 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
    let connection = Arc::new(Connection::new(16 << 20));
    let ticket =
        tickets(&server, &connection, "SELECT block, header FROM blocks", 1).await.pop().unwrap();
    let mut stream = server.do_get(connected(ticket, &connection)).await.unwrap().into_inner();
    shukuzo_test_utils::wait::completed("first batch blocks before reading history", blocked)
        .await
        .unwrap();
    let first = shukuzo_test_utils::wait::completed(
        "schema arrives while the first batch is blocked",
        stream.next(),
    )
    .await
    .unwrap()
    .unwrap();
    let header = arrow::ipc::root_as_message(&first.data_header).unwrap();
    assert_eq!(header.header_type(), arrow::ipc::MessageHeader::Schema);
    drop(release);
    let rest = statement_data(stream).collect::<Vec<_>>().await;
    assert_ne!(rest, []);
}

#[tokio::test]
async fn flight_unread_answer_releases_statement_thread_after_one_chunk() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let pool =
        tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).build().unwrap();
    let registry = substrate_prometheus_endpoint::Registry::new();
    let metrics = flight::Metrics::register(&registry).unwrap();
    let ended = || {
        registry
            .gather()
            .iter()
            .find(|family| family.get_name() == "shukuzo_sql_statement_seconds")
            .unwrap()
            .get_metric()[0]
            .get_histogram()
            .get_sample_count()
    };
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        Some(metrics),
        pool.handle().clone(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let multi = tickets(&server, &connection, "SELECT * FROM generate_series(1, 65536)", 1)
        .await
        .pop()
        .unwrap();
    let mut unread = Vec::with_capacity(4);
    for _ in 0..4 {
        unread
            .push(server.do_get(connected(multi.clone(), &connection)).await.unwrap().into_inner());
    }
    let point = tickets(&server, &connection, "SELECT 7", 1).await.pop().unwrap();
    let data = shukuzo_test_utils::wait::completed(
        "a point statement runs on the one-thread pool beside four unread answers",
        async {
            let stream = server.do_get(connected(point, &connection)).await.unwrap().into_inner();
            let mut batches =
                FlightRecordBatchStream::new_from_flight_data(statement_data(stream).map(Ok));
            let row = batches.try_next().await.unwrap().unwrap();
            assert!(batches.try_next().await.unwrap().is_none());
            row
        },
    )
    .await;
    assert_eq!(data.column(0).as_primitive::<arrow::datatypes::Int64Type>().values(), &[7]);
    assert_eq!(ended(), 1);
    assert!(server.planning.queries.held() > unread.len() * session::pool::SESSION_BYTES);
    drop(unread);
    assert_eq!(server.planning.queries.held(), 0);
    assert_eq!(ended(), 5);
    pool.shutdown_background();
}

#[tokio::test]
async fn flight_do_get_planning_refusal_arrives_on_stream() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT missing FROM blocks";
    let expected = server.get_schema(describe(&connection, sql)).await.unwrap_err();
    let mut handle = vec![0];
    handle.extend_from_slice(
        &CommandStatementQuery { query: String::from(sql), transaction_id: None }
            .as_any()
            .encode_length_delimited_to_vec(),
    );
    let ticket = arrow_flight::sql::TicketStatementQuery {
        statement_handle: prost::bytes::Bytes::from(handle),
    };
    let mut stream = server
        .do_get(connected(Ticket::new(ticket.as_any().encode_to_vec()), &connection))
        .await
        .unwrap()
        .into_inner();
    let status = stream.try_next().await.unwrap_err();
    assert_eq!(status.code(), expected.code());
    assert_eq!(status.message(), expected.message());
}
