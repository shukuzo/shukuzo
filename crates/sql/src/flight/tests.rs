use crate::flight::{Connection, Server, execution, representable};
use crate::history::tests::runtimes::{append, setup};
use crate::session::{Depth, Head, MAX_STATEMENT_BYTES, MAX_STATEMENT_TOKENS};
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
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{
    Command, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandStatementQuery, ProstMessageExt as _, TicketStatementQuery,
};
use arrow_flight::{FlightData, FlightDescriptor, Ticket};
use core::assert_matches;
use core::pin::Pin;
use core::sync::atomic::AtomicU64;
use core::task::Poll;
use core::time::Duration;
use datafusion::common::{DataFusionError, ParamValues};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::parser::DFParserBuilder;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use frame_metadata::{RuntimeMetadata, v14};
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use prost::Message;
use sp_storage::well_known_keys::CODE;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::Semaphore;
use tonic::{Request, Status};

/// The node's admission bound, `shukuzo_node::service::TARGET`, which a serving owner supplies.
const TARGET: Duration = Duration::from_secs(1);

#[global_allocator]
static ALLOCATOR: shukuzo_test_utils::allocations::Counting<std::alloc::System> =
    shukuzo_test_utils::allocations::Counting(std::alloc::System);

fn encode(
    batches: SendableRecordBatchStream,
    options: IpcWriteOptions,
) -> Pin<Box<dyn futures::Stream<Item = Result<FlightData, Status>> + Send>> {
    Box::pin(crate::flight::encode(batches, options))
}

impl Server {
    fn with_ipc_options(mut self, ipc_options: IpcWriteOptions) -> Self {
        self.ipc_options = ipc_options;
        self
    }
}

fn clocked<T>(value: T, connection: &Arc<Connection>) -> Request<T> {
    let mut request = Request::new(value);
    let _ = request.extensions_mut().insert(Arc::clone(connection));
    let _ = request
        .extensions_mut()
        .insert(crate::flight::Clock::new(|| SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
    request
}

fn describe(connection: &Arc<Connection>, query: &str) -> Request<FlightDescriptor> {
    clocked(
        FlightDescriptor::new_cmd(
            CommandStatementQuery { query: query.into(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        ),
        connection,
    )
}

#[tokio::test]
async fn flight_names_the_first_unsupported_header_in_name_order() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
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
    assert_eq!(error.message(), "unknown request metadata shukuzo-a; Flight SQL reads shukuzo-at");
}

#[tokio::test]
async fn session_charges_its_supplied_pool() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    let declared = head.declared(None, Vec::new()).await.unwrap().unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
    let session = head.served(&declared, Arc::clone(&pool), Vec::new()).unwrap();
    assert!(Arc::ptr_eq(&pool, &session.state().runtime_env().memory_pool));
    assert_eq!(pool.reserved(), 0);
    let mut batches =
        session.stream("SELECT 7 AS value", ParamValues::List(Vec::new())).await.unwrap();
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

#[tokio::test]
async fn flight_dropped_reader_keeps_capacity_until_its_producer_ends() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let session = server.session(&connection, None, Vec::new()).await.unwrap();
    let context = session.state().task_ctx();
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::sync_channel(1);
    let (ended, finished) = tokio::sync::oneshot::channel();
    let mut batches = crate::table::stream(
        "Flight result",
        Arc::new(Schema::empty()),
        context,
        move |output, _active| {
            output.try_grow(1)?;
            started.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(3)).unwrap();
            ended.send(()).unwrap();
            Ok(core::iter::empty())
        },
    );
    drop(session);
    let reader = tokio::spawn(async move { batches.try_next().await });
    tokio::time::timeout(Duration::from_secs(3), running).await.unwrap().unwrap();
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    let capacity = (server.pools.available_permits(), connection.queries.available_permits());
    let replacement = match server.session(&connection, None, Vec::new()).await {
        Ok(replacement) => {
            drop(replacement);
            None
        }
        Err(error) => Some(error.code()),
    };
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), finished).await.unwrap().unwrap();
    let returned =
        tokio::time::timeout(Duration::from_secs(3), Arc::clone(&server.pools).acquire_owned())
            .await
            .unwrap()
            .unwrap();
    drop(returned);
    assert_eq!(server.pools.available_permits(), 1);
    assert_eq!(connection.queries.available_permits(), crate::flight::CONNECTION_QUERIES);
    assert_eq!(capacity, (0, crate::flight::CONNECTION_QUERIES - 1));
    assert_eq!(replacement, Some(tonic::Code::ResourceExhausted));
}

#[tokio::test]
async fn flight_cancelled_declaration_keeps_capacity_until_its_worker_ends() {
    for (schema, discovery) in [(false, false), (true, false), (false, true)] {
        let (_scratch, store, _, _) = crate::history::tests::store(0, None);
        let point = store.authority_set().head().unwrap().clone();
        let selected = store.code_at(&point, sp_core::traits::CallContext::Offchain).unwrap();
        let metadata = selected.code().metadata().unwrap();
        let facts = store.facts(&metadata).unwrap().unwrap();
        let server =
            Arc::new(Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None).with_serving(
                Arc::new(Semaphore::new(2)),
                2,
                TARGET,
            ));
        let connection = Arc::new(Connection::new(16 << 20));
        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let head = Arc::clone(&server.head);
        let parked = tokio::task::spawn_blocking(move || {
            let declarations = crate::session::tests::lock_declarations(&head);
            locked.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(3)).unwrap();
            drop(declarations);
        });
        tokio::time::timeout(Duration::from_secs(3), ready).await.unwrap().unwrap();
        let idle = Arc::strong_count(&facts);
        let serving = Arc::clone(&server);
        let client = Arc::clone(&connection);
        let request = tokio::spawn(async move {
            let request = if discovery {
                clocked(
                    FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec()),
                    &client,
                )
            } else {
                describe(&client, "SELECT 7 AS value")
            };
            if schema {
                serving.get_schema(request).await.map(drop)
            } else {
                serving.get_flight_info(request).await.map(drop)
            }
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while Arc::strong_count(&facts) <= idle {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the declaration worker did not capture its metadata facts");
        request.abort();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), request)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        let capacity = (server.pools.available_permits(), connection.queries.available_permits());
        let replacement = if discovery {
            Arc::clone(&connection.queries)
                .try_acquire_many_owned(u32::try_from(crate::flight::CONNECTION_QUERIES).unwrap())
        } else {
            Arc::clone(&server.pools).try_acquire_owned()
        };
        let admitted = replacement.is_ok();
        drop(replacement);
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), parked).await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while Arc::strong_count(&facts) != idle
                || server.queries.available_permits() != 2
                || server.pools.available_permits() != 1
                || connection.queries.available_permits() != crate::flight::CONNECTION_QUERIES
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the declaration worker did not return its capacity");
        assert_eq!(capacity, (usize::from(discovery), crate::flight::CONNECTION_QUERIES - 1));
        assert!(!admitted, "a cancelled declaration still owns its query capacity");
    }
}

#[tokio::test]
async fn flight_completed_reader_returns_capacity_and_preserves_rows() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let session = server.head.session(None, server.bytes).await.unwrap().unwrap();
    let definition = Arc::clone(&session.state().scalar_functions()["to_timestamp"]);
    drop(session.schema("SELECT 7 AS value", ParamValues::List(Vec::new())).await.unwrap());
    let info = server
        .get_flight_info(describe(&connection, "SELECT 7 AS value"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(server.pools.available_permits(), 0);
    let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
    let data = server.do_get(clocked(ticket, &connection)).await.unwrap().into_inner();
    let mut batches = FlightRecordBatchStream::new_from_flight_data(data.map_err(Into::into));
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
    assert_eq!(server.pools.available_permits(), 1);
    assert_eq!(connection.queries.available_permits(), crate::flight::CONNECTION_QUERIES);

    let reused = server.head.session(None, server.bytes).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&definition, &reused.state().scalar_functions()["to_timestamp"]));
}

#[tokio::test]
async fn flight_varchar_casts_use_utf8() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT CAST('text' AS VARCHAR) AS value";
    let described = server.get_schema(describe(&connection, sql)).await.unwrap().into_inner();
    assert_eq!(Schema::try_from(described).unwrap().field(0).data_type(), &DataType::Utf8);
    let info = server.get_flight_info(describe(&connection, sql)).await.unwrap().into_inner();
    assert_eq!(info.clone().try_decode_schema().unwrap().field(0).data_type(), &DataType::Utf8);
    let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
    let data = server.do_get(clocked(ticket, &connection)).await.unwrap().into_inner();
    let mut batches = FlightRecordBatchStream::new_from_flight_data(data.map_err(Into::into));
    let batch = batches.try_next().await.unwrap().unwrap();
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8);
    let values = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(values.value(0), "text");
    assert!(batches.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn flight_encoder_and_producer_share_one_serving_permit() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Connection::new(16 << 20);
    let session = server.session(&connection, None, Vec::new()).await.unwrap();
    let context = session.state().task_ctx();
    let work = execution(
        Arc::clone(&server.queries),
        server.serving,
        Some(Arc::clone(&connection.executing)),
        None,
    )
    .await
    .unwrap();
    let values: ArrayRef = Arc::new(StringArray::from(vec!["one", "two"]));
    let expected = RecordBatch::try_from_iter([("value", values)]).unwrap();
    let batch = expected.clone();
    let (started, running) = tokio::sync::oneshot::channel();
    let (ended, finished) = tokio::sync::oneshot::channel();
    let batches = crate::table::tests::produce(
        "Flight result",
        expected.schema(),
        &context,
        move |emit, _closed, _output| {
            started.send(()).unwrap();
            let consumed = emit(batch)?;
            drop(work);
            ended.send(consumed).unwrap();
            Ok(())
        },
    );
    drop((session, context));
    tokio::time::timeout(Duration::from_secs(3), running).await.unwrap().unwrap();
    assert_eq!(server.queries.available_permits(), 0);
    let data = crate::flight::encode(batches, IpcWriteOptions::default());
    let decoded = FlightRecordBatchStream::new_from_flight_data(data.map_err(Into::into));
    let received =
        tokio::time::timeout(Duration::from_secs(3), decoded.try_collect::<Vec<_>>()).await;
    let consumed = tokio::time::timeout(Duration::from_secs(3), finished).await.unwrap().unwrap();
    assert_eq!(server.queries.available_permits(), 1);
    assert_eq!(connection.executing.available_permits(), 1);
    assert_eq!(
        received
            .expect("the Flight encoder waited for its producer's only serving permit")
            .unwrap(),
        vec![expected]
    );
    assert!(consumed, "the producer's one queued batch was acknowledged");
}

#[tokio::test]
async fn flight_one_serving_permit_preserves_two_source_rows() {
    let (_scratch, store) = crate::history::tests::genesis_store_at(1, 4);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None).with_serving(
        Arc::new(Semaphore::new(1)),
        1,
        TARGET,
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let info = server
        .get_flight_info(describe(
            &connection,
            "SELECT number FROM blocks UNION ALL SELECT number FROM blocks ORDER BY number",
        ))
        .await
        .unwrap()
        .into_inner();
    let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
    let data = server.do_get(clocked(ticket, &connection)).await.unwrap().into_inner();
    let decoded = FlightRecordBatchStream::new_from_flight_data(data.map_err(Into::into));
    let batches = tokio::time::timeout(Duration::from_secs(3), decoded.try_collect::<Vec<_>>())
        .await
        .unwrap()
        .unwrap();
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            arrow::array::as_primitive_array::<UInt32Type>(batch.column(0).as_ref())
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(rows, vec![0, 0, 1, 1, 2, 2, 3, 3, 4, 4]);
    assert_eq!(server.queries.available_permits(), 1);
    assert_eq!(connection.executing.available_permits(), 1);
    assert_eq!(server.pools.available_permits(), 1);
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

#[test]
fn flight_prepared_binding_preserves_old_values_on_refusal() {
    let connection = Connection::new(16 << 10);
    let pool = Arc::clone(&connection.prepared);
    let id = connection.prepare(&AtomicU64::new(0), "SELECT $1".into()).unwrap();
    let number = crate::flight::handle(&id).unwrap();
    let batch = |text: String| {
        let values: ArrayRef = Arc::new(StringArray::from(vec![text]));
        RecordBatch::try_from_iter([("value", values)]).unwrap()
    };
    connection.bind(number, &batch("before".into())).unwrap();
    let held = pool.reserved();
    assert!(connection.bind(number, &batch("x".repeat(32 << 10))).is_err());
    assert_eq!(pool.reserved(), held);
    let (sql, parameters, memory) = connection.statement(&id).unwrap();
    let ParamValues::List(values) = &parameters else { panic!("list parameters") };
    assert_eq!(values[0].value, datafusion::common::ScalarValue::Utf8(Some("before".into())));
    drop(connection);
    assert!(pool.reserved() > 0);
    drop((sql, parameters, memory));
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn flight_ticket_expiration_uses_its_advertised_absolute_deadline() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    for expired in [false, true] {
        let info =
            server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap().into_inner();
        let expires: SystemTime = info.endpoint[0].expiration_time.unwrap().try_into().unwrap();
        assert_eq!(expires, SystemTime::UNIX_EPOCH + Duration::from_secs(1030));
        let mut request = clocked(info.endpoint[0].ticket.clone().unwrap(), &connection);
        let now = expires - Duration::from_nanos(u64::from(!expired));
        let _ = request.extensions_mut().insert(crate::flight::Clock::new(move || now));
        let result = server.do_get(request).await;
        if expired {
            let refusal = result.err().unwrap();
            assert_eq!(refusal.code(), tonic::Code::NotFound);
            assert_eq!(refusal.message(), "unused result ticket expired after 30 seconds");
        } else {
            drop(result.unwrap());
        }
        assert_eq!(server.pools.available_permits(), 1);
        assert_eq!(connection.queries.available_permits(), crate::flight::CONNECTION_QUERIES);
        assert_eq!(server.tickets.available_permits(), crate::flight::MAX_TICKETS);
    }
}

#[tokio::test]
async fn flight_discovery_schema_waits_for_a_query_permit() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None).with_serving(
        Arc::new(Semaphore::new(1)),
        1,
        Duration::from_secs(1),
    );
    let permit = Arc::clone(&server.queries).acquire_owned().await.unwrap();
    let request = clocked(
        FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec()),
        &Arc::new(Connection::new(16 << 20)),
    );
    let schema = server.get_schema(request);
    tokio::pin!(schema);
    assert!(schema.as_mut().now_or_never().is_none());
    drop(permit);
    assert!(server.queries.try_acquire().is_err(), "the queued discovery owns the next permit");
    let result = schema.await.unwrap().into_inner();
    let described = CommandGetTableTypes {}.into_builder().schema();
    let expected: arrow_flight::SchemaResult =
        arrow_flight::SchemaAsIpc::new(&described, &IpcWriteOptions::default()).try_into().unwrap();
    assert_eq!(result, expected, "get_schema must use default IPC options");
    assert_eq!(server.queries.available_permits(), 1);
}

#[tokio::test]
async fn flight_immediate_admission_refuses_in_one_poll_and_returns_permits() {
    for (exhausted, refusal) in [
        (
            "connection",
            "this connection is running another statement, the most a connection runs at once, \
             and it did not end within 0 ms; send this statement again when it has ended, or over \
             another connection",
        ),
        (
            "pool",
            "SQL statements and JSON-RPC calls are running 1 at once, the most this node runs, and \
             none ended within 0 ms; send this statement again when one has ended",
        ),
    ] {
        let pool = Arc::new(Semaphore::new(1));
        let connection = Arc::new(Semaphore::new(1));
        let held = match exhausted {
            "connection" => Arc::clone(&connection),
            _ => Arc::clone(&pool),
        }
        .acquire_owned()
        .await
        .unwrap();
        let refused = execution(Arc::clone(&pool), 1, Some(Arc::clone(&connection)), None)
            .now_or_never()
            .expect("immediate admission decides in one poll");
        assert_eq!(
            refused.unwrap_err().message(),
            refusal,
            "an exhausted {exhausted} refuses at once"
        );
        assert_eq!(
            pool.available_permits() + connection.available_permits(),
            1,
            "a refusal on the {exhausted} returns every permit it took"
        );
        drop(held);
    }
}

#[tokio::test]
async fn flight_admission_follows_permits_not_the_task_budget() {
    for spent in 0.. {
        let admitted = tokio::spawn(async move {
            let pool = Arc::new(Semaphore::new(1));
            let connection = Arc::new(Semaphore::new(1));
            core::future::poll_fn(|cx| {
                for _ in 0..spent {
                    match tokio::task::coop::poll_proceed(cx) {
                        Poll::Ready(progress) => progress.made_progress(),
                        Poll::Pending => return Poll::Ready(None),
                    }
                }
                let admission = std::pin::pin!(execution(
                    Arc::clone(&pool),
                    1,
                    Some(Arc::clone(&connection)),
                    Some(Duration::from_secs(1)),
                ));
                Poll::Ready(Some(admission.poll(cx).map(|work| work.is_ok())))
            })
            .await
        })
        .await
        .unwrap();
        let Some(admitted) = admitted else { break };
        assert_eq!(
            admitted,
            Poll::Ready(true),
            "free permits admit a request after {spent} budget units were spent"
        );
    }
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
                DecodedPayload::None => {}
                DecodedPayload::Schema(_) => panic!("one schema message"),
            }
        }
        assert_eq!(received.len(), 3, "a batch without rows sends no message");
        for (actual, expected) in received.iter().zip(sent.clone()) {
            assert_eq!(actual.schema(), schema);
            assert_eq!(actual.columns(), expected.columns());
        }
    }
}

#[tokio::test]
async fn flight_states_status_once() {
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

#[test]
fn flight_refuses_large_lists() {
    let item = Arc::new(Field::new("item", DataType::Utf8, true));
    let listed = Schema::new(vec![Field::new(
        "outer",
        DataType::Struct(vec![Field::new("inner", DataType::List(Arc::clone(&item)), true)].into()),
        true,
    )]);
    representable(listed.fields(), "", Depth::ROOT).unwrap();
    let large = Schema::new(vec![Field::new(
        "outer",
        DataType::Struct(vec![Field::new("inner", DataType::LargeList(item), true)].into()),
        true,
    )]);
    let status = representable(large.fields(), "", Depth::ROOT).unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    assert!(status.message().contains("outer.inner"), "{status}");
}

// The storage relation's native `value` schema, including its produced view containers.
type Stored = (String, Vec<u8>, Vec<String>, [String; 1]);

#[tokio::test]
async fn flight_compacts_storage_value_views() {
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    let mut registry = scale_info::Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<Stored>()).id;
    let metadata = Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into()));
    let shukuzo_core::schema::SelectedStorage { schema, hashers: _ } =
        shukuzo_core::schema::Schema::new(metadata, &[0; 32], &[])
            .unwrap()
            .storage(&frame_decode::storage::StorageInfo {
                keys: Vec::new().into(),
                value_id: id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            })
            .unwrap();
    let field = shukuzo_core::schema::view(&schema.columns()[0].1);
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
        head.template_mut().scalar_functions().get_or_insert_default().push(Arc::new(create_udf(
            "payload",
            Vec::new(),
            payload.data_type().clone(),
            Volatility::Volatile,
            Arc::new(move |_| Ok(ColumnarValue::Array(Arc::clone(&source)))),
        )));
        let server = Server::new(Arc::new(head), bytes, 1, None);
        let mut batches = server
            .execute(&describe(&connection, "SELECT payload()"), None, Vec::new())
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
}

#[test]
fn flight_compaction_keeps_compact_and_overlapping_views() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
    let memory = MemoryConsumer::new("test").register(&pool);
    let compact: ArrayRef = Arc::new(StringViewArray::from(vec!["a string beyond twelve bytes"]));
    let overlapping =
        arrow::compute::take(compact.as_ref(), &UInt32Array::from(vec![0, 0]), None).unwrap();
    let primitive: ArrayRef = Arc::new(UInt32Array::from(vec![1]));
    for array in [compact, overlapping, primitive] {
        let result = super::compact_array(&array, &memory, Depth::ROOT).unwrap();
        assert!(Arc::ptr_eq(&array, &result));
        assert_eq!(pool.reserved(), 0);
    }
}

#[tokio::test]
async fn flight_compaction_preserves_views_nulls_and_metadata() {
    let text = StringViewArray::from(vec![
        Some("x".repeat(8192)),
        None,
        Some("selected string beyond twelve bytes".into()),
    ])
    .slice(1, 2);
    let binary =
        BinaryViewArray::from_iter([Some(vec![0; 8192]), None, Some(vec![5; 32])]).slice(1, 2);
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("text", DataType::Utf8View, true),
            Field::new("bytes", DataType::BinaryView, true),
        ],
        HashMap::from([("shukuzo.status".into(), "{}".into())]),
    ));
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(text), Arc::new(binary)]).unwrap();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
    let memory = MemoryConsumer::new("test").register(&pool);
    let input =
        RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter([Ok(batch.clone())]));
    let mut compacted = super::compact(input, memory);
    let result = compacted.try_next().await.unwrap().unwrap();
    assert_eq!(result, batch);
    assert!(result.get_array_memory_size() < 4096);
    assert!(pool.reserved() >= result.get_array_memory_size());
    assert!(pool.reserved() > 0);
    let received = messages(schema, vec![result], None).await;
    assert_eq!(received.len(), 1);
    let (DecodedPayload::RecordBatch(actual), metadata) = &received[0] else {
        panic!("view batch")
    };
    assert_eq!(actual.columns(), batch.columns());
    assert_eq!(metadata, &Vec::<u8>::new());
    drop(compacted);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn flight_compaction_refuses_before_copying() {
    use shukuzo_test_utils::allocations;
    let array: ArrayRef = Arc::new(
        StringViewArray::from(vec!["x".repeat(8192), "selected string beyond twelve bytes".into()])
            .slice(1, 1),
    );
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
    let memory = MemoryConsumer::new("test").register(&pool);
    let result = super::compact_array(&array, &memory, Depth::ROOT).unwrap();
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
    let error = super::compact_array(&array, &memory, Depth::ROOT).unwrap_err();
    let calls = allocations::thread().unwrap().since(before);
    assert!(matches!(&error, DataFusionError::ResourcesExhausted(_)));
    assert_eq!(error.to_string(), expected.to_string());
    assert_eq!(calls, refusal, "refused compaction allocated beyond its error");
    assert_eq!(pool.reserved(), 0);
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
    let mut compacted = super::compact(input, memory);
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
    let mut compacted = super::compact(input, MemoryConsumer::new("test").register(&pool));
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
    let _ = super::compact_array(&array, &memory, Depth::ROOT).unwrap();
    let required = memory.size();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(required));
    let batch =
        RecordBatch::try_from_iter([("first", Arc::clone(&array)), ("second", array)]).unwrap();
    let input = RecordBatchStreamAdapter::new(batch.schema(), stream::iter([Ok(batch)]));
    let mut compacted = super::compact(input, MemoryConsumer::new("test").register(&pool));
    assert!(matches!(compacted.try_next().await, Err(DataFusionError::ResourcesExhausted(_))));
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn flight_compaction_keeps_unchanged_containers() {
    let schema = crate::block::fields();
    let DataType::List(body) = schema.field_with_name("body").unwrap().data_type() else {
        panic!("blocks.body")
    };
    let text: ArrayRef = Arc::new(StringViewArray::from(vec!["a string beyond twelve bytes"]));
    let item = Arc::new(Field::new("item", DataType::Utf8View, true));
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(ListArray::new(
            Arc::clone(body),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(BinaryArray::from_iter_values([b"opaque extrinsic"])),
            None,
        )),
        Arc::new(StructArray::new(vec![Arc::clone(&item)].into(), vec![Arc::clone(&text)], None)),
        Arc::new(ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::clone(&text),
            None,
        )),
        Arc::new(FixedSizeListArray::new(item, 1, text, None)),
    ];
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(0));
    let memory = MemoryConsumer::new("test").register(&pool);
    for array in arrays {
        let result = super::compact_array(&array, &memory, Depth::ROOT);
        assert!(result.is_ok(), "unchanged container reserved a copy: {result:?}");
        assert!(Arc::ptr_eq(&array, &result.unwrap()));
        assert_eq!(pool.reserved(), 0);
    }
}

#[test]
fn flight_compaction_preserves_sliced_parent_nulls_and_offsets() {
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
    let arrays: Vec<ArrayRef> = vec![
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
    for array in arrays {
        let array = array.slice(1, 2);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
        let memory = MemoryConsumer::new("test").register(&pool);
        let result = super::compact_array(&array, &memory, Depth::ROOT).unwrap();
        assert_eq!(result.as_ref(), array.as_ref());
        assert!(!Arc::ptr_eq(&result, &array));
        drop((result, memory));
        assert_eq!(pool.reserved(), 0);
    }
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
        let server = Server::new(Arc::new(Head::new(Arc::clone(&store))), 64 << 20, 1, None)
            .with_ipc_options(options);
        let info = server
            .get_flight_info(describe(&connection, "SELECT 'Flight result' AS value"))
            .await
            .unwrap()
            .into_inner();
        let data = server
            .do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection))
            .await
            .unwrap()
            .into_inner()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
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

/// Heads under one metadata identity share declarations, with no statement head or pool held.
#[tokio::test]
async fn declarations_reuse_across_blocks() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
    );
    let states = vec![BTreeMap::from([(Vec::from(CODE), code)]); 3];
    let (_scratch, store, _, _) =
        crate::history::tests::imported(states, Default::default(), None, &[], &[], false);
    let server = Server::new(Arc::new(Head::new(Arc::clone(&store))), 64 << 20, 2, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let start = || server.session(&connection, None, Vec::new());
    let first = start().await.unwrap();
    {
        let _import = store.import_lock().upgradable_read();
        assert!(store.close().unwrap().is_some());
    }

    let previous = first.tables().head.header().number - 1;
    let second = server
        .session(&connection, Some(&sp_runtime::generic::BlockId::Number(previous)), Vec::new())
        .await
        .unwrap();
    assert_ne!(first.tables().head.header().number, second.tables().head.header().number);
    let name = first.state().config_options().catalog.default_catalog.clone();
    let left = first.state().catalog_list().catalog(&name).unwrap();
    let right = second.state().catalog_list().catalog(&name).unwrap();
    assert!(Arc::ptr_eq(&left, &right));
    assert!(!Arc::ptr_eq(first.tables(), second.tables()));
    assert!(!Arc::ptr_eq(
        &first.state().runtime_env().memory_pool,
        &second.state().runtime_env().memory_pool
    ));
    let ended = Arc::downgrade(second.tables());
    // reason: the server holds two query pools, and the second session's frees one for the next.
    drop(second);
    assert!(
        ended.upgrade().is_none(),
        "declarations must not pin a session or a head other than the latest"
    );
    let again = start().await.unwrap();
    assert_eq!(again.tables().head.hash(), first.tables().head.hash());
    assert!(
        !Arc::ptr_eq(first.tables(), again.tables()),
        "a close changes the store's catalogue, so the latest head's tables are read again"
    );
    drop(first);
    let last = start().await.unwrap();
    assert!(
        Arc::ptr_eq(again.tables(), last.tables()),
        "a call at the latest head under an unchanged catalogue reads no tables again"
    );
}

/// Bootstrap None and each runtime metadata select their own declarations, shared while held.
#[tokio::test]
async fn declarations_change_with_metadata() {
    let old = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
    );
    let new = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
            name: "AnotherPallet",
            storage: None,
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 7,
        }]),
    );
    let states =
        Vec::from([old, new.clone(), new].map(|code| BTreeMap::from([(Vec::from(CODE), code)])));
    let (_scratch, store, _, _) =
        crate::history::tests::imported(states, Default::default(), None, &[], &[], true);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 2, None);
    let declared = async |block| {
        server
            .declared(Some(&sp_runtime::generic::BlockId::Number(block)), Vec::new())
            .await
            .unwrap()
    };
    let mut previous: Option<Arc<crate::session::Declaration>> = None;
    for block in [4092, 4093, 4095] {
        let first = declared(block).await;
        let second = declared(block).await;
        assert_eq!(first.tables.code.is_none(), block == 4092);
        assert!(Arc::ptr_eq(&first.catalog, &second.catalog));
        if let Some(previous) = &previous {
            assert!(!Arc::ptr_eq(&first.catalog, &previous.catalog));
        }
        previous = Some(first);
    }
}

/// Expiry drops an unused stream and its pool without `DoGet` or another protocol request.
#[tokio::test]
async fn ticket_expiry_releases_unused_query() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let _ = server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap();
    assert_eq!(server.pools.available_permits(), 0);
    let (deadline, _) = connection.deadline();
    connection.expire(deadline.unwrap());
    assert_eq!(connection.deadline().0, None);
    assert_eq!(server.pools.available_permits(), 1);
    assert_eq!(server.tickets.available_permits(), crate::flight::MAX_TICKETS);
}

/// Removing a ticket in `DoGet` makes a simultaneous expiry harmless and cannot duplicate its pool.
#[tokio::test]
async fn ticket_expiry_races_do_get() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let info =
        server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap().into_inner();
    let deadline = connection.deadline().0.unwrap();
    let result = server
        .do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection))
        .await
        .unwrap();
    connection.expire(deadline);
    assert_eq!(server.pools.available_permits(), 0);
    drop(result);
    assert_eq!(server.pools.available_permits(), 1);
    let missing = server
        .do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection))
        .await
        .err()
        .unwrap();
    assert_eq!(missing.code(), tonic::Code::NotFound);
}

/// Admission precedes `DoGet` work, while admitted batches survive overload longer than TARGET;
/// the paused clock crosses it at once.
#[tokio::test(start_paused = true)]
async fn flight_admitted_stream_completes_under_overload() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 2, None).with_serving(
        Arc::new(Semaphore::new(2)),
        2,
        TARGET,
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let info =
        server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap().into_inner();
    let mut delivery = server
        .do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection))
        .await
        .unwrap()
        .into_inner();
    let _ = delivery.next().await.unwrap().unwrap();
    let held = Arc::clone(&server.queries).acquire_many_owned(2).await.unwrap();
    assert_matches!(tokio::time::timeout(TARGET * 2, delivery.next()).await, Err(_));
    drop(held);
    let _ = delivery.next().await.unwrap().unwrap();
    assert!(delivery.next().await.is_none());
}

#[tokio::test]
async fn flight_new_do_get_is_refused_before_work() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None).with_serving(
        Arc::new(Semaphore::new(1)),
        1,
        Duration::from_millis(40),
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let info =
        server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap().into_inner();
    let held = Arc::clone(&server.queries).acquire_owned().await.unwrap();
    let result =
        server.do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection)).await;
    assert_eq!(result.err().expect("new request must be busy").code(), tonic::Code::Unavailable);
    assert_eq!(connection.handles.lock().queries.len(), 1, "refusal must preserve the ticket");
    drop(held);
}

async fn operators_wait_for_admission(sql: &str) {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let calls = Arc::new(AtomicU64::new(0));
    let observed = Arc::clone(&calls);
    let mut head = Head::new(store);
    head.template_mut().scalar_functions().get_or_insert_default().push(Arc::new(
        datafusion::logical_expr::create_udf(
            "observe_operator",
            vec![DataType::Int64],
            DataType::Int64,
            datafusion::logical_expr::Volatility::Volatile,
            Arc::new(move |arguments| {
                let _ = observed.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
                Ok(arguments[0].clone())
            }),
        ),
    ));
    let permits = Arc::new(Semaphore::new(1));
    let server = Server::new(Arc::new(head), 64 << 20, 1, None).with_serving(
        Arc::clone(&permits),
        1,
        TARGET,
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let info = server.get_flight_info(describe(&connection, sql)).await.unwrap().into_inner();
    assert_eq!(calls.load(core::sync::atomic::Ordering::SeqCst), 0);
    let mut delivery = server
        .do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection))
        .await
        .unwrap()
        .into_inner();
    let _ = delivery.next().await.unwrap().unwrap();
    let held = Arc::clone(&permits).acquire_owned().await.unwrap();
    let next = delivery.next();
    tokio::pin!(next);
    assert!(next.as_mut().now_or_never().is_none());
    // reason: partition tasks start independently of the consumer's next poll.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        calls.load(core::sync::atomic::Ordering::SeqCst),
        0,
        "an operator evaluated while the sole serving permit was occupied: {sql}"
    );
    drop(held);
    let _ = tokio::time::timeout(Duration::from_secs(3), next)
        .await
        .expect("a freed serving permit must wake the waiting result")
        .expect("the result continues")
        .unwrap();
    while let Some(batch) = delivery.next().await {
        let _ = batch.unwrap();
    }
    assert!(calls.load(core::sync::atomic::Ordering::SeqCst) > 0, "{sql}");
}

#[tokio::test]
async fn flight_projection_evaluates_operators_only_once_admitted() {
    operators_wait_for_admission("SELECT observe_operator(1) AS value").await;
}

#[tokio::test]
async fn flight_partitions_evaluate_operators_only_once_admitted() {
    operators_wait_for_admission("SELECT observe_operator(1) UNION ALL SELECT observe_operator(2)")
        .await;
}

#[tokio::test]
async fn flight_aggregate_evaluates_operators_only_once_admitted() {
    operators_wait_for_admission(
        "SELECT sum(value) FROM (SELECT observe_operator(1) AS value UNION ALL SELECT observe_operator(2) AS value)",
    )
    .await;
}

#[tokio::test]
async fn flight_ticket_capacity_is_busy_and_one_connection_cannot_hold_all() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 16, None);
    let connection = Arc::new(Connection::new(16 << 20));
    for _ in 0..crate::flight::CONNECTION_QUERIES {
        let _ = server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap();
    }
    assert_eq!(
        server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(
        server.tickets.available_permits(),
        crate::flight::MAX_TICKETS - crate::flight::CONNECTION_QUERIES
    );
    let held = Arc::clone(&server.tickets)
        .acquire_many_owned(server.tickets.available_permits() as u32)
        .await
        .unwrap();
    let other = Arc::new(Connection::new(16 << 20));
    assert_eq!(
        server.get_flight_info(describe(&other, "SELECT 1")).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    drop(held);
}

/// A discovery result's unused ticket is one of its connection's queries, as a statement's is:
/// one connection's discovery tickets stop at `CONNECTION_QUERIES` and leave the process's other
/// tickets to other connections.
#[tokio::test]
async fn discovery_tickets_count_against_the_connection_share() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 16, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let types = || {
        clocked(
            FlightDescriptor::new_cmd(CommandGetTableTypes {}.as_any().encode_to_vec()),
            &connection,
        )
    };
    for _ in 0..crate::flight::CONNECTION_QUERIES {
        let _ = server.get_flight_info(types()).await.unwrap();
    }
    assert_eq!(
        server.get_flight_info(types()).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(
        server.tickets.available_permits(),
        crate::flight::MAX_TICKETS - crate::flight::CONNECTION_QUERIES
    );
    let other = Arc::new(Connection::new(16 << 20));
    let _ = server.get_flight_info(describe(&other, "SELECT 1")).await.unwrap();
}

/// A ticket's deadline is `TICKET_EXPIRATION` after the clock's reading once its result is
/// ready, not when its statement arrived; a fetch at the deadline says the ticket expired, both
/// while the connection still holds it, whatever deadline its handle claims, and after the
/// connection's timer removed it.
#[tokio::test]
async fn ticket_lives_from_its_result_and_says_when_it_expired() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let serving = Arc::new(Semaphore::new(1));
    // reason: each unused ticket keeps its result's pool.
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 2, None).with_serving(
        Arc::clone(&serving),
        1,
        TARGET,
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let arrived = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
    let ready = arrived + Duration::from_secs(31);
    let now = Arc::new(parking_lot::Mutex::new(arrived));
    let statement = || {
        let mut request = describe(&connection, "SELECT 1");
        let now = Arc::clone(&now);
        let _ = request.extensions_mut().insert(crate::flight::Clock::new(move || *now.lock()));
        request
    };
    let fetch = |ticket: Ticket, at: SystemTime| {
        let mut request = clocked(ticket, &connection);
        let _ = request.extensions_mut().insert(crate::flight::Clock::new(move || at));
        request
    };
    let expires = ready + crate::flight::TICKET_EXPIRATION;
    let mut tickets = Vec::new();
    for _ in 0..2 {
        *now.lock() = arrived;
        // reason: the statement waits for the one query permit while the clock moves on.
        let held = Arc::clone(&serving).acquire_owned().await.unwrap();
        let mut describing = std::pin::pin!(server.get_flight_info(statement()));
        assert!((&mut describing).now_or_never().is_none());
        *now.lock() = ready;
        drop(held);
        let info = describing.await.unwrap().into_inner();
        let advertised: SystemTime = info.endpoint[0].expiration_time.unwrap().try_into().unwrap();
        assert_eq!(advertised, expires);
        tickets.push(info.endpoint[0].ticket.clone().unwrap());
    }
    assert_eq!(connection.deadline().0, Some(expires));
    let expired = (tonic::Code::NotFound, "unused result ticket expired after 30 seconds");
    let Command::TicketStatementQuery(held) = crate::flight::command(&tickets[0].ticket).unwrap()
    else {
        panic!("a result ticket")
    };
    let forged = TicketStatementQuery {
        statement_handle: crate::flight::Ticket::encode(
            &held.statement_handle[..8],
            expires + Duration::from_secs(3600),
        )
        .unwrap()
        .into(),
    };
    let refusal = server
        .do_get(fetch(Ticket::new(forged.as_any().encode_to_vec()), expires))
        .await
        .err()
        .unwrap();
    assert_eq!((refusal.code(), refusal.message()), expired);
    connection.expire(expires);
    assert_eq!(connection.deadline().0, None);
    let refusal = server.do_get(fetch(tickets[1].clone(), expires)).await.err().unwrap();
    assert_eq!((refusal.code(), refusal.message()), expired);
}

/// A bootstrap has no metadata identity but still shares its declarations while they are held.
#[tokio::test]
async fn declarations_bootstrap_none() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let declared =
        || server.declared(Some(&sp_runtime::generic::BlockId::Number(4092)), Vec::new());
    let first = declared().await.unwrap();
    let second = declared().await.unwrap();
    assert!(first.tables.code.is_none());
    assert!(second.tables.code.is_none());
    assert!(Arc::ptr_eq(&first.catalog, &second.catalog));
    let held = Arc::downgrade(&first.catalog);
    drop((first, second));
    assert!(held.upgrade().is_none(), "declarations no head or session holds are not kept");
}

/// Statements, prepared statements and schema requests at the published head plan over the
/// declarations the server's head holds: each open result holds them once more, each ended
/// request releases its hold, and none declares again.
#[tokio::test]
async fn flight_paths_share_the_held_declarations() {
    let (_scratch, store) = crate::history::tests::genesis_store(4);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 4, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let latest = || server.declared(None, Vec::new());
    let held = latest().await.unwrap();
    let holders = Arc::strong_count(&held.catalog);
    let sql = "SELECT max(number) AS head FROM blocks";
    let prepared = || {
        let handle = connection.prepare(&server.sequence, sql.into()).unwrap();
        clocked(
            FlightDescriptor::new_cmd(
                CommandPreparedStatementQuery { prepared_statement_handle: handle.into() }
                    .as_any()
                    .encode_to_vec(),
            ),
            &connection,
        )
    };

    for request in [describe(&connection, sql), prepared()] {
        let _ = server.get_schema(request).await.unwrap();
        assert_eq!(Arc::strong_count(&held.catalog), holders);
    }
    let mut open = Vec::new();
    for request in [describe(&connection, sql), prepared()] {
        open.push(server.get_flight_info(request).await.unwrap().into_inner());
        assert_eq!(
            Arc::strong_count(&held.catalog),
            holders + open.len(),
            "each unredeemed result's session holds the head's declarations"
        );
    }
    assert!(Arc::ptr_eq(&held, &latest().await.unwrap()));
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
    let refused = crate::flight::parameter_data(&data, &mut 0, &mut None).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert!(
        refused.message().contains(&format!("parameters are in {other:?} endian byte order")),
        "{refused}"
    );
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
            let result = representable(schema.fields(), "", Depth::ROOT);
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
    let data = int32_parameter_batch(1, 1, None);
    let mut schema = Some(Schema::new(vec![Field::new("value", DataType::Int32, true)]));
    let refused = crate::flight::parameter_data(&data, &mut 0, &mut schema).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), "null parameter has no validity bytes");
}

#[test]
fn flight_parameters_refuse_unexpected_variadic_buffers() {
    let data = int32_parameter_batch(1, 0, Some(&[0]));
    let mut schema = Some(Schema::new(vec![Field::new("value", DataType::Int32, true)]));
    let refused = crate::flight::parameter_data(&data, &mut 0, &mut schema).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert_eq!(refused.message(), "flat parameters have no variadic buffers");
}

#[test]
fn flight_parameters_refuse_row_counts_without_allocating_their_rows() {
    let mut allocated = Vec::new();
    for length in [2, i64::MAX] {
        let data = int32_parameter_batch(length, 0, None);
        let mut schema = Some(Schema::new(vec![Field::new("value", DataType::Int32, true)]));
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let refused = crate::flight::parameter_data(&data, &mut 0, &mut schema).unwrap_err();
        let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        assert_eq!(refused.message(), "parameters require one Arrow row");
        allocated.push(calls.bytes);
    }
    assert_eq!(allocated[0], allocated[1]);
}

#[tokio::test]
async fn parameter_header_mutations_return_a_flight_status() {
    let column: ArrayRef = Arc::new(arrow::array::Int32Array::from(vec![7_i32]));
    let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
    let stream = RecordBatchStreamAdapter::new(batch.schema(), stream::iter([Ok(batch)]));
    let messages =
        encode(Box::pin(stream), IpcWriteOptions::default()).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(messages.len(), 2);
    let mut schema = None;
    crate::flight::parameter_data(&messages[0], &mut 0, &mut schema).unwrap();
    crate::flight::parameter_data(&messages[1], &mut 0, &mut schema).unwrap();
    for (index, message) in messages.iter().enumerate() {
        let mut refused = 0_usize;
        for offset in 0..message.data_header.len() {
            for mask in [1_u8, 128, 255] {
                let mut header = Vec::from(message.data_header.as_ref());
                header[offset] ^= mask;
                let mut candidate = message.clone();
                candidate.data_header = prost::bytes::Bytes::from(header);
                let mut schema = if index == 0 { None } else { schema.clone() };
                if let Err(error) = crate::flight::parameter_data(&candidate, &mut 0, &mut schema) {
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
        crate::flight::parameter_data(&data, &mut bytes, &mut schema)
            .map_err(arrow_flight::error::FlightError::from)?;
        Ok(data)
    });
    let mut batches = FlightRecordBatchStream::new_from_flight_data(data);
    assert_eq!(batches.try_next().await.unwrap().unwrap(), batch);
    assert!(batches.try_next().await.unwrap().is_none());
}

/// The stack of a thread serving a statement: Rust's default for a spawned thread, which the SDK's
/// Tokio runtime, `sc_cli::build_runtime`, keeps for its workers and its blocking pool.
const SERVING_STACK: usize = 2 << 20;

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
        ("SELECT number FROM blocks WHERE number=1", " OR number=0", "", ""),
        ("SELECT number FROM blocks ORDER BY number", "+number", "", " DESC"),
        (
            "SELECT number FROM blocks WHERE number IN \
             (SELECT number FROM blocks ORDER BY number",
            "+number",
            ")",
            "",
        ),
        ("SELECT key FROM storage_diff(1", "+0", ",2) d", ""),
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
        let name = std::thread::current().name().unwrap().to_owned();
        #[expect(
            clippy::disallowed_methods,
            reason = "the test serves on a thread with a serving thread's stack"
        )]
        std::thread::Builder::new()
            .name(name)
            .stack_size(SERVING_STACK)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .thread_stack_size(SERVING_STACK)
                    .build()
                    .unwrap()
                    .block_on(async {
                        let (_scratch, store) = crate::history::tests::genesis_store(4);
                        let head = Head::new(store)
                            .with_planning_worker(crate::session::tests::planning_worker());
                        let server = Server::new(Arc::new(head), 64 << 20, 1, None);
                        let connection = Arc::new(Connection::new(16 << 20));
                        let mut statements = deepest(MAX_STATEMENT_TOKENS);
                        let commented =
                            format!("{}\n-- {}", statements[0], "0+".repeat(MAX_STATEMENT_TOKENS));
                        statements.push(commented);
                        for sql in statements {
                            let info = server
                                .get_flight_info(describe(&connection, &sql))
                                .await
                                .unwrap()
                                .into_inner();
                            let messages = server
                                .do_get(clocked(
                                    info.endpoint[0].ticket.clone().unwrap(),
                                    &connection,
                                ))
                                .await
                                .unwrap()
                                .into_inner()
                                .try_collect::<Vec<_>>()
                                .await
                                .unwrap();
                            assert!(!messages.is_empty(), "{sql:.80}");
                        }
                    });
            })
            .unwrap()
            .join()
            .unwrap();
    });
}

#[tokio::test]
async fn flight_refuses_statements_past_the_token_bound_before_parsing() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let unparsable = server
        .get_schema(describe(&connection, &"FROM ".repeat(MAX_STATEMENT_TOKENS)))
        .await
        .unwrap_err();
    assert_eq!(unparsable.code(), tonic::Code::InvalidArgument);
    let addition = "0+".repeat(1_000) + "0";
    let predicate = "number=0 OR ".repeat(1_000) + "number=1";
    let past = deepest(MAX_STATEMENT_TOKENS)
        .into_iter()
        .map(|sql| (sql + " FROM", MAX_STATEMENT_TOKENS + 1))
        .chain([
            ("FROM ".repeat(MAX_STATEMENT_TOKENS + 1), MAX_STATEMENT_TOKENS + 1),
            (format!("SELECT * FROM storage_diff({addition},0)"), 2009),
            (format!("SELECT {addition} AS value"), 2004),
            (format!("SELECT number FROM blocks WHERE {predicate}"), 4008),
        ]);
    for (sql, tokens) in past {
        let refused = server.get_schema(describe(&connection, &sql)).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted, "{sql:.80}");
        assert_eq!(
            refused.message(),
            format!(
                "the statement has {tokens} tokens; a statement has at most {MAX_STATEMENT_TOKENS}."
            )
        );
    }
    let oversized =
        server.get_schema(describe(&connection, &"0+".repeat(2 << 20))).await.unwrap_err();
    assert_eq!(oversized.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        oversized.message(),
        format!(
            "the statement is {} bytes; a statement has at most {MAX_STATEMENT_BYTES}. Pass long values as parameters.",
            4 << 20
        )
    );
}

#[tokio::test]
async fn flight_ticket_expiry_is_classified_after_admission() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let serving = Arc::new(Semaphore::new(1));
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None).with_serving(
        Arc::clone(&serving),
        1,
        TARGET,
    );
    let connection = Arc::new(Connection::new(16 << 20));
    let info =
        server.get_flight_info(describe(&connection, "SELECT 1")).await.unwrap().into_inner();
    let expires: SystemTime = info.endpoint[0].expiration_time.unwrap().try_into().unwrap();
    let now = Arc::new(parking_lot::Mutex::new(expires - Duration::from_nanos(1)));
    let mut request = clocked(info.endpoint[0].ticket.clone().unwrap(), &connection);
    let reading = Arc::clone(&now);
    let _ = request.extensions_mut().insert(crate::flight::Clock::new(move || *reading.lock()));
    let held = serving.acquire().await.unwrap();
    let mut fetching = std::pin::pin!(server.do_get(request));
    assert!((&mut fetching).now_or_never().is_none());
    *now.lock() = expires;
    connection.expire(expires);
    drop(held);
    let refused = fetching.await.err().unwrap();
    assert_eq!(refused.code(), tonic::Code::NotFound);
    assert_eq!(refused.message(), "unused result ticket expired after 30 seconds");
}

#[tokio::test]
async fn temporal_prepared_ticket_survives_rebind_head_and_schema_requests() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
    );
    let state = BTreeMap::from([(Vec::from(CODE), code)]);
    let (_directory, store, headers, mut authority, _) =
        setup(&[state.clone(), state.clone()], serde_json::json!({}), serde_json::json!({}), 0);
    let server = Server::new(Arc::new(Head::new(Arc::clone(&store))), 64 << 20, 2, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = "SELECT max(number) AS head, $1 AS marker FROM blocks";
    let id = connection.prepare(&server.sequence, String::from(sql)).unwrap();
    let id_number = crate::flight::handle(&id).unwrap();
    let bind = |values: ArrayRef| {
        let batch = RecordBatch::try_from_iter([("marker", values)]).unwrap();
        connection.bind(id_number, &batch).unwrap();
    };
    let request = || {
        let command = CommandPreparedStatementQuery {
            prepared_statement_handle: prost::bytes::Bytes::from(id.clone()),
        };
        clocked(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()), &connection)
    };
    bind(Arc::new(StringArray::from(vec!["old"])));
    let old_schema =
        Schema::try_from(server.get_schema(request()).await.unwrap().into_inner()).unwrap();
    assert!(connection.handles.lock().queries.is_empty());
    let old = server.get_flight_info(request()).await.unwrap().into_inner();
    assert_eq!(old.clone().try_decode_schema().unwrap(), old_schema);
    append(&store, &mut authority, &headers[1], &state, &state);
    bind(Arc::new(UInt32Array::from(vec![33])));
    let new_schema =
        Schema::try_from(server.get_schema(request()).await.unwrap().into_inner()).unwrap();
    assert_eq!(new_schema.field(1).data_type(), &DataType::UInt32);
    assert_eq!(connection.handles.lock().queries.len(), 1);
    let new = server.get_flight_info(request()).await.unwrap().into_inner();
    assert_eq!(new.clone().try_decode_schema().unwrap(), new_schema);
    drop(connection.handles.lock().statements.remove(&id_number));
    for (info, expected) in [(old, 0), (new, 1)] {
        let status: serde_json::Value = serde_json::from_slice(&info.app_metadata).unwrap();
        assert_eq!(status["head"]["number"], expected);
        let schema = info.clone().try_decode_schema().unwrap();
        let mut batches = FlightRecordBatchStream::new_from_flight_data(
            server
                .do_get(clocked(info.endpoint[0].ticket.clone().unwrap(), &connection))
                .await
                .unwrap()
                .into_inner()
                .map_err(arrow_flight::error::FlightError::from),
        );
        let row = batches.try_next().await.unwrap().unwrap();
        assert_eq!(row.schema().fields(), schema.fields());
        assert_eq!(
            arrow::array::as_primitive_array::<UInt32Type>(row.column(0)).value(0),
            expected
        );
        assert!(batches.try_next().await.unwrap().is_none());
    }
}

#[test]
fn temporal_parameter_limit_counts_wire_and_decoded_bytes_together() {
    let limit = crate::flight::MAX_MESSAGE_BYTES;
    crate::flight::parameter_budget(limit / 2, limit / 2).unwrap();
    let error = crate::flight::parameter_budget(limit / 2, limit / 2 + 1).unwrap_err();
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
    use crate::history::tests;
    use parity_scale_codec::Encode;
    use shukuzo_store::pruning::Pruning;
    use sp_runtime::OpaqueExtrinsic;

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
        (Vec::from(CODE), shukuzo_test_support::runtime::metadata_code(1, 1, metadata)),
        (key, Encode::encode(&73_u64)),
    ]);
    let body = OpaqueExtrinsic::from_bytes(&Encode::encode(&vec![4_u8, 1, 2, 3])).unwrap();
    let states = vec![state; 4];
    let bodies = [Vec::new(), Vec::new(), vec![body.clone()], Vec::new()];
    let (source, sender, proven, document) = tests::closed(
        Vec::from(&states[1..]),
        [bodies[1].clone(), bodies[2].clone(), bodies[3].clone()],
        None,
        &[],
        &[],
    );
    let headers = proven.blocks().iter().map(|block| block.header().clone()).collect::<Vec<_>>();
    let (target, receiver) =
        tests::peer(&document, &headers, &states, &bodies, 2, |_| Pruning::default());
    BackfillFixture { source, target, sender, receiver, proven, body }
}

#[tokio::test]
async fn temporal_same_head_backfill_does_not_enter_the_current_statement() {
    use shukuzo_core::merkle::Entry;
    use shukuzo_store::file::{Kind, Storage};
    let BackfillFixture { source: _source, target: _target, sender, receiver, proven, body } =
        backfill_fixture();
    let at = sp_runtime::generic::BlockId::Number(4095);
    let mut head = Head::new(Arc::clone(&receiver));
    let sql = "SELECT b.number, b.body, p.value FROM blocks b CROSS JOIN Measure.Reading VERSION AS OF 4095 p WHERE b.number = 4094";
    let fixed = head.session(Some(&at), 64 << 20).await.unwrap().unwrap();
    let before = fixed.stream(sql, ParamValues::List(Vec::new())).await.err().unwrap();
    assert!(shukuzo_core::error::report(&before).contains("block 4094"), "{before}");
    let initial = receiver.head();
    let revision = receiver.revision();
    let target = Arc::clone(&receiver);
    let hook = Arc::new(crate::tables::tests::BeforeHistory(parking_lot::Mutex::new(Some(
        Box::new(move || {
            assert_eq!(target.revision(), revision);
            let _ = shukuzo_store::close::testing::copy_test(
                &sender,
                &target,
                &Kind::Storage(Storage::Changes(Entry::Extrinsics)),
                4093,
                proven.budget().unwrap(),
            )
            .unwrap();
            assert_eq!(target.head(), initial);
            assert!(target.revision() > revision);
        }),
    ))));
    let config = head.template_mut().config().take().unwrap();
    *head.template_mut().config() = Some(config.with_extension(Arc::clone(&hook)));
    let server = Server::new(Arc::new(head), 64 << 20, 2, None);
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
    assert!(hook.0.lock().is_some());
    assert!(connection.handles.lock().queries.is_empty());
    let during = server.get_flight_info(request()).await;
    assert!(hook.0.lock().is_none());
    let error = during.expect_err("the statement started before the body was held");
    assert!(error.message().contains("block 4094"), "{error}");
    assert!(connection.handles.lock().queries.is_empty());

    read_backfilled_ticket(&server, &connection, request(), &schema, &body).await;
}

async fn read_backfilled_ticket(
    server: &Server,
    connection: &Arc<Connection>,
    request: Request<FlightDescriptor>,
    schema: &Schema,
    body: &sp_runtime::OpaqueExtrinsic,
) {
    let after = server.get_flight_info(request).await.unwrap().into_inner();
    assert_eq!(&after.clone().try_decode_schema().unwrap(), schema);
    let status: serde_json::Value = serde_json::from_slice(&after.app_metadata).unwrap();
    assert_eq!(status["head"]["number"], 4095_u32);
    let mut batches = FlightRecordBatchStream::new_from_flight_data(
        server
            .do_get(clocked(after.endpoint[0].ticket.clone().unwrap(), connection))
            .await
            .unwrap()
            .into_inner()
            .map_err(arrow_flight::error::FlightError::from),
    );
    let row = batches.try_next().await.unwrap().unwrap();
    assert_eq!(row.schema().fields(), schema.fields());
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
    let returned_bodies = row.column(1).as_list::<i32>();
    assert_eq!(
        returned_bodies.value(0).as_binary::<i32>().value(0),
        parity_scale_codec::Encode::encode(body)
    );
    assert_eq!(row.column(2).as_primitive::<UInt64Type>().values(), &[73]);
    assert!(batches.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn temporal_flight_names_parser_recursion_limit() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let sql = format!("SELECT {}0{}", "(".repeat(64), ")".repeat(64));
    let refusal = server.get_schema(describe(&connection, &sql)).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::InvalidArgument);
    assert!(refusal.message().contains("SQL parser recursion depth limit 50"), "{refusal}");
}

#[tokio::test]
async fn temporal_flight_names_query_slot_limit() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let server = Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    let _held = server.pools.acquire().await.unwrap();
    let refusal = server.get_schema(describe(&connection, "SELECT 1")).await.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::ResourceExhausted);
    assert!(refusal.message().contains("Flight query slot limit 1"), "{refusal}");
}

#[tokio::test]
async fn discovery_filters_names_before_building_fields() {
    use scale_info::{TypeDef, TypeInfo, meta_type};
    use shukuzo_test_support::runtime::{metadata_code, pallets_metadata};

    #[derive(TypeInfo)]
    #[expect(dead_code, reason = "only this declared type is selected")]
    struct Invalid {
        first: u32,
        second: u32,
    }

    let mut document = pallets_metadata(vec![v14::PalletMetadata {
        name: "Pallet",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Pallet",
            entries: vec![
                v14::StorageEntryMetadata {
                    name: "Broken",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<Invalid>()),
                    default: Vec::new(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Good",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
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

    let state = BTreeMap::from([(Vec::from(CODE), metadata_code(1, 1, document))]);
    let states = [state.clone(), state];
    let (_scratch, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let head = Arc::new(Head::new(store));
    let session = head.session(None, 64 << 20).await.unwrap().unwrap();
    let mut columns = session.stream(
        "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'Pallet' AND (table_name LIKE 'G_od' OR table_name = 'Missing') ORDER BY ordinal_position",
        ParamValues::List(Vec::new()),
    ).await.unwrap();
    let result = columns.try_next().await.unwrap().unwrap();
    assert!(columns.try_next().await.unwrap().is_none());
    drop(columns);
    let columns = result;
    assert_eq!(
        columns.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Good"), Some("Good"), Some("Good")]
    );
    assert_eq!(
        columns.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("block"), Some("hashed"), Some("value")]
    );

    let server = Server::new(head, 64 << 20, 1, None);
    let connection = Arc::new(Connection::new(16 << 20));
    for (schema, table, names) in [
        ("Pallet", "G_od", vec![Some("Good")]),
        ("Pallet", "GOOD", Vec::new()),
        ("information_schema", "tables", vec![Some("tables")]),
    ] {
        let descriptor = FlightDescriptor::new_cmd(
            CommandGetTables {
                catalog: None,
                db_schema_filter_pattern: Some(String::from(schema)),
                table_name_filter_pattern: Some(String::from(table)),
                table_types: vec![String::from("VIEW")],
                include_schema: true,
            }
            .as_any()
            .encode_to_vec(),
        );
        let info =
            server.get_flight_info(clocked(descriptor, &connection)).await.unwrap().into_inner();
        let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
        let stream = server.do_get(clocked(ticket, &connection)).await.unwrap().into_inner();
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
    let refused = crate::flight::parameter_data(&data, &mut 0, &mut None).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    assert!(refused.message().starts_with(r#"parameter "x" has type "#), "{refused}");
    assert!(!refused.message().contains("Some("), "{refused}");
}
