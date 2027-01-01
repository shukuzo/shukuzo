use std::io::Write as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::FlightData;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::sql::{
    CommandPreparedStatementQuery, CommandStatementQuery, ProstMessageExt as _,
};
use bytes::Bytes;
use futures::{TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use shukuzo_workers::pool;
use shukuzo_workers::socket::DontWaitSocket;
use sp_runtime::generic::BlockId;
use substrate_prometheus_endpoint::Registry;
use tonic::{Code, Request, Status};

use crate::boundary::{
    self, AnswerFrame, Failure, Publication, QueryPayload, ReadGate, Task, Terminal,
};
use crate::flight::{self, Answers, Metrics};
use crate::worker::{self, Loaded};

mod answers;

#[global_allocator]
static ALLOCATOR: shukuzo_test_utils::allocations::Counting<std::alloc::System> =
    shukuzo_test_utils::allocations::Counting(std::alloc::System);

pub(crate) fn status(schema: &Schema) -> serde_json::Value {
    serde_json::from_str(&schema.metadata()[crate::status::STATUS]).unwrap()
}

/// What a zygote loads from `store` before its workers fork.
pub(crate) fn load(store: &Arc<Store>, reads: ReadGate) -> Loaded {
    let (decl_node, decl_worker) = UnixStream::pair().unwrap();
    let store_decl = Arc::clone(store);
    let decl_handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
        rt.block_on(boundary::serve_declaration(
            decl_node,
            &store_decl,
            Some(reads),
            rt.handle().clone(),
        ))
        .unwrap();
    });
    let loaded = worker::tests::load_in_process(decl_worker).unwrap();
    decl_handle.join().unwrap();
    loaded
}

/// Runs one worker task against `store` over a local socket pair through the real worker protocol.
pub(crate) async fn run_task(
    store: &Arc<Store>,
    at: Option<BlockId<Block>>,
    task: Task,
) -> (Vec<FlightData>, Option<Terminal>) {
    let reads = ReadGate::new(core::num::NonZeroUsize::MIN);
    let loaded = load(store, reads.clone());
    let (call_node, call_worker) = UnixStream::pair().unwrap();
    let publication = Publication::capture(store.read_view(), at.as_ref(), reads)
        .unwrap()
        .expect("test store has a finalized head");
    let (client_end, server_end) = UnixStream::pair().unwrap();
    let worker_handle = std::thread::spawn(move || {
        worker::serve(&loaded, call_worker).unwrap();
    });
    let node_handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
        let _entered = rt.enter();
        let call_node = Arc::new(DontWaitSocket::try_new(call_node).unwrap());
        let (Ok(()) | Err(_)) = rt.block_on(boundary::serve_flight_call(
            call_node,
            server_end,
            publication,
            rt.handle().clone(),
        ));
    });
    client_end.set_nonblocking(true).unwrap();
    let mut answers =
        Answers::new(tokio::net::UnixStream::from_std(client_end).unwrap(), Arc::default());
    answers.send(&task).await.unwrap();
    let mut frames = Vec::new();
    let mut terminal = None;
    loop {
        match answers.read().await {
            Ok(AnswerFrame::FlightData(frame)) => {
                frames.push(*frame.into_flight_data().unwrap());
            }
            Ok(AnswerFrame::End(end)) => {
                terminal = Some(end);
                break;
            }
            Err(Failure::Closed) => break,
            Err(error) => {
                let status = flight::failure_status(error);
                terminal = Some(Terminal::Refusal {
                    code: i32::from(status.code()),
                    message: String::from(status.message()),
                });
                break;
            }
        }
    }
    drop(answers);
    node_handle.join().unwrap();
    worker_handle.join().unwrap();
    (frames, terminal)
}

pub(crate) async fn describe_schema(
    store: &Arc<Store>,
    at: Option<BlockId<Block>>,
    query: QueryPayload,
) -> Result<Schema, Status> {
    let (_, terminal) = run_task(store, at, Task::Describe { query }).await;
    match terminal {
        Some(Terminal::Schema(bytes)) => {
            Ok(Schema::try_from(arrow_flight::SchemaResult { schema: Bytes::from(bytes) }).unwrap())
        }
        Some(Terminal::Refusal { code, message }) => {
            Err(Status::new(Code::from_i32(code), message))
        }
        other => panic!("unexpected Describe terminal: {other:?}"),
    }
}

pub(crate) async fn execute_frames(
    store: &Arc<Store>,
    at: Option<BlockId<Block>>,
    query: QueryPayload,
) -> (Vec<FlightData>, Terminal) {
    let (frames, terminal) = run_task(store, at, Task::Execute { query }).await;
    (frames, terminal.expect("worker returned a terminal frame"))
}

pub(crate) async fn prepare_statement(
    store: &Arc<Store>,
    at: Option<BlockId<Block>>,
    sql: &str,
) -> Result<(Schema, Schema), Status> {
    let (_, terminal) = run_task(store, at, Task::Prepare { sql: String::from(sql) }).await;
    match terminal {
        Some(Terminal::Prepared { dataset, parameters }) => {
            let dataset =
                Schema::try_from(arrow_flight::SchemaResult { schema: Bytes::from(dataset) })
                    .unwrap();
            let parameters =
                Schema::try_from(arrow_flight::SchemaResult { schema: Bytes::from(parameters) })
                    .unwrap();
            Ok((dataset, parameters))
        }
        Some(Terminal::Refusal { code, message }) => {
            Err(Status::new(Code::from_i32(code), message))
        }
        other => panic!("unexpected Prepare terminal: {other:?}"),
    }
}

pub(crate) fn encode_binding(batch: &RecordBatch) -> Vec<u8> {
    let mut frames: Vec<FlightData> = futures::executor::block_on(
        FlightDataEncoderBuilder::new()
            .with_options(IpcWriteOptions::default())
            .with_schema(batch.schema())
            .with_dictionary_handling(DictionaryHandling::Resend)
            .build(stream::iter([Ok(batch.clone())]))
            .try_collect(),
    )
    .unwrap();
    assert_eq!(frames.len(), 2);
    let row = frames.pop().unwrap();
    let schema = frames.pop().unwrap();
    flight::binding(schema, row).to_vec()
}

#[test]
fn flight_names_the_first_unsupported_header_in_name_order() {
    let mut request = Request::new(());
    let _ = request.metadata_mut().insert("shukuzo-z", "1".parse().unwrap());
    let _ = request.metadata_mut().insert("shukuzo-a", "2".parse().unwrap());
    let _ = request.metadata_mut().insert("shukuzo-at", "0".parse().unwrap());
    let refused = flight::at(request.metadata()).unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused.message(),
        "header shukuzo-a: the node reads one header, shukuzo-at (a block number or hash)."
    );
}

#[test]
fn flight_rejects_malformed_tickets() {
    let empty = tonic::metadata::MetadataMap::new();
    for bytes in [Vec::new(), vec![0], vec![1, 2, 3]] {
        let ticket = arrow_flight::Ticket::new(bytes);
        let refused = flight::fetch(&empty, &ticket).unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
    }
    let hash = sp_core::H256::repeat_byte(0xAB);
    let statement = CommandStatementQuery { query: String::from("SELECT 1"), transaction_id: None }
        .as_any()
        .encode_to_vec();
    let prepared = CommandPreparedStatementQuery {
        prepared_statement_handle: flight::statement_handle(String::from("SELECT 1"), b"row"),
    }
    .as_any()
    .encode_to_vec();
    for (command, row) in [(statement, &b""[..]), (prepared, b"row")] {
        let ticket = flight::ticket(&hash, &Bytes::from(command)).unwrap();
        let (at, decoded) = flight::fetch(&empty, &ticket).unwrap();
        assert_eq!(at, Some(BlockId::Hash(hash)));
        assert!(
            matches!(decoded, QueryPayload::Sql { sql, parameters } if sql == "SELECT 1" && parameters == row)
        );
    }
}

#[test]
fn flight_fetch_accepts_direct_commands_and_honors_at_precedence() {
    let empty = tonic::metadata::MetadataMap::new();
    let mut at_num = tonic::metadata::MetadataMap::new();
    let _ = at_num.insert("shukuzo-at", "42".parse().unwrap());
    let header_hash = sp_core::H256::repeat_byte(0x11);
    let mut at_hash = tonic::metadata::MetadataMap::new();
    let _ = at_hash.insert("shukuzo-at", format!("{header_hash:#x}").parse().unwrap());

    let direct_stmt = arrow_flight::Ticket::new(
        CommandStatementQuery { query: String::from("SELECT 1"), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    );
    let (at, decoded) = flight::fetch(&empty, &direct_stmt).unwrap();
    assert_eq!(at, None);
    assert!(
        matches!(decoded, QueryPayload::Sql { sql, parameters } if sql == "SELECT 1" && parameters.is_empty())
    );
    let (at, _) = flight::fetch(&at_num, &direct_stmt).unwrap();
    assert_eq!(at, Some(BlockId::Number(42)));
    let (at, _) = flight::fetch(&at_hash, &direct_stmt).unwrap();
    assert_eq!(at, Some(BlockId::Hash(header_hash)));

    let transactional = arrow_flight::Ticket::new(
        CommandStatementQuery {
            query: String::from("SELECT 1"),
            transaction_id: Some(Bytes::from_static(b"tx")),
        }
        .as_any()
        .encode_to_vec(),
    );
    assert_eq!(flight::fetch(&empty, &transactional).unwrap_err().code(), Code::Unimplemented);

    for row in [&b""[..], b"bound"] {
        let direct_prepared = arrow_flight::Ticket::new(
            CommandPreparedStatementQuery {
                prepared_statement_handle: flight::statement_handle(String::from("SELECT $1"), row),
            }
            .as_any()
            .encode_to_vec(),
        );
        let (at, decoded) = flight::fetch(&at_num, &direct_prepared).unwrap();
        assert_eq!(at, Some(BlockId::Number(42)));
        assert!(
            matches!(decoded, QueryPayload::Sql { sql, parameters } if sql == "SELECT $1" && parameters == row)
        );
    }

    // Pinned hash in a result ticket wins over a differing shukuzo-at header.
    let pinned_hash = sp_core::H256::repeat_byte(0xAB);
    let pinned = flight::ticket(&pinned_hash, &direct_stmt.ticket).unwrap();
    let (at, _) = flight::fetch(&at_num, &pinned).unwrap();
    assert_eq!(at, Some(BlockId::Hash(pinned_hash)));

    let mut unsupported = at_num;
    let _ = unsupported.insert("shukuzo-extra", "1".parse().unwrap());
    let refused = flight::fetch(&unsupported, &direct_stmt).unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);

    // Non-query commands are refused as invalid tickets.
    for cmd in [
        arrow_flight::sql::CommandGetTables::default().as_any().encode_to_vec(),
        arrow_flight::sql::ActionClosePreparedStatementRequest {
            prepared_statement_handle: Bytes::new(),
        }
        .as_any()
        .encode_to_vec(),
    ] {
        let refused = flight::fetch(&empty, &arrow_flight::Ticket::new(cmd)).unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert_eq!(refused.message(), "expected a result ticket");
    }
}

#[test]
fn ending_status_maps_allocation_stack_and_abnormal_exits() {
    let registry = Registry::new();
    let metrics = Metrics::register(&registry).unwrap();

    let allocation = flight::exited_status(
        shukuzo_allocator::EXIT_ALLOCATION,
        Some(&pool::Refusal { held: 200, needed: 100, free: 50, budget: 1000 }),
        flight::STACK_BYTES,
        Some(&metrics),
    );
    assert_eq!(allocation.code(), Code::ResourceExhausted);
    assert_eq!(
        allocation.message(),
        "query memory exhausted: the statement holds 200 bytes and needs 100 more; \
         50 of the 1000-byte budget are free"
    );
    let preempted = flight::preempted_status(Some(&pool::Refusal {
        held: 200,
        needed: 100,
        free: 50,
        budget: 1000,
    }));
    assert_eq!(preempted.code(), Code::Unavailable);
    assert_eq!(
        preempted.message(),
        "query preempted for serving memory: the statement holds 200 bytes and serving needs \
         100 more; 50 of the 1000-byte budget are free"
    );
    metrics.record_preemption();
    assert_eq!(metrics.preemptions.get(), 1);

    let custom_stack = 2 << 20;
    let stack = flight::exited_status(
        shukuzo_workers::zygote::EXIT_STACK,
        None,
        custom_stack,
        Some(&metrics),
    );
    assert_eq!(stack.code(), Code::InvalidArgument);
    assert!(stack.message().contains(&custom_stack.to_string()), "{stack}");
    assert!(stack.message().contains("deep nesting"), "{stack}");
    assert!(stack.message().contains("long chain of operators"), "{stack}");
    assert_eq!(metrics.stack_refusals.get(), 1);

    let segv = flight::signaled_status(11);
    assert_eq!(segv.code(), Code::Internal);
    assert!(segv.message().contains("signal"), "{segv}");
    assert_eq!(metrics.stack_refusals.get(), 1);
}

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
    let schema_msg =
        FlightData { data_header: builder.finished_data().to_vec().into(), ..Default::default() };
    let raw = flight::binding(schema_msg, int32_parameter_batch(1, 0));
    let refused = worker::decode_parameters(raw).unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused.message().contains(&format!("parameters are in {other:?} endian byte order")),
        "{refused}"
    );
}

fn int32_parameter_batch(length: i64, null_count: i64) -> FlightData {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let nodes = builder.create_vector(&[arrow::ipc::FieldNode::new(length, null_count)]);
    let buffers =
        builder.create_vector(&[arrow::ipc::Buffer::new(0, 0), arrow::ipc::Buffer::new(0, 4)]);
    let batch = {
        let mut batch = arrow::ipc::RecordBatchBuilder::new(&mut builder);
        batch.add_length(length);
        batch.add_nodes(nodes);
        batch.add_buffers(buffers);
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
fn flight_parameters_refuse_wrong_row_counts_without_decoding() {
    let schema = Schema::new(vec![Field::new("value", DataType::Int32, true)]);
    let schema_msg =
        FlightData::from(arrow_flight::SchemaAsIpc::new(&schema, &IpcWriteOptions::default()));
    for length in [0, 2, i64::MAX] {
        let raw = flight::binding(schema_msg.clone(), int32_parameter_batch(length, 0));
        let refused = worker::decode_parameters(raw).unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert_eq!(refused.message(), "parameters require one Arrow row");
    }
}

#[test]
fn flight_parameters_refuse_malformed_schemas_and_frames() {
    let schema = |kind| {
        let schema = Schema::new(vec![Field::new("value", kind, true)]);
        FlightData::from(arrow_flight::SchemaAsIpc::new(&schema, &IpcWriteOptions::default()))
    };
    let row = || int32_parameter_batch(1, 0);
    let width = DataType::FixedSizeBinary(-1);
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let nested = DataType::Struct(vec![Field::new("member", width.clone(), true)].into());
    let trailing = [&flight::binding(schema(DataType::Int32), row())[..], &[0]].concat();
    for (encoded, reason) in [
        (flight::binding(schema(width), row()), "fixed-size binary width must be nonnegative"),
        (flight::binding(schema(nested), row()), "fixed-size binary width must be nonnegative"),
        (
            flight::binding(schema(DataType::FixedSizeList(item, -1)), row()),
            "fixed-size list length must be nonnegative",
        ),
        (Bytes::from(trailing), "parameters require exactly one Arrow row in one batch"),
        (flight::binding(row(), row()), "parameters require a schema before their row"),
        (
            flight::binding(schema(DataType::Int32), schema(DataType::Int32)),
            "parameters carry one schema and record batches",
        ),
    ] {
        let refused = worker::decode_parameters(encoded).unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument, "{reason}");
        assert_eq!(refused.message(), reason);
    }
}

#[test]
fn flight_parameters_preserve_flat_and_nested_values() {
    let null: ArrayRef = Arc::new(arrow::array::NullArray::new(1));
    let list_values = arrow::array::Int32Array::from(vec![10, 20]);
    let list = arrow::array::ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        arrow::buffer::OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(list_values),
        None,
    );
    let batch = RecordBatch::try_from_iter([
        ("null", null),
        ("number", Arc::new(arrow::array::Int32Array::from(vec![7]))),
        ("missing", Arc::new(arrow::array::Int32Array::from(vec![None]))),
        ("boolean", Arc::new(arrow::array::BooleanArray::from(vec![true]))),
        ("text", Arc::new(StringArray::from(vec!["value"]))),
        ("binary", Arc::new(BinaryArray::from(vec![b"value".as_slice()]))),
        ("large_text", Arc::new(arrow::array::LargeStringArray::from(vec!["value"]))),
        ("list", Arc::new(list)),
    ])
    .unwrap();
    let encoded = encode_binding(&batch);
    let decoded = worker::decode_parameters(Bytes::from(encoded)).unwrap();
    let decoded: Vec<_> = decoded.into_iter().map(|parameter| parameter.value).collect();
    let expected: Vec<_> = batch
        .columns()
        .iter()
        .map(|column| datafusion::common::ScalarValue::try_from_array(column, 0).unwrap())
        .collect();
    assert_eq!(decoded, expected);
}

/// The serving process holds nothing of an answer that is too long.
#[tokio::test]
async fn a_worker_answer_is_refused_by_its_length() {
    let (client, mut worker) = UnixStream::pair().unwrap();
    client.set_nonblocking(true).unwrap();
    let client = tokio::net::UnixStream::from_std(client).unwrap();
    let length = u32::try_from(boundary::MAX_ANSWER_FRAME_BYTES).unwrap();
    worker.write_all(&length.to_le_bytes()).unwrap();
    let answer = Answers::new(client, Arc::default()).read().await;
    assert!(matches!(answer, Err(Failure::Oversized)), "{answer:?}");
}
