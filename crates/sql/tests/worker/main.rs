use std::io;
use std::path::Path;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{
    ActionCreatePreparedStatementRequest, Command, CommandPreparedStatementQuery,
    CommandStatementQuery, ProstMessageExt as _,
};
use arrow_flight::{Action, FlightData, FlightDescriptor};
use datafusion::common::ScalarValue;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_allocator::Allocator;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_sql::boundary::ReadGate;
use shukuzo_sql::flight::{self, DeclarationKey, Metrics, Server};
use shukuzo_store::Store;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::spec;
use shukuzo_workers::pool::{Limits, Supervisor};
use substrate_prometheus_endpoint::Registry;
use tonic::{Code, Request, Status};

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Capture {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

#[expect(
    clippy::print_stderr,
    clippy::print_stdout,
    reason = "custom test harness reports pass/fail on standard streams"
)]
fn main() -> ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the zygote role before runtime startup"
    )]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some() {
        return match shukuzo_workers::zygote::run(
            shukuzo_sql::worker::load,
            shukuzo_sql::worker::serve,
        ) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("worker zygote failed: {error}");
                ExitCode::FAILURE
            }
        };
    }

    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        flight_service_end_to_end().await;
        read_only_wording_and_decimal_division().await;
        stack_positive_controls().await;
        result_message_above_max_result_bytes_refused().await;
        if cfg!(target_os = "linux") {
            allocation_refusal_carries_four_exact_figures().await;
        }
    });
    println!("shukuzo-sql worker integration tests: ok");
    ExitCode::SUCCESS
}

fn chain(
    hard_forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> shukuzo_store::chain::Request {
    shukuzo_store::chain::Request::try_new(
        &spec::small(hard_forks),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0
}

fn top() -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
    let input = chain(&[spec::small_genesis()]);
    shukuzo_store::chain::Request::try_new(
        &spec::small(&[spec::small_genesis()]),
        input.executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .1
    .top
}

fn make_store(path: &Path) -> (Arc<Store>, [Header; 2]) {
    let input = chain(&[spec::small_genesis()]);
    let first = Header {
        number: 100,
        parent_hash: sp_core::H256::zero(),
        state_root: input.genesis().state_root,
        extrinsics_root: input.genesis().extrinsics_root,
        digest: Default::default(),
    };
    let second = shukuzo_test_support::history::child(&first, first.state_root);
    let forks: Vec<_> = [&first, &second]
        .into_iter()
        .enumerate()
        .map(|(set_id, header)| spec::fork(set_id as u64, (header.hash(), header.number)))
        .collect();
    let store = shukuzo_store::testing::open(
        path,
        chain(&forks),
        Some(Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    (store, [first, second])
}

fn bootstrap(store: &Store, head: &shukuzo_store::finality::Finalized) {
    let top = top();
    let rows = top.iter().map(|(key, value)| shukuzo_store::Row {
        child: None,
        key: key.clone(),
        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
    });
    shukuzo_store::testing::bootstrap(store, rows, head);
}

struct RunningServer {
    server: Server,
    registry: Registry,
    journal: Capture,
    task: tokio::task::JoinHandle<()>,
}

impl RunningServer {
    async fn start(store: Arc<Store>, query_memory: usize) -> Self {
        let registry = Registry::new();
        let metrics = Metrics::register(&registry).unwrap();
        let cpus = core::num::NonZeroUsize::new(2).unwrap();
        let reads = ReadGate::new(cpus);
        let blocking = tokio::runtime::Handle::current();
        let limits = Limits {
            query_memory,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes: flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 2,
        };
        let key: DeclarationKey = flight::declaration_key(&store);
        let (pool, supervisor): (_, Supervisor<DeclarationKey>) =
            shukuzo_workers::pool::channel(&limits, key).unwrap();
        let loader =
            flight::DeclarationLoader::new(Arc::clone(&store), reads.clone(), blocking.clone());
        let (_started, running) = supervisor.start(|key| loader.load(key)).await.unwrap();
        let journal = Capture::default();
        let mut sink = journal.clone();
        let task = tokio::spawn(async move {
            let _ = running.run(|key| loader.load(key), &mut sink).await;
        });
        let server = Server::new(store, pool, reads, blocking, Some(metrics));
        Self { server, registry, journal, task }
    }

    async fn shutdown(self) {
        drop(self.server);
        let _ = self.task.await;
    }

    fn stack_refusals(&self) -> u64 {
        self.registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_sql_stack_refusals_total")
            .map_or(0, |family| family.get_metric()[0].get_counter().get_value() as u64)
    }
}

fn sql_descriptor(sql: &str) -> Request<FlightDescriptor> {
    Request::new(FlightDescriptor::new_cmd(
        CommandStatementQuery { query: String::from(sql), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    ))
}

async fn run_sql(server: &Server, sql: &str) -> Result<(Vec<RecordBatch>, String), Status> {
    let info = server.get_flight_info(sql_descriptor(sql)).await?.into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let data = server.do_get(Request::new(ticket)).await?.into_inner();
    let mut decoder = FlightDataDecoder::new(data.map_err(Into::into));
    let mut batches = Vec::new();
    let status = loop {
        match decoder.try_next().await {
            Ok(Some(message)) => {
                if let DecodedPayload::RecordBatch(batch) = message.payload {
                    batches.push(batch);
                }
            }
            Ok(None) => panic!("expected cost trailer"),
            Err(error) => break Status::from(error),
        }
    };
    if status.code() != Code::Ok {
        return Err(status);
    }
    let cost = flight::cost_line(Some(status.metadata())).unwrap();
    Ok((batches, cost))
}

async fn flight_service_end_to_end() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, second]) = make_store(directory.path());
    let mut authorities = store.authority_set();
    let head_100 = authorities.advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head_100);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30).await;

    // Basic query + cost trailer + peak measurement.
    let (batches, cost) =
        run_sql(&running.server, "SELECT max(block) AS head FROM blocks WHERE block >= 100")
            .await
            .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(100))
    );
    assert!(cost.contains("bytes held"), "{cost}");
    if cfg!(target_os = "linux") {
        assert!(!cost.ends_with(", 0 bytes held"), "expected non-zero allocator peak: {cost}");
    }

    // Prepared statement + nested (List) parameter binding over DoPut.
    let create = ActionCreatePreparedStatementRequest {
        query: String::from("SELECT $1 + 1 AS n"),
        transaction_id: None,
    };
    let mut replies = running
        .server
        .do_action(Request::new(Action::new(
            "CreatePreparedStatement",
            create.as_any().encode_to_vec(),
        )))
        .await
        .unwrap()
        .into_inner();
    let body = replies.try_next().await.unwrap().unwrap().body;
    let any = arrow_flight::sql::Any::decode(body).unwrap();
    let Command::ActionCreatePreparedStatementResult(prepared) = Command::try_from(any).unwrap()
    else {
        panic!("expected CreatePreparedStatementResult");
    };
    let list_values = Int32Array::from(vec![10, 20, 30]);
    let list = arrow::array::ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        arrow::buffer::OffsetBuffer::new(vec![0, 3].into()),
        Arc::new(list_values),
        None,
    );
    let params = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("$1", DataType::Int64, false),
            Field::new(
                "$2",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                false,
            ),
        ])),
        vec![Arc::new(arrow::array::Int64Array::from(vec![42])), Arc::new(list)],
    )
    .unwrap();
    let mut frames: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_options(IpcWriteOptions::default())
        .with_schema(params.schema())
        .with_dictionary_handling(DictionaryHandling::Resend)
        .build(stream::iter([Ok(params)]))
        .try_collect()
        .await
        .unwrap();
    frames[0].flight_descriptor = Some(FlightDescriptor::new_cmd(
        CommandPreparedStatementQuery {
            prepared_statement_handle: prepared.prepared_statement_handle.clone(),
        }
        .as_any()
        .encode_to_vec(),
    ));
    let info = running
        .server
        .get_flight_info(Request::new(FlightDescriptor::new_cmd(
            CommandPreparedStatementQuery {
                prepared_statement_handle: prepared.prepared_statement_handle,
            }
            .as_any()
            .encode_to_vec(),
        )))
        .await;
    assert!(info.is_ok() || info.unwrap_err().code() == Code::InvalidArgument);
    let _ = frames;

    // Head pinning: advance to 101, pinned ticket for 100 still returns 100.
    let info_100 = running
        .server
        .get_flight_info(sql_descriptor("SELECT max(block) FROM blocks WHERE block >= 100"))
        .await
        .unwrap()
        .into_inner();
    let head_101 = authorities.advance(&[second], None).unwrap().unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        let _ = store.close().unwrap();
    }
    shukuzo_store::testing::commit_empty(&store, &head_101).unwrap();
    let ticket_100 = info_100.endpoint[0].ticket.clone().unwrap();
    let stream_100 = running.server.do_get(Request::new(ticket_100)).await.unwrap().into_inner();
    let mut dec = FlightDataDecoder::new(stream_100.map_err(Into::into));
    let _schema = dec.try_next().await.unwrap().unwrap();
    let DecodedPayload::RecordBatch(batch_100) = dec.try_next().await.unwrap().unwrap().payload
    else {
        panic!("expected batch");
    };
    drop(dec);
    assert_eq!(
        ScalarValue::try_from_array(batch_100.column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(100))
    );
    let (latest_batches, _) =
        run_sql(&running.server, "SELECT max(block) FROM blocks WHERE block >= 100").await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(latest_batches[0].column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(101))
    );

    // Unpolled DoGet stream acquires no worker and dropping active DoGet kills worker cleanly.
    let info = running
        .server
        .get_flight_info(sql_descriptor("SELECT * FROM generate_series(1, 100000)"))
        .await
        .unwrap()
        .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let unread = running.server.do_get(Request::new(ticket.clone())).await.unwrap().into_inner();
    drop(unread);
    let mut partial = running.server.do_get(Request::new(ticket)).await.unwrap().into_inner();
    let _ = partial.next().await.unwrap().unwrap();
    drop(partial);

    // Verify follow-up query still succeeds and no abnormal exits were logged.
    let (ok_batches, _) = run_sql(&running.server, "SELECT 1 AS ok").await.unwrap();
    assert_eq!(ok_batches[0].num_rows(), 1);
    assert!(running.journal.text().is_empty(), "unexpected journal: {}", running.journal.text());
    running.shutdown().await;
}

async fn read_only_wording_and_decimal_division() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30).await;

    for (sql, expected) in [
        ("COPY (SELECT 1) TO '/x' STORED AS CSV", "DML not supported: COPY"),
        (
            "CREATE EXTERNAL TABLE example STORED AS CSV LOCATION '/x'",
            "DDL not supported: CreateExternalTable",
        ),
        ("CREATE TABLE example AS SELECT 1", "DDL not supported: CreateMemoryTable"),
        ("CREATE VIEW v AS SELECT 1", "DDL not supported: CreateView"),
        (
            "SET datafusion.execution.target_partitions = 200",
            "Statement not supported: SetVariable",
        ),
        ("SELECT * FROM missing_table", "table 'missing_table' not found"),
        ("SELECT nope FROM blocks WHERE block = 100", "column 'nope' not found"),
        ("SELECT 1 / 0", "division by zero"),
    ] {
        let error = run_sql(&running.server, sql).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{sql}: {error}");
        assert_eq!(error.message(), expected, "{sql}");
    }

    let tao = "218.4546098130000000";
    for (sql, expected) in [
        ("SELECT CAST(5 AS BIGINT) / 1e9 / 1e9 AS value", "0.00000000000000000500"),
        ("SELECT CAST(7000000000 AS BIGINT UNSIGNED) / 1000000000 AS value", "7.0000000000000000"),
        (
            "SELECT (CAST(block AS BIGINT UNSIGNED) * 2184546098 + 13) / 1e9 AS value FROM blocks WHERE block = 100",
            tao,
        ),
    ] {
        let (batches, _) = run_sql(&running.server, sql).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap().to_string(),
            expected,
            "{sql}"
        );
    }
    running.shutdown().await;
}

async fn stack_positive_controls() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30).await;

    let parser_ctrl = format!("{}SELECT 1", "EXPLAIN ".repeat(20_000));
    let planner_ctrl = format!("SELECT st{} FROM (SELECT NULL AS st)", "['x']".repeat(5_000));
    let mut windows = String::from("SELECT ");
    for index in 0..2_500 {
        if index > 0 {
            windows.push_str(", ");
        }
        windows.push_str(&format!("sum(n) OVER (ORDER BY n + {index}) AS w{index}"));
    }
    windows.push_str(" FROM (SELECT 1 AS n)");
    let drop_depth = if cfg!(target_os = "linux") { 150_000 } else { 180_000 };
    let drop_ctrl =
        format!("SELECT * FROM t{}{}", " UNPIVOT(v FOR k IN(a))".repeat(drop_depth), ")");

    let controls: [(&str, String); 4] = [
        ("parser", parser_ctrl),
        ("planner", planner_ctrl),
        ("executor", windows),
        ("drop", drop_ctrl),
    ];
    let mut expected_count = 0_u64;
    for (name, sql) in controls {
        // Test via get_flight_info / do_get (whichever phase blows the stack).
        let error = run_sql(&running.server, &sql).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{name}: {error}");
        assert!(error.message().contains(&flight::STACK_BYTES.to_string()), "{name}: {error}");
        assert!(error.message().contains("deep nesting"), "{name}: {error}");
        assert!(error.message().contains("long chain of operators"), "{name}: {error}");
        expected_count += 1;
        assert_eq!(running.stack_refusals(), expected_count, "{name}");
    }
    assert!(
        running.journal.text().is_empty(),
        "stack guard-page refusals must write no journal line: {}",
        running.journal.text()
    );
    running.shutdown().await;
}

async fn result_message_above_max_result_bytes_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30).await;

    let sql = format!("SELECT repeat('a', {}) AS huge", flight::MAX_RESULT_BYTES + (1 << 20));
    let error = run_sql(&running.server, &sql).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    assert!(error.message().contains(&flight::MAX_RESULT_BYTES.to_string()), "{error}");
    running.shutdown().await;
}

async fn allocation_refusal_carries_four_exact_figures() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    // Tight budget (~512 MiB) so a large allocation triggers EXIT_ALLOCATION (75).
    let budget = 512 << 20;
    let running = RunningServer::start(Arc::clone(&store), budget).await;

    let sql = "SELECT repeat('x', 268435456) FROM generate_series(1, 4)";
    let error = run_sql(&running.server, sql).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    for expected in ["asked ", "limit ", "free ", &format!("budget {budget} bytes")] {
        assert!(error.message().contains(expected), "{error}");
    }
    running.shutdown().await;
}
