use std::path::Path;
use std::sync::Arc;

use arrow::array::RecordBatchReader as _;
use arrow::error::ArrowError;
use datafusion::common::metadata::{FieldMetadata, ScalarAndMetadata};
use datafusion::common::{DataFusionError, ScalarValue};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::Store;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::spec;

use crate::support;

/// The generated chain's genesis storage, which also serves as the bootstrap's parent post-state.
fn top() -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
    let input = support::chain(&[spec::small_genesis()]);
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

fn store(path: &Path) -> (Arc<Store>, [Header; 2]) {
    let input = support::chain(&[spec::small_genesis()]);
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
        support::chain(&forks),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_pins_one_head() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, second]) = store(directory.path());
    let mut authorities = store.authority_set();
    let first = authorities.advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &first);
    let session = Session::try_new(&Head::new(Arc::clone(&store)), first, 64 << 20).unwrap();
    let second = authorities.advance(&[second], None).unwrap().unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(100..=100)))
    }
    .unwrap();
    shukuzo_store::testing::commit_empty(&store, &second).unwrap();
    assert_eq!(store.head(), Some((101, second.header().hash())));
    let reader = session
        .execute("SELECT max(block) FROM blocks WHERE block>=100", Vec::new())
        .await
        .unwrap();
    let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(100))
    );
}

#[tokio::test]
async fn session_planning_is_read_only() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = store(directory.path());
    let finalized = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &finalized);
    let session = async || {
        Session::try_new(&Head::new(Arc::clone(&store)), finalized.clone(), 64 << 20).unwrap()
    };
    let copy = "DML not supported: COPY";
    let external = "DDL not supported: CreateExternalTable";
    let column = "column 'nope' not found";
    for (sql, message) in [
        ("COPY (SELECT 1) TO '/x' STORED AS CSV", copy),
        ("COPY (SELECT 1) TO '/x.parquet'", "There is no registered file format with ext parquet"),
        (
            "COPY (SELECT 1) TO '/x' STORED AS NOSUCHFORMAT",
            "Format not explicitly set and unable to get file extension! Use STORED AS to define file format.",
        ),
        ("COPY (SELECT nope) TO '/x' STORED AS CSV", column),
        (
            "COPY (SELECT * FROM missing_table) TO '/x' STORED AS CSV",
            "table 'missing_table' not found",
        ),
        (
            "COPY (SELECT * FROM missing_function(1)) TO '/x' STORED AS CSV",
            "table function 'missing_function' not found",
        ),
        (
            "COPY missing_table TO '/x' STORED AS CSV",
            "table 'chain.public.missing_table' not found",
        ),
        ("COPY blocks TO '/x' STORED AS CSV", copy),
        ("EXPLAIN COPY (SELECT 1) TO '/x' STORED AS CSV", copy),
        ("EXPLAIN COPY (SELECT nope) TO '/x' STORED AS CSV", column),
        ("CREATE EXTERNAL TABLE example STORED AS CSV LOCATION '/x'", external),
        ("CREATE EXTERNAL TABLE example STORED AS PARQUET LOCATION '/x.parquet'", external),
        ("CREATE EXTERNAL TABLE example STORED AS NOSUCHFORMAT LOCATION '/x'", external),
        ("CREATE EXTERNAL TABLE example (a INT) STORED AS CSV LOCATION '/x'", external),
        ("EXPLAIN CREATE EXTERNAL TABLE example STORED AS CSV LOCATION '/x'", external),
        ("SELECT * FROM '/x.parquet'", "table '/x.parquet' not found"),
        ("SELECT * FROM 'file:///x.csv'", "table 'file:///x.csv' not found"),
        ("SELECT * FROM read_csv('/x')", "table function 'read_csv' not found"),
        ("SELECT * FROM read_parquet('/x')", "table function 'read_parquet' not found"),
        ("CREATE TABLE example AS SELECT 1", "DDL not supported: CreateMemoryTable"),
        (
            "INSERT INTO blocks VALUES (1)",
            "Inconsistent data length across values list: got 1 values in row 0 but expected 7",
        ),
        ("CREATE VIEW v AS SELECT 1", "DDL not supported: CreateView"),
        (
            "SET datafusion.execution.target_partitions = 200",
            "Statement not supported: SetVariable",
        ),
    ] {
        let error =
            session().await.execute(sql, Vec::new()).await.err().expect("statement is refused");
        let status = tonic::Status::from(shukuzo_sql::wording(&error));
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{sql}");
        assert_eq!(status.message(), message, "{sql}");
    }
    let reset =
        session().await.execute("RESET datafusion.execution.target_partitions", Vec::new()).await;
    assert!(matches!(reset, Err(DataFusionError::Plan(_))));
    assert!(session().await.execute("SELECT FROM", Vec::new()).await.is_err());
    let _ = session().await.execute("SELECT 1 AS value", Vec::new()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_reads_in_the_words_of_its_statement() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = store(directory.path());
    let finalized = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &finalized);
    let head = Head::new(store);
    let (statements, expected): (Vec<_>, Vec<_>) = [
        ("SELECT * FROM missing_table", "table 'missing_table' not found"),
        ("SELECT nope FROM blocks WHERE block = 100", "column 'nope' not found"),
        (
            "SELECT block, count(*) AS block FROM blocks WHERE block = 100 GROUP BY block",
            "the output has the column blocks.block and another column named block; give one \
             of them another name with AS",
        ),
        ("SELECT 1 +", "Expected: an expression, found: EOF"),
        ("SELECT 1 / 0", "division by zero"),
        (
            "SELECT count(*) FROM blocks WHERE block >= 100 \
             AND CAST(block AS BIGINT UNSIGNED) / 1000000000. > 0.0000000999",
            "1",
        ),
    ]
    .into_iter()
    .unzip();
    let mut answers = Vec::new();
    for sql in statements {
        let session = Session::try_new(&head, finalized.clone(), 64 << 20).unwrap();
        let read = match session.execute(sql, Vec::new()).await {
            Ok(reader) => {
                tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
                    .await
                    .unwrap()
                    .map_err(|error| {
                        let ArrowError::ExternalError(worded) = error else {
                            panic!("a reader's failure carries its wording: {error}")
                        };
                        format!("{worded}")
                    })
            }
            Err(error) => Err(shukuzo_sql::wording(&error).to_string()),
        };
        answers.push(match read {
            Ok(batches) => {
                ScalarValue::try_from_array(batches[0].column(0), 0).unwrap().to_string()
            }
            Err(worded) => worded,
        });
    }
    assert_eq!(answers, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_returns_status_with_native_fields() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let hash = format!("{:x}", head.header().hash());
    let session = Session::try_new(&Head::new(store), head, 64 << 20).unwrap();
    let reader = {
        let sql = String::from("SELECT $1 AS amount");
        let parameter = ScalarAndMetadata::new(
            ScalarValue::UInt64(Some(7)),
            Some(FieldMetadata::from(std::collections::BTreeMap::from([(
                "scale_type".into(),
                "u64".into(),
            )]))),
        );
        session.execute(&sql, vec![parameter]).await.unwrap()
    };
    let schema = reader.schema();
    assert_eq!(schema.field(0).metadata().get("scale_type").unwrap(), "u64");
    let status: serde_json::Value =
        serde_json::from_str(schema.metadata().get("shukuzo.status").unwrap()).unwrap();
    assert_eq!(status["head"]["hash"], hash);
    assert_eq!(status["inputs"], serde_json::json!([]));
    let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].schema(), schema);
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::UInt64(Some(7))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn decimal_division_streams() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    // A quotient keeps max(16, s1 + 4, s2) fraction digits, as Postgres's numeric division does
    // for a quotient of weight zero, so a balance in rao divided by 1e9 keeps all nine decimals.
    let tao = "218.4546098130000000";
    let read = async |statement: &str, parameters| {
        let sql = statement.replace("FREE", "(CAST(block AS BIGINT UNSIGNED) * 2184546098 + 13)");
        let session =
            Session::try_new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).unwrap();
        let reader = session
            .execute(&sql, parameters)
            .await
            .map_err(|error| format!("{sql}: {error}"))
            .unwrap();
        let schema = reader.schema();
        let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
            .await
            .unwrap()
            .map_err(|error| format!("{sql}: {error}"))
            .unwrap();
        assert_eq!(batches[0].schema(), schema, "{sql}");
        let mut values = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                values.push(ScalarValue::try_from_array(batch.column(0), row).unwrap());
            }
        }
        values
    };
    let parameter = || vec![ScalarValue::UInt64(Some(7_500_000_000)).into()];
    let literal = "SELECT CAST(7500000000 AS BIGINT UNSIGNED) / 1e9 AS value";
    let quotient = "7.5000000000000000";
    for (statement, parameters, written, expected) in [
        (
            "VALUES ($1), (1)",
            vec![ScalarValue::Decimal128(Some(15), 2, 1).into()],
            "VALUES (1.5), (1)",
            "1.5",
        ),
        ("SELECT $1 / 1e9 AS value", parameter(), literal, quotient),
        (
            "SELECT [$1 / 1e9]",
            parameter(),
            "SELECT [CAST(7500000000 AS BIGINT UNSIGNED) / 1e9]",
            "[7.5000000000000000]",
        ),
        (
            "SELECT [[$1 / 1e9]]",
            parameter(),
            "SELECT [[CAST(7500000000 AS BIGINT UNSIGNED) / 1e9]]",
            "[[7.5000000000000000]]",
        ),
        (
            "SELECT ARRAY[$1 / 1e9]",
            parameter(),
            "SELECT ARRAY[CAST(7500000000 AS BIGINT UNSIGNED) / 1e9]",
            "[7.5000000000000000]",
        ),
        ("SELECT []", Vec::new(), "SELECT make_array()", "[]"),
        (
            "SELECT abs($1) / 1e9 AS value",
            parameter(),
            "SELECT abs(CAST(7500000000 AS BIGINT UNSIGNED)) / 1e9 AS value",
            quotient,
        ),
        ("SELECT CAST($1 AS BIGINT UNSIGNED) / 1e9 AS value", parameter(), literal, quotient),
        (
            "SELECT CAST(1 AS DECIMAL(20, 0)) / $1",
            vec![ScalarValue::Int64(Some(1_000_000_000)).into()],
            "SELECT CAST(1 AS DECIMAL(20, 0)) / 1000000000",
            "0.0000000010000000",
        ),
        (
            "SELECT block / $1 FROM blocks WHERE block = 100",
            vec![ScalarValue::Decimal128(Some(1_000_000_000), 10, 0).into()],
            "SELECT block / 1e9 FROM blocks WHERE block = 100",
            "0.0000001000000000",
        ),
        (
            "SELECT COALESCE($1, $2) - block FROM blocks WHERE block = 100",
            vec![ScalarValue::UInt64(Some(0)).into(); 2],
            "SELECT COALESCE(CAST(0 AS BIGINT UNSIGNED), CAST(0 AS BIGINT UNSIGNED)) - block \
             FROM blocks WHERE block = 100",
            "-100",
        ),
    ] {
        let values = read(statement, parameters).await;
        assert_eq!(values, read(written, Vec::new()).await, "{statement}");
        assert_eq!(values[0].to_string(), expected, "{statement}");
    }
    for (statement, expected) in [
        // A quotient divided again has four more digits, and a dividend of 76 digits has room
        // for none beyond Arrow's four, or for as many as 76 digits hold.
        ("SELECT CAST(5 AS BIGINT) / 1e9 / 1e9 AS value", "0.00000000000000000500"),
        ("SELECT CAST(7 AS DECIMAL(76, 0)) / 2e0 AS value", "3.5000"),
        ("SELECT CAST(7 AS DECIMAL(70, 0)) / 2e0 AS value", "3.500000"),
        ("SELECT CAST(7000000000 AS BIGINT UNSIGNED) / 1000000000 AS value", "7.0000000000000000"),
        ("SELECT CAST(5 AS BIGINT) / 1e9 AS value", "0.0000000050000000"),
        ("SELECT arrow_typeof(1e9) AS value", "Decimal128(10, 0)"),
        ("SELECT block / 1e2 AS value FROM blocks WHERE block = 100", "1.0000000000000000"),
        ("SELECT block > 1e1 AS value FROM blocks WHERE block = 100", "true"),
        ("SELECT FREE / 1e9 AS value FROM blocks WHERE block = 100", tao),
        (
            "SELECT FREE / 1e9 AS value FROM blocks WHERE block = 100 AND FREE / 1e9 > 218.454609812",
            tao,
        ),
        (
            "SELECT FREE / 1e9 AS value FROM blocks WHERE block = 100 ORDER BY FREE DESC LIMIT 20",
            tao,
        ),
        ("SELECT sum(FREE) / 1e9 AS value FROM blocks WHERE block = 100", tao),
        (
            "SELECT last_value(FREE ORDER BY block) / 1e9 AS value FROM blocks WHERE block = 100",
            tao,
        ),
        (
            "SELECT first_value(FREE) OVER (ORDER BY block) / 1e9 AS value FROM blocks WHERE block = 100",
            tao,
        ),
        (
            "SELECT x / 1e9 AS value FROM (VALUES (CAST(218454609813 AS BIGINT UNSIGNED))) AS t(x)",
            tao,
        ),
    ] {
        assert_eq!(read(statement, Vec::new()).await[0].to_string(), expected, "{statement}");
    }
}

#[test]
fn reader_completes_outside_an_entered_runtime() {
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let readers = runtime.block_on(async {
        let mut readers = Vec::new();
        for (sql, count) in [
            ("SELECT block FROM blocks WHERE block=100", 1),
            ("SELECT block FROM blocks WHERE block=100 UNION ALL SELECT block FROM blocks WHERE block=100", 2),
        ] {
            let reader = Session::try_new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20)
                .unwrap()
                .execute(sql, Vec::new())
                .await
                .unwrap();
            readers.push((reader, count));
        }
        readers
    });
    let (sent, received) = std::sync::mpsc::sync_channel(1);
    #[expect(
        clippy::disallowed_methods,
        reason = "the blocking reader's contract permits consumption on a plain thread"
    )]
    let worker = std::thread::spawn(move || {
        let _ = tokio::runtime::Handle::try_current().unwrap_err();
        for (reader, count) in readers {
            let schema = reader.schema();
            let mut values = Vec::new();
            for batch in reader {
                let _ = tokio::runtime::Handle::try_current().unwrap_err();
                let batch = batch.unwrap();
                assert_eq!(batch.schema(), schema);
                values.extend(
                    (0..batch.num_rows())
                        .map(|row| ScalarValue::try_from_array(batch.column(0), row).unwrap()),
                );
            }
            assert_eq!(values.len(), count);
            assert_eq!(values, vec![ScalarValue::UInt32(Some(100)); count]);
            let _ = tokio::runtime::Handle::try_current().unwrap_err();
        }
        sent.send(()).unwrap();
    });
    let completed = received.recv_timeout(core::time::Duration::from_secs(3));
    // reason: a stalled reader must not make the timeout wait for runtime shutdown.
    runtime.shutdown_background();
    completed.expect("the blocking reader did not complete on a plain thread");
    worker.join().unwrap();
}

/// A reader consumed where a Tokio runtime is entered, as a test body or `Handle::block_on`
/// consumes it, is never polled forever: Tokio's cooperative budget, spent by the plan's channel
/// and task reads and reset only when a task yields to the runtime, would otherwise make every
/// later read return at once with a wake, so the blocking reader would spin without end. The
/// query crosses more batches than the budget's 128 units through `CoalescePartitionsExec`.
#[test]
fn reader_completes_inside_an_entered_runtime() {
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let handle = runtime.handle().clone();
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let rows = runtime.block_on(async move {
        let reader = Session::try_new(&Head::new(Arc::clone(&store)), head, 64 << 20)
            .unwrap()
            .execute(
                "SELECT value FROM range(0, 4000000) UNION ALL SELECT value FROM range(0, 4000000)",
                Vec::new(),
            )
            .await
            .unwrap();
        let consumed = tokio::task::spawn_blocking(move || {
            handle.block_on(
                async move { reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>() },
            )
        });
        tokio::time::timeout(core::time::Duration::from_secs(60), consumed).await
    });
    // reason: a spinning reader's thread is left behind, so the runtime is not waited for.
    runtime.shutdown_background();
    assert_eq!(rows.expect("the reader spun").unwrap(), 8_000_000);
}
