use crate::history::tests;
use crate::history::tests::point_read;
use crate::table;
use arrow::array::{ArrayRef, AsArray as _, RecordBatch, UInt32Array};
use arrow::datatypes::{Int64Type, UInt32Type};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use datafusion::catalog::MemTable;
use datafusion::common::ParamValues;
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::TaskContext;
use datafusion::execution::context::SessionConfig;
use frame_metadata::v14::{StorageEntryType, StorageHasher};
use futures::StreamExt as _;
use parity_scale_codec::Encode as _;
use scale_info::{MetaType, meta_type};
use shukuzo_store::Store;
use shukuzo_test_support::runtime::{metadata_code, storage_metadata};
use shukuzo_test_utils::directory::Scratch;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

async fn finished(observations: &table::tests::Observations) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while observations.completions.load(Ordering::SeqCst)
            < observations.starts.load(Ordering::SeqCst)
        {
            observations.finished.notified().await;
        }
    })
    .await
    .unwrap();
}

fn unread(statements: &[&str]) {
    let (_directory, store) = tests::genesis_store(64);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for sql in statements {
            let mut session = tests::session(&store, 64 << 20).await;
            let observations = Arc::new(table::tests::Observations::default());
            *session.state_mut().config_mut() =
                session.state().config().clone().with_extension(Arc::clone(&observations));
            let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
            let idle = tokio::time::timeout(
                Duration::from_secs(2),
                SpawnedTask::spawn_blocking(|| ()).join_unwind(),
            )
            .await;
            drop(stream);
            finished(&observations).await;
            assert_eq!(observations.starts.load(Ordering::SeqCst), 0, "{sql}");
            assert!(idle.is_ok(), "an unread statement occupied a worker: {sql}");
            assert_eq!(observations.rows.load(Ordering::SeqCst), 0, "{sql}");
        }
    });
}

#[test]
fn unread_statements_start_no_producers() {
    unread(&[
        "SELECT * FROM state LIMIT 1",
        "SELECT * FROM blocks LIMIT 1",
        "SELECT * FROM runtimes LIMIT 1",
    ]);
}

#[test]
fn unread_blocks_and_runtimes_start_no_producers() {
    unread(&[
        "SELECT * FROM blocks LIMIT 1",
        "SELECT * FROM runtimes LIMIT 1",
        "SELECT * FROM runtime_history LIMIT 1",
    ]);
}

#[test]
fn unread_storage_diff_starts_no_producer() {
    unread(&["SELECT * FROM storage_diff(0, 2) LIMIT 1"]);
}

#[test]
fn history_batches_leave_the_next_native_row_unread() {
    let (_directory, store) = point_read::stored(64);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for sql in [
            "SELECT key_0, value FROM \"Measure\".\"Map\"",
            "SELECT * FROM table_changes('Measure.Map', 4094, 4095)",
            "SELECT key_0, value FROM \"Measure\".\"Map\" VERSION AS OF 4094",
        ] {
            let mut session = tests::session(&store, 64 << 20).await;
            let observations = Arc::new(table::tests::Observations::default());
            *session.state_mut().config_mut() = session
                .state()
                .config()
                .clone()
                .with_batch_size(1)
                .with_extension(Arc::clone(&observations));
            let (plan, mut stream) = tests::executed(&session, sql).await;
            assert_eq!(observations.starts.load(Ordering::SeqCst), 0, "{sql}");
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1, "{sql}");
            let produced = observations.rows.load(Ordering::SeqCst);
            let native: usize = tests::metric(&plan, "rows_read").iter().sum();
            let idle = tokio::time::timeout(
                Duration::from_secs(2),
                SpawnedTask::spawn_blocking(|| ()).join_unwind(),
            )
            .await;
            drop(stream);
            finished(&observations).await;
            assert!(idle.is_ok(), "a paused history stream occupied a worker: {sql}");
            assert_eq!(produced, 1, "{sql}");
            assert_eq!(observations.rows.load(Ordering::SeqCst), 1, "{sql}");
            assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), native, "{sql}");
            assert!(native > 0, "{sql}");
            if !sql.contains("table_changes") {
                assert_eq!(native, 1, "{sql}");
            }
        }
    });
}

#[test]
fn a_paused_stream_starts_no_next_batch() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let observations = Arc::new(table::tests::Observations::default());
        let context = TaskContext::default()
            .with_session_config(SessionConfig::new().with_extension(Arc::clone(&observations)));
        let value: ArrayRef = Arc::new(UInt32Array::from(vec![7]));
        let batch = RecordBatch::try_from_iter([("value", value)]).unwrap();
        let mut stream =
            table::stream("values", batch.schema(), Arc::new(context), move |_output, _active| {
                Ok((0..3).map(move |_| Ok(batch.clone())))
            });
        assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
        let idle = tokio::time::timeout(
            Duration::from_secs(2),
            SpawnedTask::spawn_blocking(|| ()).join_unwind(),
        )
        .await;
        let produced = observations.rows.load(Ordering::SeqCst);
        drop(stream);
        finished(&observations).await;
        assert!(idle.is_ok(), "a paused stream occupied a worker");
        assert_eq!(produced, 1);
        assert_eq!(observations.rows.load(Ordering::SeqCst), 1);
    });
}

#[tokio::test]
async fn state_limit_one_bounds_native_and_output_rows() {
    let (_directory, store) = tests::genesis_store(64);
    let mut session = tests::session(&store, 64 << 20).await;
    let full = tests::rows(&mut session, "SELECT * FROM state").await;
    let context = tests::context(&session);
    let _ = context
        .register_table(
            "reference",
            Arc::new(MemTable::try_new(full.schema(), vec![vec![full]]).unwrap()),
        )
        .unwrap();
    let expected = tests::runtimes::collect(&context, "SELECT * FROM reference LIMIT 1").await;
    let observations = Arc::new(table::tests::Observations::default());
    *session.state_mut().config_mut() =
        session.state().config().clone().with_extension(Arc::clone(&observations));
    let (plan, mut stream) = tests::executed(&session, "SELECT * FROM state LIMIT 1").await;
    let batch = stream.next().await.unwrap().unwrap();
    drop(stream);
    finished(&observations).await;
    assert_eq!(batch.schema().fields(), expected.schema().fields());
    assert_eq!(
        RecordBatch::try_new(expected.schema(), batch.columns().to_vec()).unwrap(),
        expected
    );
    assert_eq!(observations.rows.load(Ordering::SeqCst), 1);
    let read = tests::metric(&plan, "rows_read").iter().sum::<usize>();
    assert!(read <= 128, "64 opening rows and at most 64 changed rows: {read}");
}

#[tokio::test]
async fn head_limit_one_reads_one_native_row() {
    let (_directory, store) = point_read::stored(64);
    let mut session = tests::session(&store, 64 << 20).await;
    let full = tests::rows(&mut session, "SELECT key_0, value FROM \"Measure\".\"Map\"").await;
    let context = tests::context(&session);
    let _ = context
        .register_table(
            "reference",
            Arc::new(MemTable::try_new(full.schema(), vec![vec![full]]).unwrap()),
        )
        .unwrap();
    let expected = tests::runtimes::collect(&context, "SELECT * FROM reference LIMIT 1").await;
    let observations = Arc::new(table::tests::Observations::default());
    *session.state_mut().config_mut() =
        session.state().config().clone().with_extension(Arc::clone(&observations));
    let (plan, mut stream) =
        tests::executed(&session, "SELECT key_0, value FROM \"Measure\".\"Map\" LIMIT 1").await;
    let batch = stream.next().await.unwrap().unwrap();
    drop(stream);
    finished(&observations).await;
    assert_eq!(batch.schema().fields(), expected.schema().fields());
    assert_eq!(
        RecordBatch::try_new(expected.schema(), batch.columns().to_vec()).unwrap(),
        expected
    );
    assert_eq!(observations.rows.load(Ordering::SeqCst), 1);
    assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), 1);
}

pub(crate) fn closed_history(
    value: &MetaType,
    values: impl IntoIterator<Item = Vec<u8>>,
) -> (Scratch, Arc<Store>) {
    let metadata = storage_metadata(
        ("Measure", 7),
        "Measure",
        "Writes",
        StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity],
            key: meta_type::<u32>(),
            value: *value,
        },
    );
    let first = BTreeMap::from([(Vec::from(CODE), metadata_code(1, 1, metadata))]);
    let mut written = first.clone();
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Writes");
    for (number, bytes) in values.into_iter().enumerate() {
        let key = u32::try_from(number).unwrap().encode();
        let _ = written.insert([prefix.as_slice(), key.as_slice()].concat(), bytes);
    }
    let (directory, store, _, _) = tests::closed(
        vec![first, written.clone(), written],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
        &[],
    );
    (directory, store)
}

#[tokio::test]
async fn limited_closed_history_preserves_native_admission() {
    let (_directory, store) =
        closed_history(&meta_type::<u32>(), (0..64_u32).map(|id| id.encode()));
    let session = tests::session(&store, 2 << 20).await;
    let (plan, mut stream) = tests::executed(
        &session,
        "SELECT value FROM table_changes('Measure.Writes', 4094, 4095) LIMIT 1",
    )
    .await;
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.column(0).as_primitive::<UInt32Type>().values(), &[0]);
    assert!(stream.next().await.is_none());
    assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), 1);
}

#[tokio::test]
async fn closed_history_admits_a_large_row_only_within_the_pool() {
    let bytes = vec![37_u8; 9 << 20];
    let (_directory, store) = closed_history(&meta_type::<Vec<u8>>(), [bytes.encode()]);
    let sql = "SELECT value FROM table_changes('Measure.Writes', 4094, 4095)";
    let admitted = tests::session(&store, 128 << 20).await;
    let (_, mut first) = tests::executed(&admitted, sql).await;
    let batch = first.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_binary_view().value(0), bytes);
    assert!(first.next().await.is_none());

    let refused = tests::session(&store, 2 << 20).await;
    let (_, mut second) = tests::executed(&refused, sql).await;
    let error = second.next().await.unwrap().unwrap_err();
    let message = shukuzo_core::error::report(&error);
    assert!(message.contains("a statement may hold 2.0 MB and this one holds "), "{message}");
}

/// A pass holds at least its largest row, which with the reader does not fit this pool.
#[tokio::test]
async fn a_pass_past_the_pool_ends_the_query_and_holds_nothing() {
    let bytes = vec![37_u8; 9 << 20];
    let (_directory, store) = closed_history(&meta_type::<Vec<u8>>(), [bytes.encode()]);
    let session = tests::session(&store, 2 << 20).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let initial = pool.reserved();
    let (plan, mut stream) =
        tests::executed(&session, "SELECT value FROM table_changes('Measure.Writes', 4094, 4095)")
            .await;
    let error = stream.next().await.unwrap().unwrap_err();
    assert!(
        matches!(error.find_root(), datafusion::common::DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert!(stream.next().await.is_none());
    drop(stream);
    drop(plan);
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.reserved() != initial {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn closed_history_delivers_batches_and_refunds_a_paused_scan() {
    let (_directory, store) =
        closed_history(&meta_type::<u32>(), (0..64_u32).map(|id| id.encode()));
    let mut session = tests::session(&store, 64 << 20).await;
    let observations = Arc::new(table::tests::Observations::default());
    *session.state_mut().config_mut() = session
        .state()
        .config()
        .clone()
        .with_batch_size(4)
        .with_extension(Arc::clone(&observations));
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let initial = pool.reserved();
    let (plan, mut stream) =
        tests::executed(&session, "SELECT value FROM table_changes('Measure.Writes', 4094, 4095)")
            .await;
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 2, 3]);
    let reads = tests::metric(&plan, "rows_read").iter().sum::<usize>();
    assert!(reads > batch.num_rows(), "a native delivery leaves charged rows pending");
    drop(batch);
    drop(stream);
    finished(&observations).await;
    assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), reads);
    drop(plan);
    assert_eq!(pool.reserved(), initial);
}

#[tokio::test]
async fn changes_count_genesis_lists_and_deletes_once() {
    let metadata = storage_metadata(
        ("Measure", 7),
        "Measure",
        "Lists",
        StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity],
            key: meta_type::<u32>(),
            value: meta_type::<Vec<u32>>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Lists");
    let key = |id: u32| [prefix.as_slice(), &id.encode()].concat();
    let genesis = BTreeMap::from([
        (Vec::from(CODE), metadata_code(1, 1, metadata)),
        (key(0), Vec::<u32>::new().encode()),
        (key(1), vec![4_u32, 5].encode()),
    ]);
    let mut changed = genesis.clone();
    let _ = changed.remove(&key(1));
    let _ = changed.insert(key(2), vec![6_u32].encode());
    let states = [genesis, changed.clone(), changed];
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    for closed in [false, true] {
        if closed {
            while tests::close(&store).is_some() {}
        }
        let mut session = tests::session(&store, 16 << 20).await;
        let cases: [(u32, u32, &str, i64, i64); 5] = [
            (0, 2, "", 4, 3),
            (0, 0, "", 2, 2),
            (1, 1, "", 2, 1),
            (0, 2, "WHERE key_0 = 1", 2, 1),
            (0, 2, "WHERE block = 1 AND key_0 = 1", 1, 0),
        ];
        for (first, last, predicate, count, present) in cases {
            let sql = format!(
                "SELECT COUNT(*), COUNT(value) FROM table_changes('Measure.Lists', {first}, {last}) {predicate}"
            );
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(rows.column(0).as_primitive::<Int64Type>().value(0), count, "{sql}");
            assert_eq!(rows.column(1).as_primitive::<Int64Type>().value(0), present, "{sql}");
            let count_sql = format!(
                "SELECT COUNT(*) FROM table_changes('Measure.Lists', {first}, {last}) {predicate}"
            );
            let counted = tests::rows(&mut session, &count_sql).await;
            assert_eq!(
                counted.column(0).as_primitive::<Int64Type>().value(0),
                count,
                "{count_sql}"
            );
        }
        let rows = tests::rows(
            &mut session,
            "SELECT value FROM table_changes('Measure.Lists', 0, 2) WHERE key_0 = 0",
        )
        .await;
        let values = rows.column(0).as_list::<i32>();
        assert_eq!(rows.num_rows(), 1);
        assert!(arrow::array::Array::is_valid(values, 0));
        assert_eq!(values.value_length(0), 0_i32);
    }
}

#[tokio::test]
async fn a_cancelled_batch_keeps_its_context_until_work_ends() {
    let permits = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::new(Arc::clone(&permits).acquire_owned().await.unwrap());
    let observations = Arc::new(table::tests::Observations::default());
    let context = Arc::new(TaskContext::default().with_session_config(
        SessionConfig::new().with_extension(permit).with_extension(Arc::clone(&observations)),
    ));
    let value: ArrayRef = Arc::new(UInt32Array::from(vec![7]));
    let batch = RecordBatch::try_from_iter([("value", value)]).unwrap();
    let (started, beginning) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let (stopped, cancellation) = tokio::sync::oneshot::channel();
    let mut stream = table::stream("values", batch.schema(), context, move |_output, active| {
        started.send(()).unwrap();
        resumed.blocking_recv().unwrap();
        stopped.send(!active()).unwrap();
        Ok(core::iter::once(Ok(batch)))
    });
    let reader = tokio::spawn(async move { stream.next().await });
    tokio::time::timeout(Duration::from_secs(2), beginning).await.unwrap().unwrap();
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    assert_eq!(permits.available_permits(), 0);
    resume.send(()).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), cancellation).await.unwrap().unwrap());
    finished(&observations).await;
    assert_eq!(permits.available_permits(), 1);
}

#[tokio::test]
async fn a_batch_error_ends_production() {
    let observations = Arc::new(table::tests::Observations::default());
    let requested = Arc::new(AtomicUsize::new(0));
    let requests = Arc::clone(&requested);
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(SessionConfig::new().with_extension(Arc::clone(&observations))),
    );
    let value: ArrayRef = Arc::new(UInt32Array::from(vec![7]));
    let batch = RecordBatch::try_from_iter([("value", value)]).unwrap();
    let mut stream = table::stream("values", batch.schema(), context, move |_output, _active| {
        Ok([Err(datafusion::common::DataFusionError::Execution("read failed".into())), Ok(batch)]
            .into_iter()
            .inspect(move |_| {
                let _ = requests.fetch_add(1, Ordering::SeqCst);
            }))
    });
    let error = stream.next().await.unwrap().unwrap_err();
    assert!(matches!(
        error,
        datafusion::common::DataFusionError::Execution(message) if message == "read failed"
    ));
    assert!(stream.next().await.is_none());
    finished(&observations).await;
    assert_eq!(requested.load(Ordering::SeqCst), 1);
    assert_eq!(observations.starts.load(Ordering::SeqCst), 1);
    assert_eq!(observations.rows.load(Ordering::SeqCst), 0);
}
