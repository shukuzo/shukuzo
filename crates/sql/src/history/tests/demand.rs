use crate::history::tests;
use crate::history::tests::point_read;
use crate::table;
use arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use datafusion::catalog::MemTable;
use datafusion::common::ParamValues;
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::TaskContext;
use datafusion::execution::context::SessionConfig;
use futures::StreamExt as _;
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
    let (_directory, store, _, _) = tests::store(64, None);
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
    unread(&["SELECT * FROM storage_diff(4093, 4095) LIMIT 1"]);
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
            "SELECT * FROM \"Measure\".\"Map\"",
            "SELECT * FROM \"Measure\".\"Map_history\"",
            "SELECT * FROM entry_at('\"Measure\".\"Map\"', 4094)",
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
            if !sql.contains("_history") {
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
    let (_directory, store, _, _) = tests::store(64, None);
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
    let full = tests::rows(&mut session, "SELECT * FROM \"Measure\".\"Map\"").await;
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
        tests::executed(&session, "SELECT * FROM \"Measure\".\"Map\" LIMIT 1").await;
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
