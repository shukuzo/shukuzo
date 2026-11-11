use crate::history::tests;
use crate::preparation::tests::CAPTURES;
use crate::status;
use arrow::array::{AsArray as _, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::UInt32Type;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use datafusion::common::ParamValues;
use datafusion::dataframe::DataFrame;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::TryStreamExt as _;
use std::sync::Arc;

const SQL: &str = "SELECT b.number, h.context FROM blocks b JOIN runtime_history h ON b.number >= h.from_block AND b.number < h.to_block WHERE b.number BETWEEN 4093 AND 4095 ORDER BY b.number, h.context";

fn captures(future: impl Future<Output = ()>) -> usize {
    let previous = CAPTURES.replace(0);
    let workers = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::clone(&workers);
    // reason: preparation and status use Tokio blocking workers; their existing thread-local
    // counters are read at worker exit, after which dropping the runtime joins every worker.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(|| CAPTURES.set(0))
        .on_thread_stop(move || {
            let _ = stopped.fetch_add(CAPTURES.get(), Ordering::Relaxed);
        })
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(20), future).await.unwrap();
    });
    drop(runtime);
    let total = workers.load(Ordering::Relaxed) + CAPTURES.get();
    CAPTURES.set(previous);
    total
}

async fn rows(stream: SendableRecordBatchStream) -> RecordBatch {
    let schema = stream.schema();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let batch = concat_batches(&schema, &batches).unwrap();
    assert_eq!(batch.num_rows(), 6);
    let numbers = batch.column(0).as_primitive::<UInt32Type>();
    let contexts = batch.column(1).as_string::<i32>();
    for (row, number) in [4093, 4093, 4094, 4094, 4095, 4095].into_iter().enumerate() {
        assert_eq!(numbers.value(row), number);
        assert_eq!(contexts.value(row), if row % 2 == 0 { "execution" } else { "state" });
    }
    batch
}

#[test]
fn prepared_statement_reuses_capture_through_status_and_streams() {
    let (_directory, store, _, _) = tests::store(2, None);
    let count = captures(async {
        let session = tests::session(&store, 64 << 20).await;
        let (plan, statement) =
            session.prepare(SQL, ParamValues::List(Vec::new()), false).await.unwrap();
        let first = status::read(&statement, &plan).await.unwrap();
        assert_eq!(first.len(), 2);
        for _ in 0..2 {
            assert_eq!(status::read(&statement, &plan).await.unwrap(), first);
            let _ = rows(
                DataFrame::new(session.state().clone(), plan.clone())
                    .execute_stream()
                    .await
                    .unwrap(),
            )
            .await;
        }
    });
    assert_eq!(count, 1, "one prepared statement capture across status and streams");
}

#[test]
fn fresh_statements_keep_distinct() {
    let (_directory, store, _, _) = tests::store(2, None);
    let count = captures(async {
        let session = tests::session(&store, 64 << 20).await;
        let (first_plan, first) =
            session.prepare(SQL, ParamValues::List(Vec::new()), false).await.unwrap();
        let (second_plan, second) =
            session.prepare(SQL, ParamValues::List(Vec::new()), false).await.unwrap();
        assert!(!Arc::ptr_eq(&first.preparation().unwrap(), &second.preparation().unwrap()));
        assert_eq!(
            status::read(&first, &first_plan).await.unwrap(),
            status::read(&second, &second_plan).await.unwrap()
        );
        for plan in [first_plan, second_plan] {
            let _ =
                rows(DataFrame::new(session.state().clone(), plan).execute_stream().await.unwrap())
                    .await;
        }
    });
    assert_eq!(count, 2, "one capture for each fresh statement");
}

#[test]
fn session_stream_shares_capture_with_result_status() {
    let (_directory, store, _, _) = tests::store(2, None);
    let count = captures(async {
        let session = tests::session(&store, 64 << 20).await;
        let stream = session.stream(SQL, ParamValues::List(Vec::new())).await.unwrap();
        let schema = stream.schema();
        let result: serde_json::Value =
            serde_json::from_str(schema.metadata().get(status::STATUS).unwrap()).unwrap();
        assert_eq!(result["inputs"].as_array().unwrap().len(), 2);
        let batch = rows(stream).await;
        assert_eq!(batch.schema().metadata(), schema.metadata());
    });
    assert_eq!(count, 1, "one capture for the public statement stream and status");
}
