mod corpus;

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use datafusion::common::ParamValues;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Volatility;
use futures::TryStreamExt as _;

use crate::session::Head;

#[tokio::test]
async fn partitions_and_aggregates_preserve_answers() {
    let (_scratch, store) = crate::history::tests::genesis_store(16);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut head = Head::new(store);
    let count = Arc::clone(&calls);
    head.template.scalar_functions().get_or_insert_default().push(Arc::new(
        datafusion::logical_expr::create_udf(
            "observe_number",
            vec![DataType::UInt32],
            DataType::UInt32,
            Volatility::Volatile,
            Arc::new(move |arguments| {
                let _ = count.fetch_add(1, Ordering::SeqCst);
                Ok(arguments[0].clone())
            }),
        ),
    ));
    let copied = head
        .session(None, 64 << 20)
        .unwrap()
        .unwrap()
        .stream("SELECT number FROM blocks", ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let context = datafusion::prelude::SessionContext::new();
    let _ = context
        .register_batch(
            "blocks",
            arrow::compute::concat_batches(&copied[0].schema(), &copied).unwrap(),
        )
        .unwrap();
    context.register_udf(datafusion::logical_expr::create_udf(
        "observe_number",
        vec![DataType::UInt32],
        DataType::UInt32,
        Volatility::Volatile,
        Arc::new(|arguments| Ok(arguments[0].clone())),
    ));
    for sql in [
        "SELECT observe_number(number) AS value FROM blocks UNION ALL SELECT observe_number(number) AS value FROM blocks ORDER BY value",
        "SELECT sum(observe_number(number)) AS total FROM blocks",
        "SELECT observe_number(a.number) AS value FROM blocks a JOIN blocks b ON a.number = b.number ORDER BY value",
    ] {
        let oracle = sql.replace(
            "sum(observe_number(number))",
            "sum(CAST(observe_number(number) AS DECIMAL(28, 0)))",
        );
        let expected = context.sql(&oracle).await.unwrap().collect().await.unwrap();
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let before = calls.load(Ordering::SeqCst);
        let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
        let actual = collect(stream).await;
        let expected = arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap();
        let actual = arrow::compute::concat_batches(&actual[0].schema(), &actual).unwrap();
        assert_eq!(actual.schema().fields(), expected.schema().fields(), "{sql}");
        assert_eq!(actual.columns(), expected.columns(), "{sql}");
        assert!(calls.load(Ordering::SeqCst) > before, "{sql}");
    }
    for bytes in [1 << 20, 64 << 20] {
        for sql in [
            "SELECT number, abs(CAST(number AS BIGINT)-4094) AS distance, sum(number) OVER () AS total, row_number() OVER (ORDER BY number DESC) AS position FROM blocks ORDER BY number",
            "SELECT count(*) AS count, sum(number) AS total FROM blocks",
        ] {
            let session = head.session(None, bytes).unwrap().unwrap();
            let pool = Arc::clone(&session.state().runtime_env().memory_pool);
            let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
            let batches: Vec<_> = stream.try_collect().await.unwrap();
            let oracle = sql.replace("sum(number)", "sum(CAST(number AS DECIMAL(28, 0)))");
            let expected = crate::history::tests::runtimes::collect(&context, &oracle).await;
            assert_eq!(
                arrow::compute::concat_batches(&expected.schema(), &batches).unwrap(),
                expected
            );
            drop(batches);
            assert_eq!(pool.reserved(), 0, "{sql}");
        }
    }
}

async fn collect(stream: SendableRecordBatchStream) -> Vec<RecordBatch> {
    tokio::time::timeout(Duration::from_secs(5), stream.try_collect()).await.unwrap().unwrap()
}
