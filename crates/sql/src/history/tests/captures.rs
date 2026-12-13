use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use datafusion::common::ParamValues;
use datafusion::dataframe::DataFrame;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::TryStreamExt as _;

use crate::history::tests;
use crate::status;

#[tokio::test]
async fn session_stream_shares_capture_with_result_status() {
    let sql = "SELECT b.number, h.context FROM blocks b JOIN runtime_history h ON b.number >= h.from_block AND b.number < h.to_block WHERE b.number BETWEEN 1 AND 3 ORDER BY b.number, h.context";
    let (_directory, store) = tests::genesis_store_at(2, 3);
    let session = tests::session(&store, 64 << 20).await;
    let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
    let schema = stream.schema();
    let result: serde_json::Value =
        serde_json::from_str(schema.metadata().get(status::STATUS).unwrap()).unwrap();
    assert_eq!(result["inputs"].as_array().unwrap().len(), 2);
    let check = async |stream: SendableRecordBatchStream| {
        let schema = stream.schema();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        for batch in &batches {
            assert_eq!(batch.schema().metadata(), schema.metadata());
        }
        let batch = arrow::compute::concat_batches(&schema, &batches).unwrap();
        assert_eq!(batch.num_rows(), 6);
        let numbers = batch.column(0).as_primitive::<UInt32Type>();
        let contexts = batch.column(1).as_string::<i32>();
        for (row, number) in [1, 1, 2, 2, 3, 3].into_iter().enumerate() {
            assert_eq!(numbers.value(row), number);
            assert_eq!(contexts.value(row), if row % 2 == 0 { "execution" } else { "state" });
        }
    };
    check(stream).await;
    let session = tests::session(&store, 64 << 20).await;
    let prepare =
        async || session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let (plan, statement) = prepare().await;
    let first = status::read(&statement, &plan).unwrap();
    assert_eq!(first.len(), 2);
    for (plan, statement) in
        [(plan.clone(), std::sync::Arc::clone(&statement)), (plan, statement), prepare().await]
    {
        assert_eq!(status::read(&statement, &plan).unwrap(), first);
        check(DataFrame::new(session.state().clone(), plan).execute_stream().await.unwrap()).await;
    }
}
