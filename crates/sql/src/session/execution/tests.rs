use arrow::array::{AsArray as _, RecordBatch};
use datafusion::common::ParamValues;
use futures::TryStreamExt as _;

use crate::session::Head;

#[tokio::test]
async fn recursive_work_tables_preserve_native_answers() {
    let (_directory, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    let sql =
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<3) SELECT * FROM t";
    let expected =
        datafusion::prelude::SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap();
    let actual = head
        .session(None, 64 << 20)
        .unwrap()
        .unwrap()
        .stream(sql, ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let expected = arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap();
    let actual = arrow::compute::concat_batches(&expected.schema(), &actual).unwrap();
    assert_eq!(expected.num_rows(), 3);
    assert_eq!(actual, expected);
}

fn explain_text(batches: &[RecordBatch]) -> String {
    batches
        .iter()
        .flat_map(|batch| batch.column(1).as_string::<i32>().iter().flatten().map(str::to_owned))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn explain_analyze_preserves_operator_metrics() {
    let (_directory, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    let sql = "EXPLAIN ANALYZE SELECT 1";
    let expected =
        datafusion::prelude::SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap();
    let actual = head
        .session(None, 64 << 20)
        .unwrap()
        .unwrap()
        .stream(sql, ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    for (name, text) in [("DataFusion", explain_text(&expected)), ("SQL", explain_text(&actual))] {
        assert!(text.contains("ProjectionExec"), "{name}: {text}");
        assert!(text.contains("output_rows=1"), "{name}: {text}");
        assert!(text.contains("elapsed_compute="), "{name}: {text}");
    }
}
