use crate::session::Head;
use crate::session::control::StatementControl;
use arrow::array::{ArrayRef, AsArray as _, Int64Array, RecordBatch};
use arrow::compute::SortOptions;
use arrow::datatypes::{FieldRef, Schema};
use core::hash::{Hash, Hasher};
use core::sync::atomic::{AtomicUsize, Ordering};
use datafusion::catalog::{MemTable, TableProvider as _};
use datafusion::common::{ParamValues, Result};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use futures::TryStreamExt as _;
use std::fmt;
use std::sync::Arc;
use tokio::sync::Semaphore;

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
        .await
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
        .await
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

#[derive(Debug)]
struct SortKey {
    column: Column,
    process: Arc<Semaphore>,
    connection: Arc<Semaphore>,
    calls: Arc<AtomicUsize>,
    unguarded: Arc<AtomicUsize>,
}

impl PartialEq for SortKey {
    fn eq(&self, other: &Self) -> bool {
        self.column == other.column
    }
}

impl Eq for SortKey {}

impl Hash for SortKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.column.hash(state);
    }
}

impl fmt::Display for SortKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.column, f)
    }
}

impl PhysicalExpr for SortKey {
    fn return_field(&self, input_schema: &Schema) -> Result<FieldRef> {
        self.column.return_field(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let _ = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.process.available_permits() != 0 || self.connection.available_permits() != 0 {
            let _ = self.unguarded.fetch_add(1, Ordering::SeqCst);
        }
        self.column.evaluate(batch)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        assert_eq!(children, []);
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.column.fmt_sql(f)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_sort_keys_evaluate_under_statement_admission() {
    let (_directory, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
    let session =
        head.session(None, 64 << 20).await.unwrap().unwrap().with_control(Arc::clone(&control));
    let calls = Arc::new(AtomicUsize::new(0));
    let unguarded = Arc::new(AtomicUsize::new(0));
    let rows = 200_000_i64;
    let batches = (0..rows)
        .step_by(8192)
        .map(|start| {
            let column: ArrayRef =
                Arc::new(Int64Array::from_iter_values(start..(start + 8192).min(rows)));
            RecordBatch::try_from_iter([("i", column)]).unwrap()
        })
        .collect::<Vec<_>>();
    let schema = batches[0].schema();
    assert!(batches.iter().map(RecordBatch::get_array_memory_size).sum::<usize>() > 1 << 20);
    let source = MemTable::try_new(Arc::clone(&schema), vec![batches])
        .unwrap()
        .scan(&session.state, None, &[], None)
        .await
        .unwrap();
    let key = Arc::new(SortKey {
        column: Column::new("i", 0),
        process: Arc::clone(&process),
        connection: Arc::clone(&connection),
        calls: Arc::clone(&calls),
        unguarded: Arc::clone(&unguarded),
    });
    let sort = Arc::new(SortExec::new(
        LexOrdering::new(vec![PhysicalSortExpr::new(
            key,
            SortOptions { descending: true, nulls_first: false },
        )])
        .unwrap(),
        source,
    ));
    let mut stream = crate::session::execution::stream(sort, session.state.task_ctx(), control);
    let first = stream.try_next().await.unwrap().unwrap();
    assert_eq!(process.available_permits(), 0);
    assert_eq!(connection.available_permits(), 0);
    let mut actual = vec![first];
    actual.extend(stream.try_collect::<Vec<_>>().await.unwrap());
    let actual = arrow::compute::concat_batches(&schema, &actual).unwrap();
    assert_eq!(
        actual.column(0).as_primitive::<arrow::datatypes::Int64Type>(),
        &Int64Array::from_iter_values((0..rows).rev())
    );
    assert!(calls.load(Ordering::SeqCst) > 0);
    assert_eq!(
        unguarded.load(Ordering::SeqCst),
        0,
        "sort keys evaluated outside statement admission"
    );
    assert_eq!(process.available_permits(), 1);
    assert_eq!(connection.available_permits(), 1);
}
