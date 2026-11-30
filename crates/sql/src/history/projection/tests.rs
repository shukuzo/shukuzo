use crate::history::projection::{memory, selected};
use crate::history::{HistoryTable, Scan, Selection};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, TableScan};
use datafusion::physical_plan::ExecutionPlan as _;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::col;
use futures::TryStreamExt as _;
use shukuzo_store::import::Direction;
use std::sync::Arc;

fn fields() -> SchemaRef {
    let structure =
        |name, fields: Vec<Field>| Field::new(name, DataType::Struct(fields.into()), true);
    Arc::new(Schema::new(vec![
        Field::new("block", DataType::UInt32, false),
        structure(
            "value",
            vec![
                Field::new("address", DataType::FixedSizeBinary(32), true),
                structure(
                    "call",
                    vec![
                        structure("A", vec![Field::new("x", DataType::UInt32, false)]),
                        Field::new("B", DataType::Binary, true),
                    ],
                ),
                Field::new("extensions", DataType::Binary, true),
            ],
        ),
    ]))
}

fn scan(projection: Option<Vec<usize>>) -> TableScan {
    let plan = LogicalPlanBuilder::scan(
        "history",
        provider_as_source(Arc::new(EmptyTable::new(fields()))),
        projection,
    )
    .unwrap()
    .build()
    .unwrap();
    let LogicalPlan::TableScan(scan) = plan else { panic!("a scan") };
    scan
}

fn paths(scan: &TableScan, expressions: &[Expr]) -> Option<Vec<Vec<usize>>> {
    selected(expressions, scan, 1, fields().field(1).data_type()).unwrap()
}

fn get(expression: Expr, names: &[&str]) -> Expr {
    names.iter().fold(expression, |expression, name| get_field(expression, *name))
}

#[test]
fn selected_value_paths_preserve_siblings_and_ancestors() {
    let scan = scan(None);
    assert_eq!(
        paths(
            &scan,
            &[
                get(col("value"), &["call", "A", "x"]),
                get(col("value"), &["address"]),
                get(col("value"), &["call", "A"]),
            ]
        ),
        Some(vec![vec![0], vec![1, 0]])
    );
}

#[test]
fn selected_value_paths_follow_nested_get_field_through_a_projected_scan() {
    let scan = scan(Some(vec![1, 0]));
    assert_eq!(
        paths(&scan, &[get(get(col("value"), &["call"]), &["A", "x"])]),
        Some(vec![vec![1, 0, 0]])
    );
}

#[test]
fn selected_value_paths_keep_arbitrary_whole_value_consumers() {
    let scan = scan(None);
    assert_eq!(paths(&scan, &[get(col("value"), &["address"]), col("value").is_null()]), None);
}

#[test]
fn selected_value_paths_skip_value_for_envelope_only_projection() {
    let scan = scan(None);
    assert_eq!(paths(&scan, &[col("block")]), Some(Vec::new()));
}

#[test]
fn projection_metadata_refuses_and_releases_the_last_plan_owner() {
    let refused: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
    let error = memory(Some(&vec![0, 1]), &refused).unwrap_err();
    assert!(
        matches!(error.find_root(), datafusion::error::DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert_eq!(refused.reserved(), 0);
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(65536));
    let reservation = memory(Some(&vec![0, 1]), &pool).unwrap();
    assert!(pool.reserved() > 0);
    drop(reservation);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn projection_metadata_lives_through_stream_and_refunds_each_delivery() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(65536));
    let reservation = memory(None, &pool).unwrap();
    let context = Arc::new(TaskContext::default().with_runtime(
        RuntimeEnvBuilder::new().with_memory_pool(Arc::clone(&pool)).build_arc().unwrap(),
    ));
    let selected = reservation.new_empty();
    selected.try_grow(1200).unwrap();
    let source = Arc::new(HistoryTable {
        outcomes: None,
        inputs: Vec::new(),
        schema: fields(),
        selection: Some(Selection { _memory: Arc::new(selected), programs: Arc::from([]) }),
        block_shares: 0,
        pool: Arc::clone(&pool),
    });
    let plan = Arc::new(Scan {
        outcomes: None,
        properties: source.properties(&source.schema, None, 1),
        source,
        projection_memory: reservation,
        metrics: ExecutionPlanMetricsSet::new(),
        fetch: None,
        exclude_empty: false,
        reverse: Direction::Forward,
        pruning: Vec::new(),
    });
    let initial_bytes = pool.reserved();
    for _ in 0..16 {
        let mut stream = plan.execute(0, Arc::clone(&context)).unwrap();
        assert!(stream.try_next().await.unwrap().is_none());
        drop(stream);
        assert_eq!(pool.reserved(), initial_bytes);
    }
    let mut stream = plan.execute(0, context).unwrap();
    let active = pool.reserved();
    drop(plan);
    assert_eq!(pool.reserved(), active);
    assert!(stream.try_next().await.unwrap().is_none());
    assert_eq!(pool.reserved(), 0);
}
