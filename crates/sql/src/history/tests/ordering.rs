use std::sync::Arc;

use arrow::compute::SortOptions;
use datafusion::catalog::TableProvider as _;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule as _;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::SortOrderPushdownResult;
use datafusion::physical_plan::filter::FilterExec;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Storage;

use crate::history::{self, tests};

#[tokio::test]
async fn history_orderings_reject_overlap_and_support_reverse() {
    let (_directory, store, _, _) = tests::store(8, None);
    let session = tests::session(&store, 64 << 20).await;
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let captured = Arc::new(
        store
            .history(
                &session.tables().head,
                &[shukuzo_store::import::Requested {
                    entries: std::collections::BTreeSet::from([entry.clone()]),
                    blocks: 4093..=4095,
                }],
                None,
            )
            .unwrap(),
    );
    let input = |blocks| history::Input {
        typed: None,
        read: history::Read::File {
            view: Arc::clone(&captured),
            kind: Storage::Changes(entry.clone()),
            blocks,
            _allocation: None,
        },
    };
    let schema = shukuzo_store::schema::raw("key", "value");
    let block = schema.index_of("block").unwrap();
    let order = [PhysicalSortExpr::new(
        Arc::new(Column::new("block", block)),
        SortOptions { descending: true, nulls_first: false },
    )];
    let ordered = history::HistoryTable {
        inputs: vec![input(4093..=4094), input(4095..=4095)],
        schema: Arc::clone(&schema),
        selection: None,
        pool: Arc::clone(&session.state().runtime_env().memory_pool),
        ss58: None,
        view: None,
    };
    let plan = ordered.scan(session.state(), None, &[], None).await.unwrap();
    assert!(plan.properties().eq_properties.output_ordering().is_some());
    let SortOrderPushdownResult::Exact { inner } = plan.try_pushdown_sort(&order).unwrap() else {
        panic!("reverse cursor must discharge the descending sort")
    };
    assert_eq!(
        inner.downcast_ref::<history::Scan>().unwrap().reverse,
        shukuzo_store::import::Direction::Reverse
    );
    let overlap = history::HistoryTable {
        inputs: vec![input(4093..=4095), input(4094..=4095)],
        schema,
        selection: None,
        pool: Arc::clone(&session.state().runtime_env().memory_pool),
        ss58: None,
        view: None,
    };
    let plan = overlap.scan(session.state(), None, &[], None).await.unwrap();
    assert!(plan.properties().eq_properties.output_ordering().is_none());
    assert!(matches!(
        plan.try_pushdown_sort(&order).unwrap(),
        SortOrderPushdownResult::Unsupported
    ));
    let filtered = Arc::new(
        FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("block", block)),
                Operator::Lt,
                datafusion::physical_expr::expressions::lit(4095_u32),
            )),
            inner.with_fetch(Some(1)).unwrap(),
        )
        .unwrap(),
    );
    let filtered =
        FilterPushdown::new().optimize(filtered, session.state().config_options()).unwrap();
    let rows = datafusion::physical_plan::common::collect(
        filtered.execute(0, session.state().task_ctx()).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        rows.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(),
        0,
        "a parent filter must not change the rows selected by a fetched scan"
    );
}
