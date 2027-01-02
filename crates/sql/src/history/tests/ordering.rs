use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::compute::SortOptions;
use arrow::datatypes::{Int64Type, UInt32Type};
use datafusion::catalog::TableProvider as _;
use datafusion::common::tree_node::TreeNode as _;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule as _;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::SortOrderPushdownResult;
use datafusion::physical_plan::filter::FilterExec;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Storage;

use crate::block::set::BlockSet;
use crate::history::{self, tests};

#[tokio::test]
async fn history_orderings_reject_overlap_and_support_reverse() {
    let (_directory, store, _, _) = tests::store(8, None);
    let session = tests::session(&store).await;
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());

    let input = |blocks| history::Input {
        typed: None,
        read: history::Read::Range {
            kind: Storage::Changes(entry.clone()),
            blocks: BlockSet::from(blocks),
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
        signer: None,
        ss58: None,
        client: Arc::clone(session.client()),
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
        signer: None,
        ss58: None,
        client: Arc::clone(session.client()),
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

async fn merged(session: &crate::session::Session, sql: &str) -> arrow::array::RecordBatch {
    let (plan, stream) = tests::executed(session, sql).await;
    let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(text.contains("SortMergeJoinExec") && !text.contains("SortExec"), "{text}");
    let batches = datafusion::physical_plan::common::collect(stream).await.unwrap();
    arrow::compute::concat_batches(&plan.schema(), &batches).unwrap()
}

#[tokio::test]
async fn block_join_fits_without_holding_the_build_side() {
    let (_scratch, store) = tests::genesis_store_at(0, 511);
    let mut session = tests::session(&store).await;
    *session.state_mut().config_mut() = session.state().config().clone().with_batch_size(16);
    let projected = "SELECT max(a.n) FROM (SELECT block, block + 1 AS n FROM blocks) a \
                     JOIN blocks b ON a.block = b.block";
    let rows = merged(&session, projected).await;
    assert_eq!(rows.column(0).as_primitive::<Int64Type>().values(), &[512]);

    let sql = "SELECT count(*) FROM blocks a JOIN blocks b ON a.block = b.block";
    let rows = merged(&session, sql).await;
    assert_eq!(rows.column(0).as_primitive::<Int64Type>().values(), &[512]);
}

#[tokio::test]
async fn selective_joins_prune_the_other_history_scan() {
    let (_scratch, store) = tests::genesis_store_at(3, 3);
    let session = tests::session(&store).await;
    for (source, filter, count) in [
        ("blocks", "a.block = 2", 3),
        ("blocks", "a.timestamp >= '1970-01-01T00:00:02Z'", 6),
        ("changes.Ledger.Map", "a.timestamp = '1970-01-01T00:00:02Z'", 9),
        ("changes.Ledger.Map", "a.key_0 = 99", 0),
    ] {
        let sql = format!(
            "SELECT count(*) FROM {source} a JOIN changes.Ledger.Map b ON a.block = b.block WHERE {filter}"
        );
        let (plan, stream) = tests::executed(&session, &sql).await;
        let dynamic = plan
            .exists(|node| {
                let Some(scan) = node.downcast_ref::<history::Scan>() else { return Ok(false) };
                Ok(scan.pruning.computed_keys(|name| name == "block")? == Some(1))
            })
            .unwrap();
        assert!(dynamic, "{sql}");
        let rows = datafusion::physical_plan::common::collect(stream).await.unwrap();
        assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().values(), &[count]);
    }
}

#[tokio::test]
async fn ordered_joins_keep_every_pair_in_each_block() {
    let (_scratch, store) = tests::genesis_store(3);
    let session = tests::session(&store).await;
    let sql = "SELECT a.block FROM blocks a JOIN extrinsics b ON a.block = b.block";
    assert_eq!(merged(&session, sql).await.num_rows(), 0);
    let expected: Vec<(u32, u32)> =
        (0..3).flat_map(|left| (0..3).map(move |right| (left, right))).collect();
    for (direction, blocks) in [("ASC", [0, 1, 2]), ("DESC", [2, 1, 0])] {
        let sql = format!(
            "SELECT a.block, a.key_0 AS l, b.key_0 AS r \
             FROM changes.Ledger.Map a JOIN changes.Ledger.Map b ON a.block = b.block \
             WHERE a.block BETWEEN 0 AND 2 AND b.block BETWEEN 0 AND 2 \
             ORDER BY a.block {direction}"
        );
        let rows = merged(&session, &sql).await;
        let column = |index| rows.column(index).as_primitive::<UInt32Type>().values();
        assert_eq!(rows.num_rows(), 27);
        for (index, block) in blocks.into_iter().enumerate() {
            let group = index * 9..(index + 1) * 9;
            assert_eq!(&column(0)[group.clone()], &[block; 9]);
            let mut pairs: Vec<_> = group.map(|row| (column(1)[row], column(2)[row])).collect();
            pairs.sort_unstable();
            assert_eq!(pairs, expected);
        }
    }
}

/// A scan read from its end returns what a sort of the whole input returns. `@` makes the key an
/// expression, which no scan is ordered by.
#[tokio::test]
async fn a_scan_read_from_its_end_changes_no_row() {
    let (_scratch, store) = tests::genesis_store_at(3, 7);
    let mut session = tests::session(&store).await;
    *session.state_mut().config_mut() = session.state().config().clone().with_batch_size(4);
    let columns = "SELECT c.block, c.key_0, c.value, k.key_0, k.value FROM";
    let changes = "changes.Ledger.Map c";
    let some = "(SELECT * FROM Ledger.Map VERSION AS OF 2) k";
    let none = "(SELECT * FROM Ledger.Map WHERE value < 0) k";
    let rows = "SELECT block, key_0, value FROM changes.Ledger.Map";
    let turned = [
        format!("{columns} {changes} JOIN {some} ON k.key_0 = c.key_0"),
        format!("{columns} {changes} LEFT JOIN {some} ON k.key_0 = c.key_0"),
        format!("{columns} {some} RIGHT JOIN {changes} ON k.key_0 = c.key_0 AND k.value > c.value"),
        format!("{rows} c WHERE key_0 IN (SELECT key_0 FROM {some})"),
        format!("{rows} c WHERE NOT EXISTS (SELECT 1 FROM {some} WHERE k.key_0 = c.key_0)"),
        format!("{rows} c WHERE key_0 IN (SELECT key_0 FROM {some}) OR value > 9"),
        format!("{rows} c WHERE value > (SELECT min(value) FROM {some})"),
        format!("SELECT * FROM ({rows} UNION ALL {rows} WHERE key_0 = 1) c"),
        String::from(
            "SELECT c.block, c.key_0, c.value - lag(c.value) OVER (ORDER BY c.block@) AS w \
             FROM changes.Ledger.Map c WHERE c.key_0 = 1",
        ),
        String::from(
            "SELECT c.block, c.key_0, sum(c.value) OVER (ORDER BY c.block@ DESC) AS w \
             FROM changes.Ledger.Map c WHERE c.key_0 = 1",
        ),
        String::from(
            "SELECT b.block, c.key_0, c.value FROM blocks b \
             JOIN changes.Ledger.Map c ON b.block = c.block WHERE b.block % 3 <> 1 AND c.key_0 <> 1",
        ),
    ];
    let others = [
        format!("{columns} {changes} JOIN {none} ON k.key_0 = c.key_0"),
        format!("{columns} {changes} LEFT JOIN {none} ON k.key_0 = c.key_0"),
        format!(
            "WITH k AS (SELECT * FROM {some}) \
             {columns} {changes} JOIN k ON k.key_0 = c.key_0 JOIN k l ON l.key_0 = c.key_0"
        ),
        format!("{columns} {some} LEFT JOIN {changes} ON c.value = k.value - 3"),
        format!("{columns} {some} FULL JOIN {changes} ON c.value = k.value - 3"),
        format!("SELECT * FROM ({rows} UNION ALL SELECT 5, 9, 9) c"),
        format!("SELECT * FROM ({rows} ORDER BY block, key_0 LIMIT 5 OFFSET 1) c"),
        format!("{columns} ({rows} ORDER BY block, key_0 LIMIT 5) c JOIN {some} USING (key_0)"),
        String::from(
            "SELECT c.block, c.key_0, lag(c.value) OVER (ORDER BY c.block@ DESC, c.key_0) AS w \
             FROM changes.Ledger.Map c",
        ),
        String::from(
            "SELECT c.block, c.key_0, sum(c.value) OVER (ORDER BY c.block@, c.key_0) AS w \
             FROM changes.Ledger.Map c",
        ),
        String::from(
            "SELECT b.block, c.key_0, c.value FROM (SELECT * FROM blocks WHERE block > 4) b \
             RIGHT JOIN changes.Ledger.Map c ON b.block = c.block",
        ),
    ];
    for (index, select) in turned.iter().chain(&others).enumerate() {
        let key = if select.contains("b.block") { "b.block" } else { "c.block" };
        if index < turned.len() {
            let sql = format!("{select} ORDER BY {key} DESC LIMIT 4").replace('@', "");
            assert_eq!(tests::ordered_rows(&session, &sql).await.num_rows(), 4, "{sql}");
        }
        for direction in ["DESC", "DESC NULLS LAST", "ASC", "ASC NULLS FIRST"] {
            for limit in ["", "LIMIT 0", "LIMIT 4", "LIMIT 5 OFFSET 3", "LIMIT 100 OFFSET 7"] {
                let sql = format!("{select} ORDER BY {key}@ {direction}, 2, 3, 1 {limit}");
                let rows = tests::rows(&mut session, &sql.replace('@', "")).await;
                let expected = tests::rows(&mut session, &sql.replace('@', " + 0")).await;
                assert_eq!(rows, expected, "{sql}");
            }
        }
    }
}

/// A condition above an outer join reaches a scan only where it rejects the rows the join adds.
/// `@` makes a column an expression, which no scan takes.
#[tokio::test]
async fn a_condition_above_an_outer_join_changes_no_row() {
    let (_scratch, store) = tests::genesis_store_at(4, 5);
    let mut session = tests::session(&store).await;
    let columns = "SELECT l.key_0, l.value, r.key_0, r.value FROM Ledger.Map l";
    let right = "(SELECT * FROM Ledger.Map WHERE key_0 <> 1) r";
    let past = "Ledger.Map VERSION AS OF 2 r";
    let lateral = format!("SELECT * FROM {past} WHERE r.key_0 = l.key_0 AND r.key_0 < 3");
    let mut joins = vec![
        format!("{columns}, {right}"),
        format!("{columns} LEFT JOIN {right} ON true"),
        format!("{columns}, LATERAL ({lateral}) r"),
        format!("{columns} LEFT JOIN LATERAL ({lateral}) r ON true"),
        format!(
            "SELECT l.key_0, m.value, (SELECT max(value) FROM Ledger.Map), r.value \
             FROM Ledger.Map l JOIN LATERAL (SELECT r.value FROM {past} WHERE r.key_0 = l.key_0) m \
             ON true JOIN Ledger.Map r ON r.key_0 = l.key_0"
        ),
        format!(
            "SELECT l.key_0, l.value, r.key_0, r.value FROM (SELECT r.key_0, l.value \
             FROM Ledger.Map l LEFT JOIN {right} ON r.key_0 = l.key_0) l \
             LEFT JOIN {past} ON r.key_0 = l.key_0"
        ),
    ];
    for kind in ["", "LEFT", "RIGHT", "FULL"] {
        joins.push(format!("{columns} {kind} JOIN {right} ON r.key_0 = l.key_0"));
        joins
            .push(format!("{columns} {kind} JOIN {past} ON r.key_0 = l.key_0 + 1 AND l.key_0 > 0"));
    }
    for join in &joins {
        for condition in [
            "r.key_0@ = 2",
            "l.key_0@ = 1",
            "r.key_0@ = l.key_0@",
            "r.key_0@ IS NULL",
            "l.key_0@ IS NULL",
            "r.key_0@ IS NULL OR r.key_0@ = 2",
            "r.key_0@ = 2 OR l.key_0@ = 1",
            "NOT (r.key_0@ = 2)",
            "(r.key_0@ = 2) IS NOT TRUE",
            "r.key_0@ IS NOT DISTINCT FROM l.key_0@",
            "coalesce(r.key_0@, 2) = 2",
            "r.key_0@ IN (0, 2) AND l.key_0@ IS NOT NULL",
        ] {
            let sql = format!("{join} WHERE {condition} ORDER BY 1, 2, 3, 4");
            let rows = tests::rows(&mut session, &sql.replace('@', "")).await;
            let expected = tests::rows(&mut session, &sql.replace('@', " + 0")).await;
            assert_eq!(rows, expected, "{sql}");
        }
    }
}
