use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, Int64Array, RecordBatch, UInt32Array};
use arrow::compute::{SortColumn, SortOptions};
use datafusion::catalog::MemTable;
use datafusion::prelude::SessionContext;
use serde_json::json;
use shukuzo_core::merkle::Entry;

use crate::block;
use crate::history::tests::{self, runtimes};

#[tokio::test]
async fn kept_history_ordered_limits_match_full_scan() {
    let (_directory, store, _, _) = tests::store(16, None);
    let session = tests::session(&store, 64 << 20).await;
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let (_, table) = tests::table(
        &tests::statement(&session, [entry.clone()]),
        entry.clone(),
        4093..=4095,
        tests::fields(session.tables(), entry, 4093..=4095),
    )
    .unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    let full = context.sql("SELECT * FROM rows").await.unwrap();
    let reference = MemTable::try_new(
        Arc::new(full.schema().as_arrow().clone()),
        vec![full.collect().await.unwrap()],
    )
    .unwrap();
    let _ = context.register_table("reference", Arc::new(reference)).unwrap();
    for suffix in
        ["GROUP BY block ORDER BY block", "WHERE block >= 4094 GROUP BY block ORDER BY block DESC"]
    {
        assert_eq!(
            runtimes::collect(&context, &format!("SELECT block, count(*) FROM rows {suffix}"))
                .await,
            runtimes::collect(&context, &format!("SELECT block, count(*) FROM reference {suffix}"))
                .await
        );
    }
    for direction in ["ASC", "DESC"] {
        for count in [0, 1, 19, 200, 1000] {
            for predicate in [
                "block BETWEEN 4093 AND 4095",
                "block > 4093.5",
                "CAST(block AS DECIMAL(20,0)) < 4094.5",
                "CAST(block AS DECIMAL(76,66)) >= 4094.000000000000000000000000000000000000000000000000000000000000000001",
                "block = 4094 OR block = 4095",
            ] {
                let suffix = format!("WHERE {predicate} ORDER BY block {direction} LIMIT {count}");
                let actual =
                    runtimes::collect(&context, &format!("SELECT block FROM rows {suffix}")).await;
                let expected =
                    runtimes::collect(&context, &format!("SELECT block FROM reference {suffix}"))
                        .await;
                assert_eq!(actual, expected);
            }
        }
    }
    for (inner, outer) in [("ASC", "DESC"), ("DESC", "ASC")] {
        let sql = format!(
            "SELECT block FROM (SELECT block FROM rows ORDER BY block {inner} LIMIT 19 OFFSET 1) ORDER BY block {outer}"
        );
        let actual = runtimes::collect(&context, &sql).await;
        let expected =
            runtimes::collect(&context, &sql.replace("FROM rows", "FROM reference")).await;
        assert_eq!(actual, expected, "{sql}");
    }
    for direction in ["ASC", "DESC"] {
        let query = format!(
            "SELECT block FROM rows WHERE block BETWEEN 4093 AND 4095 ORDER BY block {direction} LIMIT 19"
        );
        let plan = context.sql(&query).await.unwrap().create_physical_plan().await.unwrap();
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        assert!(!text.contains("SortExec") && !text.contains("FilterExec"), "{text}");
    }
}

/// A sort above a limit orders the rows the limit kept: the outer order never selects rows from
/// the other end of history. An order whose first key is the block answers as an in-memory copy
/// of the same rows does, in either direction and under any limit.
#[tokio::test]
async fn kept_history_orders_the_rows_an_inner_limit_kept() {
    let (_directory, store, _, _) = tests::store(16, None);
    let session = tests::session(&store, 64 << 20).await;
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let (_, table) = tests::table(
        &tests::statement(&session, [entry.clone()]),
        entry.clone(),
        4093..=4095,
        tests::fields(session.tables(), entry, 4093..=4095),
    )
    .unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    let full = context.sql("SELECT * FROM rows").await.unwrap();
    let reference = MemTable::try_new(
        Arc::new(full.schema().as_arrow().clone()),
        vec![full.collect().await.unwrap()],
    )
    .unwrap();
    let _ = context.register_table("reference", Arc::new(reference)).unwrap();
    let mut statements = Vec::new();
    for inner in ["ASC", "DESC"] {
        for outer in ["ASC", "DESC"] {
            for limit in ["LIMIT 2", "LIMIT 2 OFFSET 0", "LIMIT 3 OFFSET 1"] {
                statements.push((
                    format!("SELECT block FROM rows ORDER BY block {inner} {limit}"),
                    Some(format!("block {outer}")),
                ));
                statements.push((
                    format!(
                        "SELECT block, suffix FROM rows ORDER BY block {inner}, suffix {outer} {limit}"
                    ),
                    Some(format!("block {outer}, suffix {inner}")),
                ));
                statements.push((
                    format!(
                        "SELECT block, suffix FROM rows ORDER BY block {inner}, suffix {outer} {limit}"
                    ),
                    Some(format!("block {inner}, suffix {outer}")),
                ));
            }
            for limit in ["", "LIMIT 0", "LIMIT 1", "LIMIT 5 OFFSET 2", "LIMIT 1000"] {
                statements.push((
                    format!(
                        "SELECT block, suffix FROM rows ORDER BY block {inner}, suffix {outer} {limit}"
                    ),
                    None,
                ));
                statements.push((
                    format!(
                        "SELECT block, suffix FROM rows WHERE block >= 4094 ORDER BY block {inner}, suffix {outer} {limit}"
                    ),
                    None,
                ));
            }
        }
    }
    for (sql, outer) in statements {
        let expected =
            runtimes::collect(&context, &sql.replace("FROM rows", "FROM reference")).await;
        let (sql, expected) = match outer {
            Some(order) => {
                let kept = MemTable::try_new(expected.schema(), vec![vec![expected]]).unwrap();
                let _ = context.register_table("kept", Arc::new(kept)).unwrap();
                let expected =
                    runtimes::collect(&context, &format!("SELECT * FROM kept ORDER BY {order}"))
                        .await;
                let _ = context.deregister_table("kept").unwrap();
                (format!("SELECT * FROM ({sql}) ORDER BY {order}"), expected)
            }
            None => (sql, expected),
        };
        assert_eq!(runtimes::collect(&context, &sql).await, expected, "{sql}");
    }
}

fn slice(batch: &RecordBatch, skip: usize, fetch: usize) -> RecordBatch {
    let skip = skip.min(batch.num_rows());
    batch.slice(skip, fetch.min(batch.num_rows() - skip))
}

async fn ordered_offsets(context: &SessionContext, table: &str, columns: [&str; 2]) {
    for direction in ["DESC", "ASC"] {
        for keys in [1, 2] {
            let projection = columns[..keys].join(", ");
            let input =
                runtimes::collect(context, &format!("SELECT {projection} FROM {table}")).await;
            let options = SortOptions { descending: direction == "DESC", nulls_first: false };
            let sort_columns = input
                .columns()
                .iter()
                .enumerate()
                .map(|(index, values)| SortColumn {
                    values: Arc::clone(values),
                    options: Some(SortOptions {
                        descending: options.descending ^ (index == 1),
                        ..options
                    }),
                })
                .collect::<Vec<_>>();
            let indices = arrow::compute::lexsort_to_indices(&sort_columns, None).unwrap();
            let sorted = arrow::compute::take_record_batch(&input, &indices).unwrap();
            let order = columns[..keys]
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    let direction = if options.descending ^ (index == 1) { "DESC" } else { "ASC" };
                    format!("{column} {direction} NULLS LAST")
                })
                .collect::<Vec<_>>()
                .join(", ");
            for fetch in [3, 1, 0, 1000] {
                for skip in [1, 0, 3, 4] {
                    let inner = format!(
                        "SELECT {projection} FROM {table} ORDER BY {order} LIMIT {fetch} OFFSET {skip}"
                    );
                    let expected = slice(&sorted, skip, fetch);
                    for sql in [
                        format!("SELECT * FROM ({inner}) ORDER BY {order}"),
                        format!("WITH kept AS ({inner}) SELECT * FROM kept ORDER BY {order}"),
                        format!(
                            "SELECT * FROM (SELECT * FROM ({inner}) ORDER BY {order}) ORDER BY {order}"
                        ),
                    ] {
                        assert_eq!(runtimes::collect(context, &sql).await, expected, "{sql}");
                    }
                    let sql = format!(
                        "SELECT * FROM (SELECT * FROM ({inner}) ORDER BY {order} LIMIT 2 OFFSET 1) ORDER BY {order}"
                    );
                    assert_eq!(
                        runtimes::collect(context, &sql).await,
                        slice(&expected, 1, 2),
                        "{sql}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn offsets_over_memory_match_sorted_slices() {
    let (_directory, store, _, _) = tests::store(0, None);
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    let block: ArrayRef = Arc::new(UInt32Array::from(vec![4, 1, 9, 2, 10, 6, 8, 3, 5, 7]));
    let suffix: ArrayRef = Arc::new(UInt32Array::from(vec![1, 2, 3, 1, 2, 3, 1, 2, 3, 1]));
    let batch = RecordBatch::try_from_iter([("block", block), ("suffix", suffix)]).unwrap();
    for partitions in [1, 3] {
        let batches = (0..partitions)
            .map(|index| {
                let start = index * batch.num_rows() / partitions;
                let end = (index + 1) * batch.num_rows() / partitions;
                vec![batch.slice(start, end - start)]
            })
            .collect();
        let table = MemTable::try_new(batch.schema(), batches).unwrap();
        let _ = context.register_table("t", Arc::new(table)).unwrap();
        if partitions == 1 {
            let plan = context
                .sql("SELECT * FROM (SELECT block FROM t ORDER BY block DESC LIMIT 3 OFFSET 1) ORDER BY block DESC")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text =
                datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
            assert!(text.contains("GlobalLimitExec: skip=1, fetch=3"), "{text}");
            assert!(text.contains("TopK(fetch=4)"), "{text}");
            assert_eq!(text.matches("SortExec").count(), 1, "{text}");
        }
        ordered_offsets(&context, "t", ["block", "suffix"]).await;
        for sql in [
            "SELECT * FROM (SELECT block FROM t ORDER BY block LIMIT 10) WHERE block > 5 ORDER BY block LIMIT 3",
            "SELECT * FROM (SELECT l.block FROM t l JOIN t r ON l.block = r.block ORDER BY l.block LIMIT 3 OFFSET 5) ORDER BY block",
            "SELECT * FROM (SELECT block FROM t GROUP BY block ORDER BY block LIMIT 3 OFFSET 5) ORDER BY block",
            "SELECT x FROM (SELECT block AS x FROM t ORDER BY x LIMIT 3 OFFSET 5) ORDER BY x",
        ] {
            let actual = runtimes::collect(&context, sql).await;
            let expected = RecordBatch::try_new(
                actual.schema(),
                vec![Arc::new(UInt32Array::from(vec![6, 7, 8]))],
            )
            .unwrap();
            assert_eq!(actual, expected, "{sql}");
        }
        let sql = "SELECT block, count(*) AS n, sum(block) AS total FROM (SELECT block FROM t UNION ALL SELECT block FROM t ORDER BY block LIMIT 20) GROUP BY block ORDER BY block LIMIT 3";
        let actual = runtimes::collect(&context, sql).await;
        let expected = RecordBatch::try_new(
            actual.schema(),
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![2; 3])),
                Arc::new(
                    Decimal128Array::from(vec![2, 4, 6]).with_precision_and_scale(38, 0).unwrap(),
                ),
            ],
        )
        .unwrap();
        assert_eq!(actual, expected, "{sql}");
        let _ = context.deregister_table("t").unwrap();
    }
}

#[tokio::test]
async fn offsets_over_history_match_sorted_slices() {
    let (_directory, store, _, _) = tests::store(16, None);
    let session = tests::session(&store, 64 << 20).await;
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let (_, table) = tests::table(
        &tests::statement(&session, [entry.clone()]),
        entry.clone(),
        4093..=4095,
        tests::fields(session.tables(), entry, 4093..=4095),
    )
    .unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("t", Arc::new(table)).unwrap();
    ordered_offsets(&context, "t", ["block", "suffix"]).await;
}

#[tokio::test]
async fn offsets_over_blocks_match_sorted_slices() {
    let states =
        vec![
            BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
            6
        ];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let session = tests::session(&store, 64 << 20).await;
    let table = block::table(&tests::prepared(&store, &session.tables().head), 0..=5).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("t", Arc::new(table)).unwrap();
    ordered_offsets(&context, "t", ["block", "hash"]).await;
}
