//! The query engine's share of an answer, as a ladder on one input, the raw `state` relation of a
//! store built from the committed slice of recorded Finney blocks: `SELECT 1` and the relation's
//! own rows from an in-memory Arrow table, each through `DataFusion` alone with its default
//! configuration, then the same statements over the store's relation at 1, 100 and 10,000 rows.
//! Each statement is planned alone, to its stream, and planned and read; reading is the
//! difference. A session over the store starts at the head from the one owner of its
//! declarations.
use crate::{query, slice};

use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use shukuzo_sql::session::Head;
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE, &crate::RANDOMNESS);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    // reason: a session's stream runs the partitions DataFusion spawns on the runtime's worker
    // while the calling thread reads its batches, so the runtime keeps one worker of its own.
    let runtime = query::runtime();
    // reason: the node holds one owner of the head's declarations for every statement it serves.
    let owner = Head::new(Arc::clone(&store));
    let plan = |sql: &str| query::plan(&runtime, &owner, &head, sql);
    let answer = |sql: &str| {
        let reader = plan(sql);
        query::rows(&runtime, reader)
    };
    let reader = plan("SELECT * FROM state LIMIT 10000");
    let schema = reader.schema();
    let batches = query::collect(&runtime, reader);
    let context = SessionContext::new();
    let _ = context
        .register_table("state", Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()))
        .unwrap();
    let engine_plan = |sql: &str| {
        runtime.block_on(async {
            context.sql(sql).await.unwrap().create_physical_plan().await.unwrap()
        })
    };
    let engine_answer = |sql: &str| {
        runtime
            .block_on(async { context.sql(sql).await.unwrap().collect().await.unwrap() })
            .iter()
            .map(arrow::array::RecordBatch::num_rows)
            .sum::<usize>()
    };
    bench("plan SELECT 1 in DataFusion", 200, || engine_plan("SELECT 1"));
    bench("answer SELECT 1 in DataFusion", 200, || {
        assert_eq!(engine_answer("SELECT 1"), 1);
    });
    for (rows, limit) in [(1, "1"), (100, "100"), (10_000, "10,000")] {
        let sql = format!("SELECT * FROM state LIMIT {rows}");
        bench(&format!("plan state LIMIT {limit} in DataFusion"), 200, || engine_plan(&sql));
        bench(&format!("answer state LIMIT {limit} in DataFusion"), 200, || {
            assert_eq!(engine_answer(&sql), rows);
        });
        bench(&format!("plan state LIMIT {limit}"), 5, || plan(&sql));
        bench(&format!("answer state LIMIT {limit}"), 5, || {
            assert_eq!(answer(&sql), rows);
        });
    }
}
