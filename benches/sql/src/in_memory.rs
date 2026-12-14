//! The query engine's share of an answer, as a ladder on one input, `System.Account`, the largest
//! map the committed slice of recorded Finney blocks declares, in a store built from that slice:
//! `SELECT 1` and the relation's own rows from an in-memory Arrow table, each through `DataFusion`
//! alone with its default configuration, then the same statements over the store's relation at 1,
//! 100 and all of its rows.
//! Each statement is planned alone, to its stream, and planned and read; reading is the
//! difference. A session over the store starts at the head from the one owner of its
//! declarations.
use std::sync::Arc;

use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use shukuzo_sql::session::Head;

use crate::{query, slice};

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;
// reason: typed columns refuse a value written before the held history, as the slice's first
// state is, so the ladder reads the map's stored columns.
const SQL: &str = r#"SELECT key_0, hashed, value FROM "System"."Account""#;

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE);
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
    let reader = plan(SQL);
    let schema = reader.schema();
    let batches = query::collect(&runtime, reader);
    let context = SessionContext::new();
    let _ = context
        .register_table("account", Arc::new(MemTable::try_new(schema, vec![batches]).unwrap()))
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
    shukuzo_test_utils::bench::bench("plan SELECT 1 in DataFusion", 200, || {
        engine_plan("SELECT 1")
    });
    shukuzo_test_utils::bench::bench("answer SELECT 1 in DataFusion", 200, || {
        assert_eq!(engine_answer("SELECT 1"), 1);
    });
    for (rows, limit) in [(1, " LIMIT 1"), (100, " LIMIT 100"), (crate::ACCOUNTS, "")] {
        let (engine, sql) = (format!("SELECT * FROM account{limit}"), format!("{SQL}{limit}"));
        let name = format!("{rows} System.Account rows");
        shukuzo_test_utils::bench::bench(&format!("plan {name} in DataFusion"), 200, || {
            engine_plan(&engine)
        });
        shukuzo_test_utils::bench::bench(&format!("answer {name} in DataFusion"), 200, || {
            assert_eq!(engine_answer(&engine), rows);
        });
        shukuzo_test_utils::bench::bench(&format!("plan {name}"), 5, || plan(&sql));
        shukuzo_test_utils::bench::bench(&format!("answer {name}"), 5, || {
            assert_eq!(answer(&sql), rows);
        });
    }
}
