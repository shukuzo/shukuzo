//! The query engine's share of an answer, as a ladder on one input, `System.Account`, the largest
//! map the committed slice of recorded Finney blocks declares, in a store built from that slice:
//! `SELECT 1` and the relation's own rows from an in-memory Arrow table, each through `DataFusion`
//! alone with its default configuration, then the same statements over the store's relation at 1,
//! 100 and all of its rows.
//! Each statement is planned alone, and planned and read; reading is the difference.
use std::sync::Arc;

use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;

use crate::{query, recorded};

// reason: typed columns refuse a value written before the held history, as the slice's first
// state is, so the ladder reads the map's stored columns.
const SQL: &str = r#"SELECT key_0, value FROM "System"."Account""#;

pub(crate) fn run() {
    let (_built, head, owner) = recorded::whole();
    let runtime = &owner.runtime;
    let (schema, batches) = query::batches(&owner, &head, SQL);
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
    for (rows, limit) in [(1, " LIMIT 1"), (100, " LIMIT 100"), (recorded::ACCOUNTS, "")] {
        let (engine, sql) = (format!("SELECT * FROM account{limit}"), format!("{SQL}{limit}"));
        let name = format!("{rows} System.Account rows");
        shukuzo_test_utils::bench::bench(&format!("plan {name} in DataFusion"), 200, || {
            engine_plan(&engine)
        });
        shukuzo_test_utils::bench::bench(&format!("answer {name} in DataFusion"), 200, || {
            assert_eq!(engine_answer(&engine), rows);
        });
        shukuzo_test_utils::bench::bench(&format!("plan {name}"), 5, || {
            query::plan(&owner, &head, &sql)
        });
        shukuzo_test_utils::bench::bench(&format!("answer {name}"), 5, || {
            assert_eq!(query::rows(&owner, &head, &sql), rows);
        });
    }
}
