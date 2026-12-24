//! The accepted chain's immutable row beside direct chain getters, Arrow construction and the
//! same query over a `DataFusion` `MemTable`. These chain facts have no block position or
//! row-count series.
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, StringArray, UInt8Array, UInt16Array};
use datafusion::datasource::MemTable;
use shukuzo_store::chain::Chain;

use crate::{engine, query, recorded};

const ITERATIONS: u32 = 16;

fn row(chain: &Chain) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(vec![chain.id()]));
    RecordBatch::try_from_iter_with_nullable([
        ("id", id, false),
        ("name", Arc::new(StringArray::from(vec![chain.name()])), false),
        (
            "ss58_format",
            Arc::new(UInt16Array::from(vec![chain.ss58_format().map(u16::from)])),
            true,
        ),
        ("token_symbol", Arc::new(StringArray::from(vec![chain.token_symbol()])), true),
        ("token_decimals", Arc::new(UInt8Array::from(vec![chain.token_decimals()])), true),
    ])
    .unwrap()
}

pub(crate) fn run() {
    let (built, head, owner) = recorded::whole();
    let store = built.store;
    let engine = engine::sessions();
    let direct = |sql: &str| {
        let context = engine();
        let batch = row(store.chain());
        let _ = context
            .register_table(
                "chains",
                Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        owner.runtime.block_on(async { context.sql(sql).await.unwrap().collect().await.unwrap() })
    };
    shukuzo_test_utils::bench::bench("construct the accepted chain row", ITERATIONS, || {
        row(store.chain())
    });
    for (selection, sql) in [("id", "SELECT id FROM chains"), ("identity", "SELECT * FROM chains")]
    {
        let answer = || query::answer(&owner, &head, sql);
        assert_eq!(answer()[0].columns(), direct(sql)[0].columns());
        shukuzo_test_utils::bench::bench(
            &format!("answer chain {selection} from a MemTable"),
            ITERATIONS,
            || direct(sql),
        );
        shukuzo_test_utils::bench::bench(&format!("answer chain {selection}"), ITERATIONS, answer);
    }
}
