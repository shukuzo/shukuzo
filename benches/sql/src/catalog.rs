//! The accepted chain's immutable row beside direct chain getters, Arrow construction and the
//! same query over a `DataFusion` `MemTable`. SQL runs at every kept head; the direct floor is shared
//! because these chain facts have no block position or row-count series. Set-up builds the
//! recorded slice, declaration owner, `DataFusion` template and one-worker Tokio runtime once.
//! The engine template keeps the upstream scalar functions SQL's information schema declares.
use std::sync::Arc;

use arrow::array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, StringArray, UInt16Array};
use datafusion::datasource::MemTable;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionConfig;
use shukuzo_sql::session::Head;
use shukuzo_store::chain::Chain;
use shukuzo_store::finality::Finalized;
use sp_runtime::generic::BlockId;

use crate::{functions, query, slice};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 16;

fn row(chain: &Chain) -> RecordBatch {
    let genesis = chain.genesis().hash();
    let genesis_hash: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter(core::iter::once(genesis.as_bytes())).unwrap(),
    );
    RecordBatch::try_from_iter_with_nullable([
        ("genesis_hash", genesis_hash, false),
        ("name", Arc::new(StringArray::from(vec![chain.name()])), false),
        (
            "ss58_format",
            Arc::new(UInt16Array::from(vec![chain.ss58_format().map(u16::from)])),
            true,
        ),
        ("fork_id", Arc::new(StringArray::from(vec![chain.fork_id()])), true),
    ])
    .unwrap()
}

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    let last = head.header().number;
    let first = shukuzo_test_support::slice::slice().first.0.number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    let owner = Head::new(Arc::clone(&store));
    let runtime = query::runtime();
    let answer = |at: &Finalized, sql: &str| query::answer(&runtime, &owner, at, sql);
    let enabled = functions::names(&answer(&head, functions::SQL));
    let mut template = SessionStateBuilder::new_with_default_features()
        .with_config(SessionConfig::new().with_information_schema(false));
    functions::retain(&mut template, &enabled);
    let engine =
        || functions::context(|| template.clone().with_session_id(format!("{:x}", head.hash())));
    functions::assert_matching(&engine(), &enabled);
    let direct = |sql: &str| {
        let context = engine();
        let batch = row(store.chain());
        let _ = context
            .register_table(
                "chains",
                Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        runtime.block_on(async { context.sql(sql).await.unwrap().collect().await.unwrap() })
    };
    shukuzo_test_utils::bench::bench("construct the accepted chain row", ITERATIONS, || {
        row(store.chain())
    });
    for (selection, sql) in
        [("genesis", "SELECT genesis_hash FROM chains"), ("identity", "SELECT * FROM chains")]
    {
        let expected = direct(sql);
        let expected = arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap();
        assert_eq!(expected.num_rows(), 1);
        shukuzo_test_utils::bench::bench(
            &format!("answer chain {selection} from a MemTable"),
            ITERATIONS,
            || direct(sql),
        );
        for (place, block) in [
            ("head", last),
            ("open", open),
            ("closed", open - BLOCKS_PER_FILE),
            ("oldest", first + 1),
            ("first", first),
        ] {
            let at = store.finalized(Some(&BlockId::Number(block))).unwrap().unwrap();
            let batches = answer(&at, sql);
            let actual = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(actual.num_rows(), 1);
            assert_eq!(actual.columns(), expected.columns());
            shukuzo_test_utils::bench::bench(
                &format!("answer chain {selection} {place}"),
                ITERATIONS,
                || answer(&at, sql),
            );
        }
    }
}
