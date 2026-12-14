//! State and execution runtime intervals beside captured code selection and Arrow construction.
//! Both paths prepare all intervals, order them by context and start, and return one or all rows.
//! The corpus has its recorded code transitions; no additional upgrade is generated. Its store,
//! declaration owner and one-worker Tokio runtime are shared, outside the measured operations.
use std::sync::Arc;

use arrow::array::{FixedSizeBinaryBuilder, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{Store, code};
use sp_core::traits::CallContext;
use sp_runtime::generic::BlockId;

use crate::{memory, query, slice};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 8;

fn direct(store: &Arc<Store>, at: &Finalized, count: usize) -> RecordBatch {
    let pool = memory::pool();
    let budget = memory::budget(&pool);
    let last = at.header().number;
    let source = store.code_history(at, 0..=last, CallContext::Offchain, Some(&budget)).unwrap();
    let mut rows = vec![("execution", 0_u64, 1_u64, None)];
    let mut charges = Vec::new();
    for (name, context, shift, end) in [
        ("state", CallContext::Offchain, 0, last),
        ("execution", CallContext::Onchain, 1, last - 1),
    ] {
        let mut charge = source.charge().unwrap();
        let runs = code::prepare(
            source.sources().filter_map(|(range, source)| {
                let to = (*range.end()).min(end);
                if *range.start() <= to { Some((*range.start()..=to, source)) } else { None }
            }),
            context,
            &mut charge,
        )
        .unwrap();
        rows.extend(runs.iter().map(|code::Run { states: range, selection: selected }| {
            (
                name,
                u64::from(*range.start()) + shift,
                u64::from(*range.end()) + shift + 1,
                selected.as_ref().map(|selected| selected.code().hash()),
            )
        }));
        charges.push(charge);
    }
    rows.sort_unstable_by_key(|row| (row.0, row.1));
    rows.truncate(count);
    let output = MemoryConsumer::new("runtime intervals").register(&pool);
    output.try_grow(rows.len() * 128 + 1024).unwrap();
    let mut hashes = FixedSizeBinaryBuilder::with_capacity(rows.len(), 32);
    for (_, _, _, hash) in &rows {
        match hash {
            Some(hash) => hashes.append_value(hash).unwrap(),
            None => hashes.append_null(),
        }
    }
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("context", DataType::Utf8, false),
            Field::new("from_block", DataType::UInt64, false),
            Field::new("to_block", DataType::UInt64, false),
            Field::new("code_hash", DataType::FixedSizeBinary(32), true),
        ])),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(hashes.finish()),
        ],
    )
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
    for (place, block) in [
        ("head", last),
        ("open", open),
        ("closed", open - BLOCKS_PER_FILE),
        ("oldest", first + 1),
        ("first", first),
    ] {
        let at = store.finalized(Some(&BlockId::Number(block))).unwrap().unwrap();
        let total = direct(&store, &at, usize::MAX).num_rows();
        let mut counts = vec![1, total];
        counts.sort_unstable();
        counts.dedup();
        for count in counts {
            let sql = format!(
                "SELECT context, from_block, to_block, code_hash FROM runtime_history \
                 ORDER BY context, from_block LIMIT {count}"
            );
            let batches = answer(&at, &sql);
            let actual = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            let expected = direct(&store, &at, count);
            assert_eq!(actual.num_rows(), count);
            assert_eq!(actual.columns(), expected.columns());
            shukuzo_test_utils::bench::bench(
                &format!("answer {count} runtime history rows {place}"),
                ITERATIONS,
                || answer(&at, &sql),
            );
            shukuzo_test_utils::bench::bench(
                &format!("construct {count} code intervals in Arrow {place}"),
                ITERATIONS,
                || direct(&store, &at, count),
            );
        }
    }
}
