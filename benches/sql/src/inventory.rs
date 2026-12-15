//! Compare the SQL runtime runs with code identities read directly at each captured state.
//! The slice, declaration owner and one-worker Tokio runtime are built once.
use std::sync::Arc;

use arrow::array::{
    ArrayRef, FixedSizeBinaryBuilder, RecordBatch, StringBuilder, UInt32Array, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{Store, code};
use sp_runtime::generic::BlockId;

use crate::{memory, query, slice};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 8;

fn capture(
    store: &Arc<Store>,
    at: &Finalized,
    budget: &Arc<shukuzo_core::memory::Budget>,
) -> Arc<code::Capture> {
    let view = store.read_view();
    Arc::new(
        view.code_history(
            at,
            view.starting_state().unwrap()..=at.header().number,
            sp_core::traits::CallContext::Offchain,
            Some(budget),
        )
        .unwrap(),
    )
}

fn runs(captured: &code::Capture, last: u32) -> Vec<(u32, u32, [u8; 32])> {
    let mut runs = Vec::new();
    for run in code::typing(captured.sources(), &(0..=last)) {
        let hash = run.value.unwrap().identity().unwrap().unwrap().hash;
        if let Some((_, end, previous)) = runs.last_mut()
            && *previous == hash
        {
            *end = *run.blocks.end();
        } else {
            runs.push((*run.blocks.start(), *run.blocks.end(), hash));
        }
    }
    runs
}

fn direct(store: &Arc<Store>, at: &Finalized, count: usize, selection: &str) -> RecordBatch {
    let pool = memory::pool();
    let budget = memory::budget(&pool);
    let captured = capture(store, at, &budget);
    let mut held = runs(&captured, at.header().number);
    held.truncate(count);
    let output = MemoryConsumer::new("runtime columns").register(&pool);
    output.try_grow(count * 256 + 1024).unwrap();
    let mut hashes = FixedSizeBinaryBuilder::with_capacity(count, 32);
    for (_, _, hash) in &held {
        hashes.append_value(hash).unwrap();
    }
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    if selection == "bounds" {
        fields.extend([
            Field::new("first_block", DataType::UInt32, false),
            Field::new("last_block", DataType::UInt32, false),
        ]);
        columns.push(Arc::new(UInt32Array::from_iter_values(held.iter().map(|row| row.0))));
        columns.push(Arc::new(UInt32Array::from_iter_values(held.iter().map(|row| row.1))));
    }
    fields.push(Field::new("code_hash", DataType::FixedSizeBinary(32), false));
    columns.push(Arc::new(hashes.finish()));
    if selection == "versions" {
        let mut specifications = UInt32Builder::with_capacity(count);
        let mut names = StringBuilder::with_capacity(count, 0);
        for (_, _, hash) in &held {
            let version = store.runtime_version(hash).unwrap();
            specifications.append_value(version.spec_version);
            names.append_value(version.spec_name.as_ref());
        }
        fields.extend([
            Field::new("spec_version", DataType::UInt32, false),
            Field::new("spec_name", DataType::Utf8, false),
        ]);
        let specifications: ArrayRef = Arc::new(specifications.finish());
        columns.extend([specifications, Arc::new(names.finish())]);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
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
        let budget = memory::budget(&memory::pool());
        let captured = capture(&store, &at, &budget);
        let total = runs(&captured, block).len();
        let mut counts = vec![1, total.max(1)];
        counts.sort_unstable();
        counts.dedup();
        for count in counts {
            for (selection, columns) in [
                ("hashes", "code_hash"),
                ("bounds", "first_block, last_block, code_hash"),
                ("versions", "code_hash, spec_version, spec_name"),
            ] {
                let sql =
                    format!("SELECT {columns} FROM runtimes ORDER BY first_block LIMIT {count}");
                let batches = answer(&at, &sql);
                let expected = direct(&store, &at, count, selection);
                let actual = arrow::compute::concat_batches(&expected.schema(), &batches).unwrap();
                assert_eq!(actual.num_rows(), count.min(total));
                assert_eq!(actual.columns(), expected.columns());
                shukuzo_test_utils::bench::bench(
                    &format!("answer {count} runtimes selecting {selection} {place}"),
                    ITERATIONS,
                    || answer(&at, &sql),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("materialize {count} runtime runs as {selection} {place}"),
                    ITERATIONS,
                    || direct(&store, &at, count, selection),
                );
            }
        }
    }
}
