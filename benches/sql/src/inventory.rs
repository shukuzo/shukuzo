//! Compare the SQL runtime runs with code identities read directly at each captured state.
//! The slice and declaration owner are built once.
use std::sync::Arc;

use arrow::array::{
    ArrayRef, FixedSizeBinaryBuilder, RecordBatch, StringBuilder, UInt32Array, UInt32Builder,
};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{Store, code};
use sp_runtime::generic::BlockId;

use crate::{memory, query, recorded};

const ITERATIONS: u32 = 8;

fn runs(
    store: &Arc<Store>,
    at: &Finalized,
    charge: &mut shukuzo_core::memory::Charge,
) -> Vec<code::declared::Execution> {
    let view = store.read_view();
    let start = view.starting_state().unwrap();
    let head = at.header().number;
    let captured = view
        .code_history(at, start..=head, sp_core::traits::CallContext::Offchain, charge.budget())
        .unwrap();
    code::declared::executed_codes(&view, &captured, &(start + 1..=head), charge).unwrap()
}

fn direct(store: &Arc<Store>, at: &Finalized, count: usize, selection: &str) -> RecordBatch {
    let pool = memory::pool();
    let budget = memory::budget("captured sources", &pool);
    let mut charge = budget.charge(0).unwrap();
    let mut held = runs(store, at, &mut charge);
    held.truncate(count);
    let output = MemoryConsumer::new("runtime columns").register(&pool);
    output.try_grow(count * 256 + 1024).unwrap();
    let mut hashes = FixedSizeBinaryBuilder::with_capacity(count, 32);
    for run in &held {
        hashes.append_value(run.hash).unwrap();
    }
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    if selection == "bounds" {
        fields.extend([
            Field::new("first_block", DataType::UInt32, false),
            Field::new("last_block", DataType::UInt32, false),
        ]);
        columns.push(Arc::new(UInt32Array::from_iter_values(
            held.iter().map(|row| *row.blocks.start()),
        )));
        columns.push(Arc::new(UInt32Array::from_iter_values(
            held.iter().map(|row| *row.blocks.end()),
        )));
    }
    fields.push(Field::new("code_hash", DataType::FixedSizeBinary(32), false));
    columns.push(Arc::new(hashes.finish()));
    if selection == "versions" {
        let mut specifications = UInt32Builder::with_capacity(count);
        let mut names = StringBuilder::with_capacity(count, 0);
        for run in &held {
            let version = store.runtime_version(&run.hash).unwrap();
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
    let (built, head, owner) = recorded::whole();
    let store = built.store;
    let answer = |at: &Finalized, sql: &str| query::batch(&owner, at, sql);
    for (place, block) in recorded::places(&head) {
        let at = store.finalized(Some(&BlockId::Number(block))).unwrap().unwrap();
        let budget = memory::budget("captured sources", &memory::pool());
        let total = runs(&store, &at, &mut budget.charge(0).unwrap()).len();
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
                let expected = direct(&store, &at, count, selection);
                assert_eq!(answer(&at, &sql).columns(), expected.columns());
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
