//! Runtime inventory projections beside direct code-blob capture, version/metadata lookup and
//! Arrow construction on the same hashes. One and all recorded runtimes are selected in hash
//! order at each kept head. The recorded slice, declaration owner and one-worker Tokio runtime
//! are built once; blob reading remains inside every call, including hash-only projections.
use crate::{memory, query, slice};

use arrow::array::{
    ArrayRef, BinaryBuilder, FixedSizeBinaryBuilder, RecordBatch, StringBuilder, UInt8Builder,
    UInt32Builder,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use shukuzo_test_utils::bench::bench;
use sp_runtime::generic::BlockId;
use std::sync::Arc;

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 8;

fn capture(
    store: &Arc<Store>,
    at: &Finalized,
    budget: &Arc<shukuzo_core::memory::Budget>,
) -> Arc<shukuzo_store::code::Capture> {
    Arc::new(
        store
            .code_history(
                at,
                0..=at.header().number,
                sp_core::traits::CallContext::Offchain,
                Some(budget),
            )
            .unwrap(),
    )
}

fn direct(store: &Arc<Store>, at: &Finalized, count: usize, selection: &str) -> RecordBatch {
    let pool = memory::pool();
    let budget = memory::budget(&pool);
    let captured = capture(store, at, &budget);
    let blobs: Vec<_> =
        captured.blobs(&budget).unwrap().take(count).collect::<Result<_, _>>().unwrap();
    let output = MemoryConsumer::new("runtime columns").register(&pool);
    output
        .try_grow(blobs.iter().map(|blob| blob.bytes().len()).sum::<usize>() + count * 256 + 1024)
        .unwrap();
    let mut hashes = FixedSizeBinaryBuilder::with_capacity(count, 32);
    for blob in &blobs {
        let hash = blob.hash();
        hashes.append_value(hash).unwrap();
    }
    let mut fields = vec![Field::new("code_hash", DataType::FixedSizeBinary(32), false)];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(hashes.finish())];
    if selection == "blobs" {
        let bytes = blobs.iter().map(|blob| blob.bytes().len()).sum();
        let mut codes = BinaryBuilder::with_capacity(count, bytes);
        for blob in &blobs {
            let bytes = blob.bytes();
            codes.append_value(bytes);
        }
        fields.push(Field::new("code", DataType::Binary, false));
        columns.push(Arc::new(codes.finish()));
    }
    if selection == "versions" {
        let mut specifications = UInt32Builder::with_capacity(count);
        let mut names = StringBuilder::with_capacity(count, 0);
        let mut systems = UInt8Builder::with_capacity(count);
        for blob in &blobs {
            let hash = blob.hash();
            let version = store.runtime_version(hash).unwrap();
            specifications.append_value(version.spec_version);
            names.append_value(version.spec_name.as_ref());
            systems.append_value(version.system_version);
        }
        fields.extend([
            Field::new("spec_version", DataType::UInt32, false),
            Field::new("spec_name", DataType::Utf8, false),
            Field::new("system_version", DataType::UInt8, false),
        ]);
        let specifications: ArrayRef = Arc::new(specifications.finish());
        columns.extend([specifications, Arc::new(names.finish()), Arc::new(systems.finish())]);
    }
    if selection == "metadata" {
        let mut identities = FixedSizeBinaryBuilder::with_capacity(count, 32);
        for blob in &blobs {
            let hash = blob.hash();
            identities.append_value(store.metadata_identity(hash).unwrap()).unwrap();
        }
        fields.push(Field::new("metadata_identity", DataType::FixedSizeBinary(32), true));
        columns.push(Arc::new(identities.finish()));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

pub(crate) fn run() {
    let built = slice::build(BLOCKS_PER_FILE, &crate::RANDOMNESS);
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
        let total = captured.blobs(&budget).unwrap().map(Result::unwrap).count();
        let mut counts = vec![1, total];
        counts.sort_unstable();
        counts.dedup();
        for count in counts {
            for (selection, columns) in [
                ("hashes", "code_hash"),
                ("blobs", "code_hash, code"),
                ("versions", "code_hash, spec_version, spec_name, system_version"),
                ("metadata", "code_hash, metadata_identity"),
            ] {
                let sql =
                    format!("SELECT {columns} FROM runtimes ORDER BY code_hash LIMIT {count}");
                let batches = answer(&at, &sql);
                let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
                let expected = direct(&store, &at, count, selection);
                assert_eq!(actual.num_rows(), count);
                assert_eq!(actual.columns(), expected.columns());
                bench(
                    &format!("answer {count} runtimes selecting {selection} {place}"),
                    ITERATIONS,
                    || answer(&at, &sql),
                );
                bench(
                    &format!("materialize {count} code blobs as {selection} {place}"),
                    ITERATIONS,
                    || direct(&store, &at, count, selection),
                );
            }
        }
    }
}
