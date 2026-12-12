//! Main and default-child raw state intervals beside native versions and an independent fold.
//! SDK snapshots define half-open endpoints, deletions and literal empty values independently.
//! Bounds 32/48/64 select completed intervals, without truncating unfinished ones. Stores with
//! 1/16/256 selected keys retain identical head, versions and answers across closing. Importing,
//! declarations, expected snapshots and one Tokio worker are outside each measured operation.
use crate::{memory, mutations, query, small};

use arrow::array::{ArrayRef, BinaryBuilder, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_test_utils::bench::bench;
use std::collections::BTreeMap;
use std::sync::Arc;

const ITERATIONS: u32 = 8;
type Interval = (Vec<u8>, u64, u64, Option<Vec<u8>>);

fn batch(trie: &[u8], rows: &[Interval]) -> RecordBatch {
    let mut tries = BinaryBuilder::new();
    let mut keys = BinaryBuilder::new();
    let mut values = BinaryBuilder::new();
    for (key, _, _, value) in rows {
        tries.append_value(trie);
        keys.append_value(key);
        values.append_option(value.as_deref());
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(tries.finish()),
        Arc::new(keys.finish()),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.1))),
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.2))),
        Arc::new(values.finish()),
    ];
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("child_trie_key", DataType::Binary, false),
            Field::new("key", DataType::Binary, false),
            Field::new("from_block", DataType::UInt64, true),
            Field::new("to_block", DataType::UInt64, true),
            Field::new("value", DataType::Binary, true),
        ])),
        columns,
    )
    .unwrap()
}

fn expected(built: &mutations::Built, until: u32) -> RecordBatch {
    let mut rows = Vec::new();
    for key in built.states[0].keys().filter(|key| key.starts_with(&built.prefix)) {
        let mut start = 0;
        let mut value = built.states[0].get(key).cloned();
        for (block, state) in
            built.states.iter().enumerate().take(mutations::LAST as usize + 1).skip(1)
        {
            let next = state.get(key).cloned();
            if next != value {
                if block as u32 <= until {
                    rows.push((key.clone(), start, block as u64, value));
                }
                start = block as u64;
                value = next;
            }
        }
        if until > mutations::LAST {
            rows.push((key.clone(), start, u64::from(mutations::LAST) + 1, value));
        }
    }
    batch(&built.trie, &rows)
}

fn direct(built: &mutations::Built, head: &Finalized, until: u32) -> RecordBatch {
    let pool = memory::pool();
    let (native, _reading) = built.versions(head, until.min(mutations::LAST), &pool);
    let working = MemoryConsumer::new("raw interval fold").register(&pool);
    working.try_grow(native.iter().map(|row| row.capacity() + 192).sum()).unwrap();
    let mut versions = BTreeMap::<Vec<u8>, BTreeMap<u32, Option<Vec<u8>>>>::new();
    for row in &native {
        let value = shukuzo_store::file::storage(row.payload())
            .unwrap()
            .map(|shukuzo_core::merkle::StorageBytes { hashed: _, bytes }| bytes.to_vec());
        assert!(versions.entry(row.key().to_vec()).or_default().insert(row.block, value).is_none());
    }
    let mut rows = Vec::new();
    for (key, values) in versions {
        let mut runs: Vec<(u32, Option<Vec<u8>>)> = Vec::new();
        for (block, value) in values {
            if runs.last().is_none_or(|(_, previous)| *previous != value) {
                runs.push((block, value));
            }
        }
        for pair in runs.windows(2) {
            if pair[1].0 <= until {
                rows.push((
                    key.clone(),
                    u64::from(pair[0].0),
                    u64::from(pair[1].0),
                    pair[0].1.clone(),
                ));
            }
        }
        if until > mutations::LAST {
            let (start, value) = runs.pop().unwrap();
            rows.push((key, u64::from(start), u64::from(mutations::LAST) + 1, value));
        }
    }
    working
        .try_grow(
            rows.iter()
                .map(|row| {
                    let value = match &row.3 {
                        Some(value) => value.len(),
                        None => 0,
                    };
                    row.0.len() + value + 128
                })
                .sum(),
        )
        .unwrap();
    batch(&built.trie, &rows)
}

pub(crate) fn run() {
    let runtime = query::runtime();
    for child in [false, true] {
        for keys in [1, 16, 256] {
            let built = mutations::build(keys, child);
            let head = built.store.finalized(None).unwrap().unwrap();
            assert_eq!(head.header().number, mutations::LAST);
            let range = built.store.unclosed().unwrap().unwrap();
            assert_eq!(range, 32..=mutations::LAST);
            let complete = built.verify(&head);
            let owner = Head::new(Arc::clone(&built.store));
            let answer = |sql: &str| query::batch(&runtime, &owner, &head, sql);
            let trie = if child { "child" } else { "main" };
            let mut upper = built.prefix.clone();
            upper.push(0xFF);
            let run = |place: &str| {
                assert_eq!(built.store.head(), Some((mutations::LAST, head.hash())));
                assert_eq!(built.verify(&head), complete);
                for until in [32, 48, mutations::LAST + 1] {
                    let sql = format!(
                        "SELECT child_trie_key, key, from_block, to_block, value FROM state WHERE child_trie_key = X'{}' AND key >= X'{}' AND key < X'{}' AND to_block <= {until} ORDER BY key, from_block",
                        hex::encode(&built.trie),
                        hex::encode(&built.prefix),
                        hex::encode(&upper)
                    );
                    let expected = expected(&built, until);
                    assert!(expected.num_rows() > 0);
                    for actual in [answer(&sql), direct(&built, &head, until)] {
                        assert_eq!(actual.schema().fields(), expected.schema().fields());
                        assert_eq!(actual.num_rows(), expected.num_rows());
                        assert_eq!(actual.columns(), expected.columns());
                    }
                    bench(
                        &format!("answer {trie} intervals for {keys} keys through {until} {place}"),
                        ITERATIONS,
                        || answer(&sql),
                    );
                    bench(
                        &format!(
                            "fold native {trie} versions of {keys} keys through {until} {place}"
                        ),
                        ITERATIONS,
                        || direct(&built, &head, until),
                    );
                }
            };
            small::places(&built.store, range, run);
        }
    }
}
