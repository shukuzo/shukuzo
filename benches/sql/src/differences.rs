//! Main/default-child storage differences beside native change scans and predecessor values.
//! Independent SDK endpoint maps define the rows, including deletions and literal empty bytes.
//! Spans 1/8/32 change every selected endpoint; span 3 also excludes touched keys absent at both
//! endpoints. Captured heads, keys, complete native versions and answers are fixed across closing.
//! Each operation captures, scans, resolves values and builds ordered Arrow output under a fresh
//! 64 MiB pool. Importing, declarations, SDK snapshots and one Tokio worker are outside counts.
use crate::{memory, mutations, query, small};

use arrow::array::{ArrayRef, BinaryBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use core::ops::ControlFlow;
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_store::{SeedableRandomState, file};
use shukuzo_test_utils::bench::bench;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

const ITERATIONS: u32 = 8;
type Difference = (Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

struct Candidate {
    block: u32,
    value: Option<Vec<u8>>,
    previous: Option<Option<Vec<u8>>>,
}

fn batch(trie: &[u8], rows: &[Difference]) -> RecordBatch {
    let mut tries = BinaryBuilder::new();
    let mut keys = BinaryBuilder::new();
    let mut previous = BinaryBuilder::new();
    let mut values = BinaryBuilder::new();
    for (key, old, value) in rows {
        tries.append_value(trie);
        keys.append_value(key);
        previous.append_option(old.as_deref());
        values.append_option(value.as_deref());
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(tries.finish()),
        Arc::new(keys.finish()),
        Arc::new(previous.finish()),
        Arc::new(values.finish()),
    ];
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("child_trie_key", DataType::Binary, false),
            Field::new("key", DataType::Binary, false),
            Field::new("previous_value", DataType::Binary, true),
            Field::new("value", DataType::Binary, true),
        ])),
        columns,
    )
    .unwrap()
}

fn expected(built: &mutations::Built, from: u32) -> RecordBatch {
    let first = &built.states[from as usize];
    let last = &built.states[mutations::LAST as usize];
    let keys = first
        .keys()
        .chain(last.keys())
        .filter(|key| key.starts_with(&built.prefix))
        .collect::<BTreeSet<_>>();
    let rows = keys
        .into_iter()
        .filter(|key| first.get(*key) != last.get(*key))
        .map(|key| (key.clone(), first.get(key).cloned(), last.get(key).cloned()))
        .collect::<Vec<_>>();
    batch(&built.trie, &rows)
}

fn direct(built: &mutations::Built, head: &Finalized, from: u32, keys: usize) -> RecordBatch {
    let pool = memory::pool();
    let captured = built
        .store
        .history(
            head,
            &[shukuzo_store::import::Requested { entries: None, blocks: from..=mutations::LAST }],
            Some(&memory::budget(&pool)),
        )
        .unwrap();
    let mut scan = captured
        .scan(
            &file::Kind::Storage(file::Storage::Changes(built.entry.clone())),
            from + 1..=mutations::LAST,
            0,
        )
        .unwrap();
    scan.restrict_prefix(built.prefix.clone()).unwrap();
    let reading = MemoryConsumer::new("diff cursor output").register(&pool);
    let working = MemoryConsumer::new("diff candidates and values").register(&pool);
    working.try_grow(1024).unwrap();
    let mut candidates =
        HashMap::<Box<[u8]>, Candidate, SeedableRandomState>::with_hasher(*built.store.hasher());
    loop {
        let rows = {
            let mut workspace = memory::admission("cursor workspace", &pool);
            scan.read_with(
                &mut workspace,
                &|bytes| {
                    reading
                        .try_resize(bytes)
                        .map_err(|err| shukuzo_store::StoreError::MemoryAdmission(Box::new(err)))
                },
                None,
            )
            .unwrap()
        };
        let Some(rows) = rows else { break };
        for row in &rows {
            assert!((from + 1..=mutations::LAST).contains(&row.block));
            assert!(row.key().starts_with(&built.prefix));
            let incoming = file::storage(row.payload())
                .unwrap()
                .map(|shukuzo_core::merkle::StorageBytes { hashed: _, bytes }| bytes);
            let bytes = match incoming {
                Some(value) => value.len(),
                None => 0,
            };
            match candidates.get_mut(row.key()) {
                Some(previous) if previous.block < row.block => {
                    working.try_grow(bytes).unwrap();
                    let value =
                        core::mem::replace(&mut previous.value, incoming.map(<[u8]>::to_vec));
                    let released = match &value {
                        Some(value) => value.len(),
                        None => 0,
                    };
                    drop(value);
                    working.shrink(released);
                    previous.block = row.block;
                }
                Some(previous) => assert!(previous.block > row.block),
                None => {
                    working
                        .try_grow(row.key().len() + bytes + 3 * size_of::<(Box<[u8]>, Candidate)>())
                        .unwrap();
                    let _ = candidates.insert(
                        Box::from(row.key()),
                        Candidate {
                            block: row.block,
                            value: incoming.map(<[u8]>::to_vec),
                            previous: None,
                        },
                    );
                }
            }
        }
        drop(rows);
        reading.try_resize(scan.retained_output_bytes().unwrap()).unwrap();
    }
    assert_eq!(candidates.len(), keys);
    working.try_grow(candidates.len() * (size_of::<Difference>() + 256)).unwrap();
    let mut ordered = candidates.into_iter().collect::<Vec<_>>();
    ordered.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    let mut predecessor = memory::admission("predecessor", &pool);
    let visited = captured
        .values(
            &built.entry,
            from,
            &mut ordered,
            |row| row.previous.is_none(),
            |row, value| {
                let bytes = match value {
                    Some(value) => value.len(),
                    None => 0,
                };
                working.try_grow(bytes).unwrap();
                row.previous = Some(value.map(Vec::from));
                ControlFlow::<()>::Continue(())
            },
            &mut predecessor,
        )
        .unwrap();
    assert!(visited.is_continue());
    let rows = ordered
        .into_iter()
        .filter_map(|(key, row)| {
            let old = row.previous.unwrap();
            if old == row.value { None } else { Some((key.into_vec(), old, row.value)) }
        })
        .collect::<Vec<_>>();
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
                for blocks in [1, 3, 8, 32] {
                    let from = mutations::LAST - blocks;
                    let sql = format!(
                        "SELECT child_trie_key, key, previous_value, value FROM storage_diff({from}, {}) WHERE child_trie_key = X'{}' AND key >= X'{}' AND key < X'{}' ORDER BY key",
                        mutations::LAST,
                        hex::encode(&built.trie),
                        hex::encode(&built.prefix),
                        hex::encode(&upper)
                    );
                    let expected = expected(&built, from);
                    let changed = expected.num_rows();
                    if blocks != 3 {
                        assert_eq!(changed, keys as usize);
                    }
                    if blocks == 3 && keys > 1 {
                        assert!(changed < keys as usize);
                    }
                    for actual in [answer(&sql), direct(&built, &head, from, keys as usize)] {
                        assert_eq!(actual.schema().fields(), expected.schema().fields());
                        assert_eq!(actual.num_rows(), expected.num_rows());
                        assert_eq!(actual.columns(), expected.columns());
                    }
                    bench(
                        &format!(
                            "answer {trie} diff of {changed} rows from {keys} keys over {blocks} blocks {place}"
                        ),
                        ITERATIONS,
                        || answer(&sql),
                    );
                    bench(
                        &format!(
                            "scan and resolve native {trie} diff of {changed} rows from {keys} keys over {blocks} blocks {place}"
                        ),
                        ITERATIONS,
                        || direct(&built, &head, from, keys as usize),
                    );
                }
            };
            small::places(&built.store, range, run);
        }
    }
}
