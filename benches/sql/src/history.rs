//! Typed scalar history, event positions and counts beside native cursors and schema decoding
//! or counting. Event positions include one null index for an empty vector or deletion, as
//! COUNT(*) includes those markers. Event payload decoding is outside this projection. The
//! same recorded changes, metadata-compatible projected fields and finalized head are kept
//! across closing. Importing, schema preparation and a one-worker Tokio runtime are shared;
//! each operation captures sources, reads and constructs its output under a fresh 64 MiB pool.
use crate::{memory, query, slice, small};

use arrow::array::{ArrayRef, Int64Array, UInt32Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use core::ops::RangeInclusive;
use datafusion::execution::memory_pool::MemoryConsumer;
use frame_decode::storage::encode_storage_key_prefix;
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _};
use shukuzo_core::merkle::Entry;
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_store::runtime::Metadata;
use shukuzo_store::schema::Storage;
use shukuzo_store::{Store, code, file};
use shukuzo_test_utils::bench::bench;
use sp_core::traits::CallContext;
use std::collections::BTreeSet;
use std::sync::Arc;

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 8;

fn recorded(prefix: &[u8], blocks: &RangeInclusive<u32>) -> Vec<(u32, Option<Vec<u8>>)> {
    let recorded = shukuzo_test_support::slice::slice();
    recorded
        .blocks
        .iter()
        .zip(&recorded.changes)
        .filter(|(block, _)| blocks.contains(&block.header.number))
        .flat_map(|(block, changes)| {
            changes
                .get(&None)
                .into_iter()
                .flatten()
                .filter(move |(key, _)| key.as_slice() == prefix)
                .map(move |(_, value)| (block.header.number, value.clone()))
        })
        .collect()
}

fn expected(rows: &[(u32, Option<Vec<u8>>)], fields: SchemaRef, sequence: bool) -> RecordBatch {
    let mut blocks = Vec::new();
    let mut values = Vec::new();
    for (block, value) in rows {
        if sequence {
            let count = match value {
                Some(bytes) => Compact::<u32>::decode(&mut bytes.as_slice()).unwrap().0,
                None => {
                    blocks.push(*block);
                    values.push(None);
                    continue;
                }
            };
            for index in 0..count.max(1) {
                blocks.push(*block);
                values.push(if count != 0 { Some(index) } else { None });
            }
        } else {
            blocks.push(*block);
            values
                .push(value.as_ref().map(|bytes| u32::decode_all(&mut bytes.as_slice()).unwrap()));
        }
    }
    let blocks: ArrayRef = Arc::new(UInt32Array::from(blocks));
    let values: ArrayRef = Arc::new(UInt32Array::from(values));
    let columns = if sequence { vec![values, blocks] } else { vec![blocks, values] };
    RecordBatch::try_new(fields, columns).unwrap()
}

fn count(rows: usize) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("count", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![i64::try_from(rows).unwrap()]))],
    )
    .unwrap()
}

fn verify(
    store: &Arc<Store>,
    head: &Finalized,
    blocks: &RangeInclusive<u32>,
    prefix: &[u8],
) -> Vec<file::Row> {
    let entry = Entry::Main(Entry::of(prefix).into_owned());
    let pool = memory::pool();
    let capture = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: blocks.clone(),
            }],
            Some(&memory::budget(&pool)),
        )
        .unwrap();
    let kind = file::Kind::Storage(file::Storage::Changes(entry));
    let mut scan = capture.scan(&kind, blocks.clone(), 0).unwrap();
    scan.restrict_prefix(prefix.to_vec()).unwrap();
    let mut actual = Vec::new();
    let mut native = Vec::new();
    while let Some(rows) =
        scan.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None).unwrap()
    {
        for row in rows {
            assert_eq!(row.key(), prefix);
            actual.push((
                row.block,
                file::storage(row.payload())
                    .unwrap()
                    .map(|shukuzo_core::merkle::StorageBytes { hashed: _, bytes }| bytes.to_vec()),
            ));
            native.push(row);
        }
    }
    actual.sort_by_key(|row| row.0);
    assert_eq!(actual, recorded(prefix, blocks));
    native.sort_by_key(|row| row.block);
    native
}

fn direct(
    store: &Arc<Store>,
    head: &Finalized,
    blocks: RangeInclusive<u32>,
    prefix: &[u8],
    metadata: &Metadata,
    typed: &Arc<Storage>,
    columns: Option<Arc<[usize]>>,
) -> Vec<RecordBatch> {
    let entry = Entry::Main(Entry::of(prefix).into_owned());
    let pool = memory::pool();
    let capture = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: blocks.clone(),
            }],
            Some(&memory::budget(&pool)),
        )
        .unwrap();
    let _ = capture.declaration(&entry, metadata, &blocks).unwrap();
    let kind = file::Kind::Storage(file::Storage::Changes(entry.clone()));
    let mut scan = capture.scan(&kind, blocks, 0).unwrap();
    scan.restrict_prefix(prefix.to_vec()).unwrap();
    let reading = MemoryConsumer::new("typed history reading").register(&pool);
    let mut admit = memory::admission("typed history columns", &pool);
    let mut batches = Vec::new();
    let mut total = 0;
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
        match &columns {
            Some(columns) => batches.extend(
                typed
                    .decode_rows(
                        rows,
                        &entry,
                        Some(Arc::clone(columns)),
                        None,
                        None,
                        admit.split(0),
                    )
                    .unwrap()
                    .map(Result::unwrap),
            ),
            None => total += typed.count_native_rows(&rows).unwrap(),
        }
    }
    if columns.is_none() {
        admit.grow(128).unwrap();
        batches.push(count(total));
    }
    batches
}

pub(crate) fn run() {
    let last = shukuzo_test_support::slice::slice().blocks.last().unwrap().header.number;
    let end = last - (last + 1) % BLOCKS_PER_FILE;
    let built = slice::imported(BLOCKS_PER_FILE, Some(end), &crate::RANDOMNESS);
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    assert_eq!(head.header().number, end);
    let range = store.unclosed().unwrap().unwrap();
    assert_eq!(*range.start() + BLOCKS_PER_FILE - 1, end);
    let metadata = small::metadata(&store, &head, CallContext::Offchain);
    let owner = Head::new(Arc::clone(&store));
    let runtime = query::runtime();
    let answer = |sql: &str| query::answer(&runtime, &owner, &head, sql);
    let mut declarations = Vec::new();
    for (name, sequence, names) in
        [("Number", false, ["block", "value"]), ("Events", true, ["index", "block"])]
    {
        let prefix = encode_storage_key_prefix("System", name);
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let typed = store.storage(&metadata, &entry).unwrap().unwrap();
        let columns: Arc<[usize]> =
            names.iter().map(|name| typed.fields().index_of(name).unwrap()).collect();
        let fields = Arc::new(typed.fields().project(&columns).unwrap());
        let sources =
            store.code_history(&head, code::parents(&range), CallContext::Offchain, None).unwrap();
        for (_, source) in sources.sources() {
            let selected = source.unwrap().prepare(CallContext::Onchain).unwrap().unwrap();
            let metadata = selected.code().metadata().unwrap();
            let storage = store.storage(&metadata, &entry).unwrap().unwrap();
            let indices = names
                .iter()
                .map(|name| storage.fields().index_of(name).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(storage.fields().project(&indices).unwrap().fields(), fields.fields());
        }
        let native = verify(&store, &head, &range, &prefix);
        declarations.push((name, sequence, prefix, typed, columns, fields, native));
    }
    let run = |place: &str| {
        assert_eq!(store.head(), Some((end, head.hash())));
        for (name, sequence, prefix, typed, columns, fields, native) in &declarations {
            assert_eq!(verify(&store, &head, &range, prefix), *native);
            for blocks in [1, 8, BLOCKS_PER_FILE] {
                let from = end + 1 - blocks;
                let blocks_range = from..=end;
                let reference =
                    expected(&recorded(prefix, &blocks_range), Arc::clone(fields), *sequence);
                assert!(reference.num_rows() > 0);
                let selection = if *sequence { "index, block" } else { "block, value" };
                let order = if *sequence { "block, index NULLS FIRST" } else { "block" };
                for count_only in [false, true] {
                    let sql = format!(
                        "SELECT {} FROM \"System\".\"{name}_history\" WHERE block BETWEEN {from} AND {end}{}",
                        if count_only { "COUNT(*) AS count" } else { selection },
                        if count_only { String::new() } else { format!(" ORDER BY {order}") },
                    );
                    let selected = if !count_only { Some(Arc::clone(columns)) } else { None };
                    let native = || {
                        direct(
                            &store,
                            &head,
                            blocks_range.clone(),
                            prefix,
                            &metadata,
                            typed,
                            selected.clone(),
                        )
                    };
                    let expected =
                        if count_only { count(reference.num_rows()) } else { reference.clone() };
                    for batches in [answer(&sql), native()] {
                        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
                        assert_eq!(actual.schema().fields(), expected.schema().fields());
                        assert_eq!(actual.num_rows(), expected.num_rows());
                        assert_eq!(actual.columns(), expected.columns());
                    }
                    let operation = if count_only { "count" } else { "read" };
                    bench(
                        &format!("{operation} System.{name} history over {blocks} blocks {place}"),
                        ITERATIONS,
                        || answer(&sql),
                    );
                    bench(
                        &format!("{operation} native {name} history over {blocks} blocks {place}"),
                        ITERATIONS,
                        native,
                    );
                }
            }
        }
    };
    small::places(&store, range.clone(), run);
}
