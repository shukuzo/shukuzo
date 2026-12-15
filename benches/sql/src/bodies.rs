//! Recorded Finney extrinsic positions beside native reads of the complete bodies.
//! Open and closed partners hold the same finalized head, block ranges and complete recorded
//! extrinsic bytes. Earlier ranges are already filed; closing only moves the final complete
//! range. Each operation captures sources and charges fresh 64 MiB pools. Store, declarations
//! and one-worker Tokio runtime are shared; importing and closing stay outside measurement.
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryBuilder, ListBuilder, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryConsumer;
use parity_scale_codec::Encode;
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{Direction, HeaderProof};

use crate::{memory, query, slice, small};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 16;

fn batch(bodies: &BTreeMap<u32, Vec<Vec<u8>>>) -> RecordBatch {
    let items = bodies.values().map(Vec::len).sum();
    let bytes = bodies.values().flatten().map(Vec::len).sum();
    let item = Arc::new(Field::new("item", DataType::Binary, false));
    let mut values =
        ListBuilder::with_capacity(BinaryBuilder::with_capacity(items, bytes), bodies.len())
            .with_field(Arc::clone(&item));
    for body in bodies.values() {
        for extrinsic in body {
            values.values().append_value(extrinsic);
        }
        values.append(true);
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt32Array::from_iter_values(bodies.keys().copied())),
        Arc::new(values.finish()),
    ];
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("block", DataType::UInt32, false),
            Field::new("body", DataType::List(item), true),
        ])),
        columns,
    )
    .unwrap()
}

fn recorded(range: RangeInclusive<u32>) -> RecordBatch {
    let bodies = shukuzo_test_support::slice::slice()
        .blocks
        .iter()
        .filter(|block| range.contains(&block.header.number))
        .map(|block| (block.header.number, block.body.iter().map(Encode::encode).collect()))
        .collect();
    batch(&bodies)
}

fn direct(store: &Arc<Store>, head: &Finalized, range: RangeInclusive<u32>) -> RecordBatch {
    let pool = memory::pool();
    let captured =
        store.blocks(head, 0..=head.header().number, Some(&memory::budget(&pool))).unwrap();
    let mut admit = memory::admission("body reading", &pool);
    let (headers, held): (Vec<_>, Vec<_>) = captured
        .headers(range.clone(), Direction::Forward, HeaderProof::Held, None)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .unzip();
    admit.grow(held.iter().map(shukuzo_core::memory::Charge::bytes).sum()).unwrap();
    let mut bodies = BTreeMap::new();
    let mut from = *range.start();
    while from <= *range.end() {
        let (covered, rows) = captured
            .bodies_batch(
                from..=*range.end(),
                Direction::Forward,
                NonZeroUsize::new(headers.len()).unwrap(),
                NonZeroUsize::new(shukuzo_store::import::BATCH_BYTES).unwrap(),
                &mut admit,
                None,
                None,
            )
            .unwrap()
            .unwrap();
        assert!(*covered.end() >= from);
        bodies.extend(rows);
        from = *covered.end() + 1;
    }
    assert_eq!(bodies.len(), headers.len());
    for row in &headers {
        assert!(bodies.contains_key(&row.header.number));
    }
    let items = bodies.values().map(Vec::len).sum::<usize>();
    let bytes = bodies.values().flatten().map(Vec::len).sum::<usize>();
    let output = MemoryConsumer::new("body columns").register(&pool);
    output.try_grow(bytes + items * 4 + bodies.len() * 12 + 1024).unwrap();
    batch(&bodies)
}

pub(crate) fn run() {
    let last = shukuzo_test_support::slice::slice().blocks.last().unwrap().header.number;
    let end = last - (last + 1) % BLOCKS_PER_FILE;
    let built = slice::imported(BLOCKS_PER_FILE, Some(end));
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    let last = head.header().number;
    let unclosed = store.unclosed().unwrap().unwrap();
    assert_eq!(*unclosed.end(), last);
    assert_eq!(*unclosed.start() + BLOCKS_PER_FILE - 1, last);
    assert!(*unclosed.start() > shukuzo_test_support::slice::slice().first.0.number);
    let complete = recorded(unclosed.clone());
    assert_eq!(complete.num_rows(), BLOCKS_PER_FILE as usize);
    let owner = Head::new(Arc::clone(&store));
    let runtime = query::runtime();
    let answer = |sql: &str| query::answer(&runtime, &owner, &head, sql);
    let run = |place: &str| {
        assert_eq!(store.head(), Some((last, head.hash())));
        let captured = direct(&store, &head, unclosed.clone());
        assert_eq!(captured.columns(), complete.columns());
        assert_eq!(captured.num_rows(), complete.num_rows());
        for count in [1, 8, BLOCKS_PER_FILE] {
            let from = last + 1 - count;
            let range = from..=last;
            let sql = format!(
                "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN {from} AND {last} ORDER BY block, extrinsic"
            );
            let expected = recorded(range.clone());
            assert_eq!(expected.num_rows(), count as usize);
            let native = direct(&store, &head, range.clone());
            assert_eq!(native.columns(), expected.columns());
            let batches = answer(&sql);
            let actual = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            let positions = shukuzo_test_support::slice::slice()
                .blocks
                .iter()
                .filter(|block| range.contains(&block.header.number))
                .flat_map(|block| {
                    (0..u32::try_from(block.body.len()).unwrap())
                        .map(move |index| (block.header.number, index))
                });
            let blocks = actual.column(0).as_primitive::<UInt32Type>();
            let indices = actual.column(1).as_primitive::<UInt32Type>();
            assert!(
                blocks
                    .iter()
                    .zip(indices.iter())
                    .eq(positions.map(|(block, index)| (Some(block), Some(index))))
            );
            shukuzo_test_utils::bench::bench(
                &format!("answer extrinsic positions in {count} blocks {place}"),
                ITERATIONS,
                || answer(&sql),
            );
            shukuzo_test_utils::bench::bench(
                &format!("read {count} native bodies into Arrow {place}"),
                ITERATIONS,
                || direct(&store, &head, range.clone()),
            );
        }
    };
    small::places(&store, unclosed.clone(), run);
}
