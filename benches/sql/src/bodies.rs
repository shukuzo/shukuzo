//! Recorded Finney extrinsic positions beside native reads of the complete bodies.
//! Open and closed partners hold the same finalized head, block ranges and complete recorded
//! extrinsic bytes. Earlier ranges are already filed; closing only moves the final complete
//! range. Each operation captures sources and charges fresh 64 MiB pools. Store and
//! declarations are shared; importing and closing stay outside measurement.
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, UInt32Array};
use arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{Direction, HeaderProof};

use crate::{memory, query, recorded, small};

const ITERATIONS: u32 = 16;

fn batch(bodies: &BTreeMap<u32, Vec<Vec<u8>>>) -> RecordBatch {
    let positions = || {
        bodies.iter().flat_map(|(block, body)| {
            (0_u32..).zip(body).map(move |(extrinsic, _)| (*block, extrinsic))
        })
    };
    let blocks: ArrayRef =
        Arc::new(UInt32Array::from_iter_values(positions().map(|(block, _)| block)));
    let extrinsics: ArrayRef =
        Arc::new(UInt32Array::from_iter_values(positions().map(|(_, extrinsic)| extrinsic)));
    RecordBatch::try_from_iter([("block", blocks), ("extrinsic", extrinsics)]).unwrap()
}

fn direct(store: &Arc<Store>, head: &Finalized, range: RangeInclusive<u32>) -> RecordBatch {
    let pool = memory::pool();
    let captured = store
        .blocks(head, 0..=head.header().number, Some(&memory::budget("captured sources", &pool)))
        .unwrap();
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
    let items = bodies.values().map(Vec::len).sum::<usize>();
    let output = MemoryConsumer::new("position columns").register(&pool);
    output.try_grow(items * 8 + 1024).unwrap();
    batch(&bodies)
}

pub(crate) fn run() {
    let (built, head, owner, unclosed) = recorded::unclosed();
    let store = built.store;
    let last = *unclosed.end();
    let answer = |sql: &str| query::batch(&owner, &head, sql);
    let run = |place: &str| {
        for count in [1, 8, recorded::BLOCKS_PER_FILE] {
            let from = last + 1 - count;
            let range = from..=last;
            let sql = format!(
                "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN {from} AND {last} ORDER BY block, extrinsic"
            );
            assert_eq!(answer(&sql).columns(), direct(&store, &head, range.clone()).columns());
            shukuzo_test_utils::bench::bench(
                &format!("answer extrinsic positions in {count} blocks {place}"),
                ITERATIONS,
                || answer(&sql),
            );
            shukuzo_test_utils::bench::bench(
                &format!("read positions from {count} native bodies {place}"),
                ITERATIONS,
                || direct(&store, &head, range.clone()),
            );
        }
    };
    small::places(&store, unclosed, run);
}
