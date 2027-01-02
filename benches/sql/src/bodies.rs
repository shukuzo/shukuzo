//! Recorded Finney extrinsic positions beside native reads of the complete bodies.
//! Open and closed partners hold the same finalized head, block ranges and complete recorded
//! extrinsic bytes. Earlier ranges are already filed; closing only moves the final complete
//! range. Each answer captures sources and charges a fresh 64 MiB pool. Store and
//! declarations are shared; importing and closing stay outside measurement.
use core::ops::RangeInclusive;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, UInt32Array};
use arrow::record_batch::RecordBatch;
use shukuzo_store::Store;

use crate::{query, recorded, small};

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

fn direct(store: &Arc<Store>, range: RangeInclusive<u32>) -> RecordBatch {
    batch(&store.read_view().bodies(range).unwrap())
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
            assert_eq!(answer(&sql).columns(), direct(&store, range.clone()).columns());
            shukuzo_test_utils::bench::bench(
                &format!("answer extrinsic positions in {count} blocks {place}"),
                ITERATIONS,
                || answer(&sql),
            );
            shukuzo_test_utils::bench::bench(
                &format!("read positions from {count} native bodies {place}"),
                ITERATIONS,
                || direct(&store, range.clone()),
            );
        }
    };
    small::places(&store, unclosed, run);
}
