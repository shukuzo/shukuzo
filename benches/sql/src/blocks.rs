//! Block-number and hash answers beside direct captured store headers and Arrow
//! construction. Both paths read identical ascending ranges with fresh 64 MiB pools. The
//! recorded slice is built once, including its bootstrap, commits and complete-range closing;
//! its store, declaration owner and one-worker Tokio runtime are shared by every line.
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{Direction, HeaderProof};

use crate::{memory, query, slice};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 16;

fn direct(
    store: &Arc<Store>,
    head: &Finalized,
    range: RangeInclusive<u32>,
    headers: bool,
) -> RecordBatch {
    let pool = memory::pool();
    let captured =
        store.blocks(head, 0..=head.header().number, Some(&memory::budget(&pool))).unwrap();
    let mut admit = memory::admission("header decoding", &pool);
    let (rows, held): (Vec<_>, Vec<_>) = captured
        .headers(range, Direction::Forward, HeaderProof::Omit, None)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .unzip();
    admit.grow(held.iter().map(shukuzo_core::memory::Charge::bytes).sum()).unwrap();
    let output = MemoryConsumer::new("block columns").register(&pool);
    let width = if headers { 36 } else { 4 };
    output.try_grow(rows.len() * width + 1024).unwrap();
    crate::ordering::batch(&rows, headers)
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
    let answer = |sql: &str| query::answer(&runtime, &owner, &head, sql);
    for count in [1, 8, 16] {
        let places = [
            ("head", last + 1 - count),
            ("open", open),
            ("closed", open - BLOCKS_PER_FILE),
            ("oldest", first + 1),
        ];
        let places =
            places.into_iter().chain(if count == 1 { Some(("first", first)) } else { None });
        for (place, from) in places {
            let to = from + count - 1;
            for (columns, headers) in [("numbers", false), ("hashes", true)] {
                let selection = if headers { "block, hash" } else { "block" };
                let sql = format!(
                    "SELECT {selection} FROM blocks WHERE block BETWEEN {from} AND {to} \
                     ORDER BY block"
                );
                let batches = answer(&sql);
                let actual =
                    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
                let expected = direct(&store, &head, from..=to, headers);
                assert_eq!(actual.num_rows(), count as usize);
                assert_eq!(actual.columns(), expected.columns());
                shukuzo_test_utils::bench::bench(
                    &format!("answer {count} block {columns} {place}"),
                    ITERATIONS,
                    || answer(&sql),
                );
                shukuzo_test_utils::bench::bench(
                    &format!("read {count} native {columns} into Arrow {place}"),
                    ITERATIONS,
                    || direct(&store, &head, from..=to, headers),
                );
            }
        }
    }
}
