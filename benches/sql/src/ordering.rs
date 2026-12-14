//! First/latest block answers beside directional native reads and a complete native read
//! followed by `DataFusion`'s physical sort and limit. Number-only and encoded-header projections
//! use the same 32 recorded blocks before and after closing, with unchanged head and SDK bytes.
//! Each operation captures sources and uses a fresh 64 MiB pool. The complete-read partner
//! constructs physical operators directly; SQL session construction and planning are additional
//! work. Importing, closing, declarations and the one-worker Tokio runtime are outside counts.
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryBuilder, UInt32Array};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider as _;
use datafusion::datasource::MemTable;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use parity_scale_codec::Encode as _;
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_store::finality::{Finalized, Row};
use shukuzo_store::import::{Direction, HeaderProof};

use crate::{functions, memory, query, slice, small};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 16;

fn batch(rows: &[Row], headers: bool) -> RecordBatch {
    let mut fields = vec![Field::new("number", DataType::UInt32, false)];
    let mut columns: Vec<ArrayRef> =
        vec![Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.header.number)))];
    if headers {
        let bytes = rows.iter().map(|row| row.encoded.len()).sum();
        let mut encoded = BinaryBuilder::with_capacity(rows.len(), bytes);
        for row in rows {
            encoded.append_value(&row.encoded);
        }
        fields.push(Field::new("header", DataType::Binary, false));
        columns.push(Arc::new(encoded.finish()));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn read(
    store: &Arc<Store>,
    head: &Finalized,
    range: RangeInclusive<u32>,
    reverse: bool,
    count: usize,
    headers: bool,
    pool: &Arc<dyn MemoryPool>,
) -> RecordBatch {
    let captured =
        store.blocks(head, 0..=head.header().number, Some(&memory::budget(pool))).unwrap();
    let mut admit = memory::admission("ordered header reading", pool);
    let (rows, held): (Vec<_>, Vec<_>) = captured
        .headers(
            range,
            if reverse { Direction::Reverse } else { Direction::Forward },
            HeaderProof::Held,
            None,
        )
        .take(count)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .unzip();
    admit.grow(held.iter().map(shukuzo_core::memory::Charge::bytes).sum()).unwrap();
    let bytes = if headers { rows.iter().map(|row| row.encoded.len()).sum() } else { 0 };
    let output = MemoryConsumer::new("ordered block columns").register(pool);
    output.try_grow(bytes + rows.len() * 8 + 1024).unwrap();
    batch(&rows, headers)
}

pub(crate) fn run() {
    let last = shukuzo_test_support::slice::slice().blocks.last().unwrap().header.number;
    let end = last - (last + 1) % BLOCKS_PER_FILE;
    let built = slice::imported(BLOCKS_PER_FILE, Some(end));
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    assert_eq!(head.header().number, end);
    let range = store.unclosed().unwrap().unwrap();
    assert_eq!(*range.end(), end);
    assert_eq!(*range.start() + BLOCKS_PER_FILE - 1, end);
    let mut recorded = shukuzo_test_support::slice::slice()
        .blocks
        .iter()
        .filter(|block| range.contains(&block.header.number))
        .map(|block| Row {
            header: block.header.clone(),
            proof: None,
            encoded: block.header.encode(),
        })
        .collect::<Vec<_>>();
    recorded.sort_by_key(|row| row.header.number);
    assert_eq!(recorded.len(), BLOCKS_PER_FILE as usize);
    let complete = batch(&recorded, true);
    let owner = Head::new(Arc::clone(&store));
    let runtime = query::runtime();
    let answer = |sql: &str| query::answer(&runtime, &owner, &head, sql);
    let directional = |reverse, count, headers| {
        read(&store, &head, range.clone(), reverse, count, headers, &memory::pool())
    };
    let sorted = |reverse, count, headers| {
        let pool = memory::pool();
        let input = read(&store, &head, range.clone(), false, usize::MAX, headers, &pool);
        assert_eq!(input.num_rows(), BLOCKS_PER_FILE as usize);
        let memory = MemoryConsumer::new("sort input").register(&pool);
        memory.try_grow(input.get_array_memory_size()).unwrap();
        let environment = functions::environment(pool);
        let state = SessionStateBuilder::new().with_runtime_env(environment).build();
        let table = MemTable::try_new(input.schema(), vec![vec![input]]).unwrap();
        runtime.block_on(async {
            // No ordering is declared on this table and no optimizer rewrites these operators:
            // sorting consumes the complete native batch before the limit slices its result.
            let scan = table.scan(&state, None, &[], None).await.unwrap();
            let order = LexOrdering::new([PhysicalSortExpr::new(
                Arc::new(Column::new("number", 0)),
                SortOptions { descending: reverse, nulls_first: false },
            )])
            .unwrap();
            let sorted = Arc::new(SortExec::new(order, scan));
            let limited = Arc::new(GlobalLimitExec::new(sorted, 0, Some(count)));
            datafusion::physical_plan::collect(limited, state.task_ctx()).await.unwrap()
        })
    };
    let run = |place: &str| {
        assert_eq!(store.head(), Some((end, head.hash())));
        let captured = directional(false, usize::MAX, true);
        assert_eq!(captured.num_rows(), complete.num_rows());
        assert_eq!(captured.columns(), complete.columns());
        for (direction, order, reverse) in [("first", "ASC", false), ("latest", "DESC", true)] {
            let mut rows = recorded.clone();
            if reverse {
                rows.reverse();
            }
            for count in [1, 8, BLOCKS_PER_FILE as usize] {
                for (projection, selection, headers) in
                    [("numbers", "number", false), ("headers", "number, header", true)]
                {
                    let sql = format!(
                        "SELECT {selection} FROM blocks WHERE number BETWEEN {} AND {end} \
                         ORDER BY number {order} LIMIT {count}",
                        range.start()
                    );
                    let expected = batch(&rows[..count], headers);
                    let native = directional(reverse, count, headers);
                    assert_eq!(native.num_rows(), count);
                    assert_eq!(native.columns(), expected.columns());
                    for batches in [answer(&sql), sorted(reverse, count, headers)] {
                        let actual =
                            arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
                        assert_eq!(actual.schema().fields(), expected.schema().fields());
                        assert_eq!(actual.num_rows(), count);
                        assert_eq!(actual.columns(), expected.columns());
                    }
                    shukuzo_test_utils::bench::bench(
                        &format!("answer {direction} {count} block {projection} {place}"),
                        ITERATIONS,
                        || answer(&sql),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("read {direction} {count} native {projection} {place}"),
                        ITERATIONS,
                        || directional(reverse, count, headers),
                    );
                    shukuzo_test_utils::bench::bench(
                        &format!("read all and sort {direction} {count} {projection} {place}"),
                        ITERATIONS,
                        || sorted(reverse, count, headers),
                    );
                }
            }
        }
    };
    small::places(&store, range.clone(), run);
}
