use std::sync::Arc;

use arrow::datatypes::Schema;
use datafusion::catalog::TableProvider as _;
use datafusion::common::ScalarValue;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{TableProviderFilterPushDown, col, lit};
use parity_scale_codec::Encode as _;
use scale_info::TypeDefPrimitive;
use shukuzo_store::ErrorKind;

use crate::error::SqlError;
use crate::session::control::StatementControl;
use sp_core::U256;

use crate::block::{BlocksColumn, BlocksTable, Payload, timestamp};

type Case = (datafusion::logical_expr::Expr, fn(u32) -> bool);

#[test]
fn exact_block_integer_filters() {
    for (filter, expected) in [
        (col("block").gt(lit(0_u32)), 1..=u32::MAX),
        (col("block").lt(lit(u32::MAX)), 0..=u32::MAX - 1),
        (col("block").lt(lit(0_u32)), core::ops::RangeInclusive::new(1, 0)),
        (col("block").gt(lit(u32::MAX)), core::ops::RangeInclusive::new(1, 0)),
        (lit(7_u32).lt(col("block")), 8..=u32::MAX),
        (col("block").between(lit(4_u32), lit(9_u32)), 4..=9),
        (col("block").gt_eq(lit(4_u32)).and(col("block").lt_eq(lit(9_u32))), 4..=9),
    ] {
        assert_eq!(crate::block::exact_bounds(&filter, "block", 0..=u32::MAX), Some(expected));
    }
    let cases: &[Case] = &[
        (col("block").gt(lit(0_u32)), |block| block > 0),
        (col("block").lt(lit(u32::MAX)), |block| block < u32::MAX),
        (col("block").gt_eq(lit(4_u32)), |block| block >= 4),
        (col("block").lt_eq(lit(9_u32)), |block| block <= 9),
        (col("block").eq(lit(7_u32)), |block| block == 7),
        (col("block").eq(lit(0_u32)), |block| block == 0),
        (col("block").eq(lit(u32::MAX)), |block| block == u32::MAX),
        (lit(7_u32).lt(col("block")), |block| 7 < block),
        (lit(7_u32).lt_eq(col("block")), |block| 7 <= block),
        (lit(7_u32).gt(col("block")), |block| 7 > block),
        (lit(7_u32).gt_eq(col("block")), |block| 7 >= block),
        (col("block").between(lit(4_u32), lit(9_u32)), |block| (4..=9).contains(&block)),
        (col("block").gt_eq(lit(4_u32)).and(col("block").lt_eq(lit(9_u32))), |block| {
            (4..=9).contains(&block)
        }),
        (col("block").gt(lit(8_u32)).and(col("block").lt(lit(6_u32))), |_| false),
    ];
    for blocks in [0..=0, 0..=3, 4..=9, 5..=8, 7..=7, 8..=12, u32::MAX - 2..=u32::MAX] {
        for (filter, predicate) in cases {
            let selected = crate::block::exact_bounds(filter, "block", blocks.clone()).unwrap();
            assert!(
                selected.is_empty()
                    || (blocks.contains(selected.start()) && blocks.contains(selected.end())),
                "{filter} selected {selected:?} outside {blocks:?}"
            );
            let expected: Vec<_> = blocks.clone().filter(|block| predicate(*block)).collect();
            assert_eq!(selected.collect::<Vec<_>>(), expected, "{filter} in {blocks:?}");
        }
    }
    for filter in [
        col("block").eq(lit(7.5_f64)),
        col("block").eq(lit(7_i64)),
        col("block").not_eq(lit(7_u32)),
        col("block").eq(lit(4_u32)).or(col("block").eq(lit(9_u32))),
        col("block").not_between(lit(4_u32), lit(9_u32)),
    ] {
        assert!(!crate::block::exact_number_filter(&filter, "block"));
    }
}

/// Whether `result` is the refusal of a value that is not an exact millisecond timestamp.
fn refused(result: Result<i64, SqlError>, block: u32) -> bool {
    matches!(result, Err(error) if error.kind() == ErrorKind::Source && matches!(error, SqlError::InvalidTimestamp { block: found } if found == block))
}

#[test]
fn block_timestamps_are_exact() {
    for (primitive, bytes) in [
        (TypeDefPrimitive::U8, 5_u8.encode()),
        (TypeDefPrimitive::U16, 5_u16.encode()),
        (TypeDefPrimitive::U32, 5_u32.encode()),
        (TypeDefPrimitive::U64, 5_u64.encode()),
        (TypeDefPrimitive::U128, 5_u128.encode()),
        (TypeDefPrimitive::U256, U256::from(5).encode()),
        (TypeDefPrimitive::I8, 5_i8.encode()),
        (TypeDefPrimitive::I16, 5_i16.encode()),
        (TypeDefPrimitive::I32, 5_i32.encode()),
        (TypeDefPrimitive::I64, 5_i64.encode()),
        (TypeDefPrimitive::I128, 5_i128.encode()),
        (TypeDefPrimitive::I256, U256::from(5).encode()),
    ] {
        assert_eq!(timestamp(&primitive, Payload::Plain, &bytes, 7).unwrap(), 5);
        assert!(refused(timestamp(&primitive, Payload::Hashed, &bytes, 7), 7));
        assert!(matches!(
            timestamp(&primitive, Payload::Plain, &bytes[..bytes.len() - 1], 7),
            Err(error @ SqlError::MalformedTimestamp { block: 7, error: _ }) if error.kind() == ErrorKind::Source
        ));
        let mut trailing = bytes;
        trailing.push(0);
        assert!(refused(timestamp(&primitive, Payload::Plain, &trailing, 7), 7));
    }
    for (primitive, bytes) in [
        (TypeDefPrimitive::U64, u64::MAX.encode()),
        (TypeDefPrimitive::U128, u128::MAX.encode()),
        (TypeDefPrimitive::U256, U256::MAX.encode()),
        (TypeDefPrimitive::I8, (-1_i8).encode()),
        (TypeDefPrimitive::I16, (-1_i16).encode()),
        (TypeDefPrimitive::I32, (-1_i32).encode()),
        (TypeDefPrimitive::I64, (-1_i64).encode()),
        (TypeDefPrimitive::I128, (-1_i128).encode()),
        (TypeDefPrimitive::I256, U256::MAX.encode()),
        (TypeDefPrimitive::I128, i128::MAX.encode()),
        (TypeDefPrimitive::Bool, true.encode()),
        (TypeDefPrimitive::Str, "5".encode()),
        (TypeDefPrimitive::Char, Vec::new()),
    ] {
        assert!(refused(timestamp(&primitive, Payload::Plain, &bytes, 9), 9));
    }
    let maximum = i64::MAX;
    assert_eq!(
        timestamp(&TypeDefPrimitive::U64, Payload::Plain, &(maximum as u64).encode(), 0).unwrap(),
        maximum
    );
    assert!(refused(
        timestamp(&TypeDefPrimitive::U64, Payload::Plain, &(maximum as u64 + 1).encode(), 0),
        0
    ));
    assert_eq!(timestamp(&TypeDefPrimitive::U64, Payload::Plain, &0_u64.encode(), 0).unwrap(), 0);
}

#[test]
fn block_batches_stop_before_cancelled_headers() {
    let (_directory, store, proven, _) = crate::history::tests::store(1, None);
    let head = proven.blocks().last().unwrap();
    let preparation =
        crate::preparation::Preparation::new(&store, head, 0..=head.header().number, None).unwrap();
    let private_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
    for (body, available) in [(false, 0_usize), (true, 1), (true, 2)] {
        let columns = if body {
            vec![BlocksColumn::Header, BlocksColumn::Body]
        } else {
            vec![BlocksColumn::Header]
        };
        let schema =
            Arc::new(Schema::new(columns.iter().map(|column| column.field()).collect::<Vec<_>>()));
        let source = BlocksTable {
            order: Arc::new(parking_lot::Mutex::new(preparation.block_time_order().unwrap())),
            control: Arc::new(StatementControl::default()),
            source: preparation.blocks().unwrap(),
            range: 4093..=4093,
            state: Arc::clone(preparation.source()),
            execution: Some(Arc::clone(preparation.source())),
            columns,
            schema,
            reverse: false,
            limit: None,
        };
        let memory = Arc::new(MemoryConsumer::new("cancelled block test").register(&private_pool));
        let reading = Arc::new(memory.new_empty());
        let remaining = parking_lot::Mutex::new(available);
        let active = Arc::new(move || {
            let mut remaining = remaining.lock();
            let left = *remaining;
            *remaining = left.saturating_sub(1);
            left != 0
        });
        let mut batches = source.batches(1, memory, reading, None, Some(active)).unwrap();
        let batch = batches.next();
        assert!(if available == 2 { batch.unwrap().is_err() } else { batch.is_none() });
    }
}

#[test]
fn blocks_push_exact_ranges_and_inexact_hulls() {
    let (_directory, store, proven, _) = crate::history::tests::store(1, None);
    let head = proven.blocks().last().unwrap();
    let preparation =
        crate::preparation::Preparation::new(&store, head, 0..=head.header().number, None).unwrap();
    let source = BlocksTable {
        order: Arc::new(parking_lot::Mutex::new(preparation.block_time_order().unwrap())),
        control: Arc::new(StatementControl::default()),
        source: preparation.blocks().unwrap(),
        range: 4093..=4093,
        state: Arc::clone(preparation.source()),
        execution: Some(Arc::clone(preparation.source())),
        columns: BlocksColumn::ALL.to_vec(),
        schema: crate::block::fields(),
        reverse: false,
        limit: None,
    };
    let in_hull = col("number").in_list(vec![lit(5_u32), lit(9_u32)], false);
    let or_hull = col("number").eq(lit(5_u32)).or(col("number").eq(lit(9_u32)));
    for filter in [&in_hull, &or_hull] {
        assert!(!crate::block::exact_number_filter(filter, "number"), "{filter}");
        assert_eq!(crate::block::exact_bounds(filter, "number", 0..=u32::MAX), None, "{filter}");
        assert_eq!(
            crate::block::narrowed_bounds(filter, "number", 0..=u32::MAX),
            Some(5..=9),
            "{filter}"
        );
    }
    for (filter, expected) in [
        (col("number").between(lit(1_u32), lit(3_u32)), TableProviderFilterPushDown::Exact),
        (col("number").not_eq(lit(2_u32)), TableProviderFilterPushDown::Unsupported),
        (
            col("number").eq(lit(1_u32)).or(col("number").eq(lit(3_u32))),
            TableProviderFilterPushDown::Inexact,
        ),
        (in_hull, TableProviderFilterPushDown::Inexact),
        (col("number").gt(lit(0.5_f64)), TableProviderFilterPushDown::Unsupported),
        (col("timestamp"), TableProviderFilterPushDown::Unsupported),
        (
            col("timestamp").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(5), None))),
            TableProviderFilterPushDown::Inexact,
        ),
        (col("timestamp").gt_eq(lit(5_i64)), TableProviderFilterPushDown::Unsupported),
    ] {
        assert_eq!(source.supports_filters_pushdown(&[&filter]).unwrap(), [expected], "{filter}");
    }
}

#[test]
fn selected_numbers_follow_the_reading_order_and_the_limit() {
    let (_directory, store, proven, _) = crate::history::tests::store(1, None);
    let head = proven.blocks().last().unwrap();
    let preparation =
        crate::preparation::Preparation::new(&store, head, 0..=head.header().number, None).unwrap();
    let scan = |range, reverse| BlocksTable {
        order: Arc::new(parking_lot::Mutex::new(preparation.block_time_order().unwrap())),
        control: Arc::new(StatementControl::default()),
        source: preparation.blocks().unwrap(),
        range,
        state: Arc::clone(preparation.source()),
        execution: None,
        columns: vec![BlocksColumn::Number],
        schema: Arc::new(Schema::new(vec![BlocksColumn::Number.field()])),
        reverse,
        limit: None,
    };
    for (reverse, limit, expected) in [
        (false, Some(0), None),
        (false, Some(1), Some(10..=10)),
        (false, Some(5), Some(10..=14)),
        (false, Some(6), Some(10..=14)),
        (false, None, Some(10..=14)),
        (true, Some(0), None),
        (true, Some(1), Some(14..=14)),
        (true, Some(2), Some(13..=14)),
        (true, Some(5), Some(10..=14)),
        (true, Some(usize::MAX), Some(10..=14)),
        (true, None, Some(10..=14)),
    ] {
        assert_eq!(scan(10..=14, reverse).selected(limit), expected, "{reverse} {limit:?}");
    }
    for reverse in [false, true] {
        assert_eq!(scan(core::ops::RangeInclusive::new(1, 0), reverse).selected(None), None);
        assert_eq!(scan(0..=u32::MAX, reverse).selected(None), Some(0..=u32::MAX));
    }
    assert_eq!(scan(0..=u32::MAX, true).selected(Some(1)), Some(u32::MAX..=u32::MAX));
}

#[test]
fn spans_break_bound_ties_and_cover_hulls() {
    for (filter, exact, expected) in [
        (col("block").gt(lit(5_u32)).and(col("block").gt_eq(lit(5_u32))), true, 6..=u32::MAX),
        (col("block").lt(lit(5_u32)).and(col("block").lt_eq(lit(5_u32))), true, 0..=4),
        (col("block").gt(lit(5_u32)).or(col("block").gt_eq(lit(5_u32))), false, 5..=u32::MAX),
        (col("block").lt(lit(5_u32)).or(col("block").lt_eq(lit(5_u32))), false, 0..=5),
        (
            col("block")
                .between(lit(1_u32), lit(5_u32))
                .or(col("block").between(lit(3_u32), lit(9_u32))),
            false,
            1..=9,
        ),
        (col("block").lt(lit(3_u32)).or(col("block").gt(lit(7_u32))), false, 0..=u32::MAX),
        (
            col("block")
                .gt(lit(5_u32))
                .and(col("block").in_list(vec![lit(9_u32), lit(5_u32)], false)),
            false,
            6..=9,
        ),
    ] {
        assert_eq!(crate::block::exact_number_filter(&filter, "block"), exact, "{filter}");
        assert_eq!(
            crate::block::narrowed_bounds(&filter, "block", 0..=u32::MAX),
            Some(expected),
            "{filter}"
        );
    }
    for filter in [
        col("block").eq(lit(5_u32)).or(col("timestamp").gt(lit(0_u64))),
        col("block").in_list(vec![lit(5_u32), lit(9_u32)], true),
        col("block").in_list(vec![lit(5_u32), lit(ScalarValue::UInt32(None))], false),
    ] {
        assert_eq!(crate::block::narrowed_bounds(&filter, "block", 0..=u32::MAX), None, "{filter}");
    }
}
