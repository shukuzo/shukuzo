use std::sync::Arc;

use arrow::datatypes::Schema;
use datafusion::catalog::TableProvider as _;
use datafusion::common::ScalarValue;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{self, TableProviderFilterPushDown};

use crate::block::{BlocksColumn, BlocksTable};

type Case = (logical_expr::Expr, fn(u32) -> bool);

#[test]
fn exact_block_integer_filters() {
    for (filter, expected) in [
        (logical_expr::col("block").gt(logical_expr::lit(0_u32)), 1..=u32::MAX),
        (logical_expr::col("block").lt(logical_expr::lit(u32::MAX)), 0..=u32::MAX - 1),
        (
            logical_expr::col("block").lt(logical_expr::lit(0_u32)),
            core::ops::RangeInclusive::new(1, 0),
        ),
        (
            logical_expr::col("block").gt(logical_expr::lit(u32::MAX)),
            core::ops::RangeInclusive::new(1, 0),
        ),
        (logical_expr::lit(7_u32).lt(logical_expr::col("block")), 8..=u32::MAX),
        (
            logical_expr::col("block").between(logical_expr::lit(4_u32), logical_expr::lit(9_u32)),
            4..=9,
        ),
        (
            logical_expr::col("block")
                .gt_eq(logical_expr::lit(4_u32))
                .and(logical_expr::col("block").lt_eq(logical_expr::lit(9_u32))),
            4..=9,
        ),
    ] {
        assert_eq!(crate::block::exact_bounds(&filter, "block", 0..=u32::MAX), Some(expected));
    }
    let cases: &[Case] = &[
        (logical_expr::col("block").gt(logical_expr::lit(0_u32)), |block| block > 0),
        (logical_expr::col("block").lt(logical_expr::lit(u32::MAX)), |block| block < u32::MAX),
        (logical_expr::col("block").gt_eq(logical_expr::lit(4_u32)), |block| block >= 4),
        (logical_expr::col("block").lt_eq(logical_expr::lit(9_u32)), |block| block <= 9),
        (logical_expr::col("block").eq(logical_expr::lit(7_u32)), |block| block == 7),
        (logical_expr::col("block").eq(logical_expr::lit(0_u32)), |block| block == 0),
        (logical_expr::col("block").eq(logical_expr::lit(u32::MAX)), |block| block == u32::MAX),
        (logical_expr::lit(7_u32).lt(logical_expr::col("block")), |block| 7 < block),
        (logical_expr::lit(7_u32).lt_eq(logical_expr::col("block")), |block| 7 <= block),
        (logical_expr::lit(7_u32).gt(logical_expr::col("block")), |block| 7 > block),
        (logical_expr::lit(7_u32).gt_eq(logical_expr::col("block")), |block| 7 >= block),
        (
            logical_expr::col("block").between(logical_expr::lit(4_u32), logical_expr::lit(9_u32)),
            |block| (4..=9).contains(&block),
        ),
        (
            logical_expr::col("block")
                .gt_eq(logical_expr::lit(4_u32))
                .and(logical_expr::col("block").lt_eq(logical_expr::lit(9_u32))),
            |block| (4..=9).contains(&block),
        ),
        (
            logical_expr::col("block")
                .gt(logical_expr::lit(8_u32))
                .and(logical_expr::col("block").lt(logical_expr::lit(6_u32))),
            |_| false,
        ),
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
        logical_expr::col("block").eq(logical_expr::lit(7.5_f64)),
        logical_expr::col("block").eq(logical_expr::lit(7_i64)),
        logical_expr::col("block").not_eq(logical_expr::lit(7_u32)),
        logical_expr::col("block")
            .eq(logical_expr::lit(4_u32))
            .or(logical_expr::col("block").eq(logical_expr::lit(9_u32))),
        logical_expr::col("block").not_between(logical_expr::lit(4_u32), logical_expr::lit(9_u32)),
    ] {
        assert!(!crate::block::exact_number_filter(&filter, "block"));
    }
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
            view: preparation.view().clone(),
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
        view: preparation.view().clone(),
        source: preparation.blocks().unwrap(),
        range: 4093..=4093,
        state: Arc::clone(preparation.source()),
        execution: Some(Arc::clone(preparation.source())),
        columns: BlocksColumn::ALL.to_vec(),
        schema: crate::block::fields(),
        reverse: false,
        limit: None,
    };
    let in_hull = logical_expr::col("number")
        .in_list(vec![logical_expr::lit(5_u32), logical_expr::lit(9_u32)], false);
    let or_hull = logical_expr::col("number")
        .eq(logical_expr::lit(5_u32))
        .or(logical_expr::col("number").eq(logical_expr::lit(9_u32)));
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
        (
            logical_expr::col("number").between(logical_expr::lit(1_u32), logical_expr::lit(3_u32)),
            TableProviderFilterPushDown::Exact,
        ),
        (
            logical_expr::col("number").not_eq(logical_expr::lit(2_u32)),
            TableProviderFilterPushDown::Unsupported,
        ),
        (
            logical_expr::col("number")
                .eq(logical_expr::lit(1_u32))
                .or(logical_expr::col("number").eq(logical_expr::lit(3_u32))),
            TableProviderFilterPushDown::Inexact,
        ),
        (in_hull, TableProviderFilterPushDown::Inexact),
        (
            logical_expr::col("number").gt(logical_expr::lit(0.5_f64)),
            TableProviderFilterPushDown::Unsupported,
        ),
        (logical_expr::col("timestamp"), TableProviderFilterPushDown::Unsupported),
        (
            logical_expr::col("timestamp")
                .gt_eq(logical_expr::lit(ScalarValue::TimestampMillisecond(Some(5), None))),
            TableProviderFilterPushDown::Exact,
        ),
        (
            logical_expr::col("timestamp").gt_eq(logical_expr::lit(5_i64)),
            TableProviderFilterPushDown::Unsupported,
        ),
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
        view: preparation.view().clone(),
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
        (
            logical_expr::col("block")
                .gt(logical_expr::lit(5_u32))
                .and(logical_expr::col("block").gt_eq(logical_expr::lit(5_u32))),
            true,
            6..=u32::MAX,
        ),
        (
            logical_expr::col("block")
                .lt(logical_expr::lit(5_u32))
                .and(logical_expr::col("block").lt_eq(logical_expr::lit(5_u32))),
            true,
            0..=4,
        ),
        (
            logical_expr::col("block")
                .gt(logical_expr::lit(5_u32))
                .or(logical_expr::col("block").gt_eq(logical_expr::lit(5_u32))),
            false,
            5..=u32::MAX,
        ),
        (
            logical_expr::col("block")
                .lt(logical_expr::lit(5_u32))
                .or(logical_expr::col("block").lt_eq(logical_expr::lit(5_u32))),
            false,
            0..=5,
        ),
        (
            logical_expr::col("block")
                .between(logical_expr::lit(1_u32), logical_expr::lit(5_u32))
                .or(logical_expr::col("block")
                    .between(logical_expr::lit(3_u32), logical_expr::lit(9_u32))),
            false,
            1..=9,
        ),
        (
            logical_expr::col("block")
                .lt(logical_expr::lit(3_u32))
                .or(logical_expr::col("block").gt(logical_expr::lit(7_u32))),
            false,
            0..=u32::MAX,
        ),
        (
            logical_expr::col("block").gt(logical_expr::lit(5_u32)).and(
                logical_expr::col("block")
                    .in_list(vec![logical_expr::lit(9_u32), logical_expr::lit(5_u32)], false),
            ),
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
        logical_expr::col("block")
            .eq(logical_expr::lit(5_u32))
            .or(logical_expr::col("timestamp").gt(logical_expr::lit(0_u64))),
        logical_expr::col("block")
            .in_list(vec![logical_expr::lit(5_u32), logical_expr::lit(9_u32)], true),
        logical_expr::col("block").in_list(
            vec![logical_expr::lit(5_u32), logical_expr::lit(ScalarValue::UInt32(None))],
            false,
        ),
    ] {
        assert_eq!(crate::block::narrowed_bounds(&filter, "block", 0..=u32::MAX), None, "{filter}");
    }
}
