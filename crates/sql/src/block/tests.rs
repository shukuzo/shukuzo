use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, Schema, UInt32Type};
use datafusion::catalog::TableProvider as _;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{self, TableProviderFilterPushDown};
use futures::TryStreamExt as _;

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

#[test]
fn blocks_push_exact_ranges_and_inexact_hulls() {
    let (_directory, store, proven, _) = crate::history::tests::store(1, None);
    let head = proven.blocks().last().unwrap();
    let view = store.read_view();
    let source = BlocksTable {
        client: crate::boundary::tests::connect(view, head).unwrap(),
        name: "blocks".into(),
        range: 4093..=4093,
        columns: BlocksColumn::ALL.to_vec(),
        schema: crate::block::fields(),
        reverse: false,
        limit: None,
    };
    let in_hull = logical_expr::col("block")
        .in_list(vec![logical_expr::lit(5_u32), logical_expr::lit(9_u32)], false);
    let or_hull = logical_expr::col("block")
        .eq(logical_expr::lit(5_u32))
        .or(logical_expr::col("block").eq(logical_expr::lit(9_u32)));
    for filter in [&in_hull, &or_hull] {
        assert!(!crate::block::exact_number_filter(filter, "block"), "{filter}");
        assert_eq!(crate::block::exact_bounds(filter, "block", 0..=u32::MAX), None, "{filter}");
        assert_eq!(
            crate::block::narrowed_bounds(filter, "block", 0..=u32::MAX),
            Some(5..=9),
            "{filter}"
        );
    }
    for filter in [
        logical_expr::col("block").between(logical_expr::lit(1_u32), logical_expr::lit(3_u32)),
        logical_expr::col("block").not_eq(logical_expr::lit(2_u32)),
        logical_expr::col("block")
            .eq(logical_expr::lit(1_u32))
            .or(logical_expr::col("block").eq(logical_expr::lit(3_u32))),
        in_hull,
        logical_expr::col("block").gt(logical_expr::lit(0.5_f64)),
        logical_expr::col("timestamp"),
        logical_expr::col("timestamp")
            .gt_eq(logical_expr::lit(ScalarValue::TimestampMillisecond(Some(5), None))),
        logical_expr::col("timestamp").gt_eq(logical_expr::lit(5_i64)),
    ] {
        assert_eq!(
            source.supports_filters_pushdown(&[&filter]).unwrap(),
            [TableProviderFilterPushDown::Exact],
            "{filter}"
        );
    }
}

#[test]
fn selected_numbers_follow_the_reading_order_and_the_limit() {
    let (_directory, store, proven, _) = crate::history::tests::store(1, None);
    let head = proven.blocks().last().unwrap();
    let client = crate::boundary::tests::connect(store.read_view(), head).unwrap();
    let scan = |range, reverse| BlocksTable {
        client: Arc::clone(&client),
        name: "blocks".into(),
        range,
        columns: vec![BlocksColumn::Block],
        schema: Arc::new(Schema::new(vec![BlocksColumn::Block.field()])),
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
fn widening_casts_and_single_side_and_narrow_block_spans() {
    let cast_i64 = logical_expr::cast(logical_expr::col("block"), DataType::Int64);
    let cast_u64 = logical_expr::cast(logical_expr::col("block"), DataType::UInt64);
    for (filter, expected) in [
        (cast_i64.clone().between(logical_expr::lit(4_i64), logical_expr::lit(9_i64)), 4..=9),
        (cast_i64.clone().eq(logical_expr::lit(-1_i64)), core::ops::RangeInclusive::new(1, 0)),
        (
            cast_i64.clone().gt(logical_expr::lit(5_000_000_000_i64)),
            core::ops::RangeInclusive::new(1, 0),
        ),
        (
            cast_i64.gt_eq(logical_expr::lit(-5_i64)).and(
                logical_expr::cast(logical_expr::col("block"), DataType::Int64)
                    .lt_eq(logical_expr::lit(9_i64)),
            ),
            0..=9,
        ),
        (cast_u64.between(logical_expr::lit(2_u64), logical_expr::lit(6_u64)), 2..=6),
    ] {
        assert_eq!(crate::block::exact_bounds(&filter, "block", 0..=u32::MAX), Some(expected));
    }
    let mixed = logical_expr::col("block")
        .between(logical_expr::lit(4_u32), logical_expr::lit(9_u32))
        .and(logical_expr::col("timestamp").gt(logical_expr::lit(0_u64)));
    assert!(!crate::block::exact_number_filter(&mixed, "block"));
    assert_eq!(crate::block::narrowed_bounds(&mixed, "block", 0..=u32::MAX), Some(4..=9));
}

#[tokio::test]
async fn hash_column_from_parent_hash_matches_headers() {
    let (_directory, store, proven, _) = crate::history::tests::store(5, None);
    let first = proven.blocks()[0].header().number;
    let head = crate::session::tests::Head::new(Arc::clone(&store));
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let batches = session
        .stream(
            &format!(
                "SELECT block, hash, parent_hash FROM blocks WHERE block >= {first} ORDER BY block"
            ),
            Vec::new(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let numbers = batch.column(0).as_primitive::<UInt32Type>();
    let hashes = batch.column(1).as_fixed_size_binary();
    let parents = batch.column(2).as_fixed_size_binary();
    assert_eq!(batch.num_rows(), proven.blocks().len());
    for (row, expected) in proven.blocks().iter().enumerate() {
        assert_eq!(numbers.value(row), expected.header().number);
        assert_eq!(hashes.value(row), expected.hash().as_bytes());
        if row > 0 {
            assert_eq!(parents.value(row), hashes.value(row - 1));
        }
    }
}

#[tokio::test]
async fn hash_equality_pushes_down_to_single_block_or_empty() {
    let (_directory, store, proven, _) = crate::history::tests::store(5, None);
    let head = crate::session::tests::Head::new(Arc::clone(&store));
    let target = &proven.blocks()[2];
    let hit_session = head.session(None, 64 << 20).unwrap().unwrap();
    let hit_control = Arc::clone(hit_session.control());
    let hit_batches = hit_session
        .stream(
            &format!(
                "SELECT block, hash FROM blocks WHERE block >= {} AND hash = X'{}'",
                proven.blocks()[0].header().number,
                hex::encode(target.hash().as_bytes())
            ),
            Vec::new(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let hit = arrow::compute::concat_batches(&hit_batches[0].schema(), &hit_batches).unwrap();
    assert_eq!(hit.num_rows(), 1);
    assert_eq!(hit.column(0).as_primitive::<UInt32Type>().value(0), target.header().number);
    assert_eq!(hit.column(1).as_fixed_size_binary().value(0), target.hash().as_bytes());
    assert_eq!(hit_control.blocks_read(), 1);

    let other = proven.blocks()[0].header().number;
    let clipped_session = head.session(None, 64 << 20).unwrap().unwrap();
    let clipped_control = Arc::clone(clipped_session.control());
    let clipped_batches = clipped_session
        .stream(
            &format!(
                "SELECT block, hash FROM blocks WHERE block = {other} AND hash = X'{}'",
                hex::encode(target.hash().as_bytes())
            ),
            Vec::new(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(clipped_batches.iter().all(|batch| batch.num_rows() == 0));
    assert_eq!(clipped_control.blocks_read(), 0);
    assert_eq!(clipped_control.bytes_fetched(), 0);

    let miss_session = head.session(None, 64 << 20).unwrap().unwrap();
    let miss_control = Arc::clone(miss_session.control());
    let miss_batches = miss_session
        .stream(
            &format!(
                "SELECT block FROM blocks WHERE block >= {} AND hash = \
                 X'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'",
                proven.blocks()[0].header().number
            ),
            Vec::new(),
        )
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(miss_batches.iter().all(|batch| batch.num_rows() == 0));
    assert_eq!(miss_control.blocks_read(), 0);
}

#[tokio::test]
async fn filtered_hashes_share_one_header_read_and_release_the_capture() {
    let (_directory, store, proven, _) = crate::history::tests::store(1, None);
    let (socket, server) = crate::boundary::tests::pair(store.read_view());
    let requests = crate::probe::tests::Watch::requests(&socket);
    let client = Arc::new(crate::boundary::Client::connect(socket).unwrap().unwrap());
    let expected = &proven.blocks()[1..];
    let range = expected[0].header().number..=expected[2].header().number;
    let blocks = crate::block::provider(client, "blocks".into(), range).unwrap();
    let context = datafusion::prelude::SessionContext::new();
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    let skipped = hex::encode(expected[1].header().parent_hash);
    let rows = crate::history::tests::runtimes::collect(
        &context,
        &format!("SELECT hash FROM blocks WHERE parent_hash <> X'{skipped}' ORDER BY block DESC"),
    )
    .await;
    assert_eq!(rows.num_rows(), 2);
    let hashes = rows.column(0).as_fixed_size_binary();
    assert_eq!(hashes.value(0), expected[2].hash().as_bytes());
    assert_eq!(hashes.value(1), expected[0].hash().as_bytes());
    assert_eq!(requests.passes(), 3);
    drop(context);
    server.join().unwrap().unwrap();
}
