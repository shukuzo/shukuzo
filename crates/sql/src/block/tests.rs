use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, UInt32Type};
use datafusion::common::ScalarValue;
use datafusion::logical_expr;
use futures::TryStreamExt as _;

use crate::block::set::BlockSet;
use crate::relation::{self, Exact};

type Case = (logical_expr::Expr, fn(u32) -> bool);

/// The blocks `filter` admits, and whether it admits every one of them.
fn admitted(filter: &logical_expr::Expr) -> Option<(BlockSet, bool)> {
    relation::blocks(filter, "block").map(|(blocks, exact)| (blocks, exact == Exact::Yes))
}

#[test]
fn exact_block_integer_filters() {
    let cases: &[Case] = &[
        (logical_expr::col("block").lt(logical_expr::lit(0_u32)), |_| false),
        (logical_expr::col("block").gt(logical_expr::lit(u32::MAX)), |_| false),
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
        (logical_expr::col("block").not_eq(logical_expr::lit(7_u32)), |block| block != 7),
        (
            logical_expr::col("block")
                .eq(logical_expr::lit(4_u32))
                .or(logical_expr::col("block").eq(logical_expr::lit(9_u32))),
            |block| matches!(block, 4 | 9),
        ),
        (
            logical_expr::col("block")
                .not_between(logical_expr::lit(4_u32), logical_expr::lit(9_u32)),
            |block| !(4..=9).contains(&block),
        ),
        (
            logical_expr::col("block")
                .in_list(vec![logical_expr::lit(9_u32), logical_expr::lit(5_u32)], false),
            |block| matches!(block, 5 | 9),
        ),
        (
            logical_expr::col("block")
                .in_list(vec![logical_expr::lit(9_u32), logical_expr::lit(5_u32)], true),
            |block| !matches!(block, 5 | 9),
        ),
    ];
    for blocks in [0..=0, 0..=3, 4..=9, 5..=8, 7..=7, 8..=12, u32::MAX - 2..=u32::MAX] {
        for (filter, predicate) in cases {
            assert!(admitted(filter).unwrap().1, "{filter}");
            let selected = relation::narrowed(
                BlockSet::from(blocks.clone()),
                core::slice::from_ref(filter),
                "block",
            );
            let expected: Vec<_> = blocks.clone().filter(|block| predicate(*block)).collect();
            let selected: Vec<_> = selected.ranges().flatten().collect();
            assert_eq!(selected, expected, "{filter} in {blocks:?}");
        }
    }
    assert_eq!(admitted(&logical_expr::col("block").eq(logical_expr::lit(7.5_f64))), None);
    for (filter, expected) in [
        (
            logical_expr::col("block")
                .gt(logical_expr::lit(5_u32))
                .and(logical_expr::col("block").gt_eq(logical_expr::lit(5_u32))),
            BlockSet::from(6..=u32::MAX),
        ),
        (
            logical_expr::col("block")
                .lt(logical_expr::lit(5_u32))
                .and(logical_expr::col("block").lt_eq(logical_expr::lit(5_u32))),
            BlockSet::from(0..=4),
        ),
        (
            logical_expr::col("block")
                .gt(logical_expr::lit(5_u32))
                .or(logical_expr::col("block").gt_eq(logical_expr::lit(5_u32))),
            BlockSet::from(5..=u32::MAX),
        ),
        (
            logical_expr::col("block")
                .lt(logical_expr::lit(5_u32))
                .or(logical_expr::col("block").lt_eq(logical_expr::lit(5_u32))),
            BlockSet::from(0..=5),
        ),
        (
            logical_expr::col("block")
                .between(logical_expr::lit(1_u32), logical_expr::lit(5_u32))
                .or(logical_expr::col("block")
                    .between(logical_expr::lit(3_u32), logical_expr::lit(9_u32))),
            BlockSet::from(1..=9),
        ),
        (
            logical_expr::col("block")
                .lt(logical_expr::lit(3_u32))
                .or(logical_expr::col("block").gt(logical_expr::lit(7_u32))),
            [0..=2, 8..=u32::MAX].into_iter().collect(),
        ),
        (
            logical_expr::col("block").gt(logical_expr::lit(5_u32)).and(
                logical_expr::col("block")
                    .in_list(vec![logical_expr::lit(9_u32), logical_expr::lit(5_u32)], false),
            ),
            BlockSet::from(9..=9),
        ),
    ] {
        assert_eq!(admitted(&filter), Some((expected, true)), "{filter}");
    }
    // A literal of another type may still be cast: its block is covered, and never complemented.
    let cast = logical_expr::col("block").eq(logical_expr::lit(7_i64));
    assert_eq!(admitted(&cast), Some((BlockSet::from(7..=7), false)));
    for filter in [
        logical_expr::col("block")
            .eq(logical_expr::lit(5_u32))
            .or(logical_expr::col("timestamp").gt(logical_expr::lit(0_u64))),
        logical_expr::col("block").not_eq(logical_expr::lit(7_i64)),
        logical_expr::col("block")
            .in_list(vec![logical_expr::lit(ScalarValue::UInt32(None))], true),
        logical_expr::col("block").in_list(
            vec![logical_expr::lit(5_u32), logical_expr::lit(ScalarValue::UInt32(None))],
            false,
        ),
    ] {
        assert_eq!(admitted(&filter), None, "{filter}");
    }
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
        assert_eq!(admitted(&filter), Some((BlockSet::from(expected), true)), "{filter}");
    }
    let mixed = logical_expr::col("block")
        .between(logical_expr::lit(4_u32), logical_expr::lit(9_u32))
        .and(logical_expr::col("timestamp").gt(logical_expr::lit(0_u64)));
    assert_eq!(admitted(&mixed), Some((BlockSet::from(4..=9), false)));
}

#[tokio::test]
async fn hash_column_from_parent_hash_matches_headers() {
    let (_directory, store, proven, _) = crate::history::tests::store(5, None);
    let first = proven.blocks()[0].header().number;
    let head = crate::session::tests::Head::new(Arc::clone(&store));
    let mut session = head.session(None).unwrap().unwrap();
    let sql = format!(
        "SELECT block, hash, parent_hash FROM blocks WHERE block >= {first} ORDER BY block"
    );
    let batch = crate::history::tests::rows(&mut session, &sql).await;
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
    for order in ["ASC", "DESC"] {
        let sql = format!(
            "SELECT hash FROM blocks WHERE block >= {first} AND block % 2 = 0 ORDER BY block {order}"
        );
        let rows = crate::history::tests::rows(&mut session, &sql).await;
        let mut expected: Vec<_> = proven
            .blocks()
            .iter()
            .filter(|block| block.header().number % 2 == 0)
            .map(|block| Some(block.hash().0))
            .collect();
        if order == "DESC" {
            expected.reverse();
        }
        let hashes = rows.column(0).as_fixed_size_binary();
        assert!(hashes.iter().eq(expected.iter().map(|hash| hash.as_ref().map(|hash| &hash[..]))));
    }
}

#[tokio::test]
async fn hash_equality_pushes_down_to_single_block_or_empty() {
    let (_directory, store, proven, _) = crate::history::tests::store(5, None);
    let head = crate::session::tests::Head::new(Arc::clone(&store));
    let target = &proven.blocks()[2];
    let hit_session = head.session(None).unwrap().unwrap();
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

    let other = &proven.blocks()[0];
    let mut clipped_session = head.session(None).unwrap().unwrap();
    let clipped_control = Arc::clone(clipped_session.control());
    let hash = |block: &shukuzo_store::finality::Finalized| hex::encode(block.hash().as_bytes());
    for conflict in
        [format!("block = {}", other.header().number), format!("hash = X'{}'", hash(other))]
    {
        let sql = format!(
            "SELECT block, hash FROM blocks WHERE {conflict} AND hash = X'{}'",
            hash(target)
        );
        let clipped = crate::history::tests::rows(&mut clipped_session, &sql).await;
        assert_eq!(clipped.num_rows(), 0, "{conflict}");
    }
    assert_eq!(clipped_control.blocks_read(), 0);
    assert_eq!(clipped_control.bytes_fetched(), 0);

    let miss_session = head.session(None).unwrap().unwrap();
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
