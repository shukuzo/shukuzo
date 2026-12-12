use crate::error::external;
use crate::relation::Span;
use crate::session::control::StatementControl;
use core::ops::{Bound, RangeInclusive};
use datafusion::common::{DataFusionError, Result};
use parking_lot::Mutex;
use shukuzo_core::memory::Charge;
use shukuzo_store::{BlockTimeOrder, BlockTimes, Store, StoreError, code, import};
use sp_core::traits::CallContext;
use std::sync::Arc;

/// Bounds the amount of materialized timestamp history per order-check read.
const CHECK_WINDOW: u32 = 256;

/// Extends the store's record of its block-time order through its finalized head.
///
/// The node's closing worker is the one caller; a statement reads the record and checks the
/// blocks above it in memory. Refused only where the store cannot record the order.
pub fn record_finalized_order(store: &Arc<Store>) -> Result<(), StoreError> {
    // reason: times this node cannot read have no order to record, and the statement that asks
    // for them reports why.
    let Ok(Some(order)) = finalized_order(store) else { return Ok(()) };
    store.record_block_time_order(order).map(drop)
}

/// The store's record of its block-time order extended through its finalized head; none where
/// the record already says it.
fn finalized_order(store: &Arc<Store>) -> Result<Option<BlockTimeOrder>> {
    let view = store.read_view();
    let Some(head) = view.finalized(None).map_err(external("block times"))? else {
        return Ok(None);
    };
    let end = head.header().number;
    let BlockTimeOrder::Verified(last) =
        store.block_time_order().map_err(external("block times"))?
    else {
        return Ok(None);
    };
    if last >= end {
        return Ok(None);
    }
    // Block 0 has no time, and the time of `last` is the one the next block's must exceed.
    let timed = last.max(1)..=end;
    let blocks = view
        .blocks(&head, timed.clone(), None, BlockTimes::Included)
        .map_err(external("block times"))?;
    blocks.require_timestamp_states(&timed).map_err(external("block times"))?;
    let codes = view
        .code_history(&head, last.saturating_sub(1)..=end, CallContext::Offchain, None)
        .map_err(external("block times"))?;
    let mut charge = codes.charge().map_err(external("block times"))?;
    let order = verify(&blocks, &codes, last, end, || Ok(()), &mut charge)?;
    if order == BlockTimeOrder::Verified(last) { Ok(None) } else { Ok(Some(order)) }
}

pub(crate) fn resolve(
    order: BlockTimeOrder,
    blocks: &import::Blocks,
    codes: &code::Capture,
    time: i64,
    control: &StatementControl,
) -> Result<u32> {
    let head = *blocks.blocks().end();
    if head < 2 {
        return Err(outside(head));
    }
    let mut charge = codes.charge().map_err(external("TIMESTAMP AS OF"))?;
    admit_order(order, head)?;
    blocks.require_timestamp_states(&(1..=head)).map_err(external("TIMESTAMP AS OF"))?;
    let order = extended(order, blocks, codes, head, || control.check(), &mut charge)?;
    admit_order(order, head)?;
    if let BlockTimeOrder::Verified(last) = order
        && last < head
    {
        // reason: `last` is below the session head.
        return Err(missing(last + 1));
    }
    let after = first(blocks, codes, 1..=head, |at| at > time, control, &mut charge)?;
    if after == 1 || after > head {
        return Err(outside(head));
    }
    Ok(after - 1)
}

/// Whether `narrowed` selects exactly the blocks a time bound admits among those through `end`:
/// the node keeps timestamp state from block 1 and their times strictly increase. `order` is the
/// statement's one reading of the store's record; the blocks above it are checked in memory.
pub(crate) fn covered(
    order: &Mutex<BlockTimeOrder>,
    blocks: &import::Blocks,
    codes: &code::Capture,
    end: u32,
    control: &StatementControl,
) -> Result<bool> {
    if blocks.require_timestamp_states(&(1..=end)).is_err() {
        return Ok(false);
    }
    let mut held = order.lock();
    let mut charge = codes.charge().map_err(external("block times"))?;
    *held = extended(*held, blocks, codes, end, || control.check(), &mut charge)?;
    Ok(matches!(*held, BlockTimeOrder::Verified(last) if last >= end))
}

/// The blocks of `range` whose time lies in `times`. The range stays whole where the node keeps
/// no timestamp state from block 1 or the times do not strictly increase through its end, since
/// no order holds there.
pub(crate) fn narrowed(
    order: &Mutex<BlockTimeOrder>,
    blocks: &import::Blocks,
    codes: &code::Capture,
    range: RangeInclusive<u32>,
    times: &Span<i64>,
    control: &StatementControl,
) -> Result<RangeInclusive<u32>> {
    let end = *range.end();
    if !covered(order, blocks, codes, end, control)? {
        return Ok(range);
    }
    let mut charge = codes.charge().map_err(external("block times"))?;
    // Block 0 has no time.
    let timed = (*range.start()).max(1)..=end;
    let start = match times.low {
        Bound::Unbounded => *timed.start(),
        Bound::Included(time) => {
            first(blocks, codes, timed, |at| at >= time, control, &mut charge)?
        }
        Bound::Excluded(time) => first(blocks, codes, timed, |at| at > time, control, &mut charge)?,
    };
    // reason: `first` returns at most the block after `end`, a block the session holds.
    let after = match times.high {
        Bound::Unbounded => end + 1,
        Bound::Included(time) => {
            first(blocks, codes, start..=end, |at| at > time, control, &mut charge)?
        }
        Bound::Excluded(time) => {
            first(blocks, codes, start..=end, |at| at >= time, control, &mut charge)?
        }
    };
    // reason: `after` is at least `start`, which is at least 1.
    Ok(start..=after - 1)
}

/// `order` with its verified prefix extended through `end`.
fn extended(
    order: BlockTimeOrder,
    blocks: &import::Blocks,
    codes: &code::Capture,
    end: u32,
    check: impl Fn() -> Result<()>,
    charge: &mut Charge,
) -> Result<BlockTimeOrder> {
    match order {
        BlockTimeOrder::Verified(last) if last < end => {
            verify(blocks, codes, last, end, check, charge)
        }
        BlockTimeOrder::Verified(_) | BlockTimeOrder::FirstBad(_) => Ok(order),
    }
}

/// The first block of `range` whose time satisfies `after`, or the block after its end. The
/// times of `range` strictly increase, so `after` holds from that block on.
fn first(
    blocks: &import::Blocks,
    codes: &code::Capture,
    range: RangeInclusive<u32>,
    after: impl Fn(i64) -> bool,
    control: &StatementControl,
    charge: &mut Charge,
) -> Result<u32> {
    // reason: the session head ends `range`, and its successor fits a block number.
    let (mut lower, mut upper) = (*range.start(), *range.end() + 1);
    while lower < upper {
        control.check()?;
        let mid = lower.midpoint(upper);
        if after(at(blocks, codes, mid, charge)?) {
            upper = mid;
        } else {
            // reason: `mid` is below `upper`.
            lower = mid + 1;
        }
    }
    Ok(lower)
}

fn admit_order(order: BlockTimeOrder, head: u32) -> Result<()> {
    if let BlockTimeOrder::FirstBad(right) = order
        && right <= head
    {
        return Err(DataFusionError::Plan(format!(
            "TIMESTAMP AS OF requires strictly increasing block times; blocks {} and {right} are out of order",
            right - 1
        )));
    }
    Ok(())
}

fn outside(head: u32) -> DataFusionError {
    DataFusionError::Plan(format!(
        "TIMESTAMP AS OF requires a time at or after block 1 and before the session block {head}"
    ))
}

fn missing(block: u32) -> DataFusionError {
    DataFusionError::Plan(format!("block times require a timestamp at block {block}"))
}

fn at(
    blocks: &import::Blocks,
    codes: &code::Capture,
    block: u32,
    charge: &mut Charge,
) -> Result<i64> {
    let mut window = charge.split(0);
    let rows = super::timestamps(blocks, codes, block..=block, &mut window)
        .map_err(external("block times"))?;
    let Some(value) = rows.first().and_then(|row| row.value) else {
        return Err(missing(block));
    };
    Ok(value)
}

/// The order of the times of blocks `1..=head`, whose first `last` strictly increase: the prefix
/// through `head`, a shorter one that ends before a block with no time, or the first reversal.
fn verify(
    blocks: &import::Blocks,
    codes: &code::Capture,
    last: u32,
    head: u32,
    check: impl Fn() -> Result<()>,
    charge: &mut Charge,
) -> Result<BlockTimeOrder> {
    let mut previous = if last == 0 { None } else { Some(at(blocks, codes, last, charge)?) };
    let mut reached = last;
    while reached < head {
        check()?;
        let end = reached.saturating_add(CHECK_WINDOW).min(head);
        let mut window = charge.split(0);
        // reason: `reached` is below `head`.
        let rows = super::timestamps(blocks, codes, reached + 1..=end, &mut window)
            .map_err(external("block times"))?;
        for row in rows {
            let block = *row.blocks.start();
            // reason: `reached` is below `head`.
            let Some(time) = row.value.filter(|_| block == reached + 1) else {
                return Ok(BlockTimeOrder::Verified(reached));
            };
            if previous.is_some_and(|previous| previous >= time) {
                return Ok(BlockTimeOrder::FirstBad(block));
            }
            if row.blocks.start() != row.blocks.end() {
                // reason: the run's end, a block the capture holds, is above `block`.
                return Ok(BlockTimeOrder::FirstBad(block + 1));
            }
            previous = Some(time);
            reached = block;
        }
        if reached < end {
            return Ok(BlockTimeOrder::Verified(reached));
        }
    }
    Ok(BlockTimeOrder::Verified(reached))
}
