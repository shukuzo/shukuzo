use crate::error::external;
use crate::session::control::StatementControl;
use datafusion::common::{DataFusionError, Result};
use shukuzo_store::{BlockTimeOrder, Store, code, import};

/// Bounds the amount of materialized timestamp history per order-check read.
const CHECK_WINDOW: u32 = 256;

pub(crate) fn resolve(
    store: &Store,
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
    let order = store.block_time_order().map_err(external("TIMESTAMP AS OF"))?;
    admit_order(order, head)?;
    blocks.require_timestamp_states(&(1..=head)).map_err(external("TIMESTAMP AS OF"))?;
    if let BlockTimeOrder::Verified(last) = order
        && last < head
    {
        let observed = verify(blocks, codes, last, head, control, &mut charge)?;
        let recorded =
            store.record_block_time_order(observed).map_err(external("TIMESTAMP AS OF"))?;
        admit_order(recorded, head)?;
    }
    let low = at(blocks, codes, 1, &mut charge)?;
    let high = at(blocks, codes, head, &mut charge)?;
    if time < low || time >= high {
        return Err(outside(head));
    }
    let mut lower = 1;
    let mut upper = head;
    while upper - lower > 1 {
        control.check()?;
        let mid = lower.midpoint(upper);
        if at(blocks, codes, mid, &mut charge)? <= time {
            lower = mid;
        } else {
            upper = mid;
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

fn missing(block: u64) -> DataFusionError {
    DataFusionError::Plan(format!("TIMESTAMP AS OF requires a timestamp at block {block}"))
}

fn at(
    blocks: &import::Blocks,
    codes: &code::Capture,
    block: u32,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<i64> {
    let mut window = charge.split(0);
    let rows = super::timestamps(blocks, codes, block..=block, &mut window)
        .map_err(external("TIMESTAMP AS OF"))?;
    let Some(value) = rows.first().and_then(|row| row.value) else {
        return Err(missing(u64::from(block)));
    };
    Ok(value)
}

fn verify(
    blocks: &import::Blocks,
    codes: &code::Capture,
    last: u32,
    head: u32,
    control: &StatementControl,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<BlockTimeOrder> {
    let mut previous = if last == 0 { None } else { Some(at(blocks, codes, last, charge)?) };
    // reason: `last` is less than the session head.
    let mut first = last + 1;
    loop {
        control.check()?;
        let end = first.saturating_add(CHECK_WINDOW - 1).min(head);
        let mut window = charge.split(0);
        let rows = super::timestamps(blocks, codes, first..=end, &mut window)
            .map_err(external("TIMESTAMP AS OF"))?;
        let mut next = u64::from(first);
        for row in rows {
            let block = *row.blocks.start();
            if u64::from(block) != next {
                return Err(missing(next));
            }
            let Some(time) = row.value else { return Err(missing(u64::from(block))) };
            if previous.is_some_and(|previous| previous >= time) {
                return Ok(BlockTimeOrder::FirstBad(block));
            }
            if row.blocks.start() != row.blocks.end() {
                return Ok(BlockTimeOrder::FirstBad(block + 1));
            }
            previous = Some(time);
            next = u64::from(block) + 1;
        }
        if next <= u64::from(end) {
            return Err(missing(next));
        }
        if end == head {
            return Ok(BlockTimeOrder::Verified(head));
        }
        first = end + 1;
    }
}
