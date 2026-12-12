//! The persisted order check for finalized block timestamps.

use super::{Durability, METADATA, Store, StoreError, metadata_row, write_metadata};
use redb::ReadableDatabase as _;

/// A checked prefix from block 1, or the right block of the first non-increasing pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockTimeOrder {
    /// The last block of the verified prefix, with 0 representing an unchecked store.
    Verified(u32),
    /// The first block whose timestamp is not greater than its predecessor's.
    FirstBad(u32),
}

const VERIFIED: u8 = 16;
const FIRST_BAD: u8 = 17;

fn order(verified: Option<u32>, bad: Option<u32>) -> Result<BlockTimeOrder, StoreError> {
    match (verified, bad) {
        (None, Some(block)) if block >= 2 => Ok(BlockTimeOrder::FirstBad(block)),
        (verified, None) => Ok(BlockTimeOrder::Verified(verified.unwrap_or(0))),
        _ => Err(StoreError::RecordMismatch),
    }
}

impl BlockTimeOrder {
    /// Reads the last committed timestamp check from the store's metadata.
    pub(crate) fn read(store: &Store) -> Result<Self, StoreError> {
        let read = store.core.db.begin_read()?;
        let table = read.open_table(METADATA)?;
        order(metadata_row(&table, VERIFIED)?, metadata_row(&table, FIRST_BAD)?)
    }

    /// Extends the checked prefix or records its first reversal. The caller verified the
    /// finalized timestamps against a single captured view. The commit is not flushed: the order
    /// derives again from the kept timestamps, so a crash that loses it loses nothing recovery
    /// needs, and the next flushed commit carries it.
    pub(crate) fn record(store: &Store, checked: Self) -> Result<Self, StoreError> {
        let _writing_guard = store.core.writing.lock();
        let write = store.core.db.begin_write()?;
        {
            let mut table = write.open_table(METADATA)?;
            let already = order(metadata_row(&table, VERIFIED)?, metadata_row(&table, FIRST_BAD)?)?;
            match (already, checked) {
                (Self::FirstBad(left), Self::FirstBad(right)) if right < left && right >= 2 => {
                    write_metadata(&mut table, FIRST_BAD, Some(right))?;
                }
                (Self::Verified(left), Self::Verified(right)) if left < right => {
                    write_metadata(&mut table, VERIFIED, Some(right))?;
                }
                (Self::FirstBad(_), _) | (Self::Verified(_), Self::Verified(_)) => {
                    return Ok(already);
                }
                (Self::Verified(_), Self::FirstBad(right)) if right >= 2 => {
                    write_metadata(&mut table, VERIFIED, None)?;
                    write_metadata(&mut table, FIRST_BAD, Some(right))?;
                }
                _ => return Err(StoreError::RecordMismatch),
            }
        }
        store.core.publish(write, store.core.facts(), Durability::Unflushed)?;
        Ok(checked)
    }
}
