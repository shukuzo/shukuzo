use crate::StoreError;
use parity_scale_codec::Encode as _;
use redb::{ReadableTable as _, Table, TableDefinition};
use shukuzo_core::merkle::Entry;

pub(crate) const LIVE: TableDefinition<'_, &'static [u8], u64> =
    TableDefinition::new("live_counts");

/// Whether a key holds a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Presence {
    /// The key holds no value.
    Absent,
    /// The key holds a value.
    Present,
}

impl From<bool> for Presence {
    fn from(present: bool) -> Self {
        if present { Self::Present } else { Self::Absent }
    }
}

pub(crate) fn changed(
    table: &mut Table<'_, &'static [u8], u64>,
    entry: &Entry,
    before: Presence,
    after: Presence,
) -> Result<(), StoreError> {
    if before == after {
        return Ok(());
    }
    let after = after == Presence::Present;
    let entry = entry.encode();
    let count = match table.get(entry.as_slice())? {
        Some(count) => count.value(),
        None => 0,
    };
    let count = if after { count.checked_add(1) } else { count.checked_sub(1) };
    let Some(count) = count else { return Err(StoreError::RecordMismatch) };
    if count == 0 {
        let _ = table.remove(entry.as_slice())?;
    } else {
        let _ = table.insert(entry.as_slice(), count)?;
    }
    Ok(())
}
