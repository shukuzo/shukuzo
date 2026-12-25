use parity_scale_codec::Encode as _;
use redb::{ReadableTable as _, Table, TableDefinition};
use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::store::view::View;

pub(crate) const LIVE: TableDefinition<'_, &'static [u8], u64> =
    TableDefinition::new("live_counts");

/// The live keys `entry` holds after the last block applied to `view`.
pub(crate) fn live(view: &View, entry: &Entry) -> Result<u64, StoreError> {
    let encoded = entry.encode();
    #[expect(
        clippy::disallowed_methods,
        reason = "`add` removes zero counts, so an entry without one holds no live key"
    )]
    let count =
        view.read.open_table(LIVE)?.get(encoded.as_slice())?.map_or(0, |count| count.value());
    Ok(count)
}

/// Adds `delta` to `entry`'s live count, removing a count that reaches zero.
pub(crate) fn add(
    table: &mut Table<'_, &'static [u8], u64>,
    entry: &Entry,
    delta: i64,
) -> Result<(), StoreError> {
    if delta == 0 {
        return Ok(());
    }
    let entry = entry.encode();
    let count = match table.get(entry.as_slice())? {
        Some(count) => count.value(),
        None => 0,
    };
    let Some(count) = count.checked_add_signed(delta) else {
        return Err(StoreError::RecordMismatch);
    };
    if count == 0 {
        let _ = table.remove(entry.as_slice())?;
    } else {
        let _ = table.insert(entry.as_slice(), count)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use redb::ReadableTable as _;
    use shukuzo_core::merkle::Entry;

    use crate::StoreError;
    use crate::store::counts;

    /// An entry's count moves by the net change of its keys, and leaves the table at zero.
    #[test]
    fn live_count_adds_a_net_delta() {
        let directory = shukuzo_test_utils::directory::scratch();
        let database = redb::Database::create(directory.path().join("live.redb")).unwrap();
        let write = database.begin_write().unwrap();
        let mut live = write.open_table(counts::LIVE).unwrap();
        let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
        let other = Entry::Main(Entry::of(&[8; 32]).into_owned());
        let rows = |live: &redb::Table<'_, &'static [u8], u64>| {
            live.iter().unwrap().map(|row| row.unwrap().1.value()).collect::<Vec<_>>()
        };

        counts::add(&mut live, &entry, 3).unwrap();
        assert_eq!(rows(&live), [3]);
        counts::add(&mut live, &entry, -3).unwrap();
        assert_eq!(rows(&live), [0_u64; 0], "a count that reaches zero leaves the table");
        assert!(matches!(counts::add(&mut live, &other, -1), Err(StoreError::RecordMismatch)));
        counts::add(&mut live, &other, 0).unwrap();
        assert_eq!(rows(&live), [0_u64; 0], "a zero delta writes no row");
    }
}
