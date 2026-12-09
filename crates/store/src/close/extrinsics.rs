use core::ops::RangeInclusive;

use crate::StoreError;

/// Streams native body rows, one admitted row per block holding the block's body row as it is.
/// A block whose body the table no longer holds is one of `pins` holds.
pub(crate) fn rows(
    table: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    bodies: &redb::ReadOnlyTable<crate::block::Key, &'static [u8]>,
    blocks: RangeInclusive<u32>,
    committed: u32,
    pins: &[(u32, crate::pin::Pin<'_>)],
    allowance: usize,
) -> Result<impl Iterator<Item = Result<crate::file::raw::Row, StoreError>>, StoreError> {
    let rows = crate::block::rows_in(table, blocks, committed)?;
    Ok(rows.filter_map(move |row| body_row(row, bodies, pins, allowance).transpose()))
}

/// The body row of the block `row` names, or `None` for a header-only row.
fn body_row(
    row: Result<
        (
            redb::AccessGuard<'static, crate::block::Key>,
            redb::AccessGuard<'static, crate::block::Row<'static>>,
        ),
        redb::StorageError,
    >,
    bodies: &redb::ReadOnlyTable<crate::block::Key, &'static [u8]>,
    pins: &[(u32, crate::pin::Pin<'_>)],
    allowance: usize,
) -> Result<Option<crate::file::raw::Row>, StoreError> {
    let (key, row) = row?;
    let key = key.value();
    // Header-only rows add no body; the writer merges the closed body sources holding theirs
    // with the rows streamed here.
    let Some(version) = crate::block::version(row.value().body) else {
        if !pins.iter().any(|(_, pin)| pin.range().contains(&key.number)) {
            return Err(StoreError::MissingRecord);
        }
        return Ok(None);
    };
    // reason: import checked each body against its header's extrinsics root.
    let Some(body) = bodies.get(key)? else { return Err(StoreError::MissingRecord) };
    crate::file::raw::body(key.number, version, &[body.value()], allowance).map(Some)
}

#[cfg(test)]
mod tests;
