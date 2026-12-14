use core::ops::RangeInclusive;

use crate::StoreError;

/// Streams authenticated headers and justifications in committed block order.
pub(crate) fn rows(
    table: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    pins: &[(u32, crate::pin::Pin<'_>)],
    blocks: RangeInclusive<u32>,
    committed: u32,
    allowance: usize,
) -> Result<impl Iterator<Item = Result<crate::file::raw::Row, StoreError>>, StoreError> {
    let live = crate::block::rows_in(table, blocks.clone(), committed)?
        .map(move |row| live_row(row, allowance));
    Ok(merge(live, pins, blocks, allowance))
}

/// The native row of a block the table holds.
fn live_row(
    row: Result<
        (
            redb::AccessGuard<'static, crate::block::Key>,
            redb::AccessGuard<'static, crate::block::Row<'static>>,
        ),
        redb::StorageError,
    >,
    allowance: usize,
) -> Result<crate::file::raw::Row, StoreError> {
    let (key, row) = row?;
    let crate::block::Row { header, proofs, body: _, revision: _ } = row.value();
    crate::file::raw::block(key.value().number, header, proofs, allowance)
}

/// Merges native keys in order, keeping the current row when a stored key is repeated.
pub(crate) fn merge<Live: Iterator<Item = Result<crate::file::raw::Row, StoreError>>>(
    live: Live,
    pins: &[(u32, crate::pin::Pin<'_>)],
    blocks: RangeInclusive<u32>,
    allowance: usize,
) -> impl Iterator<Item = Result<crate::file::raw::Row, StoreError>> {
    let mut live = live.peekable();
    let mut pins = pins.iter();
    let mut source: Option<crate::file::raw::paged::rows::BlockRows<'_>> = None;
    let mut page = Vec::new().into_iter();
    let mut held = core::iter::from_fn(move || {
        next_held(&mut page, &mut source, &mut pins, &blocks, allowance).transpose()
    })
    .peekable();
    core::iter::from_fn(move || match (live.peek(), held.peek()) {
        (None, None) => None,
        (Some(_), None) | (Some(Err(_)), _) => live.next(),
        (None, Some(_)) | (_, Some(Err(_))) => held.next(),
        (Some(Ok(current)), Some(Ok(previous))) => match current.key().cmp(previous.key()) {
            core::cmp::Ordering::Less => live.next(),
            core::cmp::Ordering::Equal => {
                let _ = held.next();
                live.next()
            }
            core::cmp::Ordering::Greater => held.next(),
        },
    })
}

/// The next row of the pinned files in order, opening each file's scan as the last one ends.
fn next_held<'pins>(
    page: &mut std::vec::IntoIter<crate::file::raw::Row>,
    source: &mut Option<crate::file::raw::paged::rows::BlockRows<'pins>>,
    pins: &mut core::slice::Iter<'pins, (u32, crate::pin::Pin<'_>)>,
    blocks: &RangeInclusive<u32>,
    allowance: usize,
) -> Result<Option<crate::file::raw::Row>, StoreError> {
    // Bound: each pass returns a row or takes the next page or pin until both run out.
    loop {
        if let Some(row) = page.next() {
            return Ok(Some(row));
        }
        if let Some(input) = source {
            if let Some(rows) = input.read(allowance)? {
                *page = rows.into_iter();
                continue;
            }
            *source = None;
        }
        let Some((_, pin)) = pins.next() else { return Ok(None) };
        let input = pin.scan_blocks(
            allowance,
            blocks.clone(),
            None,
            crate::generation::Direction::Forward,
        )?;
        if input.block_scan_bytes()? > allowance {
            return Err(StoreError::InsufficientMemory);
        }
        *source = Some(input);
    }
}
