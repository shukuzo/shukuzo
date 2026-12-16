use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef};
use arrow::datatypes::Field;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::code::declared::{Held, Kind, Resolved};
use shukuzo_store::import::{self, Direction, History, Index, Occurrence};
use shukuzo_store::{StoreError, file};

use crate::session::control::StatementControl;
use crate::tables::Statement;
use crate::{error, history, relation};

/// Memory cap for one deduplicated posting piece before narrowing its block window.
const PIECE_BYTES: usize = crate::table::BATCH_BYTES / 4;
/// A piece below `max_rows / SPARSE_DIVISOR` widens the adaptive block window.
const SPARSE_DIVISOR: usize = 4;

pub(crate) struct Prepared {
    index: Index,
    occurrence: Occurrence,
    seeks: Vec<Seek>,
    charge: Charge,
}

struct Seek {
    blocks: RangeInclusive<u32>,
    prefix: Vec<u8>,
}

const _: () = assert!(
    size_of::<Seek>()
        <= size_of::<RangeInclusive<u32>>() + size_of::<Vec<u8>>() + size_of::<usize>(),
    "a seek holds one interval and one account prefix",
);

impl Prepared {
    pub(crate) fn try_new(
        statement: &Statement,
        entry: Entry,
        occurrence: Occurrence,
        value: &ScalarValue,
        blocks: RangeInclusive<u32>,
    ) -> Result<Self> {
        let history = statement.captured();
        let format = statement.tables.store.chain().ss58_format();
        let query = history::query_for(&statement.pool, "lookup preparation")?;
        let mut charge = query.charge(size_of::<Self>()).map_err(memory)?;
        let mut seeks = Vec::new();
        let mut next = Some(*blocks.start());
        for (span, indexed) in history.lookup_runs(&entry, blocks.clone()) {
            let first = *span.start();
            if next != Some(first) || !indexed {
                return Err(unindexed(statement, &entry, next.unwrap_or(first))?);
            }
            let prefix = encode(&history, &entry, occurrence, value, format, first, &mut charge)?;
            if seeks.len() == seeks.capacity() {
                let additional = seeks.capacity().max(1);
                charge.reserve(&mut seeks, additional).map_err(memory)?;
            }
            seeks.push(Seek { blocks: span.clone(), prefix });
            next = span.end().checked_add(1);
        }
        if let Some(first) = next.filter(|first| first <= blocks.end()) {
            return Err(unindexed(statement, &entry, first)?);
        }
        let mut prefixes = Vec::new();
        charge.reserve(&mut prefixes, seeks.len()).map_err(memory)?;
        prefixes.extend(seeks.iter().map(|seek| seek.prefix.as_slice()));
        let keys_from = history.first().map(import::keys_after);
        let index = statement
            .tables
            .store
            .prepare_lookup(history, entry, occurrence, blocks, &prefixes, &query, &|| true)
            .map_err(|error| refused(error, occurrence, keys_from))?;
        Ok(Self { index, occurrence, seeks, charge })
    }

    pub(crate) fn entry(&self) -> &Entry {
        self.index.entry()
    }

    /// An owned cursor advancing one matched posting row per call across seeks and files.
    pub(crate) fn cursor(
        self: &Arc<Self>,
        direction: Direction,
        control: Option<Arc<StatementControl>>,
    ) -> Result<PostingCursor> {
        Ok(PostingCursor {
            pieces: self.pieces(None, direction),
            current: None,
            scan: empty_charge(&self.charge)?,
            control,
        })
    }

    /// An owned cursor advancing one closed file or open piece at a time in forward or reverse
    /// block order, deduplicating each piece's identities under `charge`.
    pub(crate) fn grouped<T: Ord>(
        self: &Arc<Self>,
        blocks: Option<RangeInclusive<u32>>,
        direction: Direction,
        control: Option<Arc<StatementControl>>,
    ) -> Result<GroupedCursor<T>> {
        Ok(GroupedCursor {
            pieces: self.pieces(blocks, direction),
            piece_rows: Vec::new(),
            position: 0,
            charge: empty_charge(&self.charge)?,
            control,
        })
    }

    fn pieces(
        self: &Arc<Self>,
        blocks: Option<RangeInclusive<u32>>,
        direction: Direction,
    ) -> Pieces {
        let seek_next = if direction == Direction::Reverse { self.seeks.len() } else { 0 };
        Pieces {
            prepared: Arc::clone(self),
            blocks,
            direction,
            seek_next,
            active_seek: 0,
            piece_remaining: None,
            window_blocks: None,
        }
    }
}

/// One matched posting row with the seek that produced it and its output charge.
pub(crate) struct MatchedRow {
    pub row: file::Row,
    pub seek: usize,
    pub charge: Charge,
}

/// Pulls matched posting rows one at a time across the prepared seeks without a background thread.
pub(crate) struct PostingCursor {
    pieces: Pieces,
    current: Option<PostingSeek>,
    scan: Charge,
    control: Option<Arc<StatementControl>>,
}

struct PostingSeek {
    cursor: std::vec::IntoIter<MatchedRow>,
    seek: usize,
    names: Option<(RangeInclusive<u32>, Resolved, Charge)>,
    previous: Option<(Resolved, Charge)>,
}

impl PostingCursor {
    pub(crate) fn charge(&self) -> Result<Charge> {
        empty_charge(&self.pieces.prepared.charge)
    }

    pub(crate) fn prefix(&self, seek: usize) -> &[u8] {
        &self
            .pieces
            .prepared
            .seeks
            .get(seek)
            .expect("posting cursor yielded a prepared seek")
            .prefix
    }

    pub(crate) fn source_name(
        &mut self,
        block: u32,
        prefix: &[u8],
    ) -> Result<Option<(&str, &str)>, StoreError> {
        let active = self.current.as_mut().expect("the posting row belongs to an open seek");
        let seek = self.pieces.prepared.seeks.get(active.seek).expect("the seek was prepared");
        let first = *seek.blocks.start();
        // Removals at the boundary can interleave with additions throughout its first piece.
        let previous = block < first;
        if active.names.as_ref().is_none_or(|(range, _, _)| !range.contains(&block))
            && !(previous && active.previous.is_some())
        {
            let mut charge = self.scan.split(0);
            let (range, index) = self.pieces.prepared.index.source_names(block, &mut charge)?;
            if range.contains(&first) {
                active.names = Some((range, index, charge));
            } else {
                active.previous = Some((index, charge));
            }
        }
        let index = match &active.previous {
            Some((index, _)) if previous => index,
            _ => &active.names.as_ref().expect("the posting run is open").1,
        };
        Ok(index
            .domain()
            .sources
            .iter()
            .find(|(name, _)| name.prefix.as_slice() == prefix)
            .map(|(name, _)| (name.pallet.as_str(), name.name.as_str())))
    }

    pub(crate) fn next_row(&mut self) -> Option<Result<MatchedRow>> {
        // Bound: each pass consumes a row or advances to the next finite piece.
        loop {
            if let Some(row) = self.current.as_mut().and_then(|active| active.cursor.next()) {
                return Some(Ok(row));
            }
            let next = self.pieces.next_piece().transpose()?;
            let (seek, blocks) = match next {
                Ok(piece) => piece,
                Err(error) => return Some(Err(error)),
            };
            if let Err(error) = self.open_next(seek, blocks) {
                return Some(Err(error));
            }
        }
    }

    fn open_next(&mut self, seek: usize, blocks: RangeInclusive<u32>) -> Result<()> {
        let names = self
            .current
            .take()
            .filter(|active| active.seek == seek)
            .and_then(|active| active.names);
        self.scan.shrink(self.scan.bytes());
        let prepared = &self.pieces.prepared;
        let prefix = self.prefix(seek);
        let mut cursor = prepared
            .index
            .cursor_in(prepared.occurrence, blocks, prefix, usize::MAX, &self.scan)
            .map_err(error::external("lookup"))?;
        let mut rows = Vec::new();
        let mut counted = 0;
        // Bound: one seek in a single closed file or open piece, charged until consumed.
        while let Some(found) = cursor.advance(&prepared.index, &self.scan) {
            record_bytes_fetched(self.control.as_deref(), &mut counted, cursor.read_bytes());
            let (row, charge) = found.map_err(error::external("lookup"))?;
            if rows.len() == rows.capacity() {
                let additional = rows.capacity().max(1);
                self.scan.reserve(&mut rows, additional).map_err(memory)?;
            }
            rows.push(MatchedRow { row, seek, charge });
        }
        record_bytes_fetched(self.control.as_deref(), &mut counted, cursor.read_bytes());
        if self.pieces.direction == Direction::Reverse {
            rows.sort_unstable_by_key(|matched| core::cmp::Reverse(matched.row.block));
        } else {
            rows.sort_unstable_by_key(|matched| matched.row.block);
        }
        self.current = Some(PostingSeek { cursor: rows.into_iter(), seek, names, previous: None });
        Ok(())
    }
}

/// One block's deduplicated posting identities borrowed from a [`GroupedCursor`].
pub(crate) struct Group<'cursor, T> {
    pub block: u32,
    pub rows: &'cursor [(u32, T)],
}

struct Pieces {
    prepared: Arc<Prepared>,
    blocks: Option<RangeInclusive<u32>>,
    direction: Direction,
    seek_next: usize,
    active_seek: usize,
    piece_remaining: Option<RangeInclusive<u32>>,
    window_blocks: Option<u32>,
}

impl Pieces {
    fn next_piece(&mut self) -> Result<Option<(usize, RangeInclusive<u32>)>> {
        // Bound: each pass pops one piece from the active span or advances `seek_next` through `seeks`.
        loop {
            if let Some(remaining) = self.piece_remaining.take() {
                return self.take_piece(remaining).map(Some);
            }
            let Some(seek_index) = self.next_seek_index() else { return Ok(None) };
            let seek_blocks =
                &self.prepared.seeks.get(seek_index).expect("seek index stays in bounds").blocks;
            let span = match &self.blocks {
                Some(filter) => {
                    let start = (*seek_blocks.start()).max(*filter.start());
                    let end = (*seek_blocks.end()).min(*filter.end());
                    if start > end {
                        continue;
                    }
                    start..=end
                }
                None => seek_blocks.clone(),
            };
            self.active_seek = seek_index;
            self.piece_remaining = Some(span);
        }
    }

    fn next_seek_index(&mut self) -> Option<usize> {
        if self.direction == Direction::Reverse {
            self.seek_next = self.seek_next.checked_sub(1)?;
            Some(self.seek_next)
        } else {
            let current = self.seek_next;
            if current >= self.prepared.seeks.len() {
                return None;
            }
            self.seek_next += 1;
            Some(current)
        }
    }

    fn take_piece(
        &mut self,
        remaining: RangeInclusive<u32>,
    ) -> Result<(usize, RangeInclusive<u32>)> {
        let (start, end) = (*remaining.start(), *remaining.end());
        if self.direction == Direction::Reverse {
            let mut piece_start = self
                .prepared
                .index
                .piece_start(self.prepared.occurrence, start, end)
                .map_err(error::external("lookup"))?;
            if let Some(limit) = self.window_blocks {
                piece_start = piece_start.max(end.saturating_sub(limit.saturating_sub(1)));
            }
            if piece_start > start {
                self.piece_remaining = Some(start..=(piece_start - 1));
            }
            return Ok((self.active_seek, piece_start..=end));
        }
        let mut piece_end = self
            .prepared
            .index
            .piece_end(self.prepared.occurrence, start, end)
            .map_err(error::external("lookup"))?;
        if let Some(limit) = self.window_blocks {
            piece_end = piece_end.min(start.saturating_add(limit.saturating_sub(1)));
        }
        if piece_end < end {
            self.piece_remaining = Some((piece_end + 1)..=end);
        }
        Ok((self.active_seek, start..=piece_end))
    }

    fn defer_tail(&mut self, piece_blocks: &RangeInclusive<u32>, window: &RangeInclusive<u32>) {
        if self.direction == Direction::Forward {
            if window.end() < piece_blocks.end() {
                let end = match &self.piece_remaining {
                    Some(rest) => *rest.end(),
                    None => *piece_blocks.end(),
                };
                self.piece_remaining = Some((*window.end() + 1)..=end);
            }
        } else if window.start() > piece_blocks.start() {
            let start = match &self.piece_remaining {
                Some(rest) => *rest.start(),
                None => *piece_blocks.start(),
            };
            self.piece_remaining = Some(start..=(*window.start() - 1));
        }
    }
}

/// Pulls deduplicated postings one bounded piece at a time in forward or reverse block order.
pub(crate) struct GroupedCursor<T> {
    pieces: Pieces,
    piece_rows: Vec<(u32, T)>,
    position: usize,
    charge: Charge,
    control: Option<Arc<StatementControl>>,
}

impl<T: Ord> GroupedCursor<T> {
    pub(crate) fn next_group<F: FnMut(&file::Row, &[u8]) -> Result<(u32, T)>>(
        &mut self,
        mut locate: F,
    ) -> Result<Option<Group<'_, T>>> {
        // Bound: each pass loads one finite closed file or open piece until a row appears or none remain.
        while self.position >= self.piece_rows.len() {
            if !self.fill_piece(&mut locate)? {
                return Ok(None);
            }
        }
        let start = self.position;
        let block = self.piece_rows.get(start).expect("filled piece holds its next row").0;
        // Bound: advances `position` across the finite rows of the current piece matching `block`.
        while self.piece_rows.get(self.position).is_some_and(|row| row.0 == block) {
            self.position += 1;
        }
        Ok(Some(Group {
            block,
            rows: self.piece_rows.get(start..self.position).expect("group slice stays in bounds"),
        }))
    }

    pub(crate) fn next_slice<F: FnMut(&file::Row, &[u8]) -> Result<(u32, T)>>(
        &mut self,
        bound: NonZeroUsize,
        mut locate: F,
    ) -> Result<Option<&[(u32, T)]>> {
        // Bound: each pass loads one finite closed file or open piece until a row appears or none remain.
        while self.position >= self.piece_rows.len() {
            if !self.fill_piece(&mut locate)? {
                return Ok(None);
            }
        }
        let start = self.position;
        self.position = self.piece_rows.len().min(start + bound.get());
        Ok(Some(self.piece_rows.get(start..self.position).expect("slice stays in bounds")))
    }

    fn fill_piece<F: FnMut(&file::Row, &[u8]) -> Result<(u32, T)>>(
        &mut self,
        locate: &mut F,
    ) -> Result<bool> {
        self.piece_rows = Vec::new();
        self.position = 0;
        self.charge.shrink(self.charge.bytes());
        let Some((seek_index, piece_blocks)) = self.pieces.next_piece()? else { return Ok(false) };
        let prepared = Arc::clone(&self.pieces.prepared);
        let scan = empty_charge(&prepared.charge)?;
        let seek = prepared.seeks.get(seek_index).expect("seek index stays in bounds");
        let max_rows = (PIECE_BYTES / size_of::<(u32, T)>()).max(2);
        let mut window = piece_blocks.clone();
        let mut split = PieceSplit::Whole;
        let prefix = &seek.prefix;
        let mut cursor = prepared
            .index
            .cursor_in(prepared.occurrence, window.clone(), prefix, usize::MAX, &scan)
            .map_err(error::external("lookup"))?;
        let mut counted_bytes = 0;
        record_bytes_fetched(self.control.as_deref(), &mut counted_bytes, cursor.read_bytes());
        // Bound: each pass consumes one posting row from the finite piece cursor.
        while let Some(found) = cursor.advance(&prepared.index, &scan) {
            record_bytes_fetched(self.control.as_deref(), &mut counted_bytes, cursor.read_bytes());
            let (row, _reserved) = found.map_err(error::external("lookup"))?;
            if !window.contains(&row.block) {
                continue;
            }
            let item = locate(&row, prefix)?;
            if self.enforce_window(&mut window, max_rows) {
                split = PieceSplit::Narrowed;
            }
            if !window.contains(&item.0) {
                continue;
            }
            self.push_item(item, max_rows)?;
        }
        record_bytes_fetched(self.control.as_deref(), &mut counted_bytes, cursor.read_bytes());
        self.finish_piece(&piece_blocks, &window, split, max_rows);
        Ok(true)
    }

    fn enforce_window(&mut self, window: &mut RangeInclusive<u32>, max_rows: usize) -> bool {
        let mut split = false;
        // Bound: each split strictly narrows `window`, stopping at `piece_rows.len() < max_rows` or one block.
        while self.piece_rows.len() >= max_rows && window.start() < window.end() {
            if !shrink_window(&mut self.piece_rows, window, self.pieces.direction, max_rows) {
                break;
            }
            split = true;
        }
        split
    }

    fn finish_piece(
        &mut self,
        piece_blocks: &RangeInclusive<u32>,
        window: &RangeInclusive<u32>,
        split: PieceSplit,
        max_rows: usize,
    ) {
        if split == PieceSplit::Narrowed {
            self.pieces.defer_tail(piece_blocks, window);
            self.pieces.window_blocks = Some((*window.end() - *window.start()).saturating_add(1));
        } else if let Some(current) = self.pieces.window_blocks
            && self.piece_rows.len() <= max_rows / SPARSE_DIVISOR
        {
            self.pieces.window_blocks = current.checked_mul(2);
        }
        if self.pieces.direction == Direction::Reverse {
            self.piece_rows.sort_unstable_by(|(left, one), (right, other)| {
                right.cmp(left).then_with(|| one.cmp(other))
            });
        } else {
            self.piece_rows.sort_unstable();
        }
        self.piece_rows.dedup();
    }

    fn push_item(&mut self, item: (u32, T), max_rows: usize) -> Result<()> {
        let capacity = self.piece_rows.capacity();
        if self.piece_rows.len() == capacity {
            let additional = if self.piece_rows.len() < max_rows {
                capacity.max(1).min(max_rows - self.piece_rows.len())
            } else {
                capacity.max(1)
            };
            self.charge.reserve(&mut self.piece_rows, additional).map_err(memory)?;
        }
        self.piece_rows.push(item);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PieceSplit {
    Whole,
    Narrowed,
}

fn record_bytes_fetched(control: Option<&StatementControl>, counted: &mut u64, total: u64) {
    let delta = total.saturating_sub(*counted);
    *counted = total;
    if let Some(control) = control {
        control.add_bytes_fetched(delta);
    }
}

fn shrink_window<T: Ord>(
    rows: &mut Vec<(u32, T)>,
    window: &mut RangeInclusive<u32>,
    direction: Direction,
    max_rows: usize,
) -> bool {
    rows.sort_unstable();
    rows.dedup();
    if rows.len() <= max_rows / 2 {
        return false;
    }
    let (start, end) = (*window.start(), *window.end());
    let median = rows.get(rows.len() / 2).expect("non-empty rows hold median").0;
    if direction == Direction::Forward {
        let cut = if median < end { median } else { start + (end - start) / 2 };
        let keep = rows.partition_point(|row| row.0 <= cut);
        rows.truncate(keep);
        *window = start..=cut;
    } else {
        let cut = if median > start { median } else { end - (end - start) / 2 };
        rows.retain(|row| row.0 >= cut);
        *window = cut..=end;
    }
    true
}

/// The entry and unframed occurrence suffix from one matched canonical term.
pub(crate) fn source<'row>(row: &'row file::Row, prefix: &[u8]) -> Result<(Entry, &'row [u8])> {
    let Some(mut input) = row.key().strip_prefix(prefix) else { return Err(invalid_source()) };
    let entry = Entry::decode(&mut input).map_err(error::external("lookup source"))?;
    let length = Compact::<u32>::decode(&mut input).map_err(error::external("lookup source"))?.0;
    if usize::try_from(length) != Ok(input.len()) {
        return Err(invalid_source());
    }
    Ok((entry, input))
}

fn invalid_source() -> DataFusionError {
    error::external("lookup")(StoreError::UnexpectedKey)
}

fn empty_charge(charge: &Charge) -> Result<Charge> {
    charge
        .budget()
        .ok_or(StoreError::MissingAdmission)
        .and_then(|budget| budget.charge(0).map_err(StoreError::from))
        .map_err(error::external("lookup"))
}

fn encode(
    history: &History,
    entry: &Entry,
    occurrence: Occurrence,
    value: &ScalarValue,
    format: Option<sp_core::crypto::Ss58AddressFormat>,
    block: u32,
    charge: &mut Charge,
) -> Result<Vec<u8>> {
    let mut scratch = charge.split(0);
    let encoding = history
        .lookup_encoding(entry, occurrence, block, &mut scratch)
        .map_err(error::external("lookup"))?;
    let typed = literal(value, encoding.field(), &mut scratch)
        .map_err(|error| error.context(format!("invalid lookup value at block {block}")))?;
    let ss58 = crate::ss58::format(format);
    let [_, Some(prefix)] =
        encoding.prefixes(typed.as_ref(), 0, ss58, charge).map_err(error::external("lookup"))?
    else {
        return Err(DataFusionError::Plan(format!(
            "lookup value cannot be represented at block {block}"
        )));
    };
    Ok(prefix)
}

fn literal(value: &ScalarValue, field: &Field, charge: &mut Charge) -> Result<ArrayRef> {
    if value.is_null() {
        return Err(DataFusionError::Plan(String::from("a lookup value must be non-null")));
    }
    charge.grow(4 * value.size() + 4 * size_of::<ScalarValue>()).map_err(memory)?;
    let array = if relation::is_binary(&value.data_type()) {
        let fixed =
            Field::new(field.name(), arrow::datatypes::DataType::FixedSizeBinary(32), false);
        relation::array(value, &fixed)?
    } else {
        relation::array(value, field)?
    };
    if array.is_null(0) {
        return Err(DataFusionError::Plan(String::from("a lookup value must be representable")));
    }
    Ok(array)
}

/// The store's refusal of a lookup; Keys below the first block whose parent state the store types
/// name the block a lookup can start at.
fn refused(error: StoreError, occurrence: Occurrence, keys_from: Option<u32>) -> DataFusionError {
    match (&error, keys_from) {
        (StoreError::MissingParentState { block }, Some(start))
            if occurrence == Occurrence::Keys && *block < start =>
        {
            DataFusionError::Plan(format!(
                "keys at block {block} have no typed parent state; lookup can start at block {start}"
            ))
        }
        _ => error::external("lookup")(error),
    }
}

fn unindexed(statement: &Statement, entry: &Entry, block: u32) -> Result<DataFusionError> {
    let head = statement.tables.head.header().number;
    let Entry::Index(path) = entry else {
        return Err(error::external("lookup")(StoreError::InvalidSource));
    };
    let query = history::query(&statement.pool)?;
    let mut charge = query.charge(0).map_err(memory)?;
    let (through, _) = shukuzo_store::code::state(head);
    let rows = statement
        .view
        .declarations(Kind::Index, "", &format!("{path}"), through, &mut charge)
        .map_err(error::external("lookup"))?;
    let mut start = None;
    for (position, (state, held)) in rows.iter().enumerate() {
        let first = if *state == 0 { 0 } else { state.saturating_add(1) };
        let last = match rows.get(position + 1) {
            Some((next, _)) => *next,
            None => head,
        };
        if last < block || first > head {
            continue;
        }
        let first = first.max(block);
        let last = last.min(head);
        match held {
            Held::Typed { declared: Some(_), retained: _ } => {
                if start.is_none() {
                    start = Some(first);
                }
            }
            Held::Typed { declared: None, retained: _ } | Held::Untyped(_) => {
                start = None;
            }
            Held::Unread(reason) => {
                return Err(error::external("lookup")(
                    StoreError::UnreadDeclaration(Box::new((**reason).clone()))
                        .index_sources(&(first..=last)),
                ));
            }
        }
    }
    Ok(DataFusionError::Plan(match start {
        Some(start) => {
            format!("{entry:?} is not indexed at block {block}; lookup can start at block {start}")
        }
        None => format!(
            "{entry:?} is not indexed at block {block}; no indexed interval extends through the session block"
        ),
    }))
}

pub(crate) fn memory(error: MemoryError) -> DataFusionError {
    error::external("lookup")(StoreError::from(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shrink_window_splits_forward_and_reverse_to_bounded_windows() {
        let mut forward_rows: Vec<(u32, u32)> = (10..=19).map(|block| (block, block)).collect();
        let mut forward_window = 10..=20;
        assert!(shrink_window(&mut forward_rows, &mut forward_window, Direction::Forward, 10));
        assert_eq!(forward_window, 10..=15);
        assert_eq!(forward_rows, vec![(10, 10), (11, 11), (12, 12), (13, 13), (14, 14), (15, 15)]);

        let mut reverse_rows: Vec<(u32, u32)> = (11..=20).map(|block| (block, block)).collect();
        let mut reverse_window = 10..=20;
        assert!(shrink_window(&mut reverse_rows, &mut reverse_window, Direction::Reverse, 10));
        assert_eq!(reverse_window, 16..=20);
        assert_eq!(reverse_rows, vec![(16, 16), (17, 17), (18, 18), (19, 19), (20, 20)]);
    }

    #[test]
    fn shrink_window_skips_split_after_dedup_and_breaks_skewed_ties() {
        let mut dup_rows = vec![(10, 1); 10];
        let mut window = 10..=20;
        assert!(!shrink_window(&mut dup_rows, &mut window, Direction::Forward, 10));
        assert_eq!(window, 10..=20);
        assert_eq!(dup_rows, vec![(10, 1)]);

        // Median sits on the window end in forward order: falls back to geometric midpoint.
        let mut skewed: Vec<(u32, u32)> = (0..10).map(|index| (20, index)).collect();
        assert!(shrink_window(&mut skewed, &mut window, Direction::Forward, 10));
        assert_eq!(window, 10..=15);
        assert_eq!(skewed, Vec::new());

        // Median sits on the window start in reverse order: falls back to geometric midpoint.
        let mut reverse_skewed: Vec<(u32, u32)> = (0..10).map(|index| (10, index)).collect();
        let mut reverse_window = 10..=11;
        assert!(shrink_window(&mut reverse_skewed, &mut reverse_window, Direction::Reverse, 10));
        assert_eq!(reverse_window, 11..=11);
        assert_eq!(reverse_skewed, Vec::new());
    }
}
