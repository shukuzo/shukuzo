use core::fmt;
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;

use crate::file::{self, Storage};
use crate::import::index::Rows;
use crate::import::index::identity::Occurrence;
use crate::import::{Direction, History};
use crate::{Store, StoreError, availability};

// The single-row batch's Vec reserves four slots for this row type.
const ROW_SLOTS: usize = 4;

/// Complete canonical Index sources for one relation at one captured chain point: the files of
/// the closed ranges and the open blocks' committed rows.
pub struct Index {
    history: Arc<History>,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    catalogue: crate::store::Catalogue,
    coverage: Coverage,
    charge: Charge,
}

struct Coverage {
    occurrence: Occurrence,
    changes: file::Kind,
    genesis: Option<file::Kind>,
    /// The first block no file covers, where the open rows begin.
    open: Option<u32>,
    /// The open blocks' rows, in block order.
    tail: Vec<crate::state::BlockOverlay>,
}

impl Coverage {
    fn at(&self, block: u32) -> &file::Kind {
        if block == 0
            && let Some(genesis) = &self.genesis
        {
            return genesis;
        }
        &self.changes
    }

    fn filed(&self, block: u32) -> bool {
        self.open.is_none_or(|open| block < open)
    }
}

/// One source of an [`Index`]: a closed range's file or open rows held in memory.
enum Piece<'index> {
    File { kind: &'index file::Kind, kept: &'index crate::pin::Kept, blocks: RangeInclusive<u32> },
    Open { tail_index: usize, blocks: RangeInclusive<u32> },
}

struct CoverageCursor {
    from: Option<u32>,
    blocks: RangeInclusive<u32>,
    direction: Direction,
}

impl CoverageCursor {
    fn new(blocks: RangeInclusive<u32>, direction: Direction) -> Self {
        let from = match direction {
            Direction::Forward => *blocks.start(),
            Direction::Reverse => *blocks.end(),
        };
        Self { from: Some(from), blocks, direction }
    }

    fn next<'index>(&mut self, index: &'index Index) -> Option<Piece<'index>> {
        let from = self.from?;
        let coverage = &index.coverage;
        let (piece, blocks) = if coverage.filed(from) {
            let ((kind, _), kept) = covered(&index.catalogue, coverage.at(from), from)
                .expect("preparation validated this immutable cover");
            let range = kept.record().range.blocks();
            let first = (*range.start()).max(*self.blocks.start());
            let mut last = (*range.end()).min(*self.blocks.end());
            if let Some(open) = coverage.open {
                last = last.min(open - 1);
            }
            let blocks = first..=last;
            (Piece::File { kind, kept, blocks: blocks.clone() }, blocks)
        } else {
            let tail_index = coverage.tail.partition_point(|block| block.number() < from);
            let blocks = from..=from;
            (Piece::Open { tail_index, blocks: blocks.clone() }, blocks)
        };
        let next = match self.direction {
            Direction::Forward => blocks.end().checked_add(1),
            Direction::Reverse => blocks.start().checked_sub(1),
        };
        self.from = next.filter(|next| self.blocks.contains(next));
        Some(piece)
    }
}

impl fmt::Debug for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Index").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

impl Index {
    /// The captured history the sources were read from.
    pub fn history(&self) -> Arc<History> {
        Arc::clone(&self.history)
    }

    /// The blocks the index spans.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.blocks.clone()
    }

    /// The posting source names for the run containing `block`, held by `charge`.
    pub fn source_names(
        &self,
        block: u32,
        charge: &mut Charge,
    ) -> Result<(RangeInclusive<u32>, crate::code::declared::Resolved), StoreError> {
        self.history.lookup_names(&self.entry, block, charge)
    }

    /// Opens an owned cursor over one occurrence kind and covered interval, borrowing the index
    /// only during each advance.
    pub fn cursor_in(
        &self,
        blocks: RangeInclusive<u32>,
        prefix: &[u8],
        direction: Direction,
        limit: usize,
        admission: &Charge,
    ) -> Result<Candidates, StoreError> {
        availability::nonempty(&blocks)?;
        if blocks.start() < self.blocks.start() || blocks.end() > self.blocks.end() {
            return Err(StoreError::InvalidRange);
        }
        let charge = self.workspace(admission, prefix.len())?;
        Ok(Candidates {
            prefix: Vec::from(prefix),
            files: CoverageCursor::new(blocks, direction),
            current: None,
            previous: None,
            piece: None,
            items: None,
            names: None,
            working: None,
            left: limit,
            completed_bytes: 0,
            charge,
        })
    }

    /// Holds a read in the recipient's account and in the preparation's account when distinct.
    fn workspace(&self, recipient: &Charge, bytes: usize) -> Result<Workspace, StoreError> {
        let output = crate::import::charge(recipient.budget(), bytes)?;
        let prepared = if crate::import::same(self.charge.budget(), recipient.budget()) {
            None
        } else {
            self.charge.budget().map(|budget| budget.charge(bytes)).transpose()?
        };
        Ok(Workspace { output, prepared })
    }
}

/// Reservations for one read, released together unless the output moves to the recipient.
struct Workspace {
    output: Charge,
    prepared: Option<Charge>,
}

/// Owned cursor state for a prefix scan over an [`Index`].
pub struct Candidates {
    prefix: Vec<u8>,
    files: CoverageCursor,
    current: Option<Reading>,
    previous: Option<Arc<crate::pin::CheckedRegion>>,
    piece: Option<RangeInclusive<u32>>,
    items: Option<(crate::import::index::items::Cursor, Charge)>,
    names: Option<crate::import::index::items::Sources>,
    working: Option<Workspace>,
    left: usize,
    completed_bytes: u64,
    #[expect(dead_code, reason = "holds the prefix scan reservations until the scan drops")]
    charge: Workspace,
}

/// The piece a [`Candidates`] reads: a file's rows under the prefix, or the open rows from the
/// prefix's first key with the blocks they may hold.
#[expect(
    clippy::large_enum_variant,
    reason = "a candidate list holds one reading at a time, so boxing the file cursor would save no space and add an allocation per file"
)]
enum Reading {
    File(file::raw::paged::rows::KeyRows<'static>),
    Open { tail: usize, after: Option<Vec<u8>> },
}

impl fmt::Debug for Candidates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidates")
            .field("prefix", &self.prefix)
            .field("left", &self.left)
            .finish_non_exhaustive()
    }
}

impl Candidates {
    /// Total storage bytes requested from closed index files by this cursor so far.
    pub fn read_bytes(&self) -> u64 {
        let active = match &self.current {
            Some(Reading::File(rows)) => rows.reads().requested_bytes,
            Some(Reading::Open { tail: _, after: _ }) | None => 0,
        };
        self.completed_bytes.saturating_add(active)
    }

    /// Whether the selected member has another occurrence in the block just returned.
    pub fn continues(&self) -> bool {
        self.items.as_ref().is_some_and(|(cursor, _)| cursor.continues())
    }

    /// Advances the cursor by one row with its reservation.
    pub fn advance(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Option<Result<(file::Row, Charge), StoreError>> {
        let row = self.read(index, admission);
        if !matches!(row, Ok(Some(_))) {
            self.files.from = None;
            self.previous = None;
            self.items = None;
            if let Some(Reading::File(rows)) = self.current.take() {
                self.completed_bytes =
                    self.completed_bytes.saturating_add(rows.reads().requested_bytes);
            }
            self.working = None;
        }
        row.transpose()
    }

    /// Reads the row `rows` sized as `required`, charging its output.
    fn selected(
        index: &Index,
        admission: &Charge,
        rows: &mut file::raw::paged::rows::KeyRows<'static>,
        required: usize,
    ) -> Result<(file::Row, Charge), StoreError> {
        let slots = (ROW_SLOTS - 1) * size_of::<file::Row>();
        let scanned = rows.key_scan_bytes()?;
        let sized = required.checked_sub(scanned).and_then(|bytes| bytes.checked_add(slots));
        let output = sized.ok_or(StoreError::SizeOverflow)?;
        let held = index.workspace(admission, output)?;
        // reason: required sizes exactly the next row; read cannot fit another.
        let mut page = rows.read(required)?.expect("a selected row is sized");
        // reason: a sized key-order read returns its selected row.
        let row = page.pop().expect("a sized read returns one row");
        Ok((row, held.output))
    }

    fn read_open(
        &mut self,
        index: &Index,
        admission: &Charge,
        tail: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let coverage = &index.coverage;
        // reason: the open piece names this block of the captured tail.
        let block = coverage.tail.get(tail).expect("each open piece names its block");
        let file::Kind::Storage(Storage::Changes(entry)) = &coverage.changes else {
            return Err(StoreError::InvalidSource);
        };
        let Some(Rows::Ready(members)) = block.occurrences().0.get(entry) else {
            return Err(StoreError::InvalidSource);
        };
        let exact = !self.prefix.is_empty();
        let start = match after {
            Some(last) => Bound::Excluded(last),
            None => Bound::Included(self.prefix.as_slice()),
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the upper bound is unbounded for every start"
        )]
        let Some((key, items)) = members.range::<[u8], _>((start, Bound::Unbounded)).next() else {
            return Ok(None);
        };
        if !key.starts_with(&self.prefix) || (exact && key.len() != self.prefix.len()) {
            return Ok(None);
        }
        let held = index.workspace(admission, key.len() * 2 + items.len() + 6)?;
        let value = shukuzo_core::merkle::StorageBytes::inline(items.as_slice());
        let row = file::raw::storage(key, block.number(), Some(value), usize::MAX)?;
        if !exact {
            self.current = Some(Reading::Open { tail, after: Some(key.clone()) });
        }
        Ok(Some((row, held.output)))
    }

    fn locate(
        pin: &crate::pin::Pin<'_>,
        previous: Option<&crate::pin::CheckedRegion>,
        member: &[u8],
        versions: &RangeInclusive<u32>,
        direction: Direction,
    ) -> Result<(Arc<crate::pin::CheckedRegion>, file::raw::Reads, bool), StoreError> {
        let reverse = direction == Direction::Reverse && !member.is_empty();
        let target;
        let bound = match previous {
            Some(part) if reverse => Bound::Excluded(part.region().first.as_slice()),
            Some(part) => Bound::Included(part.next_part().expect("a forward cut has a successor")),
            None if !member.is_empty() => {
                let at = if reverse { versions.end() } else { versions.start() };
                target = file::packed::Region::position(member, *at)?;
                Bound::Included(target.as_slice())
            }
            None => Bound::Included(member),
        };
        let (region, opening) = pin.part(&bound)?;
        let more = if member.is_empty() {
            region.next_part().is_some()
        } else if reverse {
            let first = &region.region().first;
            !first.is_empty() && *first > file::packed::Region::position(member, *versions.start())?
        } else if let Some(next) = region.next_part() {
            next <= file::packed::Region::position(member, *versions.end())?.as_slice()
        } else {
            false
        };
        Ok((region, opening, more))
    }

    fn open_piece(&mut self, index: &Index, admission: &Charge) -> Result<bool, StoreError> {
        match self.files.next(index) {
            None => Ok(false),
            Some(Piece::Open { tail_index, blocks }) => {
                self.piece = Some(blocks);
                self.current = Some(Reading::Open { tail: tail_index, after: None });
                Ok(true)
            }
            Some(Piece::File { kind, kept, blocks }) => {
                let previous = self.previous.take();
                let pin = kept.held(&index.history.core().chain.genesis_hash(), kind).owned();
                let finding = crate::pin::finding_bytes(kind, &kept.record().range)?;
                let _finding_guard = index.workspace(admission, finding)?;
                let domain = file::domain(kind, &kept.record().range);
                let (member, versions) =
                    crate::import::index::bounds(&self.prefix, &blocks, domain);
                let direction = self.files.direction;
                let (region, opening, more) =
                    Self::locate(&pin, previous.as_deref(), &member, &versions, direction)?;
                let workspace = pin.region_bytes(&region)?;
                let bytes =
                    workspace.checked_add(self.prefix.len()).ok_or(StoreError::SizeOverflow)?;
                let mut working = index.workspace(admission, bytes)?;
                let pages = pin.into_region(&region, opening, workspace)?;
                let rows = if !member.is_empty() {
                    let mut rows = file::raw::paged::rows::KeyRows::new(pages, versions, None);
                    rows.seek_versions(member, direction);
                    rows
                } else {
                    file::raw::paged::rows::KeyRows::new(pages, versions, Some(member))
                };
                let cursor = rows.key_scan_bytes()?.saturating_sub(workspace);
                working.output.grow(cursor)?;
                if let Some(prepared) = &mut working.prepared {
                    prepared.grow(cursor)?;
                }
                if more {
                    self.files.from = Some(match self.files.direction {
                        Direction::Forward => *blocks.start(),
                        Direction::Reverse => *blocks.end(),
                    });
                    self.previous = Some(region);
                }
                self.piece = Some(blocks);
                self.current = Some(Reading::File(rows));
                self.working = Some(working);
                Ok(true)
            }
        }
    }

    fn read_file(
        &mut self,
        index: &Index,
        admission: &Charge,
        mut rows: file::raw::paged::rows::KeyRows<'static>,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let selected = rows.required().and_then(|required| {
            required.map(|bytes| Self::selected(index, admission, &mut rows, bytes)).transpose()
        });
        if matches!(selected, Ok(Some(_))) {
            self.current = Some(Reading::File(rows));
        } else {
            self.completed_bytes =
                self.completed_bytes.saturating_add(rows.reads().requested_bytes);
            self.working = None;
        }
        selected
    }

    fn read(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        // Bound: each pass consumes one row from the active piece or opens one of the finite pieces.
        loop {
            if let Some((cursor, _held)) = &mut self.items {
                let mut output = index.workspace(admission, 0)?;
                let decoded = cursor.next(
                    &index.history,
                    &index.entry,
                    &mut self.names,
                    &mut output.output,
                )?;
                if let Some(row) = decoded {
                    self.left = self.left.checked_sub(1).ok_or(StoreError::TooManyRows)?;
                    return Ok(Some((row, output.output)));
                }
                self.items = None;
            }
            let found = match self.current.take() {
                Some(Reading::File(rows)) => self.read_file(index, admission, rows)?,
                Some(Reading::Open { tail, after }) => {
                    self.read_open(index, admission, tail, after.as_deref())?
                }
                None => None,
            };
            if let Some((row, mut held)) = found {
                let blocks = self.piece.as_ref().expect("the row belongs to an open piece");
                self.items = Some((
                    crate::import::index::items::Cursor::try_new(
                        row,
                        blocks.clone(),
                        index.coverage.occurrence,
                        self.files.direction,
                        &mut held,
                    )?,
                    held,
                ));
                continue;
            }
            if !self.open_piece(index, admission)? {
                return Ok(None);
            }
        }
    }
}

pub(crate) fn prepare(
    store: &Arc<Store>,
    history: Arc<History>,
    entry: Entry,
    occurrence: Occurrence,
    mut blocks: RangeInclusive<u32>,
    direction: Direction,
    budget: &Arc<Budget>,
) -> Result<(Index, Option<StoreError>), StoreError> {
    if !matches!(entry, Entry::Index(_)) || !Arc::ptr_eq(history.core(), store.core()) {
        return Err(StoreError::InvalidSource);
    }
    history.lookup_bounds(&entry, &blocks)?;
    let mut charge = budget
        .charge(availability::entry_bytes(&entry)? + size_of::<Index>() + 2 * size_of::<usize>())?;
    let latest = history.sources();
    let open = latest
        .published
        .drained()
        .checked_add(1)
        .map(|first| first.max(*blocks.start()))
        .filter(|first| first <= blocks.end());
    let physical = occurrence.entry(&entry)?;
    let path = availability::entry_bytes(&physical)?;
    charge.grow(path * (1 + usize::from(occurrence == Occurrence::Keys)))?;
    let genesis = if occurrence == Occurrence::Keys {
        Some(file::Kind::Storage(Storage::Snapshot(physical.clone())))
    } else {
        None
    };
    let mut coverage = Coverage {
        occurrence,
        changes: file::Kind::Storage(Storage::Changes(physical)),
        genesis,
        open,
        tail: Vec::new(),
    };
    let _ = history.lookup_typed(store, &entry, occurrence, &blocks, Some(budget))?;
    let stop = cover(latest, &mut coverage, &blocks, direction, &mut charge)?;
    let refusal = if let Some((block, mut error)) = stop {
        if matches!(error, StoreError::MissingIndexRows { index: _, block: _ })
            && let Err(cause) =
                history.require_lookup_input(store, &entry, occurrence, block, budget)
        {
            error = cause;
        }
        blocks = match direction {
            Direction::Forward if block > *blocks.start() => *blocks.start()..=block - 1,
            Direction::Reverse if block < *blocks.end() => block + 1..=*blocks.end(),
            Direction::Forward | Direction::Reverse => return Err(error),
        };
        Some(error)
    } else {
        None
    };
    let catalogue = latest.published.catalogue.clone();
    Ok((Index { history, entry, blocks, catalogue, coverage, charge }, refusal))
}

fn cover(
    latest: &crate::store::Committed,
    coverage: &mut Coverage,
    blocks: &RangeInclusive<u32>,
    direction: Direction,
    charge: &mut Charge,
) -> Result<Option<(u32, StoreError)>, StoreError> {
    let public = latest.public_catalogue();
    let mut next = Some(match direction {
        Direction::Forward => *blocks.start(),
        Direction::Reverse => *blocks.end(),
    });
    // Bound: each pass consumes an entire file or the open tail.
    while let Some(from) = next.filter(|from| blocks.contains(from)) {
        if let Some(open) = coverage.open.filter(|open| from >= *open) {
            match capture_open(latest, coverage, open, *blocks.end(), direction, charge) {
                Ok(None) if direction == Direction::Forward => return Ok(None),
                Ok(None) => {
                    next = open.checked_sub(1);
                    continue;
                }
                Ok(Some(block)) => next = Some(block),
                Err(error @ StoreError::KeysPending { block })
                    if direction == Direction::Forward =>
                {
                    return Ok(Some((block, error)));
                }
                Err(error) => return Err(error),
            }
            break;
        }
        let Some((binding, held)) = covered(&latest.published.catalogue, coverage.at(from), from)
        else {
            break;
        };
        let _ = public.row(binding)?;
        let range = held.record().range.blocks();
        next = match direction {
            Direction::Forward => range.end().checked_add(1),
            Direction::Reverse => range.start().checked_sub(1),
        };
    }
    Ok(next
        .filter(|from| blocks.contains(from))
        .map(|block| (block, StoreError::MissingIndexRows { index: coverage.occurrence, block })))
}

fn capture_open(
    latest: &crate::store::Committed,
    coverage: &mut Coverage,
    open: u32,
    end: u32,
    direction: Direction,
    charge: &mut Charge,
) -> Result<Option<u32>, StoreError> {
    let file::Kind::Storage(Storage::Changes(physical)) = &coverage.changes else {
        return Err(StoreError::InvalidSource);
    };
    let mut expected = open;
    let mut gap = None;
    let overlays = latest.sources.iter().flat_map(|(_, _, source)| source.overlays());
    for block in overlays.take_while(|block| block.number() <= end) {
        let number = block.number();
        let group = block.occurrences().0.get(physical);
        if matches!(group, Some(Rows::Pending)) {
            return Err(StoreError::KeysPending { block: number });
        }
        if number < open {
            continue;
        }
        if number != expected || group.is_none() {
            if direction == Direction::Forward {
                return Ok(Some(expected));
            }
            coverage.tail.clear();
            gap = Some(if group.is_none() { number } else { number - 1 });
        }
        if group.is_some() {
            charge.reserve(&mut coverage.tail, 1)?;
            coverage.tail.push(block.clone());
        }
        if number == end {
            return Ok(gap);
        }
        expected = number + 1;
    }
    Ok(Some(match direction {
        Direction::Forward => expected,
        Direction::Reverse => end,
    }))
}

pub(crate) fn covered<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    kind: &file::Kind,
    from: u32,
) -> Option<(&'catalogue (file::Kind, u32), &'catalogue crate::pin::Kept)> {
    catalogue
        .range(kind, ..=from)
        .next_back()
        .filter(|(_, held)| held.record().range.blocks().contains(&from))
}

#[cfg(test)]
pub(crate) mod tests;
