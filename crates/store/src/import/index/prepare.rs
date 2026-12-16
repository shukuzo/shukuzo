use core::fmt;
use core::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use arrow::array::Array;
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
    kinds: Vec<Coverage>,
    charge: Charge,
}

/// The source files of an [`Index`] with the blocks each serves.
pub struct Files<'index> {
    index: &'index Index,
    state: CoverageCursor,
}

impl fmt::Debug for Files<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Files").finish_non_exhaustive()
    }
}

impl<'index> Iterator for Files<'index> {
    type Item = (&'index Storage, RangeInclusive<u32>);

    fn next(&mut self) -> Option<Self::Item> {
        // Bound: each pass consumes one piece from the finite covered intervals until a file is found.
        while let Some(piece) = self.state.next(self.index) {
            match piece {
                Piece::File { kind: file::Kind::Storage(kind), kept: _, blocks } => {
                    return Some((kind, blocks));
                }
                Piece::File { kind: _, kept: _, blocks: _ } => {
                    unreachable!("a lookup reads storage regions");
                }
                Piece::Open { kind_index: _, tail_index: _, blocks: _ } => {}
            }
        }
        None
    }
}

const _: () = assert!(size_of::<Coverage>() == 136, "each index coverage entry occupies 136 bytes");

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
    Open { kind_index: usize, tail_index: usize, blocks: RangeInclusive<u32> },
}

struct CoverageCursor {
    kind: usize,
    from: Option<u32>,
    blocks: RangeInclusive<u32>,
    occurrence: Option<Occurrence>,
    direction: Option<Direction>,
}

impl CoverageCursor {
    const fn new(
        blocks: RangeInclusive<u32>,
        occurrence: Option<Occurrence>,
        direction: Option<Direction>,
    ) -> Self {
        Self { kind: 0, from: None, blocks, occurrence, direction }
    }

    const fn is_exhausted(&self, index: &Index) -> bool {
        self.from.is_none() && self.kind >= index.kinds.len()
    }

    const fn clear(&mut self, index: &Index) {
        self.from = None;
        self.kind = index.kinds.len();
    }

    fn next<'index>(&mut self, index: &'index Index) -> Option<Piece<'index>> {
        if self.blocks.is_empty() {
            return None;
        }
        let (kind_index, coverage, from) = match self.from {
            Some(from) => (self.kind, index.kinds.get(self.kind)?, from),
            None => {
                let offset = index.kinds.get(self.kind..)?.iter().position(|coverage| {
                    self.occurrence.is_none_or(|one| coverage.occurrence == one)
                })?;
                let kind_index = self.kind + offset;
                // reason: each piece carries the ordinal of its captured coverage.
                let coverage = index.kinds.get(kind_index)?;
                self.kind = kind_index;
                let first = match self.direction.unwrap_or(Direction::Forward) {
                    Direction::Forward => *self.blocks.start(),
                    Direction::Reverse => *self.blocks.end(),
                };
                (kind_index, coverage, first)
            }
        };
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
            (Piece::Open { kind_index, tail_index, blocks: blocks.clone() }, blocks)
        };
        let next = match self.direction.unwrap_or(Direction::Forward) {
            Direction::Forward => blocks.end().checked_add(1),
            Direction::Reverse => blocks.start().checked_sub(1),
        };
        if let Some(next) = next.filter(|next| self.blocks.contains(next)) {
            self.from = Some(next);
        } else {
            self.from = None;
            self.kind = kind_index + 1;
        }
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

    /// The index relation the sources serve.
    pub fn entry(&self) -> &Entry {
        &self.entry
    }

    /// The blocks the index spans.
    pub fn blocks(&self) -> RangeInclusive<u32> {
        self.blocks.clone()
    }

    /// Each source file with the blocks it serves.
    pub fn files(&self) -> Files<'_> {
        Files { index: self, state: CoverageCursor::new(self.blocks(), None, None) }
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
        occurrence: Occurrence,
        blocks: RangeInclusive<u32>,
        prefix: &[u8],
        direction: Direction,
        limit: usize,
        admission: &Charge,
    ) -> Result<Candidates<(), (), ()>, StoreError> {
        self.validate_in(occurrence, &blocks)?;
        let state = self.open_scan(
            CoverageCursor::new(blocks, Some(occurrence), Some(direction)),
            prefix,
            limit,
            admission,
            None,
        )?;
        Ok(Candidates { state, source: (), admission: (), active: () })
    }

    /// Encodes a typed value for the declared domain at `block`.
    ///
    /// A representation change has a removal prefix and an addition prefix. Otherwise the
    /// second slot holds the ordinary prefix. A value outside a side's domain has no prefix.
    pub fn prefixes(
        &self,
        occurrence: Occurrence,
        block: u32,
        value: &dyn Array,
        row: usize,
        admit: &mut Charge,
    ) -> Result<[Option<Vec<u8>>; 2], StoreError> {
        if !self.blocks.contains(&block)
            || !self.kinds.iter().any(|one| one.occurrence == occurrence)
        {
            return Err(StoreError::InvalidSource);
        }
        let mut compilation = crate::import::charge(self.charge.budget(), 0)?;
        self.history
            .lookup_encoding(&self.entry, occurrence, block, &mut compilation)?
            .prefixes(value, row, None, admit)
    }

    /// Every prepared row whose key starts with `prefix`, preserving its block and payload.
    /// An additional matching row beyond `limit` is an error, never a truncated success.
    /// The caller retains admitted allocations until the iterator and its returned rows drop.
    pub fn rows<'index>(
        &'index self,
        prefix: &[u8],
        limit: usize,
        admission: &'index mut Charge,
        active: &'index (dyn Fn() -> bool + Sync),
    ) -> Result<
        Candidates<&'index Self, &'index mut Charge, &'index (dyn Fn() -> bool + Sync)>,
        StoreError,
    > {
        self.candidates(
            CoverageCursor::new(self.blocks(), None, None),
            prefix,
            limit,
            admission,
            active,
        )
    }

    /// Reads one occurrence kind over a covered interval that uses the same prefix encoding.
    pub fn rows_in<'index>(
        &'index self,
        occurrence: Occurrence,
        blocks: RangeInclusive<u32>,
        prefix: &[u8],
        limit: usize,
        admission: &'index mut Charge,
        active: &'index (dyn Fn() -> bool + Sync),
    ) -> Result<
        Candidates<&'index Self, &'index mut Charge, &'index (dyn Fn() -> bool + Sync)>,
        StoreError,
    > {
        self.validate_in(occurrence, &blocks)?;
        self.candidates(
            CoverageCursor::new(blocks, Some(occurrence), None),
            prefix,
            limit,
            admission,
            active,
        )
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

    fn validate_in(
        &self,
        occurrence: Occurrence,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        availability::nonempty(blocks)?;
        if blocks.start() < self.blocks.start()
            || blocks.end() > self.blocks.end()
            || !self.kinds.iter().any(|coverage| coverage.occurrence == occurrence)
        {
            return Err(StoreError::InvalidRange);
        }
        Ok(())
    }

    fn candidates<'index>(
        &'index self,
        files: CoverageCursor,
        prefix: &[u8],
        limit: usize,
        admission: &'index mut Charge,
        active: &'index (dyn Fn() -> bool + Sync),
    ) -> Result<
        Candidates<&'index Self, &'index mut Charge, &'index (dyn Fn() -> bool + Sync)>,
        StoreError,
    > {
        let state = self.open_scan(files, prefix, limit, admission, Some(active))?;
        Ok(Candidates { state, source: self, admission, active })
    }

    fn open_scan(
        &self,
        files: CoverageCursor,
        prefix: &[u8],
        limit: usize,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<PostingScan, StoreError> {
        crate::import::require_active(active)?;
        let charge = self.workspace(admission, prefix.len())?;
        Ok(PostingScan {
            prefix: Vec::from(prefix),
            files,
            current: None,
            piece: None,
            items: None,
            names: None,
            working: None,
            left: limit,
            completed_bytes: 0,
            charge,
        })
    }
}

/// Reservations for one read, released together unless the output moves to the recipient.
struct Workspace {
    output: Charge,
    prepared: Option<Charge>,
}

/// Owned cursor state for a prefix scan over an [`Index`].
struct PostingScan {
    prefix: Vec<u8>,
    files: CoverageCursor,
    current: Option<Reading>,
    piece: Option<(Occurrence, RangeInclusive<u32>)>,
    items: Option<(crate::import::index::items::Cursor, Charge)>,
    names: Option<crate::import::index::items::Sources>,
    working: Option<Workspace>,
    left: usize,
    completed_bytes: u64,
    #[expect(dead_code, reason = "holds the prefix scan reservations until the scan drops")]
    charge: Workspace,
}

/// The prepared rows of an [`Index`] under one key prefix.
pub struct Candidates<Source, Admission, Active> {
    state: PostingScan,
    source: Source,
    admission: Admission,
    active: Active,
}

/// The piece a [`Candidates`] reads: a file's rows under the prefix, or the open rows from the
/// prefix's first key with the blocks they may hold.
#[expect(
    clippy::large_enum_variant,
    reason = "a candidate list holds one reading at a time, so boxing the file cursor would save no space and add an allocation per file"
)]
enum Reading {
    File(file::raw::paged::rows::KeyRows<'static>),
    Open { kind: usize, tail: usize, after: Option<Vec<u8>>, blocks: RangeInclusive<u32> },
}

impl<Source, Admission, Active> fmt::Debug for Candidates<Source, Admission, Active> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidates")
            .field("prefix", &self.state.prefix)
            .field("left", &self.state.left)
            .finish_non_exhaustive()
    }
}

impl PostingScan {
    /// Reads the row `rows` sized as `required`, charging its output.
    fn selected(
        index: &Index,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
        rows: &mut file::raw::paged::rows::KeyRows<'static>,
        required: usize,
    ) -> Result<(file::Row, Charge), StoreError> {
        crate::import::require_active(active)?;
        let slots = (ROW_SLOTS - 1) * size_of::<file::Row>();
        let scanned = rows.key_scan_bytes()?;
        let sized = required.checked_sub(scanned).and_then(|bytes| bytes.checked_add(slots));
        let output = sized.ok_or(StoreError::SizeOverflow)?;
        let held = index.workspace(admission, output)?;
        crate::import::require_active(active)?;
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
        kind: usize,
        tail: usize,
        after: Option<&[u8]>,
        blocks: RangeInclusive<u32>,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        // reason: the cursor selects a piece from these captured coverage ranges.
        let coverage = index.kinds.get(kind).expect("each piece names its captured coverage");
        // reason: the open piece names this block of the captured tail.
        let block = coverage.tail.get(tail).expect("each open piece names its block");
        let file::Kind::Storage(Storage::Changes(entry)) = &coverage.changes else {
            return Err(StoreError::InvalidSource);
        };
        let Some(Rows::Ready(members)) = block.occurrences().0.get(entry) else {
            return Err(StoreError::InvalidSource);
        };
        let exact = self.files.direction.is_some() && !self.prefix.is_empty();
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
            self.current = Some(Reading::Open { kind, tail, after: Some(key.clone()), blocks });
        }
        Ok(Some((row, held.output)))
    }

    fn open_piece(
        &mut self,
        index: &Index,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<bool, StoreError> {
        match self.files.next(index) {
            None => Ok(false),
            Some(Piece::Open { kind_index, tail_index, blocks }) => {
                // reason: each piece carries the ordinal of its captured coverage.
                let coverage =
                    index.kinds.get(kind_index).expect("each piece names its captured coverage");
                self.piece = Some((coverage.occurrence, blocks.clone()));
                self.current =
                    Some(Reading::Open { kind: kind_index, tail: tail_index, after: None, blocks });
                Ok(true)
            }
            Some(Piece::File { kind, kept, blocks }) => {
                let pin = kept.held(&index.history.core().chain.genesis_hash(), kind).owned();
                let finding = crate::pin::finding_bytes(kind, &kept.record().range)?;
                let _finding_guard = index.workspace(admission, finding)?;
                let (region, opening) = pin.region()?;
                let workspace = pin.region_bytes(&region)?;
                let bytes =
                    workspace.checked_add(self.prefix.len()).ok_or(StoreError::SizeOverflow)?;
                let mut working = index.workspace(admission, bytes)?;
                crate::import::require_active(active)?;
                let pages = pin.into_region(&region, opening, workspace)?;
                let (member, _, versions) =
                    crate::import::index::bounds(&self.prefix, &blocks, region.region().domain());
                let file::Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) = kind
                else {
                    return Err(StoreError::InvalidSource);
                };
                self.piece = Some((crate::import::index::identity::decode(entry)?.0, blocks));
                let rows =
                    if let Some(direction) = self.files.direction.filter(|_| !member.is_empty()) {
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
                crate::import::require_active(active)?;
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
        active: Option<&dyn Fn() -> bool>,
        mut rows: file::raw::paged::rows::KeyRows<'static>,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let required = match active {
            Some(active) => rows.required_with(Some(&|| !active())),
            None => rows.required_with(None),
        };
        let required = match required {
            Ok(required) => required,
            Err(error) => {
                self.completed_bytes =
                    self.completed_bytes.saturating_add(rows.reads().requested_bytes);
                return Err(error);
            }
        };
        if let Some(required) = required {
            let row = match Self::selected(index, admission, active, &mut rows, required) {
                Ok(row) => row,
                Err(error) => {
                    self.completed_bytes =
                        self.completed_bytes.saturating_add(rows.reads().requested_bytes);
                    return Err(error);
                }
            };
            self.current = Some(Reading::File(rows));
            return Ok(Some(row));
        }
        self.completed_bytes = self.completed_bytes.saturating_add(rows.reads().requested_bytes);
        crate::import::require_active(active)?;
        self.working = None;
        Ok(None)
    }

    fn read(
        &mut self,
        index: &Index,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        // Bound: each pass consumes one row from the active piece or opens one of the finite pieces.
        loop {
            crate::import::require_active(active)?;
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
                Some(Reading::File(rows)) => self.read_file(index, admission, active, rows)?,
                Some(Reading::Open { kind, tail, after, blocks }) => {
                    self.read_open(index, admission, kind, tail, after.as_deref(), blocks)?
                }
                None => None,
            };
            if let Some((row, mut held)) = found {
                let (family, blocks) =
                    self.piece.as_ref().expect("the row belongs to an open piece");
                self.items = Some((
                    crate::import::index::items::Cursor::try_new(
                        row,
                        blocks.clone(),
                        *family,
                        self.files.direction.unwrap_or(Direction::Forward),
                        &mut held,
                    )?,
                    held,
                ));
                continue;
            }
            if !self.open_piece(index, admission, active)? {
                return Ok(None);
            }
        }
    }

    fn next_charged(
        &mut self,
        index: &Index,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Option<Result<(file::Row, Charge), StoreError>> {
        if self.items.is_none() && self.current.is_none() && self.files.is_exhausted(index) {
            return None;
        }
        let row = self.read(index, admission, active);
        if !matches!(row, Ok(Some(_))) {
            self.files.clear(index);
            self.items = None;
            if let Some(Reading::File(rows)) = self.current.take() {
                self.completed_bytes =
                    self.completed_bytes.saturating_add(rows.reads().requested_bytes);
            }
            self.working = None;
        }
        row.transpose()
    }
}

impl<Source, Admission, Active> Candidates<Source, Admission, Active> {
    /// Total storage bytes requested from closed index files by this cursor so far.
    pub fn read_bytes(&self) -> u64 {
        let active = match &self.state.current {
            Some(Reading::File(rows)) => rows.reads().requested_bytes,
            Some(Reading::Open { kind: _, tail: _, after: _, blocks: _ }) | None => 0,
        };
        self.state.completed_bytes.saturating_add(active)
    }
}

impl Candidates<(), (), ()> {
    /// Whether the selected member has another occurrence in the block just returned.
    pub fn continues(&self) -> bool {
        self.state.items.as_ref().is_some_and(|(cursor, _)| cursor.continues())
    }

    /// Advances an owned cursor by one row, borrowing `index` and `admission` for this step only.
    pub fn advance(
        &mut self,
        index: &Index,
        admission: &Charge,
    ) -> Option<Result<(file::Row, Charge), StoreError>> {
        self.state.next_charged(index, admission, None)
    }
}

impl<'index> Candidates<&'index Index, &'index mut Charge, &'index (dyn Fn() -> bool + Sync)> {
    /// Reads the next row with its reservation, which can drop with the row before the scan ends.
    pub fn next_charged(&mut self) -> Option<Result<(file::Row, Charge), StoreError>> {
        self.state.next_charged(self.source, self.admission, Some(self.active))
    }
}

impl<'index> Iterator
    for Candidates<&'index Index, &'index mut Charge, &'index (dyn Fn() -> bool + Sync)>
{
    type Item = Result<file::Row, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let selected = self.state.next_charged(self.source, self.admission, Some(self.active))?;
        let (row, charge) = match selected {
            Ok(row) => row,
            Err(error) => return Some(Err(error)),
        };
        self.admission.absorb(charge);
        Some(Ok(row))
    }
}

pub(crate) fn prepare(
    store: &Arc<Store>,
    history: Arc<History>,
    entry: Entry,
    occurrences: &[Occurrence],
    blocks: RangeInclusive<u32>,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Index, StoreError> {
    if !matches!(entry, Entry::Index(_)) || !Arc::ptr_eq(history.core(), store.core()) {
        return Err(StoreError::InvalidSource);
    }
    history.lookup_bounds(&entry, &blocks)?;
    crate::import::require_active(Some(active))?;
    let mut charge = budget
        .charge(availability::entry_bytes(&entry)? + size_of::<Index>() + 2 * size_of::<usize>())?;
    let latest = store.core().published.load_full();
    let open = latest
        .published
        .drained()
        .checked_add(1)
        .map(|first| first.max(*blocks.start()))
        .filter(|first| first <= blocks.end());
    let mut kinds = Vec::new();
    charge.reserve(&mut kinds, occurrences.len())?;
    for &occurrence in occurrences {
        let physical = occurrence.entry(&entry)?;
        let path = availability::entry_bytes(&physical)?;
        charge.grow(path * (1 + usize::from(occurrence == Occurrence::Keys)))?;
        let genesis = if occurrence == Occurrence::Keys {
            Some(file::Kind::Storage(Storage::Snapshot(physical.clone())))
        } else {
            None
        };
        let coverage = Coverage {
            occurrence,
            changes: file::Kind::Storage(Storage::Changes(physical)),
            genesis,
            open,
            tail: Vec::new(),
        };
        kinds.push(coverage);
    }
    let public = latest.public_catalogue();
    let catalogue = latest.published.catalogue.clone();
    for coverage in &mut kinds {
        let occurrence = coverage.occurrence;
        let _ = history.lookup_typed(store, &entry, occurrence, &blocks, Some(budget))?;
        let mut next = Some(*blocks.start());
        // Bound: next advances past each covering file's end block until past blocks or unfiled.
        while let Some(from) = next.filter(|from| blocks.contains(from)) {
            crate::import::require_active(Some(active))?;
            if !coverage.filed(from) {
                next = capture_open(&latest, coverage, from, *blocks.end(), &mut charge)?;
                break;
            }
            let Some((binding, held)) = covered(&catalogue, coverage.at(from), from) else {
                break;
            };
            let _ = public.row(binding)?;
            next = held.record().range.blocks().end().checked_add(1);
        }
        if let Some(block) = next.filter(|from| blocks.contains(from)) {
            history.require_lookup_input(store, &entry, occurrence, block, budget)?;
            return Err(StoreError::MissingIndexRows { index: occurrence, block });
        }
    }
    crate::import::require_active(Some(active))?;
    Ok(Index { history, entry, blocks, catalogue, kinds, charge })
}

fn capture_open(
    latest: &crate::store::Committed,
    coverage: &mut Coverage,
    open: u32,
    end: u32,
    charge: &mut Charge,
) -> Result<Option<u32>, StoreError> {
    let file::Kind::Storage(Storage::Changes(physical)) = &coverage.changes else {
        return Err(StoreError::InvalidSource);
    };
    let mut expected = open;
    for (_, range, source) in &latest.sources {
        if *range.start() > end {
            break;
        }
        for block in source.overlays().iter().take_while(|block| block.number() <= end) {
            let number = block.number();
            let group = block.occurrences().0.get(physical);
            if matches!(group, Some(Rows::Pending)) {
                return Err(StoreError::KeysPending { block: number });
            }
            if number < open {
                continue;
            }
            if number != expected || group.is_none() {
                return Ok(Some(expected));
            }
            charge.reserve(&mut coverage.tail, 1)?;
            coverage.tail.push(block.clone());
            if number == end {
                return Ok(None);
            }
            expected += 1;
        }
    }
    Ok(Some(expected))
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
mod tests;
