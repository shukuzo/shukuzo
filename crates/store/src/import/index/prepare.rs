use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::Array;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;

use crate::file::{self, Storage};
use crate::import::History;
use crate::import::index::identity::Occurrence;
use crate::import::index::{RunBuilder, Runs, fill};
use crate::{Store, StoreError, availability};

// The single-row batch's Vec reserves four slots for this row type.
const ROW_SLOTS: usize = 4;

/// Complete canonical Index sources for one relation at one captured chain point: the files of
/// the closed ranges and the open blocks' rows, derived from the capture in memory.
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
                Piece::Open { kind_index: _, tail_index: _, rows: _, blocks: _ } => {}
            }
        }
        None
    }
}

const _: () = assert!(size_of::<Coverage>() == 136);

struct Coverage {
    occurrence: Occurrence,
    changes: file::Kind,
    genesis: Option<file::Kind>,
    /// The first block no file covers, where the open rows begin.
    open: Option<u32>,
    /// The open blocks' rows, in block order.
    tail: Vec<(RangeInclusive<u32>, Runs)>,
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
    File {
        kind: &'index file::Kind,
        kept: &'index crate::pin::Kept,
        blocks: RangeInclusive<u32>,
    },
    Open {
        kind_index: usize,
        tail_index: usize,
        rows: &'index [file::Row],
        blocks: RangeInclusive<u32>,
    },
}

struct CoverageCursor {
    kind: usize,
    from: Option<u32>,
    blocks: RangeInclusive<u32>,
    occurrence: Option<Occurrence>,
}

impl CoverageCursor {
    const fn new(blocks: RangeInclusive<u32>, occurrence: Option<Occurrence>) -> Self {
        Self { kind: 0, from: None, blocks, occurrence }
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
                let coverage = index.kinds.get(kind_index)?;
                self.kind = kind_index;
                (kind_index, coverage, *self.blocks.start())
            }
        };
        let (piece, last) = if coverage.filed(from) {
            let ((kind, _), kept) = covered(&index.catalogue, coverage.at(from), from)
                .expect("preparation validated this immutable cover");
            let mut last = (*kept.record().range.blocks().end()).min(*self.blocks.end());
            if let Some(open) = coverage.open {
                last = last.min(open - 1);
            }
            (Piece::File { kind, kept, blocks: from..=last }, last)
        } else {
            let (tail_index, (range, runs)) = coverage
                .tail
                .iter()
                .enumerate()
                .find(|(_, (range, _))| range.contains(&from))
                .expect("preparation derived every open block");
            let last = (*range.end()).min(*self.blocks.end());
            (Piece::Open { kind_index, tail_index, rows: runs.rows(), blocks: from..=last }, last)
        };
        if let Some(next) = last.checked_add(1).filter(|next| self.blocks.contains(next)) {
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
        Files { index: self, state: CoverageCursor::new(self.blocks(), None) }
    }

    /// The pallet and entry name of a posting source prefix at `block`, when declared.
    pub fn source_name(
        &self,
        block: u32,
        prefix: &[u8],
    ) -> Result<Option<(&str, &str)>, StoreError> {
        self.history.lookup_source_name(&self.entry, block, prefix)
    }

    /// A logical file scan through the identities this Index preparation captured.
    pub fn scan(
        self: &Arc<Self>,
        kind: &Storage,
        blocks: RangeInclusive<u32>,
    ) -> Result<crate::import::cursor::Rows, StoreError> {
        let key = file::Kind::Storage(kind.clone());
        availability::nonempty(&blocks)?;
        if self.source(&key, *blocks.start()).is_none() {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        let hold = crate::store::Hold::Captured(*blocks.start());
        let core = self.history.core();
        let mut rows = crate::import::cursor::Rows::new(
            Arc::clone(core),
            &core.chain.genesis_hash(),
            key,
            blocks,
            hold,
        )?;
        rows.prepared(Arc::clone(self));
        Ok(rows)
    }

    /// Opens an owned cursor over one occurrence kind and covered interval, borrowing the index
    /// only during each advance.
    pub fn cursor_in(
        &self,
        occurrence: Occurrence,
        blocks: RangeInclusive<u32>,
        prefix: &[u8],
        limit: usize,
        admission: &Charge,
    ) -> Result<Candidates<(), (), ()>, StoreError> {
        self.validate_in(occurrence, &blocks)?;
        let state = self.open_scan(
            CoverageCursor::new(blocks, Some(occurrence)),
            prefix,
            limit,
            admission,
            None,
        )?;
        Ok(Candidates { state, source: (), admission: (), active: () })
    }

    /// The last block of the single closed file or open piece covering `from` within `from..=end`.
    pub fn piece_end(
        &self,
        occurrence: Occurrence,
        from: u32,
        end: u32,
    ) -> Result<u32, StoreError> {
        if from > end || from < *self.blocks.start() || end > *self.blocks.end() {
            return Err(StoreError::InvalidRange);
        }
        let coverage = self
            .kinds
            .iter()
            .find(|coverage| coverage.occurrence == occurrence)
            .ok_or(StoreError::InvalidRange)?;
        if coverage.filed(from) {
            let (_, kept) = covered(&self.catalogue, coverage.at(from), from)
                .expect("preparation validated this immutable cover");
            let mut last = (*kept.record().range.blocks().end()).min(end);
            if let Some(open) = coverage.open {
                last = last.min(open - 1);
            }
            Ok(last)
        } else {
            let (range, _) = coverage
                .tail
                .iter()
                .find(|(range, _)| range.contains(&from))
                .expect("preparation derived every open block");
            Ok((*range.end()).min(end))
        }
    }

    /// The first block of the single closed file or open piece covering `to` within `start..=to`.
    pub fn piece_start(
        &self,
        occurrence: Occurrence,
        start: u32,
        to: u32,
    ) -> Result<u32, StoreError> {
        if start > to || start < *self.blocks.start() || to > *self.blocks.end() {
            return Err(StoreError::InvalidRange);
        }
        let coverage = self
            .kinds
            .iter()
            .find(|coverage| coverage.occurrence == occurrence)
            .ok_or(StoreError::InvalidRange)?;
        if coverage.filed(to) {
            let (_, kept) = covered(&self.catalogue, coverage.at(to), to)
                .expect("preparation validated this immutable cover");
            Ok((*kept.record().range.blocks().start()).max(start))
        } else {
            let (range, _) = coverage
                .tail
                .iter()
                .find(|(range, _)| range.contains(&to))
                .expect("preparation derived every open block");
            Ok((*range.start()).max(start))
        }
    }

    pub(crate) fn source(
        &self,
        kind: &file::Kind,
        block: u32,
    ) -> Option<(&crate::pin::Kept, RangeInclusive<u32>)> {
        let coverage = self.kinds.iter().find(|one| one.at(block) == kind && one.filed(block))?;
        if !self.blocks.contains(&block) {
            return None;
        }
        let (_, row) = covered(&self.catalogue, kind, block)?;
        let range = row.record().range.blocks();
        let mut last = (*range.end()).min(*self.blocks.end());
        if let Some(open) = coverage.open {
            last = last.min(open - 1);
        }
        Some((row, (*range.start()).max(*self.blocks.start())..=last))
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
        self.candidates(CoverageCursor::new(self.blocks(), None), prefix, limit, admission, active)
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
            CoverageCursor::new(blocks, Some(occurrence)),
            prefix,
            limit,
            admission,
            active,
        )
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
            working: None,
            left: limit,
            completed_bytes: 0,
            _charge: charge,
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
    working: Option<Workspace>,
    left: usize,
    completed_bytes: u64,
    _charge: Workspace,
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
    Open { kind: usize, tail: usize, row: usize, blocks: RangeInclusive<u32> },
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
        &mut self,
        index: &Index,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
        rows: &mut file::raw::paged::rows::KeyRows<'static>,
        required: usize,
    ) -> Result<(file::Row, Charge), StoreError> {
        crate::import::require_active(active)?;
        if self.left == 0 {
            return Err(StoreError::TooManyRows);
        }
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
        self.left -= 1;
        Ok((row, held.output))
    }

    /// Copies the open row `row` out under the recipient's reservation.
    fn open_row(
        &mut self,
        index: &Index,
        admission: &Charge,
        row: &file::Row,
    ) -> Result<(file::Row, Charge), StoreError> {
        if self.left == 0 {
            return Err(StoreError::TooManyRows);
        }
        let output = row
            .bytes()
            .checked_add(ROW_SLOTS * size_of::<file::Row>())
            .ok_or(StoreError::SizeOverflow)?;
        let held = index.workspace(admission, output)?;
        self.left -= 1;
        Ok((row.clone(), held.output))
    }

    fn read_open(
        &mut self,
        index: &Index,
        admission: &Charge,
        kind: usize,
        tail: usize,
        mut row: usize,
        blocks: RangeInclusive<u32>,
    ) -> Result<Option<(file::Row, Charge)>, StoreError> {
        let all = index
            .kinds
            .get(kind)
            .and_then(|coverage| coverage.tail.get(tail))
            .expect("open piece indexes the prepared index")
            .1
            .rows();
        let prefix = self.prefix.as_slice();
        // Bound: advances `row` across the finite open rows matching `prefix`.
        while let Some(candidate) = all.get(row) {
            if !candidate.key().starts_with(prefix) {
                break;
            }
            row += 1;
            if blocks.contains(&candidate.block) {
                let found = self.open_row(index, admission, candidate)?;
                self.current = Some(Reading::Open { kind, tail, row, blocks });
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    fn open_piece(
        &mut self,
        index: &Index,
        admission: &Charge,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<bool, StoreError> {
        match self.files.next(index) {
            None => Ok(false),
            Some(Piece::Open { kind_index, tail_index, rows, blocks }) => {
                let first = rows.partition_point(|row| row.key() < self.prefix.as_slice());
                self.current =
                    Some(Reading::Open { kind: kind_index, tail: tail_index, row: first, blocks });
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
                let rows =
                    file::raw::paged::rows::KeyRows::new(pages, blocks, Some(self.prefix.clone()));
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
            let row = match self.selected(index, admission, active, &mut rows, required) {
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
            match self.current.take() {
                Some(Reading::File(rows)) => {
                    let found = self.read_file(index, admission, active, rows)?;
                    if let Some(found) = found {
                        return Ok(Some(found));
                    }
                }
                Some(Reading::Open { kind, tail, row, blocks }) => {
                    let found = self.read_open(index, admission, kind, tail, row, blocks)?;
                    if let Some(found) = found {
                        return Ok(Some(found));
                    }
                }
                None => {}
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
        if self.current.is_none() && self.files.is_exhausted(index) {
            return None;
        }
        let row = self.read(index, admission, active);
        if !matches!(row, Ok(Some(_))) {
            self.files.clear(index);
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
            Some(Reading::Open { kind: _, tail: _, row: _, blocks: _ }) | None => 0,
        };
        self.state.completed_bytes.saturating_add(active)
    }
}

impl Candidates<(), (), ()> {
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

#[expect(
    clippy::too_many_arguments,
    reason = "one lookup's capture, entry, occurrences, blocks and prefixes, with its budget and cancellation"
)]
pub(crate) fn prepare(
    store: &Arc<Store>,
    history: Arc<History>,
    entry: Entry,
    occurrences: &[Occurrence],
    blocks: RangeInclusive<u32>,
    prefixes: &[&[u8]],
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
    let open = history
        .open_blocks()
        .map(|open| (*open.start()).max(*blocks.start()))
        .filter(|open| open <= blocks.end());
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
    let latest = store.core().published.load_full();
    let public = latest.public_catalogue();
    let catalogue = latest.published.catalogue.clone();
    for coverage in &mut kinds {
        let occurrence = coverage.occurrence;
        let mut next = Some(*blocks.start());
        // Bound: next advances past each covering file's end block until past blocks or unfiled.
        while let Some(from) = next.filter(|from| blocks.contains(from) && coverage.filed(*from)) {
            crate::import::require_active(Some(active))?;
            let Some((binding, held)) = covered(&catalogue, coverage.at(from), from) else {
                history.lookup_sources(store, &entry, occurrence, &(from..=from), Some(budget))?;
                return Err(fill::refusal(store, &entry, occurrence, from, budget, active));
            };
            let _ = public.row(binding)?;
            next = held.record().range.blocks().end().checked_add(1);
        }
        if let Some(open) = open {
            let open = open..=*blocks.end();
            coverage.tail =
                tail(store, &history, &entry, occurrence, open, prefixes, budget, active)?;
        }
    }
    crate::import::require_active(Some(active))?;
    Ok(Index { history, entry, blocks, catalogue, kinds, charge })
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

/// The rows under `prefixes` of the open `blocks` of one occurrence, derived from the captured
/// history in memory, in pieces cut where a key's representation changes.
#[expect(
    clippy::too_many_arguments,
    reason = "the open blocks of one occurrence of one capture, under its lookup's prefixes, with the store its sources are checked in"
)]
fn tail(
    store: &Store,
    history: &History,
    entry: &Entry,
    occurrence: Occurrence,
    blocks: RangeInclusive<u32>,
    prefixes: &[&[u8]],
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Vec<(RangeInclusive<u32>, Runs)>, StoreError> {
    let mut pieces = Vec::new();
    let mut charge = budget.charge(0)?;
    let mut next = Some(*blocks.start());
    // Bound: next advances past each piece's end block until past blocks.end().
    while let Some(from) = next.filter(|from| blocks.contains(from)) {
        crate::import::require_active(Some(active))?;
        let through = match occurrence {
            Occurrence::Keys => key_end(history, entry, from, *blocks.end())?,
            Occurrence::Events | Occurrence::Signers => *blocks.end(),
        };
        let range = from..=through;
        let _ = history.lookup_typed(store, entry, occurrence, &range, Some(budget))?;
        let rows = changes(history, entry, occurrence, range.clone(), prefixes, budget, active)?;
        charge.reserve(&mut pieces, 1)?;
        pieces.push((range, rows));
        next = through.checked_add(1);
    }
    Ok(pieces)
}

/// The last block before the next key representation cut after `from`, or `through`.
fn key_end(history: &History, entry: &Entry, from: u32, through: u32) -> Result<u32, StoreError> {
    let declarations =
        history.indices().get(entry).ok_or(StoreError::UnknownIndex { block: from })?;
    let first = declarations.partition_point(|(run, _)| *run.end() < from.saturating_sub(1));
    let last = declarations.partition_point(|(run, _)| *run.start() <= through);
    let Some(relevant) = declarations.get(first..last) else { return Ok(through) };
    for [(older, old), (newer, new)] in relevant.array_windows() {
        let boundary = *newer.start();
        if !(from..=through).contains(&boundary) || older.end().checked_add(1) != Some(boundary) {
            continue;
        }
        if super::domain::cuts(old.as_ref(), new.as_ref()) {
            return Ok(if boundary == from { from } else { boundary - 1 });
        }
    }
    Ok(through)
}

/// The index rows under `prefixes` of `range`, streamed from the captured history and sorted in
/// memory.
fn changes(
    history: &History,
    entry: &Entry,
    occurrence: Occurrence,
    range: RangeInclusive<u32>,
    prefixes: &[&[u8]],
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Runs, StoreError> {
    let lease = {
        let _files_guard = history.core().files.read();
        history.core().lease(range.start().saturating_sub(1))
    };
    let mut ordered = RunBuilder::in_memory(*range.start(), Some(budget), Arc::new(lease))?;
    let wanted = history.wanted(entry, range, occurrence)?;
    derive(history, wanted, prefixes, &mut ordered, Some(budget), Some(active))?;
    ordered.finish()
}

/// Streams the rows under `prefixes` of `wanted` from the captured history into `ordered`; the
/// caller checked that the history holds their sources.
pub(crate) fn derive(
    history: &History,
    wanted: super::Wanted<'_>,
    prefixes: &[&[u8]],
    ordered: &mut RunBuilder,
    budget: Option<&Arc<Budget>>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<(), StoreError> {
    let Ok(page_rows) = usize::try_from(file::PAGE_ROWS) else {
        return Err(StoreError::CountOverflow);
    };
    let publication = history.lookup_publication(*wanted.blocks().start());
    history.stream_index(
        wanted.under(prefixes),
        publication,
        page_rows,
        budget,
        active,
        &mut |rows, _held| {
            crate::import::require_active(active)?;
            for row in rows {
                if prefixes.iter().any(|prefix| row.key().starts_with(prefix)) {
                    ordered.push(row)?;
                }
            }
            Ok(true)
        },
    )
}

#[cfg(test)]
mod tests;
