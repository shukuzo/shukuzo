use core::ops::RangeInclusive;
use core::{fmt, slice};
use std::sync::Arc;

use arrow::array::Array;

use shukuzo_core::merkle::Entry;

use crate::file::Storage;
use crate::import::index::identity::Occurrence;
use crate::import::index::{RunBuilder, Runs, fill};
use crate::import::{History, require_active};
use crate::{Store, StoreError, availability, file};
use shukuzo_core::memory::{Budget, Charge};

/// How long a lookup waits for the closing slot before it checks its cancellation again.
const CLOSING_POLL: core::time::Duration = core::time::Duration::from_millis(50);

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
pub struct Files<'index>(Covered<'index>);

impl fmt::Debug for Files<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Files").finish_non_exhaustive()
    }
}

impl<'index> Iterator for Files<'index> {
    type Item = (&'index Storage, RangeInclusive<u32>);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.find_map(|piece| match piece {
            Piece::File { kind: file::Kind::Storage(kind), kept: _, blocks } => {
                Some((kind, blocks))
            }
            Piece::File { kind: _, kept: _, blocks: _ } => {
                unreachable!("a lookup reads storage regions")
            }
            Piece::Open { rows: _, blocks: _ } => None,
        })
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
    File { kind: &'index file::Kind, kept: &'index crate::pin::Kept, blocks: RangeInclusive<u32> },
    Open { rows: &'index [file::Row], blocks: RangeInclusive<u32> },
}

struct Covered<'index> {
    index: &'index Index,
    remaining: slice::Iter<'index, Coverage>,
    current: Option<(&'index Coverage, u32)>,
    blocks: RangeInclusive<u32>,
    occurrence: Option<Occurrence>,
}

impl<'index> Covered<'index> {
    fn new(
        index: &'index Index,
        blocks: RangeInclusive<u32>,
        occurrence: Option<Occurrence>,
    ) -> Self {
        Self { index, remaining: index.kinds.iter(), current: None, blocks, occurrence }
    }
}

impl<'index> Iterator for Covered<'index> {
    type Item = Piece<'index>;

    fn next(&mut self) -> Option<Self::Item> {
        let (coverage, from) = match self.current {
            Some(current) => current,
            None => {
                let coverage = self.remaining.find(|coverage| {
                    self.occurrence.is_none_or(|one| coverage.occurrence == one)
                })?;
                (coverage, *self.blocks.start())
            }
        };
        let (piece, last) = if coverage.filed(from) {
            let ((kind, _), kept) = covered(&self.index.catalogue, coverage.at(from), from)
                .expect("preparation validated this immutable cover");
            let mut last = (*kept.record().range.blocks().end()).min(*self.blocks.end());
            if let Some(open) = coverage.open {
                last = last.min(open - 1);
            }
            (Piece::File { kind, kept, blocks: from..=last }, last)
        } else {
            let (range, runs) = coverage
                .tail
                .iter()
                .find(|(range, _)| range.contains(&from))
                .expect("preparation derived every open block");
            let last = (*range.end()).min(*self.blocks.end());
            (Piece::Open { rows: runs.rows(), blocks: from..=last }, last)
        };
        self.current = last
            .checked_add(1)
            .filter(|next| self.blocks.contains(next))
            .map(|next| (coverage, next));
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
        Files(Covered::new(self, self.blocks(), None))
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
            .prefixes(value, row, admit)
    }

    /// Every prepared row whose key starts with `prefix`, preserving its block and payload.
    /// An additional matching row beyond `limit` is an error, never a truncated success.
    /// The caller retains admitted allocations until the iterator and its returned rows drop.
    pub fn rows<'index>(
        &'index self,
        prefix: &[u8],
        limit: usize,
        admission: &'index mut Charge,
        active: &'index dyn Fn() -> bool,
    ) -> Result<Candidates<'index>, StoreError> {
        self.candidates(Covered::new(self, self.blocks(), None), prefix, limit, admission, active)
    }

    /// Reads one occurrence kind over a covered interval that uses the same prefix encoding.
    pub fn rows_in<'index>(
        &'index self,
        occurrence: Occurrence,
        blocks: RangeInclusive<u32>,
        prefix: &[u8],
        limit: usize,
        admission: &'index mut Charge,
        active: &'index dyn Fn() -> bool,
    ) -> Result<Candidates<'index>, StoreError> {
        availability::nonempty(&blocks)?;
        if blocks.start() < self.blocks.start()
            || blocks.end() > self.blocks.end()
            || !self.kinds.iter().any(|coverage| coverage.occurrence == occurrence)
        {
            return Err(StoreError::InvalidRange);
        }
        self.candidates(
            Covered::new(self, blocks, Some(occurrence)),
            prefix,
            limit,
            admission,
            active,
        )
    }

    fn candidates<'index>(
        &'index self,
        files: Covered<'index>,
        prefix: &[u8],
        limit: usize,
        admission: &'index mut Charge,
        active: &'index dyn Fn() -> bool,
    ) -> Result<Candidates<'index>, StoreError> {
        require_active(Some(active))?;
        let charge = self.workspace(admission, prefix.len())?;
        require_active(Some(active))?;
        Ok(Candidates {
            index: self,
            prefix: Vec::from(prefix),
            files,
            current: None,
            working: None,
            left: limit,
            admission,
            active,
            _charge: charge,
        })
    }
}

/// Reservations for one read, released together unless the output moves to the recipient.
struct Workspace {
    output: Charge,
    prepared: Option<Charge>,
}

/// The prepared rows of an [`Index`] under one key prefix.
pub struct Candidates<'index> {
    index: &'index Index,
    prefix: Vec<u8>,
    files: Covered<'index>,
    current: Option<Reading<'index>>,
    working: Option<Workspace>,
    left: usize,
    admission: &'index mut Charge,
    active: &'index dyn Fn() -> bool,
    _charge: Workspace,
}

/// The piece a [`Candidates`] reads: a file's rows under the prefix, or the open rows from the
/// prefix's first key with the blocks they may hold.
#[expect(
    clippy::large_enum_variant,
    reason = "a candidate list holds one reading at a time, so boxing the file cursor would save no space and add an allocation per file"
)]
enum Reading<'index> {
    File(file::raw::paged::rows::KeyRows<'index>),
    Open { rows: slice::Iter<'index, file::Row>, blocks: RangeInclusive<u32> },
}

impl fmt::Debug for Candidates<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Candidates")
            .field("prefix", &self.prefix)
            .field("left", &self.left)
            .finish_non_exhaustive()
    }
}

impl<'index> Candidates<'index> {
    /// Reads the row `rows` sized as `required`, charging its output.
    fn selected(
        &mut self,
        rows: &mut file::raw::paged::rows::KeyRows<'index>,
        required: usize,
    ) -> Result<(file::Row, Charge), StoreError> {
        require_active(Some(self.active))?;
        if self.left == 0 {
            return Err(StoreError::TooManyRows);
        }
        let slots = (ROW_SLOTS - 1) * size_of::<file::Row>();
        let scanned = rows.key_scan_bytes()?;
        let sized = required.checked_sub(scanned).and_then(|bytes| bytes.checked_add(slots));
        let output = sized.ok_or(StoreError::SizeOverflow)?;
        let held = self.index.workspace(self.admission, output)?;
        require_active(Some(self.active))?;
        // reason: required sizes exactly the next row; read cannot fit another.
        let mut page = rows.read(required)?.expect("a selected row is sized");
        // reason: a sized key-order read returns its selected row.
        let row = page.pop().expect("a sized read returns one row");
        require_active(Some(self.active))?;
        self.left -= 1;
        Ok((row, held.output))
    }

    /// Copies the open row `row` out under the recipient's reservation.
    fn open_row(&mut self, row: &file::Row) -> Result<(file::Row, Charge), StoreError> {
        if self.left == 0 {
            return Err(StoreError::TooManyRows);
        }
        let output = row
            .bytes()
            .checked_add(ROW_SLOTS * size_of::<file::Row>())
            .ok_or(StoreError::SizeOverflow)?;
        let held = self.index.workspace(self.admission, output)?;
        self.left -= 1;
        Ok((row.clone(), held.output))
    }

    fn read(&mut self) -> Result<Option<(file::Row, Charge)>, StoreError> {
        loop {
            require_active(Some(self.active))?;
            match self.current.take() {
                Some(Reading::File(mut rows)) => {
                    let required = rows.required_with(Some(&|| !(self.active)()))?;
                    if let Some(required) = required {
                        let row = self.selected(&mut rows, required)?;
                        self.current = Some(Reading::File(rows));
                        return Ok(Some(row));
                    }
                    require_active(Some(self.active))?;
                    self.working = None;
                }
                Some(Reading::Open { mut rows, blocks }) => {
                    let prefix = self.prefix.as_slice();
                    let mut matching =
                        rows.by_ref().take_while(|row| row.key().starts_with(prefix));
                    if let Some(row) = matching.find(|row| blocks.contains(&row.block)) {
                        let row = self.open_row(row)?;
                        self.current = Some(Reading::Open { rows, blocks });
                        return Ok(Some(row));
                    }
                }
                None => {}
            }
            match self.files.next() {
                None => return Ok(None),
                Some(Piece::Open { rows, blocks }) => {
                    let first = rows.partition_point(|row| row.key() < self.prefix.as_slice());
                    let rows = rows.get(first..).expect("a partition point lies within its slice");
                    self.current = Some(Reading::Open { rows: rows.iter(), blocks });
                }
                Some(Piece::File { kind, kept, blocks }) => {
                    let pin = kept.held(&self.index.history.core().chain.genesis_hash(), kind);
                    let finding = crate::pin::finding_bytes(kind, &kept.record().range)?;
                    let _finding_guard = self.index.workspace(self.admission, finding)?;
                    let (region, opening) = pin.region()?;
                    let workspace = pin.region_bytes(&region)?;
                    let bytes =
                        workspace.checked_add(self.prefix.len()).ok_or(StoreError::SizeOverflow)?;
                    let mut working = self.index.workspace(self.admission, bytes)?;
                    require_active(Some(self.active))?;
                    let pages = pin.into_region(&region, opening, workspace)?;
                    let rows = file::raw::paged::rows::KeyRows::new(
                        pages,
                        blocks,
                        Some(self.prefix.clone()),
                    );
                    let cursor = rows.key_scan_bytes()?.saturating_sub(workspace);
                    working.output.grow(cursor)?;
                    if let Some(prepared) = &mut working.prepared {
                        prepared.grow(cursor)?;
                    }
                    require_active(Some(self.active))?;
                    self.current = Some(Reading::File(rows));
                    self.working = Some(working);
                }
            }
        }
    }
}

impl Candidates<'_> {
    /// Reads the next row with its reservation, which can drop with the row before the scan ends.
    pub fn next_charged(&mut self) -> Option<Result<(file::Row, Charge), StoreError>> {
        if self.current.is_none()
            && self.files.current.is_none()
            && self.files.remaining.as_slice().is_empty()
        {
            return None;
        }
        let row = self.read();
        if !matches!(row, Ok(Some(_))) {
            self.files.remaining = slice::Iter::default();
            self.files.current = None;
            self.current = None;
            self.working = None;
        }
        row.transpose()
    }
}

impl Iterator for Candidates<'_> {
    type Item = Result<file::Row, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let selected = self.next_charged()?;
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
    require_active(Some(active))?;
    let mut charge = budget
        .charge(availability::entry_bytes(&entry)? + size_of::<Index>() + 2 * size_of::<usize>())?;
    let open = history
        .open_blocks()
        .map(|open| (*open.start()).max(*blocks.start()))
        .filter(|open| open <= blocks.end());
    let mut kinds = Vec::new();
    charge.reserve(&mut kinds, occurrences.len())?;
    for &occurrence in occurrences {
        let physical = store.core().interpretation.entry(occurrence, &entry)?;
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
        ensure(store, &entry, &coverage, &blocks, active)?;
        kinds.push(coverage);
    }
    let latest = store.core().published.load_full();
    let public = latest.file_catalogue(crate::store::FileAccess::Public);
    let catalogue = latest.published.catalogue.clone();
    for coverage in &mut kinds {
        let occurrence = coverage.occurrence;
        let mut next = Some(*blocks.start());
        while let Some(from) = next.filter(|from| blocks.contains(from) && coverage.filed(*from)) {
            require_active(Some(active))?;
            let Some((binding, held)) = covered(&catalogue, coverage.at(from), from) else {
                history.lookup_sources(store, &entry, occurrence, &(from..=from), Some(budget))?;
                return Err(StoreError::MissingHistory { block: from });
            };
            let _ = public.row(binding)?;
            check_region(store, &binding.0, held, budget)?;
            next = held.record().range.blocks().end().checked_add(1);
        }
        if let Some(open) = open {
            let open = open..=*blocks.end();
            coverage.tail =
                tail(store, &history, &entry, occurrence, open, prefixes, budget, active)?;
        }
    }
    require_active(Some(active))?;
    Ok(Index { history, entry, blocks, catalogue, kinds, charge })
}

/// Derives each file of a closed range of `blocks` that `coverage` lacks, one file per hold of
/// the closing slot. A range closing does not want is left for the caller to refuse.
fn ensure(
    store: &Arc<Store>,
    entry: &Entry,
    coverage: &Coverage,
    blocks: &RangeInclusive<u32>,
    active: &dyn Fn() -> bool,
) -> Result<(), StoreError> {
    let mut next = Some(*blocks.start());
    let mut derived = None;
    while let Some(from) = next.filter(|from| blocks.contains(from) && coverage.filed(*from)) {
        let latest = store.core().published.load_full();
        if let Some((_, held)) = covered(&latest.published.catalogue, coverage.at(from), from) {
            next = held.record().range.blocks().end().checked_add(1);
        } else if derived.replace(from) == Some(from) {
            return Ok(());
        } else {
            let _closing_guard = producer(store, active)?;
            fill::derive(store, entry, coverage.occurrence, from)?;
        }
    }
    Ok(())
}

/// The next publisher owns the same slot as closing and pruning.
fn producer<'store>(
    store: &'store Store,
    active: &dyn Fn() -> bool,
) -> Result<parking_lot::MutexGuard<'store, Option<crate::store::CommittedHead>>, StoreError> {
    loop {
        require_active(Some(active))?;
        if let Some(slot) = store.closing().try_lock_for(CLOSING_POLL) {
            return Ok(slot);
        }
    }
}

pub(crate) fn covered<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    kind: &file::Kind,
    from: u32,
) -> Option<(&'catalogue (file::Kind, u32), &'catalogue crate::pin::Kept)> {
    catalogue
        .range((kind.clone(), 0)..=(kind.clone(), from))
        .next_back()
        .filter(|(_, held)| held.record().range.blocks().contains(&from))
}

/// Verifies the exact directory member while its catalogue keeps the physical file.
fn check_region(
    store: &Store,
    binding: &file::Kind,
    kept: &crate::pin::Kept,
    budget: &Arc<Budget>,
) -> Result<(), StoreError> {
    let _finding_guard =
        budget.charge(crate::pin::finding_bytes(binding, &kept.record().range)?)?;
    let pin = kept.held(&store.chain().genesis_hash(), binding);
    let _ = pin.region()?;
    Ok(())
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
    while let Some(from) = next.filter(|from| blocks.contains(from)) {
        require_active(Some(active))?;
        let through = match occurrence {
            Occurrence::Keys => key_end(store, history, entry, from, *blocks.end(), budget)?,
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
fn key_end(
    store: &Store,
    history: &History,
    entry: &Entry,
    from: u32,
    through: u32,
    budget: &Arc<Budget>,
) -> Result<u32, StoreError> {
    let declarations =
        history.indices().get(entry).ok_or(StoreError::UnknownIndex { block: from })?;
    let mut charge = budget.charge(0)?;
    let first = declarations.partition_point(|(run, _)| *run.end() < from.saturating_sub(1));
    let last = declarations.partition_point(|(run, _)| *run.start() <= through);
    let Some(relevant) = declarations.get(first..last) else { return Ok(through) };
    for [(older, old), (newer, new)] in relevant.array_windows() {
        let boundary = *newer.start();
        if !(from..=through).contains(&boundary) || older.end().checked_add(1) != Some(boundary) {
            continue;
        }
        let framed = super::domain::cuts(
            entry,
            store.chain().extension(),
            old.as_ref(),
            new.as_ref(),
            &mut charge,
        )?;
        if framed {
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
    let wanted = history.wanted(entry, range)?.kind(occurrence);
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
            require_active(active)?;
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
