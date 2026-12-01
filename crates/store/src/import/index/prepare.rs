use core::ops::{Bound, RangeInclusive};
use core::{fmt, slice};
use std::sync::Arc;

use arrow::array::Array;

use shukuzo_core::merkle::Entry;

use crate::file::Storage;
use crate::import::index::identity::Occurrence;
use crate::import::index::{Rows, RunBuilder, Runs, Snapshot};
use crate::import::{History, require_active};
use crate::{Store, StoreError, availability, file};
use shukuzo_core::memory::{Budget, Charge};

const CLOSING_POLL: core::time::Duration = core::time::Duration::from_millis(50);
// The single-row batch's Vec reserves four slots for this row type.
const ROW_SLOTS: usize = 4;
const CHUNK_BLOCKS: u32 = 1024;
// Each shared catalogue node has three pointers, a color and padding, and two reference counts.
const NODE_WORDS: usize = 6;
// Descent copies one node at each level. Include the relatives copied by balancing and the new leaf.
const NODES_PER_LEVEL: usize = 8;

/// Complete canonical Index sources for one relation at one captured chain point.
/// Only preparation mints this input; lookup never derives missing sources.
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
        let (kind, _, blocks) = self.0.next()?;
        let file::Kind::Storage(kind) = kind else {
            unreachable!("a lookup reads storage regions")
        };
        Some((kind, blocks))
    }
}

struct Coverage {
    occurrence: Occurrence,
    first: u32,
    changes: file::Kind,
    genesis: Option<file::Kind>,
}

const _: () = assert!(
    size_of::<Coverage>()
        <= size_of::<file::Kind>() + size_of::<Option<file::Kind>>() + 2 * size_of::<usize>(),
    "a lookup kind owns its changes and optional genesis identities",
);

impl Coverage {
    fn at(&self, block: u32) -> &file::Kind {
        if block == 0
            && let Some(genesis) = &self.genesis
        {
            return genesis;
        }
        &self.changes
    }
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
    type Item = (&'index file::Kind, &'index crate::pin::Kept, RangeInclusive<u32>);

    fn next(&mut self) -> Option<Self::Item> {
        let (coverage, from, source) = match self.current {
            Some((coverage, from)) => (coverage, from, from),
            None => {
                let coverage = self.remaining.find(|coverage| {
                    self.occurrence.is_none_or(|one| coverage.occurrence == one)
                })?;
                let from = *self.blocks.start();
                let source = if from == *self.index.blocks.start() {
                    coverage.first
                } else {
                    let ((_, source), _) = covered(&self.index.catalogue, coverage.at(from), from)
                        .expect("preparation validated this immutable cover");
                    *source
                };
                (coverage, from, source)
            }
        };
        let kind = coverage.at(from);
        let ((key, _), held) = self
            .index
            .catalogue
            .row(&(kind.clone(), source))
            .expect("preparation validated this immutable cover");
        let capped = (*held.record().range.blocks().end()).min(*self.blocks.end());
        self.current = capped
            .checked_add(1)
            .filter(|next| self.blocks.contains(next))
            .map(|next| (coverage, next));
        Some((key, held, from..=capped))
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
        workspace: usize,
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
            workspace,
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
        if !self.blocks.contains(&block) || !self.kinds.iter().any(|one| one.at(block) == kind) {
            return None;
        }
        let (_, row) = covered(&self.catalogue, kind, block)?;
        let range = row.record().range.blocks();
        Some((
            row,
            (*range.start()).max(*self.blocks.start())..=(*range.end()).min(*self.blocks.end()),
        ))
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
    current: Option<file::raw::paged::rows::KeyRows<'index>>,
    working: Option<Workspace>,
    left: usize,
    admission: &'index mut Charge,
    active: &'index dyn Fn() -> bool,
    _charge: Workspace,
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

    fn read(&mut self) -> Result<Option<(file::Row, Charge)>, StoreError> {
        loop {
            require_active(Some(self.active))?;
            if let Some(mut rows) = self.current.take() {
                let required = rows.required_with(Some(&|| !(self.active)()))?;
                if let Some(required) = required {
                    let row = self.selected(&mut rows, required)?;
                    self.current = Some(rows);
                    return Ok(Some(row));
                }
                require_active(Some(self.active))?;
                self.working = None;
            }
            let Some((kind, kept, blocks)) = self.files.next() else { return Ok(None) };
            let pin = kept.held(&self.index.history.core().chain.genesis_hash(), kind);
            let finding = crate::pin::finding_bytes(kind, &kept.record().range)?;
            let _finding_guard = self.index.workspace(self.admission, finding)?;
            let (region, opening) = pin.region()?;
            let workspace = pin.region_bytes(&region)?;
            let bytes = workspace.checked_add(self.prefix.len()).ok_or(StoreError::SizeOverflow)?;
            let mut working = self.index.workspace(self.admission, bytes)?;
            require_active(Some(self.active))?;
            let pages = pin.into_region(&region, opening, workspace)?;
            let rows =
                file::raw::paged::rows::KeyRows::new(pages, blocks, Some(self.prefix.clone()));
            let cursor = rows.key_scan_bytes()?.saturating_sub(workspace);
            if cursor > 0 {
                working.output.grow(cursor)?;
                if let Some(prepared) = &mut working.prepared {
                    prepared.grow(cursor)?;
                }
            }
            require_active(Some(self.active))?;
            self.current = Some(rows);
            self.working = Some(working);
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
    require_active(Some(active))?;
    let mut charge = budget
        .charge(availability::entry_bytes(&entry)? + size_of::<Index>() + 2 * size_of::<usize>())?;
    let mut kinds = Vec::new();
    charge.reserve(&mut kinds, occurrences.len())?;
    for &occurrence in occurrences {
        let physical = store.core().interpretation.entry(occurrence, &entry)?;
        let path = availability::entry_bytes(&physical)?;
        let _keys_guard = budget.charge(5 * path)?;
        let context =
            Derivation { store, history: &history, entry: &entry, occurrence, budget, active };
        context.ensure(&physical, &blocks)?;
        charge.grow(path * (1 + usize::from(occurrence == Occurrence::Keys)))?;
        let genesis = if occurrence == Occurrence::Keys {
            Some(file::Kind::Storage(Storage::Snapshot(physical.clone())))
        } else {
            None
        };
        kinds.push(Coverage {
            occurrence,
            first: *blocks.start(),
            changes: file::Kind::Storage(Storage::Changes(physical)),
            genesis,
        });
    }
    let _closing_guard = producer(store, active)?;
    let latest = store.core().published.load_full();
    let public = latest.file_catalogue(crate::store::FileAccess::Public)?;
    let catalogue = latest.published.catalogue.clone();
    for one in &mut kinds {
        let file::Kind::Storage(Storage::Changes(path)) = &one.changes else {
            unreachable!("coverage has a changes kind");
        };
        let key_bytes =
            availability::entry_bytes(path)?.checked_mul(4).ok_or(StoreError::SizeOverflow)?;
        let _keys_guard = budget.charge(key_bytes)?;
        let mut next = Some(*blocks.start());
        while let Some(from) = next.filter(|from| blocks.contains(from)) {
            require_active(Some(active))?;
            let kind = one.at(from);
            let ((binding, physical_start), held) = covered(&catalogue, kind, from)
                .ok_or(StoreError::MissingHistory { block: from })?;
            let _ = public.row(&(binding.clone(), *physical_start))?;
            nonoverlapping(&catalogue, binding, *physical_start, held)?;
            check_region(store, binding, held, budget)?;
            if from == *blocks.start() {
                one.first = *physical_start;
            } else if *physical_start != from {
                return Err(StoreError::InvalidExtent);
            }
            next = held.record().range.blocks().end().checked_add(1);
        }
    }
    require_active(Some(active))?;
    Ok(Index { history, entry, blocks, catalogue, kinds, charge })
}

/// The next publisher owns the same slot as closing and pruning.
fn producer<'store>(
    store: &'store Store,
    active: &dyn Fn() -> bool,
) -> Result<parking_lot::MutexGuard<'store, Option<(u32, sp_core::H256)>>, StoreError> {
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

/// Checks the region against its two neighbors, including outside the requested bounds.
fn nonoverlapping(
    catalogue: &crate::store::Catalogue,
    kind: &file::Kind,
    first: u32,
    held: &crate::pin::Kept,
) -> Result<(), StoreError> {
    let last = *held.record().range.blocks().end();
    let before = catalogue.range((kind.clone(), 0)..(kind.clone(), first)).next_back();
    let after = catalogue
        .range((Bound::Excluded((kind.clone(), first)), Bound::Included((kind.clone(), u32::MAX))))
        .next();
    if before.is_some_and(|(_, row)| *row.record().range.blocks().end() >= first)
        || after.is_some_and(|((_, start), _)| *start <= last)
    {
        return Err(StoreError::InvalidExtent);
    }
    Ok(())
}

fn file_kind(entry: &Entry, occurrence: Occurrence, from: u32) -> Storage {
    if from == 0 && occurrence == Occurrence::Keys {
        Storage::Snapshot(entry.clone())
    } else {
        Storage::Changes(entry.clone())
    }
}

enum Finished {
    Genesis(Snapshot),
    Changes(Runs),
}

impl Finished {
    fn maximum(&self) -> usize {
        match self {
            Self::Genesis(snapshot) => snapshot.maximum(),
            Self::Changes(runs) => runs.maximum(),
        }
    }

    fn rows<'query>(&'query self, active: &'query dyn Fn() -> bool) -> Rows<'query> {
        let active = Some(active);
        match self {
            Self::Genesis(snapshot) => Rows::Snapshot { snapshot, active },
            Self::Changes(runs) => Rows::Runs { runs, active },
        }
    }
}

struct Derivation<'query> {
    store: &'query Arc<Store>,
    history: &'query History,
    entry: &'query Entry,
    occurrence: Occurrence,
    budget: &'query Arc<Budget>,
    active: &'query dyn Fn() -> bool,
}

impl Derivation<'_> {
    fn ensure(&self, physical: &Entry, blocks: &RangeInclusive<u32>) -> Result<(), StoreError> {
        let mut next = Some(*blocks.start());
        let last = *blocks.end();
        while let Some(from) = next.filter(|from| *from <= last) {
            let _closing_guard = producer(self.store, self.active)?;
            let committed = self.store.core().published.load_full();
            let public = committed.file_catalogue(crate::store::FileAccess::Public)?;
            let kind = file_kind(physical, self.occurrence, from);
            let key = file::Kind::Storage(kind.clone());
            let catalogue = &committed.published.catalogue;
            if let Some((binding, held)) = covered(catalogue, &key, from) {
                let _ = public.row(binding)?;
                next = held.record().range.blocks().end().checked_add(1);
                continue;
            }
            let mut through = gap_end(
                from,
                last.min(from.saturating_add(CHUNK_BLOCKS - 1)),
                self.store.chain().blocks_per_file(),
            );
            if from == 0 {
                through = 0;
            } else if let Some(((_, after), _)) =
                catalogue.range((key.clone(), from)..=(key.clone(), through)).next()
            {
                // reason: when the exact start is present, covered takes it above.
                through = after - 1;
            }
            if self.occurrence == Occurrence::Keys && from != 0 {
                through = self.key_end(from, through)?;
            }
            let range = from..=through;
            self.history.lookup_sources(
                self.store,
                self.entry,
                self.occurrence,
                &range,
                self.budget,
            )?;
            self.publish_chunk(catalogue, &kind, range, physical)?;
            next = through.checked_add(1);
        }
        Ok(())
    }

    fn key_end(&self, from: u32, through: u32) -> Result<u32, StoreError> {
        let declarations = self
            .history
            .indices()
            .get(self.entry)
            .ok_or(StoreError::UnknownIndex { block: from })?;
        let mut charge = self.budget.charge(0)?;
        let first = declarations.partition_point(|(run, _)| *run.end() < from.saturating_sub(1));
        let last = declarations.partition_point(|(run, _)| *run.start() <= through);
        let Some(relevant) = declarations.get(first..last) else { return Ok(through) };
        for [(older, old), (newer, new)] in relevant.array_windows() {
            let boundary = *newer.start();
            if !(from..=through).contains(&boundary) || older.end().checked_add(1) != Some(boundary)
            {
                continue;
            }
            let framed = super::domain::cuts(
                self.entry,
                self.store.chain().extension(),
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

    fn publish_chunk(
        &self,
        catalogue: &crate::store::Catalogue,
        kind: &Storage,
        range: RangeInclusive<u32>,
        physical: &Entry,
    ) -> Result<(), StoreError> {
        let start = *range.start();
        let state = self.store.state()?;
        let ordered = if start == 0 && self.occurrence == Occurrence::Keys {
            Finished::Genesis(super::snapshot(
                self.store,
                None,
                self.entry,
                self.history
                    .indices()
                    .get(self.entry)
                    .ok_or(StoreError::UnknownIndex { block: start })?,
                0,
                Some(self.budget),
                Some(self.active),
            )?)
        } else {
            Finished::Changes(changes(
                self.store,
                self.history,
                self.entry,
                self.occurrence,
                range.clone(),
                self.budget,
                self.active,
            )?)
        };
        let _staging_guard = self.staging(&range, ordered.maximum())?;
        let mut staged = None;
        let record = super::record(
            self.store,
            &state,
            kind.clone(),
            range.clone(),
            &ordered.rows(self.active),
            &mut staged,
        )?;
        let _catalogue_guard =
            catalogue_charge(catalogue, slice::from_ref(&record), physical, self.budget)?;
        // Check the freshly written region before leaving its name durably referenced.
        let binding = file::Kind::Storage(kind.clone());
        let kept = {
            let _files_guard = self.store.core().files.read();
            crate::pin::Kept::new(
                self.store.core(),
                &(binding.clone(), start),
                record.file.record.clone(),
            )?
        };
        check_region(self.store, &binding, &kept, self.budget)?;
        require_active(Some(self.active))?;
        if !super::publish(self.store, state, vec![record], &mut [staged])? {
            return Err(StoreError::MissingHistory { block: start });
        }
        Ok(())
    }

    fn staging(&self, range: &RangeInclusive<u32>, maximum: usize) -> Result<Charge, StoreError> {
        let directory = self.store.core().directory.as_os_str().len();
        let path_bytes = directory
            .checked_add(65)
            .and_then(|bytes| bytes.checked_mul(3))
            .and_then(|bytes| bytes.checked_add(128))
            .ok_or(StoreError::SizeOverflow)?;
        let Ok(blocks) = usize::try_from(range.end() - range.start() + 1) else {
            return Err(StoreError::SizeOverflow);
        };
        let key_bytes = maximum.checked_mul(5).ok_or(StoreError::SizeOverflow)?;
        let counts = availability::tree_bytes::<(u32, u32)>(3 * blocks)?;
        let fixed = 4 * file::packed::OUTPUT
            + file::raw::paged::write::INDEX_WORKSPACE
            + path_bytes
            + size_of::<super::Prepared>()
            + size_of::<Option<super::StagedPath<'_>>>();
        let bytes = fixed
            .checked_add(key_bytes)
            .and_then(|total| total.checked_add(counts))
            .ok_or(StoreError::SizeOverflow)?;
        Ok(self.budget.charge(bytes)?)
    }
}

/// Admits the catalogue's copied tree paths and the staged key and record allocations.
fn catalogue_charge(
    catalogue: &crate::store::Catalogue,
    records: &[super::Prepared],
    entry: &Entry,
    budget: &Arc<Budget>,
) -> Result<Charge, StoreError> {
    let nodes = catalogue.size().checked_add(records.len()).ok_or(StoreError::SizeOverflow)?;
    let Ok(levels) = usize::try_from(2 * nodes.bit_width() + 1) else {
        return Err(StoreError::SizeOverflow);
    };
    let path = levels * NODES_PER_LEVEL * NODE_WORDS * size_of::<usize>();
    let row = size_of::<((file::Kind, u32), crate::pin::Kept)>()
        + 2 * size_of::<usize>()
        + availability::entry_bytes(entry)?;
    let mut bytes = 0_usize;
    for prepared in records {
        let replacement = &prepared.file;
        let edits =
            replacement.removed.keys().count().checked_add(1).ok_or(StoreError::SizeOverflow)?;
        bytes = edits
            .checked_mul(path)
            .and_then(|paths| bytes.checked_add(paths))
            .and_then(|total| total.checked_add(row))
            .ok_or(StoreError::SizeOverflow)?;
        for (member, _) in replacement.record.writes.iter() {
            let member = size_of::<(Entry, u64)>() + availability::entry_bytes(member)?;
            bytes = bytes.checked_add(member).ok_or(StoreError::SizeOverflow)?;
        }
    }
    Ok(budget.charge(bytes)?)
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

/// The index run of one changes file, streamed from the captured history.
fn changes(
    store: &Store,
    history: &History,
    entry: &Entry,
    occurrence: Occurrence,
    range: RangeInclusive<u32>,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Runs, StoreError> {
    let lease = {
        let _files_guard = store.core().files.read();
        store.core().lease(range.start().saturating_sub(1))
    };
    let mut ordered = RunBuilder::new(store, *range.start(), Some(budget), Arc::new(lease))?;
    let Ok(page_rows) = usize::try_from(file::PAGE_ROWS) else {
        return Err(StoreError::CountOverflow);
    };
    let publication = history.lookup_publication(*range.start());
    let wanted = history.wanted(entry, range)?.kind(occurrence);
    history.stream_index(
        wanted,
        publication,
        page_rows,
        Some(budget),
        Some(active),
        &mut |rows, _held| {
            require_active(Some(active))?;
            ordered.insert_rows(&rows)?;
            Ok(true)
        },
    )?;
    ordered.finish()
}

fn gap_end(first: u32, last: u32, blocks_per_file: u32) -> u32 {
    let file_end =
        (u64::from(first) / u64::from(blocks_per_file) + 1) * u64::from(blocks_per_file) - 1;
    // reason: the capped file end cannot exceed its u32 cap.
    u32::try_from(file_end.min(u64::from(last))).expect("the capped file end fits in 32 bits")
}

#[cfg(test)]
mod tests;
