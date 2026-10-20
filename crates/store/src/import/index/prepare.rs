use core::ops::RangeInclusive;
use core::{fmt, slice};
use std::sync::Arc;

use shukuzo_core::merkle::Entry;

use crate::file::Storage;
use crate::import::index::{self, Rows, RunBuilder, Snapshot};
use crate::import::{History, require_active};
use crate::{Store, StoreError, availability, file};
use shukuzo_core::memory::{Budget, Charge};

const CLOSING_POLL: core::time::Duration = core::time::Duration::from_millis(50);
// The single-row batch's Vec reserves four slots for this row type.
const ROW_SLOTS: usize = 4;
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
    files: Vec<Source>,
    charge: Charge,
}

/// The source files of an [`Index`] with the blocks each serves.
pub struct Files<'source>(slice::Iter<'source, Source>);

impl fmt::Debug for Files<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Files").field("remaining", &self.0.len()).finish()
    }
}

impl<'source> Iterator for Files<'source> {
    type Item = (&'source Storage, RangeInclusive<u32>);

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|source| (&source.kind, source.blocks.clone()))
    }
}

struct Source {
    kind: Storage,
    blocks: RangeInclusive<u32>,
    kept: crate::pin::Kept,
    region: Arc<crate::pin::CheckedRegion>,
    workspace: usize,
}

const _: () = assert!(
    size_of::<Source>()
        <= size_of::<Storage>()
            + size_of::<RangeInclusive<u32>>()
            + size_of::<crate::pin::Kept>()
            + size_of::<Arc<crate::pin::CheckedRegion>>()
            + size_of::<usize>()
            + size_of::<usize>(),
    "a source is its fields and at most one word of padding",
);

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
        Files(self.files.iter())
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
    ) -> Option<(&crate::pin::Kept, &RangeInclusive<u32>)> {
        let file::Kind::Storage(kind) = kind else { return None };
        self.files
            .iter()
            .find(|source| source.kind == *kind && source.blocks.contains(&block))
            .map(|source| (&source.kept, &source.blocks))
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
        require_active(Some(active))?;
        let charge = self.workspace(admission, prefix.len())?;
        require_active(Some(active))?;
        Ok(Candidates {
            index: self,
            prefix: Vec::from(prefix),
            files: self.files.iter(),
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
    files: slice::Iter<'index, Source>,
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
    ) -> Result<file::Row, StoreError> {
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
        self.admission.absorb(held.output);
        self.left -= 1;
        Ok(row)
    }

    fn read(&mut self) -> Result<Option<file::Row>, StoreError> {
        loop {
            require_active(Some(self.active))?;
            if let Some(mut rows) = self.current.take() {
                if let Some(required) = rows.required_with(Some(&|| !(self.active)()))? {
                    let row = self.selected(&mut rows, required)?;
                    self.current = Some(rows);
                    return Ok(Some(row));
                }
                require_active(Some(self.active))?;
                self.working = None;
            }
            let Some(source) = self.files.next() else { return Ok(None) };
            let blocks = (*source.blocks.start()).max(*self.index.blocks.start())
                ..=(*source.blocks.end()).min(*self.index.blocks.end());
            if blocks.is_empty() {
                continue;
            }
            let bytes =
                source.workspace.checked_add(self.prefix.len()).ok_or(StoreError::SizeOverflow)?;
            let mut working = self.index.workspace(self.admission, bytes)?;
            require_active(Some(self.active))?;
            let pin = source.kept.held(
                &self.index.history.core().chain.genesis_hash(),
                &file::Kind::Storage(source.kind.clone()),
            );
            let pages =
                pin.into_region(&source.region, file::Reads::default(), source.workspace)?;
            let rows =
                file::raw::paged::rows::KeyRows::new(pages, blocks, Some(self.prefix.clone()));
            let cursor = rows.key_scan_bytes()?.saturating_sub(source.workspace);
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

impl Iterator for Candidates<'_> {
    type Item = Result<file::Row, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current.is_none() && self.files.as_slice().is_empty() {
            return None;
        }
        let row = self.read();
        if !matches!(row, Ok(Some(_))) {
            self.files = slice::Iter::default();
            self.current = None;
            self.working = None;
        }
        row.transpose()
    }
}

pub(crate) fn prepare(
    store: &Arc<Store>,
    history: Arc<History>,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Index, StoreError> {
    if !matches!(entry, Entry::Index(_)) {
        return Err(StoreError::InvalidSource);
    }
    if !Arc::ptr_eq(history.core(), store.core()) {
        return Err(StoreError::InvalidSource);
    }
    // The existing file producer slot serializes coverage publication and excludes pruning.
    // Commit takes no closing slot, so raw ingestion remains independent.
    let _closing_guard = loop {
        require_active(Some(active))?;
        if let Some(slot) = store.closing().try_lock_for(CLOSING_POLL) {
            break slot;
        }
    };
    require_active(Some(active))?;
    let mut charge = budget
        .charge(availability::entry_bytes(&entry)? + size_of::<Index>() + 2 * size_of::<usize>())?;
    let starting = history.committed();
    let mut current = None;
    let captured = loop {
        let facts = &current.as_ref().unwrap_or(starting).published;
        let (files, listing) =
            sources(&history, &entry, &blocks, (facts, &facts.catalogue), budget)?;
        let (scheduled, _scheduled_charge) =
            schedule(store, &history, &entry, &blocks, &files, budget)?;
        if scheduled.is_empty() {
            charge.absorb(listing);
            break capture(store, &facts.catalogue, files, &mut charge, budget, active)?;
        }
        // A captured file can still serve a reader after retirement. Before writing,
        // check which gaps remain in the catalogue protected by the producer slot.
        if current.is_none() {
            let latest = store.core().published.load_full();
            if !Arc::ptr_eq(starting, &latest) {
                current = Some(latest);
                continue;
            }
        }
        drop(files);
        drop(listing);
        break publish_scheduled(
            store,
            &history,
            &entry,
            scheduled,
            budget,
            active,
            |prospective, catalogue| {
                let (captured_files, source_charge) =
                    sources(&history, &entry, &blocks, (prospective, catalogue), budget)?;
                charge.absorb(source_charge);
                capture(store, catalogue, captured_files, &mut charge, budget, active)
            },
        )?;
    };
    Ok(Index { history, entry, blocks, files: captured, charge })
}

/// Lists the source files the history holds for `entry` over `blocks`, with their charge.
fn sources(
    history: &History,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    view: (&crate::store::Published, &crate::store::Catalogue),
    budget: &Arc<Budget>,
) -> Result<(FileRanges, Charge), StoreError> {
    let (facts, catalogue) = view;
    let mut files = Vec::new();
    let mut charge = budget.charge(0)?;
    history.index_files(
        entry,
        blocks.clone(),
        Some(budget),
        facts,
        catalogue,
        collect(&mut files, &mut charge),
    )?;
    Ok((files, charge))
}

/// Source files, each with the blocks it covers.
type FileRanges = Vec<(Storage, RangeInclusive<u32>)>;

/// The snapshot and changes files `files` leaves missing over the index `blocks`, with the
/// charge for the list.
fn schedule(
    store: &Store,
    history: &History,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    files: &[(Storage, RangeInclusive<u32>)],
    budget: &Arc<Budget>,
) -> Result<(FileRanges, Charge), StoreError> {
    let first = history.first().ok_or(StoreError::MissingHistory { block: *blocks.start() })?;
    let mut scheduled = Vec::new();
    let mut scheduled_charge = budget.charge(0)?;
    if blocks.contains(&first)
        && !files
            .iter()
            .any(|(kind, range)| matches!(kind, Storage::Snapshot(_)) && range.contains(&first))
    {
        reserve(&mut scheduled, &mut scheduled_charge, entry)?;
        scheduled.push((Storage::Snapshot(entry.clone()), first..=first));
    }
    let mut next = Some((*blocks.start()).max(first.max(1)));
    for (_, covered) in files.iter().filter(|(kind, _)| matches!(kind, Storage::Changes(_))) {
        let Some(from) = next else { break };
        if *covered.end() < from {
            continue;
        }
        if *covered.start() > *blocks.end() {
            break;
        }
        if *covered.start() > from {
            gaps(
                entry,
                from..=covered.start() - 1,
                &mut scheduled,
                &mut scheduled_charge,
                store.chain().blocks_per_file(),
            )?;
        }
        next = covered.end().checked_add(1).map(|after| from.max(after));
    }
    if let Some(next) = next.filter(|next| *next <= *blocks.end()) {
        gaps(
            entry,
            next..=*blocks.end(),
            &mut scheduled,
            &mut scheduled_charge,
            store.chain().blocks_per_file(),
        )?;
    }
    Ok((scheduled, scheduled_charge))
}

/// Builds the scheduled files and captures the result before publishing their records.
fn publish_scheduled(
    store: &Arc<Store>,
    history: &History,
    entry: &Entry,
    scheduled: Vec<(Storage, RangeInclusive<u32>)>,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
    capture: impl FnOnce(
        &crate::store::Published,
        &crate::store::Catalogue,
    ) -> Result<Vec<Source>, StoreError>,
) -> Result<Vec<Source>, StoreError> {
    let state = store.state()?;
    let mut records = Vec::new();
    let mut records_charge = budget.charge(
        scheduled
            .len()
            .checked_mul(size_of::<super::Prepared>() + size_of::<Option<index::StagedPath<'_>>>())
            .ok_or(StoreError::SizeOverflow)?,
    )?;
    let Ok(()) = records.try_reserve_exact(scheduled.len()) else {
        return Err(StoreError::OutOfMemory);
    };
    let mut unpublished = Vec::new();
    let Ok(()) = unpublished.try_reserve_exact(scheduled.len()) else {
        return Err(StoreError::OutOfMemory);
    };
    let first = scheduled.first().map(|(_, range)| *range.start()).unwrap_or(0);
    for (kind, range) in scheduled {
        require_active(Some(active))?;
        let ordered = match &kind {
            Storage::Snapshot(_) => super::snapshot(
                store,
                None,
                entry,
                // reason: files_in validated this captured declaration before scheduling its snapshot.
                history.indices().get(entry).expect("the captured index declaration exists"),
                *range.start(),
                Some(budget),
                Some(active),
            )?,
            Storage::Changes(_) => {
                changes_snapshot(store, history, entry, range.clone(), budget, active)?
            }
        };
        let directory = store.core().directory.as_os_str().len();
        let path_bytes = directory
            .checked_add(65)
            .and_then(|bytes| bytes.checked_mul(3))
            .and_then(|bytes| bytes.checked_add(128))
            .ok_or(StoreError::SizeOverflow)?;
        records_charge.grow(path_bytes)?;
        let mut staged = None;
        let record = super::record(
            store,
            &state,
            kind,
            range,
            &Rows::Snapshot { snapshot: &ordered, active: Some(active) },
            &mut staged,
        )?;
        unpublished.push(staged);
        records.push(record);
    }
    require_active(Some(active))?;
    let current = store.core().published.load_full();
    let facts = &current.published;
    let preview_charge = catalogue_charge(&facts.catalogue, &records, entry, budget)?;
    let catalogue = prospective_catalogue(store, &facts.catalogue, &records)?;
    let captured = capture(facts, &catalogue)?;
    drop((catalogue, preview_charge));
    require_active(Some(active))?;
    if !super::publish(store, state, records, &mut unpublished)? {
        return Err(StoreError::MissingHistory { block: first });
    }
    Ok(captured)
}

/// Applies staged replacements to a prospective catalogue without publishing their records.
fn prospective_catalogue(
    store: &Store,
    current: &crate::store::Catalogue,
    records: &[index::Prepared],
) -> Result<crate::store::Catalogue, StoreError> {
    let _files_guard = store.core().files.read();
    let mut catalogue = current.clone();
    for prepared in records {
        let replacement = &prepared.file;
        for key in replacement.removed.keys() {
            let _ = catalogue.remove_mut(&key);
        }
        let key = (replacement.kind.clone(), *replacement.record.range.blocks().start());
        let kept = crate::pin::Kept::new(store.core(), &key, replacement.record.clone())?;
        catalogue.insert_mut(key, kept);
    }
    Ok(catalogue)
}

/// Admits the catalogue's copied tree paths and the staged key and record allocations.
fn catalogue_charge(
    catalogue: &crate::store::Catalogue,
    records: &[index::Prepared],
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

/// Pins each of `files` in `catalogue`, charging its workspace and members.
fn capture(
    store: &Store,
    catalogue: &crate::store::Catalogue,
    files: Vec<(Storage, RangeInclusive<u32>)>,
    charge: &mut Charge,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Vec<Source>, StoreError> {
    let mut captured = Vec::new();
    charge.reserve(&mut captured, files.len())?;
    let mut through = None;
    for (kind, mut covered) in files {
        require_active(Some(active))?;
        let from = *covered.start();
        // Older catalogues can hold intersecting changes files. Each is complete on
        // its range. Pin it by its physical start and serve only its uncovered suffix.
        if matches!(kind, Storage::Changes(_)) {
            if through.is_some_and(|last| *covered.end() <= last) {
                continue;
            }
            if let Some(last) = through {
                covered = from.max(last + 1)..=*covered.end();
            }
            through = Some(*covered.end());
        }
        let key = file::Kind::Storage(kind.clone());
        let ((binding, _), kept) = catalogue
            .range((key.clone(), 0)..=(key, from))
            .next_back()
            .filter(|(_, kept)| {
                kept.record().range.blocks().contains(covered.start())
                    && kept.record().range.blocks().contains(covered.end())
            })
            .ok_or(StoreError::MissingHistory { block: *covered.start() })?;
        let pin = kept.held(&store.chain().genesis_hash(), binding);
        let _finding_guard = crate::import::charge(
            Some(budget),
            crate::pin::finding_bytes(binding, &kept.record().range)?,
        )?;
        let (region, _) = pin.region()?;
        let workspace = pin.region_bytes(&region)?;
        for (member, _) in kept.record().writes.iter() {
            charge.grow(size_of::<(Entry, u64)>() + availability::entry_bytes(member)?)?;
        }
        captured.push(Source { kind, blocks: covered, kept: kept.clone(), region, workspace });
    }
    Ok(captured)
}

/// The index run of one changes file, streamed from the captured history.
fn changes_snapshot(
    store: &Store,
    history: &History,
    entry: &Entry,
    range: RangeInclusive<u32>,
    budget: &Arc<Budget>,
    active: &dyn Fn() -> bool,
) -> Result<Snapshot, StoreError> {
    let lease = {
        let _files_guard = store.core().files.read();
        store.core().lease(range.start().saturating_sub(1))
    };
    let mut ordered = RunBuilder::new(store, *range.start(), Some(budget), Arc::new(lease))?;
    let Ok(page_rows) = usize::try_from(file::PAGE_ROWS) else {
        return Err(StoreError::CountOverflow);
    };
    history.stream_index(
        entry,
        range,
        page_rows,
        Some(budget),
        Some(active),
        &mut |rows, _held| {
            require_active(Some(active))?;
            ordered.insert_rows(&rows)?;
            Ok(true)
        },
    )?;
    Ok(Snapshot::from(ordered.finish()?))
}

fn gaps(
    entry: &Entry,
    blocks: RangeInclusive<u32>,
    scheduled: &mut Vec<(Storage, RangeInclusive<u32>)>,
    charge: &mut Charge,
    blocks_per_file: u32,
) -> Result<(), StoreError> {
    let mut first = *blocks.start();
    loop {
        let file_end =
            (u64::from(first) / u64::from(blocks_per_file) + 1) * u64::from(blocks_per_file) - 1;
        // reason: the end is capped at the range's own end, which is a u32.
        let end = u32::try_from(file_end.min(u64::from(*blocks.end())))
            .expect("the capped file end fits in 32 bits");
        reserve(scheduled, charge, entry)?;
        scheduled.push((Storage::Changes(entry.clone()), first..=end));
        if end == *blocks.end() {
            break;
        }
        first = end + 1;
    }
    Ok(())
}

/// Appends each source file `files_in` emits to `files`.
fn collect<'files>(
    files: &'files mut Vec<(Storage, RangeInclusive<u32>)>,
    charge: &'files mut Charge,
) -> impl FnMut(&Storage, RangeInclusive<u32>) -> Result<(), StoreError> {
    move |kind, blocks| {
        reserve(files, charge, index::of(kind))?;
        files.push((kind.clone(), blocks));
        Ok(())
    }
}

/// Reserves `list`'s next slot, charging it with the copy of `entry` it will own.
fn reserve(
    list: &mut Vec<(Storage, RangeInclusive<u32>)>,
    charge: &mut Charge,
    entry: &Entry,
) -> Result<(), StoreError> {
    charge.grow(availability::entry_bytes(entry)? + size_of::<(Storage, RangeInclusive<u32>)>())?;
    let Ok(()) = list.try_reserve_exact(1) else { return Err(StoreError::OutOfMemory) };
    Ok(())
}

#[cfg(test)]
mod tests;
