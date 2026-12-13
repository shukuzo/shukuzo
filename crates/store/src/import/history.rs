mod merge;
pub(crate) mod point;

use core::fmt;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::storage::ChildInfo;
use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX};

use crate::availability::{Provenance, Rows};
use crate::file::{Kind, Storage};
use crate::finality::Finalized;
use crate::import::index::identity::Occurrence;
use crate::import::{cursor, index};
use crate::{BlockTimes, Store, StoreError, availability, close, schema};

/// Captured availability and the imported files that preserve it.
///
pub struct History {
    core: Arc<crate::store::Core>,
    sources: Arc<crate::store::Committed>,
    chain: Arc<crate::chain::Chain>,
    runtimes: Arc<crate::runtime::Cache>,
    budget: Option<Arc<shukuzo_core::memory::Budget>>,
    head: Finalized,
    blocks: RangeInclusive<u32>,
    /// The first block the capture was asked for. `blocks` starts at or before it, at the earliest
    /// snapshot a requested entry reads from.
    asked: u32,
    entries: Vec<Entry>,
    all: bool,
    origin: Option<close::HistoryStart>,
    window: RangeInclusive<u32>,
    /// The blocks through the head whose state the capture's publication keeps
    /// ([`crate::store::Published::states`]): every storage entry is kept at each of them.
    states: Vec<RangeInclusive<u32>>,
    /// One write interval per state component. An imported seed can hold only state.
    writes: Vec<RangeInclusive<u32>>,
    first: Option<u32>,
    rows: parking_lot::Mutex<Option<Arc<Rows>>>,
    body_source: Arc<crate::import::blocks::Blocks>,
    /// Each entry's first file in the publication the capture read; a capture of named entries
    /// reads those alone.
    inventory: availability::selection::Files,
    indices: close::changes::Indices,
    declarations: close::changes::Schemas,
    below_window: Option<Arc<crate::store::Committed>>,
    _charge: shukuzo_core::memory::Charge,
}

impl fmt::Debug for History {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("History").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

/// The entries a capture covers and the blocks it reads.
struct Selection {
    blocks: RangeInclusive<u32>,
    entries: Vec<Entry>,
    all: bool,
}

impl Selection {
    fn files(
        &self,
        catalogue: &crate::store::FileCatalogue<'_>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<(availability::selection::Files, u32), StoreError> {
        availability::selection::files(
            catalogue,
            if self.all { None } else { Some(&self.entries) },
            *self.blocks.start(),
            *self.blocks.end(),
            charge,
        )
    }
}

/// One block range and its execution metadata in the captured publication.
#[derive(Debug)]
pub struct LookupMetadata {
    /// The inclusive range this declaration types.
    pub blocks: RangeInclusive<u32>,
    /// The identity of the execution metadata, when the store can establish it.
    pub identity: Option<[u8; crate::runtime::DIGEST_BYTES]>,
}

/// The declared ranges of a logical index in a captured publication.
#[derive(Debug)]
pub struct LookupRuns<'capture> {
    ranges: core::slice::Iter<'capture, (RangeInclusive<u32>, Option<index::Sources>)>,
    blocks: RangeInclusive<u32>,
}

impl Iterator for LookupRuns<'_> {
    type Item = (RangeInclusive<u32>, bool);

    fn next(&mut self) -> Option<Self::Item> {
        for (range, sources) in self.ranges.by_ref() {
            if let Some(common) = within(range.clone(), &self.blocks) {
                return Some((common, sources.is_some()));
            }
        }
        None
    }
}

/// An input whose physical source is selected by execution metadata in the captured publication.
#[derive(Debug, Clone)]
pub enum LookupSource {
    /// The storage entry holding the runtime's events.
    Events(RangeInclusive<u32>),
    /// Potential signer indexes selected from the runtime's declared account type.
    Signers(RangeInclusive<u32>),
}

/// The entries one input of a capture reads, all where none are named, and the blocks it reads
/// them at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requested {
    /// The entries read, or `None` for every entry.
    pub entries: Option<BTreeSet<Entry>>,
    /// The blocks read.
    pub blocks: RangeInclusive<u32>,
}

fn select(
    head: &Finalized,
    inputs: &[Requested],
    first: &RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Selection, StoreError> {
    let mut blocks = *first.start()..=(*first.end()).min(head.header().number);
    let mut entries = Vec::new();
    let mut all = false;
    for Requested { entries: requested, blocks: range } in inputs {
        availability::nonempty(range)?;
        if *range.start() > head.header().number {
            return Err(StoreError::MissingHistory { block: *range.start() });
        }
        blocks = (*blocks.start()).min(*range.start())
            ..=(*blocks.end()).max((*range.end()).min(head.header().number));
        let Some(requested) = requested else {
            all = true;
            continue;
        };
        for entry in requested {
            keep_input(&mut entries, entry, charge)?;
        }
    }
    charge.grow(CODE.len())?;
    charge.reserve(&mut entries, 1)?;
    entries.push(Entry::Main(Entry::of(CODE).into_owned()));
    if entries.iter().any(|entry| matches!(entry, Entry::Child(_))) {
        charge.reserve(&mut entries, 1)?;
        entries.push(Entry::Main(Entry::of(DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()));
    }
    entries.sort_unstable();
    entries.dedup();
    if all || entries.iter().any(|entry| matches!(entry, Entry::Index(_))) {
        // reason: index sources are typed by each block's execution code at its parent state.
        blocks = blocks.start().saturating_sub(1)..=*blocks.end();
    }
    Ok(Selection { blocks, entries, all })
}

/// The index entries a capture prepares: those named, and every one the inventory holds where all
/// indices are requested.
fn selected_indices(
    entries: &[Entry],
    all_inventory: Option<&availability::selection::Files>,
    working: &mut shukuzo_core::memory::Charge,
) -> Result<BTreeSet<Entry>, StoreError> {
    let mut selected = availability::entries(
        entries.iter().filter(|entry| matches!(entry, Entry::Index(_))),
        working,
    )?;
    if let Some(inventory) = all_inventory {
        for (entry, _) in inventory.iter().filter(|(entry, _)| matches!(entry, Entry::Index(_))) {
            let (_, path) = index::identity::decode(entry)?;
            let logical = Entry::Index(scale_info::Path { segments: Vec::from(path) });
            availability::insert(&mut selected, &logical, working)?;
        }
    }
    Ok(selected)
}

pub(crate) fn capture(
    view: &crate::ReadView,
    head: &Finalized,
    inputs: &[Requested],
    lookups: &[LookupSource],
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    block_times: BlockTimes,
) -> Result<History, StoreError> {
    let Some(Requested { entries: _, blocks: first }) = inputs.first() else {
        return Err(StoreError::InvalidRange);
    };
    let mut charge = crate::import::charge(budget, 0)?;
    let mut working = crate::import::charge(budget, 0)?;
    let capture = Capture { view, head, budget, lookups };
    let pinned = pin(&capture, inputs, first, &mut charge, &mut working)?;
    finish(&capture, pinned, charge, block_times)
}

/// The store a capture reads, the head it reads at and the budget it charges.
#[derive(Clone, Copy)]
struct Capture<'store> {
    /// The publication every source of the statement uses.
    view: &'store crate::ReadView,
    /// The finalized head the capture reads at.
    head: &'store Finalized,
    /// The budget the capture charges, if any.
    budget: Option<&'store Arc<shukuzo_core::memory::Budget>>,
    lookups: &'store [LookupSource],
}

/// What a capture holds once its first block is leased and its sources are bound.
struct Pinned {
    entries: Vec<Entry>,
    all: bool,
    blocks: RangeInclusive<u32>,
    asked: u32,
    sources: Arc<crate::store::Committed>,
    inventory: availability::selection::Files,
    hold: crate::store::Hold,
    origin: Option<close::HistoryStart>,
    indices: close::changes::Indices,
    declarations: close::changes::Schemas,
}

/// Binds the capture's sources from its first block, including earlier runtime inputs.
fn pin(
    capture: &Capture<'_>,
    inputs: &[Requested],
    first: &RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
    working: &mut shukuzo_core::memory::Charge,
) -> Result<Pinned, StoreError> {
    let Capture { view, head, budget, lookups: _ } = *capture;
    let store = view.store();
    let published = view.committed();
    let mut selection = select(head, inputs, first, charge)?;
    let end = *selection.blocks.end();
    lookup_inputs(capture, &mut selection, charge, working)?;
    let catalogue = published.public_catalogue();
    let mut file_charge = crate::import::charge(budget, 0)?;
    let (mut inventory, mut from) = selection.files(&catalogue, &mut file_charge)?;
    let indexes = if selection.all { Some(&inventory) } else { None };
    let selected = selected_indices(&selection.entries, indexes, working)?;
    let (declarations, indices, schema_charge) =
        index_schemas(capture, published, &selected, from..=end, working)?;
    let mut scoped = Vec::new();
    let mut scoped_charge = crate::import::charge(budget, 0)?;
    if !selection.all && !selected.is_empty() {
        index_inputs(&indices, &mut selection.entries, charge)?;
        selection.entries.sort_unstable();
        selection.entries.dedup();
        for entry in &selection.entries {
            keep_input(&mut scoped, entry, &mut scoped_charge)?;
        }
        for logical in indices.keys() {
            let physical = Occurrence::Keys.entry(logical)?;
            keep_input(&mut scoped, &physical, &mut scoped_charge)?;
        }
        scoped.sort_unstable();
        drop((inventory, file_charge));
        file_charge = crate::import::charge(budget, 0)?;
        (inventory, from) = availability::selection::files(
            &catalogue,
            Some(&scoped),
            *selection.blocks.start(),
            end,
            &mut file_charge,
        )?;
    }
    charge.absorb(schema_charge);
    charge.absorb(file_charge);
    let Selection { entries, all, blocks: requested } = selection;
    let blocks = from..=end;
    let names = if all {
        None
    } else if scoped.is_empty() {
        Some(entries.as_slice())
    } else {
        Some(scoped.as_slice())
    };
    let sources =
        Arc::new(published.history(names, &blocks, store.chain().blocks_per_file(), budget)?);
    let origin = published.history_start(store.chain().blocks_per_file())?;
    Ok(Pinned {
        entries,
        all,
        blocks,
        asked: *requested.start(),
        sources,
        inventory,
        hold: crate::store::Hold::Captured(from),
        origin,
        indices,
        declarations,
    })
}

fn lookup_inputs(
    capture: &Capture<'_>,
    selection: &mut Selection,
    charge: &mut shukuzo_core::memory::Charge,
    working: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let Capture { view, head, budget, lookups } = *capture;
    if lookups.is_empty() {
        return Ok(());
    }
    let first = *selection.blocks.start();
    let last = *selection.blocks.end();
    for lookup in lookups {
        let range = match lookup {
            LookupSource::Events(range) | LookupSource::Signers(range) => range,
        };
        let Some(blocks) = within(range.clone(), &(first..=last.min(head.header().number))) else {
            continue;
        };
        let (runs, _run_charge) =
            crate::code::history::typed_in(view.store(), view.committed(), blocks, None, budget)?;
        for (_, identity, _) in runs {
            let Some(identity) = identity else { continue };
            let mut workspace = working.split(0);
            if let Some(entry) = lookup_input(view.store(), &identity, lookup, &mut workspace)? {
                keep_input(&mut selection.entries, &entry, charge)?;
            }
        }
    }
    selection.blocks = first.saturating_sub(1)..=last;
    Ok(())
}

fn lookup_input(
    store: &Store,
    identity: &[u8; crate::runtime::DIGEST_BYTES],
    lookup: &LookupSource,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Option<Entry>, StoreError> {
    if matches!(lookup, LookupSource::Events(_)) {
        let facts = store.runtimes().recorded_facts(identity)?;
        return Ok(facts.and_then(|facts| facts.metadata().events().cloned()));
    }
    let Some(table) = store.recorded_table(identity)? else { return Ok(None) };
    let Some((_, path)) = table.account().filter(|(_, path)| !path.segments.is_empty()) else {
        return Ok(None);
    };
    let mut bytes = 0_usize;
    for segment in &path.segments {
        bytes = bytes
            .checked_add(segment.len() + size_of::<String>())
            .ok_or(StoreError::SizeOverflow)?;
    }
    charge.grow(bytes)?;
    Ok(Some(Entry::Index(path.clone())))
}

fn index_schemas(
    capture: &Capture<'_>,
    published: &Arc<crate::store::Committed>,
    selected: &BTreeSet<Entry>,
    blocks: RangeInclusive<u32>,
    working: &mut shukuzo_core::memory::Charge,
) -> Result<
    (close::changes::Schemas, close::changes::Indices, shukuzo_core::memory::Charge),
    StoreError,
> {
    let Capture { view, head: _, budget, lookups: _ } = *capture;
    if selected.is_empty() {
        return Ok((BTreeMap::new(), BTreeMap::new(), crate::import::charge(budget, 0)?));
    }
    let bodies = availability::entries([&Entry::Extrinsics], working)?;
    close::changes::schemas(
        view.store(),
        published,
        close::changes::Typing { entries: &bodies, indices: Some(selected) },
        blocks,
        budget,
    )
}

fn index_inputs(
    indices: &close::changes::Indices,
    entries: &mut Vec<Entry>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    keep_input(entries, &Entry::Extrinsics, charge)?;
    for (_, sources) in indices.values().flatten() {
        for source in sources.iter().flat_map(BTreeMap::keys) {
            keep_input(entries, source, charge)?;
        }
    }
    Ok(())
}

fn keep_input(
    entries: &mut Vec<Entry>,
    entry: &Entry,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    if let Err(index) = entries.binary_search(entry) {
        charge.grow(availability::entry_bytes(entry)?)?;
        if entries.len() == entries.capacity() {
            charge.reserve(entries, entries.len().max(2))?;
        }
        if index > entries.len() {
            return Err(StoreError::InvalidSource);
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "the guard above returns unless the insertion index is at most the length"
        )]
        entries.insert(index, entry.clone());
    }
    Ok(())
}

fn finish(
    capture: &Capture<'_>,
    pinned: Pinned,
    mut charge: shukuzo_core::memory::Charge,
    block_times: BlockTimes,
) -> Result<History, StoreError> {
    let Capture { view, head, budget, lookups: _ } = *capture;
    let store = view.store();
    let published = view.committed();
    let Pinned {
        entries,
        all,
        blocks,
        asked,
        sources,
        inventory,
        hold,
        origin,
        indices,
        declarations,
    } = pinned;
    let metadata = published.metadata()?;
    let window = view.window();
    let states = published.published.states(head.header().number);
    let mut writes = Vec::new();
    charge.reserve(&mut writes, states.len())?;
    for range in &states {
        let first = published.published.first_write(*range.end()).max(*range.start());
        writes.push(first..=*range.end());
    }
    // reason: the body source lives as long as the capture and owns its hold.
    let mut body_source =
        crate::import::blocks::capture_view(view, head, blocks.clone(), hold, budget, block_times)?;
    if entries.binary_search(&Entry::Extrinsics).is_ok() {
        body_source.prepare_bodies()?;
    }
    let first_point = crate::store::metadata_row(metadata, crate::store::FIRST)?;
    // The physical catalogue can still answer the execution state below the public window.
    let below_window = if published.published.first_kept != 0 && !indices.is_empty() {
        Some(Arc::new(published.lookup_history(*blocks.end(), budget)?))
    } else {
        None
    };
    Ok(History {
        core: Arc::clone(store.core()),
        sources,
        chain: Arc::clone(store.chain()),
        runtimes: Arc::clone(store.runtimes()),
        budget: budget.cloned(),
        head: head.clone(),
        blocks,
        asked,
        entries,
        all,
        origin,
        window,
        states,
        writes,
        first: first_point,
        rows: parking_lot::Mutex::new(None),
        body_source: Arc::new(body_source),
        inventory,
        indices,
        declarations,
        below_window,
        _charge: charge,
    })
}

impl History {
    pub(crate) fn core(&self) -> &Arc<crate::store::Core> {
        &self.core
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn committed(&self) -> &Arc<crate::store::Committed> {
        &self.sources
    }

    pub(crate) fn indices(&self) -> &close::changes::Indices {
        &self.indices
    }

    /// Block reads share this capture's logical body availability and revisions.
    pub fn blocks(&self) -> Arc<crate::import::blocks::Blocks> {
        Arc::clone(&self.body_source)
    }

    /// Projects storage availability once over the blocks the capture was asked for, using only
    /// the immutable sources bound at capture.
    fn projected(&self) -> Result<Arc<Rows>, StoreError> {
        let mut cached = self.rows.lock();
        if let Some(rows) = cached.as_ref() {
            return Ok(Arc::clone(rows));
        }
        let report =
            if self.all { availability::Report::All } else { availability::Report::Requested };
        let mut working = crate::import::charge(self.budget.as_ref(), 0)?;
        let requested = availability::entries(&self.entries, &mut working)?;
        let rows = Arc::new(self.project(
            availability::Request { requested: &requested, report },
            &(self.asked..=*self.blocks.end()),
            self.budget.as_ref(),
        )?);
        *cached = Some(Arc::clone(&rows));
        Ok(rows)
    }

    fn project(
        &self,
        request: availability::Request<'_>,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        availability::selection::project(
            &self.core,
            &self.sources,
            blocks,
            request,
            &self.inventory,
            self.origin,
            budget,
        )
    }

    /// The first empty block of each known interval in `blocks`, from the capture's authenticated
    /// commitment or named child root. Index and body sources have no such transitions.
    pub fn empty_points(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        allocation: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<u32>, StoreError> {
        let window =
            (*blocks.start()).max(*self.blocks.start())..=(*blocks.end()).min(*self.blocks.end());
        let mut working = crate::import::charge(self.budget.as_ref(), 0)?;
        let empty = self.empty_ranges(entry, &window, &mut working)?;
        let mut points = Vec::new();
        allocation.reserve(&mut points, empty.len())?;
        points.extend(empty.iter().map(|range| *range.start()));
        Ok(points)
    }

    /// Authenticated absence of one named entry, bounded to this read's known states.
    fn empty_ranges(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        working: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
        let mut kept = Vec::new();
        if matches!(entry, Entry::Index(_) | Entry::Extrinsics) {
            return Ok(kept);
        }
        crate::probe::count(crate::probe::Site::EmptyRanges, 1);
        let hidden = self.sources.published.unvalidated.as_ref();
        let empty = availability::selection::empty_windows(
            &self.core,
            &self.sources,
            entry,
            blocks,
            working,
        )?;
        for range in empty {
            let from = (*range.start()).max(*blocks.start());
            let to = (*range.end()).min(*blocks.end());
            let parts = match hidden {
                Some(hidden) if *hidden.start() <= to && from <= *hidden.end() => [
                    hidden.start().checked_sub(1).map(|end| from..=end.min(to)),
                    hidden.end().checked_add(1).map(|start| start.max(from)..=to),
                ],
                Some(_) | None => [Some(from..=to), None],
            };
            for part in parts.into_iter().flatten().filter(|part| !part.is_empty()) {
                working.reserve(&mut kept, 1)?;
                kept.push(part);
            }
        }
        kept.sort_unstable_by_key(|range| *range.start());
        kept.dedup_by(crate::store::merge_adjacent);
        Ok(kept)
    }

    fn point_empty(&self, entry: &Entry, block: u32) -> Result<Option<u32>, StoreError> {
        let catalogue = &self.sources.published.catalogue;
        if exact_snapshot(catalogue, entry, block).is_some() {
            // The snapshot completely describes this point, including keys it omits.
            return Ok(None);
        }
        let mut working = crate::import::charge(self.budget.as_ref(), 0)?;
        let empty = self.anchor_ranges(entry, &(block..=block), &mut working)?;
        Ok(self.empty_anchor(&empty, entry, block))
    }

    /// The empty ranges [`Self::empty_anchor`] reads for the points in `points`: from the start
    /// of the component serving the first through the last.
    fn anchor_ranges(
        &self,
        entry: &Entry,
        points: &RangeInclusive<u32>,
        working: &mut shukuzo_core::memory::Charge,
    ) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
        let start = *points.start();
        let first = self
            .states
            .iter()
            .find(|range| range.contains(&start))
            .map(|range| *range.start())
            .unwrap_or(start);
        let window = first.max(*self.blocks.start())..=(*points.end()).min(*self.blocks.end());
        self.empty_ranges(entry, &window, working)
    }

    /// The start of the latest empty range in the component serving this block, else the kept
    /// baseline.
    fn empty_anchor(
        &self,
        ranges: &[RangeInclusive<u32>],
        entry: &Entry,
        block: u32,
    ) -> Option<u32> {
        let component = self.states.iter().find(|range| range.contains(&block))?;
        let empty = ranges
            .iter()
            .rev()
            .find(|range| *range.end() >= *component.start() && *range.start() <= block);
        empty
            .map(|range| (*range.start()).max(*component.start()))
            .or_else(|| crate::state::kept::baseline(&self.sources.published, block, entry))
    }

    /// Merges raw versions in key order before any caller interprets their storage types.
    #[expect(
        clippy::too_many_arguments,
        reason = "the batch borrows its bounds, provenance choice and admission"
    )]
    pub fn point_rows(
        &self,
        entry: Entry,
        block: u32,
        prefix: Vec<u8>,
        max_rows: usize,
        max_bytes: usize,
        provenance: Provenance,
        admit: shukuzo_core::memory::Charge,
    ) -> Result<point::Rows<crate::file::Row>, StoreError> {
        checked_read(&entry, &prefix, max_rows, max_bytes)?;
        self.kept_at(&entry, &(block..=block), self.budget.as_ref())?;
        let absent = self.point_empty(&entry, block)?;
        Ok(point::Rows::new(
            Arc::clone(&self.core),
            &self.chain.genesis_hash(),
            point::Request {
                entry,
                block,
                prefix,
                limit: point::Limit { rows: max_rows, bytes: max_bytes },
                absent: point::Absent::Captured(absent),
                provenance,
                admit,
            },
            self.body_source.hold(block),
            Arc::new(crate::state::kept::Publication::new(&self.core, Arc::clone(&self.sources))),
        ))
    }

    /// Raw storage versions from captured logical windows, selected before typed decoding, with
    /// the listed blocks at which the entry became empty.
    #[expect(
        clippy::too_many_arguments,
        reason = "selected windows, absence, prefix, batch bounds and admission have distinct owners; batches keep the existing per-file read facts"
    )]
    pub fn storage_rows<C: Fn() -> bool + Send + Sync + 'static>(
        &self,
        entry: &Entry,
        sources: &[point::latest::LatestSource],
        prefix: Vec<u8>,
        absent: &[u32],
        max_rows: usize,
        max_bytes: usize,
        mut admit: shukuzo_core::memory::Charge,
        cancelled: C,
    ) -> Result<point::latest::LatestRows<C>, StoreError> {
        checked_read(entry, &prefix, max_rows, max_bytes)?;
        // reason: the versions this reader returns lie in its sources' windows, so it serves from
        // their first block; with no source it reads nothing below the capture's head.
        let mut block = self.head.header().number;
        for point::latest::LatestSource { kind, physical: range, window } in sources {
            let (Storage::Snapshot(source) | Storage::Changes(source)) = kind;
            if source != entry {
                return Err(StoreError::InvalidSource);
            }
            availability::requested(range, &self.head)?;
            availability::requested(window, &self.head)?;
            self.kept_at(entry, range, self.budget.as_ref())?;
            if matches!(kind, Storage::Snapshot(_)) && range.start() != range.end() {
                return Err(StoreError::InvalidRange);
            }
            block = block.min(*window.start());
        }
        admit.grow(availability::entry_bytes(entry)?)?;
        let mut rows = point::latest::LatestRows::new(
            Arc::clone(&self.core),
            &self.chain.genesis_hash(),
            entry.clone(),
            self.body_source.hold(block),
            prefix,
            point::Limit { rows: max_rows, bytes: max_bytes },
            admit,
            cancelled,
            sources,
            absent.iter().copied(),
        )?;
        rows.capture_from(&self.sources)?;
        Ok(rows)
    }

    /// One exact raw value, resolved and released within this call. The capture's sources keep
    /// every write from the component's baseline, so one key needs no empty ranges.
    pub fn point_row(
        &self,
        entry: &Entry,
        block: u32,
        key: &[u8],
        provenance: Provenance,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> (Result<Option<crate::file::Row>, StoreError>, point::Reads) {
        let checked = (|| {
            self.kept_at(entry, &(block..=block), self.budget.as_ref())?;
            if !matches!(entry, Entry::Child(_))
                && !matches!(entry, Entry::Main(wanted) if *wanted == Entry::of(key))
            {
                return Err(StoreError::InvalidPrefix);
            }
            Ok(())
        })();
        match checked {
            Ok(()) => point::exact_in(
                &self.core,
                Arc::clone(&self.sources),
                &self.chain.genesis_hash(),
                entry,
                key,
                block,
                point::Absent::Baseline,
                provenance,
                admit,
            ),
            Err(error) => (Err(error), Vec::new()),
        }
    }

    /// Native logical rows, resolved through the capture's catalogue.
    pub fn scan(
        &self,
        kind: &Kind,
        blocks: RangeInclusive<u32>,
    ) -> Result<cursor::Rows, StoreError> {
        let Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) = kind else {
            availability::requested(&blocks, &self.head)?;
            return Err(StoreError::InvalidSource);
        };
        self.kept_at(entry, &blocks, self.budget.as_ref())?;
        let mut rows = cursor::Rows::new(
            Arc::clone(&self.core),
            &self.chain.genesis_hash(),
            kind.clone(),
            blocks.clone(),
            self.body_source.hold(*blocks.start()),
        )?;
        rows.capture_through(Arc::clone(&self.sources));
        Ok(rows)
    }

    /// The committed open blocks this capture reads: every entry's changes after the flat state.
    pub fn open_blocks(&self) -> Option<RangeInclusive<u32>> {
        let first = self.origin?.changes();
        if first <= *self.blocks.end() { Some(first..=*self.blocks.end()) } else { None }
    }

    /// Whether the committed open rows keep `entry` at block `at`.
    /// The store's first history point: the first block whose snapshots a typed read starts at.
    pub fn first(&self) -> Option<u32> {
        self.first
    }

    /// The declaration used to decode native rows; checked before any payload decode.
    pub fn declaration(
        &self,
        entry: &Entry,
        identity: &[u8; crate::runtime::DIGEST_BYTES],
        blocks: &RangeInclusive<u32>,
    ) -> Result<Option<schema::FileSchema>, StoreError> {
        cursor::declared(&self.runtimes, entry, identity, blocks)
    }

    /// Streams derived native index rows; their charges keep the caller's allocation owner.
    #[cfg(any(test, feature = "testing"))]
    pub fn index_rows(
        &self,
        entry: &Entry,
        occurrence: Occurrence,
        blocks: RangeInclusive<u32>,
        batch_rows: usize,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
        emit: &mut dyn FnMut(
            Vec<crate::file::Row>,
            shukuzo_core::memory::Charge,
        ) -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        let Some(blocks) = self.open(entry, blocks)? else { return Ok(()) };
        let Entry::Index(_) = entry else { return Err(StoreError::InvalidSource) };
        let wanted = self.wanted(entry, blocks, occurrence)?;
        self.stream_index(
            wanted,
            self.committed(),
            batch_rows,
            budget.or(self.budget.as_ref()),
            None,
            emit,
        )
    }

    /// The `occurrence` region of `entry`'s index over `blocks`, declared by this history's
    /// sources.
    pub(crate) fn wanted(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        occurrence: Occurrence,
    ) -> Result<index::Wanted<'_>, StoreError> {
        let Some((index, sources)) = self.indices.get_key_value(entry) else {
            return Err(StoreError::InvalidSource);
        };
        Ok(index::Wanted::new(index, sources, blocks, occurrence))
    }

    pub(crate) fn stream_index(
        &self,
        wanted: index::Wanted<'_>,
        publication: &Arc<crate::store::Committed>,
        batch_rows: usize,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
        active: Option<&dyn Fn() -> bool>,
        emit: &mut dyn FnMut(
            Vec<crate::file::Row>,
            shukuzo_core::memory::Charge,
        ) -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        let Some(first) = self.first else {
            return Err(StoreError::MissingHistory { block: *wanted.blocks().start() });
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "an index with no Extrinsics sources has no body declarations"
        )]
        let declarations = self.declarations.get(&Entry::Extrinsics).map_or(&[][..], Vec::as_slice);
        index::stream::rows(
            &self.core,
            Some(publication),
            &self.chain,
            &[wanted],
            declarations,
            first,
            budget,
            batch_rows,
            active,
            &mut index::stream::rows_sink(emit),
        )
    }

    /// The committed open blocks of `blocks`, after refusing the first uncovered block.
    #[cfg(any(test, feature = "testing"))]
    fn open(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        let requested = BTreeSet::from([entry.clone()]);
        let first = self.open_blocks().map(|range| *range.start());
        let Some(first) = first.filter(|first| *first <= *blocks.end()) else {
            availability::requested(&blocks, &self.head)?;
            let _ = self.select(&requested, blocks, &requested, self.budget.as_ref())?;
            return Ok(None);
        };
        let blocks = first.max(*blocks.start())..=*blocks.end();
        availability::requested(&blocks, &self.head)?;
        availability::require(
            &self.select(&requested, blocks.clone(), &requested, self.budget.as_ref())?,
            &requested,
        )?;
        Ok(Some(blocks))
    }

    /// Refuses missing history and index prerequisites before emitting sources, returning
    /// the availability rows used by the logical read.
    pub fn files<Emit: FnMut(&Storage, RangeInclusive<u32>) -> Result<(), StoreError>>(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        emit: Emit,
    ) -> Result<Rows, StoreError> {
        let budget = self.budget.as_ref();
        let through = self.file_blocks(&blocks)?;
        let mut working = crate::import::charge(budget, 0)?;
        let requested = availability::entries([entry], &mut working)?;
        let rows = self.selected(&requested, through.clone(), budget)?;
        self.kept_at(entry, &through, budget)?;
        let facts = &self.sources.published;
        self.emit_files(entry, blocks, budget, facts, &facts.catalogue, emit)?;
        Ok(rows)
    }

    /// Emits the captured files for one read after checking that the requested state is kept.
    pub fn scan_sources<Emit: FnMut(&Storage, RangeInclusive<u32>) -> Result<(), StoreError>>(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        emit: Emit,
    ) -> Result<(), StoreError> {
        let budget = self.budget.as_ref();
        let through = self.file_blocks(&blocks)?;
        if through.end() > self.blocks.end() {
            return Err(StoreError::MissingHistory { block: *through.start() });
        }
        self.kept_at(entry, &through, budget)?;
        let facts = &self.sources.published;
        self.emit_files(entry, blocks, budget, facts, &facts.catalogue, emit)
    }

    fn file_blocks(&self, blocks: &RangeInclusive<u32>) -> Result<RangeInclusive<u32>, StoreError> {
        availability::nonempty(blocks)?;
        let through = *blocks.start()..=(*blocks.end()).min(self.head.header().number);
        if through.is_empty() {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        Ok(through)
    }

    /// Uses the private replay predecessor only when deriving an on-window lookup.
    pub(crate) fn lookup_publication(&self, start: u32) -> &Arc<crate::store::Committed> {
        self.below_window
            .as_ref()
            .filter(|raw| start == raw.published.first_kept)
            .unwrap_or(&self.sources)
    }

    /// Runtime declarations resolved from the same captured publication as lookup source rows.
    /// The execution state of each block must lie at or before the captured end.
    pub fn lookup_metadata(
        &self,
        store: &Store,
        blocks: RangeInclusive<u32>,
    ) -> Result<(Vec<LookupMetadata>, shukuzo_core::memory::Charge), StoreError> {
        if !Arc::ptr_eq(&self.core, store.core()) {
            return Err(StoreError::InvalidSource);
        }
        if blocks.end().saturating_sub(1) > *self.blocks.end() {
            return Err(StoreError::MissingHistory { block: self.blocks.end().saturating_add(1) });
        }
        let published = self.below_window.as_ref().unwrap_or(&self.sources);
        let (runs, _temporary) =
            crate::code::history::typed_in(store, published, blocks, None, self.budget.as_ref())?;
        let mut charge = crate::import::charge(self.budget.as_ref(), 0)?;
        let mut metadata = Vec::new();
        charge.reserve(&mut metadata, runs.len())?;
        metadata.extend(
            runs.into_iter().map(|(range, identity, _)| LookupMetadata { blocks: range, identity }),
        );
        Ok((metadata, charge))
    }

    /// A lookup run's range and whether the type is indexed there, in block order.
    pub fn lookup_runs(&self, entry: &Entry, blocks: RangeInclusive<u32>) -> LookupRuns<'_> {
        let ranges = match self.indices.get(entry) {
            Some(ranges) => ranges.as_slice(),
            None => &[],
        };
        let ranges = ranges.iter();
        LookupRuns { ranges, blocks }
    }

    /// The encoder of the run in force at `block`, with its predecessor on a key boundary.
    pub fn lookup_encoding(
        &self,
        entry: &Entry,
        occurrence: Occurrence,
        block: u32,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<index::LookupEncoding, StoreError> {
        let Entry::Index(path) = entry else { return Err(StoreError::InvalidSource) };
        let (current, prior) = self.lookup_schemas(entry, occurrence, block)?;
        index::LookupEncoding::new(current, prior, path, charge)
    }

    /// The current lookup declaration and the preceding key declaration at a boundary.
    pub(crate) fn lookup_schemas(
        &self,
        entry: &Entry,
        occurrence: Occurrence,
        block: u32,
    ) -> Result<(&shukuzo_core::schema::Schema, Option<&shukuzo_core::schema::Schema>), StoreError>
    {
        if occurrence == Occurrence::Signers {
            let table = self
                .declarations
                .get(&Entry::Extrinsics)
                .into_iter()
                .flatten()
                .find_map(|(range, declaration)| match declaration {
                    Some(schema::FileSchema::Extrinsics { table, .. })
                        if range.contains(&block) =>
                    {
                        Some(table)
                    }
                    _ => None,
                })
                .ok_or(StoreError::MissingMetadata { block })?;
            return Ok((table.types(), None));
        }
        let runs = self.indices.get(entry).ok_or(StoreError::UnknownIndex { block })?;
        let at = runs.partition_point(|(range, _)| *range.end() < block);
        let Some((range, sources)) = runs.get(at).filter(|(range, _)| range.contains(&block))
        else {
            return Err(StoreError::MissingMetadata { block });
        };
        if occurrence == Occurrence::Events {
            let storage = sources
                .iter()
                .flatten()
                .find(|(_, (_, positions))| positions.is_empty())
                .map(|(_, (storage, _))| storage.types())
                .ok_or(StoreError::MissingEventDeclaration)?;
            return Ok((storage, None));
        }
        let current = index::domain::key_schema(sources.as_ref())
            .ok_or(StoreError::UnknownIndex { block })?;
        let predecessor = if block == *range.start()
            && let Some((previous, prior_sources)) = at.checked_sub(1).and_then(|at| runs.get(at))
            && previous.end().checked_add(1) == Some(block)
        {
            index::domain::key_schema(prior_sources.as_ref())
        } else {
            None
        };
        Ok((current, predecessor))
    }

    /// Checks that the lookup's logical type and bounds are in this capture.
    pub(crate) fn lookup_bounds(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        availability::requested(blocks, &self.head)?;
        let selected = self.all || self.entries.binary_search(entry).is_ok();
        if blocks.start() < self.blocks.start() || blocks.end() > self.blocks.end() || !selected {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        Ok(())
    }

    /// Refuses a lookup of `blocks` the capture cannot type: one whose code it does not keep,
    /// whose index it does not declare, or, for Keys, whose parent state it lacks. Returns the
    /// index's declarations.
    pub(crate) fn lookup_typed(
        &self,
        store: &Store,
        entry: &Entry,
        occurrence: Occurrence,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<&close::changes::Ranges, StoreError> {
        let start = *blocks.start();
        if occurrence == Occurrence::Keys
            && start != 0
            && self.first.map(keys_after).is_none_or(|from| start < from)
        {
            return Err(StoreError::MissingParentState { block: start });
        }
        let _ = crate::code::history::metadata(
            store,
            self.lookup_publication(start),
            blocks.clone(),
            budget,
        )?;
        let sources = self.indices.get(entry).ok_or(StoreError::UnknownIndex { block: start })?;
        let parent = start.saturating_sub(1);
        if occurrence == Occurrence::Keys && start > 0 {
            let declared =
                sources.iter().any(|(range, run)| range.contains(&parent) && run.is_some());
            if !declared {
                self.require_lookup_parent(store, start, parent, budget)?;
            }
        }
        for (range, declarations) in sources {
            if let Some(span) = within(range.clone(), blocks)
                && declarations.is_none()
            {
                return Err(StoreError::UnknownIndex { block: *span.start() });
            }
        }
        Ok(sources)
    }

    /// Checks the raw sources from which a closed region missing its file can be derived.
    pub(crate) fn lookup_sources(
        &self,
        store: &Store,
        entry: &Entry,
        occurrence: Occurrence,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        let sources = self.lookup_typed(store, entry, occurrence, blocks, budget)?;
        let mut working = crate::import::charge(budget, 0)?;
        for (range, declarations) in sources {
            let Some(span) = within(range.clone(), blocks) else { continue };
            for (source, (_, positions)) in declarations.iter().flatten() {
                let needs = match occurrence {
                    Occurrence::Keys => !positions.is_empty(),
                    Occurrence::Events => positions.is_empty(),
                    Occurrence::Signers => false,
                };
                if !needs
                    || availability::selection::filed_covers(
                        &self.chain.genesis_hash(),
                        &self.sources.published,
                        source,
                        &span,
                    )?
                {
                    continue;
                }
                let requested = availability::entries([source], &mut working)?;
                availability::require(
                    &self.select(&requested, span.clone(), &requested, budget)?,
                    &requested,
                )?;
            }
        }
        if occurrence == Occurrence::Signers {
            let bodies = (*blocks.start()).max(1)..=*blocks.end();
            if !bodies.is_empty() {
                let requested = availability::entries([&Entry::Extrinsics], &mut working)?;
                availability::require(
                    &self.select(&requested, bodies, &requested, budget)?,
                    &requested,
                )?;
            }
        }
        Ok(())
    }

    fn require_lookup_parent(
        &self,
        store: &Store,
        start: u32,
        parent: u32,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        let (typed, _charge) = crate::code::history::typed_in(
            store,
            self.lookup_publication(start),
            parent..=parent,
            None,
            budget,
        )?;
        if !typed.iter().any(|(range, identity, _)| range.contains(&parent) && identity.is_some()) {
            return Err(StoreError::MissingMetadata { block: parent });
        }
        Ok(())
    }

    fn emit_files<Emit: FnMut(&Storage, RangeInclusive<u32>) -> Result<(), StoreError>>(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
        facts: &crate::store::Published,
        catalogue: &crate::store::Catalogue,
        mut emit: Emit,
    ) -> Result<(), StoreError> {
        if *blocks.end() > self.head.header().number {
            // reason: an end above the head proves that adding one cannot overflow.
            return Err(StoreError::MissingHistory { block: self.head.header().number + 1 });
        }
        let key_bytes = availability::entry_bytes(entry)?.checked_mul(3);
        let key_bytes = key_bytes.ok_or(StoreError::SizeOverflow)?;
        let _keys_guard = crate::import::charge(budget, key_bytes)?;
        // Storage and body changes from the flat state's successor are open rows, which one
        // cursor reads through the generations, bodies and files that hold them, so files serve
        // only the blocks before them, a file spanning that boundary its part before it. An index
        // has no open rows: its derived files serve every block.
        let served = match (entry, self.origin) {
            (Entry::Index(_), _) | (_, None) => *blocks.end(),
            (Entry::Main(_) | Entry::Child(_) | Entry::Extrinsics, Some(origin)) => {
                (*blocks.end()).min(origin.changes() - 1)
            }
        };
        if matches!(entry, Entry::Extrinsics) {
            self.body_source.files(&blocks, served, &mut emit)?;
            return Ok(());
        }
        let physical;
        let entry = if matches!(entry, Entry::Index(_)) {
            physical = Occurrence::Keys.entry(entry)?;
            self.index_sources(entry, &physical, &blocks, catalogue, budget)?;
            &physical
        } else {
            entry
        };
        // A later snapshot collapses writes inside the requested interval. Prefer a
        // predecessor, excluding the untyped bootstrap once the typed history begins.
        let lower = self.first.filter(|first| *first <= *blocks.start()).unwrap_or(0);
        // reason: two cases: within the first block's interval the snapshot of the state before
        // it is the predecessor; at the base of an interval the snapshot taken exactly at the
        // block is the first state.
        let base = crate::state::kept::base(facts, *blocks.start());
        let selected = blocks
            .start()
            .checked_sub(1)
            .filter(|before| base.is_none_or(|base| base <= *before))
            .and_then(|before| {
                crate::state::kept::source(facts, catalogue, entry, before, Some(lower)).snapshot()
            })
            .or_else(|| exact_snapshot(catalogue, entry, *blocks.start()));
        let first = if let Some(point::Catalogued { key: (kind, from), held: record }) = selected {
            let Kind::Storage(kind) = kind else { unreachable!("storage kind range") };
            emit(kind, record.record().range.blocks())?;
            Some(*from)
        } else {
            // reason: an entry without a snapshot at the base of its interval is empty there.
            base
        };
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        for ((kind, _), record) in catalogue.overlapping(&changes, &(first.unwrap_or(0)..=served)) {
            let held = *record.record().range.blocks().start()
                ..=served.min(*record.record().range.blocks().end());
            let Kind::Storage(kind) = kind else { unreachable!("storage kind range") };
            emit(kind, held)?;
        }
        Ok(())
    }

    fn index_sources(
        &self,
        entry: &Entry,
        physical: &Entry,
        blocks: &RangeInclusive<u32>,
        catalogue: &crate::store::Catalogue,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        let mut working = crate::import::charge(budget, CODE.len())?;
        let code = Entry::Main(Entry::of(CODE).into_owned());
        let selected = availability::entries([&code], &mut working)?;
        availability::require(
            &self.select(&selected, crate::code::parents(blocks), &selected, budget)?,
            &selected,
        )?;
        let start = *blocks.start();
        let Some(declarations) = self.indices.get(entry) else {
            return Err(StoreError::UnknownIndex { block: start });
        };
        let changes = Kind::Storage(Storage::Changes(physical.clone()));
        let mut missing: Option<u32> = None;
        for (range, sources) in declarations {
            let first = (*range.start()).max(*blocks.start());
            let last = (*range.end()).min(*blocks.end());
            if first > last {
                continue;
            }
            let Some(sources) = sources.as_ref() else {
                return Err(StoreError::UnknownIndex { block: first });
            };
            for (source, (_, positions)) in sources {
                if positions.is_empty() {
                    continue;
                }
                let found =
                    self.first_missing(source, first..=last, &changes, catalogue, budget)?;
                let Some(block) = found else { continue };
                missing = Some(missing.unwrap_or(block).min(block));
            }
        }
        if let Some(block) = missing {
            return Err(StoreError::MissingHistory { block });
        }
        Ok(())
    }

    /// The first block of `span` at which `source` is not kept, where `changes` is the index's
    /// changes kind.
    fn first_missing(
        &self,
        source: &Entry,
        span: RangeInclusive<u32>,
        changes: &Kind,
        catalogue: &crate::store::Catalogue,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Option<u32>, StoreError> {
        if !matches!(source, Entry::Extrinsics)
            && availability::selection::filed_covers(
                &self.chain.genesis_hash(),
                &self.sources.published,
                source,
                &span,
            )?
        {
            return Ok(None);
        }
        let last = *span.end();
        let mut source_charge = crate::import::charge(budget, 0)?;
        let selected = availability::entries([source], &mut source_charge)?;
        let rows = self.select(&selected, span, &selected, budget)?;
        let mut missing: Option<u32> = None;
        for (position, availability::Row { at: from, available, absent: _ }) in
            rows.as_slice().iter().enumerate()
        {
            if available.contains(source) {
                continue;
            }
            // reason: the final availability interval extends to the requested end.
            let to = match rows.as_slice().get(position + 1) {
                Some(next) => next.at - 1,
                None => last,
            };
            let absent = if matches!(source, Entry::Extrinsics) {
                first_held(catalogue, changes, *from, to)
            } else {
                Some(*from)
            };
            let Some(block) = absent else { continue };
            missing = Some(missing.unwrap_or(block).min(block));
        }
        Ok(missing)
    }

    /// Availability rows of `blocks` for `requested` within the pruning window.
    pub fn rows(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        availability::requested(&blocks, &self.head)?;
        let budget = budget.or(self.budget.as_ref());
        let mut working = crate::import::charge(budget, 0)?;
        let kept = self.reported(requested, &blocks, &mut working)?;
        self.windowed(requested, blocks, &kept, budget)
    }

    /// Refuses `blocks` unless every `requested` entry is kept through them: storage entries and
    /// indexes where the store keeps state, bodies where the capture holds them.
    pub fn require(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        availability::requested(&blocks, &self.head)?;
        let budget = budget.or(self.budget.as_ref());
        for entry in requested {
            self.kept_at(entry, &blocks, budget)?;
        }
        Ok(())
    }

    /// Refuses `block`, the first block a client's read serves, below the first state the
    /// capture's publication keeps: a read serves no block there, whatever bodies it holds.
    pub fn kept_from(&self, block: u32) -> Result<(), StoreError> {
        self.sources.published.kept_from(block)
    }

    /// Checks the complete raw state of every requested block on this capture.
    pub fn require_states(&self, blocks: &RangeInclusive<u32>) -> Result<(), StoreError> {
        availability::requested(blocks, &self.head)?;
        crate::store::require_kept(&self.states, blocks)
    }

    /// The first retained write of the state component that serves `block`.
    pub fn first_write(&self, block: u32) -> Option<u32> {
        let component = self.states.iter().position(|state| state.contains(&block))?;
        self.writes.get(component).map(|range| *range.start())
    }

    /// One write interval per state component, empty where only a seed is kept.
    pub fn writes(&self) -> &[RangeInclusive<u32>] {
        &self.writes
    }

    /// The blocks of `blocks` at which the capture keeps `entry`, ascending and disjoint:
    /// for a storage entry or an index those whose state the store keeps, for bodies those the
    /// capture holds them at.
    pub fn kept(
        &self,
        entry: &Entry,
        blocks: RangeInclusive<u32>,
    ) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
        availability::requested(&blocks, &self.head)?;
        if !matches!(entry, Entry::Extrinsics) {
            return Ok(self
                .states
                .iter()
                .cloned()
                .filter_map(|kept| within(kept, &blocks))
                .collect());
        }
        let held = (*blocks.start()).max(*self.blocks.start())..=*blocks.end();
        if held.is_empty() {
            return Ok(Vec::new());
        }
        let rows =
            self.selected(&BTreeSet::from([entry.clone()]), held.clone(), self.budget.as_ref())?;
        let mut kept: Vec<RangeInclusive<u32>> = Vec::new();
        for (position, availability::Row { at: from, available, absent: _ }) in
            rows.as_slice().iter().enumerate()
        {
            if !available.contains(entry) {
                continue;
            }
            // reason: each row holds until the next one starts, the last through the blocks.
            let to = match rows.as_slice().get(position + 1) {
                Some(next) => next.at - 1,
                None => *held.end(),
            };
            match kept.last_mut() {
                Some(last) if last.end().checked_add(1) == Some(*from) => {
                    *last = *last.start()..=to;
                }
                _ => kept.extend(within(*from..=to, &blocks)),
            }
        }
        Ok(kept)
    }

    /// Refuses `blocks` unless the capture keeps `entry` at each of them ([`Self::kept`]) and, for
    /// bodies, a read serves the first of them ([`Self::kept_from`]).
    fn kept_at(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        availability::requested(blocks, &self.head)?;
        let beyond = *blocks.start() < *self.blocks.start() || *blocks.end() > *self.blocks.end();
        let outside = beyond || (!self.all && self.entries.binary_search(entry).is_err());
        if outside {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        if !matches!(entry, Entry::Extrinsics) {
            return crate::store::require_kept(&self.states, blocks);
        }
        self.kept_from(*blocks.start())?;
        let requested = BTreeSet::from([entry.clone()]);
        availability::require(&self.selected(&requested, blocks.clone(), budget)?, &requested)
    }

    /// Availability rows of `blocks` for `requested` alone: a read of those entries needs no row
    /// of the entries the capture reports beside them, whose number is the store's.
    fn selected(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        self.windowed(requested, blocks, requested, budget)
    }

    /// Availability rows of `blocks` reporting `entries` within the pruning window.
    fn windowed(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        entries: &BTreeSet<Entry>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        let through = *blocks.end();
        let mut rows = self.select(requested, blocks, entries, budget)?;
        availability::window(
            &mut rows,
            *self.window.start(),
            self.body_source.body_floor(),
            through,
        )?;
        Ok(rows)
    }

    /// The storage entries the capture holds by the end of `blocks`: those its files keep and,
    /// in an all-entry capture, each its committed open rows write, including one first created
    /// in the overlay and so in no file. Each is kept wherever [`Self::kept`] keeps state. The
    /// charge holds the set's allocation until it drops.
    pub fn entries(
        &self,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(BTreeSet<Entry>, shukuzo_core::memory::Charge), StoreError> {
        availability::requested(blocks, &self.head)?;
        let mut working = crate::import::charge(self.budget.as_ref(), 0)?;
        let mut entries = BTreeSet::new();
        self.filed_names(&mut entries, *blocks.end(), &mut working)?;
        if self.all {
            let span = *self.blocks.start()..=(*blocks.end()).min(*self.blocks.end());
            if !span.is_empty() {
                self.unfiled_names(&mut entries, &span, &mut working)?;
            }
        }
        entries.retain(|entry| matches!(entry, Entry::Main(_) | Entry::Child(_)));
        Ok((entries, working))
    }

    /// Proves the open names whose existence is not already established by a native file.
    fn unfiled_names(
        &self,
        names: &mut BTreeSet<Entry>,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let mut working = crate::import::charge(charge.budget(), 0)?;
        let mut candidates = BTreeSet::new();
        availability::selection::open_names(
            &self.sources,
            blocks,
            &mut candidates,
            &mut working,
            Some(names),
        )?;
        if candidates.is_empty() {
            return Ok(());
        }
        let projected = self.project(
            availability::Request {
                requested: &candidates,
                report: availability::Report::Requested,
            },
            blocks,
            working.budget(),
        )?;
        for row in projected.iter() {
            let present =
                row.available.as_slice().iter().filter(|entry| !row.absent.contains(entry));
            for entry in present {
                availability::insert(names, entry, charge)?;
            }
        }
        Ok(())
    }

    /// The entries `rows` reports: the requested ones, those the captured files keep by the
    /// range's end and, in an all-entry capture, each storage entry its committed open rows write,
    /// including one first created in the overlay and so in no file.
    fn reported(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<BTreeSet<Entry>, StoreError> {
        let mut entries = availability::entries(requested, charge)?;
        if self.all {
            let projected = self.projected()?;
            for row in projected.iter().take_while(|row| row.at <= *blocks.end()) {
                let present =
                    row.available.as_slice().iter().filter(|entry| !row.absent.contains(entry));
                for entry in present {
                    availability::insert(&mut entries, entry, charge)?;
                }
            }
        }
        self.filed_names(&mut entries, *blocks.end(), charge)?;
        Ok(entries)
    }

    /// Adds the names whose captured native file starts no later than `end`.
    fn filed_names(
        &self,
        names: &mut BTreeSet<Entry>,
        end: u32,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        for (entry, first) in &self.inventory {
            if *first <= end && (self.all || self.entries.binary_search(entry).is_ok()) {
                availability::insert(names, entry, charge)?;
            }
        }
        Ok(())
    }

    /// Availability of the named entries across the selected part of the capture.
    fn select(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        entries: &BTreeSet<Entry>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        let unselected =
            !self.all && requested.iter().any(|entry| self.entries.binary_search(entry).is_err());
        if *blocks.start() < *self.blocks.start()
            || *blocks.end() > *self.blocks.end()
            || unselected
        {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        if entries.len() == 1 && entries == requested {
            // Each Index prerequisite is scoped to its declaration's own range.
            return self.project(
                availability::Request { requested, report: availability::Report::Requested },
                &blocks,
                budget,
            );
        }
        if *blocks.start() < self.asked {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        // reason: the projection starts at `asked`.
        let projected = self.projected()?;
        let first = projected.as_slice().partition_point(|row| row.at <= *blocks.start()) - 1;
        let tail =
            projected.as_slice().get(first..).expect("a partition point is at most the length");
        let mut rows = Rows::new(budget)?;
        for availability::Row { at, available, absent } in
            tail.iter().take_while(|row| row.at <= *blocks.end())
        {
            let mut available_charge = crate::import::charge(budget, 0)?;
            let mut absent_charge = crate::import::charge(budget, 0)?;
            let available =
                availability::entries(available.intersection(entries), &mut available_charge)?;
            let absent = availability::entries(absent.intersection(entries), &mut absent_charge)?;
            let at = (*at).max(*blocks.start());
            if rows.as_slice().last().is_none_or(
                |availability::Row { available: prior, absent: empty, at: _ }| {
                    **prior != available || **empty != absent
                },
            ) {
                rows.push(at, available, absent, available_charge, absent_charge)?;
            }
        }
        Ok(rows)
    }

    /// Passes each key of `entry` under `prefix` at the captured block `block`, with its value, in
    /// key order to `each`, through the store's one read of a block's trie.
    pub fn pairs<E, Each: FnMut(&[u8], &[u8]) -> ControlFlow<E>>(
        &self,
        entry: &Entry,
        block: u32,
        prefix: &[u8],
        mut each: Each,
    ) -> Result<ControlFlow<E>, StoreError> {
        self.kept_at(entry, &(block..=block), self.budget.as_ref())?;
        // reason: the trie's selection clones the entry's key for the read's lifetime.
        let _cloning_guard = crate::import::charge(
            self.budget.as_ref(),
            parity_scale_codec::Encode::encoded_size(entry),
        )?;
        let trie = match entry {
            Entry::Child(key) => crate::state::kept::Entries::Child(ChildInfo::new_default(key)),
            Entry::Main(key) => crate::state::kept::Entries::Single(key.clone()),
            Entry::Extrinsics | Entry::Index(_) => {
                return Err(StoreError::UnsupportedEntry);
            }
        };
        let from = match prefix {
            [] => Bound::Unbounded,
            [_, ..] => Bound::Included(prefix),
        };
        let rows = crate::state::kept::HistoryRows::<crate::file::Row>::new(
            &Arc::new(crate::state::kept::Publication::held(
                &self.core,
                Arc::clone(&self.sources),
                Some(self.body_source.hold(block)),
                block,
            )?),
            &self.chain.genesis_hash(),
            Some(block),
            trie,
            self.budget.as_ref(),
            &(from, Bound::Unbounded),
        )?;
        for row in rows {
            let (key, StorageBytes { hashed: _, bytes: value }) = row?;
            if !key.starts_with(prefix) {
                break;
            }
            if let ControlFlow::Break(error) = each(&key, &value) {
                return Ok(ControlFlow::Break(error));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Resolves each requested key's value at the captured block `block` through the store's
    /// one value read, through the capture's tables and catalogue. `admit` admits
    /// each read's workspace and payload, which end with the read's `set`. The requested keys
    /// are in ascending order.
    pub fn values<
        V,
        E,
        Needs: Fn(&V) -> bool,
        Set: FnMut(&mut V, Option<&[u8]>) -> ControlFlow<E>,
    >(
        &self,
        entry: &Entry,
        block: u32,
        requested: &mut [(Box<[u8]>, V)],
        needs_flat: Needs,
        mut set: Set,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<ControlFlow<E>, StoreError> {
        self.kept_at(entry, &(block..=block), self.budget.as_ref())?;
        let _child_guard = crate::import::charge(
            self.budget.as_ref(),
            match entry {
                Entry::Child(key) => key.len(),
                Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => 0,
            },
        )?;
        let child = match entry {
            Entry::Child(key) => Some(ChildInfo::new_default(key)),
            Entry::Main(_) => None,
            Entry::Extrinsics | Entry::Index(_) => {
                return Err(StoreError::UnsupportedEntry);
            }
        };
        // One reader answers every key, so the values come from one publication's view.
        let publication = crate::state::kept::Publication::held(
            &self.core,
            Arc::clone(&self.sources),
            Some(self.body_source.hold(block)),
            block,
        )?
        .charged(self.budget.as_ref());
        for (key, slot) in requested {
            if !needs_flat(slot) {
                continue;
            }
            let result = crate::state::kept::value(
                &publication,
                &self.chain.genesis_hash(),
                block,
                None,
                &crate::state::kept::Target { child: child.as_ref(), key },
                &mut admit.split(0),
                &mut |value| {
                    let value = value.map(|value| value.bytes);
                    Ok(set(slot, value.as_deref()))
                },
            )?;
            if let ControlFlow::Break(error) = result {
                return Ok(ControlFlow::Break(error));
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

/// The snapshot of `entry` taken exactly at `block`.
fn exact_snapshot<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
) -> Option<point::Catalogued<'catalogue>> {
    let snapshot = (Kind::Storage(Storage::Snapshot(entry.clone())), block);
    catalogue.row(&snapshot).map(|(key, held)| point::Catalogued { key, held })
}

/// Refuses empty batch limits, unsupported entries and prefixes outside a main entry's keys.
fn checked_read(
    entry: &Entry,
    prefix: &[u8],
    max_rows: usize,
    max_bytes: usize,
) -> Result<(), StoreError> {
    if max_rows == 0 || max_bytes == 0 {
        return Err(StoreError::InvalidLimit);
    }
    if !matches!(entry, Entry::Main(_) | Entry::Child(_)) {
        return Err(StoreError::InvalidSource);
    }
    if matches!(entry, Entry::Main(key) if !prefix.starts_with(key.bytes())) {
        return Err(StoreError::InvalidPrefix);
    }
    Ok(())
}

/// The part of `kept` inside `blocks`.
fn within(kept: RangeInclusive<u32>, blocks: &RangeInclusive<u32>) -> Option<RangeInclusive<u32>> {
    let kept = (*kept.start()).max(*blocks.start())..=(*kept.end()).min(*blocks.end());
    if !kept.is_empty() { Some(kept) } else { None }
}

/// The first block of `from..=to` that a file of `changes` in `catalogue` holds. Rows come in
/// start order, so the first overlapping one holds it.
fn first_held(
    catalogue: &crate::store::Catalogue,
    changes: &Kind,
    from: u32,
    to: u32,
) -> Option<u32> {
    catalogue
        .overlapping(changes, &(from..=to))
        .next()
        .map(|(_, record)| (*record.record().range.blocks().start()).max(from))
}

/// The first block above genesis whose Keys a store with first history point `history` types.
///
/// The state before the first history point is the bootstrap state, kept raw: the code that
/// wrote it is not held, so the first typed parent state is the first history point's own.
pub const fn keys_after(history: u32) -> u32 {
    history.saturating_add(1)
}

#[cfg(test)]
mod tests {
    use crate::file;
    use crate::file::{Kind, Storage};
    use shukuzo_core::merkle::Entry;
    use std::collections::BTreeSet;

    #[test]
    fn body_snapshots_emit_the_catalogue_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let (forks, heads) = crate::finality::tests::history(4095);
        let store = crate::finality::tests::open(directory.path(), &forks);
        crate::finality::tests::bootstrap(&store, &heads, 0);
        let file = crate::File::import(&mut &b"catalogue-only body snapshot"[..]).unwrap();
        let key = (Kind::Storage(Storage::Snapshot(Entry::Extrinsics)), 4072);
        let record = file::Record {
            file,
            range: file::Range::Snapshot(4072),
            crc: 0,
            writes: file::LogicalWrites::default(),
        };
        let mut published = store.core().facts();
        published.insert(store.core(), &key, &record).unwrap();
        let write = store.core().db.begin_write().unwrap();
        let _ = crate::store::tests::advance(&write, crate::store::FILES)
            .unwrap()
            .insert(&key, &record)
            .unwrap();
        store.commit_flushed(write, published).unwrap();
        let captured = store
            .history(
                &heads[0],
                &[crate::import::Requested {
                    entries: Some(BTreeSet::from([Entry::Extrinsics])),
                    blocks: 4072..=4072,
                }],
                None,
            )
            .unwrap();
        let mut emitted = Vec::new();
        let rows = captured
            .files(&Entry::Extrinsics, 4072..=4072, |kind, blocks| {
                emitted.push((kind.clone(), blocks));
                Ok(())
            })
            .unwrap();
        assert_eq!(emitted, vec![(Storage::Snapshot(Entry::Extrinsics), 4072..=4072)]);
        drop(rows);
    }

    /// The absence question over a window answers what the question over the capture's whole
    /// span answers within it, for every window of the span: windows starting at its first block,
    /// inside the child trie's empty interval and at its last block among them.
    #[test]
    fn windowed_absence_is_the_whole_span_answer_within_the_window() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
        let head = store.authority_set().head().unwrap().clone();
        let captured = store
            .history(
                &head,
                &[crate::import::Requested { entries: None, blocks: 4092..=4095 }],
                None,
            )
            .unwrap();
        let span = captured.blocks.clone();
        let kept = Entry::Child(b"kept".as_slice().into());
        let entries = [
            kept.clone(),
            Entry::Child(b"never".as_slice().into()),
            Entry::Main(Entry::of(sp_core::storage::well_known_keys::CODE).into_owned()),
        ];
        let mut working = shukuzo_core::memory::Charge::default();
        for entry in &entries {
            let whole = captured.empty_ranges(entry, &span, &mut working).unwrap();
            for start in span.clone() {
                for end in start..=*span.end() {
                    let window = start..=end;
                    let within: Vec<_> = whole
                        .iter()
                        .map(|range| (*range.start()).max(start)..=(*range.end()).min(end))
                        .filter(|range| !range.is_empty())
                        .collect();
                    let windowed = captured.empty_ranges(entry, &window, &mut working).unwrap();
                    assert_eq!(windowed, within, "{entry:?} over {window:?}");
                    let points = captured.empty_points(entry, &window, &mut working).unwrap();
                    let starts: Vec<_> = within.iter().map(|range| *range.start()).collect();
                    assert_eq!(points, starts, "{entry:?} over {window:?}");
                }
            }
        }
        // reason: the child trie is emptied at 4094, so a window starting inside that interval
        // names its own first block.
        assert_eq!(
            captured.empty_ranges(&kept, &span, &mut working).unwrap(),
            [core::ops::RangeInclusive::new(4094, 4095)]
        );
        assert_eq!(captured.empty_points(&kept, &(4095..=4095), &mut working).unwrap(), [4095]);
    }

    /// An exact read takes the store's baseline and reads no empty ranges. Over a main entry
    /// written every block and a child trie emptied every other block, across a file boundary,
    /// held and then drained, under both provenances, each key's raw row is the prefix cursor's,
    /// except where the cursor's later empty anchor hides a deletion: there the exact read reports
    /// the deletion's tombstone, written at or before that anchor. A block or an entry outside the
    /// capture and a key outside its entry are refused.
    #[test]
    fn an_exact_read_takes_the_baseline_and_reads_no_empty_ranges() {
        use crate::availability::Provenance;
        use crate::probe::{Site, tests::counted};
        let recovery = crate::store::tests::recovery::Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        for index in 0..recovery.changes.len() {
            recovery.step(&store, index).unwrap();
        }
        let child = Entry::Child(recovery.child.storage_key().into());
        let short = Entry::Main(Entry::of(b"short").into_owned());
        let mut admit = shukuzo_core::memory::Charge::default();
        let mut hidden = 0;
        for drained in [false, true] {
            while drained && {
                let status = crate::metrics::Status::capture(&store);
                status.info.finalized_number > status.drained
            } {
                crate::store::tests::drain(&store);
            }
            let head = store.authority_set().head().unwrap().clone();
            let blocks = recovery.headers[1].number..=head.header().number;
            let asked = crate::import::Requested { entries: None, blocks: blocks.clone() };
            let captured = store.history(&head, &[asked], None).unwrap();
            let span = captured.blocks.clone();
            assert_eq!(captured.sources.published.drained() >= *span.end(), drained);
            for (entry, key) in [(&short, b"short".as_slice()), (&child, b"key".as_slice())] {
                for (provenance, block) in [Provenance::Applied, Provenance::Reported]
                    .into_iter()
                    .flat_map(|provenance| span.clone().map(move |block| (provenance, block)))
                {
                    let at = format!("{entry:?} at {block}, {provenance:?}, drained {drained}");
                    let walks = counted(Site::EmptyRanges);
                    let (exact, _) = captured.point_row(entry, block, key, provenance, &mut admit);
                    assert_eq!(counted(Site::EmptyRanges), walks, "{at}");
                    let cursor: Vec<_> = captured
                        .point_rows(
                            entry.clone(),
                            block,
                            key.to_vec(),
                            16,
                            1 << 20,
                            provenance,
                            admit.split(0),
                        )
                        .unwrap()
                        .flat_map(|(rows, _)| rows.unwrap())
                        .filter(|row| row.key() == key)
                        .collect();
                    match (exact.unwrap(), cursor.as_slice()) {
                        (exact, [cursor]) => assert_eq!(exact.as_ref(), Some(cursor), "{at}"),
                        (None, []) => {}
                        (Some(tombstone), []) => {
                            let anchor = captured.point_empty(entry, block).unwrap();
                            assert_eq!(tombstone.payload(), [0], "{at}");
                            assert!(anchor.is_some_and(|anchor| tombstone.block <= anchor), "{at}");
                            hidden += 1;
                        }
                        (exact, cursor) => panic!("{at}: exact {exact:?}, cursor {cursor:?}"),
                    }
                }
            }
            let before = *span.start() - 1;
            let applied = Provenance::Applied;
            let (outside, _) = captured.point_row(&short, before, b"short", applied, &mut admit);
            assert!(
                matches!(outside, Err(crate::StoreError::MissingHistory { block }) if block == before)
            );
            let (foreign, _) =
                captured.point_row(&short, *span.end(), b"long", applied, &mut admit);
            assert!(matches!(foreign, Err(crate::StoreError::InvalidPrefix)));
            let only = BTreeSet::from([child.clone()]);
            let asked = crate::import::Requested { entries: Some(only), blocks };
            let narrow = store.history(&head, &[asked], None).unwrap();
            let (omitted, _) = narrow.point_row(&short, *span.end(), b"short", applied, &mut admit);
            assert!(matches!(omitted, Err(crate::StoreError::MissingHistory { .. })));
        }
        assert!(hidden > 0);
    }

    /// Every entry's latest snapshot is the first history point's, at 4092, so a capture of 4095
    /// binds its sources from there; its storage report still covers only the blocks it was asked
    /// for.
    #[test]
    fn all_entry_capture_projects_the_asked_blocks() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
        let head = store.authority_set().head().unwrap().clone();
        let window = 4095..=4095;
        let captured = store
            .history(
                &head,
                &[crate::import::Requested { entries: None, blocks: window.clone() }],
                None,
            )
            .unwrap();
        assert_eq!(*captured.blocks.start(), 4092);
        let projected = captured.projected().unwrap();
        assert_eq!(
            projected.as_slice().first().map(|row| row.at),
            Some(4094),
            "the window's parent"
        );
        assert_eq!(
            captured.rows(&BTreeSet::new(), window.clone(), None).unwrap(),
            store.availability(window).unwrap()
        );
    }
}
