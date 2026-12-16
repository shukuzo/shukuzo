mod merge;
pub(crate) mod point;

use core::fmt;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, Key};
use sp_storage::well_known_keys;

use crate::availability::{self, Provenance, Rows};
use crate::code::declared::reader::Point;
use crate::code::{self, declared};
use crate::file::{Kind, Storage};
use crate::finality::Finalized;
use crate::import::index::identity::Occurrence;
use crate::import::{cursor, index};
use crate::{Store, StoreError, close};

/// Captured availability and the imported files that preserve it.
///
pub struct History {
    core: Arc<crate::store::Core>,
    sources: Arc<crate::store::Committed>,
    chain: Arc<crate::chain::Chain>,
    budget: Option<Arc<shukuzo_core::memory::Budget>>,
    head: Finalized,
    blocks: RangeInclusive<u32>,
    /// The first block the capture was asked for. `blocks` starts at or before it, at the earliest
    /// snapshot a requested entry reads from.
    asked: u32,
    entries: Vec<Entry>,
    origin: Option<close::HistoryStart>,
    /// The blocks through the head whose state the capture's publication keeps
    /// ([`crate::store::Published::states`]): every storage entry is kept at each of them.
    states: Option<RangeInclusive<u32>>,
    /// The imported starting state can precede the first retained write.
    writes: Option<RangeInclusive<u32>>,
    first: Option<u32>,
    rows: parking_lot::Mutex<Option<Arc<Rows>>>,
    body_source: Arc<crate::import::blocks::Blocks>,
    /// Each entry's first file in the publication the capture read; a capture of named entries
    /// reads those alone.
    inventory: availability::selection::Files,
    indices: Indices,
    below_window: Option<Arc<crate::store::Committed>>,
    #[expect(dead_code, reason = "keeps the captured entries charged until history drops")]
    charge: shukuzo_core::memory::Charge,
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
}

/// One block range and its execution metadata in the captured publication.
#[derive(Debug)]
pub struct LookupMetadata {
    /// The inclusive range this declaration types.
    pub blocks: RangeInclusive<u32>,
    /// The identity of the execution metadata, when the store can establish it.
    pub identity: Option<[u8; crate::runtime::DIGEST_BYTES]>,
}

struct Indices {
    runs: Vec<Run>,
    indexed: BTreeMap<Entry, Vec<bool>>,
}

const _: () =
    assert!(size_of::<Run>() == 48, "a pinned run holds only its span and optional code key");

pub(crate) struct Run {
    blocks: RangeInclusive<u32>,
    code: Option<[u8; code::HASH_BYTES]>,
}

impl Indices {
    fn at(&self, block: u32) -> Result<(usize, &Run), StoreError> {
        let at = self.runs.partition_point(|run| *run.blocks.end() < block);
        let run = self
            .runs
            .get(at)
            .filter(|run| run.blocks.contains(&block) && run.code.is_some())
            .ok_or(StoreError::MissingMetadata { block })?;
        Ok((at, run))
    }
}

pub(crate) struct Replay<'capture> {
    entry: &'capture Entry,
    runs: &'capture [Run],
    blocks: RangeInclusive<u32>,
    occurrence: Occurrence,
}

struct Open {
    schema: (RangeInclusive<u32>, Option<index::IndexRun>),
    body: close::changes::BodyRun,
    charge: shukuzo_core::memory::Charge,
}

pub(crate) struct Part<'run> {
    pub wanted: index::Wanted<'run>,
    pub bodies: &'run [close::changes::BodyRun],
    pub cut: bool,
}

/// The declared ranges of a logical index in a captured publication.
pub struct LookupRuns<'capture> {
    ranges: core::iter::Zip<core::slice::Iter<'capture, Run>, core::slice::Iter<'capture, bool>>,
    blocks: RangeInclusive<u32>,
}

impl fmt::Debug for LookupRuns<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupRuns").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

impl Iterator for LookupRuns<'_> {
    type Item = (RangeInclusive<u32>, bool);

    fn next(&mut self) -> Option<Self::Item> {
        for (run, &indexed) in self.ranges.by_ref() {
            if let Some(common) = within(run.blocks.clone(), &self.blocks) {
                return Some((common, indexed));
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

/// The entries one input of a capture reads and the blocks it reads them at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requested {
    /// The entries read.
    pub entries: BTreeSet<Entry>,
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
    for Requested { entries: requested, blocks: range } in inputs {
        availability::nonempty(range)?;
        if *range.start() > head.header().number {
            return Err(StoreError::MissingHistory { block: *range.start() });
        }
        blocks = (*blocks.start()).min(*range.start())
            ..=(*blocks.end()).max((*range.end()).min(head.header().number));
        for entry in requested {
            keep_input(&mut entries, entry, charge)?;
        }
    }
    charge.grow(well_known_keys::CODE.len())?;
    charge.reserve(&mut entries, 1)?;
    entries.push(Entry::Main(Entry::of(well_known_keys::CODE).into_owned()));
    if entries.iter().any(|entry| matches!(entry, Entry::Child(_))) {
        charge.reserve(&mut entries, 1)?;
        entries.push(Entry::Main(
            Entry::of(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned(),
        ));
    }
    entries.sort_unstable();
    entries.dedup();
    if entries.iter().any(|entry| matches!(entry, Entry::Index(_))) {
        // reason: index sources are typed by each block's execution code at its parent state.
        blocks = blocks.start().saturating_sub(1)..=*blocks.end();
    }
    Ok(Selection { blocks, entries })
}

pub(crate) fn capture(
    view: &crate::ReadView,
    head: &Finalized,
    inputs: &[Requested],
    lookups: &[LookupSource],
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<History, StoreError> {
    let Some(Requested { entries: _, blocks: first }) = inputs.first() else {
        return Err(StoreError::InvalidRange);
    };
    let mut charge = crate::import::charge(budget, 0)?;
    let capture = Capture { view, head, budget, lookups };
    let pinned = pin(&capture, inputs, first, &mut charge)?;
    finish(&capture, pinned, charge)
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
    blocks: RangeInclusive<u32>,
    asked: u32,
    sources: Arc<crate::store::Committed>,
    inventory: availability::selection::Files,
    hold: crate::store::Hold,
    origin: Option<close::HistoryStart>,
    indices: Indices,
}

/// Binds the capture's sources from its first block, including earlier runtime inputs.
fn pin(
    capture: &Capture<'_>,
    inputs: &[Requested],
    first: &RangeInclusive<u32>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Pinned, StoreError> {
    let Capture { view, head, budget, lookups: _ } = *capture;
    let store = view.store();
    let published = view.committed();
    let mut selection = select(head, inputs, first, charge)?;
    let end = *selection.blocks.end();
    lookup_inputs(capture, &mut selection, charge)?;
    let mut file_charge = crate::import::charge(budget, 0)?;
    let (mut inventory, mut from, mut physical) = availability::selection::files(
        published,
        &selection.entries,
        &selection.blocks,
        &mut file_charge,
    )?;
    let indices = index_inputs(view, from..=end, &mut selection.entries, charge)?;
    let mut scoped = Vec::new();
    let mut scoped_charge = crate::import::charge(budget, 0)?;
    if !indices.indexed.is_empty() {
        for entry in &selection.entries {
            keep_input(&mut scoped, entry, &mut scoped_charge)?;
        }
        for logical in indices.indexed.keys() {
            let keys = Occurrence::Keys.entry(logical)?;
            keep_input(&mut scoped, &keys, &mut scoped_charge)?;
        }
        drop((inventory, file_charge));
        file_charge = crate::import::charge(budget, 0)?;
        (inventory, from, physical) = availability::selection::files(
            published,
            &scoped,
            &selection.blocks,
            &mut file_charge,
        )?;
    }
    charge.absorb(file_charge);
    let Selection { entries, blocks: requested } = selection;
    let blocks = from..=end;
    let names = if scoped.is_empty() { entries.as_slice() } else { scoped.as_slice() };
    let sources = Arc::new(published.history(
        names,
        &(physical..=end),
        store.chain().blocks_per_file(),
        budget,
    )?);
    let origin = published.history_start(store.chain().blocks_per_file())?;
    Ok(Pinned {
        entries,
        blocks,
        asked: *requested.start(),
        sources,
        inventory,
        hold: crate::store::Hold::Captured(from),
        origin,
        indices,
    })
}

fn lookup_inputs(
    capture: &Capture<'_>,
    selection: &mut Selection,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let Capture { view, head, budget: _, lookups } = *capture;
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
        let mut working = charge.split(0);
        view.visit_runtimes(&blocks, &mut working, |run, _owner| {
            let Ok(outcomes) = run.resolution else { return Ok(true) };
            let entry = match lookup {
                LookupSource::Events(_) => outcomes.event(),
                LookupSource::Signers(_) => outcomes
                    .signer()
                    .map(|_| Entry::Index(shukuzo_core::schema::declaration::account_path())),
            };
            if let Some(entry) = entry {
                keep_input(&mut selection.entries, &entry, charge)?;
            }
            Ok(true)
        })?;
    }
    selection.blocks = first.saturating_sub(1)..=last;
    Ok(())
}

fn index_inputs(
    view: &crate::ReadView,
    blocks: RangeInclusive<u32>,
    entries: &mut Vec<Entry>,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<Indices, StoreError> {
    let mut indices = Indices { runs: Vec::new(), indexed: BTreeMap::new() };
    for entry in entries.iter().filter(|entry| matches!(entry, Entry::Index(_))) {
        let _ = close::changes::slot(&mut indices.indexed, entry, charge)?;
    }
    if indices.indexed.is_empty() {
        return Ok(indices);
    }
    keep_input(entries, &Entry::Extrinsics, charge)?;
    let published = view.committed();
    let mut working = charge.split(0);
    let held = code::history::kept(
        view.store().chain(),
        published,
        &code::parents(&blocks),
        &mut working,
    )?;
    let table = published.read.open_table(declared::DECLARATIONS)?;
    let prepared = published.read.open_table(crate::runtime::PREPARED)?;
    declared::reader::visit(&published.read, &blocks, *blocks.end(), |interval, runtime| {
        let Some(range) = within(interval, &blocks) else { return Ok(true) };
        let mut scratch = working.split(0);
        for (span, kept) in close::changes::split_kept(range, &held, &mut scratch)? {
            let key = match (kept, &runtime) {
                (true, declared::Runtime::Read(hash)) => Some(*hash),
                _ => None,
            };
            let mut point = match key {
                Some(hash) => Some(Point::recorded(
                    &table,
                    &prepared,
                    code::state(*span.start()).0,
                    &hash,
                    working.split(0),
                )?),
                None => None,
            };
            for (entry, flags) in &mut indices.indexed {
                let indexed = inventory(point.as_mut(), entry, entries, charge, &mut scratch)
                    .map_err(|cause| cause.index_sources(&span))?;
                code::history::push(flags, indexed, charge)?;
            }
            code::history::push(&mut indices.runs, Run { blocks: span, code: key }, charge)?;
        }
        Ok(true)
    })?;
    Ok(indices)
}

fn inventory(
    selected: Option<&mut Point<'_>>,
    entry: &Entry,
    entries: &mut Vec<Entry>,
    charge: &mut shukuzo_core::memory::Charge,
    working: &mut shukuzo_core::memory::Charge,
) -> Result<bool, StoreError> {
    let Some(point) = selected else { return Ok(false) };
    let Entry::Index(path) = entry else { return Err(StoreError::InvalidSource) };
    let event = event_entry(point)?;
    let Some(index) = point.index(path, working)? else { return Ok(false) };
    for source in key_entries(&index) {
        keep_input(entries, &source, charge)?;
    }
    if let Some(source) = event {
        keep_input(entries, &source, charge)?;
    }
    Ok(true)
}

fn event_entry(point: &Point<'_>) -> Result<Option<Entry>, StoreError> {
    Ok(point.event_source()?.map(|name| Entry::Main(Key::Prefix(name.prefix))))
}

fn key_entries(index: &declared::Resolved) -> impl Iterator<Item = Entry> {
    index.domain().sources.iter().map(|(name, _)| Entry::Main(Key::Prefix(name.prefix)))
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
    charge: shukuzo_core::memory::Charge,
) -> Result<History, StoreError> {
    let Capture { view, head, budget, lookups: _ } = *capture;
    let store = view.store();
    let published = view.committed();
    let Pinned { entries, blocks, asked, sources, inventory, hold, origin, indices } = pinned;
    let metadata = published.metadata()?;
    let states = published.published.states(head.header().number);
    // reason: the body source lives as long as the capture and owns its hold.
    let mut body_source =
        crate::import::blocks::capture_view(view, head, blocks.clone(), hold, budget)?;
    if entries.binary_search(&Entry::Extrinsics).is_ok() {
        body_source.prepare_bodies()?;
    }
    let first_point = crate::store::metadata_row(metadata, crate::store::FIRST)?;
    // The physical catalogue can still answer the execution state below the public window.
    let below_window = if published.published.first_kept != 0 && !indices.indexed.is_empty() {
        Some(Arc::new(published.lookup_history(*blocks.end(), budget)?))
    } else {
        None
    };
    Ok(History {
        core: Arc::clone(store.core()),
        sources,
        chain: Arc::clone(store.chain()),
        budget: budget.cloned(),
        head: head.clone(),
        blocks,
        asked,
        entries,
        origin,
        states,
        writes: published.published.writes(head.header().number),
        first: first_point,
        rows: parking_lot::Mutex::new(None),
        body_source: Arc::new(body_source),
        inventory,
        indices,
        below_window,
        charge,
    })
}

impl History {
    /// The retained write interval, empty where only a starting state is kept.
    pub fn writes(&self) -> &[RangeInclusive<u32>] {
        self.writes.as_slice()
    }

    pub(crate) fn core(&self) -> &Arc<crate::store::Core> {
        &self.core
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn committed(&self) -> &Arc<crate::store::Committed> {
        &self.sources
    }

    /// Block reads share this capture's logical body availability and revisions.
    pub fn blocks(&self) -> Arc<crate::import::blocks::Blocks> {
        Arc::clone(&self.body_source)
    }

    /// The imported state supplies each value at its own block.
    pub fn starting_state(&self) -> Result<u32, StoreError> {
        self.sources.starting_state()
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
        let seed = self.seed(&entry, &(block..=block), provenance)?;
        Ok(point::Rows::from_seed(
            Arc::clone(&self.core),
            &self.chain.genesis_hash(),
            point::Request {
                entry,
                block,
                prefix,
                limit: point::Limit { rows: max_rows, bytes: max_bytes },
                provenance,
                admit,
            },
            self.body_source.hold(block),
            Arc::new(crate::state::kept::Publication::new(&self.core, Arc::clone(&self.sources))),
            seed,
        ))
    }

    /// One exact raw value, resolved and released within this call.
    pub fn point_row(
        &self,
        entry: &Entry,
        block: u32,
        key: &[u8],
        provenance: Provenance,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> (Result<Option<crate::file::Row>, StoreError>, point::Reads) {
        let checked = (|| {
            let seed = self.seed(entry, &(block..=block), provenance)?;
            if !matches!(entry, Entry::Child(_))
                && !matches!(entry, Entry::Main(wanted) if *wanted == Entry::of(key))
            {
                return Err(StoreError::InvalidPrefix);
            }
            Ok(seed)
        })();
        match checked {
            Ok(seed) => point::exact_in(
                &self.core,
                Arc::clone(&self.sources),
                &self.chain.genesis_hash(),
                entry,
                key,
                block,
                (provenance, seed),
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
        let mut rows = cursor::Rows::try_new(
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

    /// The store's first history point: the first block whose snapshots a typed read starts at.
    pub fn first(&self) -> Option<u32> {
        self.first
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
            match (budget, self.budget.as_ref()) {
                (Some(budget), _) => Some(budget),
                (None, captured) => captured,
            },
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
    ) -> Result<Replay<'_>, StoreError> {
        let Some((index, _)) = self.indices.indexed.get_key_value(entry) else {
            return Err(StoreError::InvalidSource);
        };
        Ok(Replay { entry: index, runs: &self.indices.runs, blocks, occurrence })
    }

    /// At a key change the first block compares both memberships. The next block
    /// needs only the declaration that now holds.
    pub(crate) fn visit_index<F: FnMut(Part<'_>) -> Result<bool, StoreError>>(
        &self,
        replay: Replay<'_>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
        mut visit: F,
    ) -> Result<(), StoreError> {
        let Replay { entry, runs, blocks, occurrence } = replay;
        let keys = occurrence == Occurrence::Keys;
        let from = blocks.start().saturating_sub(u32::from(keys));
        let mut previous: Option<Open> = None;
        for run in runs {
            if *run.blocks.end() < from || run.blocks.start() > blocks.end() {
                continue;
            }
            let mut current = self.open_index(entry, run, occurrence, budget)?;
            let span = if let Some(older) = previous.take() {
                let _previous_guard = older.charge;
                let pair = [older.schema, current.schema];
                let cut = index::domain::cuts(pair[0].1.as_ref(), pair[1].1.as_ref());
                let block = *run.blocks.start();
                let wanted = index::Wanted::new(entry, &pair, block..=block, occurrence);
                if !visit(Part { wanted, bodies: &[], cut })? {
                    break;
                }
                let [_, newer] = pair;
                current.schema = newer;
                block.checked_add(1).and_then(|next| within(next..=*run.blocks.end(), &blocks))
            } else {
                within(run.blocks.clone(), &blocks)
            };
            if let Some(span) = span {
                let wanted = index::Wanted::new(
                    entry,
                    core::slice::from_ref(&current.schema),
                    span,
                    occurrence,
                );
                if !visit(Part {
                    wanted,
                    bodies: core::slice::from_ref(&current.body),
                    cut: false,
                })? {
                    break;
                }
            }
            if keys {
                previous = Some(current);
            }
        }
        Ok(())
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn stream_index(
        &self,
        replay: Replay<'_>,
        publication: &Arc<crate::store::Committed>,
        batch_rows: usize,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
        active: Option<&dyn Fn() -> bool>,
        emit: &mut dyn FnMut(
            Vec<crate::file::Row>,
            shukuzo_core::memory::Charge,
        ) -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        self.visit_index(replay, budget, |part| {
            let mut more = true;
            self.stream_part(
                part,
                publication,
                batch_rows,
                budget,
                active,
                &mut |rows, charge| {
                    more = emit(rows, charge)?;
                    Ok(more)
                },
            )?;
            Ok(more)
        })
    }

    pub(crate) fn stream_part(
        &self,
        part: Part<'_>,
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
            return Err(StoreError::MissingHistory { block: *part.wanted.blocks().start() });
        };
        index::stream::rows(
            &self.core,
            Some(publication),
            &self.chain,
            &[part.wanted],
            part.bodies,
            first,
            budget,
            batch_rows,
            active,
            &mut index::stream::rows_sink(emit),
        )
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
        let rows = if matches!(entry, Entry::Extrinsics) {
            self.body_rows(through, budget)?
        } else {
            availability::require_kept(self.states.as_slice(), &through)?;
            let mut working = crate::import::charge(budget, 0)?;
            let requested = availability::entries([entry], &mut working)?;
            let rows = self.select(&requested, through, &requested, budget)?;
            if !matches!(entry, Entry::Index(_)) {
                availability::require(&rows, &requested)?;
            }
            rows
        };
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
        let mut charge = crate::import::charge(self.budget.as_ref(), 0)?;
        let runs = declared::reader::identities(store.chain(), published, &blocks, &mut charge)?;
        let mut metadata = Vec::new();
        charge.reserve(&mut metadata, runs.len())?;
        metadata.extend(
            runs.into_iter().map(|(range, identity)| LookupMetadata { blocks: range, identity }),
        );
        Ok((metadata, charge))
    }

    pub(crate) fn lookup_names(
        &self,
        entry: &Entry,
        block: u32,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<(RangeInclusive<u32>, declared::Resolved), StoreError> {
        let (at, run) = self.indices.at(block)?;
        if self.indices.indexed.get(entry).and_then(|flags| flags.get(at)) != Some(&true) {
            return Err(StoreError::MissingMetadata { block });
        }
        let (index, _) = self.declaration(entry, run, charge)?;
        Ok((run.blocks.clone(), index))
    }

    /// A lookup run's range and whether the type is indexed there, in block order.
    pub fn lookup_runs(&self, entry: &Entry, blocks: RangeInclusive<u32>) -> LookupRuns<'_> {
        let indexed = self.indices.indexed.get(entry).map(Vec::as_slice).unwrap_or(&[]);
        // reason: an uncaptured entry has no flags, a captured one has one per run.
        let ranges = self.indices.runs.iter().zip(indexed);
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
        if !matches!(entry, Entry::Index(_)) {
            return Err(StoreError::InvalidSource);
        }
        let mut scratch = charge.split(0);
        if occurrence == Occurrence::Signers {
            let (_, run) = self.indices.at(block)?;
            if block == 0
                || !self.read_run(run, &mut scratch, |point, owner| {
                    Ok(point.signer(owner)?.is_some())
                })?
            {
                return Err(StoreError::MissingMetadata { block });
            }
            let domain = index::domain::TypeDomain::account(charge)?;
            return index::LookupEncoding::try_new(&domain, None, charge);
        }
        let flags = self.indices.indexed.get(entry).ok_or(StoreError::UnknownIndex { block })?;
        let (at, run) = self.indices.at(block)?;
        if flags.get(at) != Some(&true) {
            return Err(StoreError::MissingMetadata { block });
        }
        let (declared, event) = self.declaration(entry, run, &mut scratch)?;
        if occurrence == Occurrence::Events && event.is_none() {
            return Err(StoreError::UnsupportedMetadata);
        }
        let current = index::domain::TypeDomain::try_new(&declared, charge)?;
        let predecessor = if occurrence == Occurrence::Keys
            && block == *run.blocks.start()
            && let Some(previous) = at.checked_sub(1)
            && flags.get(previous) == Some(&true)
            && let Some(prior) = self.indices.runs.get(previous)
            && prior.blocks.end().checked_add(1) == Some(block)
        {
            let (older, _) = self.declaration(entry, prior, &mut scratch)?;
            Some(index::domain::TypeDomain::try_new(&older, charge)?)
        } else {
            None
        };
        index::LookupEncoding::try_new(&current, predecessor.as_ref(), charge)
    }

    /// Checks that the lookup's logical type and bounds are in this capture.
    pub(crate) fn lookup_bounds(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
    ) -> Result<(), StoreError> {
        availability::requested(blocks, &self.head)?;
        let selected = self.entries.binary_search(entry).is_ok();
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
    ) -> Result<&[Run], StoreError> {
        let start = *blocks.start();
        if occurrence == Occurrence::Keys
            && start != 0
            && self.first.map(keys_after).is_none_or(|from| start < from)
        {
            return Err(StoreError::MissingParentState { block: start });
        }
        let mut charge = crate::import::charge(budget, 0)?;
        declared::reader::require(
            store.chain(),
            self.lookup_publication(start),
            blocks,
            &mut charge,
        )?;
        if !self.indices.indexed.contains_key(entry) {
            return Err(StoreError::UnknownIndex { block: start });
        }
        if occurrence == Occurrence::Keys && start > 0 {
            let parent = start - 1;
            if !self.lookup_runs(entry, parent..=parent).any(|(_, declared)| declared) {
                self.require_lookup_parent(store, start, parent, budget)?;
            }
        }
        for (span, indexed) in self.lookup_runs(entry, blocks.clone()) {
            if !indexed {
                return Err(StoreError::UnknownIndex { block: *span.start() });
            }
        }
        Ok(&self.indices.runs)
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
        if occurrence == Occurrence::Signers {
            let bodies = (*blocks.start()).max(1)..=*blocks.end();
            if !bodies.is_empty() {
                let requested = availability::entries([&Entry::Extrinsics], &mut working)?;
                availability::require(
                    &self.select(&requested, bodies, &requested, budget)?,
                    &requested,
                )?;
            }
            return Ok(());
        }
        for run in sources {
            let Some(span) = within(run.blocks.clone(), blocks) else { continue };
            let mut owner = working.split(0);
            let (index, event) = self.declaration(entry, run, &mut owner)?;
            let keys = key_entries(&index).filter(|_| occurrence == Occurrence::Keys);
            for source in keys.chain(event.filter(|_| occurrence == Occurrence::Events)) {
                if availability::selection::filed_covers(
                    &self.chain.genesis_hash(),
                    &self.sources.published,
                    &source,
                    &span,
                )? {
                    continue;
                }
                let requested = availability::entries([&source], &mut owner)?;
                availability::require(
                    &self.select(&requested, span.clone(), &requested, budget)?,
                    &requested,
                )?;
            }
        }
        Ok(())
    }

    /// Availability rows of `blocks` for `requested` in this publication.
    pub fn rows(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        availability::requested(&blocks, &self.head)?;
        let budget = match (budget, self.budget.as_ref()) {
            (Some(budget), _) => Some(budget),
            (None, captured) => captured,
        };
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
        let budget = match (budget, self.budget.as_ref()) {
            (Some(budget), _) => Some(budget),
            (None, captured) => captured,
        };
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
            return self
                .held(entry, &blocks, Provenance::Applied)
                .map(|part| part.map(|part| part.blocks))
                .collect();
        }
        let held = (*blocks.start()).max(*self.blocks.start())..=*blocks.end();
        if held.is_empty() {
            return Ok(Vec::new());
        }
        let requested = BTreeSet::from([Entry::Extrinsics]);
        let rows = self.windowed(&requested, held.clone(), &requested, self.budget.as_ref())?;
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

    /// Projects storage availability once over the blocks the capture was asked for, using only
    /// the immutable sources bound at capture.
    fn projected(&self) -> Result<Arc<Rows>, StoreError> {
        let mut cached = self.rows.lock();
        if let Some(rows) = cached.as_ref() {
            return Ok(Arc::clone(rows));
        }
        let mut working = crate::import::charge(self.budget.as_ref(), 0)?;
        let requested = availability::entries(&self.entries, &mut working)?;
        let rows = Arc::new(self.project(
            &requested,
            &(self.asked..=*self.blocks.end()),
            self.budget.as_ref(),
        )?);
        *cached = Some(Arc::clone(&rows));
        Ok(rows)
    }

    fn project(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        availability::selection::project(
            &self.core,
            &self.sources,
            blocks,
            self.states.as_slice(),
            requested,
            (self.head.header().number, self.origin),
            budget,
        )
    }

    fn open_index(
        &self,
        entry: &Entry,
        run: &Run,
        occurrence: Occurrence,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Open, StoreError> {
        let mut charge = crate::import::charge(budget, 0)?;
        let mut schema = None;
        let mut signer = None;
        if run.code.is_some() {
            self.read_run(run, &mut charge, |point, owner| {
                if occurrence == Occurrence::Signers {
                    signer = point.signer(owner)?;
                } else {
                    let mut scratch = owner.split(0);
                    let selected = availability::entries([entry], &mut scratch)?;
                    schema = index::schemas(point, Some(&selected), owner)
                        .map_err(|cause| cause.index_sources(&run.blocks))?
                        .remove(entry);
                }
                Ok(())
            })?;
        }
        Ok(Open {
            schema: (run.blocks.clone(), schema),
            body: close::changes::BodyRun {
                blocks: (*run.blocks.start()).max(1)..=*run.blocks.end(),
                signer,
            },
            charge,
        })
    }

    fn read_run<
        T,
        F: FnOnce(&mut Point<'_>, &mut shukuzo_core::memory::Charge) -> Result<T, StoreError>,
    >(
        &self,
        run: &Run,
        charge: &mut shukuzo_core::memory::Charge,
        read: F,
    ) -> Result<T, StoreError> {
        let Run { blocks: range, code: key } = run;
        let block = *range.start();
        let hash = key.ok_or(StoreError::MissingMetadata { block })?;
        let table = self.sources.read.open_table(declared::DECLARATIONS)?;
        let prepared = self.sources.read.open_table(crate::runtime::PREPARED)?;
        let mut point =
            Point::recorded(&table, &prepared, code::state(block).0, &hash, charge.split(0))?;
        read(&mut point, charge)
    }

    fn declaration(
        &self,
        entry: &Entry,
        run: &Run,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<(declared::Resolved, Option<Entry>), StoreError> {
        let Entry::Index(path) = entry else { return Err(StoreError::InvalidSource) };
        self.read_run(run, charge, |point, charge| {
            let index = point.index(path, charge)?.ok_or(StoreError::RecordMismatch)?;
            let event =
                event_entry(point)?.filter(|source| !key_entries(&index).any(|key| key == *source));
            Ok((index, event))
        })
        .map_err(|cause| cause.index_sources(&run.blocks))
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

    fn file_blocks(&self, blocks: &RangeInclusive<u32>) -> Result<RangeInclusive<u32>, StoreError> {
        availability::nonempty(blocks)?;
        let through = *blocks.start()..=(*blocks.end()).min(self.head.header().number);
        if through.is_empty() {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        Ok(through)
    }

    fn require_lookup_parent(
        &self,
        store: &Store,
        start: u32,
        parent: u32,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        let mut charge = crate::import::charge(budget, 0)?;
        declared::reader::require(
            store.chain(),
            self.lookup_publication(start),
            &(parent..=parent),
            &mut charge,
        )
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
        let base = facts.complete;
        let previous = blocks
            .start()
            .checked_sub(1)
            .filter(|before| base.is_none_or(|base| base <= *before))
            .and_then(|before| {
                crate::state::kept::holding::source(facts, catalogue, entry, before)
                    .snapshot()
                    .filter(|snapshot| snapshot.key.1 >= lower)
            });
        let selected = match previous {
            Some(snapshot) => Some(snapshot),
            None => exact_snapshot(catalogue, entry, *blocks.start()),
        };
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
        let mut working = crate::import::charge(budget, well_known_keys::CODE.len())?;
        let code = Entry::Main(Entry::of(well_known_keys::CODE).into_owned());
        let selected = availability::entries([&code], &mut working)?;
        availability::require(
            &self.select(&selected, code::parents(blocks), &selected, budget)?,
            &selected,
        )?;
        let start = *blocks.start();
        let Some(flags) = self.indices.indexed.get(entry) else {
            return Err(StoreError::UnknownIndex { block: start });
        };
        let changes = Kind::Storage(Storage::Changes(physical.clone()));
        let mut missing: Option<u32> = None;
        // reason: the capture records one flag per entry for each run.
        for (run, &indexed) in self.indices.runs.iter().zip(flags) {
            let Some(span) = within(run.blocks.clone(), blocks) else { continue };
            if !indexed {
                return Err(StoreError::UnknownIndex { block: *span.start() });
            }
            let mut owner = working.split(0);
            let (index, _) = self.declaration(entry, run, &mut owner)?;
            for source in key_entries(&index) {
                let found =
                    self.first_missing(&source, span.clone(), &changes, catalogue, budget)?;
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

    fn held<'view>(
        &'view self,
        entry: &'view Entry,
        blocks: &'view RangeInclusive<u32>,
        provenance: Provenance,
    ) -> impl Iterator<Item = Result<availability::selection::Part, StoreError>> {
        availability::selection::held(
            &self.chain,
            &self.sources.published,
            self.states.as_slice(),
            self.origin,
            entry,
            blocks,
            provenance,
        )
    }

    /// Refuses `blocks` unless the capture keeps `entry` at each of them ([`Self::kept`]) and, for
    /// bodies, a read serves the first of them ([`Self::kept_from`]).
    fn kept_at(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<(), StoreError> {
        if matches!(entry, Entry::Extrinsics) {
            return self.body_rows(blocks.clone(), budget).map(drop);
        }
        self.seed(entry, blocks, Provenance::Applied).map(drop)
    }

    fn seed(
        &self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        provenance: Provenance,
    ) -> Result<point::Seed, StoreError> {
        availability::requested(blocks, &self.head)?;
        let beyond = *blocks.start() < *self.blocks.start() || *blocks.end() > *self.blocks.end();
        let outside = beyond || self.entries.binary_search(entry).is_err();
        if outside {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        let first = self.held(entry, blocks, provenance).next().transpose()?;
        Ok(availability::selection::require(first, blocks)?.seed)
    }

    fn body_rows(
        &self,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    ) -> Result<Rows, StoreError> {
        self.kept_from(*blocks.start())?;
        let requested = BTreeSet::from([Entry::Extrinsics]);
        let rows = self.windowed(&requested, blocks, &requested, budget)?;
        availability::require(&rows, &requested)?;
        Ok(rows)
    }

    /// Availability rows of `blocks` reporting `entries` from their respective floors.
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
            self.states.as_ref(),
            self.body_source.body_floor(),
            through,
        )?;
        Ok(rows)
    }

    /// The entries `rows` reports: the requested ones and those the captured files keep by the
    /// range's end.
    fn reported(
        &self,
        requested: &BTreeSet<Entry>,
        blocks: &RangeInclusive<u32>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<BTreeSet<Entry>, StoreError> {
        let mut entries = availability::entries(requested, charge)?;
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
            if *first <= end && self.entries.binary_search(entry).is_ok() {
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
        let unselected = requested.iter().any(|entry| self.entries.binary_search(entry).is_err());
        if *blocks.start() < *self.blocks.start()
            || *blocks.end() > *self.blocks.end()
            || unselected
        {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        if entries.len() == 1 && entries == requested {
            // Each Index prerequisite is scoped to its declaration's own range.
            return self.project(requested, &blocks, budget);
        }
        if *blocks.start() < self.asked {
            return Err(StoreError::MissingHistory { block: *blocks.start() });
        }
        // reason: the projection starts at `asked`.
        let projected = self.projected()?;
        let first = projected.as_slice().partition_point(|row| row.at <= *blocks.start()) - 1;
        let tail =
            projected.as_slice().get(first..).expect("a partition point is at most the length");
        let mut rows = Rows::try_new(budget)?;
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
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use shukuzo_core::memory::Budget;
    use shukuzo_core::merkle::Entry;

    use crate::availability::Provenance;
    use crate::file::{self, Kind, Storage};
    use crate::import::Occurrence;

    #[test]
    fn signer_encoding_needs_the_envelope_without_an_account_index() {
        let code = crate::import::tests::kept::runtime_for(false, &[]);
        let (_directory, store, _) =
            crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
        let head = store.authority_set().head().unwrap().clone();
        let entry = crate::close::tests::kept_account_index();
        let capture = |input| {
            let request =
                crate::import::Requested { entries: BTreeSet::from([input]), blocks: 4094..=4094 };
            store.history(&head, &[request], None).unwrap()
        };
        let mut charge = shukuzo_core::memory::Charge::default();
        let history = capture(entry.clone());
        assert_eq!(history.lookup_runs(&entry, 4094..=4094).next(), Some((4094..=4094, false)));
        let _ = history.lookup_encoding(&entry, Occurrence::Signers, 4094, &mut charge).unwrap();
        assert!(matches!(
            capture(Entry::Extrinsics).lookup_encoding(
                &entry,
                Occurrence::Signers,
                4094,
                &mut charge
            ),
            Err(crate::StoreError::MissingMetadata { block: 4094 })
        ));
    }

    #[test]
    fn key_membership_holds_both_runs_only_at_the_crossing() {
        let padded = crate::import::tests::kept::runtime_with_padding();
        let (_directory, store, _key) = crate::import::tests::kept::history([
            crate::import::tests::kept::runtime(false),
            padded.clone(),
            padded.clone(),
            padded,
        ]);
        let head = store.authority_set().head().unwrap().clone();
        let entry = crate::close::tests::kept_account_index();
        let blocks = 4093..=4095;
        let request = crate::import::Requested {
            entries: BTreeSet::from([entry.clone()]),
            blocks: blocks.clone(),
        };
        let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
        let history = store.history(&head, &[request], Some(&budget)).unwrap();
        let replay = history.wanted(&entry, blocks, Occurrence::Keys).unwrap();
        let before = budget.remaining();
        let mut held = Vec::new();
        history
            .visit_index(replay, Some(&budget), |part| {
                held.push((part.wanted.blocks().clone(), before - budget.remaining()));
                Ok(true)
            })
            .unwrap();
        let one = held[0].1;
        assert!(one > 0);
        assert_eq!(held, [(4093..=4093, one), (4094..=4094, 2 * one), (4095..=4095, one)]);
        assert_eq!(budget.remaining(), before);
    }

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
                    entries: BTreeSet::from([Entry::Extrinsics]),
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

    /// The last key of the child is deleted after its snapshot. Its rows still answer every
    /// point, including the two blocks where the child holds no value.
    #[test]
    fn windowed_absence_is_the_whole_span_answer_within_the_window() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
        let head = store.authority_set().head().unwrap().clone();
        let child = Entry::Child(b"kept".as_slice().into());
        let never = Entry::Child(b"never".as_slice().into());
        let code = Entry::Main(Entry::of(sp_core::storage::well_known_keys::CODE).into_owned());
        let entries = BTreeSet::from([child.clone(), never.clone(), code.clone()]);
        let blocks = 4092..=4095;
        let requested =
            crate::import::Requested { entries: entries.clone(), blocks: blocks.clone() };
        let captured = store.history(&head, &[requested], None).unwrap();
        for start in blocks.clone() {
            for end in start..=*blocks.end() {
                let rows = captured.rows(&entries, start..=end, None).unwrap();
                crate::availability::require(&rows, &entries).unwrap();
                for row in &rows {
                    assert!(row.absent.contains(&never));
                    assert!(!row.absent.contains(&code));
                    // The latest snapshot is nonempty. The point read applies the later deletion.
                    assert!(!row.absent.contains(&child));
                }
            }
        }
        let mut admit = shukuzo_core::memory::Charge::default();
        let expected = [Some(vec![0; 64]), Some(vec![1; 64]), None, None];
        for (block, expected) in blocks.zip(expected) {
            let (row, _) =
                captured.point_row(&child, block, b"key", Provenance::Applied, &mut admit);
            let value = row.unwrap().unwrap().into_stored().unwrap();
            assert_eq!(value.map(|value| value.bytes), expected, "child at {block}");
        }
    }

    /// Exact and prefix reads return the same versions, including deletion rows, before and
    /// after draining. Keys outside the capture or entry are refused.
    #[test]
    fn an_exact_read_takes_the_baseline_and_reads_no_empty_ranges() {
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
        for drained in [false, true] {
            while drained && {
                let status = crate::metrics::Status::capture(&store);
                status.info.finalized_number > status.drained
            } {
                crate::store::tests::drain(&store);
            }
            let head = store.authority_set().head().unwrap().clone();
            let blocks = recovery.headers[1].number..=head.header().number;
            let both = BTreeSet::from([short.clone(), child.clone()]);
            let asked = crate::import::Requested { entries: both, blocks: blocks.clone() };
            let captured = store.history(&head, &[asked], None).unwrap();
            let span = captured.blocks.clone();
            assert_eq!(captured.sources.published.drained() >= *span.end(), drained);
            for (entry, key) in [(&short, b"short".as_slice()), (&child, b"key".as_slice())] {
                for (provenance, block) in [Provenance::Applied, Provenance::Reported]
                    .into_iter()
                    .flat_map(|provenance| span.clone().map(move |block| (provenance, block)))
                {
                    let at = format!("{entry:?} at {block}, {provenance:?}, drained {drained}");
                    let (exact, _) = captured.point_row(entry, block, key, provenance, &mut admit);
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
                    let exact = exact.unwrap();
                    assert_eq!(exact.as_slice(), cursor.as_slice(), "{at}");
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
            let asked = crate::import::Requested { entries: only, blocks };
            let narrow = store.history(&head, &[asked], None).unwrap();
            let (omitted, _) = narrow.point_row(&short, *span.end(), b"short", applied, &mut admit);
            assert!(matches!(omitted, Err(crate::StoreError::MissingHistory { block: _ })));
        }
    }

    /// Every entry's latest snapshot is the first history point's, at 4092, so a capture of every
    /// entry kept at 4095 binds its sources from there; its storage report still covers only the blocks it was asked
    /// for.
    #[test]
    fn capture_projects_the_asked_blocks() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history(core::array::from_fn(|_| code.clone()));
        let head = store.authority_set().head().unwrap().clone();
        let window = 4095..=4095;
        let entries: BTreeSet<Entry> = store
            .availability(window.clone(), head.header().number)
            .unwrap()
            .iter()
            .flat_map(|row| row.available.iter().chain(row.absent.iter()))
            .cloned()
            .collect();
        let captured = store
            .history(
                &head,
                &[crate::import::Requested { entries: entries.clone(), blocks: window.clone() }],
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
            captured.rows(&entries, window.clone(), None).unwrap(),
            store.availability(window, head.header().number).unwrap()
        );
    }
}
