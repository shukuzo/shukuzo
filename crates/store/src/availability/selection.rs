//! Availability boundaries derived from the files and writes one read captured.

use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::merkle::Entry;
use shukuzo_kernel::blocks;

use crate::StoreError;
use crate::availability::{self, Provenance, Rows};
use crate::file::{Kind, Storage};
use crate::import::Occurrence;
use crate::import::history::point::Seed;
use crate::state::kept;
use crate::store::{Committed, Core, FileCatalogue, Published};
use shukuzo_core::memory::{Budget, Charge};

/// The first file of each entry a statement names.
pub(crate) type Files = Vec<(Entry, u32)>;

/// Finds the requested entries' first files and the earliest predecessor the read needs.
pub(crate) fn files(
    published: &Committed,
    requested: &[Entry],
    blocks: &RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<(Files, u32, u32), StoreError> {
    let (from, through) = (*blocks.start(), *blocks.end());
    let catalogue = published.public_catalogue();
    let mut firsts = Vec::new();
    let mut start = from;
    let seed = Seed::at(&published.published, from, Provenance::Reported);
    let mut physical = seed;
    for entry in requested {
        first_file(&catalogue, entry, through, &mut firsts, charge)?;
        // Without a snapshot the capture needs the import inventory and every later
        // change, even if another entry has a newer snapshot.
        if !matches!(entry, Entry::Main(_) | Entry::Child(_)) {
            continue;
        }
        let facts = &published.published;
        let anchor = kept::bounded(facts, catalogue.latest(entry, from), from);
        let Some(at) = anchor.boundary() else { continue };
        start = start.min(at);
        // Keep an older write seed without widening the statement's visible range.
        if seed < at
            && let Some(previous) =
                kept::bounded(facts, catalogue.latest(entry, seed), seed).boundary()
        {
            physical = physical.min(previous);
        }
    }
    Ok((firsts, start, physical.min(start)))
}

fn first_file(
    catalogue: &FileCatalogue<'_>,
    entry: &Entry,
    through: u32,
    firsts: &mut Files,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    let mut first = None::<u32>;
    for kind in [Storage::Changes(entry.clone()), Storage::Snapshot(entry.clone())] {
        let kind = Kind::Storage(kind);
        if let Some(((_, at), _)) = catalogue.first_visible(&kind, ..=through) {
            first = Some(first.unwrap_or(*at).min(*at));
        }
    }
    if let Some(first) = first {
        if firsts.len() == firsts.capacity() {
            charge.reserve(firsts, firsts.len().max(2))?;
        }
        charge.grow(availability::entry_bytes(entry)?)?;
        firsts.push((entry.clone(), first));
    }
    Ok(())
}

/// A contiguous part of one recorded component and the state its reads start from.
pub(crate) struct Part {
    pub blocks: RangeInclusive<u32>,
    pub seed: Seed,
    pub first: u32,
}

struct Input<'view> {
    chain: sp_core::H256,
    facts: &'view Published,
    entry: &'view Entry,
    open: Option<u32>,
}

impl Input<'_> {
    fn anchors(
        &self,
        published: &Committed,
        states: &[RangeInclusive<u32>],
        blocks: &RangeInclusive<u32>,
        held: &mut Ranges,
        empty: &mut Ranges,
        working: &mut Charge,
    ) -> Result<u32, StoreError> {
        let start = *blocks.start();
        let child = matches!(self.entry, Entry::Child(_));
        let mut floor = if contains(states, start) {
            start
        } else {
            kept::floor(&self.facts.catalogue, self.entry, start)
        };
        for state in states {
            let Some(part) = self.component(state, blocks, Provenance::Applied)? else { continue };
            let last = *part.blocks.end();
            if child {
                append(held, part.blocks.clone(), working)?;
            } else if let Some(at) = self.open.filter(|at| *at <= last) {
                append(held, at.max(*part.blocks.start())..=last, working)?;
            }
            match part.seed {
                Seed::Empty(base) => {
                    // Adjacent held ranges can meet before validation reaches the warp state.
                    let from = base.max(*state.start());
                    floor = floor.min(from);
                    if !child {
                        append(held, from..=from, working)?;
                    }
                    let through = empty_through(published, self.entry, base, last)?;
                    if through >= from {
                        append(empty, from..=through, working)?;
                    }
                }
                Seed::Snapshot(at) => floor = floor.min(at),
                Seed::Flat | Seed::Unbounded => {}
            }
        }
        Ok(floor)
    }

    fn component(
        &self,
        state: &RangeInclusive<u32>,
        blocks: &RangeInclusive<u32>,
        provenance: Provenance,
    ) -> Result<Option<Part>, StoreError> {
        let lower = *state.start();
        let first = lower.max(*blocks.start());
        let end = (*state.end()).min(*blocks.end());
        if first > end {
            return Ok(None);
        }
        if matches!(self.entry, Entry::Index(_)) {
            return Ok(Some(Part { blocks: first..=end, seed: Seed::Unbounded, first: lower }));
        }
        let at = Seed::at(self.facts, first, provenance);
        if let Some(seed) = self.seed(lower, at)? {
            return Ok(Some(Part { blocks: first..=end, seed, first: lower }));
        }
        // A newer snapshot can seed only the suffix starting there. It cannot name
        // the write which produced the value at an earlier point.
        if at < first {
            return Ok(None);
        }
        let snapshots = Kind::Storage(Storage::Snapshot(self.entry.clone()));
        let next = self.facts.catalogue.range(&snapshots, first..=end).next();
        if let Some(((_, start), _)) = next {
            return Ok(Some(Part {
                blocks: *start..=end,
                seed: Seed::Snapshot(*start),
                first: lower,
            }));
        }
        // The closing frontier itself is still closed. Only its successors have
        // open writes and a flat base of their own.
        if let Some(open) = self.open.and_then(|frontier| frontier.checked_add(1)) {
            let start = first.max(open).max(self.facts.drained());
            if start <= end {
                return Ok(Some(Part { blocks: start..=end, seed: Seed::Flat, first: lower }));
            }
        }
        Ok(None)
    }

    fn seed(&self, first: u32, at: u32) -> Result<Option<Seed>, StoreError> {
        let seed = Seed::files(self.facts, self.entry, at);
        let admitted = match seed {
            Seed::Snapshot(_) | Seed::Flat => true,
            Seed::Empty(base) => {
                let pruned = first != 0 && first == self.facts.first_kept;
                pruned
                    || self.open.is_some_and(|open| open <= first)
                    || crate::inventory::excluded_at_start(
                        &self.chain,
                        &self.facts.catalogue,
                        self.entry,
                        base,
                    )?
            }
            Seed::Unbounded => false,
        };
        Ok(if admitted { Some(seed) } else { None })
    }
}

/// The part of each recorded state component that has a base for this entry.
pub(crate) fn held<'view>(
    chain: &crate::chain::Chain,
    facts: &'view Published,
    states: &'view [RangeInclusive<u32>],
    origin: Option<crate::close::HistoryStart>,
    entry: &'view Entry,
    blocks: &'view RangeInclusive<u32>,
    provenance: Provenance,
) -> impl Iterator<Item = Result<Part, StoreError>> + use<'view> {
    let input = Input {
        chain: chain.genesis_hash(),
        facts,
        entry,
        open: origin.map(crate::close::HistoryStart::flat),
    };
    states.iter().filter_map(move |state| input.component(state, blocks, provenance).transpose())
}

pub(crate) fn require(
    first: Option<Part>,
    blocks: &RangeInclusive<u32>,
) -> Result<Part, StoreError> {
    let part = first.ok_or(StoreError::MissingHistory { block: *blocks.start() })?;
    availability::require_kept(core::slice::from_ref(&part.blocks), blocks)?;
    Ok(part)
}

/// Only a snapshot newer than the requested version needs an earlier file.
pub(crate) fn point(
    sources: &availability::Sources,
    provenance: Provenance,
) -> Result<Seed, StoreError> {
    let facts = &sources.published.published;
    let block = *sources.part.blocks.start();
    let at = Seed::at(facts, block, provenance);
    if let Seed::Snapshot(snapshot) = sources.part.seed
        && snapshot > at
    {
        let open = sources.published.history_start(sources.core.chain.blocks_per_file())?;
        let input = Input {
            chain: sources.chain,
            facts,
            entry: &sources.entry,
            open: open.map(crate::close::HistoryStart::flat),
        };
        return input.seed(sources.part.first, at)?.ok_or(StoreError::MissingHistory { block });
    }
    Ok(sources.part.seed)
}

/// Projects the capture's recorded components. Its sliced catalogue can omit older
/// code snapshots and cannot reconstruct the component starts.
pub(crate) fn project(
    core: &Arc<Core>,
    published: &Arc<Committed>,
    blocks: &RangeInclusive<u32>,
    states: &[RangeInclusive<u32>],
    requested: &BTreeSet<Entry>,
    horizon: (u32, Option<crate::close::HistoryStart>),
    budget: Option<&Arc<Budget>>,
) -> Result<Rows, StoreError> {
    let mut working = crate::import::charge(budget, 0)?;
    let facts = &published.published;
    let (start, end) = (*blocks.start(), *blocks.end());
    let (head, origin) = horizon;
    let through = end.min(head);
    let open = origin.map(|origin| origin.flat()..=through);
    let mut projected = BTreeMap::new();
    let mut points = BTreeSet::from([start]);
    for entry in requested {
        let windows = windows(core, published, entry, blocks, states, open.as_ref(), &mut working)?;
        for range in windows.held.iter().chain(&windows.empty) {
            boundary(&mut points, range, blocks, &mut working)?;
        }
        working.grow(availability::tree_bytes::<(&Entry, Windows)>(1)?)?;
        let _ = projected.insert(entry, windows);
    }
    let mut rows = Rows::new(budget)?;
    for at in points {
        let mut available_charge = crate::import::charge(budget, 0)?;
        let mut absent_charge = crate::import::charge(budget, 0)?;
        let available = availability::entries(
            projected
                .iter()
                .filter(|(_, windows)| contains(&windows.held, at))
                .map(|(entry, _)| *entry),
            &mut available_charge,
        )?;
        let absent = availability::entries(
            projected
                .iter()
                .filter(|(entry, windows)| {
                    contains(&windows.empty, at) && available.contains(*entry)
                })
                .map(|(entry, _)| *entry),
            &mut absent_charge,
        )?;
        rows.push(at, available, absent, available_charge, absent_charge)?;
    }
    let tables = crate::finality::HeaderTables { blocks: published.blocks()?, published: facts };
    super::add_closed_bodies(&mut rows, tables, through, blocks, requested)?;
    super::bound(&mut rows, facts, end)?;
    Ok(rows)
}

type Ranges = Vec<RangeInclusive<u32>>;

struct Windows {
    held: Ranges,
    empty: Ranges,
}

/// An index is held exactly over the blocks of its own files.
fn index_windows(
    facts: &Published,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    working: &mut Charge,
) -> Result<Windows, StoreError> {
    let keys = Occurrence::Keys.entry(entry)?;
    let mut held = Vec::new();
    for storage in [Storage::Snapshot(keys.clone()), Storage::Changes(keys)] {
        for range in super::filed_ranges(&facts.catalogue, storage, blocks) {
            append(&mut held, range, working)?;
        }
    }
    crate::prune::coalesce(&mut held);
    Ok(Windows { held, empty: Vec::new() })
}

fn windows(
    core: &Arc<Core>,
    published: &Arc<Committed>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    states: &[RangeInclusive<u32>],
    open: Option<&RangeInclusive<u32>>,
    working: &mut Charge,
) -> Result<Windows, StoreError> {
    let end = *blocks.end();
    let facts = &published.published;
    let mut held = Vec::new();
    match entry {
        Entry::Extrinsics => return Ok(Windows { held, empty: Vec::new() }),
        Entry::Index(_) => return index_windows(facts, entry, blocks, working),
        Entry::Main(_) | Entry::Child(_) => {}
    }
    let mut empty = Vec::new();
    let chain = core.chain.genesis_hash();
    let child = matches!(entry, Entry::Child(_));
    let input = Input { chain, facts, entry, open: open.map(|range| *range.start()) };
    let floor = input.anchors(published, states, blocks, &mut held, &mut empty, working)?;
    let span = floor..=end;
    let mut partial = Vec::new();
    let snapshots = Kind::Storage(Storage::Snapshot(entry.clone()));
    for ((_, at), snapshot) in facts.catalogue.overlapping(&snapshots, &span) {
        let state = states.iter().find(|state| state.contains(at));
        if !child {
            append(&mut held, *at..=*at, working)?;
        } else if state.is_none() {
            append(&mut partial, *at..=*at, working)?;
        }
        if snapshot.record().writes.count(entry) == 0 {
            let last = state.map(|range| *range.end()).unwrap_or(*at).min(end);
            let through = empty_through(published, entry, *at, last)?;
            append(&mut empty, *at..=through, working)?;
        }
    }
    // A partial child source can extend only up to the next recorded component.
    if !partial.is_empty() {
        for range in infer_windows(&chain, facts, entry, blocks, &span, partial, working)? {
            let from = *range.start();
            let through = match states.iter().find(|state| *state.end() >= from) {
                Some(next) if next.contains(&from) => continue,
                Some(next) => (*range.end()).min(*next.start() - 1),
                None => *range.end(),
            };
            append(&mut held, from..=through, working)?;
        }
    }
    if child {
        return Ok(Windows { held, empty });
    }
    crate::prune::coalesce(&mut held);
    if availability::unkept_in(&held, blocks).is_none() {
        return Ok(Windows { held, empty });
    }
    if matches!(entry, Entry::Main(key) if key.bytes() == sp_storage::well_known_keys::CODE) {
        // Closing and Index decoding use runtime code at the block's parent, even just below
        // the serving floor. The captured open history still holds those runtime inputs.
        if let Some(open) = open.filter(|range| !range.is_empty()) {
            append(&mut held, open.clone(), working)?;
        }
        for range in super::code(&core.chain, published, blocks)? {
            append(&mut held, range, working)?;
        }
    }
    let held = infer_windows(&chain, facts, entry, blocks, &span, held, working)?;
    Ok(Windows { held, empty })
}

/// Whether a native snapshot, adjoining changes files and unchanged Merkle spans
/// establish all of `blocks`.
pub(crate) fn filed_covers(
    chain: &sp_core::H256,
    facts: &Published,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
) -> Result<bool, StoreError> {
    let (first, last) = (*blocks.start(), *blocks.end());
    let Some(snapshot) = kept::latest(&facts.catalogue, entry, first) else {
        return Ok(false);
    };
    let mut through = snapshot.key.1;
    if facts.unvalidated.as_ref().is_some_and(|gap| *gap.start() <= last && through <= *gap.end()) {
        return Ok(false);
    }
    let changes = Storage::Changes(entry.clone());
    for range in availability::filed_ranges(&facts.catalogue, changes, &(through..=last)) {
        if blocks::advance(u64::from(through) + 1, *range.start(), *range.end()).is_none()
            && !crate::inventory::unwritten(
                chain,
                &facts.catalogue,
                entry,
                through + 1..=*range.start() - 1,
            )?
        {
            return Ok(false);
        }
        through = through.max(*range.end());
        if through >= last {
            return Ok(true);
        }
    }
    if through >= last {
        return Ok(true);
    }
    crate::inventory::unwritten(chain, &facts.catalogue, entry, through + 1..=last)
}

/// Extends `held` over `blocks` by the entry's changes files, then by unchanged intervals and
/// regained gaps, each read from `span`, which starts at the entry's anchor.
fn infer_windows(
    chain: &sp_core::H256,
    facts: &Published,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    span: &RangeInclusive<u32>,
    mut held: Ranges,
    working: &mut Charge,
) -> Result<Ranges, StoreError> {
    let mut transitions = Vec::new();
    for range in super::filed_ranges(&facts.catalogue, Storage::Changes(entry.clone()), span) {
        append(&mut transitions, range, working)?;
    }
    connect(&mut held, &transitions);
    if availability::unkept_in(&held, blocks).is_none() {
        return Ok(held);
    }
    for next in crate::inventory::entry_constant(chain, facts, entry, span.clone(), &|| false) {
        let ControlFlow::Continue(range) = next? else { break };
        append(&mut transitions, range, working)?;
    }
    transitions.sort_unstable_by_key(|range| *range.start());
    connect(&mut held, &transitions);
    if availability::unkept_in(&held, blocks).is_none() {
        return Ok(held);
    }
    for next in crate::inventory::regained(chain, &facts.catalogue, entry, span.clone()) {
        let ControlFlow::Continue(gap) = next? else { break };
        if contains(&held, *gap.start()) && untouched(facts, entry, &gap) {
            let at = *gap.end();
            append(&mut held, at..=at, working)?;
            connect(&mut held, &transitions);
            if availability::unkept_in(&held, blocks).is_none() {
                break;
            }
        }
    }
    Ok(held)
}

/// An empty anchor holds at its own block, even inside a changes file. After it
/// the entry stays known empty until a source can change it.
fn empty_through(
    published: &Committed,
    entry: &Entry,
    anchor: u32,
    mut end: u32,
) -> Result<u32, StoreError> {
    let catalogue = &published.published.catalogue;
    for storage in [Storage::Snapshot(entry.clone()), Storage::Changes(entry.clone())] {
        if anchor == end {
            return Ok(anchor);
        }
        let after = anchor + 1..=end;
        if let Some(range) = availability::filed_ranges(catalogue, storage, &after).next() {
            end = (*range.start()).max(anchor + 1) - 1;
        }
    }
    for (_, _, source) in &published.sources {
        if let Some(at) = crate::generation::lineage_next(
            source.changes(),
            Some(entry),
            None,
            anchor + 1..=end,
            None,
            crate::generation::Direction::Forward,
            |_, block, _| Ok(block),
        )? {
            return Ok(at - 1);
        }
    }
    Ok(end)
}

/// Equality across a gap does not reconnect an entry with a newer snapshot or a write there.
fn untouched(facts: &Published, entry: &Entry, gap: &RangeInclusive<u32>) -> bool {
    let after = gap.start().saturating_add(1)..=*gap.end();
    [Storage::Snapshot(entry.clone()), Storage::Changes(entry.clone())]
        .into_iter()
        .all(|kind| super::filed_ranges(&facts.catalogue, kind, &after).next().is_none())
}

/// A snapshot or proved empty state starts a history. A written or unchanged interval can
/// extend it when its predecessor is known.
fn connect(held: &mut [RangeInclusive<u32>], transitions: &[RangeInclusive<u32>]) {
    held.sort_unstable_by_key(|range| *range.start());
    for range in transitions {
        for anchor in held.iter_mut() {
            if anchor.start() <= range.end() && availability::merge_adjacent(range, anchor) {
                break;
            }
        }
    }
}

fn append(
    ranges: &mut Ranges,
    range: RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    charge.reserve(ranges, 1)?;
    ranges.push(range);
    Ok(())
}

fn contains(ranges: &[RangeInclusive<u32>], at: u32) -> bool {
    ranges.iter().any(|range| range.contains(&at))
}

fn boundary(
    points: &mut BTreeSet<u32>,
    range: &RangeInclusive<u32>,
    blocks: &RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    for at in [Some(*range.start()), range.end().checked_add(1)].into_iter().flatten() {
        if blocks.contains(&at) && !points.contains(&at) {
            charge.grow(availability::tree_bytes::<u32>(1)?)?;
            let _ = points.insert(at);
        }
    }
    Ok(())
}
