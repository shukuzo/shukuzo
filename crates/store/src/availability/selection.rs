//! Availability boundaries derived from the files and writes one read captured.

use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use redb::ReadableTable as _;
use shukuzo_core::merkle::{Entry, Key};
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

use crate::StoreError;
use crate::availability::{self, Report, Request, Rows};
use crate::file::{Kind, Storage};
use crate::store::{Committed, Core, FileCatalogue, Published};
use shukuzo_core::memory::{Budget, Charge};

/// The first file of each entry a statement names.
pub(crate) type Files = Vec<(Entry, u32)>;

/// Finds the requested entries' first files and the earliest predecessor the read needs.
pub(crate) fn files(
    catalogue: &FileCatalogue<'_>,
    requested: Option<&[Entry]>,
    from: u32,
    through: u32,
    charge: &mut Charge,
) -> Result<(Files, u32), StoreError> {
    let mut firsts = Vec::new();
    let mut start = from;
    if let Some(requested) = requested.filter(|entries| seek(catalogue.candidates(), entries)) {
        for entry in requested {
            first_file(catalogue, entry, through, &mut firsts, charge)?;
            if let Some(snap) = catalogue.latest(entry, from)? {
                start = start.min(snap.key.1);
            }
        }
    } else {
        start = dense_files(catalogue, requested, from, through, &mut firsts, charge)?;
        firsts.sort_unstable();
        firsts.dedup_by(|later, earlier| later.0 == earlier.0);
    }
    Ok((firsts, start))
}

/// One pass over the catalogue replaces independent seeks when its size is bounded by the
/// number of requested entries. A small selection never visits unrelated files.
pub(crate) fn seek(catalogue: &crate::store::Catalogue, entries: &[Entry]) -> bool {
    // reason: each name can seek two file kinds and a predecessor during each of two
    // captures, then seek both kinds once more to bind their files.
    entries.len().saturating_mul(8) < catalogue.size()
}

fn dense_files(
    catalogue: &FileCatalogue<'_>,
    requested: Option<&[Entry]>,
    from: u32,
    through: u32,
    firsts: &mut Files,
    charge: &mut Charge,
) -> Result<u32, StoreError> {
    let mut start = from;
    let mut prior = None::<(&Entry, u32)>;
    let mut noted = None::<&Kind>;
    for (key @ (kind, at), row) in catalogue.candidates().iter() {
        let Kind::Storage(Storage::Snapshot(entry) | Storage::Changes(entry)) = kind else {
            continue;
        };
        if *at > through
            || requested.is_some_and(|entries| entries.binary_search(entry).is_err())
            || !catalogue.permits(key, row)?
        {
            continue;
        }
        if noted != Some(kind) {
            note(firsts, entry, *at, charge)?;
            noted = Some(kind);
        }
        if !matches!(kind, Kind::Storage(Storage::Snapshot(_))) || *at > from {
            continue;
        }
        if let Some((entry_before, latest)) = prior
            && entry != entry_before
        {
            start = start.min(latest);
        }
        prior = Some((entry, *at));
    }
    if let Some((_, latest)) = prior {
        start = start.min(latest);
    }
    Ok(start)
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
        for (key @ (_, at), row) in
            catalogue.candidates().range((kind.clone(), 0)..=(kind, through))
        {
            if catalogue.permits(key, row)? {
                first = Some(first.unwrap_or(*at).min(*at));
                break;
            }
        }
    }
    if let Some(first) = first {
        note(firsts, entry, first, charge)?;
    }
    Ok(())
}

fn note(firsts: &mut Files, entry: &Entry, at: u32, charge: &mut Charge) -> Result<(), StoreError> {
    // reason: the common capture of one entry and its code can share a slot between
    // each entry's snapshot and changes without growing the selection.
    if firsts.len() <= 2
        && let Some((_, first)) = firsts.iter_mut().find(|(seen, _)| seen == entry)
    {
        *first = (*first).min(at);
        return Ok(());
    }
    if firsts.len() == firsts.capacity() {
        charge.reserve(firsts, firsts.len().max(2))?;
    }
    charge.grow(availability::entry_bytes(entry)?)?;
    firsts.push((entry.clone(), at));
    Ok(())
}

/// Selects only the source windows needed by the entries the capture reports.
pub(crate) fn project(
    core: &Arc<Core>,
    published: &Arc<Committed>,
    blocks: &RangeInclusive<u32>,
    request: Request<'_>,
    firsts: &Files,
    origin: Option<crate::close::HistoryStart>,
    budget: Option<&Arc<Budget>>,
) -> Result<Rows, StoreError> {
    let mut working = crate::import::charge(budget, 0)?;
    let mut names = availability::entries(request.requested, &mut working)?;
    let facts = &published.published;
    let (start, end) = (*blocks.start(), *blocks.end());
    if request.report == Report::All {
        for (entry, _) in firsts {
            availability::insert(&mut names, entry, &mut working)?;
        }
        open_names(published, blocks, &mut names, &mut working, None)?;
    }
    let head = facts.finalized.map(|(head, _)| head);
    let states = open_states(facts, end, origin);
    let open_code = match (origin, head) {
        (Some(origin), Some(head)) => Some(origin.flat()..=head.min(end)),
        (None, _) | (_, None) => None,
    };
    let mut projected = BTreeMap::new();
    let mut points = BTreeSet::from([start]);
    for entry in &names {
        let windows =
            windows(core, published, entry, blocks, &states, open_code.as_ref(), &mut working)?;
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
                .filter(|(_, windows)| contains(&windows.empty, at))
                .map(|(entry, _)| *entry),
            &mut absent_charge,
        )?;
        rows.push(at, available, absent, available_charge, absent_charge)?;
    }
    let tables = crate::finality::HeaderTables { blocks: published.blocks()?, published: facts };
    super::add_closed_bodies(&mut rows, tables, head.unwrap_or(end), blocks, request)?;
    super::bound(&mut rows, facts, end)?;
    Ok(rows)
}

fn open_states(
    published: &Published,
    end: u32,
    origin: Option<crate::close::HistoryStart>,
) -> Ranges {
    let (Some((head, _)), Some(origin)) = (published.finalized, origin) else { return Vec::new() };
    let mut states = published.states(end.min(head));
    for range in &mut states {
        *range = (*range.start()).max(origin.flat())..=*range.end();
    }
    states.retain(|range| !range.is_empty());
    states
}

/// Adds candidate names from the captured flat commitment and open writes, skipping filed names.
pub(crate) fn open_names(
    published: &Committed,
    blocks: &RangeInclusive<u32>,
    names: &mut BTreeSet<Entry>,
    charge: &mut Charge,
    filed: Option<&BTreeSet<Entry>>,
) -> Result<(), StoreError> {
    if published.published.drained > *blocks.end() {
        return Ok(());
    }
    // reason: an initial bootstrap reports its named storage as filed only after the
    // first snapshot publishes. A read naming an entry can already use the flat state.
    let pending = crate::store::metadata_row(published.metadata()?, crate::store::SNAPSHOT)?;
    if pending.is_some() && pending == published.published.complete {
        return Ok(());
    }
    let table = published.read.open_table(crate::store::MERKLE)?;
    for row in table.iter()? {
        let (key, _) = row?;
        add_open_name(names, &Entry::Main(Entry::of(key.value()).into_owned()), charge, filed)?;
    }
    for changes in published.sources.iter().flat_map(|(_, _, source)| source.changes()) {
        if changes.number() > *blocks.end() {
            break;
        }
        for row in changes.merkle_rows() {
            add_open_name(names, &Entry::Main(Entry::of(row.key).into_owned()), charge, filed)?;
        }
        for (child, _) in changes.children() {
            add_open_name(names, &Entry::Child(Box::from(child)), charge, filed)?;
        }
        for (key, _) in changes.main().iter() {
            if let Some(child) = key.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
                add_open_name(names, &Entry::Child(Box::from(child)), charge, filed)?;
            }
        }
    }
    Ok(())
}

fn add_open_name(
    names: &mut BTreeSet<Entry>,
    entry: &Entry,
    charge: &mut Charge,
    filed: Option<&BTreeSet<Entry>>,
) -> Result<(), StoreError> {
    if filed.is_some_and(|filed| filed.contains(entry)) {
        return Ok(());
    }
    availability::insert(names, entry, charge)
}

type Ranges = Vec<RangeInclusive<u32>>;

struct Windows {
    held: Ranges,
    empty: Ranges,
}

fn windows(
    core: &Arc<Core>,
    published: &Arc<Committed>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    open: &[RangeInclusive<u32>],
    open_code: Option<&RangeInclusive<u32>>,
    working: &mut Charge,
) -> Result<Windows, StoreError> {
    let end = *blocks.end();
    let facts = &published.published;
    let mut held = Vec::new();
    if matches!(entry, Entry::Extrinsics) {
        return Ok(Windows { held, empty: Vec::new() });
    }
    for range in super::filed_ranges_from(&facts.catalogue, Storage::Snapshot(entry.clone()), end) {
        append(&mut held, range, working)?;
    }
    if matches!(entry, Entry::Index(_)) {
        let changes =
            super::filed_ranges_from(&facts.catalogue, Storage::Changes(entry.clone()), end);
        return Ok(Windows { held: connected(held, changes), empty: Vec::new() });
    }
    let empty = empty_windows(core, published, entry, blocks, working)?;
    let chain = core.chain.genesis_hash();
    for range in &empty {
        append(&mut held, range.clone(), working)?;
    }
    for range in open {
        append(&mut held, range.clone(), working)?;
    }
    if open.iter().any(|range| range.contains(blocks.start()) && range.contains(blocks.end())) {
        return Ok(Windows { held, empty });
    }
    if matches!(entry, Entry::Main(key) if key.bytes() == sp_storage::well_known_keys::CODE) {
        // Closing and Index decoding use runtime code at the block's parent, even just below
        // the serving floor. The captured open history still holds those runtime inputs.
        if let Some(open_code) = open_code.filter(|range| !range.is_empty()) {
            append(&mut held, open_code.clone(), working)?;
        }
        for range in super::code(&core.chain, published, blocks)? {
            append(&mut held, range, working)?;
        }
    }
    let changes = super::filed_ranges_from(&facts.catalogue, Storage::Changes(entry.clone()), end);
    let mut transitions = Vec::new();
    for range in changes {
        append(&mut transitions, range, working)?;
    }
    held = connected(held, transitions.iter().cloned());
    if covers(&held, blocks) {
        return Ok(Windows { held, empty });
    }
    infer_windows(&chain, facts, entry, blocks, Windows { held, empty }, transitions, working)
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
    let Some(snapshot) = crate::state::kept::latest(&facts.catalogue, entry, first) else {
        return Ok(false);
    };
    let mut through = snapshot.key.1;
    if facts.unvalidated.as_ref().is_some_and(|gap| *gap.start() <= last && through <= *gap.end()) {
        return Ok(false);
    }
    let changes = super::filed_ranges_from(&facts.catalogue, Storage::Changes(entry.clone()), last);
    for range in changes {
        if *range.start() > through.saturating_add(1)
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

fn infer_windows(
    chain: &sp_core::H256,
    facts: &Published,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    windows: Windows,
    mut transitions: Ranges,
    working: &mut Charge,
) -> Result<Windows, StoreError> {
    let Windows { mut held, empty } = windows;
    let end = *blocks.end();
    for next in crate::inventory::entry_constant(chain, facts, entry, end, &|| false) {
        let ControlFlow::Continue(range) = next? else { break };
        append(&mut transitions, range, working)?;
    }
    transitions.sort_unstable_by_key(|range| *range.start());
    held = connected(held, transitions.iter().cloned());
    if covers(&held, blocks) {
        return Ok(Windows { held, empty });
    }
    for next in crate::inventory::regained(chain, &facts.catalogue, entry, end) {
        let ControlFlow::Continue(gap) = next? else { break };
        if contains(&held, *gap.start()) && untouched(facts, entry, &gap) {
            let at = *gap.end();
            append(&mut held, at..=at, working)?;
            held = connected(held, transitions.iter().cloned());
            if covers(&held, blocks) {
                break;
            }
        }
    }
    Ok(Windows { held, empty })
}

pub(crate) fn empty_windows(
    core: &Arc<Core>,
    published: &Arc<Committed>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    working: &mut Charge,
) -> Result<Ranges, StoreError> {
    let facts = &published.published;
    let end = *blocks.end();
    let mut empty = Vec::new();
    let chain = core.chain.genesis_hash();
    let flat = crate::state::kept::flat_available(facts, end)
        && facts.complete.is_some_and(|from| from <= facts.drained);
    let native = if flat { facts.drained.checked_sub(1) } else { Some(end) };
    if let Some(last) = native.filter(|last| last >= blocks.start()) {
        native_for(&chain, &facts.catalogue, entry, last, &mut empty, working)?;
    }
    if flat {
        let mut admitted = crate::import::charge(working.budget(), 0)?;
        flat_empty(core, published, entry, end, &mut admitted, |range| {
            append(&mut empty, range, working)
        })?;
    }
    Ok(empty)
}

fn native_for(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    end: u32,
    empty: &mut Ranges,
    working: &mut Charge,
) -> Result<(), StoreError> {
    native_empty(chain, catalogue, entry, end, empty, working)?;
    if matches!(entry, Entry::Child(_)) {
        let merkle = Kind::Chain(crate::file::Chain::Merkle);
        if let Some(((kind, _), record)) =
            catalogue.range((merkle.clone(), 0)..=(merkle, end)).next()
        {
            let first = crate::file::domain(kind, &record.record().range).first;
            let roots = Entry::Main(Key::ChildRoots);
            if !child_roots_cover(catalogue, &roots, first..=end) {
                native_empty(chain, catalogue, &roots, end, empty, working)?;
            }
        }
    }
    Ok(())
}

/// Whether the named child-root source already describes the whole native Merkle span.
fn child_roots_cover(
    catalogue: &crate::store::Catalogue,
    roots: &Entry,
    blocks: RangeInclusive<u32>,
) -> bool {
    let Some(snapshot) = crate::state::kept::latest(catalogue, roots, *blocks.start()) else {
        return false;
    };
    let first = snapshot.key.1;
    let end = *blocks.end();
    let mut through = first;
    for range in super::filed_ranges_from(catalogue, Storage::Changes(roots.clone()), end) {
        if through >= end {
            return true;
        }
        if *range.end() <= through {
            continue;
        }
        // A partial source beginning before the snapshot was read before that anchor.
        if *range.start() <= first || *range.start() > through.saturating_add(1) {
            return false;
        }
        through = *range.end();
    }
    through >= end
}

/// Visits each absent interval proved by the flat Merkle base and its captured writes.
fn flat_empty(
    core: &Arc<Core>,
    published: &Arc<Committed>,
    entry: &Entry,
    end: u32,
    working: &mut Charge,
    mut receive: impl FnMut(RangeInclusive<u32>) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    use crate::import::history::point;
    let mut prefixed = Vec::new();
    let from = published.published.drained;
    let (key, child) = match entry {
        Entry::Main(key) => (key.bytes(), false),
        Entry::Child(child) => {
            working.reserve(&mut prefixed, DEFAULT_CHILD_STORAGE_KEY_PREFIX.len() + child.len())?;
            prefixed.extend_from_slice(DEFAULT_CHILD_STORAGE_KEY_PREFIX);
            prefixed.extend_from_slice(child);
            (prefixed.as_slice(), true)
        }
        Entry::Index(_) | Entry::Extrinsics => return Ok(()),
    };
    let present = if child && published.published.view.applied == from {
        published.state()?.get(key)?.is_some_and(|row| row.value().value.is_some())
    } else if child {
        let mut admission = working.split(0);
        let (row, _) = point::exact_in(
            core,
            Arc::clone(published),
            &core.chain.genesis_hash(),
            &Entry::Main(Key::ChildRoots),
            key,
            from,
            point::Absent::Baseline,
            availability::Provenance::Applied,
            &mut admission,
        );
        match row? {
            Some(row) => crate::file::storage(row.payload())?.is_some(),
            None => false,
        }
    } else {
        published.read.open_table(crate::store::MERKLE)?.get(key)?.is_some()
    };
    let mut empty = if present { None } else { Some(from) };
    let writes = published.sources.iter().flat_map(|(_, _, source)| source.changes());
    for changes in writes {
        let number = changes.number();
        if number <= from {
            continue;
        }
        if number > end {
            break;
        }
        let written = if child {
            crate::generation::written(changes, None, key)
                .map(|index| crate::generation::value(changes, index).is_some())
        } else {
            crate::generation::merkle_written(changes, key).map(|row| row.value.is_some())
        };
        match (written, empty) {
            (Some(true), Some(start)) => {
                receive(start..=number - 1)?;
                empty = None;
            }
            (Some(false), None) => empty = Some(number),
            _ => {}
        }
    }
    if let Some(start) = empty {
        receive(start..=end)?;
    }
    Ok(())
}

fn native_empty(
    chain: &sp_core::H256,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    end: u32,
    empty: &mut Ranges,
    working: &mut Charge,
) -> Result<(), StoreError> {
    for next in crate::inventory::absent_ranges(chain, catalogue, entry, end) {
        let ControlFlow::Continue(range) = next? else { break };
        append(empty, range, working)?;
    }
    Ok(())
}

/// Equality across a gap does not reconnect an entry with a newer snapshot or a write there.
fn untouched(facts: &Published, entry: &Entry, gap: &RangeInclusive<u32>) -> bool {
    let first = gap.start().saturating_add(1);
    let end = *gap.end();
    for kind in [Storage::Snapshot(entry.clone()), Storage::Changes(entry.clone())] {
        if super::filed_ranges_from(&facts.catalogue, kind, end).any(|range| *range.end() >= first)
        {
            return false;
        }
    }
    true
}

/// A snapshot or proved empty state starts a history. A written or unchanged interval can
/// extend it when its predecessor is known.
fn connected(
    mut held: Ranges,
    transitions: impl IntoIterator<Item = RangeInclusive<u32>>,
) -> Ranges {
    held.sort_unstable_by_key(|range| *range.start());
    for range in transitions {
        let before = range.start().saturating_sub(1);
        let Some(anchor) =
            held.iter_mut().find(|held| held.start() <= range.end() && *held.end() >= before)
        else {
            continue;
        };
        *anchor = *anchor.start()..=(*anchor.end()).max(*range.end());
    }
    held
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

/// Whether sorted, authenticated windows already cover every requested block.
fn covers(windows: &[RangeInclusive<u32>], blocks: &RangeInclusive<u32>) -> bool {
    let mut next = *blocks.start();
    for window in windows {
        if *window.start() > next {
            break;
        }
        if *window.end() >= *blocks.end() {
            return true;
        }
        next = next.max(window.end().saturating_add(1));
    }
    false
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
