//! Availability boundaries derived from the files and writes one read captured.

use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, Key};
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

use crate::StoreError;
use crate::availability::{self, Report, Request, Rows};
use crate::file::{Kind, Storage};
use crate::import::Occurrence;
use crate::import::index::identity;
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
    if let Some(requested) = requested {
        for entry in requested {
            first_file(catalogue, entry, through, &mut firsts, charge)?;
            if let Some(snap) = anchor(catalogue, entry, from) {
                start = start.min(snap);
            }
        }
    } else {
        start = all_files(catalogue, from, through, &mut firsts, charge)?;
    }
    Ok((firsts, start))
}

/// The block of the latest snapshot at or before `from` that a read of `entry` from `from` starts
/// at. Only state is read forward from a snapshot; bodies and an index are read over their own
/// blocks.
fn anchor(catalogue: &FileCatalogue<'_>, entry: &Entry, from: u32) -> Option<u32> {
    match entry {
        Entry::Main(_) | Entry::Child(_) => catalogue.latest(entry, from).map(|snap| snap.key.1),
        Entry::Extrinsics | Entry::Index(_) => None,
    }
}

fn all_files(
    catalogue: &FileCatalogue<'_>,
    from: u32,
    through: u32,
    firsts: &mut Files,
    charge: &mut Charge,
) -> Result<u32, StoreError> {
    let mut start = from;
    for kind in catalogue.candidates().kinds() {
        let Kind::Storage(Storage::Snapshot(entry) | Storage::Changes(entry)) = kind else {
            break;
        };
        let Some(((_, first), _)) = catalogue.first_visible(kind, ..=through) else { continue };
        note(firsts, entry, *first, charge)?;
        if matches!(kind, Kind::Storage(Storage::Snapshot(_)))
            && let Some(snap) = anchor(catalogue, entry, from)
        {
            start = start.min(snap);
        }
    }
    firsts.sort_unstable();
    firsts.dedup_by(|later, earlier| later.0 == earlier.0);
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
        if let Some(((_, at), _)) = catalogue.first_visible(&kind, ..=through) {
            first = Some(first.unwrap_or(*at).min(*at));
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
            name_filed(&mut names, entry, &mut working)?;
        }
        open_names(published, blocks, &mut names, &mut working, None)?;
    }
    let head = facts.committed.map(|head| head.number());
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

/// Adds a filed name to public availability in its logical spelling.
fn name_filed(
    names: &mut BTreeSet<Entry>,
    entry: &Entry,
    working: &mut Charge,
) -> Result<(), StoreError> {
    if !matches!(entry, Entry::Index(_)) {
        return availability::insert(names, entry, working);
    }
    let (occurrence, path) = identity::decode(entry)?;
    if occurrence != Occurrence::Keys {
        return Ok(());
    }
    let _entry_guard = crate::import::charge(working.budget(), availability::entry_bytes(entry)?)?;
    let logical = Entry::Index(scale_info::Path { segments: Vec::from(path) });
    availability::insert(names, &logical, working)
}

fn open_states(
    published: &Published,
    end: u32,
    origin: Option<crate::close::HistoryStart>,
) -> Ranges {
    let (Some(head), Some(origin)) = (published.committed, origin) else { return Vec::new() };
    let mut states = published.states(end.min(head.number()));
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
    if published.published.drained() > *blocks.end() {
        return Ok(());
    }
    // reason: an initial bootstrap reports its named storage as filed only after the
    // first snapshot publishes. A read naming an entry can already use the flat state.
    let pending = crate::store::metadata_row(published.metadata()?, crate::store::SNAPSHOT)?;
    if pending.is_some() && pending == published.published.complete {
        return Ok(());
    }
    for element in published.published.drained_merkle.elements() {
        add_open_name(names, &Entry::Main(Entry::of(element.key()).into_owned()), charge, filed)?;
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
    let (start, end) = (*blocks.start(), *blocks.end());
    let facts = &published.published;
    let mut held = Vec::new();
    match entry {
        Entry::Extrinsics => return Ok(Windows { held, empty: Vec::new() }),
        Entry::Index(_) => {
            // reason: an index is held where its own files hold the blocks; none reads an
            // earlier one.
            let keys = Occurrence::Keys.entry(entry)?;
            for storage in [Storage::Snapshot(keys.clone()), Storage::Changes(keys)] {
                for range in super::filed_ranges(&facts.catalogue, storage, blocks) {
                    append(&mut held, range, working)?;
                }
            }
            crate::prune::coalesce(&mut held);
            return Ok(Windows { held, empty: Vec::new() });
        }
        Entry::Main(_) | Entry::Child(_) => {}
    }
    let floor = crate::state::kept::floor(&facts.catalogue, entry, start);
    let span = floor..=end;
    for range in super::filed_ranges(&facts.catalogue, Storage::Snapshot(entry.clone()), &span) {
        append(&mut held, range, working)?;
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
    let Some(snapshot) = crate::state::kept::latest(&facts.catalogue, entry, first) else {
        return Ok(false);
    };
    let mut through = snapshot.key.1;
    if facts.unvalidated.as_ref().is_some_and(|gap| *gap.start() <= last && through <= *gap.end()) {
        return Ok(false);
    }
    let changes = Storage::Changes(entry.clone());
    for range in super::filed_ranges(&facts.catalogue, changes, &(through..=last)) {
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
    held = connected(held, transitions.iter().cloned());
    if covers(&held, blocks) {
        return Ok(held);
    }
    for next in crate::inventory::entry_constant(chain, facts, entry, span.clone(), &|| false) {
        let ControlFlow::Continue(range) = next? else { break };
        append(&mut transitions, range, working)?;
    }
    transitions.sort_unstable_by_key(|range| *range.start());
    held = connected(held, transitions.iter().cloned());
    if covers(&held, blocks) {
        return Ok(held);
    }
    for next in crate::inventory::regained(chain, &facts.catalogue, entry, span.clone()) {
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
    Ok(held)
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
        && facts.complete.is_some_and(|from| from <= facts.drained());
    let native = if flat { facts.drained().checked_sub(1) } else { Some(end) };
    if let Some(last) = native.filter(|last| last >= blocks.start()) {
        let span = *blocks.start()..=last;
        native_for(&chain, &facts.catalogue, entry, &span, &mut empty, working)?;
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
    blocks: &RangeInclusive<u32>,
    empty: &mut Ranges,
    working: &mut Charge,
) -> Result<(), StoreError> {
    native_empty(chain, catalogue, entry, blocks, empty, working)?;
    if matches!(entry, Entry::Child(_)) {
        let merkle = Kind::Chain(crate::file::Chain::Merkle);
        if let Some(((kind, _), record)) = catalogue.overlapping(&merkle, blocks).next() {
            let first = crate::file::domain(kind, &record.record().range).first;
            let roots = Entry::Main(Key::ChildRoots);
            if !child_roots_cover(catalogue, &roots, first..=*blocks.end()) {
                native_empty(chain, catalogue, &roots, blocks, empty, working)?;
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
    for range in super::filed_ranges(catalogue, Storage::Changes(roots.clone()), &(first..=end)) {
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
    let from = published.published.drained();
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
        published.published.view.head()?.get(key)?.is_some()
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
        published.published.drained_merkle.position(key).is_some()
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
    blocks: &RangeInclusive<u32>,
    empty: &mut Ranges,
    working: &mut Charge,
) -> Result<(), StoreError> {
    for next in crate::inventory::absent_ranges(chain, catalogue, entry, blocks.clone()) {
        let ControlFlow::Continue(range) = next? else { break };
        append(empty, range, working)?;
    }
    Ok(())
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
