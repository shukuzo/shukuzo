use crate::file::{self, Kind};
use crate::pruning::Pruning;
use crate::store::{FILES, REPLAY_FILES};
use crate::{Store, StoreError, code};
use redb::{ReadableDatabase as _, ReadableTable};

use core::ops::{Bound, RangeInclusive};
use shukuzo_core::merkle::Entry;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::FileTypeExt as _;
use std::sync::Arc;

const PRUNE_SELECTIONS: usize = 2;

/// The length of a content-named file's name: a hex-encoded 32-byte hash.
const HASH_NAME_LEN: usize = 64;

#[cfg(test)]
pub(crate) mod tests;

/// Counts a call of `first`, for the tests that prove a read calculates the window once.
fn first_called() {
    cfg_select! {
        test => tests::FIRST_CALLS.set(tests::FIRST_CALLS.get() + 1),
        _ => {}
    }
}

/// Counts a catalogue selection.
fn selection_ran() {
    cfg_select! {
        test => tests::SELECTIONS.set(tests::SELECTIONS.get() + 1),
        _ => {}
    }
}

/// Counts a file the selection visits.
fn candidate_visited() {
    cfg_select! {
        test => tests::CANDIDATES.set(tests::CANDIDATES.get() + 1),
        _ => {}
    }
}

/// Lets a test change the catalogue between the selection and its transaction.
fn concurrent_change(store: &Store) {
    cfg_select! {
        test => tests::change_revision(store).expect("the test commits its revision change"),
        _ => {
            let _ = store;
        }
    }
}

/// Lets a test hold the pruning thread before it publishes.
fn publishing() {
    cfg_select! {
        test => tests::hold_publication(),
        _ => {}
    }
}

/// The blocks whose state the pruning window keeps in `read`: the last `--state-pruning N` finalized
/// blocks through the committed head, or a received store's authority head, as
/// `finality::committed` reads it, and every block from the lowest the SDK client pins; none
/// before the store's first finalized head.
pub(crate) fn window(
    store: &Store,
    published: &crate::store::Published,
) -> Option<RangeInclusive<u32>> {
    committed(published, store.pruning().states).map(|window| pinned(store, window))
}

/// The window's committed part, from no lower than its first kept block.
pub(crate) fn committed(
    published: &crate::store::Published,
    states: Option<core::num::NonZeroU32>,
) -> Option<RangeInclusive<u32>> {
    let head = published
        .finalized
        .map(|(number, _)| number)
        .or_else(|| published.authorities.head().map(|head| head.header().number));
    head.map(|head| first(head, states, published.first_kept)..=head)
}

/// The first block through `head` whose body pruning keeps: the first of the declared count of
/// bodies, no higher than the lowest block the SDK client pins and the lowest leased block. A
/// body is kept apart from its block's state, so this is above or below the window's first block.
fn first_body(store: &Store, head: u32) -> u32 {
    [store.pin_floor(), store.core().leased()]
        .into_iter()
        .flatten()
        .fold(store.pruning().first_body(head), u32::min)
}

/// The blocks from `start`, the window's first, that validation has yet to execute, as the range
/// whose changes files [`unrequired`] keeps: execution reads their bodies, whatever the count of
/// bodies.
fn unexecuted(published: &crate::store::Published, start: u32) -> Option<RangeInclusive<u32>> {
    let hidden = published.unvalidated.as_ref()?;
    let first = (*hidden.start()).max(start);
    if first > *hidden.end() {
        return None;
    }
    Some(first.saturating_sub(1)..=*hidden.end())
}

/// `window` from the lowest block the SDK client pins, where that is lower.
pub(crate) fn pinned(store: &Store, window: RangeInclusive<u32>) -> RangeInclusive<u32> {
    pin_window(store.pin_floor(), window)
}

fn pin_window(floor: Option<u32>, window: RangeInclusive<u32>) -> RangeInclusive<u32> {
    match floor {
        Some(pinned) => (*window.start()).min(pinned)..=*window.end(),
        None => window,
    }
}

/// Widening grows from the first kept block; it never restores removed history.
pub(crate) fn first(head: u32, states: Option<core::num::NonZeroU32>, first_kept: u32) -> u32 {
    first_called();
    match states {
        Some(count) => head.saturating_sub(count.get() - 1),
        None => 0,
    }
    .max(first_kept)
}

/// The blocks whose bodies and history the store keeps in `read`, as reads see them: the
/// [`window`], or every block before the store's first finalized head, when pruning has removed
/// nothing.
pub(crate) fn kept(
    store: &Store,
    published: &crate::store::Published,
    pin_floor: Option<u32>,
) -> RangeInclusive<u32> {
    match committed(published, store.pruning().states) {
        Some(window) => pin_window(pin_floor, window),
        None => 0..=u32::MAX,
    }
}

/// Holds closing for at most two catalogue selections, each with one preparation per distinct
/// typed interval, followed by one selected-file read/commit/unlink pass, and returns the window's first
/// block. A second revision change returns `None`, pruning nothing, so finality cannot keep the
/// closing slot indefinitely; the next closing prunes again.
///
/// Every removal commits under the removal claim over the leases of the blocks whose history it
/// removes, the blocks below the window's first block. A fresh such lease waits out the pass's
/// durable commits and their installs, then reads a publication that refuses its block. A lease taken
/// since the selection makes the claim fail, and the next selection keeps what it reads; only a
/// lease below the selected first block taken in that interval does, since a lease present at the
/// selection lowers the first block to its own, so readers of the window never hold pruning off.
pub(crate) fn prune(store: &Store) -> Result<Option<u32>, StoreError> {
    let mut typed = BTreeMap::new();
    for _ in 0..PRUNE_SELECTIONS {
        if let Some(start) = selected(store, &mut typed)? {
            return Ok(Some(start));
        }
    }
    Ok(None)
}

/// Sorts `ranges` and joins each overlapping or adjacent pair in place.
pub(crate) fn coalesce(ranges: &mut Vec<RangeInclusive<u32>>) {
    ranges.sort_unstable_by_key(|range| *range.start());
    ranges.dedup_by(join);
}

/// Joins `next` into `last` when they overlap or touch, and tells whether it did.
fn join(next: &mut RangeInclusive<u32>, last: &mut RangeInclusive<u32>) -> bool {
    let joins = next.start().saturating_sub(1) <= *last.end();
    if joins {
        *last = *last.start()..=(*last.end()).max(*next.end());
    }
    joins
}

/// The post-states one run of source states types.
type Runs =
    Vec<(RangeInclusive<u32>, Option<crate::runtime::Metadata>, sp_core::traits::CallContext)>;

/// The block ranges of each index entry.
type Ranges = BTreeMap<Entry, Vec<RangeInclusive<u32>>>;

/// The waiting records of the pending table, each with its key.
type Waiting = Vec<((Kind, u32), file::Record)>;

/// A file the selection removes from the catalogue.
struct Removal {
    kind: Kind,
    from: u32,
    range: file::Range,
    file: file::File,
    previously_private: bool,
}

/// Adds to `required` the ranges of each index's source entries that typing `typed` reads, for the
/// index ranges in `indices`.
fn require_typed(
    store: &Store,
    indices: &BTreeMap<Entry, Vec<RangeInclusive<u32>>>,
    typed: &[(
        RangeInclusive<u32>,
        Option<crate::runtime::Metadata>,
        sp_core::traits::CallContext,
    )],
    required: &mut BTreeMap<Entry, Vec<RangeInclusive<u32>>>,
) -> Result<(), StoreError> {
    for (selected, metadata, _) in typed {
        // reason: a post-state whose code this store does not hold, as a mid-chain start's
        // first, is raw and derives no index.
        let Some(metadata) = metadata else { continue };
        let (candidates, _) = store.indices(metadata, None, None)?;
        for (index, sources) in &candidates {
            require_index(store, index, sources, indices, selected, required)?;
        }
    }
    Ok(())
}

/// Adds the physical occurrences' source requirements for one logical index.
fn require_index(
    store: &Store,
    index: &Entry,
    sources: &BTreeMap<Entry, Vec<usize>>,
    indices: &Ranges,
    selected: &RangeInclusive<u32>,
    required: &mut Ranges,
) -> Result<(), StoreError> {
    for occurrence in crate::import::index::identity::Occurrence::ALL {
        let physical = store.core().interpretation.entry(occurrence, index)?;
        let Some(ranges) = indices.get(&physical) else { continue };
        require_sources(ranges, sources, selected, required, occurrence);
    }
    Ok(())
}

/// Adds to `required` the ranges of `sources` that typing `selected` reads for an index holding
/// `ranges`, with the code and the child roots every index needs.
fn require_sources(
    ranges: &[RangeInclusive<u32>],
    sources: &BTreeMap<Entry, Vec<usize>>,
    selected: &RangeInclusive<u32>,
    required: &mut BTreeMap<Entry, Vec<RangeInclusive<u32>>>,
    occurrence: crate::import::index::identity::Occurrence,
) {
    let code = Entry::Main(Entry::of(CODE).into_owned());
    let children = Entry::Main(
        Entry::of(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned(),
    );
    let child_roots = sources.keys().any(|entry| matches!(entry, Entry::Child(_)))
        && !sources.contains_key(&children);
    for range in ranges {
        if range.start() > selected.end() || range.end() < selected.start() {
            continue;
        }
        // Only the blocks this code types derive the index from these sources; the
        // range's first point is its snapshot, which reads no body.
        let end = (*range.end()).min(*selected.end());
        let matching = sources
            .iter()
            .filter(|(entry, positions)| occurrence_of(entry, positions) == occurrence)
            .map(|(entry, _)| entry);
        for entry in
            matching.chain(Some(&code)).chain(if child_roots { Some(&children) } else { None })
        {
            let start = if selected.start() > range.start() {
                Some(*selected.start())
            } else {
                range.start().checked_add(u32::from(matches!(entry, Entry::Extrinsics)))
            };
            let Some(start) = start else { continue };
            if start <= end {
                required.entry(entry.clone()).or_insert(Vec::new()).push(start..=end);
            }
        }
    }
}

/// Whether pruning leaves the file of `kind` at `from` with the blocks `range`, given the first
/// block `start` its kind keeps, each entry's snapshot floor, the runtime code entries and the
/// closing parent.
fn occurrence_of(entry: &Entry, positions: &[usize]) -> crate::import::Occurrence {
    use crate::import::Occurrence;
    if matches!(entry, Entry::Extrinsics) {
        return Occurrence::Signers;
    }
    if positions.is_empty() { Occurrence::Events } else { Occurrence::Keys }
}

fn retains(
    kind: &Kind,
    from: u32,
    range: &file::Range,
    start: u32,
    floors: &BTreeMap<Entry, u32>,
    runtime_code: &[Entry],
    closing: Option<u32>,
) -> bool {
    // reason: a segment's range merge replaces it and reads every segment of its range,
    // and its Merkle segment lists its entries, so pruning leaves segments to that merge.
    if matches!(range, file::Range::Segment(_)) {
        return true;
    }
    let file::Domain { first: _, last: to } = file::domain(kind, range);
    match kind {
        Kind::Storage(file::Storage::Snapshot(entry)) => {
            from >= start || floors.get(entry).copied() == Some(from)
        }
        Kind::Storage(file::Storage::Changes(entry)) => {
            to >= start || floors.get(entry).copied().is_some_and(|floor| to > floor)
        }
        Kind::Chain(file::Chain::Merkle) => {
            let own = range.blocks();
            let floor_inside = floors
                .iter()
                .any(|(entry, floor)| !runtime_code.contains(entry) && own.contains(floor));
            let bound = floor_inside || closing.is_some_and(|parent| own.contains(&parent));
            to >= start || own.contains(&start.saturating_sub(1)) || bound
        }
        Kind::Chain(file::Chain::Block) => {
            unreachable!("the kind seek skips Block and Open before visiting candidates")
        }
    }
}

/// Whether an abandoned execution has waiting records below `start`. They leave even when the
/// catalogue loses no row, so the selection proceeds to its transaction for them alone.
fn has_abandoned(store: &Store, start: u32) -> Result<bool, StoreError> {
    let current = store.core().db.begin_read()?;
    Ok(!abandoned(
        &current.open_table(crate::store::PENDING)?,
        &current.open_table(crate::execution::EXECUTED)?,
        start,
    )?
    .is_empty())
}

/// The derivation of each removed changes file of a main or child entry, and `None` for the
/// other files, in the order of `remove`.
fn derive_points(
    store: &Store,
    files: &crate::store::Catalogue,
    remove: &[Removal],
) -> Result<Vec<Option<crate::point::ChangesKeys<'static>>>, StoreError> {
    let mut derived = Vec::with_capacity(remove.len());
    for Removal { kind, from, range: _, file: _, previously_private: _ } in remove {
        let Kind::Storage(storage @ file::Storage::Changes(Entry::Main(_) | Entry::Child(_))) =
            kind
        else {
            derived.push(None);
            continue;
        };
        let record = files.get(&(kind.clone(), *from)).expect("the selection read this file");
        let pin = crate::pin::open_row(
            store.core(),
            &store.chain().genesis_hash(),
            kind,
            *from,
            record.record(),
        )?;
        let bytes = pin.read_bytes()?;
        let reader = pin.into_raw(bytes)?;
        derived.push(crate::point::derive(reader, storage, *from, None)?);
    }
    Ok(derived)
}

/// Waits out the file readers, then retires what a pass left, returning `start` unless a
/// concurrent commit changed the catalogue's `revision` since the selection read it.
fn settled(store: &Store, revision: u64, start: u32) -> Result<Option<u32>, StoreError> {
    let files_guard = store.core().files.write();
    if store.core().published.load().published.revision != revision {
        return Ok(None);
    }
    retired(store, &files_guard).map(|()| Some(start))
}

/// Whether files of `kind` hold block bodies, which pruning keeps by their own count.
fn holds_bodies(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Storage(
            file::Storage::Changes(Entry::Extrinsics) | file::Storage::Snapshot(Entry::Extrinsics)
        )
    )
}

/// The floor of the entries first kept at block `first`: that block, or the block after the
/// last closed one where that is lower, since the next close continues each entry from there.
fn floor(first: u32, closing: Option<u32>) -> u32 {
    match closing {
        Some(closed) => first.min(closed.saturating_add(1)),
        None => first,
    }
}

/// Each kind of file the catalogue holds, in order.
fn kinds(files: &crate::store::Catalogue) -> impl Iterator<Item = Kind> {
    let mut upcoming = files.first().map(|(key, _)| key.0.clone());
    core::iter::from_fn(move || {
        let kind = upcoming.take()?;
        upcoming = files
            .range((Bound::Excluded((kind.clone(), u32::MAX)), Bound::Unbounded))
            .next()
            .map(|(key, _)| key.0.clone());
        Some(kind)
    })
}

/// Widens `range` down to the first block of `entry`'s latest snapshot at or below its start.
fn from_snapshot(files: &crate::store::Catalogue, entry: &Entry, range: &mut RangeInclusive<u32>) {
    let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
    if let Some(((_, from), _)) =
        files.range((kind.clone(), 0)..=(kind, *range.start())).next_back()
    {
        *range = *from..=*range.end();
    }
}

/// The latest raw anchors for kept state and the sources of the next close.
fn snapshot_floors(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    start: u32,
    bodies: u32,
    closing: Option<u32>,
    head: u32,
) -> Result<BTreeMap<Entry, u32>, StoreError> {
    let states = floor(start, closing);
    let bodies = (bodies, floor(bodies, closing));
    let files = &published.published.catalogue;
    let mut roots = None;
    let mut floors = BTreeMap::new();
    for kind in kinds(files) {
        let Kind::Storage(file::Storage::Snapshot(entry)) = &kind else { continue };
        let last = match entry {
            Entry::Extrinsics if bodies.0 < head => bodies.1,
            Entry::Extrinsics => continue,
            Entry::Main(_) | Entry::Child(_) | Entry::Index(_) => states,
        };
        if let Some(((_, at), _)) =
            files.range((kind.clone(), 0)..=(kind.clone(), last)).next_back()
            && !absent_child(store, published, entry, last, &mut roots)?
        {
            let _ = floors.insert(entry.clone(), *at);
        }
    }
    Ok(floors)
}

/// A complete captured main state can prove that a child has no raw sources at `block`.
fn absent_child(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    entry: &Entry,
    block: u32,
    roots: &mut Option<crate::state::kept::Publication>,
) -> Result<bool, StoreError> {
    let Entry::Child(child) = entry else { return Ok(false) };
    if published.holding(block).component().is_none() {
        return Ok(false);
    }
    let state = roots.get_or_insert_with(|| {
        crate::state::kept::Publication::new(store.core(), Arc::clone(published))
    });
    let child = sp_storage::ChildInfo::new_default(child);
    let genesis = store.chain().genesis_hash();
    Ok(!crate::state::kept::child_held(state, &genesis, state.layers(block), None, &child)?)
}

/// What the predecessor proves for an entry with a usable snapshot.
enum ReplayAnchor {
    Snapshot(u32),
    Absent,
}

/// The raw snapshot anchors and children proved absent at the private predecessor.
fn replay_floors(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    parent: u32,
    closing: Option<u32>,
) -> Result<BTreeMap<Entry, ReplayAnchor>, StoreError> {
    let last = floor(parent, closing);
    let files = &published.published.catalogue;
    let mut roots = None;
    let mut floors = BTreeMap::new();
    for kind in kinds(files) {
        let Kind::Storage(file::Storage::Snapshot(entry @ (Entry::Main(_) | Entry::Child(_)))) =
            &kind
        else {
            continue;
        };
        // A key transition compares two declarations. The private parent state uses the
        // code that executed it, which comes from the state before that parent.
        let at = if matches!(entry, Entry::Main(key) if key.bytes() == CODE) {
            last.min(parent.saturating_sub(1))
        } else {
            last
        };
        let Some(((_, at), _)) = files.range((kind.clone(), 0)..=(kind.clone(), at)).next_back()
        else {
            continue;
        };
        let anchor = if absent_child(store, published, entry, parent, &mut roots)? {
            ReplayAnchor::Absent
        } else {
            ReplayAnchor::Snapshot(*at)
        };
        let _ = floors.insert(entry.clone(), anchor);
    }
    Ok(floors)
}

/// The files the catalogue holds that pruning does not retain, and the block ranges the kept
/// files of each index entry cover. `start` is the first block whose state is kept and `bodies`
/// the first whose body is.
fn removals(
    files: &crate::store::Catalogue,
    start: u32,
    bodies: u32,
    floors: &BTreeMap<Entry, u32>,
    runtime_code: &[Entry],
    closing: Option<u32>,
) -> (Vec<Removal>, BTreeMap<Entry, Vec<RangeInclusive<u32>>>) {
    let mut remove = Vec::new();
    let mut indices: BTreeMap<Entry, Vec<RangeInclusive<u32>>> = BTreeMap::new();
    for kind in kinds(files) {
        if matches!(kind, Kind::Chain(file::Chain::Block)) {
            continue;
        }
        let index = matches!(
            &kind,
            Kind::Storage(
                file::Storage::Changes(Entry::Index(_)) | file::Storage::Snapshot(Entry::Index(_))
            )
        );
        let start = if holds_bodies(&kind) { bodies } else { start };
        let upper = if index {
            Bound::Included((kind.clone(), u32::MAX))
        } else {
            Bound::Excluded((kind.clone(), start))
        };
        for ((_, from), record) in files.range((Bound::Included((kind.clone(), 0)), upper)) {
            let file::Record { file, range, crc: _, writes: _ } = record.record();
            candidate_visited();
            let file::Domain { first: _, last: to } = file::domain(&kind, range);
            if !retains(&kind, *from, range, start, floors, runtime_code, closing) {
                remove.push(Removal {
                    kind: kind.clone(),
                    from: *from,
                    range: range.clone(),
                    file: *file,
                    previously_private: false,
                });
                continue;
            }
            if let Kind::Storage(file::Storage::Snapshot(entry) | file::Storage::Changes(entry)) =
                &kind
                && index
            {
                indices.entry(entry.clone()).or_insert(Vec::new()).push(
                    from.saturating_sub(u32::from(matches!(
                        kind,
                        Kind::Storage(file::Storage::Changes(_))
                    )))..=to,
                );
            }
        }
    }
    (remove, indices)
}

/// Prepares the typing of the merged index ranges, and returns what typing them reads of the
/// source entries with the merged ranges.
fn typed_requirements(
    store: &Store,
    files: &crate::store::Catalogue,
    indices: &mut BTreeMap<Entry, Vec<RangeInclusive<u32>>>,
    prepared: &mut BTreeMap<(u32, u32), (Runs, shukuzo_core::memory::Charge)>,
) -> Result<(Ranges, Vec<RangeInclusive<u32>>), StoreError> {
    let mut typed_ranges: Vec<RangeInclusive<u32>> = Vec::new();
    let mut required: BTreeMap<Entry, Vec<RangeInclusive<u32>>> = BTreeMap::new();
    for (index, points) in &mut *indices {
        for range in points {
            from_snapshot(files, index, range);
            typed_ranges.push(range.clone());
        }
    }
    coalesce(&mut typed_ranges);
    let merged = typed_ranges;
    for range in &merged {
        let _lease_guard = store.core().lease(*code::parents(range).start());
        let key = (*range.start(), *range.end());
        if let std::collections::btree_map::Entry::Vacant(entry) = prepared.entry(key) {
            let _ = entry.insert(code::history::typed(store, range.clone(), None, None)?);
        }
        let typed = prepared.get(&key).expect("the key was inserted above");
        require_typed(store, indices, &typed.0, &mut required)?;
    }
    Ok((required, merged))
}

/// Extends `merkle` with the required ranges of each entry but the extrinsics and the runtime
/// code, each widened down to the snapshot it starts from, and returns it.
fn merkle_ranges(
    files: &crate::store::Catalogue,
    required: &mut BTreeMap<Entry, Vec<RangeInclusive<u32>>>,
    mut merkle: Vec<RangeInclusive<u32>>,
    runtime_code: &[Entry],
) -> Vec<RangeInclusive<u32>> {
    for (entry, ranges) in required {
        if matches!(entry, Entry::Extrinsics) {
            continue;
        }

        for range in ranges {
            from_snapshot(files, entry, range);
            if !runtime_code.contains(entry) {
                merkle.push(range.clone());
            }
        }
    }
    merkle
}

fn selected(
    store: &Store,
    prepared: &mut BTreeMap<(u32, u32), (Runs, shukuzo_core::memory::Charge)>,
) -> Result<Option<u32>, StoreError> {
    selection_ran();
    let published = store.core().published.load_full();
    let Some(window) = window(store, &published.published) else {
        return Err(StoreError::MissingHead);
    };
    let (start, head) = window.into_inner();
    let start = match store.core().leased() {
        Some(leased) => start.min(leased),
        None => start,
    };
    if store.pruning() == &Pruning::default() {
        let revision = published.published.revision;
        drop(published);
        return settled(store, revision, start);
    }
    let bodies = first_body(store, head);
    let unexecuted = unexecuted(&published.published, start);
    let read = &published.read;
    let closing = crate::close::start_at(
        read,
        published.published.finalized.map(|(number, _)| number),
        &read.open_table(crate::store::METADATA)?,
        store.chain().blocks_per_file(),
    )?
    .map(crate::close::HistoryStart::flat);
    let (files, revision) = (published.published.catalogue.clone(), published.published.revision);
    // reason: the state at the window's first block below the head reads each entry's latest
    // snapshot at or before it, the changes files after that snapshot and the merkle values at
    // it, so the window keeps them, as the SDK's state pruning keeps the window's states; an
    // index is such an entry, its window blocks answered from its own snapshot and changes.
    // A kept state at the flat head can later be read from files after the drain moves ahead,
    // so it needs the same anchors when the window holds only that head. The next close continues
    // each entry from the last closed block, so a window risen past it keeps them from there.
    // reason: code prerequisites, the SDK `RuntimeCode` pair `:code` and `:heappages`, keep their
    // sources and code history for every kept block and its execution parent, never merkle files
    // solely for themselves.
    let runtime_code = [CODE, HEAP_PAGES].map(|key| Entry::Main(Entry::of(key).into_owned()));
    let floors = snapshot_floors(store, &published, start, bodies, closing, head)?;
    let (mut remove, mut indices) =
        removals(&files, start, bodies, &floors, &runtime_code, closing);
    concurrent_change(store);
    let abandons = has_abandoned(store, start)?;
    // Dependencies are prepared before excluding file readers; the revision is checked below.
    if remove.is_empty() && !abandons {
        return settled(store, revision, start);
    }
    let (mut required, merged) = typed_requirements(store, &files, &mut indices, prepared)?;
    // reason: kept history typed below the window keeps the code ranges its typing added above,
    // and execution reads the `RuntimeCode` pair at the window's parent state; the next close
    // types its range from its parent and executes it from the parent's parent, which a window
    // risen past finalized ranges still open leaves below its own parent.
    let code = match closing {
        Some(parent) => start.min(parent).saturating_sub(1),
        None => start.saturating_sub(1),
    };
    for entry in &runtime_code {
        let ranges = required.entry(entry.clone()).or_insert(Vec::new());
        ranges.push(code..=head);
        coalesce(ranges);
    }
    if let Some(unexecuted) = unexecuted {
        required.entry(Entry::Extrinsics).or_insert(Vec::new()).push(unexecuted);
    }
    let merkle = merkle_ranges(&files, &mut required, merged, &runtime_code);

    remove.retain(|removal| unrequired(removal, &required, &merkle));
    // reason: only records outside every public window and prerequisite can become replay-only.
    let replay = separate_replay(store, &published, &mut remove, start, closing, &runtime_code)?;
    drop(published);
    let files_guard = store.core().files.write();
    if store.core().published.load().published.revision != revision {
        return retired(store, &files_guard).map(|()| None);
    }
    if remove.is_empty() && !abandons && replay.hidden.is_empty() {
        return retired(store, &files_guard).map(|()| Some(start));
    }
    let derived = derive_points(store, &files, &remove)?;
    // reason: the captured catalogue owns the selected identities, which retire only once the
    // last publication naming them drops, before this run's unlink pass.
    drop(files);
    let retiring = pin_removals(store, &remove)?;
    publishing();
    let removal_window = RemovalWindow { start, bodies, replay };
    commit_removal(store, &files_guard, &remove, derived, retiring, removal_window)
}

/// Holds the files selected for removal until their catalogue rows are committed.
fn pin_removals(
    store: &Store,
    remove: &[Removal],
) -> Result<Vec<Arc<crate::pin::Identity>>, StoreError> {
    let mut retiring = Vec::with_capacity(remove.len());
    for Removal { kind, from, range: _, file, previously_private: _ } in remove {
        retiring.push(crate::pin::identity(store.core(), &(kind.clone(), *from), file)?);
    }
    Ok(retiring)
}

/// The identity of a file still held after leaving the public window.
struct ReplayFile {
    key: (Kind, u32),
    hash: [u8; crate::store::blockchain::HASH_LEN],
}

const _: () = assert!(
    size_of::<ReplayFile>() == size_of::<(Kind, u32)>() + crate::store::blockchain::HASH_LEN,
    "a replay file carries just its catalogue key and content hash",
);

/// The privately retained identities and whether a file newly left the public window.
struct ReplaySelection {
    hidden: Vec<ReplayFile>,
    advances: bool,
}

/// Separates the files still needed at the durable predecessor from physical removals.
fn separate_replay(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    remove: &mut Vec<Removal>,
    start: u32,
    closing: Option<u32>,
    runtime_code: &[Entry],
) -> Result<ReplaySelection, StoreError> {
    if remove.is_empty() {
        return Ok(ReplaySelection { hidden: Vec::new(), advances: false });
    }
    let public = published.published.first_kept;
    let recorded = published.read.open_table(REPLAY_FILES)?;
    let mut advances = false;
    for removal in remove.iter_mut() {
        let state = !holds_bodies(&removal.kind);
        let prior = if state && public != 0 {
            let key = (removal.kind.clone(), removal.from);
            recorded.get(&key)?.is_some_and(|file| file.value() == removal.file.hash().0)
        } else {
            false
        };
        removal.previously_private = prior;
        advances |= state && !prior && start > public;
    }
    let first = if advances { start } else { public };
    let Some(parent) = first.checked_sub(1) else {
        return Ok(ReplaySelection { hidden: Vec::new(), advances });
    };
    let floors = replay_floors(store, published, parent, closing)?;
    let mut hidden = Vec::new();
    remove.retain(|removal| physical_removal(removal, parent, &floors, runtime_code, &mut hidden));
    Ok(ReplaySelection { hidden, advances })
}

/// Records newly private identities and leaves only physical removals in the selection.
fn physical_removal(
    removal: &Removal,
    parent: u32,
    floors: &BTreeMap<Entry, ReplayAnchor>,
    runtime_code: &[Entry],
    hidden: &mut Vec<ReplayFile>,
) -> bool {
    let retained = replay_retains(removal, parent, floors, runtime_code);
    if retained && !removal.previously_private {
        hidden.push(ReplayFile {
            key: (removal.kind.clone(), removal.from),
            hash: removal.file.hash().0,
        });
    }
    !retained
}

/// The selected public and body floors and the changes to private retention.
struct RemovalWindow {
    start: u32,
    bodies: u32,
    replay: ReplaySelection,
}

/// Before a separate flat-state flush, records the floor and retirements and removes bodies.
/// The final catalogue commit drops the remaining rows before the pass unlinks files.
fn commit_removal(
    store: &Store,
    files_guard: &parking_lot::RwLockWriteGuard<'_, ()>,
    remove: &[Removal],
    derived: Vec<Option<crate::point::ChangesKeys<'static>>>,
    retiring: Vec<Arc<crate::pin::Identity>>,
    window: RemovalWindow,
) -> Result<Option<u32>, StoreError> {
    let RemovalWindow { start, bodies, replay } = window;
    let ReplaySelection { mut hidden, advances } = replay;
    // reason: the floor and retirements precede any independent state write, and the
    // catalogue deletion commits before the files it leaves unreferenced are unlinked.
    let writing = store.core().writing.lock();
    // reason: the pass removes states below `start` and bodies below `bodies`, so where it
    // removes a body its claim excludes the leases below the higher of the two.
    let removes_bodies = remove.iter().any(|removal| holds_bodies(&removal.kind));
    let below = if removes_bodies { start.max(bodies) } else { start };
    let Some(claim) = store.core().claim_below(below) else {
        drop(writing);
        return retired(store, files_guard).map(|()| None);
    };
    // reason: files protects the selection, while writing also excludes finality's publication.
    let mut next = store.core().facts();
    let forgetting = derived.iter().any(Option::is_some);
    let mut floor = if advances && start > next.first_kept { Some(start) } else { None };
    let split = if forgetting {
        floor.is_some() || !hidden.is_empty() || remove.iter().any(|row| !row.previously_private)
    } else {
        false
    };
    if split {
        // reason: forgetting commits separately even when a changed pruning window already
        // recorded this floor. A restart must not count the same retirements again.
        next = bound_retirements(store, next, floor.take(), &hidden, remove)?;
        hidden.clear();
    }
    let bodies_removed = split && removes_bodies;
    if bodies_removed {
        // reason: pin_removals held one identity for each selected row.
        for (removal, identity) in remove.iter().zip(&retiring) {
            if holds_bodies(&removal.kind) {
                identity.retire();
            }
        }
    }
    let write = store.core().db.begin_write()?;
    let mut catalogue_revision = write.open_table(crate::store::CATALOGUE_REVISION)?;
    let mut metadata = write.open_table(crate::store::METADATA)?;
    crate::store::files_changed(&mut metadata, &mut catalogue_revision)?;
    // reason: a pass removing only waiting records or bodies leaves the state floor in place.
    // A later pass can select below the recorded floor under a lease.
    if let Some(floor) = floor {
        let _ = metadata.insert(crate::store::FIRST_KEPT, floor)?;
    }
    drop(metadata);
    // reason: `derived` has one entry for each selected removal.
    let remaining = remove
        .iter()
        .zip(derived)
        .filter(|(removal, _)| !bodies_removed || !holds_bodies(&removal.kind));
    let state =
        (if forgetting { Some(store.core().state.begin_write()) } else { None }).transpose()?;
    forget_removals(store, &mut next, &write, state, remaining)?;
    {
        let mut marked = write.open_table(REPLAY_FILES)?;
        record_retirements(&mut marked, &mut next.catalogue, &hidden)?;
        marked.retain(|key, hash| {
            next.catalogue.get(&key).is_some_and(|row| row.record().file.hash().0 == hash)
        })?;
    }
    let abandoned = prune_code_history(store, &write, &next, remove, start)?;
    drop(catalogue_revision);
    store.commit_flushed(write, next)?;
    drop((claim, writing));
    for identity in retiring {
        identity.retire();
    }
    unlink(store, abandoned)?;
    retired(store, files_guard)?;
    Ok(Some(start))
}

/// Drops the remaining catalogue rows and flushes any flat routes they no longer back.
fn forget_removals<'removal>(
    store: &Store,
    next: &mut crate::store::Published,
    write: &redb::WriteTransaction,
    state: Option<redb::WriteTransaction>,
    removals: impl Iterator<Item = (&'removal Removal, Option<crate::point::ChangesKeys<'static>>)>,
) -> Result<(), StoreError> {
    let mut files = write.open_table(FILES)?;
    {
        let mut flat = match &state {
            Some(state) => Some(crate::state::flat::Tables {
                main: state.open_table(crate::state::STATE)?,
                children: state.open_table(crate::state::CHILDREN)?,
            }),
            None => None,
        };
        // reason: the catalogue left after each removal determines whether a key still
        // has a file in that range. The bound is durable before these flat rows change.
        for (Removal { kind, from, range: _, file: _, previously_private: _ }, point) in removals {
            next.remove(&(kind.clone(), *from));
            let _ = files.remove((kind.clone(), *from))?;
            if let (Kind::Storage(file::Storage::Changes(entry)), Some(point), Some(flat)) =
                (kind, point, flat.as_mut())
            {
                crate::point::forget(store.core(), flat, &next.catalogue, entry, vec![point])?;
            }
        }
    }
    if let Some(state) = state {
        crate::sync::commit(state, &store.core().state_writes)?;
        next.view = Arc::new(next.view.again(&store.core().state)?);
    }
    Ok(())
}

/// Publishes the new floor, state retirements and removal of the selected body rows.
fn bound_retirements(
    store: &Store,
    mut next: crate::store::Published,
    floor: Option<u32>,
    hidden: &[ReplayFile],
    remove: &[Removal],
) -> Result<crate::store::Published, StoreError> {
    let bound = store.core().db.begin_write()?;
    if let Some(floor) = floor {
        let _ =
            bound.open_table(crate::store::METADATA)?.insert(crate::store::FIRST_KEPT, floor)?;
    }
    let mut marked = bound.open_table(REPLAY_FILES)?;
    record_retirements(&mut marked, &mut next.catalogue, hidden)?;
    let mut body_rows = None;
    for Removal { kind, from, range: _, file, previously_private } in remove {
        if holds_bodies(kind) {
            let rows = match &mut body_rows {
                Some(rows) => rows,
                None => {
                    crate::store::files_changed(
                        &mut bound.open_table(crate::store::METADATA)?,
                        &mut bound.open_table(crate::store::CATALOGUE_REVISION)?,
                    )?;
                    body_rows.insert(bound.open_table(FILES)?)
                }
            };
            let key = (kind.clone(), *from);
            let removed = rows.remove(&key)?.map(|row| row.value().file);
            if removed != Some(*file) {
                return Err(StoreError::CatalogueMismatch);
            }
            next.remove(&key);
        } else if !previously_private {
            let key = (kind.clone(), *from);
            let hash = file.hash().0;
            let _ = marked.insert(&key, &hash)?;
            next.catalogue.retire(&key, &hash);
        }
    }
    drop((marked, body_rows));
    let committed = store.core().commit(bound, next, crate::store::Durability::Flushed)?;
    let installed = committed.published.clone();
    store.core().install(committed);
    Ok(installed)
}

fn record_retirements(
    marked: &mut redb::Table<'_, (Kind, u32), [u8; crate::store::blockchain::HASH_LEN]>,
    catalogue: &mut crate::store::Catalogue,
    hidden: &[ReplayFile],
) -> Result<(), StoreError> {
    for ReplayFile { key, hash } in hidden {
        let _ = marked.insert(key, hash)?;
        catalogue.retire(key, hash);
    }
    Ok(())
}

/// Removes the waiting records below `start` and the code identities and heap pages that no
/// kept file, waiting record or removal names, and returns the hashes of the removed records.
fn prune_code_history(
    store: &Store,
    write: &redb::WriteTransaction,
    next: &crate::store::Published,
    remove: &[Removal],
    start: u32,
) -> Result<BTreeSet<sp_core::H256>, StoreError> {
    let mut pending = write.open_table(crate::store::PENDING)?;
    let abandoned = abandoned(&pending, &write.open_table(crate::execution::EXECUTED)?, start)?;
    for (key, _) in &abandoned {
        let _ = pending.remove(key)?;
    }
    let mut waiting = Vec::new();
    for row in pending.iter()? {
        let (key, record) = row?;
        waiting.push((key.value().0, record.value().range));
    }
    drop(pending);
    let _ = code::history::prune::<code::history::CodeHash>(
        &mut write.open_table(code::history::IDENTITIES)?,
        &next.catalogue,
        &waiting,
        removed(remove, &abandoned),
    )?;
    // reason: a former override's facts can become unused without deleting a recorded identity.
    crate::runtime::follow_code(write, store)?;
    let _ = code::history::prune::<code::history::HeapPages>(
        &mut write.open_table(<code::history::HeapPages as code::history::Family>::TABLE)?,
        &next.catalogue,
        &waiting,
        removed(remove, &abandoned),
    )?;
    Ok(abandoned.into_iter().map(|(_, record)| record.file.hash()).collect())
}

/// Whether no kept history reads `removal`: neither the `required` ranges of its entry nor the
/// `merkle` ranges overlap it.
fn unrequired(
    removal: &Removal,
    required: &BTreeMap<Entry, Vec<RangeInclusive<u32>>>,
    merkle: &[RangeInclusive<u32>],
) -> bool {
    let Removal { kind, from, range: held, file: _, previously_private: _ } = removal;
    let file::Domain { first: _, last: to } = file::domain(kind, held);
    let keep = match kind {
        Kind::Storage(file::Storage::Snapshot(entry)) => required
            .get(entry)
            .is_some_and(|ranges| ranges.iter().any(|range| range.contains(from))),
        Kind::Storage(file::Storage::Changes(entry)) => required.get(entry).is_some_and(|ranges| {
            ranges.iter().any(|range| *from <= *range.end() && to > *range.start())
        }),
        Kind::Chain(file::Chain::Merkle) => {
            let own = held.blocks();
            merkle.iter().any(|range| own.start() <= range.end() && own.end() >= range.start())
        }
        Kind::Chain(file::Chain::Block) => false,
    };
    !keep
}

/// Whether the private predecessor needs a file that the public window can discard.
fn replay_retains(
    removal: &Removal,
    parent: u32,
    floors: &BTreeMap<Entry, ReplayAnchor>,
    runtime_code: &[Entry],
) -> bool {
    let Removal { kind, from, range, file: _, previously_private: _ } = removal;
    match kind {
        Kind::Storage(file::Storage::Snapshot(entry @ (Entry::Main(_) | Entry::Child(_)))) => {
            match floors.get(entry) {
                Some(ReplayAnchor::Absent) => false,
                Some(ReplayAnchor::Snapshot(at)) => *from >= parent || from == at,
                None => *from >= parent,
            }
        }
        Kind::Storage(file::Storage::Changes(entry @ (Entry::Main(_) | Entry::Child(_)))) => {
            let file::Domain { first: _, last } = file::domain(kind, range);
            // reason: a snapshot at the parent already includes every write through it.
            match floors.get(entry) {
                Some(ReplayAnchor::Absent) => false,
                Some(ReplayAnchor::Snapshot(at)) => last > *at,
                None => last >= parent,
            }
        }
        Kind::Chain(file::Chain::Merkle) => {
            let own = range.blocks();
            own.contains(&parent)
                || floors.iter().any(|(entry, anchor)| {
                    !runtime_code.contains(entry)
                        && matches!(anchor, ReplayAnchor::Snapshot(at) if own.contains(at))
                })
        }
        Kind::Storage(_) | Kind::Chain(file::Chain::Block) => false,
    }
}

/// The kind and range of each file and waiting record a pass removes.
fn removed<'removals>(
    remove: &'removals [Removal],
    abandoned: &'removals [((Kind, u32), file::Record)],
) -> impl Iterator<Item = (&'removals Kind, &'removals file::Range)> {
    remove
        .iter()
        .map(|removal| (&removal.kind, &removal.range))
        .chain(abandoned.iter().map(|((kind, _), record)| (kind, &record.range)))
}

/// Removes the content-named files of the store's directory that [`unlink`] finds unreferenced:
/// those a crash between a recording or removal transaction and its file operations leaves, and
/// replaced files a pin kept.
pub(crate) fn unreferenced(store: &Store) -> Result<(), StoreError> {
    let mut held = Vec::new();
    for entry in fs::read_dir(&store.core().directory).map_err(StoreError::Inspect)? {
        let entry = entry.map_err(StoreError::Inspect)?;
        let kind = entry.file_type().map_err(StoreError::Inspect)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let is_hash_name = name.len() == HASH_NAME_LEN
            && name.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        if is_hash_name && regular(kind) {
            let mut hash = sp_core::H256::zero();
            hex::decode_to_slice(name, hash.as_mut())
                .expect("the name was checked to be 64 lowercase hex digits just above");
            held.push(hash);
        }
    }
    unlink(store, held)
}

/// Whether `kind`, the type directory enumeration reports without following a link, is a regular
/// file, the only kind of name a writer leaves.
fn regular(kind: fs::FileType) -> bool {
    let device = kind.is_block_device() || kind.is_char_device();
    let channel = kind.is_fifo() || kind.is_socket();
    let special = device || channel;
    !(kind.is_dir() || kind.is_symlink() || special)
}

/// The waiting records pruning removes: a waiting record is abandoned iff the blocks that the
/// waiting records and executed ranges join to its own without a gap end below the window's
/// first block `start`. An execution's waiting records form one such interval, based at its
/// starting state and joined by the ranges it executed, so they leave all together, once
/// validation, which starts at the window, can no longer join any of them; while any reaches the
/// window every one stays, since a later record reads the unchanged entries of the earlier ones,
/// and once they join, the view's pruning keeps what the window reads.
fn abandoned(
    pending: &impl ReadableTable<(Kind, u32), file::Record>,
    executed: &impl ReadableTable<u32, u32>,
    start: u32,
) -> Result<Waiting, StoreError> {
    let mut rows = Vec::new();
    for row in pending.iter()? {
        let (key, record) = row?;
        rows.push((key.value(), record.value()));
    }
    let mut joined: Vec<_> = rows
        .iter()
        .map(|(_, record)| record.range.blocks())
        .chain(
            crate::execution::validation::ranges(executed)?
                .into_iter()
                .map(|(first, end)| first..=end),
        )
        .collect();
    coalesce(&mut joined);
    Ok(rows.into_iter().filter(|(_, record)| ends_below(&joined, record, start)).collect())
}

/// Whether the run of `joined` that holds `record`'s first block ends below `start`.
fn ends_below(joined: &[RangeInclusive<u32>], record: &file::Record, start: u32) -> bool {
    let first = *record.range.blocks().start();
    let joining = joined.partition_point(|blocks| *blocks.start() <= first);
    joining.checked_sub(1).and_then(|at| joined.get(at)).is_some_and(|blocks| *blocks.end() < start)
}

/// Unlinks each of `files` that no files-table or pending row or pin names: the one rule by which
/// a kept file leaves the directory, whether pruning abandoned a pending record, its identity
/// retired or a crash left it unreferenced. A packed file holds
/// the regions of several rows, so it leaves only with the last row naming it. Only a removal
/// changes the directory's names, so only a removal syncs it.
pub(crate) fn unlink(
    store: &Store,
    files: impl IntoIterator<Item = sp_core::H256>,
) -> Result<(), StoreError> {
    let read = store.core().db.begin_read()?;
    let mut referenced = BTreeSet::new();
    for table in [FILES, crate::store::PENDING] {
        for row in read.open_table(table)?.iter()? {
            let (_, file) = row?;
            let _ = referenced.insert(file.value().file.hash());
        }
    }
    drop(read);
    {
        let pins = store.core().pins.lock();
        for (hash, identity) in pins.iter() {
            if identity.strong_count() != 0 {
                let _ = referenced.insert(*hash);
            }
        }
    }
    let mut removed = false;
    for hash in files {
        if !referenced.contains(&hash) {
            crate::pin::remove(store, &hash)?;
            store.core().checked.lock().remove(&hash);
            removed = true;
        }
    }
    if removed {
        crate::close::synced(&store.core().directory, &store.core().writes);
    }
    Ok(())
}

/// Drains only retired identities, unlinking through [`unlink`] each whose owner row no longer
/// names it and that no live identity holds. Also unlinks applied node journals no publication
/// pins. Startup separately scans for crash-created orphans.
pub(crate) fn retired(
    store: &Store,
    _files: &parking_lot::RwLockWriteGuard<'_, ()>,
) -> Result<(), StoreError> {
    let core = store.core();
    crate::nodes::file::reap(&core.directory, &core.readers, &core.retired_nodes)?;
    let queued = core.retired.lock().take();
    if queued.is_empty() {
        return Ok(());
    }
    let mut rows = queued.into_iter();
    let mut unowned = Vec::new();
    if let Err(error) = decide(store, &mut rows, &mut unowned) {
        unowned.extend(rows);
        return requeue(store, unowned, error);
    }
    let _ = store.core().fault(crate::store::Site::Unlink);
    if let Err(error) = unlink(store, unowned.iter().map(|row| row.hash)) {
        return requeue(store, unowned, error);
    }
    Ok(())
}

/// Adds to `unowned` each of `rows` whose owner row no longer names its file and that no live
/// identity holds; a live identity retires again, so its own drop queues it. On an error the
/// row being decided is in `unowned` and the undecided ones remain in `rows`.
fn decide(
    store: &Store,
    rows: &mut impl Iterator<Item = crate::pin::RetiredRow>,
    unowned: &mut Vec<crate::pin::RetiredRow>,
) -> Result<(), StoreError> {
    // A failed commit may have applied a replacement without installing publication.
    let read = store.core().db.begin_read()?;
    let files = read.open_table(FILES)?;
    for retired in rows {
        let current = match files.get(retired.owner.clone()) {
            Ok(row) => row.is_some_and(|row| row.value().file.hash() == retired.hash),
            Err(error) => {
                unowned.push(retired);
                return Err(StoreError::from(error));
            }
        };
        if current {
            continue;
        }
        // reason: the guard ends before the upgraded identity can drop, since its Drop takes it.
        #[expect(
            clippy::disallowed_types,
            reason = "the pin table holds weak handles to files a reader may still hold"
        )]
        let live = store.core().pins.lock().get(&retired.hash).and_then(std::sync::Weak::upgrade);
        if let Some(identity) = live {
            identity.retire();
            continue;
        }
        unowned.push(retired);
    }
    Ok(())
}

/// Returns `rows` to the retired queue and fails with `error`.
fn requeue(
    store: &Store,
    rows: Vec<crate::pin::RetiredRow>,
    error: StoreError,
) -> Result<(), StoreError> {
    store.core().retired.lock().extend(rows);
    Err(error)
}
