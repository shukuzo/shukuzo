use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::FileTypeExt as _;
use std::sync::Arc;

use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::merkle::Entry;
use sp_storage::well_known_keys;

use crate::code::{self, declared};
use crate::file::{self, Kind};
use crate::pruning::Pruning;
use crate::{Store, StoreError};

const PRUNE_SELECTIONS: usize = 2;

/// The length of a content-named file's name: a hex-encoded 32-byte hash.
const HASH_NAME_LEN: usize = 64;

#[cfg(test)]
pub(crate) mod tests;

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

/// The window's committed part: from the finalized head's first kept block, so every finalized
/// reader keeps its states, through the committed head.
pub(crate) fn committed(
    published: &crate::store::Published,
    states: Option<core::num::NonZeroU32>,
) -> Option<RangeInclusive<u32>> {
    let head = published.finalized()?;
    let end = match published.committed {
        Some(committed) => committed.number(),
        None => head.number(),
    };
    Some(first(&head, states, published.first_kept)..=end)
}

/// The first block whose body pruning keeps: the publication's body floor, no higher than the
/// lowest leased block. A body is kept apart from its block's state, so this is above or below
/// the window's first block.
pub(crate) fn first_body(store: &Store, published: &crate::store::Published) -> u32 {
    let bodies = published.first_body(store.pruning(), store.pin_floor());
    leased_floor(store, bodies)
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

/// The window's first block below the finalized `head`. Widening grows from the first kept
/// block; it never restores removed history.
pub(crate) fn first(
    head: &crate::store::FinalHead,
    states: Option<core::num::NonZeroU32>,
    first_kept: u32,
) -> u32 {
    let count = states.map(core::num::NonZeroU32::get).unwrap_or(0);
    shukuzo_kernel::blocks::floor(head.number(), count, first_kept)
}

/// Holds closing for at most two catalogue selections, reading each file to remove
/// once per selection, then commits and unlinks the files and returns the first kept block.
/// A second revision change returns `None`, pruning nothing, so
/// finality cannot keep the closing slot indefinitely; the next closing prunes again.
///
/// Every removal commits under the removal claim over the leases of the blocks whose history it
/// removes, the blocks below the window's first block. A fresh such lease waits out the pass's
/// durable commits and their installs, then reads a publication that refuses its block. A lease taken
/// since the selection makes the claim fail, and the next selection keeps what it reads; only a
/// lease below the selected first block taken in that interval does, since a lease present at the
/// selection lowers the first block to its own, so readers of the window never hold pruning off.
pub(crate) fn prune(store: &Store) -> Result<Option<u32>, StoreError> {
    for _ in 0..PRUNE_SELECTIONS {
        if let Some(start) = selected(store)? {
            return Ok(Some(start));
        }
    }
    Ok(None)
}

/// Sorts `ranges` and joins each overlapping or adjacent pair in place.
pub(crate) fn coalesce(ranges: &mut Vec<RangeInclusive<u32>>) {
    ranges.sort_unstable_by_key(|range| *range.start());
    ranges.dedup_by(|next, previous| crate::availability::merge_adjacent(next, previous));
}

/// A file the selection removes from the catalogue.
struct Removal {
    kind: Kind,
    from: u32,
    range: file::Range,
    file: file::File,
    previously_private: bool,
}

/// Whether pruning leaves the file of `kind` at `from` with the blocks `range`, given the first
/// block `start` its kind keeps, each entry's snapshot floor, the runtime code entries and the
/// closing parent.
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
        let row = files.get(&(kind.clone(), *from)).expect("the selection read this file");
        let reader = row.held(&store.chain().genesis_hash(), kind).owned().into_sized()?;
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

/// Whether files of `kind` follow the body window.
pub(crate) fn holds_bodies(kind: &Kind) -> bool {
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

/// Execution needs the window's parent and the next close needs its parent's parent.
fn code_start(start: u32, closing: Option<u32>) -> u32 {
    closing.unwrap_or(start).min(start).saturating_sub(1)
}

/// The latest raw anchors for kept state and the sources of the next close.
fn snapshot_floors(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    start: u32,
    bodies: u32,
    closing: Option<u32>,
    head: u32,
    runtime_code: &[Entry],
) -> Result<BTreeMap<Entry, u32>, StoreError> {
    let states = floor(start, closing);
    let bodies = (bodies, floor(bodies, closing));
    let files = &published.published.catalogue;
    let mut roots = None;
    let mut floors = BTreeMap::new();
    for kind in files.kinds() {
        let Kind::Storage(file::Storage::Snapshot(entry)) = kind else { continue };
        let last = match entry {
            Entry::Extrinsics if bodies.0 < head => bodies.1,
            Entry::Main(_) if runtime_code.contains(entry) => code_start(start, closing),
            Entry::Main(_) | Entry::Child(_) => states,
            Entry::Extrinsics | Entry::Index(_) => continue,
        };
        if let Some(((_, at), _)) = files.range(kind, ..=last).next_back()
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
    Ok(!crate::state::kept::child_held(state, &genesis, state.layers(block), &child)?)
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
    for kind in files.kinds() {
        let Kind::Storage(file::Storage::Snapshot(entry @ (Entry::Main(_) | Entry::Child(_)))) =
            kind
        else {
            continue;
        };
        // A key transition compares two declarations. The private parent state uses the
        // code that executed it, which comes from the state before that parent.
        let at = if matches!(entry, Entry::Main(key) if key.bytes() == well_known_keys::CODE) {
            last.min(parent.saturating_sub(1))
        } else {
            last
        };
        let Some(((_, at), _)) = files.range(kind, ..=at).next_back() else { continue };
        let anchor = if absent_child(store, published, entry, parent, &mut roots)? {
            ReplayAnchor::Absent
        } else {
            ReplayAnchor::Snapshot(*at)
        };
        let _ = floors.insert(entry.clone(), anchor);
    }
    Ok(floors)
}

fn removals(
    files: &crate::store::Catalogue,
    start: u32,
    bodies: u32,
    floors: &BTreeMap<Entry, u32>,
    runtime_code: &[Entry],
    closing: Option<u32>,
) -> Vec<Removal> {
    let mut remove = Vec::new();
    for kind in files.kinds() {
        let start = match kind {
            Kind::Chain(file::Chain::Block) => continue,
            Kind::Storage(file::Storage::Snapshot(entry) | file::Storage::Changes(entry))
                if runtime_code.contains(entry) =>
            {
                code_start(start, closing)
            }
            Kind::Storage(_) if holds_bodies(kind) => bodies,
            Kind::Storage(_) | Kind::Chain(file::Chain::Merkle) => start,
        };
        for ((_, from), record) in files.range(kind, ..start) {
            let file::Record { file, range, crc: _, writes: _ } = record.record();
            if !retains(kind, *from, range, start, floors, runtime_code, closing) {
                remove.push(Removal {
                    kind: kind.clone(),
                    from: *from,
                    range: range.clone(),
                    file: *file,
                    previously_private: false,
                });
            }
        }
    }
    remove
}

pub(crate) fn leased_floor(store: &Store, start: u32) -> u32 {
    match store.core().leased() {
        Some(leased) => start.min(leased),
        None => start,
    }
}

fn selected(store: &Store) -> Result<Option<u32>, StoreError> {
    let published = store.core().published.load_full();
    let Some(window) = window(store, &published.published) else {
        return Err(StoreError::MissingHead);
    };
    let (start, head) = window.into_inner();
    let start = leased_floor(store, start);
    if store.pruning() == &Pruning::default() {
        let revision = published.published.revision;
        drop(published);
        return settled(store, revision, start);
    }
    let bodies = first_body(store, &published.published);
    let read = &published.read;
    let closing = crate::close::start_at(
        read,
        published.published.committed.as_ref(),
        &read.open_table(crate::store::METADATA)?,
        store.chain().blocks_per_file(),
    )?
    .map(crate::close::HistoryStart::flat);
    let (files, revision) = (published.published.catalogue.clone(), published.published.revision);
    // reason: the state at the window's first block below the head reads each entry's latest
    // snapshot at or before it, the changes files after that snapshot and the merkle values at
    // it, so the window keeps them, as the SDK's state pruning keeps the window's states; an
    // index reads only its own files over the window's blocks, so it has no floor.
    // A kept state at the flat head can later be read from files after the drain moves ahead,
    // so it needs the same anchors when the window holds only that head. The next close continues
    // each entry from the last closed block, so a window risen past it keeps them from there.
    // reason: code prerequisites, the SDK `RuntimeCode` pair `:code` and `:heappages`, keep their
    // sources and code history for every kept block and its execution parent, never merkle files
    // solely for themselves.
    let runtime_code = [well_known_keys::CODE, well_known_keys::HEAP_PAGES]
        .map(|key| Entry::Main(Entry::of(key).into_owned()));
    let floors = snapshot_floors(store, &published, start, bodies, closing, head, &runtime_code)?;
    let mut remove = removals(&files, start, bodies, &floors, &runtime_code, closing);
    crate::probe::reach(crate::probe::Site::PruneSelected);
    // Dependencies are prepared before excluding file readers; the revision is checked below.
    if remove.is_empty() {
        return settled(store, revision, start);
    }
    // reason: only records outside every public window and prerequisite can become replay-only.
    let replay = separate_replay(store, &published, &mut remove, start, closing, &runtime_code)?;
    drop(published);
    // reason: the captured catalogue owns the removed files' identities, so their keys are read
    // before readers are excluded; a selection gone stale derives in vain and selects again.
    let derived = derive_points(store, &files, &remove)?;
    let files_guard = store.core().files.write();
    if store.core().published.load().published.revision != revision {
        return retired(store, &files_guard).map(|()| None);
    }
    if remove.is_empty() && replay.hidden.is_empty() {
        return retired(store, &files_guard).map(|()| Some(start));
    }
    // reason: the captured catalogue owns the selected identities, which retire only once the
    // last publication naming them drops, before this run's unlink pass.
    drop(files);
    let retiring = pin_removals(store, &remove)?;
    crate::probe::reach(crate::probe::Site::PrunePublishing);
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
    hash: [u8; crate::store::blockchain::HASH_BYTES],
}

const _: () = assert!(
    size_of::<ReplayFile>() == size_of::<(Kind, u32)>() + crate::store::blockchain::HASH_BYTES,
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
    let recorded = published.read.open_table(crate::store::REPLAY_FILES)?;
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
    crate::store::catalogue_changed(&mut catalogue_revision)?;
    // reason: removing only bodies leaves the state floor in place.
    // A later pass can select below the recorded floor under a lease.
    if let Some(floor) = floor {
        let _ =
            write.open_table(crate::store::METADATA)?.insert(crate::store::FIRST_KEPT, floor)?;
    }
    // reason: `derived` has one entry for each selected removal.
    let remaining = remove
        .iter()
        .zip(derived)
        .filter(|(removal, _)| !bodies_removed || !holds_bodies(&removal.kind));
    let state =
        (if forgetting { Some(store.core().state.begin_write()) } else { None }).transpose()?;
    forget_removals(store, &mut next, &write, state, remaining)?;
    {
        let mut marked = write.open_table(crate::store::REPLAY_FILES)?;
        record_retirements(&mut marked, &mut next.catalogue, &hidden)?;
        marked.retain(|key, hash| {
            next.catalogue.get(&key).is_some_and(|row| row.record().file.hash().0 == hash)
        })?;
    }
    prune_code_history(store, &write, &next, remove)?;
    drop(catalogue_revision);
    store.commit_flushed(write, next)?;
    drop((claim, writing));
    for identity in retiring {
        identity.retire();
    }
    retired(store, files_guard)?;
    Ok(Some(start))
}

/// Drops the remaining catalogue rows and flushes any flat routes they no longer back.
fn forget_removals<
    'removal,
    I: Iterator<Item = (&'removal Removal, Option<crate::point::ChangesKeys<'static>>)>,
>(
    store: &Store,
    next: &mut crate::store::Published,
    write: &redb::WriteTransaction,
    state: Option<redb::WriteTransaction>,
    removals: I,
) -> Result<(), StoreError> {
    let mut files = write.open_table(crate::store::FILES)?;
    {
        let mut flat = match &state {
            Some(state) => Some(crate::state::flat::Tables::open(state)?),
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
                crate::point::forget(store.core(), flat, &next.catalogue, entry, point)?;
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
    let mut marked = bound.open_table(crate::store::REPLAY_FILES)?;
    record_retirements(&mut marked, &mut next.catalogue, hidden)?;
    let mut body_rows = None;
    for Removal { kind, from, range: _, file, previously_private } in remove {
        if holds_bodies(kind) {
            let rows = match &mut body_rows {
                Some(rows) => rows,
                None => {
                    crate::store::catalogue_changed(
                        &mut bound.open_table(crate::store::CATALOGUE_REVISION)?,
                    )?;
                    body_rows.insert(bound.open_table(crate::store::FILES)?)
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
    marked: &mut redb::Table<'_, (Kind, u32), [u8; crate::store::blockchain::HASH_BYTES]>,
    catalogue: &mut crate::store::Catalogue,
    hidden: &[ReplayFile],
) -> Result<(), StoreError> {
    for ReplayFile { key, hash } in hidden {
        let _ = marked.insert(key, hash)?;
        catalogue.retire(key, hash);
    }
    Ok(())
}

/// Retire code and heap identities when their last source leaves.
fn prune_code_history(
    store: &Store,
    write: &redb::WriteTransaction,
    next: &crate::store::Published,
    remove: &[Removal],
) -> Result<(), StoreError> {
    let removed = remove.iter().map(|removal| (&removal.kind, &removal.range));
    let forgotten = code::history::prune::<code::history::CodeHash, _>(
        &mut write.open_table(code::history::IDENTITIES)?,
        &next.catalogue,
        removed.clone(),
    )?;
    // reason: facts of code run before a block recorded it go unused with no identity deleted.
    crate::runtime::follow_code(write, store)?;
    if forgotten {
        declared::fold(write, store)?;
    }
    let _ = code::history::prune::<code::history::HeapPages, _>(
        &mut write.open_table(<code::history::HeapPages as code::history::Family>::TABLE)?,
        &next.catalogue,
        removed,
    )?;
    Ok(())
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

/// Removes the content-named files of the store's directory that [`unlink`] finds unreferenced:
/// those a crash between a recording or removal transaction and its file operations leaves, and
/// replaced files a pin kept.
pub(crate) fn unreferenced(store: &Store) -> Result<(), StoreError> {
    let mut held = Vec::new();
    let directory = &store.core().directory;
    for entry in fs::read_dir(directory).map_err(crate::error::access(directory))? {
        let entry = entry.map_err(crate::error::access(directory))?;
        let kind = entry.file_type().map_err(crate::error::access(&entry.path()))?;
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

/// Unlinks files that no catalogue row or pin names. A packed file holds
/// the regions of several rows, so it leaves only with the last row naming it. Only a removal
/// changes the directory's names, so only a removal syncs it. No files, no read.
pub(crate) fn unlink<Files: IntoIterator<Item = sp_core::H256>>(
    store: &Store,
    files: Files,
) -> Result<(), StoreError> {
    let mut files = files.into_iter().peekable();
    if files.peek().is_none() {
        return Ok(());
    }
    let read = store.core().db.begin_read()?;
    let mut referenced = BTreeSet::new();
    for row in read.open_table(crate::store::FILES)?.iter()? {
        let (_, file) = row?;
        let _ = referenced.insert(file.value().file.hash());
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
/// names it and that no live identity holds. Startup separately scans for crash-created orphans.
pub(crate) fn retired(
    store: &Store,
    _files: &parking_lot::RwLockWriteGuard<'_, ()>,
) -> Result<(), StoreError> {
    let core = store.core();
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
    store.core().reach(crate::store::Site::Unlink);
    if let Err(error) = unlink(store, unowned.iter().map(|row| row.hash)) {
        return requeue(store, unowned, error);
    }
    Ok(())
}

/// Adds to `unowned` each of `rows` whose owner row no longer names its file and that no live
/// identity holds; a live identity retires again, so its own drop queues it. On an error the
/// row being decided is in `unowned` and the undecided ones remain in `rows`.
fn decide<Rows: Iterator<Item = crate::pin::RetiredRow>>(
    store: &Store,
    rows: &mut Rows,
    unowned: &mut Vec<crate::pin::RetiredRow>,
) -> Result<(), StoreError> {
    // A failed commit may have applied a replacement without installing publication.
    let read = store.core().db.begin_read()?;
    let files = read.open_table(crate::store::FILES)?;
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
