use core::ops::{ControlFlow, RangeInclusive};
use std::collections::BTreeSet;
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, Key};

use crate::file::Kind;
use crate::finality::Finalized;
use crate::store::{Core, Published};
use crate::{Store, StoreError, file};
use shukuzo_core::memory::{Budget, Charge};

/// The most ranges a main or child entry's check refuses: those below its floor, past the closed
/// files and inside the unvalidated blocks.
const REFUSED_RANGES: usize = 3;

/// A source boundary and the selected entries that are available or proved absent.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The first block the row describes.
    pub at: u32,
    /// The entries available from that block.
    pub available: Arc<Inventory>,
    /// The entries known absent from that block.
    pub absent: Arc<Inventory>,
}

// A row is held for each change point of a history.
const _: () = assert!(size_of::<Row>() == 24);

pub(crate) mod selection;

/// An immutable admitted entry set.
pub struct Inventory {
    entries: Vec<Entry>,
    charge: Charge,
}

impl Inventory {
    /// Copies a sorted unique entry set under admission kept by its final shared owner.
    pub fn new(
        source: &BTreeSet<Entry>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Arc<Self>, StoreError> {
        let charge = crate::import::charge(budget, Self::resident(source.iter())?)?;
        let mut entries = Self::buffer(source.len())?;
        entries.extend(source.iter().cloned());
        Ok(Arc::new(Self { entries, charge }))
    }

    fn owned(source: BTreeSet<Entry>, budget: Option<&Arc<Budget>>) -> Result<Self, StoreError> {
        let charge = crate::import::charge(budget, Self::resident(source.iter())?)?;
        let mut entries = Self::buffer(source.len())?;
        entries.extend(source);
        Ok(Self { entries, charge })
    }

    /// The bytes a shared set of `entries` holds: its owner, its slots and each entry's own.
    pub(crate) fn resident<'entry>(
        entries: impl Iterator<Item = &'entry Entry>,
    ) -> Result<usize, StoreError> {
        let mut bytes = size_of::<Self>() + 2 * size_of::<usize>();
        for entry in entries {
            let owned = owned_entry_bytes(entry)?;
            let Some(total) =
                bytes.checked_add(size_of::<Entry>()).and_then(|bytes| bytes.checked_add(owned))
            else {
                return Err(StoreError::SizeOverflow);
            };
            bytes = total;
        }
        Ok(bytes)
    }

    /// Room for exactly `count` entries, whose bytes the caller has charged: an exact reservation
    /// records the requested capacity, whatever the allocator grants.
    fn buffer(count: usize) -> Result<Vec<Entry>, StoreError> {
        let mut entries = Vec::new();
        let reserved = entries.try_reserve_exact(count);
        let Ok(()) = reserved else { return Err(StoreError::OutOfMemory) };
        Ok(entries)
    }

    /// Whether the set holds `entry`.
    pub fn contains(&self, entry: &Entry) -> bool {
        self.entries.binary_search(entry).is_ok()
    }

    pub(crate) fn intersection<'call>(
        &'call self,
        other: &'call BTreeSet<Entry>,
    ) -> impl Iterator<Item = &'call Entry> {
        // reason: a store-wide set meets one requested entry on most reads, so the smaller side
        // drives the walk and the larger answers each step by search.
        let (own, theirs) = if other.len() < self.as_slice().len() {
            (None, Some(other.iter().filter(|entry| self.contains(entry))))
        } else {
            (Some(self.as_slice().iter().filter(|entry| other.contains(*entry))), None)
        };
        own.into_iter().flatten().chain(theirs.into_iter().flatten())
    }

    fn matches(&self, other: &BTreeSet<Entry>) -> bool {
        self.as_slice().iter().eq(other.iter())
    }

    /// The entries of the set, sorted.
    pub fn as_slice(&self) -> &[Entry] {
        &self.entries
    }

    /// The entries of the set, sorted, one by one.
    pub fn iter(&self) -> core::slice::Iter<'_, Entry> {
        self.entries.iter()
    }
}

impl<'inventory> IntoIterator for &'inventory Inventory {
    type Item = &'inventory Entry;
    type IntoIter = core::slice::Iter<'inventory, Entry>;

    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}

impl PartialEq<BTreeSet<Entry>> for Inventory {
    fn eq(&self, other: &BTreeSet<Entry>) -> bool {
        self.matches(other)
    }
}

fn owned_entry_bytes(entry: &Entry) -> Result<usize, StoreError> {
    match entry {
        Entry::Index(path) => {
            let Some(mut bytes) = path.segments.capacity().checked_mul(size_of::<String>()) else {
                return Err(StoreError::SizeOverflow);
            };
            for segment in &path.segments {
                let Some(total) = bytes.checked_add(segment.capacity()) else {
                    return Err(StoreError::SizeOverflow);
                };
                bytes = total;
            }
            Ok(bytes)
        }
        Entry::Main(_) | Entry::Child(_) | Entry::Extrinsics => entry_bytes(entry),
    }
}

impl PartialEq for Inventory {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl core::fmt::Debug for Inventory {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        self.entries.fmt(f)
    }
}

/// Which entries a selection reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Report {
    /// The requested entries.
    Requested,
    /// Every filed entry, beside the requested ones.
    All,
}

/// The entries a selection names and which entries it reports.
#[derive(Clone, Copy)]
pub(crate) struct Request<'entries> {
    /// The entries the caller names.
    pub requested: &'entries BTreeSet<Entry>,
    /// Which entries the selection reports.
    pub report: Report,
}

/// Availability change points and their shared admitted entry sets.
pub struct Rows {
    points: Vec<Row>,
    charge: Charge,
}

impl Rows {
    pub(crate) fn new(budget: Option<&Arc<Budget>>) -> Result<Self, StoreError> {
        Ok(Self {
            points: Vec::new(),
            charge: crate::import::charge(budget, size_of::<Self>() + 2 * size_of::<usize>())?,
        })
    }

    pub(crate) fn push(
        &mut self,
        at: u32,
        available: BTreeSet<Entry>,
        absent: BTreeSet<Entry>,
        available_charge: Charge,
        absent_charge: Charge,
    ) -> Result<(), StoreError> {
        let available = Inventory::owned(available, available_charge.budget())?;
        let absent = Inventory::owned(absent, absent_charge.budget())?;
        drop(available_charge);
        drop(absent_charge);
        self.reserve()?;
        let prior = self.points.last();
        let available = shared_entries(available, prior.map(|row| &row.available));
        let absent = shared_entries(absent, prior.map(|row| &row.absent));
        self.points.push(Row { at, available, absent });
        Ok(())
    }

    fn reserve(&mut self) -> Result<(), StoreError> {
        if self.points.len() == self.points.capacity() {
            let more = self.points.capacity().max(1);
            self.charge.reserve(&mut self.points, more)?;
        }
        Ok(())
    }

    /// The change points, in order.
    pub fn as_slice(&self) -> &[Row] {
        &self.points
    }

    /// The change points, in order, one by one.
    pub fn iter(&self) -> core::slice::Iter<'_, Row> {
        self.points.iter()
    }
}

impl<'rows> IntoIterator for &'rows Rows {
    type Item = &'rows Row;
    type IntoIter = core::slice::Iter<'rows, Row>;

    fn into_iter(self) -> Self::IntoIter {
        self.points.iter()
    }
}

impl PartialEq for Rows {
    fn eq(&self, other: &Self) -> bool {
        self.points == other.points
    }
}

impl core::fmt::Debug for Rows {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        self.points.fmt(f)
    }
}

/// One insertion can allocate one eleven-slot B-tree node and its twelve child edges.
pub(crate) fn tree_bytes<T>(count: usize) -> Result<usize, StoreError> {
    let Some(bytes) = size_of::<T>()
        .checked_mul(11)
        .and_then(|bytes| bytes.checked_add(16 * size_of::<usize>()))
        .and_then(|bytes| bytes.checked_mul(count))
    else {
        return Err(StoreError::SizeOverflow);
    };
    Ok(bytes)
}

pub(crate) fn entry_bytes(entry: &Entry) -> Result<usize, StoreError> {
    match entry {
        Entry::Main(Key::Short(key)) | Entry::Child(key) => Ok(key.len()),
        Entry::Index(path) => {
            let Some(mut bytes) = path.segments.len().checked_mul(size_of::<String>()) else {
                return Err(StoreError::SizeOverflow);
            };
            for segment in &path.segments {
                let Some(total) = bytes.checked_add(segment.len()) else {
                    return Err(StoreError::SizeOverflow);
                };
                bytes = total;
            }
            Ok(bytes)
        }
        Entry::Main(Key::Prefix(_) | Key::ChildRoots) | Entry::Extrinsics => Ok(0),
    }
}

pub(crate) fn insert(
    entries: &mut BTreeSet<Entry>,
    entry: &Entry,
    charge: &mut Charge,
) -> Result<(), StoreError> {
    if !entries.contains(entry) {
        let Some(bytes) = tree_bytes::<Entry>(1)?.checked_add(entry_bytes(entry)?) else {
            return Err(StoreError::SizeOverflow);
        };
        charge.grow(bytes)?;
        let _ = entries.insert(entry.clone());
    }
    Ok(())
}

pub(crate) fn entries<'entry>(
    entries: impl IntoIterator<Item = &'entry Entry>,
    charge: &mut Charge,
) -> Result<BTreeSet<Entry>, StoreError> {
    let mut result = BTreeSet::new();
    for entry in entries {
        insert(&mut result, entry, charge)?;
    }
    Ok(result)
}

fn shared_entries(owned: Inventory, prior: Option<&Arc<Inventory>>) -> Arc<Inventory> {
    if let Some(prior) = prior.filter(|prior| {
        crate::import::same(prior.charge.budget(), owned.charge.budget())
            && prior.entries == owned.entries
    }) {
        drop(owned);
        return Arc::clone(prior);
    }
    Arc::new(owned)
}

/// Refuses an empty requested block range.
pub(crate) fn nonempty(blocks: &RangeInclusive<u32>) -> Result<(), StoreError> {
    if blocks.is_empty() {
        return Err(StoreError::InvalidRange);
    }
    Ok(())
}

/// Refuses an empty requested block range or one past `last`.
pub(crate) fn through(blocks: &RangeInclusive<u32>, last: u32) -> Result<(), StoreError> {
    nonempty(blocks)?;
    if *blocks.end() > last {
        return Err(StoreError::MissingHistory { block: (*blocks.start()).max(last + 1) });
    }
    Ok(())
}

/// Refuses an empty requested block range or one past `head`, the finalized header a read is at.
pub fn requested(blocks: &RangeInclusive<u32>, head: &Finalized) -> Result<(), StoreError> {
    through(blocks, head.header().number)
}

/// The proof that the store keeps one entry's history at one block, and the read of a key there.
///
/// Built by `sources` from the committed tables and file identities serving the block. No other
/// code builds one:
///
/// ```compile_fail,E0451
/// let sources = shukuzo_store::availability::Sources { block: 0 };
/// ```
pub struct Sources {
    core: Arc<Core>,
    chain: sp_core::H256,
    entry: Entry,
    block: u32,
    published: Arc<crate::store::Committed>,
}

impl core::fmt::Debug for Sources {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Sources")
            .field("entry", &self.entry)
            .field("block", &self.block)
            .finish_non_exhaustive()
    }
}

/// Which write a point read reports for a flat row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provenance {
    /// The write the publication applied.
    Applied,
    /// The version's recorded block, checked against the first held write by a typed read.
    Reported,
}

impl Sources {
    /// The first retained write of the state component that serves this point.
    pub fn first_write(&self) -> u32 {
        self.published.published.first_write(self.block)
    }

    /// The oldest block the point reader needs to keep for its write provenance.
    pub fn capture_start(&self) -> u32 {
        let published = &self.published.published;
        if crate::state::kept::flat_available(published, self.block) {
            self.block
        } else {
            self.first_write().saturating_sub(1)
        }
    }

    /// The selected key's raw row, with its source reads and byte counts.
    pub fn row(
        &self,
        key: &[u8],
        provenance: Provenance,
        admit: &mut Charge,
    ) -> (Result<Option<file::Row>, StoreError>, crate::import::history::point::Reads) {
        if !matches!(self.entry, Entry::Child(_))
            && !matches!(&self.entry, Entry::Main(wanted) if *wanted == Entry::of(key))
        {
            return (Err(StoreError::InvalidPrefix), Vec::new());
        }
        crate::import::history::point::exact_in(
            &self.core,
            Arc::clone(&self.published),
            &self.chain,
            &self.entry,
            key,
            self.block,
            crate::import::history::point::Absent::Baseline,
            provenance,
            admit,
        )
    }
}

/// The sources of a read of `entry` at `block`, refused where the current publication keeps no
/// state at `block` ([`crate::store::Published::states`] through the finalized `head`): there
/// every entry is kept, and one holding no value is absent.
///
/// It takes the files guard as a recursive read, so a caller may already hold that guard for
/// reading, as code captures and per-call readers do; no caller may hold it for writing, which
/// only closing, pruning and pin retirement take, and none of them reads a point.
pub(crate) fn sources(
    store: &Store,
    entry: &Entry,
    block: u32,
    head: &Finalized,
) -> Result<Sources, StoreError> {
    // reason: as a capture does, the read leases its block before the files lock.
    let _lease_guard = store.core().lease(block);
    let published = {
        let _counting_guard = store.core().files.read_recursive();
        store.core().published.load_full()
    };
    sources_in(store, entry, block, head, &published)
}

/// Resolves the point from a statement's publication.
pub(crate) fn sources_in(
    store: &Store,
    entry: &Entry,
    block: u32,
    head: &Finalized,
    published: &Arc<crate::store::Committed>,
) -> Result<Sources, StoreError> {
    published.published.require_states(&(block..=block), head)?;
    Ok(Sources {
        core: Arc::clone(store.core()),
        chain: store.chain().genesis_hash(),
        entry: entry.clone(),
        block,
        published: Arc::clone(published),
    })
}

/// Whether `published` serves the chain's empty genesis body or a stored body at `block`: one from
/// its body floor through its committed head, or any before the store's first finalized head,
/// when pruning has removed nothing.
pub(crate) fn holds_body(store: &Store, published: &Published, block: u32) -> bool {
    let Some(head) = published.committed else { return true };
    let floor = published.first_body(store.pruning(), store.pin_floor());
    block == 0 || (floor..=head.number()).contains(&block)
}

/// Refuses the first captured row where a requested entry is unavailable.
pub fn require(rows: &Rows, entries: &BTreeSet<Entry>) -> Result<(), StoreError> {
    for Row { at: block, available, absent: _ } in rows {
        if !entries.iter().all(|entry| available.contains(entry)) {
            return Err(StoreError::MissingHistory { block: *block });
        }
    }
    Ok(())
}

/// Applies the captured state and body horizons independently.
pub(crate) fn window(
    rows: &mut Rows,
    states: u32,
    bodies: u32,
    through: u32,
) -> Result<(), StoreError> {
    for start in [states, bodies] {
        if start <= through {
            split(rows, start)?;
        }
    }
    rows.points.truncate(rows.as_slice().partition_point(|row| row.at <= through));
    let budget = rows.charge.budget();
    for row in &mut rows.points {
        if row.at >= states.max(bodies) {
            break;
        }
        let at = row.at;
        row.available = windowed_set(&row.available, at, states, bodies, budget)?;
        row.absent = windowed_set(&row.absent, at, states, bodies, budget)?;
    }
    rows.points
        .dedup_by(|next, prior| next.available == prior.available && next.absent == prior.absent);
    Ok(())
}

fn windowed_set(
    inventory: &Arc<Inventory>,
    at: u32,
    states: u32,
    bodies: u32,
    budget: Option<&Arc<Budget>>,
) -> Result<Arc<Inventory>, StoreError> {
    let kept = inventory
        .as_slice()
        .iter()
        .filter(|entry| at >= if matches!(entry, Entry::Extrinsics) { bodies } else { states });
    let mut working = crate::import::charge(budget, 0)?;
    Ok(Arc::new(Inventory::owned(entries(kept, &mut working)?, budget)?))
}

/// Bounds public state history to the validated prefix `published` carries, without discarding
/// the facts internal reconstruction uses. Headers and bodies are authenticated independently of
/// historical execution.
pub(crate) fn bound(
    rows: &mut Rows,
    published: &Published,
    through: u32,
) -> Result<(), StoreError> {
    let Some(hidden) = &published.unvalidated else { return Ok(()) };
    if *hidden.start() > through {
        return Ok(());
    }
    split(rows, *hidden.start())?;
    let Some(end) = hidden.end().checked_add(1) else {
        return Err(StoreError::BlockNumberOverflow);
    };
    if end <= through {
        split(rows, end)?;
    }
    let empty = Inventory::new(&BTreeSet::new(), rows.charge.budget())?;
    let bodies = Inventory::new(&BTreeSet::from([Entry::Extrinsics]), rows.charge.budget())?;
    for Row { at, available, absent } in &mut rows.points {
        if hidden.contains(at) {
            *available =
                Arc::clone(if available.contains(&Entry::Extrinsics) { &bodies } else { &empty });
            *absent =
                Arc::clone(if absent.contains(&Entry::Extrinsics) { &bodies } else { &empty });
        }
    }
    rows.points.dedup_by(|next, previous| {
        next.available == previous.available && next.absent == previous.absent
    });
    Ok(())
}

/// Makes `at` a change point of `rows` when they cover it, repeating the row in force there.
pub(crate) fn split(rows: &mut Rows, at: u32) -> Result<(), StoreError> {
    let position = rows.as_slice().partition_point(|row| row.at <= at);
    if let Some(row) = position.checked_sub(1).and_then(|index| rows.points.get(index))
        && row.at < at
    {
        let row =
            Row { at, available: Arc::clone(&row.available), absent: Arc::clone(&row.absent) };
        rows.reserve()?;
        #[expect(
            clippy::disallowed_methods,
            reason = "a partition point never exceeds the length of the list"
        )]
        rows.points.insert(position, row);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;

/// Keeps state in `rows` only where the store holds it:
/// `have_state_at(n) = n in window and (start <= n <= validated or W <= n <= head)`, the window being
/// the pruning window or every block of an archive, start the history start and W the warp
/// target. Bodies keep their own authenticated ranges below W.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn states(
    store: &Store,
    published: &Published,
    rows: &mut Rows,
    through: u32,
) -> Result<(), StoreError> {
    bound(rows, published, through)?;
    if let Some(kept) = crate::prune::window(store, published) {
        let bodies = published.first_body(store.pruning(), store.pin_floor());
        window(rows, *kept.start(), bodies, through)?;
    }
    Ok(())
}

/// Refuses `blocks` unless `published` keeps `entry` at each of them: a storage entry or an
/// Index where it keeps state ([`crate::store::Published::states`]), bodies from its first kept
/// block, since headers and bodies are authenticated apart from historical execution.
pub(crate) fn held(
    store: &Store,
    published: &Published,
    blocks: &RangeInclusive<u32>,
    entry: &Entry,
) -> Result<(), StoreError> {
    let head = match published.finalized() {
        Some(head) => head.number(),
        None => *blocks.end(),
    };
    match entry {
        Entry::Extrinsics => {
            let first = (*blocks.start()).max(1);
            if first <= *blocks.end()
                && first < published.first_body(store.pruning(), store.pin_floor())
            {
                Err(StoreError::MissingBody { block: first })
            } else {
                through(blocks, head)
            }
        }
        Entry::Main(_) | Entry::Child(_) | Entry::Index(_) => {
            crate::store::require_kept(&published.states(head), blocks)
        }
    }
}

/// Refuses the first block of `blocks` at which `published` keeps no `entry` for the store's own
/// reconstruction: the rule of [`held`] without the pruning window, whose prerequisites below it
/// pruning keeps (SHUKUZO 3.13). Commitments name only main and child entries, so the store
/// holds those from their [`floor`] through its closed files and at their kept snapshots, outside
/// the blocks validation has not reached, and bodies and an Index only over their own files
/// ([`filed`]).
pub(crate) fn prerequisite(
    store: &Store,
    published: &crate::store::Committed,
    catalogue: &crate::store::FileCatalogue<'_>,
    blocks: &RangeInclusive<u32>,
    entry: &Entry,
) -> Result<(), StoreError> {
    let refused = match entry {
        Entry::Main(_) | Entry::Child(_) => {
            let (start, end) = (*blocks.start(), *blocks.end());
            // reason: a reconstruction names closed files, which end at the open rows' first
            // history point.
            let last = closed(store.chain(), published)?;
            let mut refused = Vec::with_capacity(REFUSED_RANGES);
            match floor(store, published, catalogue, entry, start) {
                Some(floor) if floor <= start => {}
                Some(floor) => refused.push(start..=(floor - 1).min(end)),
                None => refused.push(blocks.clone()),
            }
            match last {
                Some(last) => {
                    if let Some(after) = last.checked_add(1) {
                        refused.push(after.max(start)..=end);
                    }
                }
                None => refused.push(blocks.clone()),
            }
            if let Some(hidden) = &published.published.unvalidated {
                refused.push((*hidden.start()).max(start)..=(*hidden.end()).min(end));
            }
            // reason: a kept snapshot holds its entry at its own block outside the blocks
            // validation has not reached, as the timeline's first rule does.
            let snapshot = Kind::Storage(file::Storage::Snapshot(entry.clone()));
            let mut snapshots = BTreeSet::new();
            for (key @ (_, from), row) in catalogue.candidates().range(&snapshot, start..=end) {
                if published
                    .published
                    .unvalidated
                    .as_ref()
                    .is_none_or(|hidden| !hidden.contains(from))
                    && catalogue.permits(key, row)
                {
                    let _ = snapshots.insert(*from);
                }
            }
            refused
                .into_iter()
                .filter_map(|range| range.into_iter().find(|block| !snapshots.contains(block)))
                .min()
        }
        Entry::Extrinsics | Entry::Index(_) => filed(catalogue, entry, blocks),
    };
    refuse(refused)
}

/// Refuses the first block of `blocks` whose Merkle values `published` holds nowhere
/// [`crate::state::kept::merkle`] reads them from: an interval proof names each block's
/// commitment, which pruning does not keep for reconstruction.
pub(crate) fn merkle(
    published: &Published,
    catalogue: &crate::store::FileCatalogue<'_>,
    blocks: RangeInclusive<u32>,
) -> Result<(), StoreError> {
    use crate::state::kept::MerkleSource;

    let kind = Kind::Chain(file::Chain::Merkle);
    let (mut block, end) = blocks.into_inner();
    while block <= end {
        let last = match crate::state::kept::merkle_source(published, block) {
            Some(MerkleSource::Flat) => {
                published.committed.map(|head| head.number()).unwrap_or(end)
            }
            Some(MerkleSource::File(row)) => {
                let (from, to) = row.record().range.blocks().into_inner();
                if !catalogue.permits(&(kind.clone(), from), row) {
                    return Err(StoreError::MissingHistory { block });
                }
                // reason: a row starting inside this one answers its own blocks from there.
                let after = (core::ops::Bound::Excluded(block), core::ops::Bound::Unbounded);
                let next = published.catalogue.range(&kind, after).next();
                next.map(|((_, first), _)| to.min(first - 1)).unwrap_or(to)
            }
            None => return Err(StoreError::MissingHistory { block }),
        };
        let Some(next) = last.checked_add(1) else { return Ok(()) };
        block = next;
    }
    Ok(())
}

/// The availability error for the first block a store keeps no history at.
fn refuse(block: Option<u32>) -> Result<(), StoreError> {
    match block {
        Some(block) => Err(StoreError::MissingHistory { block }),
        None => Ok(()),
    }
}

/// The first block of `blocks` at which `entry`'s own files do not hold it, for an entry no
/// commitment names: bodies at each snapshot's block and over each changes file, an Index from a
/// snapshot on, while changes files continue it.
fn filed(
    catalogue: &crate::store::FileCatalogue<'_>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
) -> Option<u32> {
    let (start, end) = (*blocks.start(), *blocks.end());
    // The walk from the latest snapshot this reader sees, where the entry is available, answers as
    // the walk from block 0.
    let span = catalogue.latest(entry, start).map(|snapshot| snapshot.key.1).unwrap_or(start)..=end;
    let snapshot = Kind::Storage(file::Storage::Snapshot(entry.clone()));
    let mut snapshots = BTreeSet::new();
    for (key, row) in catalogue.candidates().overlapping(&snapshot, &span) {
        if catalogue.permits(key, row) {
            let _ = snapshots.insert(*row.record().range.blocks().start());
        }
    }
    let delta = Kind::Storage(file::Storage::Changes(entry.clone()));
    let mut changes = Vec::new();
    for (key, row) in catalogue.candidates().overlapping(&delta, &span) {
        if catalogue.permits(key, row) {
            changes.push(row.record().range.blocks());
        }
    }
    let mut points = BTreeSet::from([0]);
    for point in &snapshots {
        let _ = points.insert(*point);
        points.extend(point.checked_add(1));
    }
    for range in &changes {
        let _ = points.insert(*range.start());
        points.extend(range.end().checked_add(1));
    }
    let body = matches!(entry, Entry::Extrinsics);
    let mut available = false;
    let (mut points, mut sweep, mut reach) =
        (points.into_iter().peekable(), changes.iter().peekable(), None);
    while let Some(from) = points.next() {
        while let Some(range) = sweep.next_if(|range| *range.start() <= from) {
            reach = reach.max(Some(*range.end()));
        }
        let changed = reach >= Some(from);
        let continued = changed && (body || available);
        available = snapshots.contains(&from) || continued;
        let through = points.peek().map(|next| next - 1);
        if !available && through.is_none_or(|through| through >= start) && from <= end {
            return Some(from.max(start));
        }
    }
    None
}

/// The block ranges of the `storage` files overlapping `blocks`, in file order.
fn filed_ranges<'map>(
    catalogue: &'map crate::store::Catalogue,
    storage: file::Storage,
    blocks: &RangeInclusive<u32>,
) -> impl Iterator<Item = RangeInclusive<u32>> + use<'map> {
    let kind = Kind::Storage(storage);
    catalogue.overlapping(&kind, blocks).map(|(_, record)| record.record().range.blocks())
}

/// The last block the closed files of `published` hold: the open rows' first history point.
fn closed(
    chain: &crate::chain::Chain,
    published: &crate::store::Committed,
) -> Result<Option<u32>, StoreError> {
    Ok(crate::close::start_at(
        &published.read,
        published.published.committed.as_ref(),
        &published.read.open_table(crate::store::METADATA)?,
        chain.blocks_per_file(),
    )?
    .map(crate::close::HistoryStart::history))
}

/// The first block from which `published` keeps `entry`'s history for reconstruction at `block`
/// in a store keeping every entry: its latest snapshot at or before the pruning window's first
/// block, whose later changes pruning keeps, else that block, and never before the history start
/// a reconstruction reads from ([`crate::state::kept::start`]).
fn floor(
    store: &Store,
    published: &crate::store::Committed,
    catalogue: &crate::store::FileCatalogue<'_>,
    entry: &Entry,
    block: u32,
) -> Option<u32> {
    let facts = &published.published;
    let start = crate::state::kept::start(facts, block)?;
    let Some(window) = crate::prune::window(store, facts) else { return Some(start) };
    let first = *window.start();
    let anchor = crate::state::kept::bounded(facts, catalogue.latest(entry, first), first, None);
    let kept = match anchor.snapshot() {
        Some(crate::import::history::point::Catalogued { key: (_, from), held: _ }) => *from,
        None => first,
    };
    Some(kept.max(start))
}

/// The block before the first identity row from `after` that no changes file of `written` holds.
fn unwritten_before(
    identities: &redb::ReadOnlyTable<u32, Option<[u8; crate::block::HASH_LEN]>>,
    written: &[RangeInclusive<u32>],
    after: u32,
) -> Result<Option<u32>, StoreError> {
    for row in identities.range(after..)? {
        let (block, _) = row?;
        let block = block.value();
        if !written.iter().any(|blocks| blocks.contains(&block)) {
            return Ok(Some(block - 1));
        }
    }
    Ok(None)
}

/// The blocks of `states` at which `published` keeps `:code` for the store's runtime
/// preparation, ascending and disjoint. The store keeps it from each kept
/// `:code` snapshot up to the first `:code` change its code history records that no kept `:code`
/// changes file holds, outside the blocks validation has not reached: pruning keeps the changes
/// after each snapshot it keeps and forgets the code history of the files it removes
/// (SHUKUZO 3.13).
pub(crate) fn code(
    chain: &crate::chain::Chain,
    published: &crate::store::Committed,
    states: &RangeInclusive<u32>,
) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
    let entry = Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned());
    let catalogue = &published.published.catalogue;
    // Earlier snapshots hold blocks this one holds or blocks before it.
    let floor = crate::state::kept::floor(catalogue, &entry, *states.start());
    let mut kept = Vec::new();
    let changes = Kind::Storage(file::Storage::Changes(entry.clone()));
    let mut written = Vec::new();
    for (_, record) in catalogue.overlapping(&changes, &(floor..=u32::MAX)) {
        let file::Domain { first, last } = file::domain(&changes, &record.record().range);
        written.push(first..=last);
    }
    let snapshot = Kind::Storage(file::Storage::Snapshot(entry));
    let identities = published.identities()?;
    let mut held = Vec::new();
    for ((_, from), _) in catalogue.range(&snapshot, floor..=*states.end()) {
        let to = match from.checked_add(1) {
            Some(after) => unwritten_before(identities, &written, after)?.unwrap_or(u32::MAX),
            None => u32::MAX,
        };
        held.push(*from..=to);
    }
    // reason: only closed files hold `:code`; the open rows answer from their own state, and a
    // store that has drained no state has closed none.
    let Some(last) = closed(chain, published)? else { return Ok(kept) };
    let last = last.min(*states.end());
    held.sort_unstable_by_key(|range| *range.start());
    for range in held {
        let range = (*range.start()).max(*states.start())..=(*range.end()).min(last);
        if range.is_empty() {
            continue;
        }
        match kept.last_mut() {
            Some(tail) if range.start().saturating_sub(1) <= *tail.end() => {
                *tail = *tail.start()..=(*tail.end()).max(*range.end());
            }
            _ => kept.push(range),
        }
    }
    if let Some(hidden) = &published.published.unvalidated {
        let mut pieces = Vec::new();
        for range in kept {
            let before =
                (hidden.start().checked_sub(1)).map(|end| *range.start()..=end.min(*range.end()));
            let after =
                (hidden.end().checked_add(1)).map(|start| start.max(*range.start())..=*range.end());
            pieces.extend(before.into_iter().chain(after).filter(|piece| !piece.is_empty()));
        }
        kept = pieces;
    }
    Ok(kept)
}

/// Whether this publication records every transition into a block of `blocks`: the store
/// records the transition into each block it executed, whose parent also holds state, and which
/// is no starting state; W is one until validation reaches it.
pub(crate) fn transitions(
    published: &crate::store::Committed,
    blocks: &RangeInclusive<u32>,
    cancelled: &dyn Fn() -> bool,
) -> Result<ControlFlow<(), bool>, StoreError> {
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    let target = published.metadata()?.get(crate::store::HISTORY_HEAD)?.map(|row| row.value());
    // reason: genesis is a starting state, entered by no transition.
    let Some(parent) = blocks.start().checked_sub(1) else {
        return Ok(ControlFlow::Continue(false));
    };
    let parents = parent..=*blocks.end();
    let held =
        published.published.window.as_ref().is_some_and(|window| {
            window.contains(parents.start()) && window.contains(parents.end())
        });
    let validated = published
        .published
        .unvalidated
        .as_ref()
        .is_none_or(|hidden| hidden.end() < parents.start() || parents.end() < hidden.start());
    let executed = target.is_none_or(|target| {
        !blocks.contains(&target)
            || published.published.validated.is_some_and(|last| last >= target)
    });
    Ok(ControlFlow::Continue(held && validated && executed))
}

/// The native body's availability from the captured file records and open table.
pub(crate) fn bodies(
    table: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    catalogue: &crate::store::Catalogue,
    head: u32,
    blocks: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> Result<Rows, StoreError> {
    nonempty(&blocks)?;
    let requested = BTreeSet::from([Entry::Extrinsics]);
    let mut rows = Rows::new(budget)?;
    rows.push(
        *blocks.start(),
        BTreeSet::new(),
        BTreeSet::new(),
        crate::import::charge(budget, 0)?,
        crate::import::charge(budget, 0)?,
    )?;
    let closed = filed_bodies(catalogue, &blocks);
    let request = Request { requested: &requested, report: Report::Requested };
    native_bodies(&mut rows, table, head, closed, &blocks, request)?;
    Ok(rows)
}

fn filed_bodies<'map>(
    catalogue: &'map crate::store::Catalogue,
    blocks: &RangeInclusive<u32>,
) -> impl Iterator<Item = RangeInclusive<u32>> + use<'map> {
    let blocks = blocks.clone();
    [file::Storage::Snapshot(Entry::Extrinsics), file::Storage::Changes(Entry::Extrinsics)]
        .into_iter()
        .flat_map(move |storage| filed_ranges(catalogue, storage, &blocks))
}

/// Gives `rows` the bodies named by their committed file records and open rows.
fn add_closed_bodies(
    rows: &mut Rows,
    tables: crate::finality::HeaderTables<'_>,
    head: u32,
    blocks: &RangeInclusive<u32>,
    request: Request<'_>,
) -> Result<(), StoreError> {
    let closed = filed_bodies(&tables.published.catalogue, blocks);
    native_bodies(rows, tables.blocks, head, closed, blocks, request)
}

/// Whether `prior` holds exactly the entries of `row` and the `additions`.
fn holds_exactly<'entry, I: Iterator<Item = &'entry Entry>>(
    prior: &Inventory,
    row: &Inventory,
    additions: &impl Fn() -> I,
) -> bool {
    let size = row.as_slice().len() + additions().filter(|entry| !row.contains(entry)).count();
    size == prior.as_slice().len()
        && row.as_slice().iter().all(|entry| prior.contains(entry))
        && additions().all(|entry| prior.contains(entry))
}

/// Where the blocks that hold a body are read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bodies {
    /// The ranges of closed files.
    Closed,
    /// The runs of the block table's rows.
    Rows,
}

fn native_bodies(
    rows: &mut Rows,
    table: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
    head: u32,
    closed: impl Iterator<Item = RangeInclusive<u32>>,
    blocks: &RangeInclusive<u32>,
    request: Request<'_>,
) -> Result<(), StoreError> {
    let Request { requested, report } = request;
    if report == Report::Requested
        && !requested.iter().any(|entry| matches!(entry, Entry::Extrinsics | Entry::Index(_)))
    {
        return Ok(());
    }
    for range in closed {
        add_bodies(rows, *range.start(), *range.end(), Bodies::Closed, blocks, head, request)?;
    }
    let mut run: Option<(u32, u32)> = None;
    for row in crate::block::rows_in(table, blocks.clone(), head)? {
        let (key, row) = row?;
        let number = key.value().number;
        if let Some((from, to)) = run
            && (row.value().body.is_none() || to.checked_add(1) != Some(number))
        {
            add_bodies(rows, from, to, Bodies::Rows, blocks, head, request)?;
            run = None;
        }
        if row.value().body.is_some() {
            #[expect(
                clippy::disallowed_methods,
                reason = "The first authenticated body begins a run; following consecutive bodies keep its start."
            )]
            let from = run.map_or(number, |(from, _)| from);
            run = Some((from, number));
        }
    }
    if let Some((from, to)) = run {
        add_bodies(rows, from, to, Bodies::Rows, blocks, head, request)?;
    }
    Ok(())
}

/// Gives each row of `rows` in `from..=to`, within `blocks` and through `head`, the body entries
/// (and, for `native`, the requested Index entries) that its available set lacks, sharing the
/// prior row's set where it already holds exactly them.
fn add_bodies(
    rows: &mut Rows,
    from: u32,
    to: u32,
    source: Bodies,
    blocks: &RangeInclusive<u32>,
    head: u32,
    request: Request<'_>,
) -> Result<(), StoreError> {
    let from = from.max(*blocks.start());
    let to = to.min(*blocks.end()).min(head);
    if from > to {
        return Ok(());
    }
    split(rows, from)?;
    if let Some(after) = to.checked_add(1).filter(|after| blocks.contains(after)) {
        split(rows, after)?;
    }
    for index in 0..rows.points.len() {
        let row = rows.points.get(index).expect("the index is below the row count");
        if !(from..=to).contains(&row.at) {
            continue;
        }
        let body = Entry::Extrinsics;
        if body_additions(&body, request, source).all(|entry| row.available.contains(entry)) {
            continue;
        }
        let prior = index
            .checked_sub(1)
            .and_then(|prior| rows.points.get(prior))
            .map(|before| &before.available);
        if let Some(prior) = prior.filter(|prior| {
            crate::import::same(prior.charge.budget(), rows.charge.budget())
                && holds_exactly(prior, &row.available, &|| body_additions(&body, request, source))
        }) {
            let shared = Arc::clone(prior);
            rows.points.get_mut(index).expect("the index is below the row count").available =
                shared;
            continue;
        }
        let mut charge = crate::import::charge(rows.charge.budget(), 0)?;
        let mut available = entries(row.available.as_slice().iter(), &mut charge)?;
        for entry in body_additions(&body, request, source) {
            insert(&mut available, entry, &mut charge)?;
        }
        let shared = shared_entries(Inventory::owned(available, charge.budget())?, prior);
        rows.points.get_mut(index).expect("the index is below the row count").available = shared;
    }
    Ok(())
}

/// The entries a row gains: the body entry where the request is for all entries or names it, then
/// for a read of the block table's rows the requested Index entries.
fn body_additions<'call>(
    body: &'call Entry,
    request: Request<'call>,
    source: Bodies,
) -> impl Iterator<Item = &'call Entry> {
    let Request { requested, report } = request;
    let body = if report == Report::All || requested.contains(body) { Some(body) } else { None };
    let indexes = if source == Bodies::Rows {
        Some(requested.iter().filter(|entry| matches!(entry, Entry::Index(_))))
    } else {
        None
    };
    body.into_iter().chain(indexes.into_iter().flatten())
}
