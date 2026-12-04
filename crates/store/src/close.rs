use crate::file::Kind;
use crate::import::index;
use crate::import::index::identity::{Interpretation, Occurrence};
use crate::state::FlatStorage;
use crate::store::{FILES, blockchain};
use crate::{BlockTrie, Store, StoreError, file, pruning};
use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::sync::atomic::{self, AtomicUsize};
use redb::{ReadTransaction, ReadableTable};

use shukuzo_core::merkle::{Entry, Key};

use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

type Files<'transaction> = redb::Table<'transaction, (Kind, u32), file::Record>;
type Blocks<'transaction> =
    redb::Table<'transaction, crate::block::Key, crate::block::Row<'static>>;
/// The segments a range merge reads, each with its window.
pub(crate) type Windows = Vec<(RangeInclusive<u32>, crate::pin::Pin<'static>)>;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub(crate) mod apply;
pub(crate) mod block;
pub(crate) mod changes;
pub(crate) mod execution;
pub(crate) mod extrinsics;
pub(crate) use execution::{execution, validate};
pub(crate) mod gap;
pub(crate) mod merge;
pub(crate) mod segment;
pub(crate) mod snapshot;

// reason: measured over recorded Finney blocks as the snapshot trigger that bounds reconstruction.
pub(crate) const SNAPSHOT_MULTIPLE: u64 = 4;

// reason: an unmeasured default; no comparison has yet selected it over another count.
pub(crate) const SNAPSHOT_FILES: usize = 64;

pub(crate) struct Writing<'store> {
    directory: &'store Path,
    pending: tempfile::TempDir,
    writes: &'store crate::metrics::Writes,
    checked: &'store parking_lot::Mutex<crate::pin::Checked>,
    readers: &'store file::Descriptors,
    interpretation: &'store Interpretation,
    extension: &'store crate::chain::extension::Extension,
    chain: sp_core::H256,
    blocks_per_file: u32,
}

impl<'store> Writing<'store> {
    pub(crate) fn new(store: &'store Store) -> Result<Self, StoreError> {
        Ok(Self {
            directory: &store.core().directory,
            // The samples and writer facts are unnamed files, so parallel outputs share scratch.
            pending: store.pending()?,
            writes: &store.core().writes,
            checked: &store.core().checked,
            readers: &store.core().readers,
            interpretation: &store.core().interpretation,
            extension: store.chain().extension(),
            chain: store.chain().genesis_hash(),
            blocks_per_file: store.chain().blocks_per_file(),
        })
    }

    pub(crate) const fn extension(&self) -> &crate::chain::extension::Extension {
        self.extension
    }

    pub(crate) fn scratch(&self) -> Result<index::Scratch, StoreError> {
        let fan_in = self.readers.scratch_fan_in();
        let directory = tempfile::tempdir_in(self.pending.path()).map_err(StoreError::Create)?;
        Ok(index::Scratch { directory, fan_in })
    }
}

/// Changes traverse every declared Index input, even an absent source or an empty body.
fn sources(entries: &mut BTreeSet<Entry>, index: Option<&index::closing::Preparation<'_>>) {
    let _ = entries.insert(Entry::Extrinsics);
    if let Some(index) = index {
        entries.extend(index.entries().iter().cloned());
    }
}

/// The entries a changes closing writes, grouped by the kind of file that holds them.
fn partitions<'entries>(
    entries: &'entries BTreeSet<Entry>,
    index: &mut Option<index::closing::Preparation<'entries>>,
    range: &file::Range,
) -> Result<Groups<'entries>, StoreError> {
    let starting = matches!(range, file::Range::Snapshot(_));
    let mut groups = BTreeMap::new();
    for entry in entries {
        if matches!(entry, Entry::Index(_)) || starting && *entry == Entry::Extrinsics {
            continue;
        }
        let observer = match index {
            Some(index) => index.partition(entry)?.map(Box::new),
            None => None,
        };
        let kind = if *entry == Entry::Extrinsics {
            file::packed::Kind::Bodies
        } else if starting {
            file::packed::Kind::Snapshot
        } else {
            file::packed::Kind::Changes
        };
        groups.entry(kind).or_insert(Vec::new()).push((entry, observer));
    }
    Ok(groups)
}

/// Adds to `wanted` the part of each applicable range of an index that `within` holds.
fn wanted_ranges<'index>(
    wanted: &mut Vec<index::Wanted<'index>>,
    entry: &'index Entry,
    sources: &'index [(RangeInclusive<u32>, Option<index::Sources>)],
    applicable: &[RangeInclusive<u32>],
    within: RangeInclusive<u32>,
    occurrence: Occurrence,
    extension: &crate::chain::extension::Extension,
) -> Result<(), StoreError> {
    for range in applicable {
        let first = (*range.start()).max(*within.start());
        let last = (*range.end()).min(*within.end());
        if first > last {
            continue;
        }
        if occurrence != Occurrence::Keys {
            wanted.push(index::Wanted::new(entry, sources, first..=last).kind(occurrence));
            continue;
        }
        let mut start = first;
        let mut charge = shukuzo_core::memory::Charge::default();
        for [(older, old), (newer, new)] in sources.array_windows() {
            let boundary = *newer.start();
            let adjacent = older.end().checked_add(1) == Some(boundary);
            if !adjacent || !(start..=last).contains(&boundary) {
                continue;
            }
            if !index::domain::cuts(entry, extension, old.as_ref(), new.as_ref(), &mut charge)? {
                continue;
            }
            if boundary > start {
                wanted.push(
                    index::Wanted::new(entry, sources, start..=boundary - 1).kind(occurrence),
                );
            }
            wanted.push(index::Wanted::new(entry, sources, boundary..=boundary).kind(occurrence));
            let Some(next) = boundary.checked_add(1) else { return Ok(()) };
            start = next;
        }
        if start <= last {
            wanted.push(index::Wanted::new(entry, sources, start..=last).kind(occurrence));
        }
    }
    Ok(())
}

/// Removes already held ranges from the Index jobs a closing would derive.
fn missing_indices<'index>(
    wanted: Vec<index::Wanted<'index>>,
    interpretation: &Interpretation,
    catalogue: &crate::store::Catalogue,
) -> Result<Vec<index::Wanted<'index>>, StoreError> {
    let mut missing = Vec::new();
    for request in wanted {
        let occurrence = request.occurrence().expect("a writer selects one occurrence kind");
        let entry = interpretation.entry(occurrence, request.index())?;
        let kind = Kind::Storage(file::Storage::Changes(entry));
        let range = request.blocks();
        let mut next = Some(*range.start());
        let last = *range.end();
        while let Some(from) = next.filter(|from| *from <= last) {
            if let Some((_, held)) = index::prepare::covered(catalogue, &kind, from) {
                next = held.record().range.blocks().end().checked_add(1);
                continue;
            }
            let to = match catalogue.range((kind.clone(), from)..=(kind.clone(), last)).next() {
                Some(((_, after), _)) => after - 1,
                None => last,
            };
            missing.push(request.within(from..=to));
            next = to.checked_add(1);
        }
    }
    Ok(missing)
}

/// Adds every child storage root the flat state holds to `entries`.
fn children(
    state: &BlockTrie<FlatStorage>,
    entries: &mut BTreeSet<Entry>,
) -> Result<(), StoreError> {
    let rows = state
        .flat()
        .owned_rows(None, &(Bound::Included(DEFAULT_CHILD_STORAGE_KEY_PREFIX), Bound::Unbounded))?;
    for row in rows {
        let (key, _) = row?;
        let Some(child) = key.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX) else { break };
        let _ = entries.insert(Entry::Child(Vec::from(child).into_boxed_slice()));
    }
    Ok(())
}

/// The boundary preceding unclosed native history and its first typed history point. Draining
/// may advance the physical flat state beyond this boundary while native open files keep it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoryStart {
    /// The state boundary preceding the earliest unclosed native changes.
    flat: u32,
    /// The first history point at or after `flat`: genesis, the bootstrap block's successor,
    /// or `flat` itself once a file range has closed through it.
    history: u32,
    /// Whether the flat state is the bootstrap state or genesis, whose snapshots at `flat` through
    /// `history` precede the first file range.
    bootstrap: bool,
}

impl HistoryStart {
    /// The state boundary preceding the earliest unclosed native changes.
    pub(crate) fn flat(self) -> u32 {
        self.flat
    }

    /// The first history point at or after the flat state.
    pub(crate) fn history(self) -> u32 {
        self.history
    }

    /// The first block whose header the open rows hold: the bootstrap block or genesis, kept as
    /// the first block file's parent header, otherwise the flat state's successor.
    pub(crate) fn headers(self) -> u32 {
        if self.bootstrap { self.flat } else { self.flat + 1 }
    }

    /// The first block of every entry's changes after the flat state, whose state its earliest
    /// snapshots keep.
    pub(crate) fn changes(self) -> u32 {
        self.flat + 1
    }
}

/// The closing frontier and committed head with their operation-owned metadata handle.
struct Frontier {
    start: HistoryStart,
    head: u32,
    metadata: redb::ReadOnlyTable<u8, u32>,
}

/// The store's [`HistoryStart`], or nothing before its first state.
pub(crate) fn start(
    read: &ReadTransaction,
    blocks_per_file: u32,
) -> Result<Option<HistoryStart>, StoreError> {
    Ok(frontier(read, blocks_per_file)?.map(|frontier| frontier.start))
}

/// The closing frontier and committed head with their operation-owned metadata handle.
fn frontier(read: &ReadTransaction, blocks_per_file: u32) -> Result<Option<Frontier>, StoreError> {
    let finalized = crate::store::resume(read)?;
    let metadata = read.open_table(crate::store::METADATA)?;
    let Some((head, _)) = finalized else { return Ok(None) };
    Ok(start_at(read, Some(head), &metadata, blocks_per_file)?.map(|start| Frontier {
        start,
        head,
        metadata,
    }))
}

pub(crate) fn start_at(
    read: &ReadTransaction,
    head: Option<u32>,
    metadata: &redb::ReadOnlyTable<u8, u32>,
    blocks_per_file: u32,
) -> Result<Option<HistoryStart>, StoreError> {
    if head.is_none() {
        return Ok(None);
    }
    let Some(drained) = read.open_table(crate::store::DRAINED)?.get(())? else { return Ok(None) };
    let drained = drained.value().0;
    let open = crate::store::metadata(metadata, crate::store::OPEN)?;
    if open != 0 {
        let last = u64::from(open) * u64::from(blocks_per_file) - 1;
        let Ok(flat) = u32::try_from(last) else { return Err(StoreError::BlockNumberOverflow) };
        return Ok(Some(HistoryStart { flat, history: flat, bootstrap: false }));
    }
    // reason: before any completed closing, the first Merkle segment starts after the state the
    // store imported.
    let merkle = Kind::Chain(file::Chain::Merkle);
    let files = read.open_table(FILES)?;
    let mut segments = files.range((merkle.clone(), 0)..=(merkle, u32::MAX))?;
    let first = loop {
        let Some(row) = segments.next().transpose()? else { break None };
        if let file::Range::Segment(blocks) = row.1.value().range {
            break Some(*blocks.start());
        }
    };
    let flat = match first {
        Some(first) => drained.min(first.saturating_sub(1)),
        None => drained,
    };
    // Gap headers can precede the imported state without moving its bootstrap boundary.
    let bootstrap = crate::store::metadata_row(metadata, crate::store::COMPLETE)? == Some(flat);
    Ok(Some(HistoryStart {
        flat,
        history: if bootstrap && flat != 0 { flat.saturating_add(1) } else { flat },
        bootstrap,
    }))
}

/// The next committed snapshot or complete file range awaiting closing in `read`: a bootstrap
/// snapshot point or a file range the head has reached. Above genesis every entry of the bootstrap
/// state is snapshotted raw at the bootstrap block, whose executing code the store does not hold;
/// its `:code` executes its successor, the first history point, where every entry is snapshotted
/// again, typed by that code.
pub(crate) fn boundary(
    read: &ReadTransaction,
    blocks_per_file: u32,
) -> Result<Option<file::Range>, StoreError> {
    let Some(Frontier { start, head, metadata }) = frontier(read, blocks_per_file)? else {
        return Ok(None);
    };
    boundary_at(start, head, head, &metadata, blocks_per_file)
}

/// The range awaiting closing once the snapshots reach `snapshots` and the changes `changes`.
fn boundary_at(
    start: HistoryStart,
    snapshots: u32,
    changes: u32,
    metadata: &redb::ReadOnlyTable<u8, u32>,
    blocks_per_file: u32,
) -> Result<Option<file::Range>, StoreError> {
    if let Some(point) = metadata.get(crate::store::SNAPSHOT)? {
        let point = point.value();
        return Ok(if snapshots >= point { Some(file::Range::Snapshot(point)) } else { None });
    }
    Ok(complete_range(start, changes, blocks_per_file).map(file::Range::Changes))
}

/// The complete file range of open rows awaiting closing in `read`, behind any bootstrap
/// snapshot point. A following finality operation crossing a file boundary waits until older
/// complete ranges have closed.
pub(crate) fn unclosed(
    read: &ReadTransaction,
    blocks_per_file: u32,
) -> Result<Option<RangeInclusive<u32>>, StoreError> {
    let Some(frontier) = frontier(read, blocks_per_file)? else { return Ok(None) };
    Ok(complete_range(frontier.start, frontier.head, blocks_per_file))
}

fn complete_range(
    start: HistoryStart,
    head: u32,
    blocks_per_file: u32,
) -> Option<RangeInclusive<u32>> {
    let first = start.history.checked_add(1)?;
    // The first history snapshot can end a file range whose header and body prefix still awaits closing.
    let end = ((u64::from(start.flat) + 1) / u64::from(blocks_per_file) + 1)
        * u64::from(blocks_per_file)
        - 1;
    if u64::from(head) < end {
        return None;
    }
    let end = u32::try_from(end).ok()?;
    Some(first.min(end)..=end)
}

/// Closes the next committed snapshot or complete drained file range, returning its blocks, or
/// nothing when none awaits closing. Drained ranges have every change in their native files.
pub(crate) fn close(
    store: &Store,
    pool: &rayon::ThreadPool,
) -> Result<Option<file::Range>, StoreError> {
    loop {
        if let ControlFlow::Break(closed) = attempt(store, pool)? {
            return Ok(closed);
        }
    }
}

/// The state a closing reads, with the view and the node files its range applied.
struct Opened {
    state: BlockTrie<FlatStorage>,
    view: Arc<crate::store::view::View>,
    nodes: Option<crate::nodes::file::NodeRange>,
}

/// The files a closing wrote, with what their recording needs from the work before.
struct Outputs {
    written: Vec<Written>,
    segmented: BTreeSet<Entry>,
    view: Arc<crate::store::view::View>,
    nodes: Option<crate::nodes::file::NodeRange>,
    revisions: Revisions,
}

fn attempt(
    store: &Store,
    pool: &rayon::ThreadPool,
) -> Result<ControlFlow<Option<file::Range>>, StoreError> {
    let counting = store.core().files.read();
    let published = store.core().published.load_full();
    let Some((origin, head, closing)) = awaiting(store, &published)? else {
        return Ok(ControlFlow::Break(None));
    };
    let _timer_guard = store.timer(|metrics| &metrics.closing);
    let outputs = write_files(store, pool, published, counting, origin, &closing, head)?;
    if record_files(store, origin, &closing, outputs)? {
        Ok(ControlFlow::Break(Some(closing)))
    } else {
        Ok(ControlFlow::Continue(()))
    }
}

/// Writes the files closing `closing` through `head`, while `counting` holds the file count
/// `published` was read under.
fn write_files(
    store: &Store,
    pool: &rayon::ThreadPool,
    published: Arc<crate::store::Committed>,
    counting: parking_lot::RwLockReadGuard<'_, ()>,
    origin: HistoryStart,
    closing: &file::Range,
    head: u32,
) -> Result<Outputs, StoreError> {
    let end = *closing.blocks().end();
    let opened = applied_state(store, &published, closing, head)?;
    let Captured { published: captured, revisions, state_pending, execution_pending } =
        captures(store, origin, closing)?;
    let (segmented, mut entries) = merkle_entries(&published, &opened.state, origin, closing)?;
    drop((published, counting));
    settled_entries(&opened.state, origin, closing, &mut entries)?;
    let (schemas, indices) = typed_schemas(
        store,
        &captured,
        state_pending,
        execution_pending,
        &entries,
        since(closing)..=end,
    )?;
    entries.extend(schemas.keys().cloned());
    let Opened { state, view, nodes } = opened;
    let written = written_files(
        store,
        pool,
        origin,
        closing,
        &view,
        Typed { state, captured, entries, schemas, indices },
    )?;
    synced(&store.core().directory, &store.core().writes);
    Ok(Outputs { written, segmented, view, nodes, revisions })
}

/// The first unclosed point, the head to close through and the range to close, when one awaits.
fn awaiting(
    store: &Store,
    published: &crate::store::Committed,
) -> Result<Option<(HistoryStart, u32, file::Range)>, StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let read = &published.read;
    let store_metadata = read.open_table(crate::store::METADATA)?;
    let Some((head, _)) = published.published.finalized else { return Ok(None) };
    let Some(origin) = start_at(read, Some(head), &store_metadata, blocks_per_file)? else {
        return Ok(None);
    };
    let Some(closing) =
        boundary_at(origin, head, published.published.drained(), &store_metadata, blocks_per_file)?
    else {
        return Ok(None);
    };
    Ok(Some((origin, head, closing)))
}

/// The block the closing's captures start from.
fn since(closing: &file::Range) -> u32 {
    match closing {
        file::Range::Snapshot(point) => *point,
        file::Range::Changes(range) | file::Range::Segment(range) => {
            range.start().saturating_sub(1)
        }
    }
}

fn applied_state(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    closing: &file::Range,
    head: u32,
) -> Result<Opened, StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let end = *closing.blocks().end();
    let block_rows = published.read.open_table(crate::block::BLOCKS)?;
    let Some(crate::finality::Row { header, proof: _, encoded: _ }) = crate::finality::header(
        store,
        crate::finality::HeaderTables { blocks: &block_rows, published: &published.published },
        end,
        Some(head),
    )?
    else {
        return Err(StoreError::MissingHeader { block: end });
    };
    let hash = header.hash();
    // reason: a range's files are written from its applied rows, which the close reads
    // through its own view; readers keep theirs, and the range's key index, until the record
    // installs it.
    // reason: only a changes range's close applies, and deletes, its range's node files.
    let (viewed, applied_nodes) = match closing {
        file::Range::Changes(_) => {
            let viewed = apply::applied(store, published, end, &hash)?;
            let nodes =
                viewed.published.nodes.get(&(end / blocks_per_file * blocks_per_file)).cloned();
            (viewed, nodes)
        }
        file::Range::Snapshot(_) | file::Range::Segment(_) => (Arc::clone(published), None),
    };
    if matches!(closing, file::Range::Changes(_)) {
        let _ = store.core().fault(crate::store::Site::Applied);
    }
    let view = Arc::clone(&viewed.published.view);
    let state = store.state_with_hash(
        &viewed,
        &header,
        &hash,
        crate::store::Hold::Work(store.core().lease(end)),
        |metrics| &metrics.head,
    )?;
    Ok(Opened { state, view, nodes: applied_nodes })
}

/// What a closing captures from the published state before it writes.
struct Captured {
    published: Arc<crate::store::Committed>,
    revisions: Revisions,
    state_pending: crate::code::Unchecked,
    execution_pending: crate::code::Unchecked,
}

fn captures(
    store: &Store,
    origin: HistoryStart,
    closing: &file::Range,
) -> Result<Captured, StoreError> {
    let end = *closing.blocks().end();
    let captured = store.core().published.load_full();
    let finalized = captured.published.finalized.map(|(number, _)| number);
    let (revisions, committed_head) = {
        let captured_rows = captured.read.open_table(crate::block::BLOCKS)?;
        let revisions = Revisions::capture(&captured_rows, origin.headers()..=end, finalized)?;
        let committed_head = crate::finality::committed(
            store,
            crate::finality::HeaderTables {
                blocks: &captured_rows,
                published: &captured.published,
            },
            finalized,
        )?
        .expect("closing has a finalized head");
        (revisions, committed_head)
    };
    let from = since(closing);
    let state_pending = crate::code::capture(
        store,
        &committed_head,
        from..=end,
        sp_core::traits::CallContext::Offchain,
        None,
    )?;
    let execution_pending = crate::code::capture(
        store,
        &committed_head,
        from.saturating_sub(1)..=end.saturating_sub(1),
        sp_core::traits::CallContext::Onchain,
        None,
    )?;
    Ok(Captured { published: captured, revisions, state_pending, execution_pending })
}

fn merkle_entries(
    published: &crate::store::Committed,
    state: &BlockTrie<FlatStorage>,
    origin: HistoryStart,
    closing: &file::Range,
) -> Result<(BTreeSet<Entry>, BTreeSet<Entry>), StoreError> {
    let end = *closing.blocks().end();
    // reason: each Merkle segment names the entries its Changes segments hold.
    let mut segmented = BTreeSet::new();
    if let file::Range::Changes(_) = closing {
        let merkle = Kind::Chain(file::Chain::Merkle);
        let records = published
            .published
            .catalogue
            .range((merkle.clone(), origin.changes())..=(merkle, end))
            .map(|(_, record)| record)
            .filter(|record| matches!(record.record().range, file::Range::Segment(_)));
        for record in records {
            segmented.extend(record.record().writes.iter().map(|(entry, _)| entry.clone()));
        }
    }
    let mut entries = segmented.clone();
    for element in state.merkle()?.elements() {
        let entry = Entry::Main(Entry::of(element.key()).into_owned());
        if matches!(closing, file::Range::Snapshot(_))
            || matches!(entry, Entry::Main(Key::Prefix(_)))
        {
            let _ = entries.insert(entry);
        }
    }
    Ok((segmented, entries))
}

fn settled_entries(
    state: &BlockTrie<FlatStorage>,
    origin: HistoryStart,
    closing: &file::Range,
    entries: &mut BTreeSet<Entry>,
) -> Result<(), StoreError> {
    if matches!(closing, file::Range::Snapshot(_)) {
        children(state, entries)?;
    } else {
        sources(entries, None);
    }
    pruning::dependencies(entries);
    if *closing == file::Range::Snapshot(origin.flat) {
        let _ = entries.remove(&Entry::Extrinsics);
    }
    Ok(())
}

fn typed_schemas(
    store: &Store,
    captured: &crate::store::Committed,
    state_pending: crate::code::Unchecked,
    execution_pending: crate::code::Unchecked,
    entries: &BTreeSet<Entry>,
    blocks: RangeInclusive<u32>,
) -> Result<(changes::Schemas, changes::Indices), StoreError> {
    let (state_capture, execution_capture) =
        (state_pending.check(store)?, execution_pending.check(store)?);
    let mut code = state_capture.charge()?;
    let state_code = crate::code::prepare(
        state_capture.sources(),
        sp_core::traits::CallContext::Offchain,
        &mut code,
    )?;
    let execution_code = crate::code::prepare(
        execution_capture.sources(),
        sp_core::traits::CallContext::Onchain,
        &mut code,
    )?;
    drop((state_capture, execution_capture));
    // reason: the prepared runtimes serve only the typing, and drop with it.
    changes::prepared(
        store,
        &state_code,
        &execution_code,
        |block| crate::code::history::heap_pages(&captured.read, block),
        entries,
        blocks,
    )
}

/// The index entries a closing derives, the first block of each entry's last range inside the
/// closing, and the ranges to build.
fn wanted_files<'index>(
    indices: &'index changes::Indices,
    entries: &mut BTreeSet<Entry>,
    origin: HistoryStart,
    closing: &file::Range,
    history: u32,
    extension: &crate::chain::extension::Extension,
) -> Result<(BTreeMap<Entry, u32>, Vec<index::Wanted<'index>>), StoreError> {
    let blocks = closing.blocks();
    let end = *blocks.end();
    let mut starts = BTreeMap::new();
    let mut wanted = Vec::new();
    for (entry, sources) in indices {
        let applicable = index::ranges(sources);
        if applicable.is_empty() {
            continue;
        }
        let _ = entries.insert(entry.clone());
        if !matches!(closing, file::Range::Changes(_)) {
            continue;
        }
        let last = applicable.last().filter(|last| last.start() >= blocks.start());
        if let Some(last) = last {
            let _ = starts.insert(entry.clone(), *last.start());
        }
    }
    if !matches!(closing, file::Range::Changes(_)) {
        return Ok((starts, wanted));
    }
    for occurrence in Occurrence::ALL {
        let Some(from) = index_start(occurrence, origin.changes(), history) else { continue };
        for (entry, sources) in indices {
            let applicable = index::ranges(sources);
            wanted_ranges(
                &mut wanted,
                entry,
                sources,
                &applicable,
                from..=end,
                occurrence,
                extension,
            )?;
        }
    }
    Ok((starts, wanted))
}

/// A key transition starts only where both declarations can be known.
fn index_start(occurrence: Occurrence, from: u32, history: u32) -> Option<u32> {
    if occurrence == Occurrence::Keys {
        return history.checked_add(1).map(|first| from.max(first));
    }
    Some(from)
}

/// What a closing writes its files from, once it has opened its state and typed its entries.
struct Typed {
    /// The state the closing applied.
    state: BlockTrie<FlatStorage>,
    /// The publication the closing captured before writing.
    captured: Arc<crate::store::Committed>,
    /// The entries the closing writes.
    entries: BTreeSet<Entry>,
    /// The declarations of each entry, by range.
    schemas: changes::Schemas,
    /// The sources of each index entry, by range.
    indices: changes::Indices,
}

fn written_files(
    store: &Store,
    pool: &rayon::ThreadPool,
    origin: HistoryStart,
    closing: &file::Range,
    view: &crate::store::view::View,
    typed: Typed,
) -> Result<Vec<Written>, StoreError> {
    let Typed { state, captured, mut entries, schemas: prepared, indices } = typed;
    let end = *closing.blocks().end();
    let history = if indices.is_empty() {
        origin.history
    } else {
        let first = index::first_point(captured.metadata()?)?;
        if origin.bootstrap { first.max(origin.history) } else { first }
    };
    let (starts, wanted) =
        wanted_files(&indices, &mut entries, origin, closing, history, store.chain().extension())?;
    let wanted =
        missing_indices(wanted, &store.core().interpretation, &captured.published.catalogue)?;
    #[expect(
        clippy::disallowed_methods,
        reason = "Runtime metadata may declare no extrinsic table; then no body declaration contributes to the index inputs."
    )]
    let declarations = prepared.get(&Entry::Extrinsics).map_or(&[][..], Vec::as_slice);
    let writing = Writing::new(store)?;
    let lease = Arc::new({
        let _files_guard = store.core().files.read();
        store.core().lease(origin.flat)
    });
    let mut index = if wanted.is_empty() {
        None
    } else {
        Some(index::closing::Preparation::new(
            store,
            &wanted,
            declarations,
            index::closing::Points { base: origin.flat, history },
            Arc::clone(&captured),
            None,
        )?)
    };
    if let Some(index) = &mut index {
        sources(&mut entries, Some(index));
    }
    let groups = if matches!(closing, file::Range::Changes(_)) && origin.changes() <= end {
        partitions(&entries, &mut index, closing)?
    } else {
        BTreeMap::new()
    };
    let index = index.map(index::closing::Preparation::prepared);
    let context = Closing {
        writing: &writing,
        published: &captured,
        backing: Backing {
            state: &state,
            inventory: state.merkle()?,
            flat: Some(&state),
            spilled: None,
        },
        range: closing,
        lease: &lease,
        starts: &starts,
        indices: &indices,
        live: snapshot::Live::Applied(view),
    };
    let mut written = extrinsics_changes(&context, origin)?;
    let builders = run_builders(&writing, &wanted, &lease)?;
    let index_range = head_files(&context, pool, origin, groups, index, &builders, &mut written)?;
    context.derived_files(pool, &entries, &wanted, builders, index_range, &mut written)?;
    sort_written(&mut written);
    Ok(written)
}

/// Writes the files unique to head closing before the shared snapshot and index phase.
fn head_files(
    context: &Closing<'_, BlockTrie<FlatStorage>>,
    pool: &rayon::ThreadPool,
    origin: HistoryStart,
    groups: Groups<'_>,
    index: Option<index::closing::Prepared<'_>>,
    builders: &[parking_lot::Mutex<index::RunBuilder>],
    written: &mut Vec<Written>,
) -> Result<file::Range, StoreError> {
    let (tasks, held_bodies) =
        planned(context.published, origin, context.range, groups, context.writing.blocks_per_file)?;
    let range = file::Range::Changes(origin.changes()..=*context.range.blocks().end());
    let results = workers(pool, tasks, |task| match task {
        Task::Merkle(merkle) => context
            .file(Kind::Chain(file::Chain::Merkle), merkle)
            .map(|file| file.into_iter().collect()),
        Task::Headers(headers) => context
            .file(Kind::Chain(file::Chain::Block), headers)
            .map(|file| file.into_iter().collect()),
        Task::Entries { physical, entries } => {
            context.entries_file(builders, (physical, entries), held_bodies, &range)
        }
    });
    finish_tasks(results, index, builders, written)?;
    Ok(if matches!(context.range, file::Range::Snapshot(_)) {
        context.range.clone()
    } else {
        range
    })
}

/// Finishes the unpartitioned Index observer and appends each task's files in task order.
fn finish_tasks(
    results: Vec<Result<Vec<Written>, StoreError>>,
    index: Option<index::closing::Prepared<'_>>,
    builders: &[parking_lot::Mutex<index::RunBuilder>],
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    if let Some(index) = index {
        index.bind(builders).finish()?;
    }
    for files in results {
        written.extend(files?);
    }
    Ok(())
}

fn leaving_entries<'latest>(
    store: &Store,
    latest: &'latest crate::store::Published,
    origin: HistoryStart,
    end: u32,
    segmented: BTreeSet<Entry>,
    written: &[Written],
) -> Result<(Vec<Removed>, Leaving<'latest>), StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    // reason: an entry this closing writes no changes file for keeps no segment either.
    let replaced: BTreeSet<_> = written.iter().map(|file| file.kind.clone()).collect();
    let mut dropped = Vec::new();
    // reason: the apply gave the keys of an entry's segments their range; an entry whose
    // segments this closing drops without a replacement leaves that range, so their keys,
    // read here before the record, forget it in the state database's transaction there.
    let mut leaving = Vec::new();
    for entry in segmented {
        let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
        if replaced.contains(&kind) {
            continue;
        }
        dropped.push(removed(store.core(), &kind, origin.changes()..=end)?);
        let storage = file::Storage::Changes(entry.clone());
        let mut segments = Vec::new();
        for file in
            crate::import::history::point::sources(&latest.catalogue, &entry, end / blocks_per_file)
        {
            let ((source_kind, source_from), held) = file.row();
            let pin = held.held(&store.chain().genesis_hash(), source_kind);
            let bytes = pin.read_bytes()?;
            segments.extend(crate::point::derive(
                pin.into_raw(bytes)?,
                &storage,
                *source_from,
                None,
            )?);
        }
        leaving.push((entry, segments));
    }
    Ok((dropped, leaving))
}

fn replaced_identities(
    store: &Store,
    written: &[Written],
) -> Result<(Vec<Removed>, Vec<Arc<crate::pin::Identity>>), StoreError> {
    let mut removed = Vec::with_capacity(written.len());
    let mut generated = Vec::with_capacity(written.len());
    for file in written {
        checked(store.core(), &file.record.file);
        generated.push(crate::pin::identity(
            store.core(),
            &(file.kind.clone(), *file.record.range.blocks().start()),
            &file.record.file,
        )?);
        removed.push(self::removed(store.core(), &file.kind, file.record.range.blocks())?);
    }
    Ok((removed, generated))
}

/// Replaces the closing's files in the catalogue; false when the captured catalogue went stale.
fn record_files(
    store: &Store,
    origin: HistoryStart,
    closing: &file::Range,
    outputs: Outputs,
) -> Result<bool, StoreError> {
    let Outputs { written, segmented, view, nodes: applied_nodes, revisions } = outputs;
    let end = *closing.blocks().end();
    let latest = store.core().published.load_full();
    let (mut dropped, leaving) =
        leaving_entries(store, &latest.published, origin, end, segmented, &written)?;
    let (removed, generated) = replaced_identities(store, &written)?;
    let _ = store.core().fault(crate::store::Site::Written);
    let files_guard = store.core().files.write();
    let writing_guard = store.core().writing.lock();
    let transaction = store.core().db.begin_write()?;
    if outdated(&transaction, &revisions, &removed, &dropped)? {
        drop(transaction);
        drop(writing_guard);
        for identity in generated {
            identity.retire();
        }
        crate::prune::retired(store, &files_guard)?;
        drop(files_guard);
        return Ok(false);
    }
    recorded(
        store,
        transaction,
        origin,
        closing,
        written,
        removed,
        Recording { view: &view, leaving, revisions: &revisions, dropped: &mut dropped },
    )?;
    for old in dropped {
        old.retire();
    }
    parking_lot::MutexGuard::unlock_fair(writing_guard);
    drop(files_guard);
    if matches!(closing, file::Range::Changes(_)) {
        let _ = store.core().fault(crate::store::Site::Recorded);
    }
    if let Some(nodes) = &applied_nodes {
        store.core().retired_nodes.lock().queue(nodes);
    }
    Ok(true)
}

/// Whether the catalogue or the blocks the closing captured changed before its write, or the
/// files it replaces, `removed`, or drops, `dropped`, left the catalogue.
fn outdated(
    transaction: &redb::WriteTransaction,
    revisions: &Revisions,
    removed: &[Removed],
    dropped: &[Removed],
) -> Result<bool, StoreError> {
    let file_rows = transaction.open_table(FILES)?;
    let stored_rows = transaction.open_table(crate::block::BLOCKS)?;
    let mut stale = !revisions.matches(&stored_rows)?;
    for old in removed.iter().chain(dropped) {
        stale = stale || !old.matches(&file_rows)?;
    }
    Ok(stale)
}

/// What recording a closing needs from the work before it.
struct Recording<'recording> {
    view: &'recording Arc<crate::store::view::View>,
    leaving: Leaving<'recording>,
    revisions: &'recording Revisions,
    dropped: &'recording mut [Removed],
}

/// Records `written` in place of `removed`, the files `closing` replaces.
fn recorded(
    store: &Store,
    transaction: redb::WriteTransaction,
    origin: HistoryStart,
    closing: &file::Range,
    written: Vec<Written>,
    removed: Vec<Removed>,
    recording: Recording<'_>,
) -> Result<(), StoreError> {
    let Recording { view, leaving, revisions, dropped } = recording;
    let blocks_per_file = store.chain().blocks_per_file();
    let end = *closing.blocks().end();
    let range = matches!(closing, file::Range::Changes(_));
    if !record(
        store,
        transaction,
        written,
        removed,
        if range {
            Some((end / blocks_per_file * blocks_per_file, Arc::clone(view), leaving))
        } else {
            None
        },
        |transaction, next, files, metadata| {
            let mut block_table = transaction.open_table(crate::block::BLOCKS)?;
            match closing {
                file::Range::Snapshot(point) if *point < origin.history => {
                    let _ = metadata.insert(crate::store::SNAPSHOT, *point + 1)?;
                }
                file::Range::Snapshot(_) => {
                    let _ = metadata.remove(crate::store::SNAPSHOT)?;
                }
                file::Range::Changes(_) | file::Range::Segment(_) => {}
            }
            // reason: only a changes closing drops segments, so `dropped` is empty otherwise.
            for old in dropped {
                old.forget(files, next)?;
            }
            if range {
                let frontier = (end / blocks_per_file)
                    .checked_add(1)
                    .ok_or(StoreError::BlockNumberOverflow)?;
                crate::store::write_metadata(metadata, crate::store::OPEN, Some(frontier))?;
            }
            revisions.remove(
                files,
                &mut block_table,
                revisions.blocks.clone(),
                &mut transaction.open_table(crate::block::BODIES)?,
            )?;
            Ok(Vec::new())
        },
    )? {
        return Err(StoreError::CatalogueMismatch);
    }
    Ok(())
}

type Members<'entries> = Vec<(&'entries Entry, Option<Box<index::closing::Prepared<'entries>>>)>;
type Groups<'entries> = BTreeMap<file::packed::Kind, Members<'entries>>;

/// Writes the body file of the snapshot's block when its changes closed before the snapshot.
fn extrinsics_changes(
    context: &Closing<'_, BlockTrie<FlatStorage>>,
    origin: HistoryStart,
) -> Result<Vec<Written>, StoreError> {
    let read = &context.published.read;
    let finalized = context.published.published.finalized.map(|(number, _)| number);
    if origin.flat != 0
        && *context.range == file::Range::Snapshot(origin.flat)
        && crate::block::at(&read.open_table(crate::block::BLOCKS)?, origin.flat, finalized)?
            .is_some_and(|(_, row)| row.value().body.is_some())
    {
        return context
            .file(
                Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
                file::Range::Changes(origin.flat..=origin.flat),
            )
            .map(|file| file.into_iter().collect());
    }
    Ok(Vec::new())
}

/// One builder for each file of `wanted`, in the same order.
fn run_builders(
    writing: &Writing<'_>,
    wanted: &[index::Wanted<'_>],
    lease: &Arc<crate::store::Lease>,
) -> Result<Vec<parking_lot::Mutex<index::RunBuilder>>, StoreError> {
    let mut builders = Vec::with_capacity(wanted.len());
    for wanted_file in wanted {
        let builder = index::RunBuilder::new_in(
            writing.scratch()?,
            *wanted_file.blocks().start(),
            None,
            Arc::clone(lease),
        )?;
        builders.push(parking_lot::Mutex::new(builder));
    }
    Ok(builders)
}

/// The tasks of a closing's outputs, and whether its body file already holds the closing's bodies.
fn planned<'entries>(
    published: &crate::store::Committed,
    origin: HistoryStart,
    closing: &file::Range,
    groups: Groups<'entries>,
    blocks_per_file: u32,
) -> Result<(Vec<Task<'entries>>, Filed), StoreError> {
    let end = *closing.blocks().end();
    let file_rows = published.read.open_table(FILES)?;
    let held_bodies = if matches!(closing, file::Range::Changes(_))
        && holds(
            &file_rows,
            &Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
            &file::Range::Changes(origin.changes()..=end),
        )? {
        Filed::Held
    } else {
        Filed::Missing
    };
    let merkle_range = match closing {
        file::Range::Snapshot(point) if *point == origin.flat => Some(closing.clone()),
        file::Range::Changes(_) | file::Range::Segment(_) => {
            Some(file::Range::Changes(origin.changes()..=end))
        }
        file::Range::Snapshot(_) => None,
    };
    let merkle_range = match merkle_range {
        Some(range) if !holds(&file_rows, &Kind::Chain(file::Chain::Merkle), &range)? => {
            Some(range)
        }
        Some(_) | None => None,
    };
    let mut header_ranges = Vec::new();
    if matches!(closing, file::Range::Changes(_)) {
        for domain in origin.headers() / blocks_per_file..=end / blocks_per_file {
            let first = origin.headers().max(domain * blocks_per_file);
            let last = u32::try_from(
                ((u64::from(domain) + 1) * u64::from(blocks_per_file) - 1).min(u64::from(end)),
            )
            .expect("a block number below the end fits in 32 bits");
            let headers = file::Range::Changes(first..=last);
            if !holds(&file_rows, &Kind::Chain(file::Chain::Block), &headers)? {
                header_ranges.push(headers);
            }
        }
    }
    drop(file_rows);
    let tasks: Vec<_> = merkle_range
        .map(Task::Merkle)
        .into_iter()
        .chain(header_ranges.into_iter().map(Task::Headers))
        .chain(
            groups.into_iter().map(|(physical, group)| Task::Entries { physical, entries: group }),
        )
        .collect();
    Ok((tasks, held_bodies))
}

/// The current counts and run indexes of the changes files written for the entries.
fn current_runs(written: &mut [Written]) -> BTreeMap<(Kind, u32), snapshot::Current> {
    let mut current = BTreeMap::new();
    for file in written {
        if matches!(file.kind, Kind::Storage(file::Storage::Changes(_))) {
            let key = (file.kind.clone(), *file.record.range.blocks().start());
            let _ = current.insert(key, file.current(None));
        }
    }
    current
}

/// Orders a closing's files as its record applies them: by kind, then by first block.
fn sort_written(written: &mut [Written]) {
    written.sort_unstable_by(|left, right| {
        output_order(&left.kind)
            .cmp(&output_order(&right.kind))
            .then_with(|| left.kind.cmp(&right.kind))
            .then_with(|| {
                left.record.range.blocks().start().cmp(right.record.range.blocks().start())
            })
    });
}

/// The state a region's rows are read from, its Merkle inventory, the flat state that keeps its
/// rows when there is one, and the execution run that spilled them.
struct Backing<'source, B> {
    state: &'source B,
    inventory: &'source shukuzo_core::merkle::MerkleValues,
    flat: Option<&'source BlockTrie<FlatStorage>>,
    spilled: Option<&'source crate::execution::Run>,
}

/// The shared inputs for closing an applied or executed range.
struct Closing<'output, B> {
    writing: &'output Writing<'output>,
    published: &'output crate::store::Committed,
    backing: Backing<'output, B>,
    range: &'output file::Range,
    lease: &'output Arc<crate::store::Lease>,
    starts: &'output BTreeMap<Entry, u32>,
    indices: &'output changes::Indices,
    live: snapshot::Live<'output>,
}

/// The wanted Index changes files of a closing, each with the builder of its runs.
type Built<'wanted> = core::iter::Peekable<
    core::iter::Zip<
        core::slice::Iter<'wanted, index::Wanted<'wanted>>,
        std::vec::IntoIter<parking_lot::Mutex<index::RunBuilder>>,
    >,
>;

impl<
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>,
> Closing<'_, B>
{
    /// Writes one Merkle, block, or bootstrap body file.
    fn file(&self, kind: Kind, range: file::Range) -> Result<Option<Written>, StoreError> {
        written_file(self.writing, self.published, &self.backing, kind, range, None)
    }

    /// Writes the regions of one physical file, with one shared Keys dictionary where needed.
    fn entries_file(
        &self,
        builders: &[parking_lot::Mutex<index::RunBuilder>],
        group: (file::packed::Kind, Members<'_>),
        held_bodies: Filed,
        range: &file::Range,
    ) -> Result<Vec<Written>, StoreError> {
        let (physical, entries) = group;
        let binding = file::packed::Binding {
            chain: self.writing.chain,
            kind: physical,
            range: range.clone(),
        };
        let mut encoded = Vec::new();
        let output = write_kind(self.writing, &binding, |mut packed| {
            if matches!(physical, file::packed::Kind::Changes | file::packed::Kind::Snapshot) {
                packed = packed.train_keys(|sampling| {
                    self.sample_entries(physical, &entries, range, sampling)
                })?;
            }
            for (entry, prepared) in entries {
                let mut observer = prepared.map(|prepared| (*prepared).bind(builders));
                let held = *entry == Entry::Extrinsics && held_bodies == Filed::Held;
                if let Some(index) = observer.as_mut().filter(|_| held) {
                    index.held_bodies()?;
                }
                if !held {
                    let kind = storage_kind(physical, entry);
                    let (next, region) = Writer::prepare(
                        self.writing,
                        self.published,
                        &self.backing,
                        &kind,
                        range.clone(),
                    )?
                    .append(None, packed, observer.as_mut())?;
                    packed = next;
                    encoded.extend(region);
                }
                if let Some(observer) = observer {
                    observer.finish()?;
                }
            }
            Ok(packed)
        })?;
        finished(output, encoded)
    }

    /// Samples every region's keys for the file's shared dictionary.
    fn sample_entries(
        &self,
        physical: file::packed::Kind,
        entries: &Members<'_>,
        range: &file::Range,
        sampling: &mut file::packed::Sampling<'_>,
    ) -> Result<(), StoreError> {
        for (entry, _) in entries {
            let kind = storage_kind(physical, entry);
            Writer::prepare(self.writing, self.published, &self.backing, &kind, range.clone())?
                .sample(sampling)?;
        }
        Ok(())
    }

    /// Writes the Snapshot file at the end of the range.
    fn snapshot_file(
        &self,
        entries: &BTreeSet<Entry>,
        current: &BTreeMap<(Kind, u32), snapshot::Current>,
    ) -> Result<Vec<Written>, StoreError> {
        let end = *self.range.blocks().end();
        let binding = file::packed::Binding {
            chain: self.writing.chain,
            kind: file::packed::Kind::Snapshot,
            range: file::Range::Snapshot(end),
        };
        let mut encoded = Vec::new();
        let output = write_kind(self.writing, &binding, |packed| {
            let selected = snapshot::select_storage(
                &snapshot::Selecting {
                    chain: self.writing.chain,
                    blocks_per_file: self.writing.blocks_per_file,
                },
                &self.published.published,
                &self.live,
                entries.iter().filter(|entry| matches!(entry, Entry::Main(_) | Entry::Child(_))),
                self.starts,
                current,
                self.range,
            )?;
            let (packed, regions) =
                snapshots(self.writing, self.published, &self.backing, &selected, end, packed)?;
            encoded.extend(regions);
            Ok(packed)
        })?;
        finished(output, encoded)
    }

    /// Writes the Index file of `range`: the changes of each index entry from its runs in `built`,
    /// then the entry's snapshot region.
    fn index_file(
        &self,
        range: file::Range,
        mut built: Built<'_>,
    ) -> Result<Vec<Written>, StoreError> {
        let binding = file::packed::Binding {
            chain: self.writing.chain,
            kind: file::packed::Kind::Index,
            range,
        };
        let mut encoded = Vec::new();
        let output = write_kind(self.writing, &binding, |mut packed| {
            for occurrence in Occurrence::ALL {
                for entry in self.indices.keys() {
                    packed =
                        self.index_entry(entry, occurrence, &mut built, &mut encoded, packed)?;
                }
            }
            Ok(packed)
        })?;
        finished(output, encoded)
    }

    /// Writes `entry`'s changes from its runs in `built`, then its snapshot region, into `packed`,
    /// adding what it encoded to `encoded`.
    fn index_entry<'packed>(
        &self,
        entry: &Entry,
        occurrence: Occurrence,
        built: &mut Built<'_>,
        encoded: &mut Vec<Encoded>,
        mut packed: file::packed::Packed<'packed>,
    ) -> Result<file::packed::Packed<'packed>, StoreError> {
        let Self {
            writing,
            published,
            backing,
            lease: _,
            starts: _,
            indices: _,
            range: closing,
            live: _,
        } = self;
        let physical = writing.interpretation.entry(occurrence, entry)?;
        let mut current = BTreeMap::new();
        while let Some((wanted_file, builder)) = built.next_if(|(wanted, _)| {
            wanted.index() == entry && wanted.occurrence() == Some(occurrence)
        }) {
            let range = wanted_file.blocks();
            let builder = builder.into_inner();
            if builder.refused() {
                continue;
            }
            let runs = Arc::new(builder.finish()?);
            let kind = Kind::Storage(file::Storage::Changes(physical.clone()));
            let rows = index::Rows::Runs { runs: &runs, active: None };
            let (next, file) = Writer::prepare(
                writing,
                published,
                backing,
                &kind,
                file::Range::Changes(range.clone()),
            )?
            .append(Some(&rows), packed, None)?;
            packed = next;
            if let Some(mut file) = file {
                let _ = current.insert((kind, *range.start()), file.current(Some(runs)));
                encoded.push(file);
            }
        }
        if occurrence != Occurrence::Keys {
            return Ok(packed);
        }
        let snapshot = self.index_snapshot(entry, &physical, &current);
        let Some(source) = (match snapshot {
            Ok(snapshot) => snapshot,
            Err(error) if error.kind() == crate::ErrorKind::Source => return Ok(packed),
            Err(error) => return Err(error),
        }) else {
            return Ok(packed);
        };
        let kind = Kind::Storage(file::Storage::Snapshot(physical));
        let rows = index::Rows::Snapshot { snapshot: &source, active: None };
        let range = file::Range::Snapshot(*closing.blocks().end());
        let (next, region) = Writer::prepare(writing, published, backing, &kind, range)?.append(
            Some(&rows),
            packed,
            None,
        )?;
        encoded.extend(region);
        Ok(next)
    }

    /// The snapshot of the index `entry` at the closing's end, where its rule selects one.
    fn index_snapshot(
        &self,
        entry: &Entry,
        physical: &Entry,
        current: &BTreeMap<(Kind, u32), snapshot::Current>,
    ) -> Result<Option<index::Snapshot>, StoreError> {
        let Self { writing, published, backing, lease, starts, indices, range: closing, live: _ } =
            self;
        let state = backing.state;
        let end = *closing.blocks().end();
        let files = &published.published.catalogue;
        let physical_starts =
            starts.get(entry).map(|&start| BTreeMap::from([(physical.clone(), start)]));
        let starts = physical_starts.as_ref().unwrap_or(starts);
        snapshot::select_index(
            &snapshot::Selecting { chain: writing.chain, blocks_per_file: writing.blocks_per_file },
            &published.published,
            physical,
            starts,
            current,
            closing,
            |previous| index::SnapshotMode::new(indices.get(entry), previous, files, end),
            |mode| {
                snapshot::exact(mode.snapshot(
                    index::Writer { writing, lease },
                    state,
                    if matches!(mode, index::SnapshotMode::Full(_)) { entry } else { physical },
                    end,
                    current,
                ))
            },
            |mode| {
                let selected =
                    if matches!(mode, index::SnapshotMode::Full(_)) { entry } else { physical };
                mode.snapshot(index::Writer { writing, lease }, state, selected, end, current)
            },
        )
    }
}

impl<
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>
        + Sync,
> Closing<'_, B>
{
    /// Writes the snapshots and indices once the changes files' run indexes are known.
    fn derived_files(
        &self,
        pool: &rayon::ThreadPool,
        entries: &BTreeSet<Entry>,
        wanted: &[index::Wanted<'_>],
        builders: Vec<parking_lot::Mutex<index::RunBuilder>>,
        range: file::Range,
        written: &mut Vec<Written>,
    ) -> Result<(), StoreError> {
        let current = current_runs(written);
        // reason: one builder was made for each wanted file, in the same order.
        let built = wanted.iter().zip(builders).peekable();
        let (snapshots, indexed) = pool.install(|| {
            rayon::join(|| self.snapshot_file(entries, &current), || self.index_file(range, built))
        });
        written.extend(snapshots?);
        written.extend(indexed?);
        Ok(())
    }
}

/// The kind of an entry's region in the physical file.
fn storage_kind(physical: file::packed::Kind, entry: &Entry) -> Kind {
    Kind::Storage(if physical == file::packed::Kind::Snapshot {
        file::Storage::Snapshot(entry.clone())
    } else {
        file::Storage::Changes(entry.clone())
    })
}

/// One closing task: the range's Merkle file, one header file, or one entry's files.
enum Task<'entries> {
    Merkle(file::Range),
    Headers(file::Range),
    Entries { physical: file::packed::Kind, entries: Members<'entries> },
}

/// Runs `tasks` on one loop per `pool` thread, each loop taking the next ordinal, so at most the
/// pool's width of tasks is live at once; each result keeps its task's ordinal.
fn workers<T: Send, R: Send>(
    pool: &rayon::ThreadPool,
    tasks: Vec<T>,
    run: impl Fn(T) -> R + Sync,
) -> Vec<R> {
    #[expect(
        clippy::disallowed_types,
        reason = "every worker takes its next ordinal from the one counter"
    )]
    let next = AtomicUsize::new(0);
    let slots: Vec<_> =
        tasks.into_iter().map(|task| parking_lot::Mutex::new((Some(task), None))).collect();
    let (next, slots_ref, run) = (&next, &slots, &run);
    pool.in_place_scope(|scope| {
        for _ in 0..pool.current_num_threads().min(slots_ref.len()) {
            scope.spawn(move |_| drain(slots_ref, next, run));
        }
    });
    slots
        .into_iter()
        // reason: in_place_scope joins every loop, and the loops drain every ordinal.
        .map(|slot| slot.into_inner().1.expect("every ordinal ran exactly once"))
        .collect()
}

/// Runs the slots' tasks in the order the shared ordinal hands them out.
#[expect(
    clippy::disallowed_types,
    reason = "every worker takes its next ordinal from the one counter"
)]
fn drain<T, R>(
    slots: &[parking_lot::Mutex<(Option<T>, Option<R>)>],
    next: &AtomicUsize,
    run: &impl Fn(T) -> R,
) {
    // reason: the ordinal only hands out slots; each slot's own mutex orders its contents.
    while let Some(slot) = slots.get(next.fetch_add(1, atomic::Ordering::Relaxed)) {
        // reason: the shared ordinal hands each slot to exactly one loop.
        let task = slot.lock().0.take().expect("each ordinal runs once");
        let result = run(task);
        slot.lock().1 = Some(result);
    }
}

fn output_order(kind: &Kind) -> u8 {
    match kind {
        Kind::Storage(file::Storage::Changes(Entry::Index(_))) => 1,
        Kind::Storage(file::Storage::Changes(_)) => 0,
        Kind::Storage(file::Storage::Snapshot(Entry::Index(_))) => 2,
        Kind::Storage(file::Storage::Snapshot(_)) => 3,
        Kind::Chain(file::Chain::Merkle) => 4,
        Kind::Chain(file::Chain::Block) => 5,
    }
}

/// Writes the snapshot regions of `entries` at `end` into `packed`, a Snapshot file: one Keys
/// dictionary from every region's pages, then each region.
fn snapshots<
    'packed,
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>,
>(
    writing: &Writing<'_>,
    published: &crate::store::Committed,
    state_source: &Backing<'_, B>,
    entries: &[Entry],
    end: u32,
    packed: file::packed::Packed<'packed>,
) -> Result<(file::packed::Packed<'packed>, Vec<Encoded>), StoreError> {
    let range = file::Range::Snapshot(end);
    let mut packed = packed.train_keys(|sampling| {
        for entry in entries {
            let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
            Writer::prepare(writing, published, state_source, &kind, range.clone())?
                .sample(sampling)?;
        }
        Ok(())
    })?;
    let mut written = Vec::new();
    for entry in entries {
        let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
        let (next, encoded) =
            Writer::prepare(writing, published, state_source, &kind, range.clone())?
                .append(None, packed, None)?;
        packed = next;
        written.extend(encoded);
    }
    Ok((packed, written))
}

struct Encoded {
    kind: Kind,
    range: file::Range,
    counts: snapshot::Counts,
}

impl Encoded {
    fn current(&mut self, runs: Option<Arc<index::Runs>>) -> snapshot::Current {
        snapshot::Current {
            range: self.range.clone(),
            blocks: core::mem::take(&mut self.counts),
            runs,
        }
    }

    fn finish(self, facts: file::packed::Facts) -> Outcome {
        let points = match &self.kind {
            Kind::Storage(storage) => {
                crate::point::written(facts.reader, storage, *self.range.blocks().start(), None)
            }
            Kind::Chain(_) => None,
        };
        let counts = if matches!(self.kind, Kind::Storage(_)) {
            facts.blocks
        } else {
            snapshot::Counts::new()
        };
        Outcome { counts, points }
    }
}

/// A finished region's per-block counts and key locations.
struct Outcome {
    counts: snapshot::Counts,
    points: Option<crate::point::ChangesKeys<'static>>,
}

pub(crate) struct Written {
    kind: Kind,
    record: file::Record,
    blocks: snapshot::Counts,
    points: Option<crate::point::ChangesKeys<'static>>,
}

const _: () = assert!(
    size_of::<Written>() <= 2048,
    "a written file stays a few hundred bytes, since a closing keeps one per output in a vector",
);

// reason: a persisted writer replacement supersedes cached damage and descriptors of its old inode.
pub(crate) fn checked(core: &crate::store::Core, file: &crate::File) {
    core.readers.remove(&file.hash());
    core.checked.lock().insert(&file.hash(), None);
}

/// The entries whose segments a range's close drops without a changes file, each with the keys
/// of those segments, whose rows leave the range.
pub(crate) type Leaving<'keys> = Vec<(Entry, Vec<crate::point::ChangesKeys<'keys>>)>;

/// The catalogue row for a finished file with its native writer's per-block counts.
fn file_record(
    kind: &Kind,
    range: file::Range,
    claim: &file::raw::Claim,
    counts: &snapshot::Counts,
) -> Result<file::Record, StoreError> {
    let logical = match kind {
        Kind::Storage(file::Storage::Snapshot(entry) | file::Storage::Changes(entry)) => {
            let mut count: u64 = 0;
            for held in counts.values() {
                count = count.checked_add(u64::from(*held)).ok_or(StoreError::CountOverflow)?;
            }
            file::LogicalWrites::new(if count == 0 {
                Vec::new()
            } else {
                vec![(entry.clone(), count)]
            })?
        }
        Kind::Chain(_) => file::LogicalWrites::default(),
    };
    Ok(file::Record { file: claim.file, range, crc: claim.footer_crc, writes: logical })
}

/// A native file ready to replace the captured catalogue rows it was built from.
pub(crate) struct Replacement {
    pub kind: Kind,
    pub record: file::Record,
    pub removed: Removed,
}

impl Replacement {
    pub(crate) fn new(
        kind: Kind,
        range: file::Range,
        claim: &file::raw::Claim,
        counts: &snapshot::Counts,
        removed: Removed,
    ) -> Result<Self, StoreError> {
        let record = file_record(&kind, range, claim, counts)?;
        Ok(Self { kind, record, removed })
    }

    pub(crate) fn install(
        &mut self,
        core: &Arc<crate::store::Core>,
        files: &mut Files<'_>,
        published: &mut crate::store::Published,
    ) -> Result<(), StoreError> {
        replace(core, files, published, &self.kind, &self.record, &mut self.removed)
    }
}

/// The shared recording transaction; callers add only their own progress inside it. A range's
/// close passes the range's first block, the view its apply committed, which the publication
/// takes before the range's files are recorded, and its leaving entries: the range leaves the
/// key indexes and node files, and its files index nothing.
pub(crate) fn record(
    store: &Store,
    transaction: redb::WriteTransaction,
    written: Vec<Written>,
    mut removed: Vec<Removed>,
    applied: Option<(u32, Arc<crate::store::view::View>, Leaving<'_>)>,
    progress: impl FnOnce(
        &redb::WriteTransaction,
        &mut crate::store::Published,
        &mut Files<'_>,
        &mut redb::Table<'_, u8, u32>,
    ) -> Result<Vec<Arc<crate::pin::Identity>>, StoreError>,
) -> Result<bool, StoreError> {
    let mut files = transaction.open_table(FILES)?;
    // reason: a later capture of a kind is taken as the earlier replacements of that kind leave
    // the catalogue, so its replacement checks it once they are applied.
    for (index, old) in removed.iter().enumerate() {
        if !removed.iter().take(index).any(|earlier| earlier.kind == old.kind)
            && !old.matches(&files)?
        {
            return Ok(false);
        }
    }
    let mut metadata = transaction.open_table(crate::store::METADATA)?;
    let mut revisions = transaction.open_table(crate::store::CATALOGUE_REVISION)?;
    crate::store::files_changed(&mut metadata, &mut revisions)?;
    let mut next = store.core().facts();
    let leaving = match applied {
        Some((range, view, leaving)) => {
            let _ = next.indexes.remove_mut(&range);
            let _ = next.nodes.remove_mut(&range);
            next.view = view;
            leaving
        }
        None => Vec::new(),
    };
    crate::code::history::written::<crate::code::history::CodeHash>(
        &transaction,
        written_starts(&written),
    )?;
    crate::code::history::written::<crate::code::history::HeapPages>(
        &transaction,
        written_starts(&written),
    )?;
    let head = metadata.get(crate::store::HISTORY_HEAD)?.map(|head| head.value());
    // reason: executed history joins the flat rows, and a close's leaving entries forget its
    // range, in the state database first, and the publication takes its view: a join a failed
    // record leaves names a range whose files are not held, below the warp target's snapshot,
    // which every read of the range meets first; a forget it leaves is repeated by the open
    // that completes the range's close.
    let joining = written.iter().any(|file| file.joins(head));
    let state = (if joining || !leaving.is_empty() {
        Some(store.core().state.begin_write())
    } else {
        None
    })
    .transpose()?;
    let mut flat = state.as_ref().map(flat_tables).transpose()?;
    // reason: every written file replaces one removal, so the two lists have one length.
    for (file, old) in written.into_iter().zip(&mut removed) {
        record_file(store.core(), &mut files, &mut next, flat.as_mut(), head, file, old)?;
    }
    let obsolete = progress(&transaction, &mut next, &mut files, &mut metadata)?;
    // reason: the progress drops the leaving segments from the catalogue, so no kept file of
    // the range holds their keys.
    if let Some(flat) = flat.as_mut() {
        for (entry, segments) in leaving {
            crate::point::forget(store.core(), flat, &next.catalogue, &entry, segments)?;
        }
    }
    drop(flat);
    if let Some(state) = state {
        crate::sync::commit(state, &store.core().state_writes)?;
        next.view = Arc::new(next.view.again(&store.core().state)?);
    }
    drop((files, metadata));
    drop(revisions);
    store.commit_flushed(transaction, next)?;
    for old in removed {
        old.retire();
    }
    for identity in obsolete {
        identity.retire();
    }
    Ok(true)
}

/// The kind and first block of each written file.
fn written_starts(written: &[Written]) -> impl Iterator<Item = (&Kind, u32)> {
    written.iter().map(|file| (&file.kind, *file.record.range.blocks().start()))
}

/// The main and child flat tables of the state database's write transaction.
fn flat_tables(
    state: &redb::WriteTransaction,
) -> Result<crate::state::flat::Tables<'_>, StoreError> {
    Ok(crate::state::flat::Tables {
        main: state.open_table(crate::state::STATE)?,
        children: state.open_table(crate::state::CHILDREN)?,
    })
}

/// Records `file` in place of `removed`; executed history joins its keys to `flat`, the flat
/// rows a record at the history head `head` joins.
fn record_file(
    core: &Arc<crate::store::Core>,
    files: &mut Files<'_>,
    next: &mut crate::store::Published,
    flat: Option<&mut crate::state::flat::Tables<'_>>,
    head: Option<u32>,
    mut file: Written,
    removed: &mut Removed,
) -> Result<(), StoreError> {
    replace(core, files, next, &file.kind, &file.record, removed)?;
    let blocks_per_file = core.chain.blocks_per_file();
    file.index(&mut next.indexes, blocks_per_file, next.view.applied)?;
    // reason: the closes apply every range after the history head to the flat rows, with their
    // ranges; a changes file at or below it is executed history, whose keys join the ranges of
    // their rows here.
    let joins = file.joins(head);
    if joins
        && let Some(tables) = flat
        && let Kind::Storage(file::Storage::Changes(entry)) = &file.kind
        && let Some(mut points) = file.points
        && let file::Range::Changes(blocks) = &file.record.range
        && let Some(head) = head
    {
        let crate::state::flat::Tables { main: state, children } = tables;
        let range = *blocks.start() / blocks_per_file;
        let child = match entry {
            Entry::Child(child) => {
                Some(sp_storage::ChildInfo::new_default(child).prefixed_storage_key().into_inner())
            }
            Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
        };
        let _joining_guard = joining();
        let keys = points.keys();
        walked(keys);
        let mut runs = keys.runs(&Bound::Unbounded);
        while let Some(run) = runs.next()? {
            match &child {
                None => crate::state::flat::join(state, &run.key(), head, range)?,
                Some(child) => {
                    crate::state::flat::join(children, &(child.as_slice(), run.key()), head, range)?
                }
            }
        }
    }
    Ok(())
}

impl Written {
    /// The kind of the written file.
    pub(crate) fn kind(&self) -> &Kind {
        &self.kind
    }

    /// The catalogue record of the written file.
    pub(crate) fn record(&self) -> &file::Record {
        &self.record
    }

    /// Moves the completed file's catalogue key and record into the execution spill.
    pub(crate) fn into_record(self) -> (Kind, file::Record) {
        (self.kind, self.record)
    }

    /// A pending record of `key` joining the published view, with the Keys of a main or child
    /// changes file, which join their flat rows' ranges, read again from its file.
    pub(crate) fn pending(
        core: &Arc<crate::store::Core>,
        key: (Kind, u32),
        record: file::Record,
    ) -> Result<Self, StoreError> {
        let (kind, from) = key;
        let points = match &kind {
            Kind::Storage(storage @ file::Storage::Changes(Entry::Main(_) | Entry::Child(_))) => {
                let pin =
                    crate::pin::open_row(core, &core.chain.genesis_hash(), &kind, from, &record)?;
                let bytes = pin.read_bytes()?;
                crate::point::derive(pin.into_raw(bytes)?, storage, from, None)?
            }
            Kind::Storage(_) | Kind::Chain(_) => None,
        };
        Ok(Self { kind, record, blocks: snapshot::Counts::new(), points })
    }

    /// Whether this file is executed history whose keys join their flat rows' ranges: a main or
    /// child changes file of a range at or below the history head, with its derived points.
    fn joins(&self, head: Option<u32>) -> bool {
        matches!(
            &self.kind,
            Kind::Storage(file::Storage::Changes(Entry::Main(_) | Entry::Child(_)))
        ) && self.points.is_some()
            && matches!(
                &self.record.range,
                file::Range::Changes(blocks) if head.is_some_and(|head| *blocks.end() <= head)
            )
    }

    /// Adds the keys of a changes file holding versions of a file range after `applied` to that
    /// range's key index in `indexes`, from the Keys its writer read back; any other file adds
    /// nothing.
    pub(crate) fn index(
        &mut self,
        indexes: &mut crate::state::index::Indexes,
        blocks_per_file: u32,
        applied: u32,
    ) -> Result<(), StoreError> {
        if let (Kind::Storage(file::Storage::Changes(entry)), Some(points)) =
            (&self.kind, &mut self.points)
            && crate::state::index::indexed(&self.record.range, applied)
        {
            crate::state::index::extend(
                indexes,
                entry,
                &self.record.range.blocks(),
                points.keys(),
                blocks_per_file,
            )?;
        }
        Ok(())
    }

    /// The file `claim` names, written as `kind` over `range` with the `outcome` of its region.
    fn new(
        kind: Kind,
        range: file::Range,
        claim: &file::raw::Claim,
        outcome: Outcome,
    ) -> Result<Self, StoreError> {
        let Outcome { counts, points } = outcome;
        let record = file_record(&kind, range, claim, &counts)?;
        Ok(Self { kind, record, blocks: counts, points })
    }

    /// This closing's view of the file: its record, the per-block counts its writer returned and
    /// the run source an Index changes file's writer replayed. The counts move to the view, the
    /// counts' only reader.
    fn current(&mut self, runs: Option<Arc<index::Runs>>) -> snapshot::Current {
        snapshot::Current {
            range: self.record.range.clone(),
            blocks: core::mem::take(&mut self.blocks),
            runs,
        }
    }
}

/// Marks the calling thread as joining a file's keys to their flat rows while the result lives.
fn joining() -> impl Sized {
    cfg_select! {
        test => file::raw::tests::reads::Joining::enter(),
        _ => {}
    }
}

/// Records one walk of a file's keys region.
fn walked(keys: &file::raw::paged::Pages<'_>) {
    cfg_select! {
        test => file::raw::tests::reads::walk(keys.hash(), keys.region()),
        _ => {
            let _ = keys;
        }
    }
}

fn write_kind(
    writing: &Writing<'_>,
    binding: &file::packed::Binding,
    write: impl for<'packed> FnOnce(
        file::packed::Packed<'packed>,
    ) -> Result<file::packed::Packed<'packed>, StoreError>,
) -> Result<Option<(file::raw::Claim, file::packed::Directory, file::packed::Finished)>, StoreError>
{
    write_kind_in(writing, writing.directory, Flush::Synced, binding, write)
}

/// Writes the file of `binding` into `directory`, flushed as `flush`.
fn write_kind_in(
    writing: &Writing<'_>,
    directory: &Path,
    flush: Flush,
    binding: &file::packed::Binding,
    write: impl for<'packed> FnOnce(
        file::packed::Packed<'packed>,
    ) -> Result<file::packed::Packed<'packed>, StoreError>,
) -> Result<Option<(file::raw::Claim, file::packed::Directory, file::packed::Finished)>, StoreError>
{
    let bytes = binding.bytes(writing.blocks_per_file);
    let output = persist_at(
        directory,
        writing.writes,
        flush,
        |output| {
            let packed = file::packed::Packed::new(
                output,
                writing.pending.path(),
                &bytes,
                binding.domain(),
                0,
            )?;
            let (claim, packed_directory, finished) = write(packed)?.finish()?;
            Ok(if !packed_directory.is_empty() {
                Some((claim, (packed_directory, finished)))
            } else {
                None
            })
        },
        |_, facts| Ok(facts),
    )?;
    let Some((claim, (packed_directory, finished))) = output else { return Ok(None) };
    writing.checked.lock().record_directory(
        &claim.file.hash(),
        packed_directory.footer.clone(),
        Arc::<[u8]>::from(bytes),
    );
    Ok(Some((claim, packed_directory, finished)))
}

fn finished(
    output: Option<(file::raw::Claim, file::packed::Directory, file::packed::Finished)>,
    encoded: Vec<Encoded>,
) -> Result<Vec<Written>, StoreError> {
    let Some((claim, _, facts)) = output else { return Ok(Vec::new()) };
    let mut written = Vec::with_capacity(encoded.len());
    // reason: the facts iterator yields one entry for each region the file holds, in order.
    for (region, row) in encoded.into_iter().zip(facts) {
        let (_, region_facts) = row?;
        let kind = region.kind.clone();
        let range = region.range.clone();
        written.push(Written::new(kind, range, &claim, region.finish(region_facts))?);
    }
    Ok(written)
}

/// Writes one closing region with its own physical file.
fn written_file<
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>,
>(
    writing: &Writing<'_>,
    published: &crate::store::Committed,
    backing: &Backing<'_, B>,
    kind: Kind,
    range: file::Range,
    rows: Option<&index::Rows<'_>>,
) -> Result<Option<Written>, StoreError> {
    let written =
        Writer::prepare(writing, published, backing, &kind, range.clone())?.file(rows, None)?;
    written.map(|(claim, outcome)| Written::new(kind, range, &claim, outcome)).transpose()
}

/// Whether one file holds the complete declared domain of `range`.
pub(crate) fn holds(
    files: &impl ReadableTable<(Kind, u32), file::Record>,
    kind: &Kind,
    range: &file::Range,
) -> Result<bool, StoreError> {
    let wanted = file::domain(kind, range);
    let Some((_, row)) = files
        .range((kind.clone(), 0)..=(kind.clone(), *range.blocks().start()))?
        .next_back()
        .transpose()?
    else {
        return Ok(false);
    };
    let row = row.value();
    // reason: a segment's range merge has not written the file yet.
    let held = file::domain(kind, &row.range);
    Ok(!matches!(row.range, file::Range::Segment(_))
        && held.first <= wanted.first
        && held.last >= wanted.last)
}

/// Exact local facts serialized into a closing attempt.
pub(crate) struct Revisions {
    blocks: RangeInclusive<u32>,
    rows: BTreeMap<crate::block::Key, u32>,
}

impl Revisions {
    pub(crate) fn capture(
        table: &redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        blocks: RangeInclusive<u32>,
        finalized: Option<u32>,
    ) -> Result<Self, StoreError> {
        let finalized = finalized.unwrap_or(0);
        let mut rows = BTreeMap::new();
        for row in crate::block::rows_in(table, blocks.clone(), finalized)? {
            let (key, row) = row?;
            let _ = rows.insert(key.value(), row.value().revision);
        }
        Ok(Self { blocks, rows })
    }

    pub(crate) fn matches(&self, table: &Blocks<'_>) -> Result<bool, StoreError> {
        let mut expected = self.rows.iter();
        for row in table.range(
            crate::block::Key { number: *self.blocks.start(), hash: [0; blockchain::HASH_LEN] }
                ..=crate::block::Key {
                    number: *self.blocks.end(),
                    hash: [u8::MAX; blockchain::HASH_LEN],
                },
        )? {
            let (key, row) = row?;
            let Some((held, revision)) = expected.next() else { return Ok(false) };
            if *held != key.value() || *revision != row.value().revision {
                return Ok(false);
            }
        }
        Ok(expected.next().is_none())
    }

    pub(crate) fn remove(
        &self,
        files: &Files<'_>,
        table: &mut Blocks<'_>,
        blocks: RangeInclusive<u32>,
        bodies: &mut redb::Table<'_, crate::block::Key, &'static [u8]>,
    ) -> Result<(), StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "The blocks are a closing's range, which starts at or below its end."
        )]
        let captured = self.rows.range(
            crate::block::Key { number: *blocks.start(), hash: [0; blockchain::HASH_LEN] }
                ..=crate::block::Key {
                    number: *blocks.end(),
                    hash: [u8::MAX; blockchain::HASH_LEN],
                },
        );
        for (key, _) in captured {
            if holds(
                files,
                &Kind::Chain(file::Chain::Block),
                &file::Range::Changes(key.number..=key.number),
            )? {
                crate::block::remove(table, bodies, key)?;
            }
        }
        Ok(())
    }
}

/// A captured catalogue row, with the identity of the file it names.
struct RemovedRow {
    file: file::File,
    range: file::Range,
    footer_crc: u32,
    identity: Arc<crate::pin::Identity>,
}

/// Source identities captured before entering the write transaction.
pub(crate) struct Removed {
    kind: Kind,
    blocks: RangeInclusive<u32>,
    rows: BTreeMap<u32, RemovedRow>,
}

impl Removed {
    fn replaces(&self, range: &file::Range) -> bool {
        let own = range.blocks();
        self.blocks.contains(own.start()) && self.blocks.contains(own.end())
    }

    /// Retires the identity of each replaced source, releasing the captured identities.
    pub(crate) fn retire(self) {
        self.retire_except(None);
    }

    /// Retires the identity of each replaced source but `kept`, a source its replacement reuses.
    pub(crate) fn retire_except(&self, kept: Option<&file::File>) {
        for row in self.rows.values() {
            if kept.is_none_or(|kept| row.file != *kept) && self.replaces(&row.range) {
                row.identity.retire();
            }
        }
    }

    /// Partial sources are captured for staleness but stay in the catalogue.
    pub(crate) fn keys(&self) -> impl Iterator<Item = (Kind, u32)> {
        self.rows
            .iter()
            .filter(|(_, row)| self.replaces(&row.range))
            .map(|(from, _)| (self.kind.clone(), *from))
    }

    /// Removes the captured sources inside the captured blocks, once the catalogue still holds
    /// what was captured. Their identities retire after the commit. A replacement holds the
    /// same blocks, so the flat rows' ranges stand.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "forgetting spends the capture, so a caller holds the only reference to it"
    )]
    pub(crate) fn forget(
        &mut self,
        files: &mut Files<'_>,
        published: &mut crate::store::Published,
    ) -> Result<(), StoreError> {
        if !self.matches(files)? {
            return Err(StoreError::CatalogueMismatch);
        }
        for key in self.keys() {
            published.remove(&key);
            let _ = files.remove(key)?;
        }
        Ok(())
    }

    pub(crate) fn matches(
        &self,
        files: &impl ReadableTable<(Kind, u32), file::Record>,
    ) -> Result<bool, StoreError> {
        let mut captured = self.rows.iter();
        let previous = files
            .range((self.kind.clone(), 0)..=(self.kind.clone(), *self.blocks.start()))?
            .next_back()
            .transpose()?
            .filter(|(key, _)| key.value().1 < *self.blocks.start());
        for row in previous.into_iter().map(Ok).chain(files.range(
            (self.kind.clone(), *self.blocks.start())..=(self.kind.clone(), *self.blocks.end()),
        )?) {
            let (key, record) = row?;
            let actual = record.value();
            let own = actual.range.blocks();
            if own.end() < self.blocks.start() {
                continue;
            }
            let Some((from, expected)) = captured.next() else { return Ok(false) };
            let same_file = actual.file == expected.file && actual.range == expected.range;
            if key.value().1 != *from || !same_file || actual.crc != expected.footer_crc {
                return Ok(false);
            }
        }
        Ok(captured.next().is_none())
    }
}

pub(crate) fn removed(
    core: &Arc<crate::store::Core>,
    kind: &Kind,
    blocks: RangeInclusive<u32>,
) -> Result<Removed, StoreError> {
    let _files_guard = core.files.read();
    removed_after(core, &core.published.load_full(), kind, blocks, core::iter::empty())
}

/// [`removed`] in `published`, whose files a caller holding the files lock keeps current, as the
/// catalogue stands once `earlier`, replacements one transaction applies
/// before this one in order, have each forgotten their captured sources and inserted their
/// record: what this replacement then meets, which it checks when it is applied.
pub(crate) fn removed_after<'earlier>(
    core: &Arc<crate::store::Core>,
    published: &crate::store::Committed,
    kind: &Kind,
    blocks: RangeInclusive<u32>,
    earlier: impl IntoIterator<Item = (&'earlier Removed, &'earlier file::Record)>,
) -> Result<Removed, StoreError> {
    let mut forgotten = BTreeSet::new();
    let mut inserted = BTreeMap::new();
    for (old, record) in earlier.into_iter().filter(|(old, _)| old.kind == *kind) {
        for (_, from) in old.keys() {
            let _ = forgotten.insert(from);
            let _ = inserted.remove(&from);
        }
        let from = *record.range.blocks().start();
        let _ = forgotten.remove(&from);
        let _ = inserted.insert(from, (record.file, record.range.clone(), record.crc));
    }
    let read = &published.read;
    let files = read.open_table(FILES)?;
    let mut held = BTreeMap::new();
    let preceding = files.range((kind.clone(), 0)..(kind.clone(), *blocks.start()))?;
    for row in preceding.rev() {
        let (key, record) = row?;
        let from = key.value().1;
        if !forgotten.contains(&from) {
            let record = record.value();
            let _ = held.insert(from, (record.file, record.range, record.crc));
            break;
        }
    }
    let inside = files.range((kind.clone(), *blocks.start())..=(kind.clone(), *blocks.end()))?;
    for row in inside {
        let (key, record) = row?;
        let from = key.value().1;
        if !forgotten.contains(&from) {
            let record = record.value();
            let _ = held.insert(from, (record.file, record.range, record.crc));
        }
    }
    drop(files);
    held.extend(inserted);
    #[expect(
        clippy::disallowed_methods,
        reason = "The range has no lower bound, so no bound is above another."
    )]
    let mut before = held.range(..*blocks.start());
    let previous = before.next_back().map(|(from, _)| *from);
    let mut rows = BTreeMap::new();
    for (from, record) in held {
        let outside = from > *blocks.end() || *record.1.blocks().end() < *blocks.start();
        if outside || from < *blocks.start() && Some(from) != previous {
            continue;
        }
        let identity = crate::pin::identity(core, &(kind.clone(), from), &record.0)?;
        let _ = rows.insert(
            from,
            RemovedRow { file: record.0, range: record.1, footer_crc: record.2, identity },
        );
    }
    Ok(Removed { kind: kind.clone(), blocks, rows })
}

/// Replaces current sources only after their captured identities have been checked.
pub(crate) fn replace(
    core: &Arc<crate::store::Core>,
    files: &mut Files<'_>,
    published: &mut crate::store::Published,
    kind: &Kind,
    record: &file::Record,
    removed: &mut Removed,
) -> Result<(), StoreError> {
    let blocks = record.range.blocks();
    if removed.kind != *kind || removed.blocks != blocks {
        return Err(StoreError::CatalogueMismatch);
    }
    if files.get((kind.clone(), *blocks.start()))?.is_some()
        && !removed.rows.get(blocks.start()).is_some_and(|row| removed.replaces(&row.range))
    {
        return Err(StoreError::InvalidRange);
    }
    removed.forget(files, published)?;
    published.insert(core, &(kind.clone(), *blocks.start()), record)?;
    let _ = files.insert((kind.clone(), *blocks.start()), record)?;
    Ok(())
}

/// How a written file reaches stable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flush {
    /// Neither the file nor its name is synced: an execution spill, which a restart discards.
    Unflushed,
    /// The file is synced; its caller syncs the directory once after naming every file it
    /// writes, before recording any of them.
    Synced,
    /// The file and then its directory are synced.
    Flushed,
}

/// Synchronizes the completed file as `flush` says and names it, counting both in `writes`.
pub(crate) fn persist_at<T, U>(
    directory: &Path,
    writes: &crate::metrics::Writes,
    flush: Flush,
    write: impl FnOnce(&mut fs::File) -> Result<Option<(file::raw::Claim, T)>, StoreError>,
    derive: impl FnOnce(&fs::File, T) -> Result<U, StoreError>,
) -> Result<Option<(file::raw::Claim, U)>, StoreError> {
    let result = (|| {
        let pending = directory.join("pending");
        fs::create_dir_all(&pending).map_err(StoreError::Create)?;
        let (mut output, temporary) =
            tempfile::NamedTempFile::new_in(&pending).map_err(StoreError::Create)?.into_parts();
        let Some((claim, written)) = write(&mut output)? else { return Ok(None) };
        if flush != Flush::Unflushed {
            crate::sync::file(writes.sync, &output, &temporary);
            writes.history_syncs.inc();
        }
        writes.history_bytes.inc_by(claim.file.bytes());
        let derived = derive(&output, written)?;
        drop(output);
        temporary
            .persist(directory.join(claim.file.name()))
            .map_err(|error| StoreError::Rename(error.error))?;
        Ok(Some((claim, derived)))
    })();
    if flush == Flush::Flushed {
        synced(directory, writes);
    }
    result
}

/// Synchronizes the names in `directory`, counting the sync in `writes`.
pub(crate) fn synced(directory: &Path, writes: &crate::metrics::Writes) {
    crate::sync::directory(writes.sync, directory);
    writes.directory_syncs.inc();
}

pub(crate) fn write(
    store: &Store,
    state: &BlockTrie<FlatStorage>,
    region: Region<'_, '_>,
    range: file::Range,
    output: &mut fs::File,
    observer: Option<&mut index::closing::Closing<'_, '_>>,
) -> Result<Option<(file::raw::Claim, snapshot::Counts)>, StoreError> {
    let writing = Writing::new(store)?;
    let published = store.core().published.load_full();
    let backing = Backing { state, inventory: state.merkle()?, flat: Some(state), spilled: None };
    let written = Writer::prepare(&writing, &published, &backing, region.kind, range)?.write(
        region.rows,
        output,
        observer,
    )?;
    Ok(written.map(|(claim, outcome)| (claim, outcome.counts)))
}

/// Whether the catalogue already holds a file of the range a closing writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Filed {
    /// The catalogue holds the file, which the closing does not write again.
    Held,
    /// The closing writes the file.
    Missing,
}

/// What one writer writes: the kind of its region and the index rows an index region holds.
#[derive(Clone, Copy)]
pub(crate) struct Region<'kind, 'rows> {
    /// The kind of the region written.
    pub kind: &'kind Kind,
    /// The rows of an index region; any other region reads its rows itself.
    pub rows: Option<&'rows index::Rows<'rows>>,
}

/// The files of a kind that [`pins`] yields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selection {
    /// The segments of the kind.
    Segments,
    /// Every other file of the kind.
    Others,
}

/// Borrows captured catalogue records and shares their already owned file identities.
pub(crate) fn pins<'catalogue>(
    chain: &sp_core::H256,
    published: &'catalogue crate::store::Published,
    expected: &'catalogue Kind,
    blocks: &'catalogue RangeInclusive<u32>,
    selection: Selection,
) -> impl Iterator<Item = (u32, crate::pin::Pin<'static>)> {
    let genesis = *chain;
    let segments = selection == Selection::Segments;
    published
        .catalogue
        .range((expected.clone(), 0)..=(expected.clone(), u32::MAX))
        .filter(move |(_, record)| {
            record.record().range.blocks().start() <= blocks.end()
                && record.record().range.blocks().end() >= blocks.start()
                && matches!(record.record().range, file::Range::Segment(_)) == segments
        })
        .map(move |((_, ordinal), record)| (*ordinal, record.held(&genesis, expected).owned()))
}

/// The windows a range merge reads of `kind`'s segments `pins` within `blocks`: each segment's
/// blocks, and for Merkle segments, which cover `blocks` contiguously, the first segment's parent
/// rows too, the inventory the merged file starts from.
pub(crate) fn windows(
    kind: &Kind,
    blocks: &RangeInclusive<u32>,
    pins: Vec<(u32, crate::pin::Pin<'static>)>,
) -> Result<Windows, StoreError> {
    let merkle = matches!(kind, Kind::Chain(file::Chain::Merkle));
    let mut next = *blocks.start();
    let mut windows = Vec::with_capacity(pins.len());
    for (_, pin) in pins {
        let own = pin.declared_range().blocks();
        if merkle && *own.start() != next {
            return Err(StoreError::RecordMismatch);
        }
        let first = if merkle && windows.is_empty() {
            let Some(parent) = own.start().checked_sub(1) else {
                return Err(StoreError::RecordMismatch);
            };
            parent
        } else {
            (*own.start()).max(*blocks.start())
        };
        next = own.end().saturating_add(1);
        windows.push((first..=(*own.end()).min(*blocks.end()), pin));
    }
    if merkle && next != blocks.end().saturating_add(1) {
        return Err(StoreError::RecordMismatch);
    }
    Ok(windows)
}

fn block_table(
    published: &crate::store::Committed,
    kind: &Kind,
) -> Result<Option<redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>, StoreError>
{
    match kind {
        Kind::Chain(file::Chain::Block)
        | Kind::Storage(
            file::Storage::Changes(Entry::Extrinsics) | file::Storage::Snapshot(Entry::Extrinsics),
        ) => Ok(Some(published.read.open_table(crate::block::BLOCKS)?)),
        Kind::Storage(_) | Kind::Chain(_) => Ok(None),
    }
}

fn body_table(
    published: &crate::store::Committed,
    kind: &Kind,
) -> Result<Option<redb::ReadOnlyTable<crate::block::Key, &'static [u8]>>, StoreError> {
    match kind {
        Kind::Storage(
            file::Storage::Changes(Entry::Extrinsics) | file::Storage::Snapshot(Entry::Extrinsics),
        ) => Ok(Some(published.read.open_table(crate::block::BODIES)?)),
        Kind::Storage(_) | Kind::Chain(_) => Ok(None),
    }
}

fn file_pins(
    writing: &Writing<'_>,
    published: &crate::store::Committed,
    kind: &Kind,
    range: &file::Range,
) -> Vec<(u32, crate::pin::Pin<'static>)> {
    if matches!(
        kind,
        Kind::Chain(file::Chain::Block) | Kind::Storage(file::Storage::Changes(Entry::Extrinsics))
    ) && matches!(range, file::Range::Changes(_))
    {
        pins(&writing.chain, &published.published, kind, &range.blocks(), Selection::Others)
            .collect()
    } else {
        Vec::new()
    }
}

fn merged_segments(
    writing: &Writing<'_>,
    published: &crate::store::Committed,
    spilled: Option<&crate::execution::Run>,
    kind: &Kind,
    range: &file::Range,
) -> Result<Windows, StoreError> {
    let blocks = range.blocks();
    if matches!(kind, Kind::Chain(file::Chain::Merkle)) && matches!(range, file::Range::Changes(_))
    {
        windows(
            kind,
            &blocks,
            match spilled {
                Some(run) => run.segments(kind, &blocks).pins.into_iter().collect(),
                None => {
                    pins(&writing.chain, &published.published, kind, &blocks, Selection::Segments)
                        .collect()
                }
            },
        )
    } else {
        Ok(Vec::new())
    }
}

fn kept_segments<'kind>(
    writing: &Writing<'_>,
    published: &crate::store::Committed,
    spilled: Option<&crate::execution::Run>,
    kind: &'kind Kind,
    range: &file::Range,
) -> Option<(&'kind Entry, merge::Segments<'static>)> {
    let blocks = range.blocks();
    match kind {
        Kind::Storage(file::Storage::Changes(entry @ (Entry::Main(_) | Entry::Child(_))))
            if matches!(range, file::Range::Changes(_)) =>
        {
            Some((
                entry,
                match spilled {
                    Some(run) => run.segments(kind, &blocks),
                    None => merge::Segments {
                        index: merge::SegmentIndex::Kept(
                            match crate::state::index::covering(
                                &published.published.indexes,
                                *blocks.start(),
                            ) {
                                Some(index) => index.clone(),
                                None => crate::state::index::Index::of(
                                    *blocks.start(),
                                    writing.blocks_per_file,
                                ),
                            },
                        ),
                        pins: pins(
                            &writing.chain,
                            &published.published,
                            kind,
                            &blocks,
                            Selection::Segments,
                        )
                        .collect(),
                    },
                },
            ))
        }
        Kind::Storage(_) | Kind::Chain(_) => None,
    }
}

/// The read allowance of a closing's own sources: rows the node wrote or authenticated, none of
/// which a closing refuses for its size.
const UNBOUNDED: usize = usize::MAX;

/// One region's sources, opened from the captured publication.
struct Writer<'writer, B> {
    inventory: &'writer shukuzo_core::merkle::MerkleValues,
    flat: Option<&'writer BlockTrie<FlatStorage>>,
    writing: &'writer Writing<'writer>,
    state: &'writer B,
    kind: &'writer Kind,
    range: file::Range,
    block_rows: Option<redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>>,
    body_rows: Option<redb::ReadOnlyTable<crate::block::Key, &'static [u8]>>,
    finalized: u32,
    pins: Vec<(u32, crate::pin::Pin<'static>)>,
    /// A Merkle file range's segments, each with the window its merge reads.
    segments: Vec<(RangeInclusive<u32>, crate::pin::Pin<'static>)>,
    /// A storage entry's kept segments, which its file range's region merges.
    kept: Option<(&'writer Entry, merge::Segments<'static>)>,
}

impl<
    'writer,
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>,
> Writer<'writer, B>
{
    fn prepare(
        writing: &'writer Writing<'writer>,
        published: &crate::store::Committed,
        backing: &Backing<'writer, B>,
        kind: &'writer Kind,
        range: file::Range,
    ) -> Result<Self, StoreError> {
        let Backing { state, inventory, flat, spilled } = *backing;
        // Catalogue identities already belong to the captured publication. Only a spill mints
        // identities here, under its owner's files lock.
        let files = spilled.map(|run| run.store.core().files.read());
        let block_rows = block_table(published, kind)?;
        let body_rows = body_table(published, kind)?;
        #[expect(
            clippy::disallowed_methods,
            reason = "Before the first committed state, the block-row reader can include only genesis."
        )]
        let finalized = published.published.finalized.map_or(0, |(number, _)| number);
        let pins = file_pins(writing, published, kind, &range);
        let segments = merged_segments(writing, published, spilled, kind, &range)?;
        let kept = kept_segments(writing, published, spilled, kind, &range);
        drop(files);
        Ok(Self {
            inventory,
            flat,
            writing,
            state,
            kind,
            range,
            block_rows,
            body_rows,
            finalized,
            pins,
            segments,
            kept,
        })
    }

    fn write(
        self,
        index_rows: Option<&index::Rows<'_>>,
        output: &mut fs::File,
        observer: Option<&mut index::closing::Closing<'_, '_>>,
    ) -> Result<Option<(file::raw::Claim, Outcome)>, StoreError> {
        let writing = self.writing;
        let kind = self.kind.clone();
        let range = self.range.clone();
        let binding = file::packed::Binding {
            chain: writing.chain,
            kind: file::packed::Kind::of(&kind),
            range: range.clone(),
        };
        let bytes = binding.bytes(writing.blocks_per_file);
        let packed =
            file::packed::Packed::new(output, writing.pending.path(), &bytes, binding.domain(), 0)?;
        let packed = match index_rows {
            Some(
                index::Rows::Snapshot { snapshot: _, active: Some(active) }
                | index::Rows::Runs { runs: _, active: Some(active) },
            ) => packed.writing_index(*active),
            _ => packed,
        };
        let packed = if file::trie(&kind) {
            packed.train_keys(|sampling| self.sample(sampling))?
        } else {
            packed
        };
        let (packed, encoded) = self.append(index_rows, packed, observer)?;
        let Some(encoded) = encoded else { return Ok(None) };
        let (claim, directory, mut finished) = packed.finish()?;
        writing.checked.lock().record_directory(
            &claim.file.hash(),
            directory.footer,
            Arc::<[u8]>::from(bytes),
        );
        let (_, facts) = finished.next().transpose()?.expect(
            "the writer yields one facts row for every region it finished, and the region was just finished",
        );
        Ok(Some((claim, encoded.finish(facts))))
    }

    /// Samples this trie region's Keys pages for its file's Keys dictionary.
    fn sample(&self, sampling: &mut file::packed::Sampling<'_>) -> Result<(), StoreError> {
        let domain = file::domain(self.kind, &self.range);
        self.source(None, None, |source| {
            sampling.region(file::payload_kind(self.kind), domain, source)
        })
    }

    /// Runs `region` over this region's source, once per pass: a trie's file range's kept
    /// segments merged, or the rows [`Writer::rows`] builds, an index's from `index_rows` and a
    /// Merkle file range's from its segments merged once per pass. `observe` receives each row
    /// the source builds for the region's observers; with none, no row is built for a merge.
    fn source<R>(
        &self,
        index_rows: Option<&index::Rows<'_>>,
        mut observe: Option<&mut merge::Observe<'_>>,
        region: impl FnOnce(file::raw::paged::Source<'_, '_>) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        if let Some((entry, segments)) = &self.kept {
            return region(file::raw::paged::Source::Merged(merge::Merged {
                segments,
                entry,
                from: file::domain(self.kind, &self.range).first,
                allowance: UNBOUNDED,
                observe,
            }));
        }
        region(file::raw::paged::Source::Rows(&mut |sink: &mut file::raw::paged::Sink<'_>| {
            let mut segments = if self.segments.is_empty() {
                None
            } else {
                Some(merge::Merge::files(&self.segments, UNBOUNDED)?)
            };
            for row in self.rows(index_rows, segments.as_mut())? {
                let row = row?;
                if let Some(observe) = &mut observe {
                    observe(&row)?;
                }
                sink(row)?;
            }
            Ok(())
        }))
    }

    /// This region's rows over its whole domain: a block or body file's from their tables and
    /// pins, an index's from `index_rows`, a snapshot's from the state, and a Merkle file's from
    /// its inventory or `merge`, the merge of its file range's segments.
    fn rows<'region, 'merge: 'region>(
        &'region self,
        index_rows: Option<&index::Rows<'region>>,
        merge: Option<&'region mut merge::Merge<'merge>>,
    ) -> Result<Box<dyn Iterator<Item = Result<file::raw::Row, StoreError>> + 'region>, StoreError>
    {
        let blocks = self.range.blocks();
        let allowance = UNBOUNDED;
        let domain = file::domain(self.kind, &self.range);
        let within = domain.blocks();
        let restricted = (*blocks.start()).max(domain.first)..=(*blocks.end()).min(domain.last);
        match self.kind {
            // reason: the block writer opens its native table before streaming.
            Kind::Chain(file::Chain::Block) => Ok(Box::new(block::rows(
                self.block_rows.as_ref().expect("the block writer table is open"),
                &self.pins,
                restricted,
                self.finalized,
                allowance,
            )?)),
            Kind::Storage(
                file::Storage::Changes(Entry::Extrinsics)
                | file::Storage::Snapshot(Entry::Extrinsics),
            ) => Ok(Box::new(block::merge(
                // reason: the body writer opens both native tables before streaming.
                extrinsics::rows(
                    self.block_rows.as_ref().expect("body writer block table"),
                    self.body_rows.as_ref().expect("the body writer table is open"),
                    restricted.clone(),
                    self.finalized,
                    &self.pins,
                    allowance,
                )?,
                &self.pins,
                restricted,
                allowance,
            ))),
            Kind::Storage(
                file::Storage::Changes(Entry::Index(_)) | file::Storage::Snapshot(Entry::Index(_)),
            ) => {
                let rows = index_rows.ok_or(StoreError::InvalidSource)?;
                Ok(Box::new(rows.native(allowance)?.filter(move |row| {
                    row.as_ref().is_err()
                        || row.as_ref().is_ok_and(|row| within.contains(&row.block))
                })))
            }
            Kind::Storage(file::Storage::Snapshot(entry)) => match self.flat {
                Some(state) => snapshot::rows(state, entry, *blocks.start(), allowance),
                None => snapshot::trie_rows(self.state, entry, *blocks.start(), allowance),
            },
            // reason: a file range's storage changes are merged from its kept segments.
            Kind::Storage(file::Storage::Changes(_)) => unreachable!("kept segments merge"),
            Kind::Chain(file::Chain::Merkle) => match &self.range {
                file::Range::Snapshot(point) => {
                    Ok(Box::new(self.inventory.elements().iter().map(move |element| {
                        file::raw::storage(element.key(), *point, Some(element.value()), allowance)
                    })))
                }
                file::Range::Changes(_) | file::Range::Segment(_) => {
                    let merge = merge.expect(
                        "the caller passes the merge for every changes or segment range it closes",
                    );
                    Ok(Box::new(merge))
                }
            },
        }
    }

    fn append<'packed>(
        self,
        index_rows: Option<&index::Rows<'_>>,
        packed: file::packed::Packed<'packed>,
        mut observer: Option<&mut index::closing::Closing<'_, '_>>,
    ) -> Result<(file::packed::Packed<'packed>, Option<Encoded>), StoreError> {
        let kind = self.kind;
        let range = self.range.clone();
        let domain = file::domain(kind, &range);
        let key = file::packed::RegionKey::of(kind, &range);
        // An entry whose kept segments hold no key of the range writes no region.
        let keyless = match &self.kept {
            Some((entry, segments)) => segments.is_empty(entry)?,
            None => false,
        };
        let (packed, blocks) = if keyless {
            (packed, None)
        } else {
            let watching = observer.as_deref_mut().filter(|index| index.observes(kind));
            let (packed, blocks) = if let Some(index) = watching {
                self.source(index_rows, Some(&mut |row| index.row(kind, row)), |source| {
                    packed.append(key, domain, file::packed::Arrays::Absent, source)
                })?
            } else {
                self.source(index_rows, None, |source| {
                    packed.append(key, domain, file::packed::Arrays::Absent, source)
                })?
            };
            // A block file of no block writes no file.
            if blocks.is_empty() && matches!(kind, Kind::Chain(file::Chain::Block)) {
                (packed, None)
            } else {
                (packed, Some(blocks))
            }
        };
        if let Some(index) = observer {
            index.end(kind)?;
        }
        let Some(blocks) = blocks else { return Ok((packed, None)) };
        let counts =
            if matches!(kind, Kind::Storage(_)) { blocks } else { snapshot::Counts::new() };
        Ok((packed, Some(Encoded { kind: kind.clone(), range, counts })))
    }

    fn file(
        self,
        rows: Option<&index::Rows<'_>>,
        observer: Option<&mut index::closing::Closing<'_, '_>>,
    ) -> Result<Option<(file::raw::Claim, Outcome)>, StoreError> {
        let writing = self.writing;
        persist_at(
            writing.directory,
            writing.writes,
            Flush::Synced,
            |output| self.write(rows, output, observer),
            |_, facts| Ok(facts),
        )
    }
}

#[cfg(test)]
pub(crate) mod tests;
