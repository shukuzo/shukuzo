//! Closing open history into immutable files.

use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use redb::{ReadTransaction, ReadableTable};
use shukuzo_core::merkle::{Entry, Key};

use crate::file::{self, Kind};
use crate::import::index;
use crate::import::index::identity::Occurrence;
use crate::store::blockchain;
use crate::{BlockTrie, Store, StoreError, pruning};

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
pub(crate) mod extrinsics;
pub(crate) mod gap;
pub(crate) mod merge;
pub(crate) mod occurrences;
pub(crate) mod segment;
pub(crate) mod snapshot;

// reason: specified, not measured: a historic scan of a storage entry reads at most its live keys
// plus four times as many versions written since its snapshot.
pub(crate) const SNAPSHOT_MULTIPLE: u64 = 4;

// reason: bounds the changes files a historic scan or decoded read opens beside the entry's
// snapshot; not yet measured against storage snapshot bytes.
pub(crate) const SNAPSHOT_FILES: usize = 64;

pub(crate) struct Writing<'store> {
    directory: &'store Path,
    pending: tempfile::TempDir,
    writes: &'store crate::metrics::Writes,
    checked: &'store parking_lot::Mutex<crate::pin::Checked>,
    chain: sp_core::H256,
    blocks_per_file: u32,
    fan_in: usize,
}

impl<'store> Writing<'store> {
    pub(crate) fn try_new(store: &'store Store) -> Result<Self, StoreError> {
        Ok(Self {
            directory: &store.core().shared.directory,
            // Directory spills and staged array pages are unnamed files, so outputs share scratch.
            pending: store.pending()?,
            writes: &store.core().writes,
            checked: &store.core().shared.checked,
            chain: store.chain().genesis_hash(),
            blocks_per_file: store.chain().blocks_per_file(),
            fan_in: crate::store::SCRATCH_FAN_IN,
        })
    }

    pub(crate) fn scratch(&self) -> Result<index::Scratch, StoreError> {
        let directory = tempfile::tempdir_in(self.pending.path())
            .map_err(crate::error::access(self.pending.path()))?;
        Ok(index::Scratch { directory, fan_in: self.fan_in })
    }
}

/// The entries a changes closing writes, grouped by the kind of file that holds them.
fn partitions<'entries>(
    entries: &'entries BTreeSet<Entry>,
    range: &file::Range,
) -> Groups<'entries> {
    let starting = matches!(range, file::Range::Snapshot(_));
    let mut groups = BTreeMap::new();
    for entry in entries {
        if matches!(entry, Entry::Index(_)) || starting && *entry == Entry::Extrinsics {
            continue;
        }
        let kind = if *entry == Entry::Extrinsics {
            file::packed::Kind::Bodies
        } else if starting {
            file::packed::Kind::Snapshot
        } else {
            file::packed::Kind::Changes
        };
        groups.entry(kind).or_insert(Vec::new()).push(entry);
    }
    groups
}

/// Adds every child storage root the flat state holds to `entries`.
fn children(state: &BlockTrie, entries: &mut BTreeSet<Entry>) -> Result<(), StoreError> {
    let rows = state.flat().owned_rows(
        None,
        &(
            Bound::Included(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX),
            Bound::Unbounded,
        ),
    )?;
    for row in rows {
        let (key, _) = row?;
        let Some(child) =
            key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        else {
            break;
        };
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
    let Some(head) = crate::store::resume(read)?.committed else { return Ok(None) };
    let metadata = read.open_table(crate::store::METADATA)?;
    Ok(start_at(read, Some(&head), &metadata, blocks_per_file)?.map(|start| Frontier {
        start,
        head: head.number(),
        metadata,
    }))
}

pub(crate) fn start_at(
    read: &ReadTransaction,
    head: Option<&crate::store::CommittedHead>,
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
    let files = read.open_table(crate::store::FILES)?;
    let mut segments = files.range((merkle.clone(), 0)..=(merkle, u32::MAX))?;
    // Bound: Read one Merkle row until the first segment or the end of the range.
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
pub(crate) fn close(store: &Store) -> Result<Option<file::Range>, StoreError> {
    // Bound: Retry only after another writer changes a captured block or file row before
    // recording takes the writing lock. Otherwise the pass records, finds no work or fails.
    loop {
        if let ControlFlow::Break(closed) = attempt(store)? {
            return Ok(closed);
        }
    }
}

/// The state a closing reads, with the view its range applied.
struct Opened {
    state: BlockTrie,
    view: Arc<crate::store::view::View>,
}

/// The files a closing wrote, with what their recording needs from the work before.
struct Outputs {
    written: Vec<Written>,
    view: Arc<crate::store::view::View>,
    revisions: Revisions,
}

fn attempt(store: &Store) -> Result<ControlFlow<Option<file::Range>>, StoreError> {
    let counting = store.core().files.read();
    let published = store.core().published.load_full();
    let Some((origin, head, closing)) = awaiting(store, &published)? else {
        return Ok(ControlFlow::Break(None));
    };
    let _timer_guard = store.timer(|metrics| &metrics.closing);
    let outputs = write_files(store, published, counting, origin, &closing, head)?;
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
    published: Arc<crate::store::Committed>,
    counting: parking_lot::RwLockReadGuard<'_, ()>,
    origin: HistoryStart,
    closing: &file::Range,
    head: u32,
) -> Result<Outputs, StoreError> {
    let end = *closing.blocks().end();
    let opened = applied_state(store, &published, closing, head)?;
    let Captured { published: captured, revisions, state_pending, execution_pending } =
        captures(store, origin, closing, head)?;
    let mut entries = merkle_entries(&published, &opened.state, origin, closing)?;
    drop((published, counting));
    settled_entries(&opened.state, origin, closing, &mut entries)?;
    let indices =
        typed_schemas(store, &captured, state_pending, execution_pending, since(closing)..=end)?;
    // Interval proofs need raw snapshots even for declared key sources with no writes.
    for run in indices.values().flatten().filter_map(|(_, run)| run.as_ref()) {
        entries.extend(run.sources.keys().cloned());
    }
    let Opened { state, view } = opened;
    let written =
        written_files(store, origin, closing, &view, Typed { state, captured, entries, indices })?;
    synced(&store.core().shared.directory, &store.core().writes);
    Ok(Outputs { written, view, revisions })
}

/// The first unclosed point, the head to close through and the range to close, when one awaits.
pub(crate) fn awaiting(
    store: &Store,
    published: &crate::store::Committed,
) -> Result<Option<(HistoryStart, u32, file::Range)>, StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let Some(committed) = published.published.committed else { return Ok(None) };
    let head = committed.number();
    let Some(origin) = published.history_start(blocks_per_file)? else { return Ok(None) };
    let Some(closing) = boundary_at(
        origin,
        head,
        published.published.drained(),
        published.metadata()?,
        blocks_per_file,
    )?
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
    let end = *closing.blocks().end();
    let block_rows = published.blocks()?;
    let Some(crate::finality::Row { header, proof: _, encoded: _ }) = crate::finality::header(
        store,
        crate::finality::HeaderTables { blocks: block_rows, published: &published.published },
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
    let viewed = match closing {
        file::Range::Changes(_) => apply::applied(store, published, end, &hash)?,
        file::Range::Snapshot(_) | file::Range::Segment(_) => Arc::clone(published),
    };
    if matches!(closing, file::Range::Changes(_)) {
        store.core().reach(crate::store::Site::Applied);
    }
    let view = Arc::clone(&viewed.published.view);
    let state = store.state_with_hash(
        &viewed,
        &header,
        &hash,
        crate::store::Hold::Work(store.core().lease(end)),
        |metrics| &metrics.head,
        &mut shukuzo_core::memory::Charge::default(),
    )?;
    Ok(Opened { state, view })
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
    head: u32,
) -> Result<Captured, StoreError> {
    let end = *closing.blocks().end();
    let captured = store.core().published.load_full();
    let (revisions, committed_head) = {
        let blocks = captured.blocks()?;
        let revisions = Revisions::capture(blocks, origin.headers()..=end, Some(head))?;
        let tables = crate::finality::HeaderTables { blocks, published: &captured.published };
        let Some(committed_head) = crate::finality::at(store, tables, head, Some(head))? else {
            return Err(StoreError::MissingHeader { block: head });
        };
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
    state: &BlockTrie,
    origin: HistoryStart,
    closing: &file::Range,
) -> Result<BTreeSet<Entry>, StoreError> {
    let end = *closing.blocks().end();
    // reason: each Merkle segment names the entries its Changes segments hold.
    let mut entries = BTreeSet::new();
    if let file::Range::Changes(_) = closing {
        let merkle = Kind::Chain(file::Chain::Merkle);
        let records = published
            .published
            .catalogue
            .range(&merkle, origin.changes()..=end)
            .map(|(_, record)| record)
            .filter(|record| matches!(record.record().range, file::Range::Segment(_)));
        for record in records {
            entries.extend(record.record().writes.iter().map(|(entry, _)| entry.clone()));
        }
    }
    for element in state.merkle()?.elements() {
        let entry = Entry::Main(Entry::of(element.key()).into_owned());
        if matches!(closing, file::Range::Snapshot(_))
            || matches!(entry, Entry::Main(Key::Prefix(_)))
        {
            let _ = entries.insert(entry);
        }
    }
    Ok(entries)
}

fn settled_entries(
    state: &BlockTrie,
    origin: HistoryStart,
    closing: &file::Range,
    entries: &mut BTreeSet<Entry>,
) -> Result<(), StoreError> {
    if matches!(closing, file::Range::Snapshot(_)) {
        children(state, entries)?;
    } else {
        let _ = entries.insert(Entry::Extrinsics);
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
    blocks: RangeInclusive<u32>,
) -> Result<changes::Indices, StoreError> {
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
        &state_code,
        &execution_code,
        |block| crate::code::history::heap_pages(&captured.read, block),
        blocks,
    )
}

/// What a closing writes its files from, once it has opened its state and typed its entries.
struct Typed {
    /// The state the closing applied.
    state: BlockTrie,
    /// The publication the closing captured before writing.
    captured: Arc<crate::store::Committed>,
    /// The entries the closing writes.
    entries: BTreeSet<Entry>,
    /// The sources of each index entry, by range.
    indices: changes::Indices,
}

fn written_files(
    store: &Store,
    origin: HistoryStart,
    closing: &file::Range,
    view: &crate::store::view::View,
    typed: Typed,
) -> Result<Vec<Written>, StoreError> {
    let Typed { state, captured, entries, indices } = typed;
    let end = *closing.blocks().end();
    let writing = Writing::try_new(store)?;
    let lease = Arc::new({
        let _files_guard = store.core().files.read();
        store.core().lease(origin.flat)
    });
    let groups = if matches!(closing, file::Range::Changes(_)) && origin.changes() <= end {
        partitions(&entries, closing)
    } else {
        BTreeMap::new()
    };
    let context = Closing {
        writing: &writing,
        published: &captured,
        state: &state,
        range: closing,
        lease: &lease,
        indices: &indices,
        view,
    };
    let mut written = extrinsics_changes(&context, origin)?;
    head_files(&context, origin, groups, &mut written)?;
    let current = current_counts(&mut written);
    written.extend(context.snapshot_file(&entries, &current)?);
    if *closing == file::Range::Snapshot(origin.history) {
        written.extend(context.index_snapshots(origin.history)?);
    }
    sort_written(&mut written);
    Ok(written)
}

/// Writes the head files before snapshot selection.
fn head_files(
    context: &Closing<'_>,
    origin: HistoryStart,
    groups: Groups<'_>,
    written: &mut Vec<Written>,
) -> Result<(), StoreError> {
    let closing = context.range;
    let end = *closing.blocks().end();
    let range = file::Range::Changes(origin.changes()..=end);
    let merkle = match closing {
        file::Range::Snapshot(point) if *point == origin.flat => Some(closing.clone()),
        file::Range::Changes(_) | file::Range::Segment(_) => Some(range.clone()),
        file::Range::Snapshot(_) => None,
    };
    let (headers, bodies) = if matches!(closing, file::Range::Changes(_)) {
        let blocks_per_file = context.writing.blocks_per_file;
        let mut headers = Vec::new();
        for domain in origin.headers() / blocks_per_file..=end / blocks_per_file {
            let first = origin.headers().max(domain * blocks_per_file);
            let last = u32::try_from(
                ((u64::from(domain) + 1) * u64::from(blocks_per_file) - 1).min(u64::from(end)),
            )
            .expect("a block number below the end fits in 32 bits");
            headers.push(file::Range::Changes(first..=last));
        }
        (headers, Some(range.clone()))
    } else {
        (Vec::new(), None)
    };
    let (tasks, held_bodies) = planned(context.published, merkle, headers, bodies, groups)?;
    for files in context.write_tasks(tasks, held_bodies, &range) {
        written.extend(files?);
    }
    Ok(())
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
    let Outputs { written, view, revisions } = outputs;
    let (removed, generated) = replaced_identities(store, &written)?;
    store.core().reach(crate::store::Site::Written);
    let files_guard = store.core().files.write();
    let writing_guard = store.core().writing.lock();
    let transaction = store.core().db.begin_write()?;
    if outdated(&transaction, Some(&revisions), removed.iter())? {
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
        Recording { view: &view, revisions: &revisions },
    )?;
    parking_lot::MutexGuard::unlock_fair(writing_guard);
    drop(files_guard);
    if matches!(closing, file::Range::Changes(_)) {
        store.core().reach(crate::store::Site::Recorded);
    }
    Ok(true)
}

/// Whether the catalogue or the blocks the closing captured changed before its write, or the
/// files it replaces, `removed`, left the catalogue.
fn outdated<'file, I: Iterator<Item = &'file Removed>>(
    transaction: &redb::WriteTransaction,
    revisions: Option<&Revisions>,
    removed: I,
) -> Result<bool, StoreError> {
    let files = transaction.open_table(crate::store::FILES)?;
    if let Some(revisions) = revisions
        && !revisions.matches(&transaction.open_table(crate::block::BLOCKS)?)?
    {
        return Ok(true);
    }
    for old in removed {
        if !old.matches(&files)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What recording a closing needs from the work before it.
#[derive(Clone, Copy)]
struct Recording<'recording> {
    view: &'recording Arc<crate::store::view::View>,
    revisions: &'recording Revisions,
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
    let Recording { view, revisions } = recording;
    let blocks_per_file = store.chain().blocks_per_file();
    let end = *closing.blocks().end();
    let range = matches!(closing, file::Range::Changes(_));
    record(
        store,
        transaction,
        written,
        removed,
        if range {
            Some((end / blocks_per_file * blocks_per_file, Arc::clone(view)))
        } else {
            None
        },
        |transaction, _, files, metadata| {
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
    )
}

type Members<'entries> = Vec<&'entries Entry>;
type Groups<'entries> = BTreeMap<file::packed::Kind, Members<'entries>>;

/// Writes the body file of the snapshot's block when its changes closed before the snapshot.
fn extrinsics_changes(
    context: &Closing<'_>,
    origin: HistoryStart,
) -> Result<Vec<Written>, StoreError> {
    let read = &context.published.read;
    let committed = context.published.published.committed.map(|head| head.number());
    if origin.flat != 0
        && *context.range == file::Range::Snapshot(origin.flat)
        && crate::block::at(&read.open_table(crate::block::BLOCKS)?, origin.flat, committed)?
            .is_some_and(|(_, row)| row.value().body.is_some())
    {
        return context
            .file(
                &Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
                file::Range::Changes(origin.flat..=origin.flat),
            )
            .map(|file| file.into_iter().collect());
    }
    Ok(Vec::new())
}

/// The tasks of a closing's outputs: its Merkle file over `merkle`, a block file over each of
/// `headers` and the files of `groups`, less the files the catalogue holds; and whether it holds
/// the body file over `bodies`.
fn planned<'entries>(
    published: &crate::store::Committed,
    merkle: Option<file::Range>,
    headers: Vec<file::Range>,
    bodies: Option<file::Range>,
    groups: Groups<'entries>,
) -> Result<(Vec<Task<'entries>>, Filed), StoreError> {
    let file_rows = published.read.open_table(crate::store::FILES)?;
    let body_kind = Kind::Storage(file::Storage::Changes(Entry::Extrinsics));
    let held_bodies = match bodies {
        Some(range) if holds(&file_rows, &body_kind, &range)? => Filed::Held,
        Some(_) | None => Filed::Missing,
    };
    let mut tasks = Vec::new();
    if let Some(range) = merkle
        && !holds(&file_rows, &Kind::Chain(file::Chain::Merkle), &range)?
    {
        tasks.push(Task::Merkle(range));
    }
    for range in headers {
        if !holds(&file_rows, &Kind::Chain(file::Chain::Block), &range)? {
            tasks.push(Task::Headers(range));
        }
    }
    drop(file_rows);
    tasks.extend(groups.into_iter().map(|(physical, entries)| Task::Entries { physical, entries }));
    Ok((tasks, held_bodies))
}

/// The current counts of the changes files written for the entries.
fn current_counts(written: &mut [Written]) -> BTreeMap<(Kind, u32), snapshot::Current> {
    let mut current = BTreeMap::new();
    for file in written {
        if matches!(file.kind, Kind::Storage(file::Storage::Changes(_))) {
            let key = (file.kind.clone(), *file.record.range.blocks().start());
            let _ = current.insert(key, file.current());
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

/// The shared inputs for closing an applied range.
struct Closing<'output> {
    writing: &'output Writing<'output>,
    published: &'output crate::store::Committed,
    state: &'output BlockTrie,
    range: &'output file::Range,
    lease: &'output Arc<crate::store::Lease>,
    indices: &'output changes::Indices,
    view: &'output crate::store::view::View,
}

impl Closing<'_> {
    /// Writes one Merkle, block, or bootstrap body file.
    fn file(&self, kind: &Kind, range: file::Range) -> Result<Option<Written>, StoreError> {
        Writer::prepare(self.writing, self.published, self.state, kind, range)?.file()
    }

    /// Writes the regions of one physical file, with one shared Keys dictionary where needed.
    fn entries_file(
        &self,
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
        write_kind(self.writing, &binding, |mut packed, encoded| {
            if matches!(physical, file::packed::Kind::Changes | file::packed::Kind::Snapshot) {
                packed = packed.train_keys(|sampling| {
                    self.sample_entries(physical, &entries, range, sampling)
                })?;
            }
            for entry in entries {
                let held = *entry == Entry::Extrinsics && held_bodies == Filed::Held;
                if !held {
                    let kind = storage_kind(physical, entry);
                    let (next, region) = Writer::prepare(
                        self.writing,
                        self.published,
                        self.state,
                        &kind,
                        range.clone(),
                    )?
                    .append(packed)?;
                    packed = next;
                    encoded.extend(region);
                }
            }
            Ok(packed)
        })
    }

    /// Samples every region's keys for the file's shared dictionary.
    fn sample_entries(
        &self,
        physical: file::packed::Kind,
        entries: &Members<'_>,
        range: &file::Range,
        sampling: &mut file::packed::Sampling<'_>,
    ) -> Result<(), StoreError> {
        for entry in entries {
            let kind = storage_kind(physical, entry);
            Writer::prepare(self.writing, self.published, self.state, &kind, range.clone())?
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
        let entries = snapshot::select_storage(
            &self.writing.chain,
            &self.published.published,
            self.view,
            entries.iter().filter(|entry| matches!(entry, Entry::Main(_) | Entry::Child(_))),
            current,
            self.range,
        )?;
        self.entries_file(
            (file::packed::Kind::Snapshot, entries),
            Filed::Missing,
            &file::Range::Snapshot(end),
        )
    }

    /// Runs a closing's `tasks` in their order: its Merkle and block files, and each physical file
    /// of its entries over `range`.
    fn write_tasks(
        &self,
        tasks: Vec<Task<'_>>,
        held_bodies: Filed,
        range: &file::Range,
    ) -> Vec<Result<Vec<Written>, StoreError>> {
        tasks
            .into_iter()
            .map(|task| match task {
                Task::Merkle(merkle) => self
                    .file(&Kind::Chain(file::Chain::Merkle), merkle)
                    .map(|file| file.into_iter().collect()),
                Task::Headers(headers) => self
                    .file(&Kind::Chain(file::Chain::Block), headers)
                    .map(|file| file.into_iter().collect()),
                Task::Entries { physical, entries } => {
                    self.entries_file((physical, entries), held_bodies, range)
                }
            })
            .collect()
    }

    fn index_snapshots(&self, point: u32) -> Result<Vec<Written>, StoreError> {
        let binding = file::packed::Binding {
            chain: self.writing.chain,
            kind: file::packed::Kind::Index,
            range: file::Range::Snapshot(point),
        };
        write_kind(self.writing, &binding, |mut packed, encoded| {
            for (entry, declarations) in self.indices {
                let Some((_, Some(run))) = declarations.last() else { continue };
                let physical = Occurrence::Keys.entry(entry)?;
                let builder = index::RunBuilder::new_in(
                    self.writing.scratch()?,
                    point,
                    None,
                    Arc::clone(self.lease),
                )?;
                let source = match index::snapshot_from_state(
                    builder,
                    self.state,
                    entry,
                    declarations,
                    None,
                    None,
                ) {
                    Ok(source) => source,
                    Err(error) if index::refuses(error.kind()) => continue,
                    Err(error) => return Err(error),
                };
                let kind = Kind::Storage(file::Storage::Snapshot(physical));
                let range = file::Range::Snapshot(point);
                let (next, facts) = packed.append(
                    file::packed::RegionKey::of(&kind, &range),
                    file::domain(&kind, &range),
                    file::packed::Arrays::Absent,
                    file::raw::paged::Source::Rows(&mut |sink| {
                        index::items::snapshot(&source, run, point, sink)
                    }),
                )?;
                packed = next;
                encoded.push(Encoded::new(kind, range, facts));
            }
            Ok(packed)
        })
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

struct Encoded {
    kind: Kind,
    range: file::Range,
    region: file::packed::Region,
    counts: snapshot::Counts,
}

impl Encoded {
    fn new(kind: Kind, range: file::Range, facts: file::packed::Facts) -> Self {
        let counts =
            if matches!(kind, Kind::Storage(_)) { facts.blocks } else { snapshot::Counts::new() };
        Self { kind, range, region: facts.region, counts }
    }

    fn finish(
        self,
        claim: &file::raw::Claim,
        finished: &file::packed::Finished,
    ) -> Result<Written, StoreError> {
        let points = match &self.kind {
            Kind::Storage(storage) if crate::point::keyed(storage) => {
                let reader = finished.reader(&self.region)?;
                Some(crate::point::ChangesKeys::new(reader, *self.range.blocks().start(), None))
            }
            Kind::Storage(_) | Kind::Chain(_) => None,
        };
        let record = file_record(&self.kind, self.range, claim, &self.counts)?;
        Ok(Written { kind: self.kind, record, blocks: self.counts, points })
    }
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

// reason: a persisted writer replacement supersedes recorded damage and the identity holding a
// descriptor of its old inode; a holder of that identity keeps reading what it opened.
pub(crate) fn checked(core: &crate::store::Core, file: &crate::File) {
    let _ = core.shared.pins.lock().remove(&file.hash());
    core.shared.checked.lock().insert(&file.hash());
}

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
            file::LogicalWrites::try_new(if count == 0 {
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
/// close passes the range's first block and the view its apply committed, which the publication
/// takes before the range's files are recorded: the range leaves the key indexes, and its files
/// index nothing. [`Removed::forget`] checks each capture in turn, as the earlier replacements
/// leave the catalogue, and refuses a stale one with [`StoreError::CatalogueMismatch`], aborting
/// the transaction.
pub(crate) fn record<
    F: FnOnce(
        &redb::WriteTransaction,
        &mut crate::store::Published,
        &mut Files<'_>,
        &mut redb::Table<'_, u8, u32>,
    ) -> Result<Vec<Arc<crate::pin::Identity>>, StoreError>,
>(
    store: &Store,
    transaction: redb::WriteTransaction,
    written: Vec<Written>,
    mut removed: Vec<Removed>,
    applied: Option<(u32, Arc<crate::store::view::View>)>,
    progress: F,
) -> Result<(), StoreError> {
    let obsolete = publish(store, transaction, |transaction, next, files, metadata, revisions| {
        crate::store::catalogue_changed(revisions)?;
        if let Some((range, view)) = applied {
            let _ = next.indexes.remove(&range);
            next.view = view;
        }
        crate::code::history::written::<crate::code::history::CodeHash, _>(
            transaction,
            written_starts(&written),
        )?;
        crate::code::history::written::<crate::code::history::HeapPages, _>(
            transaction,
            written_starts(&written),
        )?;
        // reason: every written file replaces one removal, so the two lists have one length.
        for (mut file, old) in written.into_iter().zip(&mut removed) {
            replace(store.core(), files, next, &file.kind, &file.record, old)?;
            file.index(&mut next.indexes, store.chain().blocks_per_file(), next.view.applied)?;
        }
        progress(transaction, next, files, metadata)
    })?;
    for old in removed {
        old.retire();
    }
    for identity in obsolete {
        identity.retire();
    }
    Ok(())
}

fn publish<
    T,
    F: FnOnce(
        &redb::WriteTransaction,
        &mut crate::store::Published,
        &mut Files<'_>,
        &mut redb::Table<'_, u8, u32>,
        &mut redb::Table<'_, (), u64>,
    ) -> Result<T, StoreError>,
>(
    store: &Store,
    transaction: redb::WriteTransaction,
    install: F,
) -> Result<T, StoreError> {
    let mut next = store.core().facts();
    let result = install(
        &transaction,
        &mut next,
        &mut transaction.open_table(crate::store::FILES)?,
        &mut transaction.open_table(crate::store::METADATA)?,
        &mut transaction.open_table(crate::store::CATALOGUE_REVISION)?,
    )?;
    store.commit_flushed(transaction, next)?;
    Ok(result)
}

/// The kind and first block of each written file.
fn written_starts(written: &[Written]) -> impl Iterator<Item = (&Kind, u32)> {
    written.iter().map(|file| (&file.kind, *file.record.range.blocks().start()))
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

    /// This closing's view of the file: its record and the per-block counts its writer returned.
    /// The counts move to the view, the counts' only reader.
    fn current(&mut self) -> snapshot::Current {
        snapshot::Current {
            range: self.record.range.clone(),
            blocks: core::mem::take(&mut self.blocks),
        }
    }
}

type Output<T> = Option<(file::raw::Claim, T)>;

fn stream<I: Iterator<Item = Result<file::raw::Row, StoreError>>>(
    rows: I,
    sink: &mut file::raw::paged::Sink<'_>,
) -> Result<(), StoreError> {
    for row in rows {
        sink(row?)?;
    }
    Ok(())
}

fn pack<
    T,
    F: for<'packed> FnOnce(
        file::packed::Packed<'packed>,
    ) -> Result<(file::packed::Packed<'packed>, Option<T>), StoreError>,
>(
    pending: &Path,
    binding: &file::packed::Binding,
    blocks_per_file: u32,
    checked: &parking_lot::Mutex<crate::pin::Checked>,
    write: F,
    output: &mut fs::File,
) -> Result<Output<(T, file::packed::Finished)>, StoreError> {
    let bytes = binding.bytes(blocks_per_file);
    let packed = file::packed::Packed::try_new(pending, &bytes, binding.domain(), 0, output)?;
    let (packed, encoded) = write(packed)?;
    let Some(encoded) = encoded else { return Ok(None) };
    let (claim, directory, finished) = packed.finish()?;
    if directory.is_empty() {
        return Ok(None);
    }
    checked.lock().record_directory(&claim.file.hash(), directory.footer, Arc::<[u8]>::from(bytes));
    Ok(Some((claim, (encoded, finished))))
}

fn write_kind<
    F: for<'packed> FnOnce(
        file::packed::Packed<'packed>,
        &mut Vec<Encoded>,
    ) -> Result<file::packed::Packed<'packed>, StoreError>,
>(
    writing: &Writing<'_>,
    binding: &file::packed::Binding,
    write: F,
) -> Result<Vec<Written>, StoreError> {
    let output = persist_at(writing.directory, writing.writes, |output| {
        pack(
            writing.pending.path(),
            binding,
            writing.blocks_per_file,
            writing.checked,
            |packed| {
                let mut encoded = Vec::new();
                Ok((write(packed, &mut encoded)?, Some(encoded)))
            },
            output,
        )
    })?;
    let Some((claim, (encoded, finished))) = output else { return Ok(Vec::new()) };
    encoded.into_iter().map(|region| region.finish(&claim, &finished)).collect()
}

/// Whether one file holds the complete declared domain of `range`.
pub(crate) fn holds<T: ReadableTable<(Kind, u32), file::Record>>(
    files: &T,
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
        committed: Option<u32>,
    ) -> Result<Self, StoreError> {
        let committed = committed.unwrap_or(0);
        let mut rows = BTreeMap::new();
        for row in crate::block::rows_in(table, blocks.clone(), committed)? {
            let (key, row) = row?;
            let _ = rows.insert(key.value(), row.value().revision);
        }
        Ok(Self { blocks, rows })
    }

    pub(crate) fn matches(&self, table: &Blocks<'_>) -> Result<bool, StoreError> {
        let mut expected = self.rows.iter();
        for row in table.range(
            crate::block::Key { number: *self.blocks.start(), hash: [0; blockchain::HASH_BYTES] }
                ..=crate::block::Key {
                    number: *self.blocks.end(),
                    hash: [u8::MAX; blockchain::HASH_BYTES],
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
            crate::block::Key { number: *blocks.start(), hash: [0; blockchain::HASH_BYTES] }
                ..=crate::block::Key {
                    number: *blocks.end(),
                    hash: [u8::MAX; blockchain::HASH_BYTES],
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

    pub(crate) fn matches<T: ReadableTable<(Kind, u32), file::Record>>(
        &self,
        files: &T,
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

    /// Retires the identity of each replaced source, releasing the captured identities.
    pub(crate) fn retire(self) {
        self.retire_except(None);
    }

    fn replaces(&self, range: &file::Range) -> bool {
        let own = range.blocks();
        self.blocks.contains(own.start()) && self.blocks.contains(own.end())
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
pub(crate) fn removed_after<
    'earlier,
    I: IntoIterator<Item = (&'earlier Removed, &'earlier file::Record)>,
>(
    core: &Arc<crate::store::Core>,
    published: &crate::store::Committed,
    kind: &Kind,
    blocks: RangeInclusive<u32>,
    earlier: I,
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
    let files = read.open_table(crate::store::FILES)?;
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

/// Syncs and names a completed file. The caller syncs the directory after naming all files.
fn persist_at<T, W: FnOnce(&mut fs::File) -> Result<Output<T>, StoreError>>(
    directory: &Path,
    writes: &crate::metrics::Writes,
    write: W,
) -> Result<Output<T>, StoreError> {
    let pending = directory.join("pending");
    fs::create_dir_all(&pending).map_err(crate::error::access(&pending))?;
    let (mut output, temporary) = tempfile::NamedTempFile::new_in(&pending)
        .map_err(crate::error::access(&pending))?
        .into_parts();
    let Some((claim, written)) = write(&mut output)? else { return Ok(None) };
    crate::sync::file(writes.effects, &output, &temporary);
    writes.history_syncs.inc();
    writes.history_bytes.inc_by(claim.file.bytes());
    drop(output);
    let destination = directory.join(claim.file.name());
    temporary
        .persist(&destination)
        .map_err(|error| crate::error::access(&destination)(error.error))?;
    Ok(Some((claim, written)))
}

/// Synchronizes the names in `directory`, counting the sync in `writes`.
pub(crate) fn synced(directory: &Path, writes: &crate::metrics::Writes) {
    crate::sync::directory(writes.effects, directory);
    writes.directory_syncs.inc();
}

#[cfg(any(test, feature = "testing"))]
pub(crate) fn write(
    store: &Store,
    state: &BlockTrie,
    kind: &Kind,
    range: file::Range,
    output: &mut fs::File,
) -> Result<Output<snapshot::Counts>, StoreError> {
    let writing = Writing::try_new(store)?;
    let published = store.core().published.load_full();
    let written = Writer::prepare(&writing, &published, state, kind, range)?.write(output)?;
    Ok(written.map(|(claim, file)| (claim, file.blocks)))
}

/// Whether the catalogue already holds a file of the range a closing writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Filed {
    /// The catalogue holds the file, which the closing does not write again.
    Held,
    /// The closing writes the file.
    Missing,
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
        .overlapping(expected, blocks)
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

/// Closing reads only rows the node wrote or authenticated, without a size limit.
const UNBOUNDED: usize = usize::MAX;

enum Input<'writer> {
    Headers {
        table: &'writer redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        pins: Vec<(u32, crate::pin::Pin<'static>)>,
        committed: u32,
    },
    Bodies {
        table: &'writer redb::ReadOnlyTable<crate::block::Key, crate::block::Row<'static>>,
        bodies: &'writer redb::ReadOnlyTable<crate::block::Key, &'static [u8]>,
        pins: Vec<(u32, crate::pin::Pin<'static>)>,
        committed: u32,
    },
    Snapshot {
        state: &'writer BlockTrie,
        entry: &'writer Entry,
    },
    Merkle {
        state: &'writer BlockTrie,
        point: u32,
    },
    Segments(Windows),
    Kept {
        entry: &'writer Entry,
        segments: merge::Segments<'static>,
    },
}

struct Writer<'writer> {
    writing: &'writer Writing<'writer>,
    kind: &'writer Kind,
    range: file::Range,
    input: Input<'writer>,
}

impl<'writer> Writer<'writer> {
    fn prepare(
        writing: &'writer Writing<'writer>,
        published: &'writer crate::store::Committed,
        state: &'writer BlockTrie,
        kind: &'writer Kind,
        range: file::Range,
    ) -> Result<Self, StoreError> {
        let facts = &published.published;
        let blocks = range.blocks();
        let held = if matches!(range, file::Range::Changes(_))
            && (matches!(kind, Kind::Chain(file::Chain::Block)) || crate::prune::holds_bodies(kind))
        {
            pins(&writing.chain, facts, kind, &blocks, Selection::Others).collect()
        } else {
            Vec::new()
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "Before the first committed state, the block-row reader can include only genesis."
        )]
        let committed = facts.committed.map_or(0, |head| head.number());
        let input = match kind {
            Kind::Chain(file::Chain::Block) => {
                Input::Headers { table: published.blocks()?, pins: held, committed }
            }
            Kind::Storage(
                file::Storage::Changes(Entry::Extrinsics)
                | file::Storage::Snapshot(Entry::Extrinsics),
            ) => Input::Bodies {
                table: published.blocks()?,
                bodies: published.bodies()?,
                pins: held,
                committed,
            },
            Kind::Storage(
                file::Storage::Changes(Entry::Index(_)) | file::Storage::Snapshot(Entry::Index(_)),
            ) => return Err(StoreError::InvalidSource),
            Kind::Storage(file::Storage::Snapshot(entry)) => Input::Snapshot { state, entry },
            Kind::Storage(file::Storage::Changes(entry)) => {
                let index = match crate::state::index::covering(&facts.indexes, *blocks.start()) {
                    Some(index) => index.clone(),
                    None => {
                        crate::state::index::Index::of(*blocks.start(), writing.blocks_per_file)
                    }
                };
                Input::Kept {
                    entry,
                    segments: merge::Segments {
                        index,
                        pins: pins(&writing.chain, facts, kind, &blocks, Selection::Segments)
                            .collect(),
                    },
                }
            }
            Kind::Chain(file::Chain::Merkle) => match &range {
                file::Range::Snapshot(point) => Input::Merkle { state, point: *point },
                file::Range::Changes(_) | file::Range::Segment(_) => Input::Segments(windows(
                    kind,
                    &blocks,
                    pins(&writing.chain, facts, kind, &blocks, Selection::Segments).collect(),
                )?),
            },
        };
        Ok(Self { writing, kind, range, input })
    }

    fn write(self, output: &mut fs::File) -> Result<Output<Written>, StoreError> {
        let writing = self.writing;
        let binding = file::packed::Binding {
            chain: writing.chain,
            kind: file::packed::Kind::of(self.kind),
            range: self.range.clone(),
        };
        let result = pack(
            writing.pending.path(),
            &binding,
            writing.blocks_per_file,
            writing.checked,
            |packed| {
                let packed = if file::trie(self.kind) {
                    packed.train_keys(|sampling| self.sample(sampling))?
                } else {
                    packed
                };
                self.append(packed)
            },
            output,
        )?;
        let Some((claim, (encoded, finished))) = result else { return Ok(None) };
        let written = encoded.finish(&claim, &finished)?;
        Ok(Some((claim, written)))
    }

    /// Samples this trie region's Keys pages for its file's Keys dictionary.
    fn sample(&self, sampling: &mut file::packed::Sampling<'_>) -> Result<(), StoreError> {
        let domain = file::domain(self.kind, &self.range);
        self.source(|source| sampling.region(file::payload_kind(self.kind), domain, source))
    }

    fn source<R, F: FnOnce(file::raw::paged::Source<'_>) -> Result<R, StoreError>>(
        &self,
        region: F,
    ) -> Result<R, StoreError> {
        let domain = file::domain(self.kind, &self.range);
        let blocks = self.range.blocks();
        let restricted = (*blocks.start()).max(domain.first)..=(*blocks.end()).min(domain.last);
        let mut rows: Box<dyn Iterator<Item = Result<file::raw::Row, StoreError>> + '_> =
            match &self.input {
                Input::Kept { entry, segments } => {
                    return region(file::raw::paged::Source::Merged(merge::Merged {
                        segments,
                        entry,
                        from: domain.first,
                    }));
                }
                Input::Headers { table, pins, committed } => {
                    Box::new(block::rows(table, pins, restricted, *committed, UNBOUNDED)?)
                }
                Input::Bodies { table, bodies, pins, committed } => Box::new(block::merge(
                    extrinsics::rows(
                        table,
                        bodies,
                        restricted.clone(),
                        *committed,
                        pins,
                        UNBOUNDED,
                    )?,
                    pins,
                    restricted,
                    UNBOUNDED,
                )),
                Input::Snapshot { state, entry } => {
                    snapshot::rows(state, entry, *blocks.start(), UNBOUNDED)?
                }
                Input::Merkle { state, point } => {
                    Box::new(state.merkle()?.elements().iter().map(move |element| {
                        file::raw::storage(element.key(), *point, Some(element.value()), UNBOUNDED)
                    }))
                }
                Input::Segments(segments) => Box::new(merge::Merge::files(segments)?),
            };
        region(file::raw::paged::Source::Rows(&mut |sink| stream(rows.by_ref(), sink)))
    }

    fn append(
        self,
        packed: file::packed::Packed<'_>,
    ) -> Result<(file::packed::Packed<'_>, Option<Encoded>), StoreError> {
        let kind = self.kind;
        let range = self.range.clone();
        let domain = file::domain(kind, &range);
        let key = file::packed::RegionKey::of(kind, &range);
        // An entry whose kept segments hold no key of the range writes no region.
        if let Input::Kept { entry, segments } = &self.input
            && segments.is_empty(entry)?
        {
            return Ok((packed, None));
        }
        let (packed, facts) =
            self.source(|source| packed.append(key, domain, file::packed::Arrays::Absent, source))?;
        if facts.blocks.is_empty() && matches!(kind, Kind::Chain(file::Chain::Block)) {
            return Ok((packed, None));
        }
        Ok((packed, Some(Encoded::new(kind.clone(), range, facts))))
    }

    fn file(self) -> Result<Option<Written>, StoreError> {
        let writing = self.writing;
        let output = persist_at(writing.directory, writing.writes, |output| self.write(output))?;
        Ok(output.map(|(_, written)| written))
    }
}

#[cfg(test)]
pub(crate) mod tests;
