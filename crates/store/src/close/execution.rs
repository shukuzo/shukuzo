use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::merkle::Entry;
use sp_core::traits::CallContext;

use crate::StoreError;
use crate::close::{self, Written, changes, index, snapshot};
use crate::execution::Run;
use crate::file::{self, Kind, Storage};
use crate::store::METADATA;

/// The code identities and the `:heappages` values an execution's recording adds to the history.
struct Identities {
    /// The code in force from each block.
    code: Vec<(u32, Arc<crate::runtime::Code>)>,
    /// The `:heappages` value in force from each block.
    heap_pages: Vec<(u32, Option<u64>)>,
}

/// The keys of the files a closing names, each a kind and the first block of its range.
type FileKeys = Vec<(Kind, u32)>;

/// What the closing of a run's range writes.
struct Selected {
    /// The entries whose files the closing writes.
    entries: BTreeSet<Entry>,
    /// The declarations prepared for the entries.
    prepared: changes::Schemas,
    /// The indices the closing derives.
    indices: changes::Indices,
}

/// How far the published view reaches: records it takes in lie on the validated prefix or at or
/// after the imported block.
#[derive(Clone, Copy)]
struct Reach {
    /// The last block of the validated prefix.
    next: Option<u32>,
    /// The block whose state the store imported.
    imported: Option<u32>,
}

/// Writes authenticated starting snapshots before the first historical block runs, or closes
/// the execution's current range. Only the file catalogue changes; head progress stays local
/// to the head's closing.
pub(crate) fn execution(run: &Run) -> Result<(), StoreError> {
    let _closing_guard = run.store.closing().lock();
    let state = run.backend.state_at_current();
    if recorded(run)? {
        return Ok(());
    }
    let end = run.number();
    let range = if end == run.parent {
        file::Range::Snapshot(end)
    } else {
        file::Range::Changes(next_block(run)?..=end)
    };
    let selected = selection(run)?;
    let written = write_files(run, state, &range, selected)?;
    record_range(run, written, range)
}

/// Whether the catalogue already records an executed range of the run's current block.
fn recorded(run: &Run) -> Result<bool, StoreError> {
    let store = &run.store;
    let end = run.number();
    let _files_guard = store.core().files.write();
    let _writing_guard = store.core().writing.lock();
    let read = store.core().db.begin_read()?;
    let executed = read.open_table(crate::execution::EXECUTED)?;
    let first = if end == run.parent { end } else { next_block(run)? };
    if let Some(row) = executed.range(..=first)?.next_back() {
        let (_, last) = row?;
        if last.value() >= end {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The entries the closing of the run's range writes, the declarations prepared for them and the
/// indices it derives.
fn selection(run: &Run) -> Result<Selected, StoreError> {
    let end = run.number();
    let starting = end == run.parent;
    let mut entries: BTreeSet<Entry> = run
        .live
        .keys()
        .cloned()
        .chain(run.records.keys().filter_map(|(kind, _)| match kind {
            Kind::Storage(Storage::Changes(entry)) => Some(entry.clone()),
            Kind::Storage(Storage::Snapshot(_)) | Kind::Chain(_) => None,
        }))
        .collect();
    if !starting {
        close::sources(&mut entries, None);
    }
    // reason: as head closing does, every range keeps the `RuntimeCode` pair code history
    // derives from, an absent, never written `:heappages` as its empty snapshot.
    crate::pruning::dependencies(&mut entries);
    let state_code = run.codes(end, CallContext::Offchain)?;
    let execution_code = run.codes(end, CallContext::Onchain)?;
    let (prepared, indices) = if starting {
        (BTreeMap::new(), BTreeMap::new())
    } else {
        changes::prepared(
            &run.store,
            &state_code,
            &execution_code,
            |parent_state| run.heap_pages(parent_state),
            &entries,
            run.parent..=end,
        )?
    };
    let entries = entries
        .into_iter()
        .chain(prepared.keys().cloned())
        .filter(|entry| !matches!(entry, Entry::Index(_)))
        .collect();
    Ok(Selected { entries, prepared, indices })
}

/// The files of the run's closing, from its starting snapshot or its changes, in the order they
/// were written.
fn write_files<
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>,
>(
    run: &Run,
    state: B,
    range: &file::Range,
    selected: Selected,
) -> Result<Vec<Written>, StoreError> {
    let store = &run.store;
    let Selected { mut entries, prepared, indices } = selected;
    let starting = matches!(range, file::Range::Snapshot(_));
    // reason: the starting state is complete, so the execution derives its first block as any
    // other, against it; its files are the same whether or not validation has joined it.
    let history =
        index::first_point(&store.core().db.begin_read()?.open_table(METADATA)?)?.min(run.starting);
    let published = own(store, run, run.number())?;
    let wanted = close::wanted(
        store,
        &published.published.catalogue,
        &indices,
        run.parent + 1..=run.number(),
        history,
    )?;

    let writing = close::Writing::new(store)?;
    let lease = Arc::new({
        let _files_guard = store.core().files.read();
        store.core().lease(run.parent)
    });
    let builders = close::run_builders(&writing, &wanted, &lease)?;
    let points = index::closing::Points { base: run.parent, history };
    let mut index = close::preparation(store, &wanted, &prepared, points, &published)?;
    if !starting {
        close::sources(&mut entries, index.as_ref());
    }
    let groups = close::partitions(&entries, &mut index, range)?;
    let (headers, bodies) =
        if starting { (Vec::new(), None) } else { (vec![range.clone()], Some(range.clone())) };
    let (tasks, held_bodies) =
        close::planned(&published, Some(range.clone()), headers, bodies, groups)?;
    let starts = if starting {
        BTreeMap::new()
    } else {
        entries.iter().chain(indices.keys()).map(|entry| (entry.clone(), run.starting)).collect()
    };
    let context = close::Closing {
        writing: &writing,
        published: &published,
        backing: close::Backing {
            state: &state,
            inventory: &run.merkle,
            flat: None,
            spilled: Some(run),
        },
        range,
        lease: &lease,
        starts: &starts,
        indices: &indices,
        live: snapshot::Live::Counted(&run.live),
    };
    let outputs = context.write_tasks(tasks, &builders, held_bodies, range);
    let mut written = Vec::new();
    let unpartitioned = index.map(index::closing::Preparation::prepared);
    close::finish_tasks(outputs, unpartitioned, &builders, &mut written)?;
    if !starting {
        context.derived_files(&entries, &wanted, builders, range.clone(), &mut written)?;
    }
    // The recording reads only the installed publication.
    drop((state, wanted, published));
    drop((lease, writing));
    Ok(written)
}

/// Records the files of the run's range: syncs them, joins the ranges the validated prefix now
/// reaches and records the execution.
fn record_range(
    run: &Run,
    mut written: Vec<Written>,
    range: file::Range,
) -> Result<(), StoreError> {
    let store = &run.store;
    close::sort_written(&mut written);
    if !written.is_empty() {
        close::synced(&store.core().directory, &store.core().writes);
    }
    // reason: each transaction joins one executed range; the ranges executed above it join
    // in turn.
    if validate(store, Some(Recorded { run, written, range }))? {
        while validate(store, None)? {}
    }
    Ok(())
}

/// The first block the run executed after its parent.
fn next_block(run: &Run) -> Result<u32, StoreError> {
    run.parent.checked_add(1).ok_or(StoreError::BlockNumberOverflow)
}

/// The publication this execution's closing of the range through `end` reads its parent state
/// through: the installed one with the execution's own records that wait for validation, from
/// its starting snapshot to its parent, and the waiting records that begin at `end`, which the
/// recording joins, so the closing writes no second snapshot of a state one already holds. No
/// other reader receives it, and it is never installed: the closing holds it and drops it with
/// itself, before the execution records its range.
pub(crate) fn own(
    store: &crate::Store,
    run: &Run,
    end: u32,
) -> Result<Arc<crate::store::Committed>, StoreError> {
    let _files_guard = store.core().files.read();
    let current = store.core().published.load_full();
    let mut own = crate::store::Published::clone(&current.published);
    // reason: until validation joins a received starting state, its execution's blocks form an
    // interval of their own whose base is that state, complete for every entry the interval
    // keeps, so no source below it answers for them; the execution reads no block from W on.
    if run.starting > 0
        && current.published.validated.is_none_or(|validated| validated < run.starting)
    {
        own.complete = Some(run.starting);
    }
    let read = store.core().db.begin_read()?;
    // reason: the waiting records apply in order, each against what the earlier ones leave, as
    // the join applies them.
    let mut applied: Vec<(close::Removed, file::Record)> = Vec::new();
    let waiting = read.open_table(crate::store::PENDING)?;
    let pending = waiting.iter()?;
    for row in pending {
        let (key, record) = row?;
        let (key, record) = (key.value(), record.value());
        let blocks = record.range.blocks();
        if *blocks.start() >= run.starting && *blocks.end() <= run.parent || *blocks.start() == end
        {
            let earlier = applied.iter().map(|(gone, stored)| (gone, stored));
            let old = close::removed_after(store.core(), &current, &key.0, blocks, earlier)?;
            for removed_key in old.keys() {
                own.remove(&removed_key);
            }
            own.insert(store.core(), &key, &record)?;
            applied.push((old, record));
        }
    }
    drop(waiting);
    drop(read);
    store.core().executing(own)
}

/// An execution's recorded range: its written files and the run whose code identities and
/// executed blocks the recording transaction records.
pub(crate) struct Recorded<'run> {
    run: &'run Run,
    written: Vec<Written>,
    range: file::Range,
}

/// The block from which a record's history is kept: its range's first block, or the block after
/// a starting snapshot's, the first changes its state precedes; a genesis snapshot keeps from 0.
fn first_kept(range: &file::Range) -> u32 {
    match range {
        file::Range::Snapshot(0) => 0,
        file::Range::Snapshot(at) => at.saturating_add(1),
        file::Range::Changes(_) | file::Range::Segment(_) => *range.blocks().start(),
    }
}

/// The one writer of the validated prefix. One transaction records `recorded`, an execution's
/// range, advances the validated prefix through at most one more executed range, and moves into
/// the published view every record the prefix now reaches, the execution's own or a pending one,
/// lowering the first history point to the earliest; an execution's records below the warp
/// target that the prefix does not reach wait in [`crate::store::PENDING`]. So the view names only
/// the validated prefix and the history from the warp target on: a reader never meets an execution whose starting state
/// validation has not joined. Returns whether the prefix advanced.
pub(crate) fn validate(
    store: &crate::Store,
    recorded: Option<Recorded<'_>>,
) -> Result<bool, StoreError> {
    crate::probe::reach(crate::probe::Site::Recording(
        recorded.as_ref().map(|recorded| crate::probe::Seen(recorded.run)),
    ));
    let files_guard = store.core().files.write();
    let writing_guard = store.core().writing.lock();
    let (floor, trust) = crate::execution::validation::current(store, &writing_guard)?;
    // reason: a hook may install the next transaction's.
    crate::probe::reach(crate::probe::Site::Committing);
    let current = store.core().published.load_full();
    let read = &current.read;
    let executed = recorded.as_ref().and_then(|recorded| executed_range(recorded, floor));
    let previous = read.open_table(METADATA)?.get(crate::store::VALIDATED)?.map(|row| row.value());
    let mut ranges =
        crate::execution::validation::ranges(&read.open_table(crate::execution::EXECUTED)?)?;
    ranges.extend(executed);
    ranges.sort_unstable();
    let next = crate::execution::validation::next(ranges, floor, trust, previous);
    // reason: a record enters the published view iff its blocks lie on the validated prefix or at
    // or after the block whose state the store imported; one between waits for the prefix. Backfill
    // lowers the complete-state point below that block, so it does not bound this.
    let imported =
        read.open_table(METADATA)?.get(crate::store::HISTORY_HEAD)?.map(|row| row.value());
    let reach = Reach { next, imported };
    let (mut joining, waiting, identities) = admitted(store, recorded, reach);
    let own_files = joining.len();
    let (joined, mut dropped) = join_pending(store, read, reach, &mut joining)?;
    if identities.is_none() && next == previous && joined.is_empty() {
        return Ok(false);
    }
    let accepted = joinable(&current.published.catalogue, joining, own_files, &mut dropped);
    let first = accepted.iter().map(|file| first_kept(&file.record.range)).min();
    let removed = replaced(store, &current, &accepted)?;
    let snapshots = captured(store, &current, &accepted, &removed)?;
    drop(current);
    let transaction = store.core().db.begin_write()?;
    // reason: a received or genesis seed has no head import to record its authenticated code
    // identity.
    if let Some(identities) = identities {
        record_identities(store, &transaction, identities)?;
    }
    close::record(
        store,
        transaction,
        accepted,
        removed,
        None,
        |transaction, _next, _files, metadata| {
            if !snapshots.matches(store.core().published.load().published.revision) {
                return Err(StoreError::CatalogueMismatch);
            }
            if let Some(first) = first
                && metadata.get(crate::store::FIRST)?.is_none_or(|row| first < row.value())
            {
                let _ = metadata.insert(crate::store::FIRST, first)?;
            }
            if let Some((from, end)) = executed {
                let _ = transaction.open_table(crate::execution::EXECUTED)?.insert(from, end)?;
            }
            if next != previous {
                crate::execution::validation::write(metadata, next)?;
            }
            update_pending(transaction, &joined, &waiting)?;
            snapshots.record(metadata)?;
            Ok(Vec::new())
        },
    )?;
    drop(waiting);
    drop(writing_guard);
    // reason: the commit dropped the waiting records the accepted execution's own files stand
    // for; a file another record still names stays.
    crate::prune::unlink(store, dropped)?;
    drop(files_guard);
    if let Some(through) = next.filter(|_| next > previous) {
        let from = previous.map(|previous| previous.saturating_add(1)).unwrap_or(0);
        index::fill::fill(store, &(from..=through))?;
    }
    store.progress().notify();
    // reason: only an advance can reach another range; a lowered prefix is one derivation, for the
    // pins it was derived under.
    Ok(next > previous)
}

/// The range an execution records as executed, from its first block to its last, or `None` for a
/// starting snapshot that is not the validation floor.
fn executed_range(recorded: &Recorded<'_>, floor: u32) -> Option<(u32, u32)> {
    let end = recorded.run.number();
    let starting = end == recorded.run.parent;
    if !starting || end == floor { Some((*recorded.range.blocks().start(), end)) } else { None }
}

/// Whether a record whose blocks are `range` enters the published view `reach` bounds.
fn reached(range: &file::Range, reach: Reach) -> bool {
    let Reach { next, imported } = reach;
    next.is_some_and(|next| *range.blocks().end() <= next)
        || imported.is_some_and(|imported| *range.blocks().start() >= imported)
}

/// The files of the execution that join the published view and those that wait for the
/// validated prefix, with the code identities its recording adds.
fn admitted(
    store: &crate::Store,
    recorded: Option<Recorded<'_>>,
    reach: Reach,
) -> (Vec<Written>, Vec<Written>, Option<Identities>) {
    let Some(Recorded { run, written, range }) = recorded else {
        return (Vec::new(), Vec::new(), None);
    };
    for file in &written {
        close::checked(store.core(), &file.record.file);
    }
    let (joining, waiting): (Vec<_>, Vec<_>) =
        written.into_iter().partition(|file| reached(&file.record.range, reach));
    let heap_pages: Vec<_> =
        run.heap_pages_identities().filter(|(number, _)| range.blocks().contains(number)).collect();
    let code_identities: Vec<_> = run.identities().collect();
    (joining, waiting, Some(Identities { code: code_identities, heap_pages }))
}

/// Moves into `joining` the waiting records the prefix or the imported block now reaches, and
/// returns their keys with the files the execution's own files stand for.
fn join_pending(
    store: &crate::Store,
    read: &redb::ReadTransaction,
    reach: Reach,
    joining: &mut Vec<Written>,
) -> Result<(FileKeys, Vec<sp_core::H256>), StoreError> {
    let own: BTreeSet<_> = joining
        .iter()
        .map(|file| (file.kind.clone(), *file.record.range.blocks().start()))
        .collect();
    let (mut joined, mut dropped) = (Vec::new(), Vec::new());
    for row in read.open_table(crate::store::PENDING)?.iter()? {
        let (key, record) = row?;
        let record = record.value();
        if reached(&record.range, reach) {
            let key = key.value();
            joined.push(key.clone());
            // reason: the execution joining here wrote the same validated state at the same
            // block, as the waiting record's starting snapshot; its own file stands for both.
            if own.contains(&key) {
                dropped.push(record.file.hash());
            } else {
                joining.push(Written::pending(store.core(), key, record)?);
            }
        }
    }
    Ok((joined, dropped))
}

/// An incoming certificate is optional when its range touches one already held. Raw
/// history is promoted independently and later lookup can fill the rest of the gap.
/// The files of `joining` the catalogue and the files before them admit, in join order; the first
/// `own_files` of `joining` are the execution's own. The hash of each refused file joins `dropped`.
fn joinable(
    catalogue: &crate::store::Catalogue,
    joining: Vec<Written>,
    own_files: usize,
    dropped: &mut Vec<sp_core::H256>,
) -> Vec<Written> {
    let mut kept_own = 0;
    let mut derived = BTreeMap::<Kind, Vec<RangeInclusive<u32>>>::new();
    let mut accepted = Vec::with_capacity(joining.len());
    for (position, file) in joining.into_iter().enumerate() {
        if can_join_derived(catalogue, &mut derived, &file) {
            kept_own += usize::from(position < own_files);
            accepted.push(file);
        } else {
            dropped.push(file.record.file.hash());
        }
    }
    order_joining(&mut accepted, kept_own);
    accepted
}

fn can_join_derived(
    catalogue: &crate::store::Catalogue,
    incoming: &mut BTreeMap<Kind, Vec<RangeInclusive<u32>>>,
    file: &Written,
) -> bool {
    if !matches!(file.kind, Kind::Storage(Storage::Changes(Entry::Index(_)))) {
        return true;
    }
    let blocks = file.record.range.blocks();
    let from = *blocks.start();
    let kind = &file.kind;
    if index::prepare::covered(catalogue, kind, from).is_some()
        || catalogue.range(kind, from..=*blocks.end()).next().is_some()
    {
        return false;
    }
    let spans = incoming.entry(kind.clone()).or_insert(Vec::new());
    if spans.iter().any(|span| span.start() <= blocks.end() && blocks.start() <= span.end()) {
        return false;
    }
    spans.push(blocks);
    true
}

/// Orders `joining` as the view applies it: the waiting records first, and the files of one kind
/// in their order.
fn order_joining(joining: &mut [Written], own_files: usize) {
    // reason: the waiting records entered first, the order they would have had in the view; the
    // join applies every file as one ordered change, each replacement captured as the earlier
    // ones leave the catalogue, so a file of one kind meets the others of its kind it overlaps.
    #[expect(
        clippy::disallowed_methods,
        reason = "own_files is the length of joining before the waiting records were pushed"
    )]
    joining.rotate_left(own_files);
    #[expect(
        clippy::disallowed_methods,
        reason = "files of one kind keep their order, the waiting records ahead of the execution's own"
    )]
    joining.sort_by(|left, right| {
        close::output_order(&left.kind)
            .cmp(&close::output_order(&right.kind))
            .then_with(|| left.kind.cmp(&right.kind))
    });
}

/// The files each of `joining` replaces, each captured as the earlier ones leave the catalogue.
fn replaced(
    store: &crate::Store,
    current: &crate::store::Committed,
    joining: &[Written],
) -> Result<Vec<close::Removed>, StoreError> {
    let mut removed: Vec<close::Removed> = Vec::with_capacity(joining.len());
    for file in joining {
        // reason: `removed` bounds the loop on purpose: it holds the files before this one.
        let earlier = joining.iter().zip(&removed).map(|(before, old)| (old, &before.record));
        let old = close::removed_after(
            store.core(),
            current,
            &file.kind,
            file.record.range.blocks(),
            earlier,
        )?;
        removed.push(old);
    }
    Ok(removed)
}

/// The first complete block the recording lowers, decided against the catalogue that the
/// replacements of `files` leave.
fn captured(
    store: &crate::Store,
    current: &crate::store::Committed,
    joining: &[Written],
    removed: &[close::Removed],
) -> Result<close::gap::Snapshots, StoreError> {
    let mut candidate = current.published.clone();
    // reason: `replaced` pushed one `removed` entry for each file of `joining`.
    for (file, old) in joining.iter().zip(removed) {
        for key in old.keys() {
            candidate.remove(&key);
        }
        candidate.insert(
            store.core(),
            &(file.kind.clone(), *file.record.range.blocks().start()),
            &file.record,
        )?;
    }
    let complete = crate::store::metadata_row(current.metadata()?, crate::store::COMPLETE)?;
    Ok(close::gap::Snapshots::capture(store, &current.published, &candidate, complete))
}

/// Records the code identities and the `:heappages` values of an execution in `transaction`,
/// with what each code declares.
fn record_identities(
    store: &crate::Store,
    transaction: &redb::WriteTransaction,
    identities: Identities,
) -> Result<(), StoreError> {
    use crate::code::history::{CodeHash, Family as _, HeapPages, record};
    let Identities { code: codes, heap_pages } = identities;
    for (number, code) in codes {
        record::<CodeHash>(
            &mut transaction.open_table(crate::code::history::IDENTITIES)?,
            number,
            Some(sp_core::H256::from(code.hash())),
        )?;
        crate::code::declared::admit(transaction, store, number, || Ok(Some(code.blob())))?;
    }
    // reason: a run carries the `:heappages` in force at its parent, which the range below
    // already names; this range's sources name its starting snapshot or its blocks' writes.
    let mut pages_table = transaction.open_table(HeapPages::TABLE)?;
    for (number, pages) in heap_pages {
        record::<HeapPages>(&mut pages_table, number, pages)?;
    }
    Ok(())
}

/// Takes the records that joined the view out of the waiting table and puts the records that
/// still wait into it.
fn update_pending(
    transaction: &redb::WriteTransaction,
    joined: &[(Kind, u32)],
    waiting: &[Written],
) -> Result<(), StoreError> {
    let mut pending = transaction.open_table(crate::store::PENDING)?;
    for key in joined {
        let _ = pending.remove(key)?;
    }
    for file in waiting {
        let _ = pending
            .insert((file.kind.clone(), *file.record.range.blocks().start()), &file.record)?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use frame_metadata::v14;
    use parity_scale_codec::Encode;
    use sc_client_api::backend::{Backend as _, NewBlockState, TrieCacheContext};
    use shukuzo_core::merkle;
    use sp_runtime::OpaqueExtrinsic;
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    use sp_state_machine::Backend as _;
    use sp_storage::{StateVersion, well_known_keys};
    use sp_trie::TrieMut as _;

    use super::*;

    type Files = BTreeMap<(Kind, u32), Vec<u8>>;

    /// Historical writing keeps the authenticated body layout when state and body versions differ.
    #[test]
    fn historical_close_preserves_authenticated_body_layout() {
        let chain = crate::store::tests::Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let mut pool = sp_trie::MemoryDB::<BlakeTwo256>::default();
        let mut root = sp_core::H256::zero();
        {
            let mut trie = sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(
                &mut pool, &mut root,
            )
            .build();
            for (key, value) in chain.storage().top {
                let _ = trie.insert(&key, &value).unwrap();
            }
        }
        let parent = &chain.headers[0];
        assert_eq!(root, parent.state_root);
        let backend = crate::execution::Backend::received(Arc::clone(&store), parent.number)
            .unwrap()
            .unwrap()
            .position_nodes(&pool)
            .unwrap();
        let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
        let state = backend.state_at_current();
        let (root, transaction) = state.storage_root(core::iter::empty(), StateVersion::V1);
        drop(state);
        let body = vec![OpaqueExtrinsic::from_bytes(&vec![7u8; 64].encode()).unwrap()];
        let mut header = shukuzo_test_support::history::child(parent, root);
        header.extrinsics_root = BlakeTwo256::ordered_trie_root(
            body.iter().map(Encode::encode).collect(),
            StateVersion::V0,
        );
        crate::store::tests::import(&store, &header, Vec::new(), body, NewBlockState::Final)
            .unwrap();
        run.apply_raw(
            header.hash(),
            sp_state_machine::StorageChanges {
                main_storage_changes: Vec::new(),
                child_storage_changes: Vec::new(),
                offchain_storage_changes: Default::default(),
                transaction,
                transaction_storage_root: root,
                transaction_index_changes: Vec::new(),
            },
            StateVersion::V1,
        )
        .unwrap();
        let read = store.core().db.begin_read().unwrap();
        let blocks = read.open_table(crate::block::BLOCKS).unwrap();
        let (_, row) =
            crate::block::at(&blocks, header.number, Some(header.number)).unwrap().unwrap();
        assert_eq!(row.value().body, Some(false));
        let state = backend.state_at_current();
        let kind = Kind::Storage(Storage::Changes(Entry::Extrinsics));
        let writing = close::Writing::new(&store).unwrap();
        let produce = |spilled| {
            close::Writer::prepare(
                &writing,
                &store.core().published.load_full(),
                &close::Backing { state: &state, inventory: &run.merkle, flat: None, spilled },
                &kind,
                file::Range::Changes(header.number..=header.number),
            )
            .unwrap()
            .file(None, None)
            .unwrap()
            .unwrap()
            .0
            .file
        };
        assert_eq!(produce(Some(&run)), produce(None));
    }

    #[test]
    fn packed_head_and_execution_write_identical_files() {
        for blocks in [32, 64] {
            let _ = packed_outputs_with_snapshots(0, blocks, true, true);
        }
    }

    #[derive(Clone, Copy)]
    enum Route {
        Head,
        Historical,
    }

    struct Disturbed {
        store: Arc<crate::Store>,
        original: Arc<parking_lot::Mutex<Option<Arc<crate::store::Committed>>>>,
        replacements: Arc<core::sync::atomic::AtomicUsize>,
        _observing: crate::sync::testing::Observing,
    }

    impl Disturbed {
        /// Replaces the publication once the closing has synchronized its first output file,
        /// while its other files are still to be written, and restores it when the closing
        /// synchronizes its directory before recording them.
        fn new(store: &Arc<crate::Store>) -> Self {
            let original = Arc::new(parking_lot::Mutex::new(None));
            let replacements = Arc::new(core::sync::atomic::AtomicUsize::new(0));
            let saved = Arc::clone(&original);
            let replaced = Arc::clone(&replacements);
            let observed = Arc::clone(store);
            let pending = store.core().directory.join("pending");
            let observing = crate::sync::testing::observe(
                &store.core().directory,
                Arc::new(move |_, path, _| {
                    let directory = observed.core().directory.as_path();
                    if path.starts_with(&pending)
                        && path != pending
                        && replaced
                            .compare_exchange(
                                0,
                                1,
                                core::sync::atomic::Ordering::SeqCst,
                                core::sync::atomic::Ordering::SeqCst,
                            )
                            .is_ok()
                    {
                        let previous = observed.core().published.load_full();
                        let mut successor = previous.published.clone();
                        // A fresh source lookup cannot find the captured segments or snapshot
                        // floors.
                        successor.catalogue = Default::default();
                        successor.indexes = Default::default();
                        let successor = observed
                            .core()
                            .viewing(&successor, Arc::clone(&successor.view))
                            .unwrap();
                        *saved.lock() = Some(previous);
                        observed.core().published.store(successor);
                    } else if path == directory
                        && let Some(previous) = saved.lock().take()
                    {
                        // Assembly synchronizes its directory before recording its outputs.
                        observed.core().published.store(previous);
                    }
                }),
            );
            Self { store: Arc::clone(store), original, replacements, _observing: observing }
        }

        fn restored(&self) {
            assert_eq!(self.replacements.load(core::sync::atomic::Ordering::SeqCst), 1);
            assert!(self.original.lock().is_none(), "restored before publication");
        }
    }

    impl Drop for Disturbed {
        fn drop(&mut self) {
            if let Some(previous) = self.original.lock().take() {
                self.store.core().published.store(previous);
            }
        }
    }

    #[test]
    fn closing_regions_keep_their_captured_publication() {
        for width in [32, 64] {
            let expected = packed_outputs_with_snapshots(0, width, true, true);
            for route in [Route::Head, Route::Historical] {
                assert_eq!(
                    packed_outputs_under_publication(0, width, true, true, Some(route)),
                    expected,
                    "every physical file retains its captured inputs at width {width}"
                );
            }
        }
    }

    /// Head and execution closings of a range write the same files through one scratch
    /// directory each. An execution over two 32-block intervals spills one Merkle segment per
    /// interval and one Changes segment per interval that writes storage, and its range merge
    /// still writes the head's bytes, taking the range's parent inventory from the first segment
    /// rather than from the later spill parent.
    #[test]
    fn closing_files_share_one_scratch_directory() {
        for blocks in [32, 64] {
            let _ = packed_outputs(0, blocks, false);
        }
    }

    /// An execution over eight 32-block intervals, each writing storage, merges every spilled
    /// segment of each kind into the head's bytes.
    #[test]
    fn execution_merges_every_spilled_segment() {
        let _ = packed_outputs(0, 256, true);
    }

    #[test]
    fn packed_files_are_identical_when_ranges_close_out_of_order() {
        let write = |order: [usize; 3]| {
            let mut chain = crate::store::tests::Signed::new();
            chain.headers[0].number = chain.blocks_per_file - 2;
            let directories = [
                shukuzo_test_utils::directory::scratch(),
                shukuzo_test_utils::directory::scratch(),
            ];
            let [head, historical] =
                directories.each_ref().map(|directory| chain.open(directory.path(), None));
            let (first, changes) = chain.child(&head, &chain.headers[0], (b"first", vec![1]), &[]);
            for store in [&head, &historical] {
                crate::store::tests::import(
                    store,
                    &first,
                    changes.clone(),
                    Vec::new(),
                    NewBlockState::Final,
                )
                .unwrap();
                while store.close().unwrap().is_some() {}
            }
            let mut parent = first;
            let mut runs = Vec::new();
            for _ in 0..3 {
                let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::default();
                let mut root = sp_core::H256::zero();
                {
                    let state = head.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
                    let mut trie =
                        sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(
                            &mut nodes, &mut root,
                        )
                        .build();
                    for pair in state.pairs(Default::default()).unwrap() {
                        let (key, value) = pair.unwrap();
                        let _ = trie.insert(&key, &value).unwrap();
                    }
                }
                assert_eq!(root, parent.state_root);
                let backend =
                    crate::execution::Backend::received(Arc::clone(&historical), parent.number)
                        .unwrap()
                        .unwrap()
                        .position_nodes(&nodes)
                        .unwrap();
                let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
                for _ in 0..chain.blocks_per_file {
                    let changes = vec![
                        (b"first".to_vec(), Some((parent.number + 1).encode())),
                        (b"second".to_vec(), Some(vec![parent.number as u8; 256])),
                    ];
                    let state = backend.state_at_current();
                    let (root, transaction) = state.storage_root(
                        changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                        StateVersion::V1,
                    );
                    drop(state);
                    let header = shukuzo_test_support::history::child(&parent, root);
                    for store in [&head, &historical] {
                        crate::store::tests::import(
                            store,
                            &header,
                            changes.clone(),
                            Vec::new(),
                            NewBlockState::Final,
                        )
                        .unwrap();
                    }
                    run.apply_raw(
                        header.hash(),
                        sp_state_machine::StorageChanges {
                            main_storage_changes: changes,
                            child_storage_changes: Vec::new(),
                            offchain_storage_changes: Default::default(),
                            transaction,
                            transaction_storage_root: root,
                            transaction_index_changes: Vec::new(),
                        },
                        StateVersion::V1,
                    )
                    .unwrap();
                    parent = header;
                }
                // reason: finalized imports wait for closing to drain them, so the historical
                // store closes its head ranges too; each deferred recording then replaces its
                // range's outputs.
                let _ = head.close().unwrap();
                while historical.close().unwrap().is_some() {}
                runs.push(run);
            }
            let progress = historical.unclosed().unwrap();
            for index in order {
                runs[index].record().unwrap();
                assert_eq!(historical.unclosed().unwrap(), progress);
            }
            let read = historical.core().db.begin_read().unwrap();
            let files = read.open_table(crate::store::FILES).unwrap();
            let mut counts = BTreeMap::<u32, (usize, BTreeSet<_>)>::new();
            let mut bytes = BTreeMap::new();
            for row in files.iter().unwrap() {
                let (key, value) = row.unwrap();
                let (kind, from) = key.value();
                if close::tests::segment(&historical, &kind, from) {
                    continue;
                }
                let record = value.value();
                if from >= chain.blocks_per_file
                    && matches!(kind, Kind::Storage(Storage::Changes(Entry::Main(_))))
                {
                    let (aliases, identities) = counts.entry(from).or_default();
                    *aliases += 1;
                    let _ = identities.insert(record.file.hash());
                }
                let _ = bytes.insert(
                    (kind, from),
                    std::fs::read(historical.core().directory.join(record.file.name())).unwrap(),
                );
            }
            assert_eq!(counts.len(), 3, "{counts:?}");
            for (aliases, identities) in counts.values() {
                assert!(*aliases >= 2, "{counts:?}");
                assert_eq!(identities.len(), 1, "{counts:?}");
            }
            bytes
        };
        let forward = write([0, 1, 2]);
        assert_eq!(write([2, 1, 0]), forward);
        assert_eq!(write([1, 2, 0]), forward);
    }

    /// The first block writes storage, and, where `every_block_writes`, each later block too.
    /// The segments `run` spilled over `blocks` blocks before recording them: one file each, one
    /// Merkle segment per interval and one Changes segment per interval that writes storage.
    fn spilled(run: &Run, blocks: u32, every_block_writes: bool) {
        let intervals = (blocks / crate::store::SEGMENT_BLOCKS) as usize;
        let spilled = |merkle: bool| {
            run.records
                .iter()
                .filter(|((kind, _), _)| (*kind == Kind::Chain(file::Chain::Merkle)) == merkle)
                .map(|(_, record)| record.file.hash())
                .collect::<BTreeSet<_>>()
                .len()
        };
        assert_eq!(
            std::fs::read_dir(run.spill.path())
                .unwrap()
                .filter(|entry| entry.as_ref().unwrap().file_type().unwrap().is_file())
                .count(),
            spilled(true) + spilled(false),
            "every spilled segment is one file"
        );
        assert_eq!(spilled(true), intervals, "one Merkle segment per interval");
        // reason: an interval has a Changes region only where one of its blocks writes storage.
        let written = if every_block_writes { intervals } else { intervals.min(1) };
        assert_eq!(
            spilled(false),
            written,
            "one Changes segment per interval with storage changes"
        );
    }

    fn packed_outputs(range: u32, blocks: u32, every_block_writes: bool) -> Files {
        packed_outputs_with_snapshots(range, blocks, every_block_writes, false)
    }

    fn packed_outputs_with_snapshots(
        range: u32,
        blocks: u32,
        every_block_writes: bool,
        matching_snapshots: bool,
    ) -> Files {
        packed_outputs_under_publication(
            range,
            blocks,
            every_block_writes,
            matching_snapshots,
            None,
        )
    }

    fn packed_outputs_under_publication(
        range: u32,
        blocks: u32,
        every_block_writes: bool,
        matching_snapshots: bool,
        disturb: Option<Route>,
    ) -> Files {
        let metadata = shukuzo_test_support::runtime::storage_metadata(
            ("Generated", 0),
            "Generated",
            "Accounts",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Identity],
                key: scale_info::meta_type::<sp_core::crypto::AccountId32>(),
                value: scale_info::meta_type::<u32>(),
            },
        );
        let code = if matching_snapshots {
            crate::import::tests::kept::runtime_for(
                false,
                &[
                    ("Accounts", scale_info::meta_type::<sp_core::crypto::AccountId32>()),
                    ("OtherAccounts", scale_info::meta_type::<sp_core::crypto::AccountId32>()),
                ],
            )
        } else {
            shukuzo_test_support::runtime::metadata_code(1, 1, metadata)
        };
        let pallet = if matching_snapshots { "Kept" } else { "Generated" };
        let key = |account| {
            [
                frame_decode::storage::encode_storage_key_prefix(pallet, "Accounts").as_slice(),
                &[account; 32],
            ]
            .concat()
        };
        let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
            None,
            vec![
                (well_known_keys::CODE.to_vec(), Some(code.clone())),
                (key(1), Some(1u32.encode())),
            ],
        )]);
        chain.blocks_per_file = blocks;
        chain.headers[0].number = (range + 1) * chain.blocks_per_file - 2;
        let directories =
            [shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch()];
        let [head, historical] =
            directories.each_ref().map(|directory| chain.open(directory.path(), None));
        let (first, changes) = chain.child(&head, &chain.headers[0], (&key(1), 2u32.encode()), &[]);
        for store in [&head, &historical] {
            crate::store::tests::import(
                store,
                &first,
                changes.clone(),
                Vec::new(),
                NewBlockState::Final,
            )
            .unwrap();
            assert_eq!(store.close().unwrap(), Some(first.number..=first.number));
            while store.close().unwrap().is_some() {}
        }
        let boundary = if matching_snapshots { &chain.headers[0] } else { &first };
        let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::default();
        let mut root = sp_core::H256::zero();
        {
            let rows = if matching_snapshots {
                chain.storage().top.into_iter().collect::<Vec<_>>()
            } else {
                historical
                    .state_at(first.hash(), TrieCacheContext::Trusted)
                    .unwrap()
                    .pairs(Default::default())
                    .unwrap()
                    .map(Result::unwrap)
                    .collect()
            };
            let mut trie = sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(
                &mut nodes, &mut root,
            )
            .build();
            for (key, value) in rows {
                let _ = trie.insert(&key, &value).unwrap();
            }
        }
        assert_eq!(root, boundary.state_root);
        let start = |store: &Arc<crate::Store>, nodes| {
            let backend = crate::execution::Backend::received(Arc::clone(store), boundary.number)
                .unwrap()
                .unwrap()
                .position_nodes(&nodes)
                .unwrap();
            let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
            if matching_snapshots {
                let state = backend.state_at_current();
                let (root, transaction) = state.storage_root(
                    changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    StateVersion::V1,
                );
                drop(state);
                assert_eq!(root, first.state_root);
                run.apply_raw(
                    first.hash(),
                    sp_state_machine::StorageChanges {
                        main_storage_changes: changes.clone(),
                        child_storage_changes: Vec::new(),
                        offchain_storage_changes: Default::default(),
                        transaction,
                        transaction_storage_root: root,
                        transaction_index_changes: Vec::new(),
                    },
                    StateVersion::V1,
                )
                .unwrap();
                assert_eq!((run.parent(), run.number()), (first.number, first.number));
            }
            (backend, run)
        };
        if matching_snapshots {
            drop(start(&head, nodes.clone()));
        }
        let (backend, mut run) = start(&historical, nodes);
        if matching_snapshots {
            assert_eq!(
                backend.state_at_current().storage(well_known_keys::CODE).unwrap(),
                Some(code),
                "the received boundary retains its declared runtime"
            );
            let execution = run.codes(first.number + 1, CallContext::Onchain).unwrap();
            assert!(
                execution.iter().any(|crate::code::Run { states: blocks, selection: code }| {
                    blocks.contains(&(first.number - 1)) && code.is_some()
                }),
                "the parent's executing code remains captured"
            );
        }
        let scratch = || Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let head_scratch = scratch();
        let historical_scratch = scratch();
        let observe =
            |store: &crate::Store,
             directories: &Arc<parking_lot::Mutex<BTreeSet<std::ffi::OsString>>>| {
                let pending = store.core().directory.join("pending");
                let directories = Arc::clone(directories);
                crate::sync::testing::observe(
                    &store.core().directory,
                    Arc::new(move |_, path, _| {
                        if path.parent() == Some(pending.as_path()) {
                            for entry in std::fs::read_dir(&pending).unwrap() {
                                let entry = entry.unwrap();
                                if entry.file_type().unwrap().is_dir() {
                                    let _ = directories.lock().insert(entry.file_name());
                                }
                            }
                        }
                    }),
                )
            };
        let mut observing = None;
        let mut disturbed = None;
        let parent = run.merkle.clone();
        let from = first.number + 1;
        let mut last = first.clone();
        let (mut progress, mut before) = (None, (0, 0));
        for number in from..from + chain.blocks_per_file {
            let mut changes = if number == from {
                vec![
                    (key(1), None),
                    (key(2), Some(3u32.encode())),
                    (b"another".to_vec(), Some(vec![9; 40_000])),
                ]
            } else if every_block_writes {
                vec![(b"every".to_vec(), Some(number.encode()))]
            } else {
                Vec::new()
            };
            if matching_snapshots && number > from {
                changes.push((key(3), if number % 2 == 1 { Some(number.encode()) } else { None }));
            }
            let state = backend.state_at_current();
            let (root, transaction) = state.storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            );
            drop(state);
            let body = if matching_snapshots {
                let call = [&[4, 0][..], &number.to_le_bytes()].concat();
                vec![OpaqueExtrinsic::from_bytes(&call.encode()).unwrap()]
            } else {
                vec![OpaqueExtrinsic::from_bytes(&vec![7u8; 64].encode()).unwrap()]
            };
            let mut header = shukuzo_test_support::history::child(&last, root);
            header.extrinsics_root = BlakeTwo256::ordered_trie_root(
                body.iter().map(Encode::encode).collect(),
                StateVersion::V0,
            );
            for store in [&head, &historical] {
                crate::store::tests::import(
                    store,
                    &header,
                    changes.clone(),
                    body.clone(),
                    NewBlockState::Final,
                )
                .unwrap();
                // reason: commits wait while two generations are frozen; draining inside the
                // range closes nothing, and the execution records the range before head closing.
                if (number + 1).is_multiple_of(crate::store::SEGMENT_BLOCKS)
                    && !store.chain().is_file_range_end(number)
                {
                    assert_eq!(store.close().unwrap(), None);
                }
            }
            // reason: the range's last block records the range, its spilled segments its input.
            if number == from + chain.blocks_per_file - 1 {
                for store in [&head, &historical] {
                    let closing = store.closing().lock();
                    while store.drain(&closing, Some(number)).unwrap() {}
                }
                observing = Some((
                    observe(&head, &head_scratch),
                    observe(&historical, &historical_scratch),
                ));
                if let Some(Route::Historical) = disturb {
                    disturbed = Some(Disturbed::new(&historical));
                }
                progress = Some(historical.unclosed().unwrap());
                let writes = &historical.core().writes;
                before = (writes.history_syncs.get(), writes.directory_syncs.get());
                crate::probe::tests::once_at(
                    "Recording",
                    |site| matches!(site, crate::probe::Site::Recording(Some(_))),
                    move |site| {
                        let crate::probe::Site::Recording(Some(crate::probe::Seen(run))) = site
                        else {
                            return;
                        };
                        spilled(run, blocks, every_block_writes);
                    },
                );
            }
            run.apply_raw(
                header.hash(),
                sp_state_machine::StorageChanges {
                    main_storage_changes: changes,
                    child_storage_changes: Vec::new(),
                    offchain_storage_changes: Default::default(),
                    transaction,
                    transaction_storage_root: root,
                    transaction_index_changes: Vec::new(),
                },
                StateVersion::V1,
            )
            .unwrap();
            last = header;
        }
        assert!(
            !crate::probe::tests::waiting_named("Recording"),
            "the range's last block recorded it"
        );
        let writes = &historical.core().writes;
        let synced = writes.history_syncs.get() - before.0;
        assert!(synced > 1, "the execution records {synced} files");
        assert_eq!(
            writes.directory_syncs.get() - before.1,
            1,
            "an execution's closing syncs its {synced} files, then their directory once"
        );
        assert_eq!(
            Some(historical.unclosed().unwrap()),
            progress,
            "historical recording changes no head closing progress"
        );
        {
            let merkle = Kind::Chain(file::Chain::Merkle);
            let published = historical.core().published.load_full();
            let record = published.published.catalogue.get(&(merkle.clone(), from)).unwrap();
            let bytes =
                std::fs::read(historical.core().directory.join(record.record().file.name()))
                    .unwrap();
            let (_, _, rows) = close::tests::selected_native(&bytes, Some((&merkle, from)));
            assert_eq!(
                rows.iter()
                    .filter(|row| row.block == from - 1)
                    .map(|row| {
                        let merkle::StorageBytes { hashed, bytes: value } =
                            file::storage(row.payload()).unwrap().unwrap();
                        (row.key().to_vec(), hashed, value.to_vec())
                    })
                    .collect::<Vec<_>>(),
                parent
                    .elements()
                    .iter()
                    .map(|element| {
                        let merkle::StorageBytes { hashed, bytes: value } = element.value();
                        (element.key().to_vec(), hashed, value.to_vec())
                    })
                    .collect::<Vec<_>>(),
                "the range's Merkle file opens with the execution's starting inventory"
            );
        }
        if let Some(Route::Head) = disturb {
            disturbed = Some(Disturbed::new(&head));
        }
        assert_eq!(head.close().unwrap(), Some(from..=last.number));
        if let Some(disturbed) = &disturbed {
            disturbed.restored();
        }
        drop(disturbed);
        drop(observing);
        if !matching_snapshots {
            let counts = (head_scratch.lock().len(), historical_scratch.lock().len());
            println!(
                "closing blocks={blocks} head_scratch_directories={} historical_scratch_directories={}",
                counts.0, counts.1
            );
            assert_eq!(counts, (1, 1), "one scratch directory serves every physical output");
        }

        let files = |store: &crate::Store| {
            store
                .core()
                .db
                .begin_read()
                .unwrap()
                .open_table(crate::store::FILES)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key.value(), value.value())
                })
                .filter(|((kind, start), _)| {
                    !close::tests::segment(store, kind, *start)
                        && (*start == from || *start == last.number)
                })
                .collect::<BTreeMap<_, _>>()
        };
        let actual = files(&historical);
        let expected = files(&head);
        let physical = actual.values().map(|record| record.file.hash()).collect::<BTreeSet<_>>();
        assert_eq!(synced, physical.len() as u64, "each physical output is synchronized once");
        if matching_snapshots {
            let rows = |store: &crate::Store, key: &(Kind, u32), record: &file::Record| {
                let bytes = std::fs::read(store.core().directory.join(record.file.name())).unwrap();
                close::tests::selected_native(&bytes, Some((&key.0, key.1))).2
            };
            for (key, actual) in &actual {
                if !matches!(
                    &key.0,
                    Kind::Storage(
                        Storage::Changes(Entry::Index(_)) | Storage::Snapshot(Entry::Index(_))
                    )
                ) {
                    continue;
                }
                assert!(expected.contains_key(key), "head output region {key:?}");
                let expected = expected.get(key).unwrap();
                let actual = rows(&historical, key, actual);
                let expected = rows(&head, key, expected);
                for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
                    assert_eq!(actual, expected, "row {at} of {key:?}");
                }
                assert_eq!(actual.len(), expected.len(), "row count of {key:?}");
            }
            for key in actual.keys().chain(expected.keys()).collect::<BTreeSet<_>>() {
                match (actual.get(key), expected.get(key)) {
                    (Some(actual), Some(expected)) => {
                        assert_eq!(actual.range, expected.range, "range for {key:?}");
                        assert_eq!(actual.writes, expected.writes, "logical counts for {key:?}");
                        assert_eq!(actual.file, expected.file, "file for {key:?}");
                        assert_eq!(actual.crc, expected.crc, "footer checksum for {key:?}");
                    }
                    (actual, expected) => panic!(
                        "region {key:?}: historical={}, head={}",
                        actual.is_some(),
                        expected.is_some()
                    ),
                }
            }
            let mut kinds = BTreeMap::<_, BTreeSet<_>>::new();
            for ((kind, _), record) in &actual {
                let _ = kinds
                    .entry(file::packed::Kind::of(kind))
                    .or_default()
                    .insert(record.file.hash());
            }
            assert_eq!(
                kinds.keys().copied().collect::<Vec<_>>(),
                [
                    file::packed::Kind::Changes,
                    file::packed::Kind::Snapshot,
                    file::packed::Kind::Merkle,
                    file::packed::Kind::Bodies,
                    file::packed::Kind::Block,
                    file::packed::Kind::Index,
                ],
                "every physical output kind is present"
            );
            for snapshot in [false, true] {
                assert!(
                    actual.keys().any(|(kind, _)| match kind {
                        Kind::Storage(Storage::Changes(Entry::Index(_))) => !snapshot,
                        Kind::Storage(Storage::Snapshot(Entry::Index(_))) => snapshot,
                        Kind::Storage(_) | Kind::Chain(_) => false,
                    }),
                    "Index {} are written",
                    if snapshot { "snapshots" } else { "changes" }
                );
            }
            assert!(
                kinds.values().all(|files| files.len() == 1),
                "each physical output kind is written once: {kinds:?}"
            );
            for record in actual.values() {
                assert_eq!(
                    std::fs::read(historical.core().directory.join(record.file.name())).unwrap(),
                    std::fs::read(head.core().directory.join(record.file.name())).unwrap(),
                    "{}",
                    record.file.name()
                );
            }
        }
        let changes = actual
            .iter()
            .filter(|((kind, _), _)| {
                matches!(kind, Kind::Storage(Storage::Changes(Entry::Main(_) | Entry::Child(_))))
            })
            .collect::<Vec<_>>();
        assert!(changes.len() >= 2);
        assert_eq!(
            changes.iter().map(|(_, record)| record.file.hash()).collect::<BTreeSet<_>>().len(),
            1,
            "historical changes share one physical file"
        );
        let range_outputs = |files: &BTreeMap<(Kind, u32), file::Record>| {
            files
                .iter()
                .filter(|((_, start), _)| *start == from)
                .map(|(key, record)| (key.clone(), record.clone()))
                .collect::<BTreeMap<_, _>>()
        };
        assert_eq!(
            range_outputs(&actual),
            range_outputs(&expected),
            "equal captured inputs give equal catalogue rows and file identities"
        );
        for record in range_outputs(&actual).values() {
            assert_eq!(
                std::fs::read(historical.core().directory.join(record.file.name())).unwrap(),
                std::fs::read(head.core().directory.join(record.file.name())).unwrap()
            );
        }
        // reason: the execution's starting recording retires derived snapshots its changes
        // hold, so an entry the head still snapshots before the range may have none in the
        // historical store; its closing snapshots that entry again, into the same physical
        // file. Every snapshot both stores select holds equal rows.
        let snapshot_rows = |store: &crate::Store, kind: &Kind, record: &file::Record| {
            let budget = crate::store::tests::budget();
            file::read_selected_test(
                &mut std::fs::File::open(store.core().directory.join(record.file.name())).unwrap(),
                store.chain(),
                &budget,
                (kind, last.number),
            )
            .unwrap()
            .rows
        };
        for ((kind, start), record) in &actual {
            if *start != last.number {
                continue;
            }
            let Kind::Storage(Storage::Snapshot(entry)) = kind else {
                panic!("only snapshots start at the range's last block: {kind:?}");
            };
            match expected.get(&(kind.clone(), *start)) {
                Some(held) => {
                    assert_eq!(
                        (&record.range, &record.writes),
                        (&held.range, &held.writes),
                        "{kind:?}"
                    );
                    assert_eq!(
                        snapshot_rows(&historical, kind, record),
                        snapshot_rows(&head, kind, held),
                        "{kind:?}"
                    );
                }
                None => {
                    let earlier = |files: &BTreeMap<(Kind, u32), file::Record>| {
                        files.range((kind.clone(), 0)..(kind.clone(), from)).next().is_some()
                    };
                    let catalogue = |store: &crate::Store| {
                        store
                            .core()
                            .published
                            .load()
                            .published
                            .catalogue
                            .iter()
                            .map(|(key, record)| (key.clone(), record.record().clone()))
                            .collect::<BTreeMap<_, _>>()
                    };
                    assert!(
                        !earlier(&catalogue(&historical)) && earlier(&catalogue(&head)),
                        "{entry:?} is snapshot only where the execution retired its earlier snapshot"
                    );
                }
            }
        }
        assert!(
            expected.keys().all(|key| actual.contains_key(key)),
            "the execution selects every snapshot the head selects"
        );
        for store in [&head, &historical] {
            let state = store.state_at(last.hash(), TrieCacheContext::Trusted).unwrap();
            assert_eq!(state.storage(&key(1)).unwrap(), None);
            assert_eq!(state.storage(&key(2)).unwrap(), Some(3u32.encode()));
            assert_eq!(state.storage(b"another").unwrap(), Some(vec![9; 40_000]));
        }
        actual
            .into_iter()
            .map(|(key, record)| {
                let bytes =
                    std::fs::read(historical.core().directory.join(record.file.name())).unwrap();
                (key, bytes)
            })
            .collect()
    }

    /// Every declared source is traversed, including empty maps and an empty block body.
    /// The starting snapshot and the range each open one FILES read transaction.
    #[test]
    fn historical_close_consumes_declared_empty_sources_and_bodies() {
        crate::probe::tests::clear(crate::probe::Site::CatalogueRead);
        close_updates(Updates::default());
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::CatalogueRead), 2);
    }

    /// Updating a present key does not add index membership after a range rebase.
    #[test]
    fn historical_close_keeps_membership_across_range_rebases() {
        close_updates(Updates { record_each: true, ..Updates::default() });
    }

    /// Moving the pruning floor past the first hard fork changes trust in this recording.
    /// Under `--state-pruning 1`, a pin two blocks below the head keeps the floor at the first
    /// hard fork, so the recording takes the fold's limit with the pin and the head without it.
    /// An unpin either precedes the recording's derivation, or waits on another thread, behind
    /// `writing`, for the recording that derived its floor with the pin to install; either way the recorded
    /// VALIDATED, read before any refresh, is the derivation for the pins at that point.
    #[test]
    fn execution_recording_orders_against_a_pin_change() {
        close_updates(Updates { slide: true, ..Updates::default() });
        close_updates(Updates { slide: true, unpin_while_recording: true, ..Updates::default() });
    }

    /// Restoring a recorded range keeps its parent schema and existing index members.
    #[test]
    fn historical_close_keeps_membership_after_scratch_restart() {
        close_updates(Updates { record_each: true, restart: true, ..Updates::default() });
    }

    /// The code that typed the parent precedes an upgrade stored in that parent's state.
    #[test]
    fn historical_close_keeps_parent_typing_across_a_restart_upgrade() {
        close_updates(Updates {
            record_each: true,
            restart: true,
            upgrade: true,
            ..Updates::default()
        });
    }

    /// How one `close_updates` scenario runs.
    #[derive(Clone, Copy, Default)]
    struct Updates {
        /// Records the run after each block rather than once at the end.
        record_each: bool,
        /// Keeps one block of state, so the pruning floor slides with the head.
        slide: bool,
        /// Restores the execution from its stored backend after a record.
        restart: bool,
        /// Upgrades the runtime before the restart.
        upgrade: bool,
        /// Unpins on another thread while the execution records.
        unpin_while_recording: bool,
    }

    fn close_updates(updates: Updates) {
        let Updates { record_each, slide, restart, upgrade, unpin_while_recording } = updates;
        let mut metadata = shukuzo_test_support::runtime::storage_metadata(
            ("Generated", 0),
            "Generated",
            "Accounts",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Identity],
                key: scale_info::meta_type::<sp_core::crypto::AccountId32>(),
                value: scale_info::meta_type::<u32>(),
            },
        );
        // reason: storage_metadata constructs the V14 declaration above.
        let frame_metadata::RuntimeMetadata::V14(runtime) = &mut metadata.1 else {
            unreachable!("V14 storage metadata")
        };
        let storage = runtime.pallets[0].storage.as_mut().unwrap();
        let mut empty = storage.entries[0].clone();
        empty.name = "OtherAccounts".into();
        storage.entries.push(empty);
        let upgraded = shukuzo_test_support::runtime::metadata_code(
            2,
            1,
            parity_scale_codec::Decode::decode(&mut metadata.encode().as_slice()).unwrap(),
        );
        let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
        let key = [
            frame_decode::storage::encode_storage_key_prefix("Generated", "Accounts").as_slice(),
            &[3; 32],
        ]
        .concat();
        let chain = crate::store::tests::Signed::bootstrapped(vec![(
            None,
            vec![(well_known_keys::CODE.to_vec(), Some(code)), (key.clone(), Some(7u32.encode()))],
        )]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), if slide { Some(1) } else { None });
        // reason: the open's bootstrap closes on this thread; the execution's catalogue reads
        // count from here.
        crate::probe::tests::clear(crate::probe::Site::CatalogueRead);
        if slide {
            sc_client_api::backend::Backend::pin_block(&*store, chain.headers[0].hash()).unwrap();
        }
        let mut pool = sp_trie::MemoryDB::<BlakeTwo256>::default();
        let mut root = sp_core::H256::zero();
        {
            let mut trie = sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(
                &mut pool, &mut root,
            )
            .build();
            for (key, value) in chain.storage().top {
                let _ = trie.insert(&key, &value).unwrap();
            }
        }
        let parent = &chain.headers[0];
        assert_eq!(root, parent.state_root);
        let mut backend = crate::execution::Backend::received(Arc::clone(&store), parent.number)
            .unwrap()
            .unwrap()
            .position_nodes(&pool)
            .unwrap();
        let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
        // reason: the range's last block records the range, so its pin hooks are set before it.
        let arm = || {
            if !slide {
                return None;
            }
            assert_eq!(
                crate::testing::finality_validated(&store).unwrap(),
                Some(chain.headers[0].number)
            );
            let captured = Arc::clone(&store);
            let hash = chain.headers[0].hash();
            if !unpin_while_recording {
                crate::probe::tests::once_at(
                    "Recording",
                    |site| matches!(site, crate::probe::Site::Recording(Some(_))),
                    move |_| sc_client_api::backend::Backend::unpin_block(&*captured, hash),
                );
                return None;
            }
            let (unpinned, waiting) = std::sync::mpsc::sync_channel(1);
            let waiting = Arc::new(parking_lot::Mutex::new(Some(waiting)));
            let pool = rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap();
            let shared = Arc::clone(&waiting);
            let recording = Arc::clone(&store);
            crate::probe::tests::once(crate::probe::Site::Committing, move || {
                assert!(
                    recording.core().writing.is_locked(),
                    "the recording derives its floor under writing"
                );
                pool.spawn(move || {
                    sc_client_api::backend::Backend::unpin_block(&*captured, hash);
                    unpinned.send(()).unwrap();
                });
                let waiting = shared.lock();
                assert!(
                    waiting
                        .as_ref()
                        .unwrap()
                        .recv_timeout(core::time::Duration::from_millis(200))
                        .is_err(),
                    "an unpin waits for the recording that derived its floor"
                );
            });
            Some(waiting)
        };
        let mut armed = None;
        let mut parent = parent.clone();
        for value in [9u32, 11] {
            let mut changes = vec![(key.clone(), Some(value.encode()))];
            if upgrade && value == 9 {
                changes.push((well_known_keys::CODE.to_vec(), Some(upgraded.clone())));
            }
            let state = backend.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
            let (root, transaction) = state.storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            );
            drop(state);
            let mut header = shukuzo_test_support::history::child(&parent, root);
            if slide && value == 9 {
                header.digest.push(sp_runtime::DigestItem::Consensus(
                    sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                    sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                        sp_consensus_grandpa::ScheduledChange {
                            next_authorities: vec![(
                                sp_core::ed25519::Public::from_raw([2; 32]).into(),
                                1,
                            )],
                            delay: 0,
                        },
                    )
                    .encode(),
                ));
            }
            crate::store::tests::import(
                &store,
                &header,
                changes.clone(),
                Vec::new(),
                NewBlockState::Final,
            )
            .unwrap();
            if value == 11 && !record_each {
                armed = arm();
            }
            run.apply_raw(
                header.hash(),
                sp_state_machine::StorageChanges {
                    main_storage_changes: changes,
                    child_storage_changes: Vec::new(),
                    offchain_storage_changes: Default::default(),
                    transaction,
                    transaction_storage_root: root,
                    transaction_index_changes: Vec::new(),
                },
                StateVersion::V1,
            )
            .unwrap();
            parent = header;
            if record_each {
                run.record().unwrap();
                if restart && value == 9 {
                    drop((run, backend));
                    backend = crate::execution::Backend::stored(&store, 1 << 20)
                        .unwrap()
                        .stored
                        .pop()
                        .unwrap()
                        .restore()
                        .unwrap()
                        .backend()
                        .unwrap();
                    run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
                    assert_eq!(run.starting, chain.headers[0].number);
                    if upgrade {
                        let codes = run.codes(parent.number + 1, CallContext::Onchain).unwrap();
                        assert_eq!(codes.len(), 2);
                        assert_eq!(codes[0].states, parent.number - 1..=parent.number - 1);
                        assert_eq!(
                            codes[0].selection.as_ref().unwrap().code().version().spec_version,
                            1
                        );
                        assert_eq!(codes[1].states, parent.number..=parent.number);
                        assert_eq!(
                            codes[1].selection.as_ref().unwrap().code().version().spec_version,
                            2
                        );
                    }
                }
            }
        }
        if !record_each {
            if let Some(waiting) = armed {
                assert!(
                    !crate::probe::tests::waiting(crate::probe::Site::Committing),
                    "the recording derived its floor"
                );
                waiting
                    .lock()
                    .take()
                    .unwrap()
                    .recv_timeout(core::time::Duration::from_secs(5))
                    .unwrap();
                assert_eq!(
                    store.validated().unwrap(),
                    Some(chain.headers[0].number),
                    "the recording recorded the derivation with the pin"
                );
                store.refresh_validated().unwrap();
            }
            assert!(
                !crate::probe::tests::waiting_named("Recording"),
                "the range's last block recorded it"
            );
            if slide {
                assert_eq!(store.window().start, parent.number);
                assert_eq!(store.validated().unwrap(), Some(parent.number));
            }
        }
        if record_each {
            let captured = store.capture().unwrap();
            let indices = captured
                .records()
                .filter(|crate::testing::RecordEntry { kind, from: _, record }| {
                    matches!(kind, Kind::Storage(Storage::Changes(Entry::Index(_))))
                        && record.range == file::Range::Changes(parent.number..=parent.number)
                })
                .map(|crate::testing::RecordEntry { kind: _, from: _, record }| {
                    record.writes.iter().map(|(_, count)| *count).sum::<u64>()
                })
                .collect::<Vec<_>>();
            assert_ne!(indices, Vec::<u64>::new());
            assert!(indices.iter().all(|count| *count == 0), "index writes: {indices:?}");
        }
        if !slide {
            let entry = Entry::Main(Entry::of(&key).into_owned());
            let state = backend.state_at_current();
            let kind = Kind::Storage(Storage::Snapshot(entry));
            let writing = close::Writing::new(&store).unwrap();
            let produce = |spilled| {
                close::Writer::prepare(
                    &writing,
                    &store.core().published.load_full(),
                    &close::Backing { state: &state, inventory: &run.merkle, flat: None, spilled },
                    &kind,
                    file::Range::Snapshot(parent.number),
                )
                .unwrap()
                .file(None, None)
                .unwrap()
                .unwrap()
                .0
                .file
            };
            assert_eq!(
                produce(Some(&run)),
                produce(None),
                "the execution spill and state produce identical snapshot bytes"
            );
        }
        assert_eq!(run.parent(), parent.number);
        assert!(run.records.is_empty());
        let entry = Entry::Main(Entry::of(&key).into_owned());
        assert!(
            store
                .files(Some(core::slice::from_ref(&entry)), parent.number, parent.number + 1)
                .unwrap()
                .iter()
                .any(|crate::testing::KeptFile { kind, from: _, file: _ }| matches!(
                    kind,
                    Kind::Storage(Storage::Changes(_))
                ))
        );
    }

    /// Records `blob` as the code in force from `number`, as the recording of an executed range
    /// does.
    fn record_code(store: &Arc<crate::Store>, number: u32, blob: &[u8]) {
        let hash = BlakeTwo256::hash(blob).0;
        let code = store.runtimes().code_with(&hash, || Ok(blob), || Ok(None)).unwrap();
        let transaction = store.core().db.begin_write().unwrap();
        let identities = Identities { code: vec![(number, code)], heap_pages: Vec::new() };
        record_identities(store, &transaction, identities).unwrap();
        transaction.commit().unwrap();
    }

    /// The recording of an executed range writes, with each code it records, a row for each
    /// name that code declares otherwise than the one before: none for a name declared alike,
    /// one for a changed name, and the prefix of a removed one retained. A code recorded below
    /// another decides the later code's rows again, adding the one it now differs in and removing
    /// the one it no longer does.
    #[test]
    fn recorded_ranges_write_their_declarations() {
        use crate::code::tests::declared::{envelope, row, rows, runtime, selected};
        let (narrow, wide) = (scale_info::meta_type::<u32>(), scale_info::meta_type::<u64>());
        let first = runtime(
            1,
            "Old",
            &[("Changed", narrow), ("Kept", narrow), ("Later", narrow), ("Removed", narrow)],
        );
        let below = runtime(
            2,
            "Old",
            &[("Changed", wide), ("Kept", narrow), ("Later", wide), ("Removed", narrow)],
        );
        let above = runtime(3, "Old", &[("Changed", narrow), ("Kept", narrow), ("Later", wide)]);
        let (first, below, above) = (first.as_slice(), below.as_slice(), above.as_slice());
        let chain = crate::store::tests::Signed::bootstrapped(vec![(
            None,
            vec![(well_known_keys::CODE.to_vec(), Some(first.to_vec()))],
        )]);
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let imported = chain.headers[0].number;
        record_code(&store, imported + 8, above);
        assert_eq!(
            rows(&store),
            [
                selected(imported, first),
                selected(imported + 8, above),
                row("Changed", imported, Some(("Old", first)), &[]),
                row("Kept", imported, Some(("Old", first)), &[]),
                row("Later", imported, Some(("Old", first)), &[]),
                row("Later", imported + 8, Some(("Old", above)), &[]),
                row("Removed", imported, Some(("Old", first)), &[]),
                row("Removed", imported + 8, None, &["Old"]),
                envelope(imported, first),
            ]
        );
        record_code(&store, imported + 4, below);
        assert_eq!(
            rows(&store),
            [
                selected(imported, first),
                selected(imported + 4, below),
                selected(imported + 8, above),
                row("Changed", imported, Some(("Old", first)), &[]),
                row("Changed", imported + 4, Some(("Old", below)), &[]),
                row("Changed", imported + 8, Some(("Old", above)), &[]),
                row("Kept", imported, Some(("Old", first)), &[]),
                row("Later", imported, Some(("Old", first)), &[]),
                row("Later", imported + 4, Some(("Old", below)), &[]),
                row("Removed", imported, Some(("Old", first)), &[]),
                row("Removed", imported + 8, None, &["Old"]),
                envelope(imported, first),
            ]
        );
    }

    /// A run of states holds the blocks whose running code, and the block a substitute replaces
    /// the stored code from, match its first block's; only that block's hash is looked up. The
    /// substitute is another blob of the stored code's version.
    #[test]
    fn code_runs_look_up_one_hash_each() {
        let runtime =
            |spec, metadata| shukuzo_test_support::runtime::metadata_code(spec, 1, metadata);
        let empty = shukuzo_test_support::runtime::empty_metadata;
        let other =
            shukuzo_test_support::runtime::registry_metadata(scale_info::Registry::new().into());
        let (code, substituted, upgraded) =
            (runtime(1, empty()), runtime(1, other), runtime(2, empty()));
        let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
            None,
            vec![(well_known_keys::CODE.to_vec(), Some(code.clone()))],
        )]);
        // reason: no block of the run ends a file range, whose recording would move its parent.
        chain.blocks_per_file = 2 * crate::store::SEGMENT_BLOCKS;
        let start = chain.headers[0].number;
        let (substitute, upgrade, end) = (start + 3, start + 6, start + 9);
        let fork = sc_consensus_grandpa::AuthoritySetHardFork {
            set_id: 0,
            block: (chain.headers[0].hash(), start),
            authorities: vec![(sp_core::Pair::public(&chain.key), 1)],
            last_finalized: None,
        };
        let mut document: serde_json::Value =
            serde_json::from_slice(&shukuzo_test_support::spec::small(&[fork])).unwrap();
        let blob = format!("0x{}", hex::encode(&substituted));
        document["codeSubstitutes"] = serde_json::json!({ substitute.to_string(): blob });
        let request = crate::chain::Request::new(
            &serde_json::to_vec(&document).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(chain.blocks_per_file),
            None,
        )
        .unwrap()
        .0;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::testing::open(
            directory.path(),
            request,
            Some(crate::pruning::Pruning { states: None, blocks: None }),
            crate::sync::testing::observed,
        );
        chain.bootstrap(&store);
        let mut pool = sp_trie::MemoryDB::<BlakeTwo256>::default();
        let mut root = sp_core::H256::zero();
        {
            let mut trie = sp_trie::TrieDBMutBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(
                &mut pool, &mut root,
            )
            .build();
            for (key, value) in chain.storage().top {
                let _ = trie.insert(&key, &value).unwrap();
            }
        }
        let backend = crate::execution::Backend::received(Arc::clone(&store), start)
            .unwrap()
            .unwrap()
            .position_nodes(&pool)
            .unwrap();
        let mut run = Run::new(Arc::clone(&backend), 1 << 20).unwrap();
        let mut parent = chain.headers[0].clone();
        let mut hashes = vec![parent.hash()];
        for number in start + 1..=end {
            let mut changes = vec![(b"block".to_vec(), Some(number.encode()))];
            if number == upgrade {
                changes.push((well_known_keys::CODE.to_vec(), Some(upgraded.clone())));
            }
            let state = backend.state_at(parent.hash(), TrieCacheContext::Trusted).unwrap();
            let (root, transaction) = state.storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            );
            drop(state);
            let header = shukuzo_test_support::history::child(&parent, root);
            crate::store::tests::import(
                &store,
                &header,
                changes.clone(),
                Vec::new(),
                NewBlockState::Final,
            )
            .unwrap();
            run.apply_raw(
                header.hash(),
                sp_state_machine::StorageChanges {
                    main_storage_changes: changes,
                    child_storage_changes: Vec::new(),
                    offchain_storage_changes: Default::default(),
                    transaction,
                    transaction_storage_root: root,
                    transaction_index_changes: Vec::new(),
                },
                StateVersion::V1,
            )
            .unwrap();
            hashes.push(header.hash());
            parent = header;
        }
        crate::probe::tests::clear(crate::probe::Site::HashByNumber);
        let runs = run.codes(end, CallContext::Offchain).unwrap();
        let looked = crate::probe::tests::counted(crate::probe::Site::HashByNumber);
        let at = |number: u32| (number, hashes[(number - start) as usize]);
        let [code, substituted, upgraded] =
            [code, substituted, upgraded].map(|blob| sp_core::blake2_256(&blob));
        assert_eq!(
            runs.iter()
                .map(|crate::code::Run { states, selection }| {
                    let selection = selection.as_ref().unwrap();
                    (
                        states.clone(),
                        selection.at(),
                        selection.code().hash(),
                        selection.substitute(),
                    )
                })
                .collect::<Vec<_>>(),
            [
                (start..=substitute - 1, at(start), code, None),
                (substitute..=upgrade - 1, at(substitute), substituted, Some(substitute)),
                (upgrade..=end, at(upgrade), upgraded, None),
            ]
        );
        assert_eq!(looked, 3, "one hash for each run");
    }
}
