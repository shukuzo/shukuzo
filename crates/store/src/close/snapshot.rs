use crate::close::{SNAPSHOT_FILES, SNAPSHOT_MULTIPLE};
use crate::file::{Kind, Storage};
use crate::state::FlatStorage;
use crate::{BlockTrie, StoreError, file};
use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::{Entry, Key};

use core::ops::Bound;
use sp_storage::ChildInfo;
use std::collections::{BTreeMap, BTreeSet};

/// Logical rows per block of one file: storage writes, extrinsics or index occurrences, but no
/// vector element after a value's first and no empty-body marker.
pub(crate) type Counts = BTreeMap<u32, u32>;

/// The longest prefix a main entry is named by.
const PREFIX_BYTES: usize = 32;

/// A region this closing streamed: its domain, logical counts and Index run source.
pub(crate) struct Current {
    pub range: file::Range,
    pub blocks: Counts,
    pub runs: Option<std::sync::Arc<crate::import::index::Runs>>,
}

/// Reads the captured boundary state in native key order, one owned raw row at a time.
pub(crate) fn rows<'input>(
    state: &'input BlockTrie<FlatStorage>,
    entry: &'input Entry,
    number: u32,
    allowance: usize,
) -> Result<Box<dyn Iterator<Item = Result<file::raw::Row, StoreError>> + 'input>, StoreError> {
    let (child, prefix): (_, &[u8]) = match entry {
        Entry::Main(Key::Prefix(prefix)) => (None, prefix),
        Entry::Main(Key::Short(key)) => (None, key),
        Entry::Main(Key::ChildRoots) => {
            (None, sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        }
        Entry::Child(key) => (Some(ChildInfo::new_default(key)), &[]),
        Entry::Extrinsics | Entry::Index(_) => {
            unreachable!("the caller closes snapshots of storage entries only")
        }
    };
    let mut successor = [0; PREFIX_BYTES];
    let upper = match entry {
        Entry::Main(Key::Short(_)) => Bound::Included(prefix),
        Entry::Main(Key::Prefix(_) | Key::ChildRoots) => {
            let held = &mut successor;
            let upper = crate::state::prefix_end(prefix, move |bytes| {
                let target = held.get_mut(..bytes.len()).expect("a prefix is at most 32 bytes");
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the target has exactly the source length"
                )]
                target.copy_from_slice(bytes);
                target
            });
            match upper {
                Some(upper) => Bound::Excluded(&*upper),
                None => Bound::Unbounded,
            }
        }
        Entry::Child(_) => Bound::Unbounded,
        Entry::Extrinsics | Entry::Index(_) => unreachable!("flat snapshot entry"),
    };
    let rows = match &child {
        Some(child) => {
            state.flat().owned_rows(Some(child), &(Bound::Unbounded, Bound::Unbounded))?
        }
        None => state.flat().owned_rows(None, &(Bound::Included(prefix), upper))?,
    };
    Ok(Box::new(rows.map(move |row| stored(row, number, allowance))))
}

/// A flat row of a snapshot as the file row of `number` it writes.
fn stored(
    row: crate::state::StoragePair,
    number: u32,
    allowance: usize,
) -> Result<file::raw::Row, StoreError> {
    let (key, value) = row?;
    file::raw::storage(&key, number, Some(value.as_slice()), allowance)
}

pub(crate) fn trie_rows<
    'input,
    B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>
        + sp_state_machine::backend::AsTrieBackend<sp_runtime::traits::BlakeTwo256>,
>(
    state: &'input B,
    entry: &'input Entry,
    number: u32,
    allowance: usize,
) -> Result<Box<dyn Iterator<Item = Result<file::raw::Row, StoreError>> + 'input>, StoreError> {
    let (child, prefix) = match entry {
        Entry::Main(key) => (None, key.bytes()),
        Entry::Child(child) => (Some(ChildInfo::new_default(child)), &[][..]),
        Entry::Extrinsics | Entry::Index(_) => {
            unreachable!("the caller closes trie snapshots of storage entries only")
        }
    };
    let mut rows = crate::execution::trie::rows(state, child, prefix)?;
    Ok(Box::new(core::iter::from_fn(move || {
        loop {
            let crate::nodes::stored::StoredRow { key, value } = match rows.next()? {
                Ok(row) => row,
                Err(error) => return Some(Err(error)),
            };
            if matches!(entry, Entry::Main(wanted) if Entry::of(&key) != *wanted) {
                continue;
            }
            let value = Some(value.as_slice());
            return Some(file::raw::storage(&key, number, value, allowance));
        }
    })))
}

/// The logical writes of `entry` that one file's record declares.
fn logical(record: &file::Record, entry: &Entry) -> u128 {
    #[expect(
        clippy::disallowed_methods,
        reason = "LogicalWrites omits entries whose file contains zero logical writes."
    )]
    record.writes.iter().find(|(held, _)| held == entry).map_or(0, |(_, count)| u128::from(*count))
}

/// Logical writes and changes files intersecting the interval after the base snapshot.
fn rows_after(
    chain: &sp_core::H256,
    files: &crate::store::Catalogue,
    kind: &Kind,
    entry: &Entry,
    since: u32,
    end: u32,
) -> Result<(u128, usize), StoreError> {
    if since >= end {
        return Ok((0, 0));
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "without an earlier file, every relevant file begins after the snapshot"
    )]
    let first = files
        .range((kind.clone(), 0)..=(kind.clone(), since))
        .next_back()
        .map_or(since, |(key, _)| key.1);
    let (mut rows, mut count) = (0, 0);
    for (_, kept) in files.range((kind.clone(), first)..=(kind.clone(), end)) {
        let record = kept.record();
        // reason: a range merge's outputs count through `current`, and its segments count nowhere.
        if matches!(record.range, file::Range::Segment(_)) {
            continue;
        }
        let blocks = record.range.blocks();
        if *blocks.end() <= since || *blocks.start() > end {
            continue;
        }
        count += 1;
        if *blocks.start() > since && *blocks.end() <= end {
            rows += logical(record, entry);
        } else {
            rows += kept_rows(kept, chain, kind, since, end)?;
        }
    }
    Ok((rows, count))
}

/// Logical writes of one kept file's blocks after `since` through `end`, read from the file.
fn kept_rows(
    kept: &crate::pin::Kept,
    chain: &sp_core::H256,
    kind: &Kind,
    since: u32,
    end: u32,
) -> Result<u128, StoreError> {
    let mut rows = 0;
    let pin = kept.held(chain, kind);
    let mut reader = pin.raw(pin.read_bytes()?)?;
    reader.logical_counts(|block, count| {
        if since < block && block <= end {
            rows += u128::from(count);
        }
        Ok(())
    })?;
    Ok(rows)
}

/// The latest kept snapshot of an entry, which a merged snapshot starts from.
#[derive(Clone, Copy)]
pub(crate) struct Previous<'kept> {
    /// The block the snapshot is at.
    pub block: u32,
    /// The kept file holding the snapshot.
    pub kept: &'kept crate::pin::Kept,
}

/// What a merged snapshot is written with.
#[derive(Clone, Copy)]
pub(crate) struct Merging<'merging> {
    /// The closing's writer, whose scratch the merged runs spill to.
    pub writing: &'merging crate::close::Writing<'merging>,
    /// The catalogue holding the changes files after the previous snapshot.
    pub files: &'merging crate::store::Catalogue,
    /// The lease holding the closing's files.
    pub lease: &'merging std::sync::Arc<crate::store::Lease>,
}

struct MergedInputs {
    inputs: Vec<crate::import::index::Input>,
    maximum: usize,
    admitted: shukuzo_core::memory::Charge,
}

fn merged_inputs(
    chain: &sp_core::H256,
    files: &crate::store::Catalogue,
    entry: &Entry,
    base: Previous<'_>,
    boundary: u32,
    current: &BTreeMap<(Kind, u32), Current>,
    budget: Option<&std::sync::Arc<shukuzo_core::memory::Budget>>,
) -> Result<MergedInputs, StoreError> {
    let Previous { block: since, kept: previous } = base;
    let snapshot = Kind::Storage(Storage::Snapshot(entry.clone()));
    let mut maximum = 0;
    let mut admitted = crate::import::charge(budget, 0)?;
    let mut inputs = Vec::new();
    admitted.reserve(&mut inputs, 1)?;
    let (input, bytes) = crate::import::index::Cursor::new(
        previous.held(chain, &snapshot).owned(),
        since..=since,
        budget,
    )?;
    maximum = maximum.max(bytes);
    inputs.push(crate::import::index::Input::File { cursor: input, change: false });
    let changes = Kind::Storage(Storage::Changes(entry.clone()));
    let blocks = since + 1..=boundary;
    let mut records = Vec::new();
    for ((_, from), kept) in files.range((changes.clone(), 0)..=(changes.clone(), boundary)) {
        let (from, record) = (*from, kept.record());
        let domain = record.range.blocks();
        if *domain.end() > since
            && *domain.start() <= boundary
            && !current.contains_key(&(changes.clone(), from))
        {
            admitted.reserve(&mut records, 1)?;
            let (opened, opened_bytes) = crate::import::index::Cursor::new(
                kept.held(chain, &changes).owned(),
                blocks.clone(),
                budget,
            )?;
            maximum = maximum.max(opened_bytes);
            records
                .push((from, crate::import::index::Input::File { cursor: opened, change: true }));
        }
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the lower key holds block 0 and the upper key the boundary, so it is not the greater"
    )]
    let written = current.range((changes.clone(), 0)..=(changes.clone(), boundary));
    for ((_kind, from), file) in written {
        let domain = file.range.blocks();
        if *domain.end() > since && *domain.start() <= boundary {
            // reason: each caller's current Index changes file carries the run source its writer
            // replayed.
            let runs = file.runs.as_ref().expect("written Index changes run source");
            maximum = maximum.max(runs.maximum());
            admitted.reserve(&mut records, 1)?;
            records.push((
                *from,
                crate::import::index::Input::Runs {
                    source: std::sync::Arc::clone(runs),
                    blocks: blocks.clone(),
                },
            ));
        }
    }
    records.sort_unstable_by_key(|(from, _)| *from);
    admitted.reserve(&mut inputs, records.len())?;
    inputs.extend(records.into_iter().map(|(_, record)| record));
    Ok(MergedInputs { inputs, maximum, admitted })
}

pub(crate) fn merged(
    merging: &Merging<'_>,
    entry: &Entry,
    previous: Previous<'_>,
    boundary: u32,
    current: &BTreeMap<(Kind, u32), Current>,
    excluded: std::sync::Arc<(BTreeSet<Entry>, shukuzo_core::memory::Charge)>,
    budget: Option<&std::sync::Arc<shukuzo_core::memory::Budget>>,
) -> Result<crate::import::index::Snapshot, StoreError> {
    let Merging { writing, files, lease } = *merging;
    let MergedInputs { inputs, maximum, admitted } =
        merged_inputs(&writing.chain, files, entry, previous, boundary, current, budget)?;
    crate::import::index::Snapshot::merged(
        writing.scratch()?,
        boundary,
        budget,
        std::sync::Arc::clone(lease),
        inputs,
        maximum,
        excluded,
        admitted,
    )
}

fn membership(
    rows: impl Iterator<Item = Result<crate::import::index::IndexedRow, StoreError>>,
) -> Result<usize, StoreError> {
    let mut current: Option<crate::import::index::IndexedRow> = None;
    let mut members = 0;
    for row in rows {
        let row = row?;
        if let Some(previous) = &current
            && previous.row.key() != row.row.key()
        {
            members += usize::from(previous.membership);
        }
        current = Some(row);
    }
    Ok(members + usize::from(current.is_some_and(|row| row.membership)))
}

pub(crate) fn live_members(snapshot: &crate::import::index::Snapshot) -> Result<usize, StoreError> {
    membership(snapshot.indexed_rows(
        snapshot.maximum(),
        None,
        crate::import::index::snapshot::Removals::Included,
    )?)
}

/// The live members of the snapshot `derived`, as the index trigger counts them.
pub(crate) fn exact(
    derived: Result<crate::import::index::Snapshot, StoreError>,
) -> Result<u128, StoreError> {
    let Ok(members) = u128::try_from(live_members(&derived?)?) else {
        return Err(StoreError::CountOverflow);
    };
    Ok(members)
}

/// Where the snapshot rule reads an entry's live count at the closing's end.
pub(crate) enum Live<'counts> {
    /// An execution run's counts.
    Counted(&'counts BTreeMap<Entry, u64>),
    /// The state database's counts after the closing range, which its close applied.
    Applied(&'counts crate::store::view::View),
}

/// The logical writes of the files this closing wrote that intersect the interval after `since`,
/// with their number.
fn written_rows(
    current: &BTreeMap<(Kind, u32), Current>,
    changes: Kind,
    since: u32,
    boundary: u32,
) -> (u128, usize) {
    let mut written = 0;
    let mut files = 0;
    #[expect(
        clippy::disallowed_methods,
        reason = "the lower key holds block 0 and the upper key the boundary, so it is not the greater"
    )]
    let written_files = current.range((changes.clone(), 0)..=(changes, boundary));
    for (_, file) in written_files {
        let file_blocks = file.range.blocks();
        if *file_blocks.end() <= since || *file_blocks.start() > boundary {
            continue;
        }
        files += 1;
        if *file_blocks.start() > since && *file_blocks.end() <= boundary {
            written += file.blocks.values().map(|count| u128::from(*count)).sum::<u128>();
            continue;
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "the latest snapshot is selected at or below the boundary, so since is not above it"
        )]
        let later = file.blocks.range((Bound::Excluded(since), Bound::Included(boundary)));
        written += later.map(|(_, count)| u128::from(*count)).sum::<u128>();
    }
    (written, files)
}

/// The live keys `entry` holds at the closing's end.
fn live_count(live: &Live<'_>, entry: &Entry) -> Result<u64, StoreError> {
    let encoded = entry.encode();
    #[expect(
        clippy::disallowed_methods,
        reason = "counts::changed removes zero counts, so an entry without one holds no live key."
    )]
    let count = match live {
        Live::Counted(counts) => counts.get(entry).copied().unwrap_or(0),
        Live::Applied(view) => view
            .read
            .open_table(crate::store::counts::LIVE)?
            .get(encoded.as_slice())?
            .map_or(0, |count| count.value()),
    };
    Ok(count)
}

/// The chain a snapshot selection reads for.
#[derive(Clone, Copy)]
pub(crate) struct Selecting {
    /// The genesis hash of the chain.
    pub chain: sp_core::H256,
    /// The blocks of one file of the chain.
    pub blocks_per_file: u32,
}

/// An entry's latest kept snapshot at or below `boundary`, and whether its next snapshot is due
/// there: the floor `starts` names for it has no snapshot yet, or it has none at all.
fn latest<'published>(
    settings: &Selecting,
    published: &'published crate::store::Published,
    entry: &Entry,
    starts: &BTreeMap<Entry, u32>,
    boundary: u32,
) -> (Option<Previous<'published>>, bool) {
    let blocks_per_file = settings.blocks_per_file;
    // reason: a snapshot below the base of the closing's interval misses the changes of the
    // blocks validation has not joined between them.
    let latest = crate::state::kept::source(published, &published.catalogue, entry, boundary, None)
        .snapshot()
        .map(|crate::import::history::point::Catalogued { key, held }| Previous {
            block: key.1,
            kept: held,
        });
    let floor = match entry {
        Entry::Index(_) => starts
            .get(entry)
            .and_then(|start| start.checked_sub(1))
            .map(|start| start / blocks_per_file * blocks_per_file + (blocks_per_file - 1)),
        Entry::Main(_) | Entry::Child(_) => starts.get(entry).copied(),
        Entry::Extrinsics => None,
    };
    let due = match floor {
        Some(floor) => floor <= boundary && latest.is_none_or(|last| last.block < floor),
        None => latest.is_none(),
    };
    (latest, due)
}

/// The logical writes of `entry` after `since` through `boundary`, in the catalogue's files and
/// in this closing's `current` ones, and whether so many files hold them that a snapshot is due
/// whatever their number.
fn changed(
    settings: &Selecting,
    files: &crate::store::Catalogue,
    current: &BTreeMap<(Kind, u32), Current>,
    entry: &Entry,
    since: u32,
    boundary: u32,
) -> Result<(u128, bool), StoreError> {
    let changes = Kind::Storage(Storage::Changes(entry.clone()));
    let (kept, kept_files) = rows_after(&settings.chain, files, &changes, entry, since, boundary)?;
    let (written, written_files) = written_rows(current, changes, since, boundary);
    Ok((kept + written, kept_files + written_files >= SNAPSHOT_FILES))
}

/// The storage entries of `entries` whose snapshot closing writes at `closing`'s end, against
/// each entry's latest snapshot in `published`'s catalogue within the closing's interval. The
/// first history point selects every entry, whatever snapshot of an earlier point a peer
/// supplied, and `starts` names the points where a new kept interval needs a snapshot. Otherwise
/// the trigger compares the writes since the latest snapshot, read from native file metadata and
/// from `current`, this closing's changes files with the per-block counts their writers
/// returned, with the entry's live count at the boundary.
pub(crate) fn select_storage<'entries>(
    settings: &Selecting,
    published: &crate::store::Published,
    live: &Live<'_>,
    entries: impl IntoIterator<Item = &'entries Entry>,
    starts: &BTreeMap<Entry, u32>,
    current: &BTreeMap<(Kind, u32), Current>,
    closing: &file::Range,
) -> Result<Vec<Entry>, StoreError> {
    let first = matches!(closing, file::Range::Snapshot(_));
    let boundary = *closing.blocks().end();
    let mut selected = Vec::new();
    for entry in entries {
        let (latest, due) = latest(settings, published, entry, starts, boundary);
        if first || due {
            selected.push(entry.clone());
            continue;
        }
        let Some(Previous { block: since, kept: _ }) = latest else { continue };
        let (written, many_files) =
            changed(settings, &published.catalogue, current, entry, since, boundary)?;
        let live = live_count(live, entry)?;
        if many_files || written > u128::from(SNAPSHOT_MULTIPLE) * u128::from(live) {
            selected.push(entry.clone());
        }
    }
    Ok(selected)
}

/// The snapshot of the index `entry` closing writes at `closing`'s end, when its rule selects one,
/// as [`select_storage`] decides for a storage entry but against the index's members. `decide`
/// selects the declaration mode from the latest snapshot, `exact` counts the members the mode's
/// snapshot keeps and `snapshot` derives the rows written, only where the floor requires them or
/// the trigger can fire.
#[expect(
    clippy::too_many_arguments,
    reason = "Closing supplies its entry, starts, newly written files and independent decision, count and derivation operations."
)]
pub(crate) fn select_index<'published, D>(
    settings: &Selecting,
    published: &'published crate::store::Published,
    entry: &Entry,
    starts: &BTreeMap<Entry, u32>,
    current: &BTreeMap<(Kind, u32), Current>,
    closing: &file::Range,
    mut decide: impl FnMut(Option<Previous<'published>>) -> Result<Option<D>, StoreError>,
    mut exact: impl FnMut(&D) -> Result<u128, StoreError>,
    mut snapshot: impl FnMut(D) -> Result<crate::import::index::Snapshot, StoreError>,
) -> Result<Option<crate::import::index::Snapshot>, StoreError> {
    let first = matches!(closing, file::Range::Snapshot(_));
    let boundary = *closing.blocks().end();
    let (latest, due) = latest(settings, published, entry, starts, boundary);
    if first || due {
        let previous = if first { None } else { latest };
        let Some(decision) = decide(previous)? else { return Ok(None) };
        return snapshot(decision).map(Some);
    }
    let Some(Previous { block: since, kept: previous }) = latest else { return Ok(None) };
    let (written, many_files) =
        changed(settings, &published.catalogue, current, entry, since, boundary)?;
    let previous_members = logical(previous.record(), entry);
    // Each change removes at most one member.
    let least = previous_members.saturating_sub(written);
    if !many_files && written <= u128::from(SNAPSHOT_MULTIPLE) * least {
        return Ok(None);
    }
    let Some(decision) = decide(latest)? else { return Ok(None) };
    let members = exact(&decision)?;
    if many_files || written > u128::from(SNAPSHOT_MULTIPLE) * members {
        return snapshot(decision).map(Some);
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use crate::StoreError;
    use crate::close::SNAPSHOT_FILES;
    use crate::close::snapshot::{Counts, Current, Live, Previous, Selecting};
    use crate::file::{Kind, LogicalWrites, Range, Storage};
    use crate::state::{CHILDREN, STATE};
    use crate::store::{RESUME, tests::open};
    use parity_scale_codec::Encode as _;
    use shukuzo_core::merkle::{Entry, StorageBytes};
    use sp_storage::ChildInfo;
    use std::collections::{BTreeMap, BTreeSet};

    /// The entries one closing selects of `entries`: each storage entry through
    /// `select_storage`, and each index entry through `select_index`, whose snapshot `emit` takes.
    #[expect(
        clippy::too_many_arguments,
        reason = "the tests drive both selections with every operation an index's takes"
    )]
    fn select<'entries, 'published, D>(
        settings: &Selecting,
        published: &'published crate::store::Published,
        live: &Live<'_>,
        entries: impl IntoIterator<Item = &'entries Entry>,
        starts: &BTreeMap<Entry, u32>,
        current: &BTreeMap<(Kind, u32), Current>,
        closing: &Range,
        mut decide: impl FnMut(&Entry, Option<Previous<'published>>) -> Result<Option<D>, StoreError>,
        mut exact: impl FnMut(&Entry, &D) -> Result<u128, StoreError>,
        mut snapshot: impl FnMut(&Entry, D) -> Result<crate::import::index::Snapshot, StoreError>,
        mut emit: impl FnMut(&Entry, crate::import::index::Snapshot) -> Result<(), StoreError>,
    ) -> Result<Vec<Entry>, StoreError> {
        let mut selected = Vec::new();
        for entry in entries {
            if matches!(entry, Entry::Extrinsics) {
                continue;
            }
            if !matches!(entry, Entry::Index(_)) {
                selected.extend(super::select_storage(
                    settings,
                    published,
                    live,
                    [entry],
                    starts,
                    current,
                    closing,
                )?);
                continue;
            }
            let derived = super::select_index(
                settings,
                published,
                entry,
                starts,
                current,
                closing,
                |previous| decide(entry, previous),
                |decision| exact(entry, decision),
                |decision| snapshot(entry, decision),
            )?;
            if let Some(derived) = derived {
                emit(entry, derived)?;
                selected.push(entry.clone());
            }
        }
        Ok(selected)
    }

    #[test]
    fn exact_membership_keeps_owned_rows() {
        let rows = [(1, true), (1, false), (2, true)].map(|(key, present)| {
            crate::import::index::IndexedRow {
                row: crate::file::raw::storage(
                    &[key; 37],
                    1,
                    if present { Some(StorageBytes::inline(&[])) } else { None },
                    crate::file::READ_BYTES,
                )
                .unwrap(),
                membership: present,
            }
        });
        let (members, allocated) = crate::tests::allocated_bytes(|| {
            crate::close::snapshot::membership(rows.into_iter().map(Ok))
        });
        assert_eq!(members.unwrap(), 1);
        assert_eq!(allocated, 0);
    }

    /// A native file of `entry` over `range` written into the store's directory, with its record.
    fn written(
        store: &crate::Store,
        entry: &Entry,
        range: Range,
        rows: &[u32],
    ) -> (Kind, crate::file::Record) {
        let storage = match range {
            Range::Snapshot(_) => Storage::Snapshot(entry.clone()),
            Range::Changes(_) | Range::Segment(_) => Storage::Changes(entry.clone()),
        };
        let kind = Kind::Storage(storage);
        let (key, value) = if matches!(entry, Entry::Index(_)) {
            (
                (b"account".to_vec(), Entry::Main(Entry::of(&[7; 32]).into_owned()), vec![0_u8])
                    .encode(),
                &[][..],
            )
        } else {
            (b"key".to_vec(), b"value".as_slice())
        };
        let native = rows
            .iter()
            .map(|block| {
                crate::file::raw::storage(
                    &key,
                    *block,
                    Some(StorageBytes::inline(value)),
                    crate::file::READ_BYTES,
                )
                .unwrap()
            })
            .collect();
        let mut record = crate::close::tests::native_record(store, &kind, range, native);
        record.writes = LogicalWrites::new(if rows.is_empty() {
            Vec::new()
        } else {
            vec![(entry.clone(), rows.len() as u64)]
        })
        .unwrap();
        store.core().checked.lock().insert(&record.file.hash(), None);
        (kind, record)
    }

    fn install(store: &crate::Store, entry: &Entry, range: Range, rows: &[u32]) {
        let from = *range.blocks().start();
        let (kind, record) = written(store, entry, range, rows);
        store.core().checked.lock().insert(&record.file.hash(), None);
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let key = (kind, from);
            publication.insert(store.core(), &key, &record).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key, record)
                .unwrap();
        }
        store.commit_flushed(write, publication).unwrap();
    }

    /// Names `block` the closing range's end, applied with `entry`'s `live` count, as the
    /// range's close applies it before the snapshot rule reads it.
    fn boundary(store: &crate::Store, entry: &Entry, block: u32, live: u64) {
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(RESUME).unwrap().insert(0, (block, [0; 32])).unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        crate::store::tests::stated(store, |write| {
            let _ = write
                .open_table(crate::store::counts::LIVE)
                .unwrap()
                .insert(entry.encode().as_slice(), live)
                .unwrap();
            crate::store::tests::applied(write, block);
        });
    }

    fn current(
        store: &crate::Store,
        entry: &Entry,
        from: u32,
        rows: &[u32],
    ) -> BTreeMap<(Kind, u32), Current> {
        let end = rows.last().copied().unwrap_or(from);
        let (kind, record) = written(store, entry, Range::Changes(from..=end), rows);
        let mut blocks = Counts::new();
        for block in rows {
            *blocks.entry(*block).or_default() += 1;
        }
        BTreeMap::from([((kind, from), Current { range: record.range, blocks, runs: None })])
    }

    #[test]
    fn index_closing_uses_its_sources_at_snapshot_threshold() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let entry =
            Entry::Index(scale_info::Path { segments: vec!["generated".into(), "Account".into()] });
        let members: Vec<_> = (0..5_u8)
            .map(|key| {
                (b"account".to_vec(), Entry::Main(Entry::of(&[7; 32]).into_owned()), vec![key])
                    .encode()
            })
            .collect();
        let point: Vec<_> = members
            .iter()
            .map(|member| crate::import::Row {
                key: member.clone(),
                block: 4095,
                value: Some(StorageBytes::inline(Vec::new())),
            })
            .collect();
        let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
        let mut output = tempfile::NamedTempFile::new().unwrap();
        let (claim, counts) = crate::close::write(
            &store,
            &store.state().unwrap(),
            crate::close::Region {
                kind: &kind,
                rows: Some(&crate::import::index::Rows::Slice(&point)),
            },
            Range::Snapshot(4095),
            output.as_file_mut(),
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(counts, Counts::from([(4095, 5)]));
        let _ =
            std::fs::copy(output.path(), store.core().directory.join(claim.file.name())).unwrap();
        store.core().checked.lock().insert(&claim.file.hash(), None);
        let write = store.core().db.begin_write().unwrap();
        let mut publication = store.core().facts();
        {
            let key = (kind.clone(), 4095);
            let record = crate::file::Record {
                file: claim.file,
                range: Range::Snapshot(4095),
                crc: claim.footer_crc,
                writes: LogicalWrites::new(vec![(entry.clone(), 5)]).unwrap(),
            };
            publication.insert(store.core(), &key, &record).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key, record)
                .unwrap();
        }
        store.commit_flushed(write, publication).unwrap();
        boundary(&store, &entry, 8191, 0);
        let point: Vec<_> = members
            .into_iter()
            .map(|member| crate::import::Row {
                key: member,
                block: 8191,
                value: Some(StorageBytes::inline(Vec::new())),
            })
            .collect();
        let entries = BTreeSet::from([entry.clone()]);
        assert_eq!(
            select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &entries,
                &BTreeMap::new(),
                &current(&store, &entry, 4096, &[4096]),
                &Range::Changes(4096..=8191),
                |_, _| Ok(Some(())),
                |_, _| Ok(5),
                |_, _| -> Result<_, StoreError> { panic!("derived an untriggerable snapshot") },
                |_, _| panic!("wrote an untriggerable snapshot"),
            )
            .unwrap(),
            []
        );
        for (writes, expected) in [(20, false), (21, true)] {
            let mut written = Vec::new();
            let mut constructed = 0;
            let rows: Vec<_> = (4096..4096 + writes).collect();
            let selected = select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &entries,
                &BTreeMap::new(),
                &current(&store, &entry, 4096, &rows),
                &Range::Changes(4096..=8191),
                |_, _| Ok(Some(())),
                |_, _| Ok(5),
                |_, _| {
                    constructed += 1;
                    crate::import::index::Snapshot::from_rows(
                        &store,
                        8191,
                        &point,
                        &crate::store::tests::budget(),
                    )
                },
                |entry, rows| {
                    let rows =
                        crate::import::index::Rows::Snapshot { snapshot: &rows, active: None }
                            .native(crate::file::READ_BYTES)?
                            .map(|row| {
                                let row = row?;
                                assert_eq!(row.payload(), [1, 0, 0, 0, 0]);
                                Ok(crate::import::Row {
                                    key: row.key().to_vec(),
                                    block: row.block,
                                    value: Some(StorageBytes::inline(Vec::new())),
                                })
                            })
                            .collect::<Result<Vec<crate::import::Row>, StoreError>>()?;
                    written.push((entry.clone(), rows));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(selected.contains(&entry), expected);
            assert_eq!(written == [(entry.clone(), point.clone())], expected);
            assert_eq!(constructed, usize::from(expected));
        }
        assert_eq!(
            select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &entries,
                &BTreeMap::new(),
                &current(&store, &entry, 4096, &(4096..4117).collect::<Vec<_>>()),
                &Range::Changes(4096..=8191),
                |_, _| Ok(None::<()>),
                |_, _| Ok(5),
                |_, _| panic!("unexpected snapshot"),
                |_, _| Ok(()),
            )
            .unwrap(),
            []
        );
    }

    #[test]
    fn snapshot_counts_rows_after_an_interior_point() {
        let directory = shukuzo_test_utils::directory::scratch();
        // reason: the counted changes span one file range of 4,096 blocks.
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            4096,
        );
        let entry = Entry::Main(Entry::of(b"a").into_owned());
        install(&store, &entry, Range::Snapshot(6143), &[6143]);
        install(&store, &entry, Range::Changes(4096..=8191), &[4096, 4400, 4800, 6143, 6400]);
        boundary(&store, &entry, 12287, 1);
        // A later live table value must not change the threshold of the view the close read.
        let view = std::sync::Arc::clone(&store.core().published.load().published.view);
        crate::store::tests::stated(&store, |write| {
            let _ = write
                .open_table(crate::store::counts::LIVE)
                .unwrap()
                .insert(entry.encode().as_slice(), 99)
                .unwrap();
            let _ = write
                .open_table(STATE)
                .unwrap()
                .insert(
                    b"a".as_slice(),
                    crate::state::flat::Row::at(Some(StorageBytes::inline(b"value".as_slice())), 0),
                )
                .unwrap();
        });
        for (rows, expected) in
            [(&[8192, 8193, 12286][..], false), (&[8192, 8193, 12286, 12287][..], true)]
        {
            let selected = select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&view),
                &BTreeSet::from([entry.clone()]),
                &BTreeMap::new(),
                &current(&store, &entry, 8192, rows),
                &Range::Changes(8192..=12287),
                |_, _| Ok(Some(())),
                |_, _| Ok(5),
                |_, _| panic!("unexpected snapshot"),
                |_, _| Ok(()),
            )
            .unwrap();
            assert_eq!(selected.contains(&entry), expected);
        }
        let absent = Entry::Main(Entry::of(b"absent").into_owned());
        assert_eq!(
            select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &BTreeSet::from([absent.clone()]),
                &BTreeMap::from([(absent.clone(), u32::MAX)]),
                &BTreeMap::new(),
                &Range::Changes(u32::MAX..=u32::MAX),
                |_, _| Ok(Some(())),
                |_, _| Ok(5),
                |_, _| panic!("unexpected snapshot"),
                |_, _| Ok(()),
            )
            .unwrap(),
            [absent]
        );
    }

    /// A file this closing wrote that begins at the latest snapshot counts only its later blocks,
    /// from the per-block counts its writer returned.
    #[test]
    fn snapshot_counts_a_written_file_after_its_first_block() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let entry = Entry::Main(Entry::of(b"a").into_owned());
        install(&store, &entry, Range::Snapshot(4096), &[4096]);
        boundary(&store, &entry, 8191, 1);
        for (last, expected) in [(4100, false), (4101, true)] {
            let selected = select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &BTreeSet::from([entry.clone()]),
                &BTreeMap::new(),
                &current(&store, &entry, 4096, &(4096..=last).collect::<Vec<_>>()),
                &Range::Changes(4097..=8191),
                |_, _| Ok(Some(())),
                |_, _| Ok(5),
                |_, _| panic!("unexpected snapshot"),
                |_, _| Ok(()),
            )
            .unwrap();
            assert_eq!(selected.contains(&entry), expected, "{last}");
        }
    }

    #[test]
    fn snapshot_file_trigger_counts_empty_index_files() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let storage = Entry::Main(Entry::of(b"a").into_owned());
        let index =
            Entry::Index(scale_info::Path { segments: vec!["generated".into(), "Account".into()] });
        install(&store, &storage, Range::Snapshot(0), &[0]);
        install(&store, &index, Range::Snapshot(0), &[]);
        for number in 1..SNAPSHOT_FILES as u32 {
            install(&store, &storage, Range::Changes(number..=number), &[number]);
            install(&store, &index, Range::Changes(number..=number), &[]);
        }
        let end = SNAPSHOT_FILES as u32;
        boundary(&store, &storage, end, 100_000);
        let entries = BTreeSet::from([storage.clone(), index.clone(), Entry::Extrinsics]);
        assert_eq!(
            select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &entries,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &Range::Changes(end..=end),
                |_, _| Ok(Some(())),
                |_, _| Ok(0),
                |_, _| -> Result<_, StoreError> { panic!("derived below file threshold") },
                |_, _| panic!("wrote below file threshold"),
            )
            .unwrap(),
            []
        );
        let mut current = current(&store, &storage, end, &[end]);
        current.extend(self::current(&store, &index, end, &[]));
        let mut emitted = Vec::new();
        let selected = select(
            &Selecting {
                chain: store.chain().genesis_hash(),
                blocks_per_file: store.chain().blocks_per_file(),
            },
            &store.core().published.load().published,
            &Live::Applied(&store.core().published.load().published.view),
            &entries,
            &BTreeMap::new(),
            &current,
            &Range::Changes(end..=end),
            |_, _| Ok(Some(())),
            |_, _| Ok(0),
            |entry, _| {
                assert_eq!(entry, &index);
                crate::import::index::Snapshot::from_rows(
                    &store,
                    end,
                    &[],
                    &crate::store::tests::budget(),
                )
            },
            |entry, rows| {
                assert_eq!(
                    crate::import::index::Rows::Snapshot { snapshot: &rows, active: None }
                        .native(crate::file::READ_BYTES)?
                        .count(),
                    0
                );
                emitted.push(entry.clone());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(selected, [storage, index.clone()]);
        assert_eq!(emitted, [index]);
        assert!(!selected.contains(&Entry::Extrinsics));
    }

    #[test]
    fn snapshot_counts_child_keyspace_exactly() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let child = ChildInfo::new_default(b"a");
        let neighbour = ChildInfo::new_default(b"ab").prefixed_storage_key();
        let namespace = child.prefixed_storage_key();
        let entry = Entry::Child(child.storage_key().into());
        let merkle = crate::store::tests::stated(&store, |write| {
            let _ = write
                .open_table(CHILDREN)
                .unwrap()
                .insert(
                    (namespace.as_slice(), b"key".as_slice()),
                    crate::state::flat::Row::at(Some(StorageBytes::inline(b"value".as_slice())), 0),
                )
                .unwrap();
            for key in 0u8..10 {
                let _ = write
                    .open_table(CHILDREN)
                    .unwrap()
                    .insert(
                        (neighbour.as_slice(), [key].as_slice()),
                        crate::state::flat::Row::at(
                            Some(StorageBytes::inline(b"value".as_slice())),
                            0,
                        ),
                    )
                    .unwrap();
            }
            for (namespace, rows) in [
                (namespace.as_slice(), vec![(b"key".to_vec(), b"value".to_vec())]),
                (
                    neighbour.as_slice(),
                    (0u8..10).map(|key| (vec![key], b"value".to_vec())).collect(),
                ),
            ] {
                let root = <sp_runtime::traits::BlakeTwo256 as sp_runtime::traits::Hash>::trie_root(
                    rows,
                    sp_storage::StateVersion::V1,
                );
                let _ = write
                    .open_table(STATE)
                    .unwrap()
                    .insert(
                        namespace,
                        crate::state::flat::Row::at(Some(StorageBytes::inline(root.as_bytes())), 0),
                    )
                    .unwrap();
            }
            crate::state::tests::merkle(&write.open_table(STATE).unwrap()).unwrap().0
        });
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(RESUME).unwrap().insert(0, (4095, [0; 32])).unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        crate::store::tests::overlay(&store, merkle);
        let state = crate::store::tests::state(&store).unwrap();
        let rows = crate::close::snapshot::rows(&state, &entry, 4095, 1024)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key(), b"key");
        assert_eq!(rows[0].block, 4095);
        assert_eq!(rows[0].payload(), [1, 5, 0, 0, 0, b'v', b'a', b'l', b'u', b'e']);
        drop(state);
        install(&store, &entry, Range::Snapshot(4095), &[4095]);
        boundary(&store, &entry, 8191, 1);
        boundary(&store, &Entry::Child(b"ab".as_slice().into()), 8191, 10);
        assert_eq!(
            select(
                &Selecting {
                    chain: store.chain().genesis_hash(),
                    blocks_per_file: store.chain().blocks_per_file(),
                },
                &store.core().published.load().published,
                &Live::Applied(&store.core().published.load().published.view),
                &BTreeSet::from([entry.clone()]),
                &BTreeMap::new(),
                &current(&store, &entry, 4096, &[4096, 4097, 4098, 4099, 4100]),
                &Range::Changes(4096..=8191),
                |_, _| Ok(Some(())),
                |_, _| Ok(5),
                |_, _| panic!("unexpected snapshot"),
                |_, _| Ok(()),
            )
            .unwrap(),
            [entry]
        );
    }

    #[test]
    fn snapshot_selection_borrows_unused_logical_counts() {
        for bytes in [1021, 8197] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
            let entry = Entry::Main(Entry::of(b"key").into_owned());
            let (kind, mut record) = written(&store, &entry, Range::Snapshot(4095), &[4095]);
            record.writes = LogicalWrites::new(vec![
                (entry.clone(), 1),
                (Entry::Child(vec![42; bytes].into()), 1),
            ])
            .unwrap();
            let write = store.core().db.begin_write().unwrap();
            let mut publication = store.core().facts();
            let key = (kind, 4095);
            publication.insert(store.core(), &key, &record).unwrap();
            let _ = crate::store::tests::advance(&write, crate::store::FILES)
                .unwrap()
                .insert(key, record)
                .unwrap();
            store.commit_flushed(write, publication).unwrap();
            boundary(&store, &entry, 8191, 1);
            let published = store.core().published.load_full();
            let entries = BTreeSet::from([entry]);
            let starts = BTreeMap::new();
            let current = BTreeMap::new();
            let (selected, copies) = crate::tests::allocations_of(bytes, || {
                select(
                    &Selecting {
                        chain: store.chain().genesis_hash(),
                        blocks_per_file: store.chain().blocks_per_file(),
                    },
                    &published.published,
                    &Live::Applied(&published.published.view),
                    &entries,
                    &starts,
                    &current,
                    &Range::Changes(4096..=8191),
                    |_, _| Ok(None::<()>),
                    |_, _| Ok(0),
                    |_, _| panic!("unchanged storage needs no snapshot"),
                    |_, _| Ok(()),
                )
                .unwrap()
            });
            assert!(selected.is_empty(), "unchanged storage keeps its snapshot");
            println!("snapshot selection logical_count_bytes={bytes} payload_copies={copies}");
            assert_eq!(copies, 0, "selection borrows its captured logical counts");
        }
    }
}
