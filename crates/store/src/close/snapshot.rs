use crate::close::{SNAPSHOT_FILES, SNAPSHOT_MULTIPLE};
use crate::file::{Kind, Storage};
use crate::{BlockTrie, StoreError, file};
use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::{Entry, Key};

use core::ops::Bound;
use sp_storage::ChildInfo;
use std::collections::BTreeMap;

/// Logical rows per block of one file: storage writes, extrinsics or index occurrences, but no
/// vector element after a value's first and no empty-body marker.
pub(crate) type Counts = BTreeMap<u32, u32>;

/// The longest prefix a main entry is named by.
const PREFIX_BYTES: usize = 32;

/// A changes region this closing streamed: its domain and logical counts.
pub(crate) struct Current {
    pub range: file::Range,
    pub blocks: Counts,
}

/// Reads the captured boundary state in native key order, one owned raw row at a time.
pub(crate) fn rows<'input>(
    state: &'input BlockTrie,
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
    let first = files.range(kind, ..=since).next_back().map_or(since, |(key, _)| key.1);
    let (mut rows, mut count) = (0, 0);
    for (_, kept) in files.range(kind, first..=end) {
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
    let mut reader = pin.sized()?;
    reader.logical_counts(|block, count| {
        if since < block && block <= end {
            rows += u128::from(count);
        }
        Ok(())
    })?;
    Ok(rows)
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
        reason = "counts::add removes zero counts, so an entry without one holds no live key."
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

/// The block of an entry's latest kept snapshot at or below `boundary`, and whether its next
/// snapshot is due there: the floor `start` names for it has no snapshot yet, or it has none at
/// all.
fn latest(
    settings: &Selecting,
    published: &crate::store::Published,
    entry: &Entry,
    start: Option<u32>,
    boundary: u32,
) -> (Option<u32>, bool) {
    let blocks_per_file = settings.blocks_per_file;
    // reason: a snapshot below the base of the closing's interval misses the changes of the
    // blocks validation has not joined between them.
    let latest = crate::state::kept::source(published, &published.catalogue, entry, boundary, None)
        .snapshot()
        .map(|crate::import::history::point::Catalogued { key, held: _ }| key.1);
    let floor = match entry {
        Entry::Index(_) => start
            .and_then(|start| start.checked_sub(1))
            .map(|start| start / blocks_per_file * blocks_per_file + (blocks_per_file - 1)),
        Entry::Main(_) | Entry::Child(_) => start,
        Entry::Extrinsics => None,
    };
    let due = match floor {
        Some(floor) => floor <= boundary && latest.is_none_or(|last| last < floor),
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
        let (latest, due) =
            latest(settings, published, entry, starts.get(entry).copied(), boundary);
        if first || due {
            selected.push(entry.clone());
            continue;
        }
        let Some(since) = latest else { continue };
        let (written, many_files) =
            changed(settings, &published.catalogue, current, entry, since, boundary)?;
        let live = live_count(live, entry)?;
        if many_files || written > u128::from(SNAPSHOT_MULTIPLE) * u128::from(live) {
            selected.push(entry.clone());
        }
    }
    Ok(selected)
}

/// Whether closing writes the snapshot of the index `entry` at `closing`'s end: at the first
/// history point, and where `start`, the first block of the index's declaration after an
/// undeclared gap, names a floor without a snapshot. Every reader of an index reads its changes
/// over its own blocks, so no other snapshot shortens a read, and pruning keeps none below its
/// start.
pub(crate) fn index_due(
    settings: &Selecting,
    published: &crate::store::Published,
    entry: &Entry,
    start: Option<u32>,
    closing: &file::Range,
) -> bool {
    matches!(closing, file::Range::Snapshot(_))
        || start.is_some() && latest(settings, published, entry, start, *closing.blocks().end()).1
}

#[cfg(test)]
mod tests {
    use crate::close::SNAPSHOT_FILES;
    use crate::close::snapshot::{Counts, Current, Live, Selecting};
    use crate::file::{Kind, LogicalWrites, Range, Storage};
    use crate::store::{RESUME, tests::open};
    use parity_scale_codec::Encode as _;
    use shukuzo_core::merkle::{Entry, StorageBytes};
    use sp_storage::ChildInfo;
    use std::collections::{BTreeMap, BTreeSet};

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
        store.core().checked.lock().insert(&record.file.hash());
        (kind, record)
    }

    fn install(store: &crate::Store, entry: &Entry, range: Range, rows: &[u32]) {
        let from = *range.blocks().start();
        let (kind, record) = written(store, entry, range, rows);
        store.core().checked.lock().insert(&record.file.hash());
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
        BTreeMap::from([((kind, from), Current { range: record.range, blocks })])
    }

    /// An index closed over more than `SNAPSHOT_FILES` files, with writes above
    /// `SNAPSHOT_MULTIPLE` times its members, gets no snapshot after the history point, while a
    /// storage entry over the same files does. A start after an undeclared gap names a floor that
    /// gets one, once.
    #[test]
    fn index_snapshots_only_at_first_and_due() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        let storage = Entry::Main(Entry::of(b"a").into_owned());
        let index =
            Entry::Index(scale_info::Path { segments: vec!["generated".into(), "Account".into()] });
        install(&store, &storage, Range::Snapshot(0), &[0]);
        install(&store, &index, Range::Snapshot(0), &[0]);
        let end = SNAPSHOT_FILES as u32 + 1;
        for number in 1..end {
            install(&store, &storage, Range::Changes(number..=number), &[number]);
            install(&store, &index, Range::Changes(number..=number), &[number]);
        }
        boundary(&store, &storage, end, 100_000);
        let settings = Selecting {
            chain: store.chain().genesis_hash(),
            blocks_per_file: store.chain().blocks_per_file(),
        };
        let loaded = store.core().published.load_full();
        let published = &loaded.published;
        let closing = Range::Changes(end..=end);
        assert_eq!(
            super::select_storage(
                &settings,
                published,
                &Live::Applied(&published.view),
                [&storage],
                &BTreeMap::new(),
                &BTreeMap::new(),
                &closing,
            )
            .unwrap(),
            [storage]
        );
        assert!(!super::index_due(&settings, published, &index, None, &closing));
        assert!(super::index_due(&settings, published, &index, None, &Range::Snapshot(end)));
        let blocks_per_file = settings.blocks_per_file;
        let gap = Range::Changes(blocks_per_file..=2 * blocks_per_file - 1);
        assert!(super::index_due(&settings, published, &index, Some(blocks_per_file), &gap));
        install(&store, &index, Range::Snapshot(blocks_per_file - 1), &[]);
        let reloaded = store.core().published.load_full();
        assert!(!super::index_due(
            &settings,
            &reloaded.published,
            &index,
            Some(blocks_per_file),
            &gap
        ));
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
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                b"a".as_slice(),
                Some(StorageBytes::inline(b"value".as_slice())),
                0,
            );
        });
        for (rows, expected) in
            [(&[8192, 8193, 12286][..], false), (&[8192, 8193, 12286, 12287][..], true)]
        {
            let selected = super::select_storage(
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
            )
            .unwrap();
            assert_eq!(selected.contains(&entry), expected);
        }
        let absent = Entry::Main(Entry::of(b"absent").into_owned());
        assert_eq!(
            super::select_storage(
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
            let selected = super::select_storage(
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
            )
            .unwrap();
            assert_eq!(selected.contains(&entry), expected, "{last}");
        }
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
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::CHILDREN,
                (namespace.as_slice(), b"key".as_slice()),
                Some(StorageBytes::inline(b"value".as_slice())),
                0,
            );
            for key in 0u8..10 {
                crate::state::flat::tests::insert(
                    write,
                    crate::state::flat::CHILDREN,
                    (neighbour.as_slice(), [key].as_slice()),
                    Some(StorageBytes::inline(b"value".as_slice())),
                    0,
                );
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
                crate::state::flat::tests::insert(
                    write,
                    crate::state::flat::MAIN,
                    namespace,
                    Some(StorageBytes::inline(root.as_bytes())),
                    0,
                );
            }
            crate::state::tests::merkle(
                &crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap(),
            )
            .unwrap()
            .0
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
            super::select_storage(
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
                super::select_storage(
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
                )
                .unwrap()
            });
            assert!(selected.is_empty(), "unchanged storage keeps its snapshot");
            println!("snapshot selection logical_count_bytes={bytes} payload_copies={copies}");
            assert_eq!(copies, 0, "selection borrows its captured logical counts");
        }
    }
}
