use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read as _, Seek as _};
use std::sync::Arc;

use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{self, Entry, Key, StorageBytes};
use sp_blockchain::HeaderBackend as _;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::Backend as _;
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
use sp_trie::{LayoutV0, LayoutV1, MemoryDB, TrieConfiguration as _};

use crate::availability::{Provenance, Row, Rows};
use crate::file::{Chain, Kind, Storage};
use crate::store::RESUME;
use crate::store::tests::{entry_key, merkle_from_trie, open};
use crate::{ErrorKind, File, Store, StoreError};

mod membership;

/// Whether `error` is `expected`: the same class and message, which an error keeps when it passes
/// through a caller that wraps it.
pub(crate) fn same(error: &StoreError, expected: &StoreError) -> bool {
    error.kind() == expected.kind() && format!("{error}") == format!("{expected}")
}

/// The first error of type `T` in the cause chain of `error`, held as itself or in a box.
pub(crate) fn cause_of<T: core::error::Error + 'static>(error: &StoreError) -> Option<&T> {
    let mut cause = core::error::Error::source(error);
    while let Some(source) = cause {
        if let Some(found) = source.downcast_ref::<T>() {
            return Some(found);
        }
        if let Some(found) = source.downcast_ref::<Box<T>>() {
            return Some(found);
        }
        cause = source.source();
    }
    None
}

/// Whether an error of type `T` is in the cause chain of `error`.
pub(crate) fn caused_by<T: core::error::Error + 'static>(error: &StoreError) -> bool {
    cause_of::<T>(error).is_some()
}

const BLOCKS_PER_FILE: u32 = 32;
fn at(availability: &Rows, block: u32) -> &Row {
    availability.as_slice().iter().rev().find(|interval| interval.at <= block).unwrap()
}

fn has(availability: &Rows, block: u32, entry: &Entry) -> bool {
    at(availability, block).available.contains(entry)
}

fn read(
    store: &Store,
    published: &Arc<crate::store::Committed>,
    blocks: RangeInclusive<u32>,
    head: u32,
    requested: &BTreeSet<Entry>,
) -> Result<Rows, StoreError> {
    super::nonempty(&blocks)?;
    let origin = crate::close::start_at(
        &published.read,
        published.published.committed.as_ref(),
        published.metadata()?,
        store.chain().blocks_per_file(),
    )?;
    let mut rows = crate::availability::selection::project(
        store.core(),
        published,
        &blocks,
        &published.published.states(head),
        requested,
        (head, origin),
        None,
    )?;
    super::states(store, &published.published, &mut rows, *blocks.end())?;
    Ok(rows)
}

fn head(store: &Store, block: u32) {
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(RESUME).unwrap().insert(0, (block, [0; 32])).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
}

fn install(
    store: &Store,
    kind: &Kind,
    range: crate::file::Range,
    rows: Vec<crate::file::Row>,
) -> File {
    let mut output = tempfile::tempfile().unwrap();
    let claim =
        crate::tests::write_file(&mut output, (store, kind, &range), &rows, 32 << 20).unwrap();
    output.rewind().unwrap();
    let mut bytes = Vec::new();
    let _ = output.read_to_end(&mut bytes).unwrap();
    fs::write(store.core().directory.join(claim.file.name()), bytes).unwrap();
    let from = *range.blocks().start();
    let record = crate::file::Record {
        file: claim.file,
        range,
        crc: claim.footer_crc,
        writes: match kind {
            Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry))
                if !rows.is_empty() =>
            {
                crate::file::LogicalWrites::new(vec![(entry.clone(), rows.len() as u64)]).unwrap()
            }
            Kind::Storage(_) | Kind::Chain(_) => crate::file::LogicalWrites::default(),
        },
    };
    // reason: the range's close writes each key's newest version to its flat row, which point
    // reads take first.
    let mut newest = crate::close::testing::Newest::new();
    if matches!(kind, Kind::Storage(Storage::Changes(_) | Storage::Snapshot(_))) {
        for row in &rows {
            crate::close::testing::newer(&mut newest, row).unwrap();
        }
    }
    crate::store::tests::stated(store, |write| {
        crate::close::testing::applied(
            &mut crate::state::flat::Tables::open(write).unwrap(),
            kind,
            from,
            store.chain().blocks_per_file(),
            &newest,
        )
        .unwrap();
    });
    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    let key = (kind.clone(), from);
    publication.insert(store.core(), &key, &record).unwrap();
    let _ = crate::store::tests::advance(&write, crate::store::FILES)
        .unwrap()
        .insert(key, record)
        .unwrap();
    store.commit_flushed(write, publication).unwrap();
    claim.file
}

fn changes(store: &Store) -> Vec<crate::changes::Changes> {
    store
        .core()
        .db
        .begin_read()
        .unwrap()
        .open_table(crate::changes::CHANGES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (_, value) = row.unwrap();
            crate::changes::Changes::read(value.value().unwrap()).unwrap().1
        })
        .collect()
}

fn file(store: &Store, kind: &Kind, blocks: RangeInclusive<u32>) -> File {
    let snapshot = matches!(kind, Kind::Storage(Storage::Snapshot(_)));
    if snapshot {
        head(store, *blocks.start());
    }
    let range = if snapshot {
        crate::file::Range::Snapshot(*blocks.start())
    } else {
        crate::file::Range::Changes(blocks.clone())
    };
    let mut rows = Vec::new();
    let mut push = |key: &[u8], number, value: Option<StorageBytes<&[u8]>>| {
        if !snapshot || value.is_some() {
            rows.push(crate::file::raw::storage(key, number, value, 1 << 20).unwrap());
        }
    };
    let mut all = changes(store);
    if let Kind::Chain(Chain::Merkle) = kind {
        let parent = blocks.start().saturating_sub(1);
        if let Some(parent_state) = all.iter().rev().find(|change| change.number() <= parent) {
            for row in parent_state.merkle_rows() {
                push(row.key, parent, row.value);
            }
        }
        for change in all.iter().filter(|change| blocks.contains(&change.number())) {
            // seed records full canonical inventories; native later rows carry suffix roots.
            let merkle = change.merkle_delta();
            let depths = merkle::descendant_depths(merkle.iter().map(|(key, _)| key.bytes()));
            for ((key, value), depth) in merkle.iter().zip(depths) {
                let value = value.as_ref().map(|StorageBytes { hashed, bytes: value }| {
                    let value = match key {
                        Key::Short(_) => value.clone(),
                        Key::Prefix(_) | Key::ChildRoots => {
                            merkle::closest_descendant(
                                key.bytes(),
                                depth,
                                key.bytes().len() * 2,
                                value,
                            )
                            .unwrap()
                            .0
                        }
                    };
                    StorageBytes { hashed: *hashed, bytes: value }
                });
                rows.push(
                    crate::file::raw::storage(
                        key.bytes(),
                        change.number(),
                        value.as_ref().map(StorageBytes::as_slice),
                        1 << 20,
                    )
                    .unwrap(),
                );
            }
        }
    } else if let Kind::Storage(Storage::Snapshot(entry) | Storage::Changes(entry)) = kind {
        if snapshot {
            all.retain(|change| change.number() == *blocks.start());
        }
        for change in all.iter().filter(|change| blocks.contains(&change.number())) {
            match entry {
                Entry::Main(entry) => {
                    for (key, value) in change.main().iter() {
                        if Entry::of(key).into_owned() == *entry {
                            push(
                                key,
                                change.number(),
                                value
                                    .map(|bytes| StorageBytes { hashed: bytes.len() >= 33, bytes }),
                            );
                        }
                    }
                }
                Entry::Child(child) => {
                    for (_, children) in
                        change.children().filter(|(found, _)| *found == child.as_ref())
                    {
                        for (key, value) in children.iter() {
                            push(
                                key,
                                change.number(),
                                value
                                    .map(|bytes| StorageBytes { hashed: bytes.len() >= 33, bytes }),
                            );
                        }
                    }
                }
                Entry::Extrinsics | Entry::Index(_) => (),
            }
        }
    }
    rows.sort_by(|first, second| {
        first.key().cmp(second.key()).then(first.block.cmp(&second.block))
    });
    install(store, kind, range, rows)
}

fn remove(store: &Store, kind: &Kind, from: u32) {
    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    {
        let key = (kind.clone(), from);
        publication.remove(&key);
        let _ =
            crate::store::tests::advance(&write, crate::store::FILES).unwrap().remove(key).unwrap();
    }
    store.commit_flushed(write, publication).unwrap();
}

/// Keeps `changes` with their merkle rows in the changes table, which these tests read their
/// merkle values back from: the row form an earlier build wrote, which reads still decode.
fn carry(
    write: &redb::WriteTransaction,
    key: crate::block::Key,
    changes: &crate::changes::Changes,
) {
    let _ = write
        .open_table(crate::changes::CHANGES)
        .unwrap()
        .insert(
            key,
            Some(crate::changes::tests::earlier_row(changes.version(), changes).as_slice()),
        )
        .unwrap();
}

fn seed(store: &Store, block: u32, state: &BTreeMap<Vec<u8>, Vec<u8>>) {
    seed_from(store, block, &BTreeMap::new(), state);
}

/// Seeds `state` at `block` over `previous`, the state of the block before: a key `previous`
/// holds and `state` does not is recorded removed in the flat rows, the changes and the
/// commitments, as a block that deletes it records it.
fn seed_from(
    store: &Store,
    block: u32,
    previous: &BTreeMap<Vec<u8>, Vec<u8>>,
    state: &BTreeMap<Vec<u8>, Vec<u8>>,
) {
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = merkle::testing::rebuild(
        &mut nodes,
        &state
            .iter()
            .map(|(key, value)| RawRow {
                key: key.clone(),
                value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let entries: BTreeSet<_> = state.keys().map(|key| entry_key(key)).collect();
    let values = merkle_from_trie(&nodes, &root, &entries.iter().cloned().collect::<Vec<_>>());
    let main: BTreeMap<_, _> = previous
        .keys()
        .chain(state.keys())
        .map(|key| (key.clone(), state.get(key).cloned()))
        .collect();
    crate::store::tests::stated(store, |write| {
        for (key, value) in &main {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                key.as_slice(),
                value.as_ref().map(|value| StorageBytes {
                    hashed: value.len() >= 33,
                    bytes: value.as_slice(),
                }),
                block,
            );
        }
    });
    let removed: BTreeSet<_> = previous
        .keys()
        .map(|key| entry_key(key))
        .filter(|entry| !entries.contains(entry))
        .collect();
    let mut delta: Vec<_> =
        removed.iter().map(|entry| (Entry::of(entry).into_owned(), None)).collect();
    delta.extend(values.elements().iter().map(|element| {
        let StorageBytes { hashed, bytes: value } = element.value();
        (
            Entry::of(element.key()).into_owned(),
            Some(StorageBytes { hashed, bytes: value.to_vec() }),
        )
    }));
    delta.sort_unstable_by(|first, second| first.0.bytes().cmp(second.0.bytes()));
    let write = store.core().db.begin_write().unwrap();
    let changes = crate::changes::Changes::new(
        block,
        sp_storage::StateVersion::V1,
        main.into_iter().collect(),
        Vec::new(),
        delta,
    )
    .unwrap();
    carry(&write, crate::block::Key { number: block, hash: [0; 32] }, &changes);
    store.commit_flushed(write, store.core().facts()).unwrap();
}

#[test]
fn availability_is_computed_across_missing_ranges() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let base = BLOCKS_PER_FILE - 7;
    let entry = Entry::Main(Entry::of(b"a").into_owned());
    let absent = Entry::Main(Entry::of(b"absent").into_owned());
    seed(&store, base + 1, &BTreeMap::from([(b"a".to_vec(), vec![1])]));
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(entry.clone())), base + 1..=base + 1);
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(absent.clone())), base + 1..=base + 1);
    for block in 2..=6 {
        seed(&store, base + block, &BTreeMap::from([(b"a".to_vec(), vec![block as u8])]));
    }
    let _ = file(&store, &Kind::Storage(Storage::Changes(entry.clone())), base + 2..=base + 2);
    let _ = file(&store, &Kind::Storage(Storage::Changes(entry.clone())), base + 4..=base + 6);
    let _ = file(&store, &Kind::Chain(Chain::Merkle), base + 2..=base + 6);
    let availability = store.availability(base..=base + 7, base + 1).unwrap();
    for block in base..=base + 7 {
        assert_eq!(has(&availability, block, &entry), (base + 1..=base + 2).contains(&block));
        assert_eq!(has(&availability, block, &absent), (base + 1..=base + 6).contains(&block));
    }
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(entry.clone())), base + 6..=base + 6);
    assert!(has(&store.availability(base + 3..=base + 6, base + 6).unwrap(), base + 6, &entry));
    // reason: a merkle file ends at its file range's last block, so the gap lies between the snapshot
    // and a later merkle file whose first block's parent it proves.
    remove(&store, &Kind::Chain(Chain::Merkle), base + 2);
    let _ = file(&store, &Kind::Chain(Chain::Merkle), base + 5..=base + 6);
    let availability = store.availability(base..=base + 7, base + 6).unwrap();
    for block in base + 2..=base + 7 {
        assert!(!has(&availability, block, &absent));
        assert!(!at(&availability, block).absent.contains(&absent));
    }
    // A file beyond the gap can extend a new snapshot, but cannot supply it.
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(absent.clone())), base + 4..=base + 4);
    let availability = store.availability(base..=base + 7, base + 6).unwrap();
    assert!(has(&availability, base + 1, &absent));
    for block in base + 2..=base + 7 {
        assert_eq!(has(&availability, block, &absent), (base + 4..=base + 6).contains(&block));
    }
    assert!(!at(&availability, base + 3).absent.contains(&absent));
    let last = store.availability(u32::MAX..=u32::MAX, base + 6).unwrap();
    assert_eq!(last.as_slice()[0].at, u32::MAX);
}

#[test]
fn availability_is_computed_from_authenticated_absence() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let base = BLOCKS_PER_FILE - 5;
    let existing = Entry::Main(Entry::of(b"a").into_owned());
    let created = Entry::Main(Entry::of(b"created").into_owned());
    seed(&store, base + 1, &BTreeMap::from([(b"a".to_vec(), vec![1])]));
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(existing.clone())), base + 1..=base + 1);
    for block in 2..=4 {
        let mut state = BTreeMap::from([(b"a".to_vec(), vec![1])]);
        if block >= 3 {
            let _ = state.insert(b"created".to_vec(), vec![block as u8]);
        }
        seed(&store, base + block, &state);
    }
    let child = Entry::Child((b"absent").to_vec().into_boxed_slice());
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(child.clone())), base + 4..=base + 4);
    let _ = file(&store, &Kind::Storage(Storage::Changes(created.clone())), base + 2..=base + 4);
    let _ = file(&store, &Kind::Chain(Chain::Merkle), base + 2..=base + 4);
    let availability = store.availability(base..=base + 5, base + 4).unwrap();
    for block in base..=base + 5 {
        let row = at(&availability, block);
        assert!(!row.available.contains(&created));
        assert!(!row.absent.contains(&created));
        assert_eq!(row.available.contains(&child), block == base + 4);
        assert_eq!(row.absent.contains(&child), block == base + 4);
    }
    let initial = Kind::Storage(Storage::Snapshot(created.clone()));
    let empty_child = Kind::Storage(Storage::Snapshot(child.clone()));
    for block in base + 1..=base + 2 {
        let _ = file(&store, &initial, block..=block);
    }
    for block in base + 1..=base + 3 {
        let _ = file(&store, &empty_child, block..=block);
    }
    let availability = store.availability(base..=base + 5, base + 4).unwrap();
    for block in base..=base + 5 {
        let written = base + 1..=base + 4;
        assert_eq!(has(&availability, block, &created), written.contains(&block));
        assert_eq!(has(&availability, block, &child), written.contains(&block));
        let interval = at(&availability, block);
        assert_eq!(interval.absent.contains(&created), (base + 1..=base + 2).contains(&block));
        assert_eq!(interval.absent.contains(&child), written.contains(&block));
        assert!(interval.absent.iter().all(|entry| interval.available.contains(entry)));
    }
    for block in base + 1..=base + 2 {
        remove(&store, &initial, block);
    }
    for block in base + 1..=base + 3 {
        remove(&store, &empty_child, block);
    }
    remove(&store, &Kind::Chain(Chain::Merkle), base + 2);
    let availability = store.availability(base..=base + 5, base + 4).unwrap();
    for block in base..=base + 5 {
        assert!(!has(&availability, block, &created));
        assert_eq!(has(&availability, block, &child), block == base + 4);
        let absent = &at(&availability, block).absent;
        assert_eq!(absent.contains(&child), block == base + 4);
        assert_eq!(absent.as_slice().len(), usize::from(block == base + 4));
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let base = BLOCKS_PER_FILE - 3;
    let present = ChildInfo::new_default(b"present");
    let root = LayoutV1::<BlakeTwo256>::trie_root([(b"key".as_slice(), [1])]);
    let state = BTreeMap::from([
        (b"a".to_vec(), vec![1]),
        (present.prefixed_storage_key().to_vec(), root.as_bytes().to_vec()),
    ]);
    seed(&store, base + 1, &state);
    seed(&store, base + 2, &state);
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(created.clone())), base + 2..=base + 2);
    let _ = file(&store, &Kind::Chain(Chain::Merkle), base + 2..=base + 2);
    let availability = store.availability(base + 1..=base + 2, base + 2).unwrap();
    for block in base + 1..=base + 2 {
        let row = at(&availability, block);
        assert_eq!(row.available.contains(&created), block == base + 2);
        assert_eq!(row.absent.contains(&created), block == base + 2);
    }
    let _ = file(&store, &initial, base + 1..=base + 1);
    let availability = store.availability(base + 1..=base + 2, base + 2).unwrap();
    for interval in &availability {
        assert!(interval.absent.contains(&created));
        assert!(interval.available.contains(&created));
    }
    remove(&store, &initial, base + 1);
    remove(&store, &Kind::Storage(Storage::Snapshot(created.clone())), base + 2);
    assert!(
        store
            .availability(base + 1..=base + 2, base + 2)
            .unwrap()
            .as_slice()
            .iter()
            .all(|interval| !interval.available.contains(&created))
    );
    let published = store.core().published.load_full();
    let availability =
        read(&store, &published, base + 1..=base + 2, base + 2, &BTreeSet::from([created.clone()]))
            .unwrap();
    for interval in &availability {
        assert!(!interval.absent.contains(&created));
        assert!(!interval.available.contains(&created));
    }
}

#[test]
fn availability_is_computed_from_child_roots() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let base = BLOCKS_PER_FILE - 5;
    let child = ChildInfo::new_default(b"child");
    let key = child.prefixed_storage_key().to_vec();
    let entry = Entry::Child(child.storage_key().into());
    let roots = Entry::Main(Entry::of(DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned());
    for block in 1..=4 {
        let value = if block < 3 { vec![1] } else { vec![2] };
        let root = LayoutV1::<BlakeTwo256>::trie_root([(b"a".to_vec(), value.clone())]);
        seed(&store, base + block, &BTreeMap::from([(key.clone(), root.as_bytes().to_vec())]));
        crate::store::tests::stated(&store, |write| {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::CHILDREN,
                (key.as_slice(), b"a".as_slice()),
                Some(StorageBytes::inline(value.as_slice())),
                base + block,
            );
        });
        let write = store.core().db.begin_write().unwrap();
        let change =
            changes(&store).into_iter().find(|change| change.number() == base + block).unwrap();
        let (main, mut children, merkle) = change.parts();
        children.push((child.storage_key().to_vec(), vec![(b"a".to_vec(), Some(value.clone()))]));
        let change =
            crate::changes::Changes::new(change.number(), change.version(), main, children, merkle)
                .unwrap();
        carry(&write, crate::block::Key { number: base + block, hash: [0; 32] }, &change);
        store.commit_flushed(write, store.core().facts()).unwrap();
        if block == 1 {
            let _ =
                file(&store, &Kind::Storage(Storage::Snapshot(roots.clone())), base + 1..=base + 1);
            let _ =
                file(&store, &Kind::Storage(Storage::Snapshot(entry.clone())), base + 1..=base + 1);
        }
    }
    let _ = file(&store, &Kind::Storage(Storage::Changes(roots.clone())), base + 2..=base + 4);
    let _ = file(&store, &Kind::Chain(Chain::Merkle), base + 2..=base + 4);
    let availability = store.availability(base + 1..=base + 4, base + 1).unwrap();
    for block in base + 1..=base + 4 {
        assert!(has(&availability, block, &roots));
        assert_eq!(has(&availability, block, &entry), block < base + 3);
    }
    let _ = file(&store, &Kind::Storage(Storage::Changes(entry.clone())), base + 3..=base + 4);
    remove(&store, &Kind::Chain(Chain::Merkle), base + 2);
    let availability = store.availability(base + 1..=base + 4, base + 1).unwrap();
    for block in base + 1..=base + 4 {
        assert!(has(&availability, block, &entry));
    }
    remove(&store, &Kind::Storage(Storage::Snapshot(roots.clone())), base + 1);
    let availability = store.availability(base + 1..=base + 4, base + 1).unwrap();
    assert!(has(&availability, base + 1, &entry));
    for block in base + 2..=base + 4 {
        assert!(!has(&availability, block, &entry));
    }
}

#[test]
fn availability_errors_are_exact() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    assert!(
        matches!(store.availability(RangeInclusive::new(3, 2), 0), Err(ref error) if same(error, &StoreError::InvalidRange))
    );
}

#[test]
fn immutable_inventories_fit_their_retained_entries() {
    let budget = Arc::new(shukuzo_core::memory::Budget::new(768 << 10).unwrap());
    let mut inventories = Vec::new();
    for offset in 0_u32..4 {
        let source: BTreeSet<_> = (0_u32..512)
            .map(|number| {
                Entry::Child((number * 4 + offset).to_be_bytes().to_vec().into_boxed_slice())
            })
            .collect();
        let inventory = super::Inventory::new(&source, Some(&budget)).unwrap();
        assert_eq!(
            inventory.as_slice().iter().collect::<Vec<_>>(),
            source.iter().collect::<Vec<_>>()
        );
        assert!(source.iter().all(|entry| inventory.contains(entry)));
        inventories.push(inventory);
    }
    assert_eq!(inventories.len(), 4);
    drop(inventories);
    assert_eq!(budget.remaining(), budget.limit());
    admitted_rows_keep_their_account();
    body_projection_keeps_its_account();
}

fn admitted_rows_keep_their_account() {
    let tiny = Arc::new(shukuzo_core::memory::Budget::new(1).unwrap());
    assert_eq!(Rows::new(Some(&tiny)).unwrap_err().kind(), ErrorKind::Exhausted);
    let mut working = tiny.charge(0).unwrap();
    let mut entries = BTreeSet::new();
    assert_eq!(
        super::insert(&mut entries, &Entry::Extrinsics, &mut working).unwrap_err().kind(),
        ErrorKind::Exhausted
    );
    assert!(entries.is_empty());
    assert_eq!(tiny.remaining(), tiny.limit());

    let budget = Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
    let mut rows = Rows::new(Some(&budget)).unwrap();
    rows.push(
        1,
        BTreeSet::from([Entry::Extrinsics]),
        BTreeSet::new(),
        budget.charge(0).unwrap(),
        budget.charge(0).unwrap(),
    )
    .unwrap();
    let retained = Arc::clone(&rows.as_slice()[0].available);
    drop(rows);
    assert!(retained.contains(&Entry::Extrinsics));
    assert!(budget.remaining() < budget.limit());
    drop(retained);
    assert_eq!(budget.remaining(), budget.limit());
}

fn body_projection_keeps_its_account() {
    let budget = Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
    let foreign = Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
    let entry = Entry::Child(b"kept".to_vec().into_boxed_slice());
    let base = super::Inventory::new(&BTreeSet::from([entry.clone()]), Some(&budget)).unwrap();
    let prior =
        super::Inventory::new(&BTreeSet::from([entry.clone(), Entry::Extrinsics]), Some(&foreign))
            .unwrap();
    let empty = super::Inventory::new(&BTreeSet::new(), Some(&budget)).unwrap();
    let mut rows = Rows::new(Some(&budget)).unwrap();
    for (at, available) in [(0, prior), (1, Arc::clone(&base))] {
        rows.reserve().unwrap();
        rows.points.push(Row { at, available, absent: Arc::clone(&empty) });
    }
    let index = Entry::Index(scale_info::Path::from_segments_unchecked([
        "sp_core".into(),
        "crypto".into(),
        "AccountId32".into(),
    ]));
    let requested = BTreeSet::from([Entry::Extrinsics, index.clone()]);
    let pressure = budget.charge(budget.remaining()).unwrap();
    let err = super::add_bodies(&mut rows, 1, 1, super::Bodies::Closed, &(0..=1), 1, &requested);
    assert_eq!(err.unwrap_err().kind(), ErrorKind::Exhausted);
    assert!(Arc::ptr_eq(&rows.as_slice()[1].available, &base));
    drop(pressure);

    super::add_bodies(&mut rows, 1, 1, super::Bodies::Closed, &(0..=1), 1, &requested).unwrap();
    assert!(rows.as_slice()[1].available.contains(&Entry::Extrinsics));
    assert!(rows.as_slice()[1].available.contains(&entry));
    assert!(!rows.as_slice()[1].available.contains(&index));
    rows.reserve().unwrap();
    rows.points.push(Row { at: 2, available: Arc::clone(&base), absent: Arc::clone(&empty) });
    super::add_bodies(&mut rows, 2, 2, super::Bodies::Closed, &(0..=2), 2, &requested).unwrap();
    assert!(Arc::ptr_eq(&rows.as_slice()[1].available, &rows.as_slice()[2].available));
    super::add_bodies(&mut rows, 2, 2, super::Bodies::Rows, &(0..=2), 2, &requested).unwrap();
    assert!(rows.as_slice()[2].available.contains(&index));
    drop((rows, base, empty));
    assert_eq!(budget.remaining(), budget.limit());
    assert_eq!(foreign.remaining(), foreign.limit());
}

#[test]
fn block_capture_ignores_unrelated_state_inventory() {
    use crate::block::BLOCKS;
    use crate::chain::tests::chain;

    let state: BTreeMap<Vec<u8>, Vec<u8>> = (0_u32..1024)
        .map(|number| ([number.to_be_bytes().as_slice(), &[0; 28]].concat(), vec![1]))
        .collect();
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = merkle::testing::rebuild(
        &mut nodes,
        &state
            .iter()
            .map(|(key, value)| RawRow {
                key: key.clone(),
                value: StorageBytes::inline(value.clone()),
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let genesis = chain(&[shukuzo_test_support::spec::small_genesis()]).genesis().clone();
    let header = shukuzo_test_support::history::child(&genesis, root);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::fork(0, (header.hash(), 1))]);
    seed(&store, 1, &state);
    let merkle_file = file(&store, &Kind::Chain(Chain::Merkle), 1..=1);
    let write = store.core().db.begin_write().unwrap();
    {
        let mut blocks = write.open_table(BLOCKS).unwrap();
        let mut bodies = write.open_table(crate::block::BODIES).unwrap();
        crate::block::insert(
            &mut blocks,
            &mut bodies,
            &header.hash(),
            &header,
            Some(&(
                sp_storage::StateVersion::V1,
                shukuzo_test_support::history::empty_body().as_slice(),
            )),
            [],
            0,
        )
        .unwrap();
    }
    let _ = write.open_table(RESUME).unwrap().insert(0, (1, header.hash().0)).unwrap();
    let mut published = store.core().facts();
    published.committed = Some(crate::store::CommittedHead::new(1, &header.hash()));
    store.commit_flushed(write, published).unwrap();
    let finalized =
        store.authority_set().advance(core::slice::from_ref(&header), None).unwrap().unwrap();
    let allowance = 128 << 10;
    assert!(merkle_file.bytes() < allowance as u64);
    let query = Arc::new(shukuzo_core::memory::Budget::new(allowance).unwrap());
    let blocks = store.blocks(&finalized, 1..=1, Some(&query)).unwrap();
    assert_eq!(
        blocks.bodies(1..=1, &mut shukuzo_core::memory::Charge::default()).unwrap(),
        BTreeMap::from([(1, Vec::new())])
    );
    assert_eq!(
        blocks
            .headers(
                1..=1,
                crate::import::Direction::Forward,
                crate::import::HeaderProof::Held,
                None
            )
            .next()
            .unwrap()
            .unwrap()
            .0
            .header,
        header
    );
    drop(blocks);
}

/// State reads and proofs serve blocks below a risen window until removal records a higher
/// first kept block; the gap between validated execution and the warp state remains unavailable.
#[test]
fn state_reads_serve_kept_blocks_and_refuse_unjoined_execution() {
    let (_directory, store, execution, headers, _storage) =
        crate::execution::tests::warped_window();
    let code = Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned());
    let missing = Entry::Main(Entry::of(b"never written").into_owned());
    let requested = BTreeSet::from([code.clone(), missing.clone()]);
    let read = |blocks: RangeInclusive<u32>| {
        let published = store.core().published.load_full();
        read(&store, &published, blocks, store.head().unwrap().0, &requested).unwrap()
    };
    let upper = crate::execution::tests::unjoined(&store, &execution);
    assert_eq!(store.validated().unwrap(), None);
    let rows = read(1..=4);
    for block in 1..=3 {
        assert!(!has(&rows, block, &code), "block {block}");
        assert!(!has(&rows, block, &missing), "block {block}");
    }
    assert!(has(&rows, 4, &code));
    assert!(has(&rows, 4, &missing));
    assert!(at(&rows, 4).absent.contains(&missing));
    assert!(!at(&rows, 4).absent.contains(&code));
    let refused = |block: u32| {
        let unavailable = |result: Result<crate::proof::Proof, StoreError>| matches!(result, Err(error) if error.kind() == ErrorKind::Unavailable);
        let keys = BTreeSet::from([b"never written".to_vec()]);
        unavailable(crate::proof::produce::point(&store, block, None, &keys, None))
            && unavailable(crate::proof::produce::point(
                &store,
                block,
                Some(ChildInfo::new_default(b"absent child")),
                &keys,
                None,
            ))
            && unavailable(crate::proof::produce::interval(
                &store,
                block..=block,
                &BTreeSet::from([code.clone()]),
                None,
            ))
    };
    assert!(refused(3), "proofs of an unjoined block");
    drop(upper);
    let _run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    assert_eq!(store.validated().unwrap(), Some(2));
    let rows = read(1..=4);
    assert!(!has(&rows, 1, &code), "below the window");
    assert!(!has(&rows, 1, &missing), "below the window");
    for block in [2, 4] {
        assert!(has(&rows, block, &code), "block {block}");
        assert!(has(&rows, block, &missing), "block {block}");
        assert!(at(&rows, block).absent.contains(&missing), "block {block}");
    }
    let head = store.finalized(None).unwrap().unwrap();
    assert!(1 < store.window().start);
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let keys =
        BTreeSet::from([sp_storage::well_known_keys::CODE.to_vec(), b"never written".to_vec()]);
    assert!(
        !store.have_state_at(headers[1].hash(), 1),
        "execution before its recorded starting state is not kept"
    );
    assert_eq!(store.require_point(&head, &code, 1).unwrap_err().kind(), ErrorKind::Unavailable);
    for number in [2, 4] {
        let state =
            store.state_at(headers[number as usize].hash(), TrieCacheContext::Untrusted).unwrap();
        let expected: Vec<_> =
            keys.iter().map(|key| (key.clone(), state.storage(key).unwrap())).collect();
        for (key, expected) in &expected {
            let entry = Entry::Main(Entry::of(key).into_owned());
            let (row, _) = store.require_point(&head, &entry, number).unwrap().row(
                key,
                Provenance::Applied,
                &mut shukuzo_core::memory::Charge::default(),
            );
            let value = row
                .unwrap()
                .map(|row| crate::file::storage(row.payload()).unwrap().unwrap().bytes.to_vec());
            assert_eq!(&value, expected, "block {number}");
        }
        let proof = crate::proof::produce::point(&store, number, None, &keys, None).unwrap();
        let _ = proof.verify(store.chain(), &budget).unwrap();
        let crate::proof::kind::Kind::Point { rows, .. } = proof.kind else {
            panic!("a point proof")
        };
        assert_eq!(rows, expected);
        let child = ChildInfo::new_default(b"absent child");
        let keys = BTreeSet::from([b"never written".to_vec()]);
        let proof =
            crate::proof::produce::point(&store, number, Some(child.clone()), &keys, None).unwrap();
        let _ = proof.verify(store.chain(), &budget).unwrap();
        let crate::proof::kind::Kind::Point { rows, .. } = proof.kind else {
            panic!("a child point proof")
        };
        assert_eq!(
            rows,
            vec![(
                b"never written".to_vec(),
                state.child_storage(&child, b"never written").unwrap()
            )]
        );
    }
    let _ = crate::proof::produce::interval(&store, 2..=2, &BTreeSet::from([code.clone()]), None)
        .unwrap()
        .verify(store.chain(), &budget)
        .unwrap();
    let first = crate::metrics::Status::capture(&store).first_state.unwrap();
    let published = store.core().published.load();
    let states = published.published.states(head.header().number);
    assert_eq!(f64::from(first), f64::from(*states.first().unwrap().start()));
    let missing_block = crate::availability::unkept_in(&states, &(3..=3)).unwrap();
    assert_eq!(missing_block, 3);
    let error = store.require_point(&head, &code, missing_block).err().unwrap();
    assert!(matches!(error, StoreError::MissingHistory { block: 3 }), "{error:?}");
    drop(published);
    assert!(refused(3), "proofs between the validated prefix and W");
    assert!(!has(&rows, 3, &code), "between the validated prefix and W");
    assert!(!has(&rows, 3, &missing), "between the validated prefix and W");
}

/// Generated starting states and execution components answer exactly the blocks their
/// intervals name, through history points and the SDK backend, including gaps and empty sets.
#[test]
fn generated_state_intervals_answer_as_the_sdk_backend() {
    use shukuzo_test_support::{generated, history, justification};
    use sp_core::Pair as _;
    use sp_storage::{StateVersion, well_known_keys::CODE};

    let mut random = 0x64A3_812D_u32;
    let mut next = || {
        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        random
    };
    for case in 0..24 {
        let start = if case % 7 == 0 { 0 } else { 1 + next() % 4 };
        let complete = start + 2 + next() % 4;
        let head = complete + next() % 4;
        let validated = if start == 0 { 0 } else { start + next() % (head - start + 1) };
        let first_kept = next() % (head + 3);
        let recorded = case % 4 != 0;
        let directory = shukuzo_test_utils::directory::scratch();
        let (chain, lower) = crate::chain::Request::new(
            &generated::document(&[(generated::genesis().hash(), 0)]),
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap();
        let mut upper = lower.clone();
        let value = vec![complete as u8; 64];
        let _ = upper.top.insert(b"upper".to_vec(), value.clone());
        let root = LayoutV1::<BlakeTwo256>::trie_root(&upper.top);
        let mut headers = vec![chain.genesis().clone()];
        for number in 1..=head + 1 {
            let root = if number < complete { headers[0].state_root } else { root };
            headers.push(history::child(headers.last().unwrap(), root));
        }
        let store = Store::open(
            directory.path(),
            chain,
            Some(crate::pruning::Pruning {
                states: core::num::NonZeroU32::new(head - start + 1),
                blocks: core::num::NonZeroU32::new(head - start + 1),
            }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let signer = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        store
            .warp(&[crate::finality::WarpSyncFragment {
                header: headers[complete as usize].clone(),
                justification: justification::justification(
                    &headers[complete as usize],
                    &[signer],
                    1,
                    0,
                ),
            }])
            .unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(upper.clone(), StateVersion::V1).unwrap();
        operation
            .set_block_data(
                headers[complete as usize].clone(),
                Some(Vec::new()),
                None,
                None,
                NewBlockState::Final,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        let _ = crate::testing::record_ancestry(
            &store,
            headers[..complete as usize]
                .iter()
                .rev()
                .cloned()
                .map(|header| (header, Vec::new()))
                .collect(),
        )
        .unwrap();
        for number in complete + 1..=head {
            let mut operation = store.begin_operation().unwrap();
            store
                .begin_state_operation(&mut operation, headers[(number - 1) as usize].hash())
                .unwrap();
            operation.update_storage(Vec::new(), Vec::new()).unwrap();
            operation
                .set_block_data(
                    headers[number as usize].clone(),
                    Some(Vec::new()),
                    None,
                    None,
                    NewBlockState::Final,
                )
                .unwrap();
            store.commit_operation(operation).unwrap();
        }
        assert_eq!(store.window().start, start);
        if recorded {
            let boundary = &headers[usize::try_from(start).unwrap()];
            let execution = crate::execution::tests::seeded_execution(&store, &lower, boundary);
            let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
            for number in start + 1..=validated {
                let parent = &headers[(number - 1) as usize];
                let changes = if number == complete {
                    crate::execution::tests::written_changes(&execution, parent, b"upper", &value)
                } else {
                    crate::execution::tests::empty_changes(&execution, parent)
                };
                run.apply_raw(headers[number as usize].hash(), changes, StateVersion::V1).unwrap();
            }
            run.record().unwrap();
            assert_eq!(store.validated().unwrap(), Some(validated));
        } else {
            assert_eq!(store.validated().unwrap(), None);
        }
        store.record_first_kept_test(first_kept).unwrap();
        let finalized = store.finalized(None).unwrap().unwrap();
        let published = store.core().published.load_full();
        let intervals = published.published.states(head);
        let parameters = (
            first_kept,
            start,
            if recorded { Some(validated) } else { None },
            published.published.complete,
            head,
        );
        assert!(
            intervals
                .windows(2)
                .all(|pair| u64::from(*pair[0].end()) + 1 < u64::from(*pair[1].start())),
            "{parameters:?}: {intervals:?}"
        );
        for number in 0..=head + 1 {
            let expected = first_kept <= number
                && number <= head
                && (complete <= number || recorded && start <= number && number <= validated);
            assert_eq!(
                intervals.iter().any(|range| range.contains(&number)),
                expected,
                "{parameters:?}: block {number}"
            );
            let state =
                store.state_at(headers[number as usize].hash(), TrieCacheContext::Untrusted);
            assert_eq!(
                state.is_ok(),
                expected,
                "{parameters:?}: block {number}: {:?}",
                state.as_ref().err()
            );
            assert_eq!(
                store.have_state_at(headers[number as usize].hash(), number),
                expected,
                "{parameters:?}: block {number}"
            );
            for key in [CODE, b"upper".as_slice(), b"never written".as_slice()] {
                let entry = Entry::Main(Entry::of(key).into_owned());
                let sources = store.require_point(&finalized, &entry, number);
                if !expected {
                    assert!(
                        matches!(sources, Err(ref error) if error.kind() == ErrorKind::Unavailable),
                        "{parameters:?}: block {number}, key {key:?}"
                    );
                    continue;
                }
                let oracle = if number < complete { &lower.top } else { &upper.top };
                let sdk = state.as_ref().unwrap().storage(key).unwrap();
                assert!(
                    sdk.as_ref() == oracle.get(key),
                    "{parameters:?}: block {number}, key {key:?}"
                );
                let (row, _) = sources.unwrap().row(
                    key,
                    Provenance::Applied,
                    &mut shukuzo_core::memory::Charge::default(),
                );
                let actual = row.unwrap().map(|row| {
                    crate::file::storage(row.payload()).unwrap().unwrap().bytes.to_vec()
                });
                assert!(actual == sdk, "{parameters:?}: block {number}, key {key:?}");
            }
        }
    }
}

/// Verifies visible states and interval proofs at the recorded cuts.
pub(crate) fn assert_intervals(store: &Store) {
    let published = store.core().published.load_full();
    let Some(head) = published.published.committed.map(|head| head.number()) else { return };
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let code = Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned());
    let entries = BTreeSet::from([code]);
    let closed = super::closed(store.chain(), &published).unwrap();
    for span in published.published.states(head) {
        for number in span {
            if published.published.complete.is_some_and(|first| first <= number) {
                let _ = values_forming_root(store, number);
            }
            if let Some(proof) = proven_or_refused(
                crate::proof::produce::interval(store, number..=number, &entries, None),
                closed.filter(|last| number > *last),
                || format!("the interval proof at {number}"),
            ) {
                let _ = proof.verify(store.chain(), &budget).unwrap();
            }
        }
    }
}

/// Whether `store`'s current publication records the transition into block `number`.
pub(crate) fn transition_into(store: &Store, number: u32) -> bool {
    let published = store.core().published.load_full();
    super::transitions(&published, &(number..=number), &|| false).unwrap()
        == ControlFlow::Continue(true)
}

/// The value of `result`, which is either a value or the availability error of whichever step
/// lacks what it needs: a proof never fails with another error kind. A request ending past
/// `unclosed`, the last block the closed files hold, is refused as the open range's.
pub(crate) fn proven_or_refused<T>(
    result: Result<T, StoreError>,
    unclosed: Option<u32>,
    request: impl FnOnce() -> String,
) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            assert!(
                match unclosed {
                    Some(last) =>
                        matches!(error, StoreError::UnclosedHistory { last: named } if named == last),
                    None => matches!(error, StoreError::MissingHistory { .. }),
                },
                "{} fails with another error kind: {error:?}",
                request()
            );
            None
        }
    }
}

/// The main-trie values `store` reads at finalized block `number`, asserted to form the block's
/// state root under one state version, child tries included: where the first complete block admits
/// a block, no timeline vouches for its state.
fn values_forming_root(store: &Store, number: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    type TrieRoot = fn(Vec<(Vec<u8>, Vec<u8>)>) -> sp_core::H256;
    let hash = store.hash(number).unwrap().unwrap();
    let header = store.header(hash).unwrap().unwrap();
    let state = store.state_at(hash, TrieCacheContext::Trusted).unwrap();
    let pairs = |child_info: Option<ChildInfo>| {
        let mut args = sp_state_machine::IterArgs::default();
        args.child_info = child_info;
        state.pairs(args).unwrap().map(Result::unwrap).collect::<Vec<_>>()
    };
    let main = pairs(None);
    let children = main
        .iter()
        .filter_map(|(key, _)| key.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX))
        .map(|child| (child.to_vec(), pairs(Some(ChildInfo::new_default(child)))))
        .collect::<BTreeMap<_, _>>();
    let root = |trie_root: TrieRoot| {
        trie_root(
            main.iter()
                .map(|(key, value)| {
                    let value = match key.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
                        Some(child) => trie_root(children[child].clone()).as_bytes().to_vec(),
                        None => value.clone(),
                    };
                    (key.clone(), value)
                })
                .collect(),
        )
    };
    assert!(
        [root(LayoutV0::<BlakeTwo256>::trie_root), root(LayoutV1::<BlakeTwo256>::trie_root),]
            .contains(&header.state_root),
        "the values read at block {number}, which the first complete block admits, do not form its state root"
    );
    main
}
/// An entry that no file writes across blocks whose merkle values are not kept is available again
/// where its commitment is next known and equal, as its kept files hold that state; one whose
/// commitment differs there, or that a file writes in between, is not.
#[test]
fn availability_carries_unwritten_entries_across_missing_merkle_values() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let [kept, rewritten, written] =
        [b"a", b"b", b"c"].map(|key| Entry::Main(Entry::of(key).into_owned()));
    let changed = BLOCKS_PER_FILE + 4;
    let state = |block: u32| {
        BTreeMap::from([
            (b"a".to_vec(), vec![1]),
            (b"b".to_vec(), vec![2 + u8::from(block >= changed)]),
            (b"c".to_vec(), vec![5 + u8::from(block >= changed)]),
        ])
    };
    let first = BLOCKS_PER_FILE - 2;
    seed(&store, first, &state(first));
    for entry in [&kept, &rewritten, &written] {
        let _ = file(&store, &Kind::Storage(Storage::Snapshot(entry.clone())), first..=first);
    }
    seed(&store, first + 1, &state(first + 1));
    let _ = file(&store, &Kind::Chain(Chain::Merkle), first..=first + 1);
    seed(&store, changed, &state(changed));
    let _ = file(&store, &Kind::Storage(Storage::Changes(written.clone())), changed..=changed);
    let last = 3 * BLOCKS_PER_FILE - 1;
    for block in last - 2..=last {
        seed(&store, block, &state(block));
    }
    let _ = file(&store, &Kind::Chain(Chain::Merkle), last - 1..=last);
    let availability = store.availability(first..=last, first).unwrap();
    for block in [first, first + 1, first + 2, changed, last - 3, last - 2, last - 1, last] {
        let carried = block <= first + 1 || block >= last - 2;
        assert_eq!(has(&availability, block, &kept), carried, "{block}");
        assert_eq!(has(&availability, block, &rewritten), block <= first + 1, "{block}");
        assert_eq!(has(&availability, block, &written), block <= first + 1, "{block}");
    }
    let _ = file(&store, &Kind::Storage(Storage::Snapshot(kept.clone())), changed..=changed);
    let availability = store.availability(first..=last, changed).unwrap();
    assert!(has(&availability, changed, &kept));
    assert!(!has(&availability, last, &kept));
}
