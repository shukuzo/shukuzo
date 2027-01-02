use std::collections::BTreeMap;
use std::sync::Arc;

use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_runtime::traits::BlakeTwo256;
use sp_storage::ChildInfo;
use sp_trie::MemoryDB;

use crate::Store;
use crate::file::{Kind, Storage};

type Contents = BTreeMap<Vec<u8>, StorageBytes<Vec<u8>>>;
const WORK: usize = 32 << 20;

pub(crate) fn record(
    store: &Arc<Store>,
    kind: &Kind,
    range: crate::file::Range,
    rows: &[crate::file::Row],
) -> crate::import::Changes {
    let pending = store.pending().unwrap();
    let mut temporary = tempfile::NamedTempFile::new_in(pending.path()).unwrap();
    let _ = crate::file::write_test(
        temporary.as_file_mut(),
        pending.path(),
        store.chain(),
        kind,
        &range,
        rows,
        WORK,
    )
    .unwrap();
    crate::close::testing::written(
        store,
        temporary,
        &crate::import::tests::budget(),
        kind,
        *range.blocks().start(),
    )
    .unwrap()
    .record()
    .unwrap()
    .unwrap()
}

#[test]
fn accepted_points_choose_native_predecessors_before_one_file_search() {
    for child in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let keys = [0, 1, 2, 3, 4].map(|suffix| [&[0x10; 32][..], &[suffix]].concat());
        let child_info = ChildInfo::new_default(b"snapshot-point");
        let entry = if child {
            Entry::Child(child_info.storage_key().into())
        } else {
            Entry::Main(Entry::of(&keys[0]).into_owned())
        };
        let initial = Contents::from([
            (keys[0].clone(), StorageBytes::inline(b"old".to_vec())),
            (keys[1].clone(), StorageBytes::inline(b"deleted".to_vec())),
            (keys[2].clone(), StorageBytes::inline(b"old".to_vec())),
            (keys[3].clone(), StorageBytes::inline(b"old".to_vec())),
        ]);
        let mut state = initial.clone();
        let _ = state.insert(keys[0].clone(), StorageBytes::inline(b"snapshot".to_vec()));
        let _ = state.insert(keys[2].clone(), StorageBytes::hashed(vec![7; 64]));
        let _ = state.insert(keys[3].clone(), StorageBytes::inline(b"before".to_vec()));
        let mut states = vec![initial, state.clone(), state.clone(), state.clone()];
        let _ = states[2].remove(&keys[1]);
        let _ = states[3].remove(&keys[1]);
        let _ = state.remove(&keys[1]);
        let _ = state.insert(keys[3].clone(), StorageBytes::inline(b"after".to_vec()));
        states.push(state);
        let parent_key = child_info.prefixed_storage_key().to_vec();
        let main: Vec<_> = states
            .iter()
            .map(|state| {
                if !child {
                    return state.clone();
                }
                let root = shukuzo_core::merkle::testing::rebuild(
                    &mut MemoryDB::<BlakeTwo256>::default(),
                    &state
                        .iter()
                        .map(|(key, value)| RawRow { key: key.clone(), value: value.clone() })
                        .collect::<Vec<_>>(),
                )
                .unwrap();
                Contents::from([(
                    parent_key.clone(),
                    StorageBytes::inline(root.as_bytes().to_vec()),
                )])
            })
            .collect();
        let (receiver, storage) =
            crate::store::tests::history::generated_store(directory.path(), None);
        crate::store::tests::history::bootstrap(&receiver, storage);
        crate::store::tests::history::extend(&receiver, receiver.chain().genesis().clone(), 6);
        while receiver.core().facts().drained() < 6 {
            crate::store::tests::drain(&receiver);
        }
        let import = |kind: Kind, range: crate::file::Range, rows: &[crate::file::Row]| {
            let accepted = record(&receiver, &kind, range.clone(), rows);
            assert_eq!(accepted.range(), range.blocks());
            accepted.file()
        };
        let snapshot = |state: &Contents, block| {
            state
                .iter()
                .map(|(key, StorageBytes { hashed, bytes: value })| {
                    crate::file::raw::storage(
                        key,
                        block,
                        Some(StorageBytes { hashed: *hashed, bytes: value }),
                        WORK,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>()
        };
        if child {
            let parent = Entry::Main(Entry::of(&parent_key).into_owned());
            let _ = import(
                Kind::Storage(Storage::Snapshot(parent.clone())),
                crate::file::Range::Snapshot(1),
                &snapshot(&main[0], 1),
            );
            let rows: Vec<_> = main
                .iter()
                .enumerate()
                .skip(1)
                .flat_map(|(index, state)| snapshot(state, index as u32 + 1))
                .collect();
            let _ = import(
                Kind::Storage(Storage::Changes(parent)),
                crate::file::Range::Changes(2..=5),
                &rows,
            );
        }
        let first_snapshot = import(
            Kind::Storage(Storage::Snapshot(entry.clone())),
            crate::file::Range::Snapshot(1),
            &snapshot(&states[0], 1),
        );
        let mut rows: Vec<_> = keys[..4]
            .iter()
            .map(|key| {
                crate::file::raw::storage(
                    key,
                    if key == &keys[1] { 3 } else { 2 },
                    states[2].get(key).map(StorageBytes::as_slice),
                    WORK,
                )
                .unwrap()
            })
            .collect();
        for block in [4, 5] {
            rows.push(
                crate::file::raw::storage(
                    &keys[2],
                    block,
                    Some(StorageBytes::hashed(&[7; 64])),
                    WORK,
                )
                .unwrap(),
            );
        }
        rows.push(
            crate::file::raw::storage(&keys[3], 5, Some(StorageBytes::inline(b"after")), WORK)
                .unwrap(),
        );
        rows.sort_unstable_by(|left, right| {
            left.key().cmp(right.key()).then(left.block.cmp(&right.block))
        });
        let changed = import(
            Kind::Storage(Storage::Changes(entry.clone())),
            crate::file::Range::Changes(2..=5),
            &rows,
        );
        let at_snapshot = import(
            Kind::Storage(Storage::Snapshot(entry.clone())),
            crate::file::Range::Snapshot(3),
            &snapshot(&states[2], 3),
        );
        // Reported writes start at 4. The predecessor snapshot at 3 supplies the base.
        receiver.record_first_kept_test(4).unwrap();
        for block in [2, 3, 4, 5] {
            for (index, key) in keys.iter().enumerate() {
                for _ in 0..2 {
                    let (row, reads) = crate::import::history::point::tests::exact(
                        receiver.core(),
                        &entry,
                        key,
                        block,
                        &crate::store::Hold::Work(receiver.core().lease(block)),
                        crate::import::history::point::Provenance::Reported,
                        &mut shukuzo_core::memory::Charge::default(),
                    );
                    let row = row.unwrap();
                    let expected = states[(block - 1) as usize].get(key);
                    assert_eq!(
                        row.as_ref()
                            .and_then(|row| crate::file::storage(row.payload()).unwrap())
                            .map(StorageBytes::into_owned),
                        expected.cloned(),
                        "child {child}, block {block}, key {index}"
                    );
                    if block >= 3 && expected.is_none() {
                        assert!(row.is_none());
                    } else if let Some(row) = row {
                        assert_eq!(row.key(), *key);
                        assert_eq!(
                            row.block,
                            if index == 2 && block >= 4 {
                                block
                            } else if block == 5 && index == 3 {
                                5
                            } else if block >= 3 {
                                3
                            } else if index == 1 {
                                1
                            } else {
                                2
                            }
                        );
                    }
                    let expected = match (index, block) {
                        (_, 3) => vec![at_snapshot],
                        (1, 2) => vec![changed, first_snapshot],
                        (3, 4) => vec![changed, at_snapshot],
                        (2 | 3, 2) | (2, 4) => vec![changed],
                        // The flat row holds the key's last write, or there is none.
                        _ => Vec::new(),
                    };
                    assert_eq!(
                        reads.iter().map(|read| read.file).collect::<Vec<_>>(),
                        expected,
                        "child {child}, block {block}, key {index}"
                    );
                }
            }
        }

        let (refused, reads) = crate::import::history::point::tests::exact(
            receiver.core(),
            &entry,
            &keys[0],
            4,
            &crate::store::Hold::Work(receiver.core().lease(4)),
            crate::import::history::point::Provenance::Reported,
            &mut Arc::new(shukuzo_core::memory::Budget::try_new(1).unwrap()).charge(0).unwrap(),
        );
        assert!(matches!(refused, Err(error) if error.kind() == crate::ErrorKind::Exhausted));
        assert_eq!(reads, []);
    }
}

#[test]
fn accepted_overlapping_changes_select_latest_native_point_once() {
    let directory = shukuzo_test_utils::directory::scratch();
    let key = [0x10; 32];
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let receiver = crate::store::tests::warped(
        directory.path(),
        7,
        sp_storage::Storage {
            top: BTreeMap::from([(key.to_vec(), b"equal".to_vec())]),
            children_default: Default::default(),
        },
    );
    let import = |kind: Kind, range: crate::file::Range, blocks: &[u32]| {
        let rows = blocks
            .iter()
            .map(|block| {
                crate::file::raw::storage(&key, *block, Some(StorageBytes::inline(b"equal")), WORK)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        record(&receiver, &kind, range, &rows).file()
    };
    let _ = import(
        Kind::Storage(Storage::Snapshot(entry.clone())),
        crate::file::Range::Snapshot(1),
        &[1],
    );
    let outer = import(
        Kind::Storage(Storage::Changes(entry.clone())),
        crate::file::Range::Changes(2..=5),
        &[4],
    );
    // The version at 6 leaves the key's row after the read, which then reads its range's files.
    let overlapping = import(
        Kind::Storage(Storage::Changes(entry.clone())),
        crate::file::Range::Changes(3..=6),
        &[3, 6],
    );
    assert_ne!(outer, overlapping);
    for from in [2, 3] {
        assert!(
            receiver
                .core()
                .published
                .load_full()
                .published
                .catalogue
                .contains_key(&(Kind::Storage(Storage::Changes(entry.clone())), from))
        );
    }
    // The recording derives successors from the fixture, so measure the point with cold pages.
    receiver.core().shared.cache.clear();

    let (row, reads) = crate::import::history::point::tests::exact(
        receiver.core(),
        &entry,
        &key,
        4,
        &crate::store::Hold::Work(receiver.core().lease(4)),
        crate::import::history::point::Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    );
    let row = row.unwrap().unwrap();
    assert_eq!(row.block, 4);
    assert_eq!(
        crate::file::storage(row.payload()).unwrap(),
        Some(StorageBytes::inline(b"equal".as_slice()))
    );
    assert_eq!(
        reads.iter().map(|read| read.file).collect::<Vec<_>>(),
        [overlapping, outer],
        "the overlapping file's Keys run is read and counted once, the outer file's point \
         continues on the reader that read its Keys"
    );
    assert_eq!(
        reads[0].payloads, 1,
        "the losing source decodes the one page holding its run, whose versions it compares"
    );
}

#[test]
fn overlapping_locations_select_the_exact_predecessor() {
    let directory = shukuzo_test_utils::directory::scratch();
    let key = [0x11; 32];
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let receiver = crate::store::tests::warped(
        directory.path(),
        16,
        sp_storage::Storage {
            top: BTreeMap::from([(key.to_vec(), 15_u32.to_le_bytes().to_vec())]),
            children_default: Default::default(),
        },
    );
    let import = |kind: Kind, range: crate::file::Range, blocks: &[u32]| {
        let rows: Vec<_> = blocks
            .iter()
            .map(|&block| {
                crate::file::raw::storage(
                    &key,
                    block,
                    Some(StorageBytes::inline(&block.to_le_bytes())),
                    WORK,
                )
                .unwrap()
            })
            .collect();
        record(&receiver, &kind, range, &rows).file()
    };
    let _ = import(
        Kind::Storage(Storage::Snapshot(entry.clone())),
        crate::file::Range::Snapshot(1),
        &[1],
    );
    let outer = import(
        Kind::Storage(Storage::Changes(entry.clone())),
        crate::file::Range::Changes(2..=15),
        &[4, 8, 15],
    );
    let overlapping = import(
        Kind::Storage(Storage::Changes(entry.clone())),
        crate::file::Range::Changes(3..=6),
        &[4],
    );
    let (row, reads) = crate::import::history::point::tests::exact(
        receiver.core(),
        &entry,
        &key,
        10,
        &crate::store::Hold::Work(receiver.core().lease(10)),
        crate::import::history::point::Provenance::Reported,
        &mut shukuzo_core::memory::Charge::default(),
    );
    let row = row.unwrap().unwrap();
    assert_eq!(row.block, 8);
    assert_eq!(
        crate::file::storage(row.payload()).unwrap(),
        Some(StorageBytes::inline(8_u32.to_le_bytes().as_slice()))
    );
    assert_eq!(reads.iter().map(|read| read.file).collect::<Vec<_>>(), [overlapping, outer]);
}

/// A point below its row's block admits its changes file's reader, with its counter record,
/// before allocating it, and counts the page it reads.
#[test]
fn ranged_reads_are_admitted_and_counted() {
    let directory = shukuzo_test_utils::directory::scratch();
    let keys = [b"a", b"b"].map(|suffix| [&[0x12; 32][..], suffix].concat());
    let entry = Entry::Main(Entry::of(&keys[0]).into_owned());
    let receiver = crate::store::tests::warped(
        directory.path(),
        6,
        sp_storage::Storage {
            top: keys.iter().map(|key| (key.clone(), key.clone())).collect(),
            children_default: Default::default(),
        },
    );
    let rows: Vec<_> = keys
        .iter()
        .flat_map(|key| {
            [3, 5].map(|block| {
                crate::file::raw::storage(key, block, Some(StorageBytes::inline(key)), WORK)
                    .unwrap()
            })
        })
        .collect();
    let changes = Kind::Storage(Storage::Changes(entry.clone()));
    let file = record(&receiver, &changes, crate::file::Range::Changes(2..=5), &rows).file();
    let bytes = {
        let published = receiver.core().published.load_full();
        let pin = published
            .published
            .catalogue
            .get(&(changes.clone(), 2))
            .unwrap()
            .held(&receiver.chain().genesis_hash(), &changes);
        let (region, _) = pin.region().unwrap();
        pin.region_bytes(&region).unwrap()
    };
    let exact = |key: &[u8], refused: usize| {
        let admitted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&admitted);
        let (row, reads) = crate::import::history::point::tests::exact(
            receiver.core(),
            &entry,
            key,
            4,
            &crate::store::Hold::Work(receiver.core().lease(4)),
            crate::import::history::point::Provenance::Reported,
            &mut crate::tests::observed_charge(move |bytes| {
                observed.lock().unwrap().push(bytes);
                bytes != refused
            }),
        );
        (row, reads, Arc::try_unwrap(admitted).unwrap().into_inner().unwrap())
    };
    let refused = bytes + size_of::<crate::import::cursor::FileReads>();
    let (row, reads, admitted) = exact(&keys[0], refused);
    assert!(
        matches!(row, Err(ref error) if error.kind() == crate::ErrorKind::Exhausted),
        "{row:?}"
    );
    assert!(admitted.contains(&refused));
    assert!(reads.is_empty(), "no reader was built");
    for key in &keys {
        let (row, reads, _) = exact(key, usize::MAX);
        let row = row.unwrap().unwrap();
        assert_eq!((row.block, row.key()), (3, key.as_slice()));
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].file, file);
        assert_eq!(
            reads[0].payloads + reads[0].cached,
            1,
            "the one page holding the key's run with its value: {reads:?}"
        );
    }
}

#[test]
fn repair_excludes_an_open_of_the_replaced_inode() {
    for hold_descriptor in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let key = [0x10; 32];
        let kind = Kind::Storage(Storage::Snapshot(Entry::Main(Entry::of(&key).into_owned())));
        let range = crate::file::Range::Snapshot(0);
        let rows =
            [crate::file::raw::storage(&key, 0, Some(StorageBytes::inline(&[1; 8])), WORK)
                .unwrap()];
        let file = record(&store, &kind, range.clone(), &rows).file();
        let path = directory.path().join(file.name());
        let bytes = std::fs::read(&path).unwrap();
        drop(store);
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let mut damaged = bytes.clone();
        // The last byte of the directory, which a file's first reader consumes.
        let at = damaged.len() - crate::file::packed::directory::PACKED_FOOTER - 1;
        damaged[at] ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        // A capture opens its identity's descriptor, which the identity keeps.
        let opened = || Arc::clone(store.pin(&kind, 0).unwrap().identity());
        let previous = hold_descriptor.then(opened);
        let read = || store.pin(&kind, 0).and_then(|pin| pin.into_raw(WORK));
        let error = read().err().expect("reader must refuse a damaged directory");
        assert_eq!(error.kind(), crate::ErrorKind::Damaged);
        assert!(
            matches!(error, crate::StoreError::MalformedFile { file: found } if found == file),
            "{error:?}"
        );
        assert_eq!(read().err().unwrap().to_string(), error.to_string());
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
        assert!(!store.files(None, 0, u32::MAX).unwrap().contains(&crate::testing::KeptFile {
            kind: kind.clone(),
            from: 0,
            file
        }));
        assert_eq!(record(&store, &kind, range, &rows).file(), file);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        if let Some(previous) = previous {
            let replacement = opened();
            assert!(!Arc::ptr_eq(&previous, &replacement));
        }
        let _ = read().expect("closing replacement must reopen its new descriptor");
        assert!(store.files(None, 0, u32::MAX).unwrap().contains(&crate::testing::KeptFile {
            kind,
            from: 0,
            file
        }));
    }
}

/// A range merge replaces a key-order cursor's segment between its pages; the next page reads
/// the replacement after the last key the cursor delivered, so every key's version arrives once
/// and in key order.
#[test]
fn key_pages_resume_after_a_range_merge_replaces_segments() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let prefix = [73_u8; 32];
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let changes = Kind::Storage(Storage::Changes(entry.clone()));
    let mut native = Vec::new();
    let mut expected = Vec::new();
    for index in 0_u16..64 {
        let key = [prefix.as_slice(), &index.to_be_bytes()].concat();
        let block = 2 + u32::from(index) % 30;
        let value = index.to_le_bytes();
        native.push(
            crate::close::tests::change(
                crate::generation::KeyRef::Storage { child: None, key: &key },
                block,
                Some(StorageBytes::inline(&value)),
            )
            .unwrap(),
        );
        expected.push(
            crate::file::raw::storage(
                &key,
                block,
                Some(StorageBytes::inline(&value)),
                crate::file::READ_BYTES,
            )
            .unwrap(),
        );
    }
    crate::close::tests::segment_rows(&store, native).unwrap();
    crate::close::tests::snapshot(
        &store,
        Kind::Storage(Storage::Snapshot(entry.clone())),
        crate::file::Range::Snapshot(1),
        Vec::new(),
    );
    assert!(crate::close::tests::segment(&store, &changes, 2));
    let admit = shukuzo_core::memory::Charge::default();
    let mut cursor = crate::import::history::point::Rows::<crate::file::Row>::new(
        crate::import::history::point::Request {
            entry,
            block: 31,
            prefixes: Arc::from([prefix.to_vec()]),
            limit: crate::import::history::point::Limit { rows: 8, bytes: 32 << 10 },
            provenance: crate::import::history::point::Provenance::Reported,
            admit,
        },
        crate::store::Hold::Work(store.core().lease(31)),
        Arc::new(crate::state::kept::Publication::current(store.core())),
    );
    let mut found = cursor.next().unwrap().0.unwrap();
    assert_eq!(found, expected[..8]);
    // reason: the merge's Changes row takes the segment's catalogue key.
    crate::close::tests::snapshot(
        &store,
        changes.clone(),
        crate::file::Range::Changes(2..=31),
        expected.clone(),
    );
    assert!(!crate::close::tests::segment(&store, &changes, 2));
    for (rows, _) in cursor {
        found.extend(rows.unwrap());
    }
    assert_eq!(found, expected);
}

/// A store whose own blocks wrote a key answers a read below its finalized head with the newest
/// version at or before the read's block, while the range is open and after it closes.
#[test]
fn point_reads_below_the_finalized_head_stay_at_their_block() {
    let directory = shukuzo_test_utils::directory::scratch();
    let key = [0x10; 32];
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let store = crate::store::tests::keyed_through(directory.path(), 0);
    let chain = crate::store::backend::tests::Signed::new();
    let mut parent =
        sp_blockchain::HeaderBackend::header(&*store, store.head().unwrap().1).unwrap().unwrap();
    let commit = |parent: &shukuzo_core::block::Header, written: bool| {
        let (header, changes) = if written {
            chain.child(&store, parent, (&key, parent.number.to_le_bytes().to_vec()), &[])
        } else {
            (shukuzo_test_support::history::child(parent, parent.state_root), Vec::new())
        };
        let finalized = store
            .authority_set()
            .advance(core::slice::from_ref(&header), Some(&chain.justify(&header)))
            .unwrap()
            .unwrap();
        {
            let _import = store.import_lock().write();
            store
                .commit(
                    crate::Materialized::received(
                        &store.state().unwrap(),
                        header.clone(),
                        changes,
                        Vec::new(),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    finalized.justification(),
                )
                .unwrap();
        }
        store.close_all().unwrap();
        header
    };
    let read = |at: u32| {
        let (row, _) = crate::import::history::point::tests::exact(
            store.core(),
            &entry,
            &key,
            at,
            &crate::store::Hold::Work(store.core().lease(at)),
            crate::import::history::point::Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        row.unwrap().map(|row| row.block)
    };
    for number in 1..=16 {
        parent = commit(&parent, [1, 3, 4, 6, 8, 15].contains(&number));
    }
    assert_eq!((read(4), read(10)), (Some(4), Some(8)), "open range");
    for _ in 17..=40 {
        parent = commit(&parent, false);
    }
    assert_eq!((read(4), read(10)), (Some(4), Some(8)), "closed range");
}
