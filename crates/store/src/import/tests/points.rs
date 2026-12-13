use crate::Store;
use crate::file::{Kind, Storage};
use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_utils::directory::scratch;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::ChildInfo;
use sp_trie::MemoryDB;
use std::collections::BTreeMap;
use std::sync::Arc;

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
        let directory = scratch();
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
        // reason: the receiver's only state is at 6, the state after the last file's blocks.
        let last: Vec<_> = states[4]
            .iter()
            .map(|(key, StorageBytes { hashed: _, bytes })| (key.clone(), bytes.clone()))
            .collect();
        let storage = if child {
            sp_storage::Storage {
                top: BTreeMap::new(),
                children_default: std::collections::HashMap::from([(
                    child_info.storage_key().to_vec(),
                    sp_storage::StorageChild {
                        data: last.into_iter().collect(),
                        child_info: child_info.clone(),
                    },
                )]),
            }
        } else {
            sp_storage::Storage {
                top: last.into_iter().collect(),
                children_default: Default::default(),
            }
        };
        let receiver = crate::store::tests::warped(directory.path(), 6, storage);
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
        for block in [2, 3, 4, 5] {
            for (index, key) in keys.iter().enumerate() {
                for _ in 0..2 {
                    crate::probe::tests::clear(crate::probe::Site::FlatRowGot);

                    let (row, reads) = crate::import::history::point::tests::exact(
                        receiver.core(),
                        &receiver.chain().genesis_hash(),
                        &entry,
                        key,
                        block,
                        &crate::store::Hold::Work(receiver.core().lease(block)),
                        crate::import::history::point::Absent::Captured(None),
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
                    // The snapshot at 3 answers its own block before any row; elsewhere the
                    // block's range's changes file is read first: its version answers without
                    // the row, unless the snapshot at 3 is at or after it and serves it. A miss
                    // gets the row: key 1's deletion after block 2 leaves the snapshot at 1, and
                    // key 4 has none. Key 4 is past the changes file's last key, so its kept
                    // fences pass it with no read once a reader has read them.
                    assert_eq!(
                        crate::probe::tests::counted(crate::probe::Site::FlatRowGot),
                        usize::from(matches!((index, block), (1, 2) | (4, 2 | 4 | 5)))
                    );
                    let expected = match (index, block) {
                        (_, 3) => vec![at_snapshot],
                        (4, _) => Vec::new(),
                        (1, 2) => vec![changed, first_snapshot],
                        (0 | 1 | 3, 4) | (0 | 1, 5) => vec![changed, at_snapshot],
                        _ => vec![changed],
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
            &receiver.chain().genesis_hash(),
            &entry,
            &keys[0],
            4,
            &crate::store::Hold::Work(receiver.core().lease(4)),
            crate::import::history::point::Absent::Captured(None),
            crate::import::history::point::Provenance::Reported,
            &mut Arc::new(shukuzo_core::memory::Budget::new(1).unwrap()).charge(0).unwrap(),
        );
        assert!(matches!(refused, Err(error) if error.kind() == crate::ErrorKind::Exhausted));
        assert_eq!(reads, []);
    }
}

#[test]
fn accepted_overlapping_changes_select_latest_native_point_once() {
    let directory = scratch();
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
    receiver.core().cache.clear();
    crate::probe::tests::clear(crate::probe::Site::FlatRowGot);

    let (row, reads) = crate::import::history::point::tests::exact(
        receiver.core(),
        &receiver.chain().genesis_hash(),
        &entry,
        &key,
        4,
        &crate::store::Hold::Work(receiver.core().lease(4)),
        crate::import::history::point::Absent::Captured(None),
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
    // reason: the block's range's files hold the version, which answers without the row.
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::FlatRowGot), 0);
}

#[test]
fn overlapping_locations_select_the_exact_predecessor() {
    let directory = scratch();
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
        &receiver.chain().genesis_hash(),
        &entry,
        &key,
        10,
        &crate::store::Hold::Work(receiver.core().lease(10)),
        crate::import::history::point::Absent::Captured(None),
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
    let directory = scratch();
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
        let pin = published.published.catalogue[&(changes.clone(), 2)]
            .held(&receiver.chain().genesis_hash(), &changes);
        let (region, _) = pin.region().unwrap();
        pin.region_bytes(&region).unwrap()
    };
    let exact = |key: &[u8], refused: usize| {
        let admitted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&admitted);
        let (row, reads) = crate::import::history::point::tests::exact(
            receiver.core(),
            &receiver.chain().genesis_hash(),
            &entry,
            key,
            4,
            &crate::store::Hold::Work(receiver.core().lease(4)),
            crate::import::history::point::Absent::Captured(None),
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
        let directory = scratch();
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
        *damaged.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        // A capture opens its identity's descriptor, which the identity keeps.
        let opened = || Arc::clone(store.pin(&kind, 0).unwrap().identity());
        let previous = hold_descriptor.then(opened);
        let read = || store.pin(&kind, 0).and_then(|pin| pin.into_raw(WORK));
        let error = read().err().expect("reader must refuse damaged footer");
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

/// A per-call point read releases the publication it loaded once its selected file borrows the
/// record from a catalogue clone. Paused there while two later publications install, the first
/// removing that record, the read holds no publication, so only the current one lives, and the
/// clone alone keeps the removed record; the call's return releases the clone and its root.
enum Read {
    Paused,
    Completed(Box<Result<Option<crate::file::Row>, crate::StoreError>>),
}

#[test]
fn a_detached_catalogue_lives_only_for_its_call() {
    let directory = scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let key = [0x10; 32];
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
    let rows =
        [crate::file::raw::storage(&key, 0, Some(StorageBytes::inline(&[1; 8])), WORK).unwrap()];
    let _ = record(&store, &kind, crate::file::Range::Snapshot(0), &rows);
    let identity = Arc::downgrade(
        store.core().published.load().published.catalogue[&(kind.clone(), 0)].identity(),
    );
    // reason: the receiver outlives the scope's join, and both messages fit even on unwind.
    let (sent, received) = std::sync::mpsc::sync_channel(2);
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the paused reader and joins it before returning"
    )]
    std::thread::scope(|scope| {
        // reason: unwinding drops the sender before the scope joins the paused reader.
        let (resume, resumed) = std::sync::mpsc::sync_channel(1);
        let (store, entry) = (&store, &entry);
        let reading = scope.spawn(move || {
            let detached = sent.clone();
            crate::probe::tests::once_at(
                "Detached",
                |site| {
                    matches!(
                        site,
                        crate::probe::Site::Detached(Some(crate::probe::Seen(
                            crate::import::history::point::Selected::File { .. }
                        )))
                    )
                },
                move |_| {
                    detached.send(Read::Paused).unwrap();
                    resumed.recv().unwrap();
                },
            );
            let result = crate::import::history::point::tests::exact(
                store.core(),
                &store.chain().genesis_hash(),
                entry,
                &key,
                0,
                &crate::store::Hold::Work(store.core().lease(0)),
                crate::import::history::point::Absent::Captured(None),
                crate::import::history::point::Provenance::Applied,
                &mut shukuzo_core::memory::Charge::default(),
            )
            .0;
            sent.send(Read::Completed(Box::new(result))).unwrap();
        });
        match received
            .recv_timeout(core::time::Duration::from_secs(10))
            .expect("reader pauses or reports its result")
        {
            Read::Paused => {}
            Read::Completed(result) => {
                drop(result.unwrap());
                panic!("reader completed without detaching its catalogue");
            }
        }
        for removed in [true, false] {
            let _files = store.core().files.write();
            let write = store.core().db.begin_write().unwrap();
            let mut published = store.core().facts();
            if removed {
                published.remove(&(kind.clone(), 0));
            }
            {
                let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
                files.retain(|_, _| false).unwrap();
                for (key, kept) in published.catalogue.iter() {
                    let _ = files.insert(key, kept.record()).unwrap();
                }
            }
            store.commit_flushed(write, published).unwrap();
        }
        assert_eq!(
            store.core().publications.load(core::sync::atomic::Ordering::Relaxed),
            1,
            "the paused read holds no publication"
        );
        assert!(identity.upgrade().is_some(), "the catalogue clone keeps the removed record");
        resume.send(()).unwrap();
        match received
            .recv_timeout(core::time::Duration::from_secs(10))
            .expect("resumed reader reports its result")
        {
            Read::Paused => panic!("reader paused twice"),
            Read::Completed(result) => assert!(result.unwrap().is_some()),
        }
        reading.join().unwrap();
    });
    assert!(identity.upgrade().is_none(), "the call's return released the clone");
}

/// A range merge replaces a key-order cursor's segment between its pages; the next page reads
/// the replacement after the last key the cursor delivered, so every key's version arrives once
/// and in key order.
#[test]
fn key_pages_resume_after_a_range_merge_replaces_segments() {
    let directory = scratch();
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
        Arc::clone(store.core()),
        &store.chain().genesis_hash(),
        crate::import::history::point::Request {
            entry,
            block: 31,
            prefix: prefix.to_vec(),
            limit: crate::import::history::point::Limit { rows: 8, bytes: 32 << 10 },
            absent: crate::import::history::point::Absent::Captured(None),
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
    let directory = scratch();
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
            &store.chain().genesis_hash(),
            &entry,
            &key,
            at,
            &crate::store::Hold::Work(store.core().lease(at)),
            crate::import::history::point::Absent::Captured(None),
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
