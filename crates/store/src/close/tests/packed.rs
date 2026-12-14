use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use frame_metadata::v14;
use parity_scale_codec::Encode;
use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{self, Entry};
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, ChildStorageCollection, IterArgs, StorageCollection};
use sp_storage::{ChildInfo, StateVersion, well_known_keys};

use crate::file::{self, Kind, Storage};

type Files = BTreeMap<(Kind, u32), Vec<u8>>;
struct Disturbed {
    store: Arc<crate::Store>,
    original: Arc<parking_lot::Mutex<Option<Arc<crate::store::Committed>>>>,
    replacements: Arc<core::sync::atomic::AtomicUsize>,
}

impl Disturbed {
    /// Replaces the publication once the closing has synchronized its first output file,
    /// while its other files are still to be written, and restores it when the closing
    /// synchronizes its directory before recording them.
    fn new(store: &Arc<crate::Store>) -> (Self, crate::sync::testing::Observing) {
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
                    let successor =
                        observed.core().viewing(&successor, Arc::clone(&successor.view)).unwrap();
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
        (Self { store: Arc::clone(store), original, replacements }, observing)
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
        let expected = packed(width, true, false);
        assert_eq!(
            packed(width, true, true),
            expected,
            "every physical file retains its captured inputs at width {width}"
        );
    }
}
#[test]
fn closing_files_share_one_scratch_directory() {
    for blocks in [32, 64] {
        let _ = packed(blocks, false, false);
    }
}

fn receive(
    store: &crate::Store,
    header: &Header,
    main: StorageCollection,
    children: ChildStorageCollection,
    body: Vec<u8>,
) {
    let _import = store.import_lock().write();
    let block =
        crate::Materialized::received(&store.state().unwrap(), header.clone(), main, children)
            .unwrap();
    store.commit(block, body, None).unwrap();
}

#[test]
fn received_changes_match_the_head_through_child_removal() {
    let (_source, head) = crate::store::tests::history::starting();
    let (_target, replayed) = crate::store::tests::history::starting();
    let child = ChildInfo::new_default(b"child");
    let mut parent = head.chain().genesis().clone();
    let first = [&[7; 32][..], &[1]].concat();
    let second = [&[7; 32][..], &[2]].concat();
    let outside = [&[8; 32][..], &[1]].concat();
    let steps = [
        (
            vec![(b"short".to_vec(), Some(vec![1; 64])), (first.clone(), Some(vec![2; 64]))],
            vec![(b"key".to_vec(), Some(vec![3; 64]))],
        ),
        (
            vec![(outside.clone(), Some(vec![4])), (second.clone(), Some(vec![5]))],
            vec![(b"key".to_vec(), Some(vec![6]))],
        ),
        (
            vec![(first, None), (outside, None), (b"short".to_vec(), None)],
            vec![(b"key".to_vec(), None)],
        ),
        (vec![(second.clone(), None)], Vec::new()),
    ];
    for (mut main, child_rows) in steps {
        main.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let state = head.state().unwrap();
        let (root, transaction) = state.full_storage_root(
            main.iter().map(|(key, value)| (&key[..], value.as_deref())),
            [(&child, child_rows.iter().map(|(key, value)| (&key[..], value.as_deref())))]
                .into_iter(),
            StateVersion::V1,
        );
        drop(state);
        let header = shukuzo_test_support::history::child(&parent, root);
        let mut operation = head.begin_operation().unwrap();
        head.begin_state_operation(&mut operation, parent.hash()).unwrap();
        let value = child_rows.first().and_then(|(_, value)| value.clone());
        let children = if child_rows.is_empty() {
            Vec::new()
        } else {
            vec![(child.storage_key().to_vec(), child_rows)]
        };
        operation.update_db_storage(transaction).unwrap();
        operation.update_storage(main.clone(), children.clone()).unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        head.commit_operation(operation).unwrap();
        let expected = head.state().unwrap();
        let key = child.prefixed_storage_key();
        if !children.is_empty() {
            main.push((key.to_vec(), expected.storage(&key).unwrap()));
            main.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        }
        receive(&replayed, &header, main, children, shukuzo_test_support::history::empty_body());
        let actual = replayed.state().unwrap();
        assert_eq!(*expected.root(), root);
        assert_eq!(*actual.root(), root);
        assert_eq!(expected.merkle().unwrap(), actual.merkle().unwrap());
        for trie in [None, Some(&child)] {
            let rows = |state: &crate::BlockTrie| {
                let mut args = IterArgs::default();
                args.child_info = trie.cloned();
                state.pairs(args).unwrap().collect::<Result<Vec<_>, _>>().unwrap()
            };
            assert_eq!(rows(&expected), rows(&actual));
        }
        assert_eq!(actual.storage(&key).unwrap().is_some(), value.is_some());
        assert_eq!(actual.child_storage(&child, b"key").unwrap(), value);
        if header.number == 3 {
            assert_eq!(actual.storage(&second).unwrap(), Some(vec![5]));
        }
        parent = header;
    }
}

fn packed(blocks: u32, matching_snapshots: bool, disturb: bool) -> Files {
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
        vec![(well_known_keys::CODE.to_vec(), Some(code.clone())), (key(1), Some(1u32.encode()))],
    )]);
    chain.blocks_per_file = blocks;
    chain.headers[0].number = chain.blocks_per_file - 2;
    let directories =
        [shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch()];
    let [head, replayed] =
        directories.each_ref().map(|directory| chain.open(directory.path(), None));
    let (first, changes) = chain.child(&head, &chain.headers[0], (&key(1), 2u32.encode()), &[]);
    for store in [&head, &replayed] {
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
    let parent = head.state().unwrap().merkle().unwrap().clone();
    let scratch = || Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
    let head_scratch = scratch();
    let replayed_scratch = scratch();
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
    let from = first.number + 1;
    let mut last = first.clone();
    for number in from..from + chain.blocks_per_file {
        let mut changes = if number == from {
            vec![
                (key(1), None),
                (key(2), Some(3u32.encode())),
                (b"another".to_vec(), Some(vec![9; 40_000])),
            ]
        } else if matching_snapshots {
            vec![(b"every".to_vec(), Some(number.encode()))]
        } else {
            Vec::new()
        };
        if matching_snapshots && number > from {
            changes.push((key(3), if number % 2 == 1 { Some(number.encode()) } else { None }));
        }
        let state = head.state().unwrap();
        let (root, _) = state.storage_root(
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

        crate::store::tests::import(
            &head,
            &header,
            changes.clone(),
            body.clone(),
            NewBlockState::Final,
        )
        .unwrap();
        receive(&replayed, &header, changes, Vec::new(), body.encode());
        assert_eq!(
            head.state().unwrap().merkle().unwrap(),
            replayed.state().unwrap().merkle().unwrap()
        );
        for store in [&head, &replayed] {
            if !matching_snapshots {
                let read = store.core().db.begin_read().unwrap();
                let blocks = read.open_table(crate::block::BLOCKS).unwrap();
                let (_, row) =
                    crate::block::at(&blocks, header.number, Some(header.number)).unwrap().unwrap();
                assert_eq!(row.value().body, Some(false));
            }
            if (number + 1).is_multiple_of(crate::store::SEGMENT_BLOCKS)
                && !store.chain().is_file_range_end(number)
            {
                assert_eq!(store.close().unwrap(), None);
            }
        }
        last = header;
    }

    for store in [&head, &replayed] {
        let closing = store.closing().lock();
        while store.drain(&closing, Some(last.number)).unwrap() {}
    }
    let observing = (observe(&head, &head_scratch), observe(&replayed, &replayed_scratch));
    let writes = &replayed.core().writes;
    let before = (writes.history_syncs.get(), writes.directory_syncs.get());
    {
        let _closing = replayed.closing().lock();
        assert_eq!(
            crate::close::close(&replayed).unwrap(),
            Some(file::Range::Changes(from..=last.number))
        );
    }
    let synced = writes.history_syncs.get() - before.0;
    assert!(synced > 1, "the replay records {synced} files");
    assert_eq!(
        writes.directory_syncs.get() - before.1,
        1,
        "a replay's closing syncs its {synced} files, then their directory once"
    );
    {
        let merkle = Kind::Chain(file::Chain::Merkle);
        let published = replayed.core().published.load_full();
        let record = published.published.catalogue.get(&(merkle.clone(), from)).unwrap();
        let bytes =
            std::fs::read(replayed.core().directory.join(record.record().file.name())).unwrap();
        let (_, _, rows) = crate::close::tests::selected_native(&bytes, Some((&merkle, from)));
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
            "the range's Merkle file opens with the replay's starting inventory"
        );
    }
    let disturbed = disturb.then(|| Disturbed::new(&head));
    {
        let _closing = head.closing().lock();
        assert_eq!(
            crate::close::close(&head).unwrap(),
            Some(file::Range::Changes(from..=last.number))
        );
    }
    if let Some((disturbed, _)) = &disturbed {
        disturbed.restored();
    }
    drop(disturbed);
    drop(observing);
    if !matching_snapshots {
        let counts = (head_scratch.lock().len(), replayed_scratch.lock().len());
        println!(
            "closing blocks={blocks} head_scratch_directories={} replayed_scratch_directories={}",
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
                !crate::close::tests::segment(store, kind, *start)
                    && (*start == from || *start == last.number)
            })
            .collect::<BTreeMap<_, _>>()
    };
    let actual = files(&replayed);
    let expected = files(&head);
    let physical = actual.values().map(|record| record.file.hash()).collect::<BTreeSet<_>>();
    assert_eq!(synced, physical.len() as u64, "each physical output is synchronized once");
    if matching_snapshots {
        let rows = |store: &crate::Store, key: &(Kind, u32), record: &file::Record| {
            let bytes = std::fs::read(store.core().directory.join(record.file.name())).unwrap();
            crate::close::tests::selected_native(&bytes, Some((&key.0, key.1))).2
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
            let actual = rows(&replayed, key, actual);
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
                    "region {key:?}: replayed={}, head={}",
                    actual.is_some(),
                    expected.is_some()
                ),
            }
        }
        let mut kinds = BTreeMap::<_, BTreeSet<_>>::new();
        for ((kind, _), record) in &actual {
            let _ =
                kinds.entry(file::packed::Kind::of(kind)).or_default().insert(record.file.hash());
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
        assert!(
            actual
                .keys()
                .any(|(kind, _)| matches!(kind, Kind::Storage(Storage::Changes(Entry::Index(_))))),
            "Index changes are written"
        );
        assert!(
            !actual
                .keys()
                .any(|(kind, _)| matches!(kind, Kind::Storage(Storage::Snapshot(Entry::Index(_))))),
            "no Index snapshot is written within the range"
        );
        assert!(
            kinds.values().all(|files| files.len() == 1),
            "each physical output kind is written once: {kinds:?}"
        );
        for record in actual.values() {
            assert_eq!(
                std::fs::read(replayed.core().directory.join(record.file.name())).unwrap(),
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
        "replayed changes share one physical file"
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
            std::fs::read(replayed.core().directory.join(record.file.name())).unwrap(),
            std::fs::read(head.core().directory.join(record.file.name())).unwrap()
        );
    }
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
                    snapshot_rows(&replayed, kind, record),
                    snapshot_rows(&head, kind, held),
                    "{kind:?}"
                );
            }
            None => panic!("missing snapshot {entry:?}"),
        }
    }
    assert!(
        expected.keys().all(|key| actual.contains_key(key)),
        "the replay selects every snapshot the head selects"
    );
    for store in [&head, &replayed] {
        let state = store.state_at(last.hash(), TrieCacheContext::Trusted).unwrap();
        assert_eq!(state.storage(&key(1)).unwrap(), None);
        assert_eq!(state.storage(&key(2)).unwrap(), Some(3u32.encode()));
        assert_eq!(state.storage(b"another").unwrap(), Some(vec![9; 40_000]));
    }
    actual
        .into_iter()
        .map(|(key, record)| {
            let bytes = std::fs::read(replayed.core().directory.join(record.file.name())).unwrap();
            (key, bytes)
        })
        .collect()
}

#[test]
fn closing_keeps_empty_sources_and_membership_across_a_restart_and_upgrade() {
    for upgrade in [false, true] {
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
        let mut chain = crate::store::tests::Signed::bootstrapped(vec![(
            None,
            vec![(well_known_keys::CODE.to_vec(), Some(code)), (key.clone(), Some(7u32.encode()))],
        )]);
        let directory = shukuzo_test_utils::directory::scratch();

        chain.headers[0].number = 30;
        chain.blocks_per_file = 32;
        let mut store = chain.open(directory.path(), None);
        let mut parent = chain.headers[0].clone();
        for value in [9u32, 11] {
            crate::probe::tests::clear(crate::probe::Site::CatalogueRead);
            let mut changes = vec![(key.clone(), Some(value.encode()))];
            if upgrade && value == 9 {
                changes.push((well_known_keys::CODE.to_vec(), Some(upgraded.clone())));
            }
            let state = store.state().unwrap();
            let (root, _) = state.storage_root(
                changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                StateVersion::V1,
            );
            drop(state);
            let header = shukuzo_test_support::history::child(&parent, root);
            crate::store::tests::import(&store, &header, changes, Vec::new(), NewBlockState::Final)
                .unwrap();

            parent = header;
            if value == 11 {
                crate::store::tests::history::extend(&store, parent.clone(), 63);
            }
            store.close_all().unwrap();
            // The first point closes both the typed snapshot and the range ending there.
            let expected = if value == 9 { 2 } else { 1 };
            assert_eq!(crate::probe::tests::counted(crate::probe::Site::CatalogueRead), expected);
            drop(store);
            store = chain.reopen_pruned(directory.path(), crate::pruning::Pruning::default());
            let state = store.state().unwrap();
            assert_eq!(state.storage(&key).unwrap(), Some(value.encode()));
            if upgrade {
                assert_eq!(state.storage(well_known_keys::CODE).unwrap().as_ref(), Some(&upgraded));
                assert_eq!(state.runtime_version().unwrap().spec_version, 2);
                let before =
                    store.state_at(chain.headers[0].hash(), TrieCacheContext::Trusted).unwrap();
                assert_eq!(before.runtime_version().unwrap().spec_version, 1);
            }
        }
        let captured = store.capture().unwrap();
        let indices = captured
            .records()
            .filter(|crate::testing::RecordEntry { kind, from: _, record }| {
                matches!(kind, Kind::Storage(Storage::Changes(Entry::Index(_))))
                    && record.range.blocks().contains(&parent.number)
            })
            .map(|crate::testing::RecordEntry { kind: _, from: _, record }| {
                record.writes.iter().map(|(_, count)| *count).sum::<u64>()
            })
            .collect::<Vec<_>>();
        assert_ne!(indices, Vec::<u64>::new());
        assert!(indices.iter().all(|count| *count == 0), "index writes: {indices:?}");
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
}
