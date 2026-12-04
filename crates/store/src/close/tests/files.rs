//! The closing writer's file format over committed rows written directly, at blocks and over
//! ranges closing alone never reaches.

use std::sync::Arc;

use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_utils::directory::Scratch;
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

use crate::Store;
use crate::close::tests::{native, segment_rows, written};
use crate::file::{self, Kind, raw};
use crate::store::RESUME;

type Payload<'a> = StorageBytes<&'a [u8]>;
type Key<'a> = (&'a [u8], &'a [u8], u32);
type Change<'a> = (Key<'a>, Option<Payload<'a>>);
type Row = (Vec<u8>, u32, Option<StorageBytes<Vec<u8>>>);

/// A store whose committed open rows are `rows`.
/// The per-block logical writes of a file this closing wrote, read from its block column.
fn counts(store: &Store, file: crate::File) -> crate::close::snapshot::Counts {
    let budget = Arc::new(shukuzo_core::memory::Budget::new(64 << 20).unwrap());
    let mut workspace = budget.charge(0).unwrap();
    crate::close::tests::counted(
        &mut crate::close::tests::persisted(store, file, &mut workspace).unwrap(),
    )
    .unwrap()
}

fn store(rows: &[Change<'_>]) -> (Scratch, Arc<Store>) {
    store_with_blocks_per_file(rows, 32)
}

pub(crate) fn store_with_blocks_per_file(
    rows: &[Change<'_>],
    blocks_per_file: u32,
) -> (Scratch, Arc<Store>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::store::tests::open_with_blocks_per_file(
        directory.path(),
        &[shukuzo_test_support::spec::small_genesis()],
        blocks_per_file,
    );
    let rows = rows
        .iter()
        .map(|&((child, key, number), value)| {
            let child = if !child.is_empty() {
                Some(child.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX).unwrap())
            } else {
                None
            };
            crate::close::tests::change(
                crate::generation::KeyRef::Storage { child, key },
                number,
                value,
            )
            .unwrap()
        })
        .collect();
    segment_rows(&store, rows).unwrap();
    (directory, store)
}

fn read(bytes: Vec<u8>) -> Vec<Row> {
    native(&bytes)
        .2
        .into_iter()
        .map(|row| {
            let value = match row.payload()[0] {
                0 => {
                    assert_eq!(row.payload().len(), 1);
                    None
                }
                tag @ (1 | 2) => {
                    let length =
                        u32::from_le_bytes(row.payload()[1..5].try_into().unwrap()) as usize;
                    assert_eq!(row.payload().len(), length + 5);
                    Some(StorageBytes { hashed: tag == 2, bytes: row.payload()[5..].to_vec() })
                }
                _ => panic!("invalid native storage tag"),
            };
            (row.key().to_vec(), row.block, value)
        })
        .collect()
}

#[test]
fn changes_file_round_trips() {
    let prefix = [9; 32];
    let key = [prefix.as_slice(), b"a"].concat();
    let empty = [prefix.as_slice(), b"b"].concat();
    let last = [prefix.as_slice(), b"z"].concat();
    let other = [10; 32];
    let inline = [1; 64];
    let hashed = [2; 64];
    let child = ChildInfo::new_default(b"child").prefixed_storage_key();
    let values: Vec<_> = (5_u32..4096)
        .map(|number| {
            if number <= 6 {
                return b"same".to_vec();
            }
            (0_u32..4)
                .flat_map(|part| {
                    sp_crypto_hashing::blake2_256(
                        &[(number / 2).to_le_bytes(), part.to_le_bytes()].concat(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let mut rows = vec![
        ((b"".as_slice(), key.as_slice(), 1), Some(StorageBytes::inline(inline.as_slice()))),
        ((b"", key.as_slice(), 2), Some(StorageBytes::hashed(hashed.as_slice()))),
        ((b"", key.as_slice(), 3), None),
        ((b"", empty.as_slice(), 4), Some(StorageBytes::inline(b"".as_slice()))),
        ((b"", last.as_slice(), u32::MAX), Some(StorageBytes::inline(b"last".as_slice()))),
        ((b"", other.as_slice(), 1), Some(StorageBytes::inline(b"other".as_slice()))),
        ((child.as_slice(), key.as_slice(), 1), Some(StorageBytes::inline(b"child".as_slice()))),
    ];
    for (number, value) in (5..4096).zip(&values) {
        rows.push(((b"", empty.as_slice(), number), Some(StorageBytes::inline(value.as_slice()))));
    }
    let (_directory, store) = store_with_blocks_per_file(&rows, 4096);
    let per_file = store.chain().blocks_per_file();
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
    let output = written(&store, &kind, 1..=per_file - 1).unwrap().unwrap();
    assert!(output.len() > 64 << 10, "encoded Changes bytes: {}", output.len());
    let (found, range, encoded) = native(&output);
    assert_eq!(found, kind);
    assert_eq!(range, file::Range::Changes(1..=per_file - 1));
    assert_eq!(encoded.len(), per_file as usize - 1);
    let mut expected = vec![
        (key.clone(), 1, Some(StorageBytes::inline(inline.to_vec()))),
        (key.clone(), 2, Some(StorageBytes::hashed(hashed.to_vec()))),
        (key.clone(), 3, None),
        (empty.clone(), 4, Some(StorageBytes::inline(Vec::new()))),
    ];
    expected.extend(
        (5..4096)
            .zip(values)
            .map(|(number, value)| (empty.clone(), number, Some(StorageBytes::inline(value)))),
    );
    assert_eq!(read(output), expected);
    let last_output = written(&store, &kind, u32::MAX..=u32::MAX).unwrap().unwrap();
    assert_eq!(native(&last_output).1, file::Range::Changes(u32::MAX..=u32::MAX));
    assert_eq!(
        read(last_output),
        vec![(last.clone(), u32::MAX, Some(StorageBytes::inline(b"last".to_vec())))]
    );
    let state = store.state().unwrap();
    let mut output = std::fs::File::open("/dev/null").unwrap();
    let error = crate::close::write(
        &store,
        &state,
        crate::close::Region { kind: &kind, rows: None },
        file::Range::Changes(1..=per_file - 1),
        &mut output,
        None,
    )
    .expect_err("read-only output must fail");
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert!(crate::availability::tests::caused_by::<std::io::Error>(&error), "{error:?}");
}

/// A Changes region holds its entry's keys alone, and its file range's versions alone: a closing
/// merges the kept segments of a file range whole.
#[test]
fn changes_stay_within_the_entry_and_range() {
    let child = ChildInfo::new_default(b"a");
    let next = ChildInfo::new_default(b"ab");
    let namespace = child.prefixed_storage_key();
    let next_namespace = next.prefixed_storage_key();
    let root = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"a"].concat();
    let (_directory, store) = store(&[
        ((b"", b"a", 1), Some(StorageBytes::inline(b"short"))),
        ((b"", b"ab", 1), Some(StorageBytes::inline(b"longer"))),
        ((b"", root.as_slice(), 1), Some(StorageBytes::inline(b"root"))),
        ((namespace.as_slice(), b"key", 1), Some(StorageBytes::inline(b"child"))),
        ((namespace.as_slice(), b"key", 33), None),
        ((next_namespace.as_slice(), b"key", 1), Some(StorageBytes::inline(b"next child"))),
    ]);
    for (entry, expected) in [
        (
            Entry::Main(Entry::of(b"a").into_owned()),
            (b"a".to_vec(), 1, Some(StorageBytes::inline(b"short".to_vec()))),
        ),
        (
            Entry::Child(child.storage_key().into()),
            (b"key".to_vec(), 1, Some(StorageBytes::inline(b"child".to_vec()))),
        ),
        (
            Entry::Main(Entry::of(&root).into_owned()),
            (root.clone(), 1, Some(StorageBytes::inline(b"root".to_vec()))),
        ),
    ] {
        let output = written(&store, &Kind::Storage(file::Storage::Changes(entry.clone())), 1..=1)
            .unwrap()
            .unwrap();
        assert_eq!(read(output), vec![expected]);
    }
    for (entry, range) in [
        (Entry::Main(Entry::of(b"a").into_owned()), 33..=33),
        (Entry::Main(Entry::of(b"absent").into_owned()), 1..=2),
    ] {
        assert!(
            written(&store, &Kind::Storage(file::Storage::Changes(entry.clone())), range)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn snapshot_preserves_point_state_and_empty_entries() {
    let (_directory, current) = store(&[]);
    let child = ChildInfo::new_default(b"a");
    let next_child = ChildInfo::new_default(b"ab");
    let child_root = child.prefixed_storage_key();
    let prefix = [7; 32];
    let key = [prefix.as_slice(), b"key"].concat();
    let merkle = crate::store::tests::stated(&current, |write| {
        let mut table = crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
        for (key, value) in [
            (b"a".as_slice(), StorageBytes::inline(b"short".as_slice())),
            (b"ab".as_slice(), StorageBytes::inline(b"longer".as_slice())),
            (child_root.as_slice(), StorageBytes::inline(b"root".as_slice())),
            (key.as_slice(), StorageBytes::hashed([9; 64].as_slice())),
        ] {
            crate::state::flat::tests::set(
                &mut table,
                &key,
                Some(value),
                crate::state::flat::History::at(0),
            );
        }
        let mut children =
            crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
        crate::state::flat::tests::set(
            &mut children,
            &(child_root.as_slice(), b"key".as_slice()),
            Some(StorageBytes::inline(b"".as_slice())),
            crate::state::flat::History::at(0),
        );
        crate::state::flat::tests::set(
            &mut children,
            &(next_child.prefixed_storage_key().as_slice(), b"key".as_slice()),
            Some(StorageBytes::inline(b"neighbour".as_slice())),
            crate::state::flat::History::at(0),
        );
        crate::state::tests::merkle(&table).unwrap().0
    });
    let write = current.core().db.begin_write().unwrap();
    let _ = write.open_table(RESUME).unwrap().insert(0, (0, [0; 32])).unwrap();
    current.commit_flushed(write, current.core().facts()).unwrap();
    crate::store::tests::overlay(&current, merkle);
    for (entry, expected) in [
        (
            Entry::Main(Entry::of(b"a").into_owned()),
            vec![(b"a".to_vec(), 0, Some(StorageBytes::inline(b"short".to_vec())))],
        ),
        (
            Entry::Main(Entry::of(&prefix).into_owned()),
            vec![(key.clone(), 0, Some(StorageBytes::hashed(vec![9; 64])))],
        ),
        (
            Entry::Main(Entry::of(child_root.as_slice()).into_owned()),
            vec![(child_root.to_vec(), 0, Some(StorageBytes::inline(b"root".to_vec())))],
        ),
        (
            Entry::Child(child.storage_key().into()),
            vec![(b"key".to_vec(), 0, Some(StorageBytes::inline(Vec::new())))],
        ),
        (Entry::Main(Entry::of(b"absent").into_owned()), Vec::new()),
    ] {
        let output = written(&current, &Kind::Storage(file::Storage::Snapshot(entry)), 0..=0)
            .unwrap()
            .unwrap();
        let (_, range, rows) = native(&output);
        assert_eq!(rows.len(), expected.len());
        assert_eq!(range, file::Range::Snapshot(0));
        assert_eq!(read(output), expected);
    }
    let write = current.core().db.begin_write().unwrap();
    let _ = write.open_table(RESUME).unwrap().insert(0, (u32::MAX, [0; 32])).unwrap();
    let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (u32::MAX, 0)).unwrap();
    current.commit_flushed(write, current.core().facts()).unwrap();
    crate::store::tests::stated(&current, |write| {
        crate::store::tests::applied(write, u32::MAX);
    });
    let output = written(
        &current,
        &Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned()))),
        u32::MAX..=u32::MAX,
    )
    .unwrap()
    .unwrap();
    assert_eq!(native(&output).1, file::Range::Snapshot(u32::MAX));
    assert_eq!(read(output)[0].1, u32::MAX);
}

fn head(store: &Store, number: u32, values: &[(Vec<u8>, bool, Vec<u8>)]) {
    let merkle = shukuzo_core::merkle::MerkleValues::new(
        values
            .iter()
            .map(|(key, hashed, value)| shukuzo_core::merkle::Row {
                entry: Entry::of(key).into_owned(),
                value: StorageBytes { hashed: *hashed, bytes: value.clone() },
            })
            .collect(),
    )
    .unwrap();
    let header = shukuzo_core::block::Header {
        number,
        parent_hash: Default::default(),
        state_root: merkle.root(),
        extrinsics_root: Default::default(),
        digest: Default::default(),
    };
    let write = store.core().db.begin_write().unwrap();
    crate::block::insert(
        &mut write.open_table(crate::block::BLOCKS).unwrap(),
        &mut write.open_table(crate::block::BODIES).unwrap(),
        &header.hash(),
        &header,
        None,
        [],
        0,
    )
    .unwrap();
    {
        let mut table = write.open_table(crate::store::MERKLE).unwrap();
        table.retain(|_, _| false).unwrap();
        for (key, hashed, value) in values {
            let _ = table
                .insert(key.as_slice(), StorageBytes { hashed: *hashed, bytes: value.as_slice() })
                .unwrap();
        }
    }

    let _ = write.open_table(RESUME).unwrap().insert(0, (number, header.hash().0)).unwrap();
    let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (number, 0)).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    crate::store::tests::overlay(store, merkle);
    let mut published = store.core().facts();
    published.held = crate::state::held::tests::over(number);
    store.core().install(store.core().opened(published).unwrap());
}

#[test]
fn global_files_preserve_their_rows() {
    let (_directory, producer) = store(&[]);
    let snapshot = vec![
        (b"a".to_vec(), false, b"snapshot".to_vec()),
        (b"c".to_vec(), false, b"unchanged".to_vec()),
    ];
    head(&producer, 1, &snapshot);
    // reason: a range merge reads whole segments, so the block after the range is its own.
    for changes in [
        vec![
            (b"a".as_slice(), 2, None),
            // reason: a hashed Merkle value is its 32-byte hash.
            (b"a", 3, Some(StorageBytes::hashed([7; 32].as_slice()))),
            (b"d", 2, Some(StorageBytes::inline(b"new".as_slice()))),
        ],
        vec![
            (b"a", 4, Some(StorageBytes::inline(b"outside".as_slice()))),
            (b"e", u32::MAX, Some(StorageBytes::inline(b"last".as_slice()))),
        ],
    ] {
        segment_rows(
            &producer,
            changes
                .into_iter()
                .map(|(key, number, value)| {
                    crate::close::tests::change(
                        crate::generation::KeyRef::Merkle(key),
                        number,
                        value,
                    )
                    .unwrap()
                })
                .collect(),
        )
        .unwrap();
    }
    let output = written(&producer, &Kind::Chain(file::Chain::Merkle), 2..=3).unwrap().unwrap();
    assert_eq!(native(&output).1, file::Range::Changes(2..=3));
    assert_eq!(
        read(output),
        vec![
            (b"a".to_vec(), 1, Some(StorageBytes::inline(b"snapshot".to_vec()))),
            (b"a".to_vec(), 2, None),
            (b"a".to_vec(), 3, Some(StorageBytes::hashed([7; 32].to_vec()))),
            (b"c".to_vec(), 1, Some(StorageBytes::inline(b"unchanged".to_vec()))),
            (b"d".to_vec(), 2, Some(StorageBytes::inline(b"new".to_vec()))),
        ]
    );
    head(&producer, u32::MAX - 1, &snapshot);
    // reason: the last range's segment covers its file range from the start.
    let last = u32::MAX / producer.chain().blocks_per_file() * producer.chain().blocks_per_file();
    let output =
        written(&producer, &Kind::Chain(file::Chain::Merkle), last..=u32::MAX).unwrap().unwrap();
    assert_eq!(native(&output).1, file::Range::Changes(last..=u32::MAX));
    assert!(read(output).iter().any(|row| row.0 == b"e" && row.1 == u32::MAX));
    head(&producer, u32::MAX, &snapshot);
    let revision = producer.revision();
    let write = producer.core().db.begin_write().unwrap();
    for number in [0_u32, 2, 3, 4] {
        let header = shukuzo_core::block::Header {
            number,
            parent_hash: Default::default(),
            state_root: Default::default(),
            extrinsics_root: Default::default(),
            digest: Default::default(),
        };
        let proofs = if number % 2 == 0 {
            Some((sp_consensus_grandpa::GRANDPA_ENGINE_ID, b"proof".as_slice()))
        } else {
            None
        };
        crate::block::insert(
            &mut write.open_table(crate::block::BLOCKS).unwrap(),
            &mut write.open_table(crate::block::BODIES).unwrap(),
            &header.hash(),
            &header,
            None,
            proofs,
            revision,
        )
        .unwrap();
    }
    producer.commit_flushed(write, producer.core().facts()).unwrap();
    let kind = Kind::Chain(file::Chain::Block);
    let output = written(&producer, &kind, 2..=3).unwrap().unwrap();
    let (found, range, rows) = native(&output);
    assert_eq!(found, kind);
    assert_eq!(range, file::Range::Changes(2..=3));
    assert_eq!(rows.iter().map(|row| row.block).collect::<Vec<_>>(), [2, 3]);
    for row in rows {
        assert_eq!(row.key(), row.block.to_be_bytes());
        let length = u32::from_le_bytes(row.payload()[..4].try_into().unwrap()) as usize;
        let header: shukuzo_core::block::Header =
            shukuzo_core::scale::decode_all(&row.payload()[4..4 + length]).unwrap();
        assert_eq!(header.number, row.block);
        let facts = &row.payload()[4 + length..];
        if row.block == 2 {
            assert_eq!(facts[0], 1);
            let length = u32::from_le_bytes(facts[1..5].try_into().unwrap()) as usize;
            let proofs: crate::block::Proofs =
                shukuzo_core::scale::decode_all(&facts[5..5 + length]).unwrap();
            assert_eq!(
                proofs,
                vec![(revision, (sp_consensus_grandpa::GRANDPA_ENGINE_ID, b"proof".to_vec()))]
            );
            assert_eq!(&facts[5 + length..], b"");
        } else {
            assert_eq!(facts, &[0]);
        }
    }
    let output = written(&producer, &kind, u32::MAX..=u32::MAX).unwrap().unwrap();
    assert_eq!(native(&output).1, file::Range::Changes(u32::MAX..=u32::MAX));
    assert!(written(&producer, &kind, 5..=6).unwrap().is_none());
    assert_eq!(native(&written(&producer, &kind, 0..=0).unwrap().unwrap()).2.len(), 1);
    let (_directory, empty) = store(&[]);
    head(&empty, 0, &[]);
    crate::close::tests::segment_through(&empty, 1).unwrap();
    let output = written(&empty, &Kind::Chain(file::Chain::Merkle), 1..=1).unwrap().unwrap();
    assert_eq!(read(output), []);
}

#[test]
fn closing_writer_preserves_rejected_input_rows() {
    let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"key").into_owned())));
    let binding =
        file::tests::binding(Default::default(), &kind, &file::Range::Changes(1..=1)).unwrap();
    for exhausted in [false, true] {
        let failure = || {
            if exhausted {
                crate::StoreError::InsufficientMemory
            } else {
                crate::StoreError::Decode(parity_scale_codec::Error::from("invalid source row"))
            }
        };
        let mut output = tempfile::NamedTempFile::new().unwrap();
        let pending = shukuzo_test_utils::directory::scratch();
        let error = file::packed::Packed::new(
            output.as_file_mut(),
            pending.path(),
            &binding,
            file::Domain { first: 1, last: 1 },
            64 << 20,
        )
        .unwrap()
        .append(
            file::packed::RegionKey::of(&kind, &file::Range::Changes(1..=1)),
            file::Domain { first: 1, last: 1 },
            file::packed::Arrays::Absent,
            raw::paged::Source::Rows(&mut |_| Err(failure())),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), failure().kind());
        assert_eq!(format!("{error}"), format!("{}", failure()));
    }
}

#[test]
fn closing_writer_propagates_empty_file_output_failure() {
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"key").into_owned())));
    let binding =
        file::tests::binding(Default::default(), &kind, &file::Range::Snapshot(1)).unwrap();
    let key = file::packed::RegionKey::of(&kind, &file::Range::Snapshot(1));
    let mut complete = tempfile::NamedTempFile::new().unwrap();
    let pending = shukuzo_test_utils::directory::scratch();
    let (_, _, mut finished) = file::packed::Packed::new(
        complete.as_file_mut(),
        pending.path(),
        &binding,
        file::Domain { first: 1, last: 1 },
        64 << 20,
    )
    .unwrap()
    .push(key.clone(), file::Domain { first: 1, last: 1 }, &[])
    .unwrap()
    .finish()
    .unwrap();
    let (region, facts) = finished.next().unwrap().unwrap();
    assert_eq!(facts.blocks.values().sum::<u32>(), 0);
    let bytes = std::fs::read(complete.path()).unwrap();
    assert!(bytes.len() > 4 && bytes.len() <= 64 << 10);
    // reason: the writer's own output is one region read through its directory's descriptor.
    let reader = raw::Pages::from_checked_region(
        file::Input::Shared(Arc::new(complete.reopen().unwrap())),
        &region,
        None,
        64 << 20,
    )
    .unwrap();
    assert_eq!(
        crate::tests::read_rows(raw::paged::rows::KeyRows::new(reader, 1..=1, None)).unwrap(),
        []
    );
    let refused = tempfile::NamedTempFile::new().unwrap();
    let mut output = std::fs::File::open(refused.path()).unwrap();
    let error = crate::tests::write_rows(
        &mut output,
        &binding,
        key,
        file::Domain { first: 1, last: 1 },
        &[],
        64 << 20,
    )
    .expect_err("empty native file output failure must propagate");
    assert_eq!(error.kind(), crate::ErrorKind::Backend);
    assert!(crate::availability::tests::caused_by::<std::io::Error>(&error), "{error:?}");
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the keeper owns the thread that checks received-pool progress and releases the blocked import worker before joining"
)]
fn closing_tasks_overlap_on_the_received_pool() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use core::time::Duration;
    use std::collections::BTreeSet;

    use parity_scale_codec::Encode as _;

    let (directory, store) = store(&[]);
    let state = store.state().unwrap();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(2)
        .thread_name(|thread| format!("closing-task-{thread}"))
        .build()
        .unwrap();
    let entries = ["Left0", "Left1"].map(|name| {
        Entry::Index(scale_info::Path { segments: vec!["native".to_owned(), name.to_owned()] })
    });
    let key =
        (vec![7_u8], Entry::Main(Entry::of(b"entry").into_owned()), Vec::<u8>::new()).encode();
    let rows = [
        vec![crate::import::Row {
            key: key.clone(),
            block: 1,
            value: Some(StorageBytes::inline(Vec::new())),
        }],
        vec![crate::import::Row { key, block: 2, value: None }],
    ];
    let range = 1..=31;
    let pending = directory.path().join("pending");
    let active = Arc::new(parking_lot::Mutex::new((0usize, BTreeSet::new())));
    let overlap = Arc::new(AtomicUsize::new(0));
    let changed = Arc::new(parking_lot::Condvar::new());
    let held = Arc::clone(&active);
    let simultaneous = Arc::clone(&overlap);
    let wake = Arc::clone(&changed);
    let observer: crate::sync::testing::Observer = Arc::new(move |_, path, _| {
        if path.parent() != Some(pending.as_path()) {
            return;
        }
        let mut active = held.lock();
        active.0 += 1;
        let _ = active.1.insert(std::thread::current().name().unwrap_or("").to_owned());
        let _ = simultaneous.fetch_max(active.0, Ordering::Relaxed);
        let _ = wake.notify_all();
        while simultaneous.load(Ordering::Relaxed) < 2 {
            if wake.wait_for(&mut active, Duration::from_secs(5)).timed_out() {
                break;
            }
        }
        active.0 -= 1;
    });
    let observing = crate::sync::testing::observe(directory.path(), observer);
    let (entered, blocked) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    crate::store::tests::pool(&store).spawn(move || {
        entered.send(()).unwrap();
        wait.recv().unwrap();
    });
    blocked.recv_timeout(Duration::from_secs(5)).unwrap();
    let (done, completion) = std::sync::mpsc::channel();
    let writing = crate::close::Writing::new(&store).unwrap();
    let backing = crate::close::Backing {
        state: &state,
        inventory: state.merkle().unwrap(),
        flat: Some(&state),
        spilled: None,
    };
    let result = std::thread::scope(|scope| {
        let job = scope.spawn(|| {
            let result = crate::close::workers(
                &pool,
                entries.iter().zip(&rows).collect(),
                |(entry, rows)| {
                    crate::close::written_file(
                        &writing,
                        &store.core().published.load_full(),
                        &backing,
                        Kind::Storage(file::Storage::Changes(entry.clone())),
                        file::Range::Changes(range.clone()),
                        Some(&crate::import::index::Rows::Slice(rows)),
                    )
                },
            )
            .into_iter()
            .map(|written| written.map(|written| written.expect("rows write a file")))
            .collect::<Result<Vec<_>, crate::StoreError>>();
            done.send(()).unwrap();
            result
        });
        let completed = completion.recv_timeout(Duration::from_secs(15));
        release.send(()).unwrap();
        let result = job.join().unwrap();
        (completed, result)
    });
    drop(observing);
    result.0.expect("closing tasks must progress while the import pool is occupied");
    let written = result.1.unwrap();
    assert_eq!(
        overlap.load(Ordering::Relaxed),
        2,
        "closing tasks must overlap at their native synchronization boundary"
    );
    let observed = &active.lock().1;
    assert_eq!(observed.len(), 2, "both received closing workers must write native Index files");
    assert!(
        observed.iter().all(|name| name.starts_with("closing-task-")),
        "closing tasks must use only the received closing pool"
    );
    assert_eq!(written.len(), 2);
    assert_eq!(written[0].kind, Kind::Storage(file::Storage::Changes(entries[0].clone())));
    assert_eq!(written[1].kind, Kind::Storage(file::Storage::Changes(entries[1].clone())));
    for ((file, entry), rows) in written.iter().zip(&entries).zip(&rows) {
        let mut expected = crate::close::snapshot::Counts::new();
        for row in rows {
            *expected.entry(row.block).or_insert(0) += 1;
        }
        let bytes = std::fs::read(directory.path().join(file.record.file.name())).unwrap();
        assert_eq!(native(&bytes).0, file.kind);
        assert_eq!(
            counts(&store, file.record.file),
            expected,
            "native block counts must match the input rows"
        );
        assert_eq!(file.blocks, expected, "parallel block counts must match the input rows");
        let serial = crate::close::written_file(
            &writing,
            &store.core().published.load_full(),
            &backing,
            Kind::Storage(file::Storage::Changes(entry.clone())),
            file::Range::Changes(range.clone()),
            Some(&crate::import::index::Rows::Slice(rows)),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            serial.record, file.record,
            "parallel Index writes must preserve the serial native record"
        );
        assert_eq!(serial.blocks, expected, "serial block counts must match the input rows");
        assert_eq!(
            bytes,
            std::fs::read(directory.path().join(serial.record.file.name())).unwrap(),
            "parallel Index writes must preserve all serial canonical bytes"
        );
    }
}
