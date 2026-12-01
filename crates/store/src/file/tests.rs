use core::any::TypeId;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use redb::ReadableDatabase as _;
use scale_info::Path;
use shukuzo_core::merkle::{Entry, Key, StorageBytes};
use sp_core::H256;

use crate::file::{
    Chain, Descriptors, Extrinsic, Kind, LogicalWrites, Range, Record, RecordOf, Storage,
};
use crate::store::{FILES, Stored};
use crate::{File, StoreError};

mod golden;

const BLOCKS_PER_FILE: u32 = 32;

thread_local! {
    /// The descriptor length checks this thread made, each one `fstat`.
    #[expect(
        clippy::disallowed_types,
        reason = "a test's Copy counter that only its own thread reads and sets"
    )]
    pub(crate) static LENGTH_CHECKS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

thread_local! {
    /// Runs once on an opening thread after it publishes its descriptor and before it releases
    /// anything, so a test can interleave another thread's open there.
    #[expect(
        clippy::disallowed_types,
        reason = "a test installs and takes its one-shot callback on its own thread, outside any borrow of the open"
    )]
    pub(crate) static PUBLISHED: core::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { core::cell::RefCell::new(None) };
}

/// A test's callback on one thread.
#[expect(
    clippy::disallowed_types,
    reason = "a test sets and runs its callback on its own thread, and the callback may replace itself"
)]
type Hook<A> = core::cell::RefCell<Option<Box<dyn FnMut(A)>>>;

thread_local! {
    /// Runs on an opener after it examines a descriptor that is in use while it looks for an idle
    /// one, so a test can move other descriptors between two observations.
    #[expect(
        clippy::disallowed_types,
        reason = "a test sets and runs its callback on its own thread, and the callback may replace itself"
    )]
    pub(crate) static EXAMINED: Hook<H256> = const { core::cell::RefCell::new(None) };
    /// Runs on a thread that finds a descriptor lock held, before it waits for that lock, with
    /// the type the lock guards, so a test tells a shard from the state.
    #[expect(
        clippy::disallowed_types,
        reason = "a test sets and runs its callback on its own thread, and the callback may replace itself"
    )]
    pub(crate) static CONTENDED: Hook<TypeId> = const { core::cell::RefCell::new(None) };
}

/// The type a shard lock guards, as `CONTENDED` reports it.
pub(crate) fn shard_lock() -> TypeId {
    TypeId::of::<super::Shard>()
}

pub(crate) fn binding(chain: H256, kind: &Kind, range: &Range) -> Result<Vec<u8>, StoreError> {
    let fields = (chain, kind, range.file());
    let bytes = fields.encoded_size();
    let mut encoded = Vec::new();
    encoded.try_reserve_exact(bytes).map_err(|_| StoreError::InsufficientMemory)?;
    fields.encode_to(&mut encoded);
    Ok(encoded)
}

impl Descriptors {
    /// The reads waiting for a permit.
    pub(crate) fn permit_waiters(&self) -> usize {
        super::lock(&self.shared.state).permit_waiters
    }

    /// The opens waiting for a slot.
    pub(crate) fn slot_waiters(&self) -> u64 {
        let state = super::lock(&self.shared.state);
        state.slot_arrived - state.slot_served
    }
}

#[test]
fn records_keep_the_tuple_encoding() {
    let file = File::import(&mut b"immutable bytes".as_slice()).unwrap();
    let entry = Entry::Main(Entry::of(b"entry").into_owned());
    let writes = LogicalWrites::new(vec![(entry, 3)]).unwrap();
    let record = Record { file, range: Range::Changes(42..=45), crc: 7, writes: writes.clone() };
    let tuple = (file, Range::Changes(42..=45), 7, writes);
    let bytes = <Record as redb::Value>::as_bytes(&record);
    let written = <(File, Range, u32, LogicalWrites) as redb::Value>::as_bytes(&tuple);
    assert_eq!(bytes, written);
    let name = <(File, Range, u32, LogicalWrites) as redb::Value>::type_name();
    assert_eq!(<Record as redb::Value>::type_name(), name);
    assert_eq!(<RecordOf<Stored<LogicalWrites>> as redb::Value>::type_name(), name);
    assert_eq!(<Record as redb::Value>::from_bytes(&bytes), record);
    let undecoded = <RecordOf<Stored<LogicalWrites>> as redb::Value>::from_bytes(&bytes);
    assert_eq!(undecoded.writes, record.writes.encode());
    assert_eq!(<RecordOf<Stored<LogicalWrites>> as redb::Value>::as_bytes(&undecoded), bytes);
}

#[test]
fn files_preserve_file_identity() {
    let directory = tempfile::tempdir().unwrap();
    let db = redb::Database::create(directory.path().join("files.redb")).unwrap();
    crate::store::tests::metadata(&db);
    let file = File::import(&mut b"immutable bytes".as_slice()).unwrap();
    let entry = Entry::Main(Entry::of(b"entry").into_owned());
    let records = [
        (
            (Kind::Storage(Storage::Changes(entry.clone())), 42),
            Record {
                file,
                range: Range::Changes(42..=45),
                crc: 0,
                writes: LogicalWrites::default(),
            },
        ),
        (
            (Kind::Storage(Storage::Snapshot(entry)), u32::MAX),
            Record {
                file,
                range: Range::Snapshot(u32::MAX),
                crc: 7,
                writes: LogicalWrites::default(),
            },
        ),
        (
            (Kind::Chain(Chain::Merkle), 42),
            Record {
                file,
                range: Range::Changes(42..=45),
                crc: 0,
                writes: LogicalWrites::default(),
            },
        ),
        (
            (Kind::Chain(Chain::Block), 42),
            Record {
                file,
                range: Range::Changes(42..=45),
                crc: 0,
                writes: LogicalWrites::default(),
            },
        ),
    ];
    let write = db.begin_write().unwrap();
    for (key, value) in &records {
        let _ = write.open_table(FILES).unwrap().insert(key, value).unwrap();
    }
    write.commit().unwrap();
    drop(db);
    let db = redb::Database::open(directory.path().join("files.redb")).unwrap();
    let read = db.begin_read().unwrap();
    for (key, value) in &records {
        assert_eq!(read.open_table(FILES).unwrap().get(key).unwrap().unwrap().value(), *value);
    }
}

pub(crate) fn record(store: &crate::Store, file: File, kind: &Kind, from: u32) -> Record {
    let input = std::fs::File::open(store.core().directory.join(file.name())).unwrap();
    let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(32 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let (_, (_, range, crc)) = crate::file::testing::native_at(
        input,
        &file,
        &store.chain().genesis().hash(),
        &mut charge,
        store.chain().blocks_per_file(),
        Some((kind, from)),
    )
    .unwrap();
    Record { file, range, crc, writes: LogicalWrites::default() }
}

#[test]
fn native_merkle_reads_select_block_and_key_bounds() {
    let configured = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let blocks_per_file = configured.requested_blocks_per_file().unwrap().get();
    let chain = configured.genesis_hash();
    let kind = Kind::Chain(Chain::Merkle);
    let range = Range::Changes(1..=blocks_per_file - 1);
    let rows = [
        (b":code".as_slice(), 0, Some(StorageBytes::inline(b"zero".as_slice()))),
        (b":code".as_slice(), 2, Some(StorageBytes::inline(b"two".as_slice()))),
        (b":other".as_slice(), 0, Some(StorageBytes::inline(b"other".as_slice()))),
        (b":other".as_slice(), 3, None),
    ]
    .into_iter()
    .map(|(key, block, value)| crate::file::raw::storage(key, block, value, 32 << 20).unwrap())
    .collect::<Vec<_>>();
    let mut output = tempfile::tempfile().unwrap();
    let file = crate::file::testing::write_test_claim(
        &mut output,
        tempfile::tempdir().unwrap().path(),
        &crate::file::testing::Declared { chain, kind: &kind, range: &range, blocks_per_file },
        &rows,
        32 << 20,
    )
    .unwrap()
    .file;
    let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(32 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let source = output.try_clone().unwrap();
    let (reader, _) =
        crate::file::testing::native(output, &file, &chain, &mut charge, blocks_per_file).unwrap();
    let _ = crate::tests::read_rows(crate::file::raw::paged::rows::BlockRows::new(
        reader,
        0..=BLOCKS_PER_FILE - 1,
        None,
        crate::generation::Direction::Forward,
    ))
    .unwrap();
    for (blocks, prefix, expected) in
        [(1..=2, None, &rows[1..2]), (0..=2, Some(b":other".to_vec()), &rows[2..3])]
    {
        let (reader, _) = crate::file::testing::native(
            source.try_clone().unwrap(),
            &file,
            &chain,
            &mut charge,
            blocks_per_file,
        )
        .unwrap();
        let scan = crate::file::raw::paged::rows::KeyRows::new(reader, blocks, prefix);
        assert_eq!(crate::tests::read_rows(scan).unwrap(), expected);
    }
}
/// Each kind decodes from its own bytes, which `golden` pins, and its size hint is its tag's,
/// its entry's and a derived kind's version byte; a derived kind decodes only at its version.
#[test]
fn file_kinds_decode_their_bytes_and_derived_kinds_only_their_version() {
    let path = Path { segments: vec!["types".into(), "Account".into()] };
    let entries = [
        Entry::Main(Key::Prefix([7; 32])),
        Entry::Main(Entry::of(b":code").into_owned()),
        Entry::Main(Key::ChildRoots),
        Entry::Child(b"child".as_slice().into()),
        Entry::Extrinsics,
        Entry::Index(path),
    ];
    for entry in entries {
        let version = matches!(entry, Entry::Index(_)).then_some(2_u8);
        for kind in [
            Kind::Storage(Storage::Changes(entry.clone())),
            Kind::Storage(Storage::Snapshot(entry.clone())),
        ] {
            assert_eq!(kind.derived(), version);
            assert_eq!(kind.size_hint(), 1 + entry.size_hint() + usize::from(version.is_some()));
            let encoded = kind.encode();
            assert_eq!(Kind::decode_all(&mut encoded.as_slice()).unwrap(), kind);
            if version.is_some() {
                let (_, unversioned) = encoded.split_last().unwrap();
                for wrong in [0, 1, u8::MAX] {
                    let other = [unversioned, &[wrong]].concat();
                    assert_eq!(
                        Kind::decode_all(&mut other.as_slice()),
                        Err(parity_scale_codec::Error::from("derived Kind of another version"))
                    );
                }
                assert_eq!(
                    Kind::decode_all(&mut &*unversioned),
                    Err(parity_scale_codec::Error::from("Not enough data to fill buffer"))
                );
            }
        }
    }
    for kind in [Kind::Chain(Chain::Merkle), Kind::Chain(Chain::Block)] {
        assert_eq!(kind.derived(), None);
        assert_eq!(kind.size_hint(), 1);
        assert_eq!(Kind::decode_all(&mut kind.encode().as_slice()).unwrap(), kind);
    }
}

#[test]
fn native_merkle_snapshot_has_no_predecessor() {
    let chain = H256::repeat_byte(7);
    let range = Range::Snapshot(4091);
    let kind = Kind::Chain(Chain::Merkle);
    assert_eq!(crate::file::domain(&kind, &range), crate::file::Domain { first: 4091, last: 4091 });
    assert_eq!(
        crate::file::domain(&kind, &Range::Changes(4092..=4095)),
        crate::file::Domain { first: 4091, last: 4095 }
    );
    for kind in [kind, Kind::Chain(Chain::Block)] {
        let mut input = tempfile::tempfile().unwrap();
        let file = crate::file::testing::write_test_claim(
            &mut input,
            tempfile::tempdir().unwrap().path(),
            &crate::file::testing::Declared {
                chain,
                kind: &kind,
                range: &range,
                blocks_per_file: 4096,
            },
            &[],
            32 << 20,
        )
        .unwrap()
        .file;
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(32 << 20).unwrap());
        let mut charge = budget.charge(0).unwrap();
        let result = crate::file::testing::native(input, &file, &chain, &mut charge, 4096);
        if matches!(kind, Kind::Chain(Chain::Merkle)) {
            let (_, (actual, actual_range, _)) = result.unwrap();
            assert_eq!(actual, kind);
            assert_eq!(actual_range, range);
        } else {
            assert!(matches!(result, Err(ref error) if error.kind() == crate::ErrorKind::Source));
        }
    }
}

#[test]
fn native_blocks_per_file_checks_the_recorded_geometry() {
    let configured = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]);
    let chain = configured.genesis_hash();
    let blocks_per_file = configured.requested_blocks_per_file().unwrap().get();
    let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())));
    let budget = crate::store::tests::budget();
    for (range, accepted) in
        [(4..=7, [true, false]), (blocks_per_file - 4..=blocks_per_file + 3, [false, false])]
    {
        let mut input = tempfile::tempfile().unwrap();
        let file = crate::file::testing::write_test_claim(
            &mut input,
            tempfile::tempdir().unwrap().path(),
            &crate::file::testing::Declared {
                chain,
                kind: &kind,
                range: &Range::Changes(range.clone()),
                blocks_per_file,
            },
            &[],
            32 << 20,
        )
        .unwrap()
        .file;
        for (candidate, accepted) in
            [blocks_per_file, 2 * blocks_per_file].into_iter().zip(accepted)
        {
            let mut charge = budget.charge(0).unwrap();
            let result = crate::file::testing::native(
                input.try_clone().unwrap(),
                &file,
                &chain,
                &mut charge,
                candidate,
            );
            assert_eq!(result.is_ok(), accepted, "{range:?}, N={candidate}");
            if let Ok((_, (actual, actual_range, _))) = result {
                assert_eq!(actual, kind);
                assert_eq!(actual_range.blocks(), range);
            }
        }
    }
}

#[test]
fn packed_reader_preserves_point_body_files() {
    let chain = H256::repeat_byte(3);
    let kind = Kind::Storage(Storage::Snapshot(Entry::Extrinsics));
    let range = Range::Snapshot(7);
    let rows =
        [crate::file::raw::body(7, sp_storage::StateVersion::V1, &[&[0]], 32 << 20).unwrap()];
    let mut output = tempfile::tempfile().unwrap();
    let file = crate::file::testing::write_test_claim(
        &mut output,
        tempfile::tempdir().unwrap().path(),
        &crate::file::testing::Declared {
            chain,
            kind: &kind,
            range: &range,
            blocks_per_file: BLOCKS_PER_FILE,
        },
        &rows,
        32 << 20,
    )
    .unwrap()
    .file;
    let budget = crate::store::tests::budget();
    let mut charge = budget.charge(0).unwrap();
    let (reader, (found_kind, found_range, _)) =
        crate::file::testing::native(output, &file, &chain, &mut charge, BLOCKS_PER_FILE).unwrap();
    assert_eq!((found_kind, found_range), (kind, range));
    let decoded = crate::file::raw::paged::rows::BlockRows::new(
        reader,
        7..=7,
        None,
        crate::generation::Direction::Forward,
    );
    assert_eq!(crate::tests::read_rows(decoded).unwrap(), rows);
}

#[test]
fn body_rows_refuse_malformed_bodies_as_sources() {
    let key = 4_u32.to_be_bytes();
    for (key, payload) in [
        (&key[..], &[1][..]),
        (&key, &[1, 0, 0]),
        (&key, &[3, 0]),
        (&key, &[1, 4]),
        (&key, &[2, 4, 8, 7]),
        (&[0, 0, 0, 4, 0, 0, 0, 0], &[1, 0]),
    ] {
        let error = crate::file::extrinsics(key, payload)
            .and_then(|walk| walk.collect::<Result<Vec<_>, _>>())
            .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Source, "{key:?} {payload:?}");
    }
    let walked = crate::file::extrinsics(&key, &[2, 8, 0, 4, 9])
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        walked,
        [
            Extrinsic { ordinal: Some(0), hashed: false, encoded: &[0] },
            Extrinsic { ordinal: Some(1), hashed: false, encoded: &[4, 9] },
        ]
    );
}

#[test]
fn descriptor_cache_bounds_idle_files_without_restricting_active_reads() {
    use std::os::unix::fs::FileExt as _;

    let directory = shukuzo_test_utils::directory::scratch();
    let limit = u32::try_from(super::IDLE_DESCRIPTORS + 8).unwrap();
    let store = crate::Store::open(
        directory.path(),
        crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
        Vec::new(),
        Some(crate::pruning::Pruning::default()),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::store::tests::pools(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::share(limit, &crate::store::tests::pools()),
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let cache = &store.core().readers;
    let files: Vec<_> = (0..limit)
        .map(|index| {
            let bytes = index.to_le_bytes();
            let file = File::import(&mut bytes.as_slice()).unwrap();
            let path = directory.path().join(file.name());
            std::fs::write(path, bytes).unwrap();
            file
        })
        .collect();
    let read = |file: &File| {
        let opened =
            cache.open(&file.hash(), || directory.path().join(file.name()), file.bytes()).unwrap();
        let super::Opened::Descriptor(input) = opened else { panic!("a whole native file") };
        input
    };

    let held: Vec<_> = files.iter().map(read).collect();
    assert_eq!(cache.used(), cache.limit(), "the idle cap leaves every active slot available");
    for (file, active) in files.iter().zip(&held) {
        let shared = read(file);
        assert!(core::ptr::eq(shared.input(), active.input()));
    }
    for (number, active) in (0..limit).zip(&held) {
        let mut bytes = [0; size_of::<u32>()];
        active.input().read_exact_at(&mut bytes, 0).unwrap();
        assert_eq!(u32::from_le_bytes(bytes), number);
    }
    drop(held);
    assert_eq!(cache.used(), super::IDLE_DESCRIPTORS);

    let warm: Vec<_> = files.iter().filter(|file| cache.cached(&file.hash()).is_some()).collect();
    assert_eq!(warm.len(), super::IDLE_DESCRIPTORS);
    let before = LENGTH_CHECKS.get();
    for _ in 0..2 {
        for file in &warm {
            drop(read(file));
        }
    }
    assert_eq!(LENGTH_CHECKS.get(), before, "a full warm cache reopens no descriptor");

    let cold = files.iter().find(|file| cache.cached(&file.hash()).is_none()).unwrap();
    drop(read(cold));
    assert_eq!(LENGTH_CHECKS.get(), before + 1, "one cold open");
    assert_eq!(cache.used(), super::IDLE_DESCRIPTORS, "a cold open replaces an idle descriptor");
}
