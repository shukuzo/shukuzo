use crate::archive::{
    COLUMNS, Db, Journal, JournalBuilder, ReadError, STATE, lookup_key, parity, reason, trie,
};
use crate::tests::chain;
use core::cell::RefCell;
use core::sync::atomic::{AtomicUsize, Ordering};
use parity_scale_codec::{Compact, Encode as _};
use rocksdb::{DB, IteratorMode, Options, WriteBatch};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, StorageBytes};
use shukuzo_store::chain::Spec;

use shukuzo_core::scale::ScaleError;
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV0, LayoutV1, PrefixedMemoryDB};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::Path;

thread_local! {
    /// Archive reads on this thread, by column.
    pub(crate) static READS: RefCell<BTreeMap<&'static str, u32>> = Default::default();
}

type Contents = BTreeMap<OsString, ([u8; 32], (u64, u64, u64))>;
type Identity = (u64, u64, u64, i64, i64, i64, i64);
type Snapshot = (Identity, BTreeMap<OsString, ([u8; 32], Identity)>);

/// The blake2b of the file at `path`: its length, then each 4 KiB page that holds a nonzero byte
/// with its index. ParityDB's index files are sparse, about 32 MiB each (`parity-db`
/// `column.rs:30`), and hashing their holes hashed gigabytes of zeros per test; a hole reads as
/// zeros, so only pages that meet a data extent are read, and equal bytes hash equal however the
/// file system allocates them, as a copy and its source must.
fn content(path: &Path) -> [u8; 32] {
    const PAGE: u64 = 4096;
    let input = fs::File::open(path).unwrap();
    let length = input.metadata().unwrap().len();
    let mut hash = blake2b_simd::Params::new().hash_length(32).to_state();
    let _ = hash.update(&length.to_le_bytes());
    let mut buffer = [0; PAGE as usize];
    let (mut offset, mut next) = (0, 0);
    while offset < length {
        let start = match rustix::fs::seek(&input, rustix::fs::SeekFrom::Data(offset)) {
            Ok(start) => start,
            // reason: lseek(2) reports no data after `offset` as ENXIO.
            Err(rustix::io::Errno::NXIO) => break,
            Err(error) => panic!("seek data in {}: {error}", path.display()),
        };
        let end = match rustix::fs::seek(&input, rustix::fs::SeekFrom::Hole(start)) {
            Ok(end) => end,
            Err(error) => panic!("seek hole in {}: {error}", path.display()),
        };
        for page in (start / PAGE).max(next)..end.div_ceil(PAGE) {
            let at = page * PAGE;
            let bytes = &mut buffer[..(length - at).min(PAGE) as usize];
            input.read_exact_at(bytes, at).unwrap();
            if bytes.iter().any(|byte| *byte != 0) {
                let _ = hash.update(&page.to_le_bytes());
                let _ = hash.update(bytes);
            }
        }
        next = end.div_ceil(PAGE);
        offset = end;
    }
    hash.finalize().as_bytes().try_into().unwrap()
}

#[test]
fn archive_finalized_claim_is_exact() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let block = sample_archive(directory.path(), &chain);
    let read = || {
        let before = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        let result = source.finalized_header();
        drop(source);
        assert_eq!(files(directory.path()), before);
        result
    };
    assert!(unsupported(read(), reason::METADATA));
    {
        let db = open(directory.path());
        put(&db, "col0", b"final", &[0; 35]);
    }
    assert!(unsupported(read(), reason::KEY));
    {
        let db = open(directory.path());
        put(&db, "col0", b"final", &[0; 36]);
    }
    assert!(matches!(read(), Err(ReadError::Missing(4))));
    {
        let db = open(directory.path());
        let mut wrong = key(&block);
        wrong[..4].copy_from_slice(&2u32.to_be_bytes());
        put(&db, "col0", b"final", &wrong);
    }
    // reason: the claimed key itself names no stored header.
    assert!(matches!(read(), Err(ReadError::Missing(4))));
    {
        let db = open(directory.path());
        put(&db, "col0", b"final", &key(&block));
    }
    assert_eq!(read().unwrap(), block);
}

pub(crate) fn nodes(db: &DB, mut memory: PrefixedMemoryDB<BlakeTwo256>) {
    for (key, (bytes, references)) in memory.drain() {
        if references > 0 {
            put(db, "col1", &key, &bytes);
        }
    }
}

fn trie_archive(path: &Path, chain: &Spec<impl Sized>) -> (Header, Header) {
    let mut before = sample_archive(path, chain);
    let db = open(path);
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let child = ChildInfo::new_default(b"child");
    let child_root = sp_trie::child_delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _, _>(
        child.keyspace(),
        &mut memory,
        EMPTY_TRIE_ROOT,
        [(b"key".as_slice(), Some(vec![3; 80].as_slice()))],
        None,
        None,
    )
    .unwrap();
    before.state_root = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        EMPTY_TRIE_ROOT,
        [
            (b"key".as_slice(), Some(vec![7; 80].as_slice())),
            (child.prefixed_storage_key().as_slice(), Some(child_root.as_bytes())),
        ],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory.clone());
    header(&db, &before);
    let child_root = sp_trie::child_delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _, _>(
        child.keyspace(),
        &mut memory,
        child_root,
        [(b"key".as_slice(), Some(vec![4; 80].as_slice()))],
        None,
        None,
    )
    .unwrap();
    let mut after = before.clone();
    after.number += 1;
    after.parent_hash = before.hash();
    after.extrinsics_root = BlakeTwo256::ordered_trie_root(
        [OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![1; 80])).unwrap().encode()].to_vec(),
        StateVersion::V1,
    );
    after.state_root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        before.state_root,
        [
            (b"key".as_slice(), Some(vec![7; 80].as_slice())),
            (child.prefixed_storage_key().as_slice(), Some(child_root.as_bytes())),
        ],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory);
    header(&db, &after);
    put(&db, "col5", &key(&before), &Vec::<OpaqueExtrinsic>::new().encode());
    put(
        &db,
        "col5",
        &key(&after),
        &vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![1; 80])).unwrap()].encode(),
    );
    put(&db, "col6", &key(&after), &vec![(*b"test", vec![5_u8; 80])].encode());
    db.delete_cf(db.cf_handle("col3").unwrap(), 0u32.to_be_bytes()).unwrap();
    (before, after)
}

fn parity_archive(path: &Path, chain: &Spec<impl Sized>) -> (Header, Header) {
    let directory = shukuzo_test_utils::directory::scratch();
    let (before, after) = trie_archive(directory.path(), chain);
    let db = open(directory.path());
    let options = parity::options(path);
    let output = parity_db::Db::open_or_create(&options).unwrap();
    for (column, name) in COLUMNS.iter().enumerate() {
        let rows = db.iterator_cf(db.cf_handle(name).unwrap(), IteratorMode::Start).map(|row| {
            let (key, value) = row.unwrap();
            let key = if column == 1 { key[key.len() - 32..].to_vec() } else { key.into_vec() };
            (column as u8, key, Some(value.into_vec()))
        });
        output.commit(rows).unwrap();
    }
    drop(output);
    drop(parity_db::Db::open(&options).unwrap());
    (before, after)
}

fn journal_key(number: u64, index: u64) -> Vec<u8> {
    [(number, index).encode(), b"noncanonical_journal".to_vec()].concat()
}

#[test]
fn archive_journal_starts_after_last_canonical() {
    let chain = sample_chain();
    for last in [1_u64, 1_000_000] {
        let directory = shukuzo_test_utils::directory::scratch();
        let _ = sample_archive(directory.path(), &chain);
        let values = [vec![11_u8; 80], vec![12; 80], vec![13; 80], vec![14; 80]];
        let hashes = values.each_ref().map(|bytes| BlakeTwo256::hash(bytes));
        {
            let db = open(directory.path());
            put(&db, "col2", b"last_canonical", &(H256::zero(), last).encode());
            for ((number, hash), value) in
                [last - 1, last, last + 1, last + 3].into_iter().zip(hashes).zip(&values)
            {
                put(
                    &db,
                    "col2",
                    &journal_key(number, 31),
                    &(
                        H256::zero(),
                        H256::zero(),
                        vec![(hash.as_bytes().to_vec(), value.clone())],
                        Vec::<Vec<u8>>::new(),
                    )
                        .encode(),
                );
            }
        }
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        assert_eq!(source.journal.nodes.len(), 1);
        assert_eq!(source.journal.get(&hashes[2]), Some(values[2].as_slice()));
        for hash in [hashes[0], hashes[1], hashes[3]] {
            assert_eq!(source.journal.get(&hash), None);
        }
    }
}

#[test]
fn archive_journal_values_are_exact() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let (before, after) = trie_archive(directory.path(), &chain);
    let expected = {
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        diff(&source, before.state_root, after.state_root).unwrap()
    };
    {
        let db = open(directory.path());
        let mut inserted = Vec::new();
        let mut kept = false;
        for row in db.iterator_cf(db.cf_handle("col1").unwrap(), IteratorMode::Start) {
            let (key, value) = row.unwrap();
            if !kept && value.len() == 80 {
                kept = true;
                inserted.push((key.into_vec(), Vec::new()));
            } else {
                db.delete_cf(db.cf_handle("col1").unwrap(), &key).unwrap();
                inserted.push((key.into_vec(), value.into_vec()));
            }
        }
        assert!(kept);
        let repeated = inserted.iter().find(|(_, value)| value.len() > 1).unwrap().clone();
        inserted.push(repeated.clone());
        inserted.push((repeated.0, Vec::new()));
        let empty_hash = BlakeTwo256::hash(&[]);
        inserted.push((empty_hash.as_bytes().to_vec(), Vec::new()));
        put(&db, "col2", b"last_canonical", &(chain.genesis().hash(), 0u64).encode());
        put(
            &db,
            "col2",
            &journal_key(1, 31),
            &(before.hash(), before.parent_hash, inserted, Vec::<Vec<u8>>::new()).encode(),
        );
        put(
            &db,
            "col2",
            &journal_key(2, 0),
            &(
                after.hash(),
                after.parent_hash,
                Vec::<(Vec<u8>, Vec<u8>)>::new(),
                vec![empty_hash.as_bytes().to_vec()],
            )
                .encode(),
        );
    }
    let original = files(directory.path());
    {
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        assert_eq!(diff(&source, before.state_root, after.state_root).unwrap(), expected);
        assert_eq!(
            source.node(&BlakeTwo256::hash(&[]), &[], &hash_db::EMPTY_PREFIX).unwrap().as_deref(),
            Some(&[][..])
        );
    }
    assert_eq!(files(directory.path()), original);
    {
        let db = open(directory.path());
        db.delete_cf(db.cf_handle("col2").unwrap(), journal_key(1, 31)).unwrap();
    }
    let original = files(directory.path());
    {
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        assert!(
            matches!(diff(&source, before.state_root, after.state_root), Err(trie::DiffError::Trie(error)) if matches!(*error, sp_trie::TrieError::<LayoutV1<BlakeTwo256>>::InvalidStateRoot(hash) if hash == before.state_root))
        );
    }
    assert_eq!(files(directory.path()), original);

    for failure in ["number", "last", "short_key", "record", "count"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let _ = sample_archive(directory.path(), &chain);
        {
            let db = open(directory.path());
            let last = match failure {
                "number" => (H256::zero(), u64::MAX).encode(),
                "last" => vec![0xFF],
                _ => (H256::zero(), 0u64).encode(),
            };
            put(&db, "col2", b"last_canonical", &last);
            let inserted: Vec<(Vec<u8>, Vec<u8>)> = match failure {
                "short_key" => vec![(vec![1; 31], vec![2])],
                _ => Vec::new(),
            };
            let bytes = match failure {
                "record" => vec![0xFF],
                "count" => {
                    [(H256::zero(), H256::zero()).encode(), Compact(u32::MAX).encode()].concat()
                }
                _ => (H256::zero(), H256::zero(), inserted, Vec::<Vec<u8>>::new()).encode(),
            };
            put(&db, "col2", &journal_key(1, 0), &bytes);
        }
        let original = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let error = Db::open(directory.path(), secondary.path(), &chain).err().unwrap();

        let expected = match failure {
            "number" | "short_key" => {
                matches!(&error, ReadError::Unsupported(why) if why == reason::JOURNAL)
            }
            _ => matches!(error, ReadError::Decode(ScaleError::Decode(_))),
        };
        assert!(expected, "{failure}: {error}");
        assert_eq!(files(directory.path()), original);
    }
}

#[test]
fn read_only_archive_opens() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, after) = parity_archive(directory.path(), &chain);
    for entry in fs::read_dir(directory.path()).unwrap() {
        let path = entry.unwrap().path();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
    }
    let original = files(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    assert_eq!(source.header(&after.hash()).unwrap(), Some(after));
    drop(source);
    assert_eq!(files(directory.path()), original);
    let copied = files(secondary.path());
    let mut tables = 0;
    for (name, (hash, identity)) in &original.1 {
        assert_eq!(
            fs::metadata(directory.path().join(name)).unwrap().permissions().mode() & 0o777,
            0o444
        );
        if name.as_encoded_bytes().starts_with(b"table_") {
            let metadata = fs::symlink_metadata(secondary.path().join(name)).unwrap();
            assert!(metadata.is_file());
            assert_eq!(copied.1[name].0, *hash);
            assert_ne!((metadata.dev(), metadata.ino()), (identity.0, identity.1));
            tables += 1;
        }
    }
    assert!(tables > 0);
}

#[test]
fn archive_parity_source_is_unchanged() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let (before, after) = parity_archive(directory.path(), &chain);
    let original = contents(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    {
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        assert_eq!(source.hash(0).unwrap(), None);
        assert_eq!(source.header(&chain.genesis().hash()).unwrap(), Some(chain.genesis().clone()));
        assert_eq!(source.hash(1).unwrap(), Some(before.hash()));
        assert_eq!(source.header(&after.hash()).unwrap(), Some(after.clone()));
        assert_eq!(body(&source, &before), Some(Vec::<OpaqueExtrinsic>::new().encode()));
        // reason: only a GRANDPA justification authenticates finality.
        assert_eq!(source.header_with_proof(after.number).unwrap(), Some((after.clone(), None)));
        assert_eq!(
            body(&source, &after),
            Some(
                vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![1; 80])).unwrap()]
                    .encode()
            )
        );
        let rows = diff(&source, before.state_root, after.state_root).unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows.contains(&(None, b"key".to_vec(), Some(StorageBytes::hashed(vec![7; 80])))));
        assert!(rows.contains(&(
            Some(ChildInfo::new_default(b"child")),
            b"key".to_vec(),
            Some(StorageBytes::hashed(vec![4; 80])),
        )));
    }
    // reason: a writable source is read in place, so nothing is copied.
    assert_linked(directory.path(), secondary.path());
    assert_eq!(contents(directory.path()), original);

    for change in ["missing", "short"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let marker = directory.path().join("marker");
        fs::write(&marker, b"before").unwrap();
        let listed = vec![(OsString::from("marker"), 6)];
        match change {
            "missing" => fs::remove_file(&marker).unwrap(),
            "short" => fs::write(&marker, b"after").unwrap(),
            _ => unreachable!(),
        }
        let changed = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let error = parity::copy(directory.path(), secondary.path(), &listed).unwrap_err();
        match (change, error) {
            ("missing", ReadError::Io(error)) => {
                assert_eq!(error.kind(), std::io::ErrorKind::NotFound)
            }
            ("short", ReadError::Unsupported(why)) => assert_eq!(why, reason::CHANGED),
            (_, error) => panic!("unexpected copy failure: {error:?}"),
        }
        assert_eq!(files(directory.path()), changed);
    }

    for name in [
        "index_x_16",
        "index_0_16",
        "index_00_016",
        "index_+1_16",
        "index_13_16",
        "index_00_15",
        "index_00_64",
        "index_00_63",
        "index_00_16",
        "log0",
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        fs::write(directory.path().join(name), b"").unwrap();
        fs::write(directory.path().join("metadata"), b"").unwrap();
        fs::write(directory.path().join("lock"), b"").unwrap();
        let original = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let error = Db::open(directory.path(), secondary.path(), &chain).err().unwrap();
        let expected = if name == "log0" { reason::RECOVERY } else { reason::INDEX };
        assert!(unsupported::<()>(Err(error), expected), "{name}");
        assert_eq!(files(directory.path()), original);
        assert!(fs::read_dir(secondary.path()).unwrap().next().is_none());
    }
    let metadata = fs::read_to_string(directory.path().join("metadata")).unwrap();
    {
        let directory = shukuzo_test_utils::directory::scratch();
        fs::write(directory.path().join("metadata"), [0xFF]).unwrap();
        fs::write(directory.path().join("lock"), b"").unwrap();
        let original = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        assert!(unsupported(
            Db::open(directory.path(), secondary.path(), &chain),
            reason::METADATA
        ));
        assert_eq!(files(directory.path()), original);
    }
    for (text, failure) in [
        ("salt=00\n".to_owned(), "metadata"),
        (format!("salt={}\n", "ff".repeat(33)), "metadata"),
        (metadata.replace("version=8", "version=9"), "version"),
        (metadata.replace("version=8", "version=7"), "version"),
        (format!("version=8\nsalt={}\n", "gg".repeat(32)), "native"),
        (metadata.replace("col1=preimage: true", "col1=preimage: false"), "native"),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        fs::write(directory.path().join("metadata"), text).unwrap();
        fs::write(directory.path().join("lock"), b"").unwrap();
        let original = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let error = Db::open(directory.path(), secondary.path(), &chain).err().unwrap();
        let expected = match failure {
            "metadata" => unsupported::<()>(Err(error), reason::METADATA),
            "version" => unsupported::<()>(Err(error), reason::VERSION),
            _ => matches!(error, ReadError::Parity(_)),
        };
        assert!(expected, "{failure}");
        assert_eq!(files(directory.path()), original);
    }
}

type Change = (Option<ChildInfo>, Vec<u8>, Option<StorageBytes<Vec<u8>>>);

fn diff(source: &Db, before: H256, after: H256) -> Result<Vec<Change>, trie::DiffError> {
    trie::Diff::new(source, &before, &after, shukuzo_store::SeedableRandomState::fixed())
        .map(|row| row.map(change))
        .collect()
}

fn change(row: trie::Row) -> Change {
    (row.child, row.key, row.value)
}

#[test]
fn archive_traversal_preserves_values() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), &chain);
    let db = open(directory.path());
    let mut memory = PrefixedMemoryDB::<BlakeTwo256>::default();
    let empty = EMPTY_TRIE_ROOT;
    let mut root = empty;
    let mut state = BTreeMap::<Vec<u8>, StorageBytes<Vec<u8>>>::new();
    let mut cases = Vec::new();
    let mut random = 7_u64;
    for round in 0..80 {
        let before = root;
        let previous = state.clone();
        let version = if round % 3 == 0 { StateVersion::V0 } else { StateVersion::V1 };
        let mut updates = BTreeMap::new();
        for position in 0..24 {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let key = match position % 6 {
                0 => vec![],
                1 => vec![0x10],
                2 => vec![0x10, (random >> 24) as u8 % 32],
                3 => vec![0xFF, (random >> 24) as u8 % 32],
                4 => vec![0x11, 0, (random >> 24) as u8 % 32],
                _ => [vec![0x50; 128], vec![(random >> 24) as u8 % 32, 0]].concat(),
            };
            let value = if position % 5 == 0 {
                None
            } else if position % 3 == 0 {
                previous.get(&key).map(|StorageBytes { hashed: _, bytes }| bytes.clone())
            } else {
                Some(vec![(random >> 32) as u8; [0, 1, 32, 33, 97][position % 5]])
            };
            let _ = updates.insert(key, value);
        }
        root = match version {
            StateVersion::V0 => sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
                &mut memory,
                root,
                updates.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                None,
                None,
            )
            .unwrap(),
            StateVersion::V1 => sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
                &mut memory,
                root,
                updates.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                None,
                None,
            )
            .unwrap(),
        };
        for (key, value) in updates {
            match value {
                None => {
                    let _ = state.remove(&key);
                }
                Some(value) => {
                    let _ = state.insert(
                        key,
                        StorageBytes {
                            hashed: version == StateVersion::V1 && value.len() >= 33,
                            bytes: value,
                        },
                    );
                }
            }
        }
        let expected = previous
            .keys()
            .chain(state.keys())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .filter(|key| previous.get(*key) != state.get(*key))
            .map(|key| (None, key.clone(), state.get(key).cloned()))
            .collect::<Vec<_>>();
        cases.push((before, root, expected));
        nodes(&db, memory.clone());
    }
    let representation_key = vec![0xAA, 0x10];
    let representation_value = vec![5; 80];
    let before = sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        root,
        [(representation_key.clone(), Some(representation_value.clone()))],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory.clone());
    let after = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        before,
        [(representation_key.clone(), Some(representation_value.clone()))],
        None,
        None,
    )
    .unwrap();
    assert_ne!(before, after);
    nodes(&db, memory.clone());
    cases.push((
        before,
        after,
        vec![(None, representation_key, Some(StorageBytes::hashed(representation_value)))],
    ));

    let child_a = ChildInfo::new_default(b"a");
    let child_b = ChildInfo::new_default(b"b");
    let child_c = ChildInfo::new_default(b"c");
    let mut roots = Vec::new();
    for child in [&child_a, &child_b] {
        let mut child_db = sp_trie::KeySpacedDBMut::new(&mut memory, child.keyspace());
        roots.push(
            sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
                &mut child_db,
                empty,
                [(b"same".to_vec(), Some(vec![3; 64]))],
                None,
                None,
            )
            .unwrap(),
        );
    }
    let before = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        empty,
        [
            (child_a.prefixed_storage_key().into_inner(), Some(roots[0].as_bytes().to_vec())),
            (child_b.prefixed_storage_key().into_inner(), Some(roots[1].as_bytes().to_vec())),
        ],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory.clone());
    cases.push((
        empty,
        before,
        vec![
            (
                None,
                child_a.prefixed_storage_key().into_inner(),
                Some(StorageBytes::inline(roots[0].as_bytes().to_vec())),
            ),
            (Some(child_a.clone()), b"same".to_vec(), Some(StorageBytes::inline(vec![3; 64]))),
            (
                None,
                child_b.prefixed_storage_key().into_inner(),
                Some(StorageBytes::inline(roots[1].as_bytes().to_vec())),
            ),
            (Some(child_b.clone()), b"same".to_vec(), Some(StorageBytes::inline(vec![3; 64]))),
        ],
    ));
    let next_a = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut sp_trie::KeySpacedDBMut::new(&mut memory, child_a.keyspace()),
        roots[0],
        [(b"same".to_vec(), Some(vec![3; 64]))],
        None,
        None,
    )
    .unwrap();
    let next_c = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut sp_trie::KeySpacedDBMut::new(&mut memory, child_c.keyspace()),
        empty,
        [(b"created".to_vec(), Some(vec![4; 64]))],
        None,
        None,
    )
    .unwrap();
    let after = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        before,
        [
            (child_a.prefixed_storage_key().into_inner(), Some(next_a.as_bytes().to_vec())),
            (child_b.prefixed_storage_key().into_inner(), None),
            (child_c.prefixed_storage_key().into_inner(), Some(next_c.as_bytes().to_vec())),
        ],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory);
    cases.push((
        before,
        after,
        vec![
            (
                None,
                child_a.prefixed_storage_key().into_inner(),
                Some(StorageBytes::inline(next_a.as_bytes().to_vec())),
            ),
            (Some(child_a.clone()), b"same".to_vec(), Some(StorageBytes::hashed(vec![3; 64]))),
            (None, child_b.prefixed_storage_key().into_inner(), None),
            (Some(child_b), b"same".to_vec(), None),
            (
                None,
                child_c.prefixed_storage_key().into_inner(),
                Some(StorageBytes::inline(next_c.as_bytes().to_vec())),
            ),
            (Some(child_c), b"created".to_vec(), Some(StorageBytes::hashed(vec![4; 64]))),
        ],
    ));
    drop(db);
    let original = files(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    {
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        for (index, (before, after, expected)) in cases.iter().enumerate() {
            assert_eq!(diff(&source, *before, *after).unwrap(), *expected, "case {index}");
            assert_eq!(diff(&source, *after, *after).unwrap(), [], "case {index}");
        }
        assert_eq!(diff(&source, empty, empty).unwrap(), []);
    }
    assert_eq!(files(directory.path()), original);
}

#[test]
fn archive_traversal_failures_are_exact() {
    use trie_db::NodeCodec as _;
    type Layout = LayoutV1<BlakeTwo256>;
    let chain = &sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), chain);
    let db = open(directory.path());
    let empty = EMPTY_TRIE_ROOT;
    let value = vec![7; 64];
    let key = b"stored".to_vec();
    let mut memory = PrefixedMemoryDB::default();
    let _ = sp_trie::delta_trie_root::<Layout, _, _, _, _, _>(
        &mut memory,
        empty,
        [(key.clone(), Some(value.clone()))],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory.clone());

    let missing_value_key = b"missing".to_vec();
    let missing_value = vec![8; 64];
    let missing_value_root = sp_trie::delta_trie_root::<Layout, _, _, _, _, _>(
        &mut memory,
        empty,
        [(missing_value_key.clone(), Some(missing_value.clone()))],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory.clone());
    let missing_hash = BlakeTwo256::hash(&missing_value);
    db.delete_cf(
        db.cf_handle("col1").unwrap(),
        sp_trie::prefixed_key::<BlakeTwo256>(&missing_hash, (&missing_value_key, None)),
    )
    .unwrap();

    let malformed = vec![0xFF];
    let malformed_root = BlakeTwo256::hash(&malformed);
    put(&db, "col1", malformed_root.as_bytes(), &malformed);
    let wrong_hash = H256::repeat_byte(70);
    put(&db, "col1", wrong_hash.as_bytes(), &malformed);
    let odd = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
        [0x01].into_iter(),
        1,
        trie_db::node::Value::Inline(b"odd"),
    );
    let odd_root = BlakeTwo256::hash(&odd);
    put(&db, "col1", odd_root.as_bytes(), &odd);

    let mut bad_children = Vec::new();
    for (key, value) in [
        ([sp_storage::well_known_keys::CHILD_STORAGE_KEY_PREFIX, b"invalid"].concat(), vec![0; 32]),
        (ChildInfo::new_default(b"short").prefixed_storage_key().into_inner(), vec![0; 31]),
        (ChildInfo::new_default(b"hashed").prefixed_storage_key().into_inner(), vec![0; 64]),
    ] {
        let mut memory = PrefixedMemoryDB::default();
        bad_children.push(
            sp_trie::delta_trie_root::<Layout, _, _, _, _, _>(
                &mut memory,
                empty,
                [(key, Some(value))],
                None,
                None,
            )
            .unwrap(),
        );
        nodes(&db, memory);
    }
    drop(db);
    let original = files(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    {
        let source = Db::open(directory.path(), secondary.path(), chain).unwrap();
        assert!(matches!(
            diff(&source, empty, H256::repeat_byte(91)),
            Err(trie::DiffError::Trie(error)) if matches!(*error, sp_trie::TrieError::<Layout>::InvalidStateRoot(hash) if hash == H256::repeat_byte(91))
        ));
        assert!(matches!(
            diff(&source, empty, missing_value_root),
            Err(trie::DiffError::Trie(error)) if matches!(*error, sp_trie::TrieError::<Layout>::IncompleteDatabase(hash) if hash == missing_hash)
        ));
        assert!(matches!(
            diff(&source, empty, malformed_root),
            Err(trie::DiffError::Trie(error)) if matches!(*error, sp_trie::TrieError::<Layout>::DecoderError(hash, _) if hash == malformed_root)
        ));
        assert!(matches!(
            diff(&source, empty, wrong_hash),
            Err(trie::DiffError::Hash { expected }) if expected == wrong_hash
        ));
        // reason: a `before` node is hashed once, as it is held for the commit; that hash
        // authenticates it as the `after` side's own does.
        assert!(matches!(
            diff(&source, wrong_hash, empty),
            Err(trie::DiffError::Hash { expected }) if expected == wrong_hash
        ));
        assert!(matches!(
            diff(&source, empty, odd_root),
            Err(trie::DiffError::Trie(error)) if matches!(*error, sp_trie::TrieError::<Layout>::ValueAtIncompleteKey(_, _))
        ));
        for root in bad_children {
            assert!(matches!(diff(&source, empty, root), Err(trie::DiffError::Child)));
        }
    }
    assert_eq!(files(directory.path()), original);
}

#[test]
fn archive_traversal_skips_unchanged() {
    let chain = &sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), chain);
    let db = open(directory.path());
    let empty = EMPTY_TRIE_ROOT;
    let mut memory = PrefixedMemoryDB::default();
    let mut rows = Vec::new();
    for index in 0_u16..256 {
        rows.push((
            [&[0x80][..], &index.to_be_bytes()].concat(),
            Some(vec![(index % 251) as u8; 64]),
        ));
    }
    rows.push((vec![0x10], Some(vec![1])));
    let before = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        empty,
        rows.clone(),
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory.clone());
    let after = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
        &mut memory,
        before,
        [(vec![0x10], Some(vec![2]))],
        None,
        None,
    )
    .unwrap();
    nodes(&db, memory);
    for (key, value) in &rows[..256] {
        let hash = BlakeTwo256::hash(value.as_ref().unwrap());
        db.delete_cf(
            db.cf_handle("col1").unwrap(),
            sp_trie::prefixed_key::<BlakeTwo256>(&hash, (key, None)),
        )
        .unwrap();
    }
    drop(db);
    let original = files(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    {
        let source = Db::open(directory.path(), secondary.path(), chain).unwrap();
        assert_eq!(
            diff(&source, before, after).unwrap(),
            vec![(None, vec![0x10], Some(StorageBytes::inline(vec![2])))]
        );
        assert!(matches!(diff(&source, empty, before), Err(trie::DiffError::Trie(_))));
    }
    assert_eq!(files(directory.path()), original);
}

#[test]
fn consecutive_diffs_fetch_shared_nodes_once() {
    let chain = &sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), chain);
    let db = open(directory.path());
    let mut memory = PrefixedMemoryDB::default();
    let mut roots = vec![EMPTY_TRIE_ROOT];
    let rows =
        (0_u16..256).map(|index| ([&[0x80][..], &index.to_be_bytes()].concat(), Some(vec![1])));
    for changes in [
        rows.collect::<Vec<_>>(),
        vec![(vec![0x80, 0, 7], Some(vec![2]))],
        vec![(vec![0x80, 0, 7], Some(vec![3]))],
    ] {
        let root = sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
            &mut memory,
            *roots.last().unwrap(),
            changes,
            None,
            None,
        )
        .unwrap();
        nodes(&db, memory.clone());
        roots.push(root);
    }
    drop(db);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), chain).unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "a column the diff never fetched from records no fetch"
    )]
    let fetches = || READS.take().get(COLUMNS[usize::from(STATE)]).copied().unwrap_or_default();
    let [first, second] = [[1, 2], [2, 3]].map(|[before, after]| {
        let _ = READS.take();
        let rows = diff(&source, roots[before], roots[after]).unwrap();
        (rows, fetches())
    });
    let mut chained =
        trie::Diff::new(&source, &roots[1], &roots[1], shukuzo_store::SeedableRandomState::fixed())
            .then(&roots[2]);
    let _ = READS.take();
    assert_eq!(chained.by_ref().map(|row| change(row.unwrap())).collect::<Vec<_>>(), first.0);
    assert_eq!(fetches(), first.1);
    let mut chained = chained.then(&roots[3]);
    assert_eq!(chained.by_ref().map(|row| change(row.unwrap())).collect::<Vec<_>>(), second.0);
    // reason: one changed key reads one path on each side, and the first diff verified the
    // second's whole `before` path as its `after` path.
    assert_eq!(fetches() * 2, second.1);
    // reason: the commit reads the parent nodes a diff hands it before the store's, so a taken
    // node is handed on as a fetched one is.
    let mut fresh =
        trie::Diff::new(&source, &roots[2], &roots[3], shukuzo_store::SeedableRandomState::fixed());
    assert_eq!(fresh.by_ref().count(), second.0.len());
    let (mut parents, charged) = chained.parents();
    let (mut fresh_parents, fresh_charged) = fresh.parents();
    assert_eq!(charged, fresh_charged);
    let mut drained = parents.drain();
    assert_eq!(
        drained.keys().collect::<HashSet<_>>(),
        fresh_parents.drain().keys().collect::<HashSet<_>>()
    );
    let allocated = drained
        .drain()
        .map(|(_, value)| value)
        .map(|(bytes, _)| bytes.capacity() + size_of::<(H256, (Vec<u8>, i32))>())
        .sum::<usize>();
    assert!(charged >= allocated);
    assert!(chained.parents().1 < charged);
    assert_eq!(second.0, vec![(None, vec![0x80, 0, 7], Some(StorageBytes::inline(vec![3])))]);
}

/// The blake2b of every file under `path` with its device, inode and length, without its times,
/// which parity-db's open of a `ParityDB` source it reads in place updates.
fn contents(path: &Path) -> Contents {
    let (_, files) = files(path);
    files.into_iter().map(|(name, (hash, id))| (name, (hash, (id.0, id.1, id.2)))).collect()
}

fn files(path: &Path) -> Snapshot {
    let directory = fs::metadata(path).unwrap();
    let identity = |metadata: &fs::Metadata| {
        (
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.ctime(),
            metadata.ctime_nsec(),
        )
    };
    let entries = fs::read_dir(path).unwrap().map(|entry| {
        let entry = entry.unwrap();
        let metadata = fs::symlink_metadata(entry.path()).unwrap();
        (entry.file_name(), (content(&entry.path()), identity(&metadata)))
    });
    (identity(&directory), entries.collect())
}

/// Asserts that `secondary` holds a link to every file of `source` but a lock of its own.
fn assert_linked(source: &Path, secondary: &Path) {
    let source = fs::canonicalize(source).unwrap();
    let mut linked = 0;
    for entry in fs::read_dir(&source).unwrap() {
        let name = entry.unwrap().file_name();
        if name != "lock" {
            assert_eq!(fs::read_link(secondary.join(&name)).unwrap(), source.join(&name));
            linked += 1;
        }
    }
    assert!(linked > 0);
    assert!(fs::symlink_metadata(secondary.join("lock")).unwrap().is_file());
    assert_eq!(fs::read_dir(secondary).unwrap().count(), linked + 1);
}

/// Whether `result` refuses a source for `why`.
fn unsupported<T>(result: Result<T, ReadError>, why: &str) -> bool {
    matches!(result, Err(ReadError::Unsupported(found)) if found == why)
}

pub(crate) fn open(path: &Path) -> DB {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    DB::open_cf(&options, path, COLUMNS).unwrap()
}

pub(crate) fn put(db: &DB, column: &str, key: &[u8], value: &[u8]) {
    db.put_cf(db.cf_handle(column).unwrap(), key, value).unwrap();
}

pub(crate) fn key(header: &Header) -> Vec<u8> {
    Vec::from(lookup_key(header.number, &header.hash()))
}

/// The body the source holds under `header`'s lookup key, as it is.
fn body(source: &Db, header: &Header) -> Option<Vec<u8>> {
    source.get(crate::archive::BODY, &lookup_key(header.number, &header.hash())).unwrap()
}

pub(crate) fn header(db: &DB, header: &Header) {
    let key = key(header);
    let mut batch = WriteBatch::default();
    batch.put_cf(db.cf_handle("col3").unwrap(), header.number.to_be_bytes(), &key);
    batch.put_cf(db.cf_handle("col3").unwrap(), header.hash().as_bytes(), &key);
    batch.put_cf(db.cf_handle("col4").unwrap(), &key, header.encode());
    db.write(batch).unwrap();
}

static SAMPLE_CHAIN_BUILDS: AtomicUsize = AtomicUsize::new(0);

fn sample_chain() -> shukuzo_store::chain::Request {
    static CHAIN: std::sync::LazyLock<shukuzo_store::chain::Request> =
        std::sync::LazyLock::new(|| {
            let _ = SAMPLE_CHAIN_BUILDS.fetch_add(1, Ordering::Relaxed);
            chain(&[shukuzo_test_support::spec::small_genesis()])
        });
    CHAIN.clone()
}

#[test]
fn archive_chain_is_built_once() {
    let first = sample_chain();
    let second = sample_chain();
    assert_eq!(SAMPLE_CHAIN_BUILDS.load(Ordering::Relaxed), 1);
    assert_eq!(first.genesis(), second.genesis());
    assert_eq!(first.genesis_hash(), second.genesis_hash());
    assert_eq!(first.requested_blocks_per_file(), second.requested_blocks_per_file());
}

pub(crate) fn sample_archive(path: &Path, chain: &Spec<impl Sized>) -> Header {
    let db = open(path);
    let genesis = chain.genesis();
    header(&db, genesis);
    for (column, key, value) in [
        ("col0", b"type".as_slice(), b"full".as_slice()),
        ("col0", b"gen", genesis.hash().as_bytes()),
        ("col2", b"mode", b"archive"),
    ] {
        put(&db, column, key, value);
    }
    put(&db, "col5", &key(genesis), &Vec::<OpaqueExtrinsic>::new().encode());
    let block = Header {
        parent_hash: genesis.hash(),
        number: 1,
        state_root: H256::repeat_byte(9),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::<Vec<u8>>::new(), StateVersion::V1),
        digest: Default::default(),
    };
    header(&db, &block);
    drop(db);
    fs::write(path.join("db_version"), b"4").unwrap();
    block
}

#[test]
fn archive_records_are_exact() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let block = sample_archive(directory.path(), &chain);
    let ordinary = OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![4, 1, 2, 3])).unwrap();
    let other = OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![4, 8, 9, 10])).unwrap();
    let justifications =
        vec![(*b"TEST", vec![3_u8, 5, 8]), (sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![13, 21])];
    {
        let db = open(directory.path());
        put(&db, "col5", &key(&block), &vec![ordinary.clone(), other.clone()].encode());
        put(&db, "col6", &key(&block), &justifications.encode());
    }
    let before = files(directory.path());
    {
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        assert_eq!(source.header(&block.hash()).unwrap(), Some(block.clone()));
        assert_eq!(source.hash(0).unwrap(), Some(chain.genesis().hash()));
        assert_eq!(source.hash(1).unwrap(), Some(block.hash()));
        assert_eq!(source.hash(2).unwrap(), None);
        assert_eq!(source.header(&H256::zero()).unwrap(), None);
        assert_eq!(source.header_with_proof(2).unwrap(), None);
        assert_eq!(source.header_with_proof(0).unwrap(), Some((chain.genesis().clone(), None)));
        assert_eq!(
            source.header_with_proof(1).unwrap(),
            Some((block.clone(), Some(vec![13_u8, 21])))
        );
        assert_eq!(body(&source, chain.genesis()), Some(Vec::<OpaqueExtrinsic>::new().encode()));
        assert_eq!(body(&source, &block), Some(vec![ordinary, other].encode()));
    }
    assert_eq!(files(directory.path()), before);
}

#[test]
fn archive_source_is_unchanged() {
    let chain = sample_chain();
    for mode in [b"archive".as_slice(), b"archive_canonical"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let block = sample_archive(directory.path(), &chain);
        {
            put(&open(directory.path()), "col2", b"mode", mode);
        }
        let before = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
        assert_eq!(body(&source, &block), None);
        drop(source);
        assert_eq!(files(directory.path()), before);
    }
}

#[test]
fn archive_errors_are_exact() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let block = sample_archive(directory.path(), &chain);
    let before = files(directory.path());
    assert!(unsupported(Db::open(directory.path(), directory.path(), &chain), reason::DIRECTORY));
    let empty = shukuzo_test_utils::directory::scratch();
    assert!(unsupported(Db::open(empty.path(), empty.path(), &chain), reason::DIRECTORY));
    let occupied = shukuzo_test_utils::directory::scratch();
    fs::write(occupied.path().join("keep"), b"owned").unwrap();
    let occupied_before = files(occupied.path());
    assert!(unsupported(Db::open(directory.path(), occupied.path(), &chain), reason::DIRECTORY));
    assert_eq!(files(occupied.path()), occupied_before);
    assert_eq!(files(directory.path()), before);
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();

    drop(source);
    assert_eq!(files(directory.path()), before);

    let seed = directory.path();
    let seed_before = before;

    for (name, bytes, expected) in
        [("db_version", b"44".as_slice(), reason::VERSION), ("index_00_16", b"", reason::INDEX)]
    {
        let source = shukuzo_test_utils::directory::scratch();
        fs::write(source.path().join(name), bytes).unwrap();
        if name.starts_with("index_") {
            fs::write(source.path().join("lock"), b"").unwrap();
        }
        let before = files(source.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        assert!(unsupported(Db::open(source.path(), secondary.path(), &chain), expected));
        assert_eq!(files(source.path()), before);
    }
    let invalid = shukuzo_test_utils::directory::scratch();
    let secondary = shukuzo_test_utils::directory::scratch();
    assert!(unsupported(Db::open(invalid.path(), secondary.path(), &chain), reason::IDENTITY));
    for name in ["lock", "metadata"] {
        fs::write(invalid.path().join(name), b"").unwrap();
    }
    fs::create_dir(invalid.path().join("not-a-file")).unwrap();
    let non_regular = Db::open(invalid.path(), secondary.path(), &chain).err().unwrap();
    assert!(
        matches!(&non_regular, ReadError::Unsupported(why) if why.contains("non-regular file")),
        "{non_regular}"
    );

    for (column, record, data, expected) in [
        ("col0", b"type".to_vec(), b"light".to_vec(), "metadata"),
        ("col0", b"gen".to_vec(), vec![0; 32], "chain"),
        ("col2", b"mode".to_vec(), b"constrained".to_vec(), "pruning"),
        ("col3", block.hash().as_bytes().to_vec(), vec![1], "key"),
        ("col3", block.hash().as_bytes().to_vec(), vec![0; 36], "header"),
        ("col4", key(&block), vec![255], "decode"),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        fs::remove_dir(directory.path()).unwrap();
        shukuzo_test_utils::directory::copy(seed, directory.path());
        put(&open(directory.path()), column, &record, &data);
        let before = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let result = Db::open(directory.path(), secondary.path(), &chain)
            .and_then(|source| source.header(&block.hash()).map(|_| ()));
        let error = result.unwrap_err();
        let refused = match expected {
            "decode" => matches!(error, ReadError::Decode(_)),
            _ => {
                let why = match expected {
                    "metadata" => reason::METADATA,
                    "chain" => reason::CHAIN,
                    "pruning" => reason::PRUNING,
                    "key" => reason::KEY,
                    _ => reason::HEADER,
                };
                matches!(&error, ReadError::Unsupported(found) if found == why)
            }
        };
        assert!(refused, "{expected}: {error:?}");
        assert_eq!(files(directory.path()), before);
    }

    let columns = shukuzo_test_utils::directory::scratch();
    let mut options = Options::default();
    options.create_if_missing(true);
    drop(DB::open(&options, columns.path()).unwrap());
    fs::write(columns.path().join("db_version"), b"4").unwrap();
    let before = files(columns.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    assert!(unsupported(Db::open(columns.path(), secondary.path(), &chain), reason::COLUMNS));
    assert_eq!(files(columns.path()), before);

    let damaged = shukuzo_test_utils::directory::scratch();
    fs::write(damaged.path().join("db_version"), b"4").unwrap();
    fs::write(damaged.path().join("CURRENT"), b"missing-manifest\n").unwrap();
    let before = files(damaged.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    assert!(matches!(
        Db::open(damaged.path(), secondary.path(), &chain),
        Err(ReadError::Database(_))
    ));
    assert_eq!(files(damaged.path()), before);

    for failure in ["missing", "justification", "number", "hash", "header"] {
        let directory = shukuzo_test_utils::directory::scratch();
        fs::remove_dir(directory.path()).unwrap();
        shukuzo_test_utils::directory::copy(seed, directory.path());
        {
            let db = open(directory.path());
            match failure {
                "missing" => db.delete_cf(db.cf_handle("col4").unwrap(), key(&block)).unwrap(),
                "justification" => put(&db, "col6", &key(&block), &[255]),
                "number" => put(&db, "col3", &1u32.to_be_bytes(), &key(chain.genesis())),
                "hash" => {
                    let mut wrong = key(&block);
                    wrong[..4].copy_from_slice(&2u32.to_be_bytes());
                    put(&db, "col3", block.hash().as_bytes(), &wrong);
                    put(&db, "col4", &wrong, &block.encode());
                }
                "header" => {
                    let mut wrong = block.clone();
                    wrong.state_root = H256::repeat_byte(8);
                    put(&db, "col4", &key(&block), &wrong.encode());
                }
                _ => unreachable!(),
            }
        }
        let before = files(directory.path());
        {
            let secondary = shukuzo_test_utils::directory::scratch();
            let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
            let error = match failure {
                "missing" | "hash" | "header" => source.header(&block.hash()).unwrap_err(),
                "number" => source.hash(1).unwrap_err(),
                _ => source.header_with_proof(1).unwrap_err(),
            };

            let refused = match failure {
                "missing" => matches!(error, ReadError::Missing(4)),
                "justification" => matches!(error, ReadError::Decode(_)),
                _ => matches!(&error, ReadError::Unsupported(why) if why == reason::HEADER),
            };
            assert!(refused, "{failure}: {error:?}");
        }
        assert_eq!(files(directory.path()), before);
    }
    assert_eq!(files(seed), seed_before);
}

#[test]
fn parity_native_writer_excludes_archive_copy() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = parity_archive(directory.path(), &chain);
    let writer = parity_db::Db::open(&parity::options(directory.path())).unwrap();
    let original = files(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    let Err(ReadError::Parity(parity_db::Error::Locked(cause))) =
        Db::open(directory.path(), secondary.path(), &chain)
    else {
        panic!("an existing native writer must exclude the archive reader")
    };
    assert_eq!(cause.kind(), std::io::ErrorKind::WouldBlock, "{cause:?}");
    assert!(fs::read_dir(secondary.path()).unwrap().next().is_none());
    assert_eq!(files(directory.path()), original);
    drop(writer);
}

#[test]
fn parity_native_exclusion_precedes_protected_inventory() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = parity_archive(directory.path(), &chain);
    let writer = parity_db::Db::open(&parity::options(directory.path())).unwrap();
    let sentinel = directory.path().join("inspection-must-not-reach-this-directory");
    fs::create_dir(&sentinel).unwrap();
    let secondary = shukuzo_test_utils::directory::scratch();
    let Err(ReadError::Parity(parity_db::Error::Locked(cause))) =
        Db::open(directory.path(), secondary.path(), &chain)
    else {
        panic!("a native writer must be refused before the source is inspected")
    };
    assert_eq!(cause.kind(), std::io::ErrorKind::WouldBlock, "{cause:?}");
    assert!(sentinel.is_dir());
    assert!(fs::read_dir(secondary.path()).unwrap().next().is_none());
    drop(writer);
}

fn parity_preflight_refusal(change: &str) {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    fs::write(directory.path().join("lock"), b"").unwrap();
    fs::write(directory.path().join("metadata"), b"").unwrap();
    match change {
        "empty_table" => {
            fs::write(directory.path().join("table_00_00"), b"").unwrap();
        }
        "bad_table" => {
            fs::write(directory.path().join("table_0_00"), b"x").unwrap();
        }
        "indexes" => {
            for bits in [16, 17] {
                fs::File::create(directory.path().join(format!("index_00_{bits}")))
                    .unwrap()
                    .set_len((1u64 << bits) * 512 + 16 * 1024)
                    .unwrap();
            }
        }
        _ => fs::write(directory.path().join(change), b"").unwrap(),
    }
    let original = files(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    let Err(error) = Db::open(directory.path(), secondary.path(), &chain) else {
        panic!("a structurally invalid Parity source must be refused")
    };
    let ReadError::Unsupported(why) = &error else { panic!("{change}: {error:?}") };
    let refused = match change {
        "empty_table" => why.starts_with("archive value table is empty: "),
        "bad_table" => why == reason::TABLE,
        "indexes" => why.starts_with("archive column 0 has multiple indexes"),
        _ => why == reason::RECOVERY,
    };
    assert!(refused, "{change}: {error:?}");
    assert!(
        fs::read_dir(secondary.path()).unwrap().next().is_none(),
        "{change}: preflight refused after copying input: {error}"
    );
    assert_eq!(files(directory.path()), original);
}

#[test]
fn parity_zero_length_value_table_is_refused() {
    parity_preflight_refusal("empty_table");
}

#[test]
fn parity_multiple_indexes_are_refused() {
    parity_preflight_refusal("indexes");
}

#[test]
fn parity_logs_are_refused() {
    parity_preflight_refusal("log");
}

#[test]
fn parity_bad_table_name_is_refused() {
    parity_preflight_refusal("bad_table");
}

#[test]
fn parity_log_backup_is_refused() {
    parity_preflight_refusal("log-backup");
}

#[test]
fn parity_numbered_log_is_refused() {
    parity_preflight_refusal("log0");
}

#[test]
fn parity_source_lock_is_existing_read_only_and_exclusive() {
    use rustix::fs::OFlags;
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = parity_archive(directory.path(), &chain);
    let lock = parity::lock(directory.path()).unwrap();
    assert!(parity_db::Db::open(&parity::options(directory.path())).is_err());
    drop(lock);
    fs::set_permissions(directory.path().join("lock"), fs::Permissions::from_mode(0o444)).unwrap();
    let original = files(directory.path());
    let lock = parity::lock(directory.path()).unwrap();
    assert_eq!(rustix::fs::fcntl_getfl(&lock).unwrap() & OFlags::RWMODE, OFlags::RDONLY);
    assert!(matches!(parity::lock(directory.path()), Err(ReadError::Parity(_))));
    assert!(parity_db::Db::open(&parity::options(directory.path())).is_err());
    assert_eq!(files(directory.path()), original);
    drop(lock);
    drop(parity::lock(directory.path()).unwrap());
    assert_eq!(files(directory.path()), original);
}

#[test]
fn parity_lock_refusals_precede_materialization() {
    let chain = sample_chain();
    // This snapshot includes the invalid lock that the open must refuse.
    let snapshot = |path: &Path| {
        let identity = |metadata: &fs::Metadata| {
            (
                metadata.dev(),
                metadata.ino(),
                metadata.mode(),
                metadata.len(),
                metadata.mtime(),
                metadata.mtime_nsec(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            )
        };
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let metadata = fs::symlink_metadata(entry.path()).unwrap();
            let content = if metadata.file_type().is_symlink() {
                let target = fs::read_link(entry.path()).unwrap();
                let mut hash = blake2b_simd::Params::new().hash_length(32).to_state();
                let _ = hash.update(target.as_os_str().as_encoded_bytes());
                hash.finalize().as_bytes().try_into().unwrap()
            } else {
                assert!(metadata.is_file());
                content(&entry.path())
            };
            let _ = files.insert(entry.file_name(), (content, identity(&metadata)));
        }
        (identity(&fs::metadata(path).unwrap()), files)
    };
    for change in ["missing", "symlink", "held", "ambiguous", "unrelated_rocks_lock"] {
        let directory = shukuzo_test_utils::directory::scratch();
        let _ = parity_archive(directory.path(), &chain);
        let lock_path = directory.path().join("lock");
        let outside = shukuzo_test_utils::directory::scratch();
        let held = match change {
            "missing" | "unrelated_rocks_lock" => {
                fs::remove_file(&lock_path).unwrap();
                None
            }
            "symlink" => {
                fs::remove_file(&lock_path).unwrap();
                fs::write(outside.path().join("lock"), b"").unwrap();
                std::os::unix::fs::symlink(outside.path().join("lock"), &lock_path).unwrap();
                None
            }
            "held" => Some(parity::lock(directory.path()).unwrap()),
            "ambiguous" => {
                fs::write(directory.path().join("db_version"), b"4").unwrap();
                None
            }
            _ => unreachable!(),
        };
        if change == "unrelated_rocks_lock" {
            fs::write(directory.path().join("LOCK"), b"").unwrap();
        }
        let native_alias = if change == "unrelated_rocks_lock" {
            match fs::symlink_metadata(&lock_path) {
                Ok(lower) => {
                    let upper = fs::symlink_metadata(directory.path().join("LOCK")).unwrap();
                    assert!(lower.is_file() && upper.is_file());
                    assert_eq!((lower.dev(), lower.ino()), (upper.dev(), upper.ino()));
                    true
                }
                Err(error) => {
                    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
                    false
                }
            }
        } else {
            false
        };
        let original = snapshot(directory.path());
        let held = if native_alias {
            assert!(held.is_none());
            let lock = parity::lock(directory.path()).unwrap();
            assert!(matches!(
                parity_db::Db::open(&parity::options(directory.path())),
                Err(parity_db::Error::Locked(_))
            ));
            Some(lock)
        } else {
            held
        };
        let secondary = shukuzo_test_utils::directory::scratch();
        let error = Db::open(directory.path(), secondary.path(), &chain).err().unwrap();
        let refused = match change {
            "ambiguous" => unsupported::<()>(Err(error), reason::IDENTITY),
            _ => matches!(error, ReadError::Parity(parity_db::Error::Locked(_))),
        };
        assert!(refused, "{change}");
        assert!(fs::read_dir(secondary.path()).unwrap().next().is_none());
        assert_eq!(
            lock_path.exists(),
            (change != "missing" && change != "unrelated_rocks_lock") || native_alias
        );
        assert_eq!(snapshot(directory.path()), original);
        drop(held);
    }
}

#[test]
fn parity_empty_column_does_not_require_an_index() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, after) = parity_archive(directory.path(), &chain);
    let listed = contents(directory.path());
    let column = (0..COLUMNS.len())
        .find(|column| {
            !listed.keys().any(|name| {
                name.as_encoded_bytes().starts_with(format!("index_{column:02}_").as_bytes())
                    || name.as_encoded_bytes().starts_with(format!("table_{column:02}_").as_bytes())
            })
        })
        .expect("the sample archive has an unmaterialized empty column");
    let original = contents(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    assert_eq!(source.get(column as u8, b"absent").unwrap(), None);
    assert_eq!(source.header(&after.hash()).unwrap(), Some(after));
    assert_eq!(contents(directory.path()), original);
}

#[test]
fn parity_source_stays_locked_while_open() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let (_, after) = parity_archive(directory.path(), &chain);
    let original = contents(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    let source = Db::open(directory.path(), secondary.path(), &chain).unwrap();
    assert_eq!(source.header(&after.hash()).unwrap(), Some(after));
    assert_linked(directory.path(), secondary.path());
    // reason: parity-db holds the lock of the directory it opened, a file apart from the source's,
    // so the lock that refuses the source's writers is the one the open took before it inspected
    // the source and has not released.
    assert!(matches!(
        parity_db::Db::open_read_only(&parity::options(secondary.path())),
        Err(parity_db::Error::Locked(_))
    ));
    let inode = |path: &Path| fs::symlink_metadata(path.join("lock")).unwrap().ino();
    assert_ne!(inode(directory.path()), inode(secondary.path()));
    assert!(matches!(
        parity_db::Db::open(&parity::options(directory.path())),
        Err(parity_db::Error::Locked(_))
    ));
    assert!(matches!(
        parity::lock(directory.path()),
        Err(ReadError::Parity(parity_db::Error::Locked(_)))
    ));
    drop(source);
    assert_eq!(contents(directory.path()), original);
    drop(parity_db::Db::open(&parity::options(directory.path())).unwrap());
}

#[test]
fn parity_refused_open_releases_the_source_lock() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = parity_archive(directory.path(), &chain);
    let database = parity_db::Db::open(&parity::options(directory.path())).unwrap();
    database.commit([(super::META, b"type".to_vec(), Some(b"light".to_vec()))]).unwrap();
    drop(database);
    drop(parity_db::Db::open(&parity::options(directory.path())).unwrap());
    let original = contents(directory.path());
    let secondary = shukuzo_test_utils::directory::scratch();
    assert!(unsupported(Db::open(directory.path(), secondary.path(), &chain), reason::METADATA));
    drop(parity::lock(directory.path()).unwrap());
    assert_eq!(contents(directory.path()), original);
}

#[test]
fn journal_nodes_are_borrowed_across_prefixes() {
    for count in [0usize, 1, 5, 9] {
        let mut builder = JournalBuilder::default();
        let hashes: Vec<_> = (0..count)
            .map(|index| {
                let prefix = if count == 1 {
                    u64::MAX
                } else {
                    (u128::from(u64::MAX) * index as u128 / (count - 1) as u128) as u64
                };
                let mut hash = [0; 32];
                hash[..8].copy_from_slice(&prefix.to_be_bytes());
                H256(hash)
            })
            .collect();
        for (index, hash) in hashes.iter().enumerate().rev() {
            builder.insert(hash, &[index as u8]).unwrap();
            builder.insert(hash, &[index as u8]).unwrap();
        }
        let journal = builder.sort();
        let bucket_count = journal.buckets.len() - 1;
        assert_eq!(journal.nodes.len(), count);
        for (index, hash) in hashes.iter().enumerate() {
            let found = journal.get(hash).unwrap();
            assert_eq!(found, &[index as u8]);
        }
        for bucket in 0..bucket_count {
            let prefix = (bucket as u64) << journal.shift;
            let mut hash = [255; 32];
            hash[..8].copy_from_slice(&prefix.to_be_bytes());
            assert!(journal.get(&H256(hash)).is_none());
            let start = journal.buckets[bucket];
            let end = journal.buckets[bucket + 1];
            assert!(
                journal.nodes[start..end]
                    .iter()
                    .all(|row| Journal::bucket(&row.hash, journal.shift) == bucket)
            );
        }
        assert_eq!(journal.buckets[bucket_count], count);
    }
}

#[test]
fn parity_metadata_is_validated_before_copying() {
    let chain = sample_chain();
    for metadata in [
        b"salt=00\n".as_slice(),
        b"version=8\nsalt=0000000000000000000000000000000000000000000000000000000000000000\n",
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        fs::write(directory.path().join("lock"), b"unchanged lock").unwrap();
        fs::write(directory.path().join("metadata"), metadata).unwrap();
        fs::write(directory.path().join("table_00_00"), b"must not be copied").unwrap();
        let original = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        assert!(Db::open(directory.path(), secondary.path(), &chain).is_err());
        assert!(
            fs::read_dir(secondary.path()).unwrap().next().is_none(),
            "metadata must be refused before copying"
        );
        assert_eq!(files(directory.path()), original);
        drop(parity::lock(directory.path()).unwrap());
    }
}

#[test]
fn parity_missing_lock_is_refused() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    fs::write(directory.path().join("metadata"), b"must not be parsed").unwrap();
    let original = files(directory.path());
    let protected = directory.path().join("inspection-must-not-reach-this-directory");
    fs::create_dir(&protected).unwrap();
    let secondary = shukuzo_test_utils::directory::scratch();
    let Err(ReadError::Parity(parity_db::Error::Locked(cause))) =
        Db::open(directory.path(), secondary.path(), &chain)
    else {
        panic!("missing native lock must refuse before source inspection")
    };
    assert_eq!(cause.raw_os_error(), Some(rustix::io::Errno::NOENT.raw_os_error()));
    assert!(protected.is_dir());
    assert!(fs::read_dir(secondary.path()).unwrap().next().is_none());
    // reason: the protected directory's creation and removal change only the directory's times.
    fs::remove_dir(&protected).unwrap();
    assert_eq!(files(directory.path()).1, original.1);
}

#[test]
fn parity_open_never_collects_stats() {
    let directory = shukuzo_test_utils::directory::scratch();
    assert!(!parity::options(directory.path()).stats);
}

#[test]
fn archive_journal_refuses_trailing_scale_bytes_without_changing_the_source() {
    let chain = sample_chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let _ = sample_archive(directory.path(), &chain);
    let record =
        (H256::zero(), H256::zero(), Vec::<(Vec<u8>, Vec<u8>)>::new(), Vec::<Vec<u8>>::new())
            .encode();
    for trailing in [false, true] {
        let mut bytes = record.clone();
        if trailing {
            bytes.push(0);
        }
        {
            let db = open(directory.path());
            put(&db, "col2", b"last_canonical", &(chain.genesis().hash(), 0_u64).encode());
            put(&db, "col2", &journal_key(1, 0), &bytes);
        }
        let original = files(directory.path());
        let secondary = shukuzo_test_utils::directory::scratch();
        let opened = Db::open(directory.path(), secondary.path(), &chain);
        if trailing {
            assert!(matches!(
                opened,
                Err(ReadError::Decode(ScaleError::UnexpectedBytes { count: 1 }))
            ));
        } else {
            let source = opened.unwrap();
            assert!(source.journal.nodes.is_empty());
            drop(source);
        }
        assert_eq!(files(directory.path()), original);
    }
}
