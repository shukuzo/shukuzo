use core::iter;
use core::ops::Bound;
use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use parity_scale_codec::{Decode as _, Encode as _};
use redb::StorageBackend;
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_core::traits::Externalities;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{
    Backend as _, InMemoryBackend, IterArgs, OverlayedChanges, TrieBackendBuilder,
};
use sp_storage::{ChildInfo, StateVersion, Storage, StorageChild};

use crate::execution::pool::{Completed, Pool, Response};
use crate::nodes::stored::StoredRow;

const CACHE: usize = 64 << 10;

/// One iteration's pairs, in order.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// A state written under V0, then partly under V1, with shared and distinct child roots.
fn source() -> InMemoryBackend<BlakeTwo256> {
    let data = BTreeMap::from([(b"key".to_vec(), vec![7; 64]), (b"tiny".to_vec(), vec![1])]);
    let storage = Storage {
        top: BTreeMap::from([
            (b"a".to_vec(), vec![2]),
            (b"abc".to_vec(), vec![3; 64]),
            (b"abdef".to_vec(), vec![4; 96]),
            (b"spacekey".to_vec(), vec![7; 64]),
            (Vec::new(), vec![5; 40]),
        ]),
        children_default: [b"space".as_slice(), b"alias"]
            .into_iter()
            .map(|key| {
                let child_info = ChildInfo::new_default(key);
                (key.to_vec(), StorageChild { data: data.clone(), child_info })
            })
            .chain([(
                b"other".to_vec(),
                StorageChild {
                    data: BTreeMap::from([
                        (b"key".to_vec(), vec![9; 64]),
                        (b"tiny".to_vec(), vec![2]),
                        (b"twig".to_vec(), vec![3]),
                    ]),
                    child_info: ChildInfo::new_default(b"other"),
                },
            )])
            .collect(),
    };
    let mut backend = InMemoryBackend::<BlakeTwo256>::from((storage, StateVersion::V0));
    backend.insert(
        [(None, vec![(b"abc".to_vec(), Some(vec![8; 64])), (b"b".to_vec(), Some(vec![6; 50]))])],
        StateVersion::V1,
    );
    backend
}

fn completed(store: &crate::Store, source: &InMemoryBackend<BlakeTwo256>) -> Completed {
    let root = *source.root();
    let header = shukuzo_test_support::history::child(store.chain().genesis(), root);
    let pool = Pool::try_new(store, header, 1 << 20).unwrap();
    pool.insert(&Response::whole(source.backend_storage(), &root).unwrap()).unwrap();
    pool.complete().unwrap()
}

#[test]
fn received_state_reads_and_roots_equal_the_sdk_backend() {
    let (_directory, store) = crate::store::tests::history::starting();
    let source = source();
    let completed = completed(&store, &source);
    let keys = [&b""[..], b"a", b"ab", b"abc", b"b", b"key", b"spacekey", b"tiny", b"twig", b"zz"];
    for key in keys {
        assert_eq!(completed.storage(key), source.storage(key), "{key:?}");
        assert_eq!(completed.storage_hash(key), source.storage_hash(key));
        assert_eq!(completed.next_storage_key(key), source.next_storage_key(key));
    }
    let main_pairs = |backend: &dyn Fn(IterArgs<'_>) -> Pairs| {
        let mut prefixed = IterArgs::default();
        prefixed.prefix = Some(b"ab");
        let mut after = IterArgs::default();
        after.start_at = Some(b"abc");
        after.start_at_exclusive = true;
        let mut below = IterArgs::default();
        below.prefix = Some(b"ab");
        below.start_at = Some(b"a");
        let mut below_exclusive = IterArgs::default();
        below_exclusive.prefix = Some(b"ab");
        below_exclusive.start_at = Some(b"a");
        below_exclusive.start_at_exclusive = true;
        let mut inside = IterArgs::default();
        inside.prefix = Some(b"ab");
        inside.start_at = Some(b"abc");
        inside.start_at_exclusive = true;
        [IterArgs::default(), prefixed, after, below, below_exclusive, inside]
            .into_iter()
            .map(backend)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        main_pairs(&|args| completed.pairs(args).unwrap().map(Result::unwrap).collect()),
        main_pairs(&|args| source.pairs(args).unwrap().map(Result::unwrap).collect()),
    );
    for version in [StateVersion::V0, StateVersion::V1] {
        assert_eq!(completed.storage_root(iter::empty(), version).0, *source.root());
    }
    for child in [b"alias".as_slice(), b"other", b"space"].map(ChildInfo::new_default) {
        for key in keys {
            assert_eq!(completed.child_storage(&child, key), source.child_storage(&child, key));
            assert_eq!(
                completed.child_storage_hash(&child, key),
                source.child_storage_hash(&child, key)
            );
            assert_eq!(
                completed.next_child_storage_key(&child, key),
                source.next_child_storage_key(&child, key)
            );
        }
        let child_pairs = |backend: &dyn Fn(IterArgs<'_>) -> Pairs| {
            let mut children = IterArgs::default();
            children.child_info = Some(child.clone());
            let mut child_below = IterArgs::default();
            child_below.child_info = Some(child.clone());
            child_below.prefix = Some(b"t");
            child_below.start_at = Some(b"k");
            let mut child_inside = IterArgs::default();
            child_inside.child_info = Some(child.clone());
            child_inside.prefix = Some(b"t");
            child_inside.start_at = Some(b"tiny");
            [children, child_below, child_inside].into_iter().map(backend).collect::<Vec<_>>()
        };
        assert_eq!(
            child_pairs(&|args| completed.pairs(args).unwrap().map(Result::unwrap).collect()),
            child_pairs(&|args| source.pairs(args).unwrap().map(Result::unwrap).collect()),
        );
        let main = [
            (&b"abc"[..], None),
            (b"new", Some(&[9_u8; 70][..])),
            (b"a", Some(&[1][..])),
            (b"spacekey", Some(&[9_u8; 64][..])),
        ];
        let children = [(b"tiny".as_slice(), Some(&[2_u8; 40][..]))];
        for version in [StateVersion::V0, StateVersion::V1] {
            assert_eq!(
                completed
                    .full_storage_root(
                        main.iter().copied(),
                        iter::once((&child, children.iter().copied())),
                        version,
                    )
                    .0,
                source
                    .full_storage_root(
                        main.iter().copied(),
                        iter::once((&child, children.iter().copied())),
                        version,
                    )
                    .0,
            );
            let (received, received_empty, _) =
                completed.child_storage_root(&child, children.iter().copied(), version);
            let (expected, expected_empty, _) =
                source.child_storage_root(&child, children.iter().copied(), version);
            assert_eq!((received, received_empty), (expected, expected_empty));
        }
    }
}

/// A runtime call that writes and then asks for the storage root, as a configuration call may,
/// answers over the received rows as over the SDK's own backend.
#[test]
fn runtime_root_request_over_received_state_equals_the_sdk() {
    let (_directory, store) = crate::store::tests::history::starting();
    let source = source();
    let completed = completed(&store, &source);
    let child = ChildInfo::new_default(b"space");
    let call = |ext: &mut dyn Externalities| {
        ext.set_storage(b"abdef".to_vec(), vec![1; 80]);
        ext.clear_storage(b"a");
        ext.set_child_storage(&child, b"key".to_vec(), vec![3; 33]);
        ext.storage_root(StateVersion::V1)
    };
    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
    let received = call(&mut sp_state_machine::Ext::new(&mut overlay, &completed, None));
    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
    let expected = call(&mut sp_state_machine::Ext::new(&mut overlay, &source, None));
    assert_eq!(received, expected);
}

fn with_database(
    store: &crate::Store,
    header: shukuzo_core::block::Header,
    db: redb::Database,
) -> Pool {
    Pool {
        write: db.begin_scratch_write().unwrap(),
        db,
        writes: store.core().writes.database("reception"),
        header,
        directory: store.pending().unwrap(),
    }
}

fn storage() -> Storage {
    let child = ChildInfo::new_default(b"space");
    let alias = ChildInfo::new_default(b"alias");
    let data = BTreeMap::from([(b"key".to_vec(), vec![7; 64]), (b"tiny".to_vec(), vec![1])]);
    Storage {
        top: BTreeMap::from([
            (b"spacekey".to_vec(), vec![7; 64]),
            (b"a".to_vec(), vec![2]),
            (b"abc".to_vec(), vec![3]),
            (b"abdef".to_vec(), vec![4; 96]),
            (Vec::new(), vec![5; 40]),
        ]),
        children_default: [child, alias]
            .into_iter()
            .map(|child_info| {
                (child_info.storage_key().to_vec(), StorageChild { data: data.clone(), child_info })
            })
            .collect(),
    }
}

fn versioned(version: StateVersion) -> InMemoryBackend<BlakeTwo256> {
    let storage = storage();
    let empty = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let (root, nodes) = empty.full_storage_root(
        storage.top.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
        storage.children_default.values().map(|child| {
            (&child.child_info, child.data.iter().map(|(key, value)| (&key[..], Some(&value[..]))))
        }),
        version,
    );
    TrieBackendBuilder::new(nodes, root).build()
}

/// A completed reception of `root` holding `response`'s rows.
fn received(store: &crate::Store, response: &Response, root: H256) -> Completed {
    let header = shukuzo_test_support::history::child(store.chain().genesis(), root);
    let pool = Pool::try_new(store, header, 1 << 20).unwrap();
    pool.insert(response).unwrap();
    pool.complete().unwrap()
}

/// Every row of `source`'s state.
fn whole(source: &InMemoryBackend<BlakeTwo256>) -> Response {
    Response::whole(source.backend_storage(), source.root()).unwrap()
}

/// A V1 update must keep the untouched V0 encodings, including those of child tries.
#[test]
fn received_state_keeps_mixed_representation() {
    let (_directory, store) = crate::store::tests::history::starting();
    let mut source = versioned(StateVersion::V0);
    source.insert([(None, vec![(b"new".to_vec(), Some(vec![6; 80]))])], StateVersion::V1);
    let received = received(&store, &whole(&source), *source.root());
    assert_eq!(received.storage_root(iter::empty(), StateVersion::V1).0, *source.root());
    assert_eq!(received.storage(b"abdef").unwrap(), Some(vec![4; 96]));
    assert_eq!(received.storage(b"new").unwrap(), Some(vec![6; 80]));
    let mut pairs = storage();
    let _ = pairs.top.insert(b"new".to_vec(), vec![6; 80]);
    let (rebuilt, _) = sp_state_machine::new_in_mem::<BlakeTwo256>().full_storage_root(
        pairs.top.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
        pairs.children_default.values().map(|child| {
            (&child.child_info, child.data.iter().map(|(key, value)| (&key[..], Some(&value[..]))))
        }),
        StateVersion::V1,
    );
    assert_ne!(rebuilt, *source.root());
}

#[test]
fn proved_handles_child_resumption_and_rejects_mismatched_proofs() {
    let mut source = versioned(StateVersion::V1);
    let child = ChildInfo::new_default(b"space");
    source.insert(
        [(
            Some(child),
            (0_u8..12).map(|index| (vec![b'z', index], Some(vec![index; 64]))).collect(),
        )],
        StateVersion::V1,
    );
    let root = *source.root();
    // Small limit forces a two-key child cursor `[parent_key, child_key]`.
    let steps = proofs(&source, 64);
    assert!(steps.iter().any(|(cursor, _)| cursor.len() == 2));
    let mut main = Vec::new();
    let mut children: BTreeMap<H256, Vec<StoredRow>> = BTreeMap::new();
    for (cursor, proof) in &steps {
        let rows = checked(root, proof, cursor).0;
        main.extend(rows.main);
        for (child_root, child_rows) in rows.children {
            children.entry(child_root).or_default().extend(child_rows);
        }
    }
    let expected = whole(&source);
    assert_eq!(main, expected.main);
    for (child_root, child_rows) in expected.children {
        assert_eq!(children[&child_root], child_rows);
    }
    // Exhausted trie and mismatched expected keys are refused as `InvalidProof`.
    let full = proofs(&source, 1 << 20);
    assert_eq!(full.len(), 1);
    let (cursor, proof) = &full[0];
    let decoded = sp_trie::CompactProof::decode(&mut proof.as_slice()).unwrap();
    let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::new(&[]);
    let _ = sp_trie::decode_compact::<sp_trie::LayoutV0<BlakeTwo256>, _, _>(
        &mut nodes,
        decoded.iter_compact_encoded_nodes(),
        Some(&root),
    )
    .unwrap();
    let backend = TrieBackendBuilder::new(nodes, root).build();
    let mut values =
        sp_state_machine::read_range_proof_check_with_child_on_proving_backend(&backend, cursor)
            .unwrap()
            .0;
    let mut extra = values.clone();
    extra.0[0].key_values.push((vec![0xFF; 8], vec![1]));
    assert!(matches!(
        Response::proved(backend.backend_storage(), &root, &extra, cursor),
        Err(crate::StoreError::InvalidProof)
    ));
    values.0[0].key_values[0].0.push(0);
    assert!(matches!(
        Response::proved(backend.backend_storage(), &root, &values, cursor),
        Err(crate::StoreError::InvalidProof)
    ));
}

#[test]
fn received_state_requires_every_row_in_its_form() {
    let source = versioned(StateVersion::V1);
    let at = |root| {
        let directory = shukuzo_test_utils::directory::scratch();
        let genesis = shukuzo_test_support::spec::small_genesis().block.0;
        let target = shukuzo_test_support::history::header(1, genesis, root);
        let fork = shukuzo_test_support::spec::fork(0, (target.hash(), 1));
        let store = crate::store::tests::open(directory.path(), &[fork]);
        (directory, store)
    };
    let (_directory, store) = at(*source.root());
    let full = whole(&source);
    assert!(!full.children.is_empty() && full.main.len() > 4);
    assert!(
        full.main
            .iter()
            .any(|StoredRow { key: _, value: StorageBytes { hashed, bytes: _ } }| *hashed)
    );
    let refused = |store: &crate::Store, response: &Response, root: H256| {
        let completed = received(store, response, root);
        matches!(
            store.bootstrap_received(&completed, &shukuzo_test_support::history::empty_body()),
            Err(crate::StoreError::StateRootMismatch { block: _, found: _ }
                | crate::StoreError::ChildRootMismatch
                | crate::StoreError::NonCanonicalValue)
        )
    };
    for index in 0..full.main.len() {
        let mut response = whole(&source);
        let _ = response.main.remove(index);
        assert!(refused(&store, &response, *source.root()), "main row {index}");
    }
    for index in 0..full.children[0].1.len() {
        let mut response = whole(&source);
        // Both parent keys name the one child root, so each copy loses the row.
        for (_, rows) in &mut response.children {
            let _ = rows.remove(index);
        }
        assert!(refused(&store, &response, *source.root()), "child row {index}");
    }
    for index in 0..full.main.len() {
        let mut response = whole(&source);
        let hashed = &mut response.main[index].value.hashed;
        *hashed = !*hashed;
        assert!(refused(&store, &response, *source.root()), "main form {index}");
    }
    let wrong = H256::repeat_byte(1);
    let (_wrong_directory, wrong_store) = at(wrong);
    assert!(refused(&wrong_store, &Response::default(), wrong));
    let completed = received(&store, &Response::default(), shukuzo_core::merkle::EMPTY_TRIE_ROOT);
    assert!(completed.trie(None, &Bound::Unbounded).unwrap().next().is_none());
    assert_eq!(
        completed.storage_root(iter::empty(), StateVersion::V1).0,
        shukuzo_core::merkle::EMPTY_TRIE_ROOT
    );
}

/// A state of `keys` main keys, half of them with values the V1 layout hashes, and a child trie
/// with a tenth as many under two parent keys.
fn sized(keys: u32) -> InMemoryBackend<BlakeTwo256> {
    let value = |key: u32| vec![key as u8; if key.is_multiple_of(2) { 8 } else { 64 }];
    let child = ChildInfo::new_default(b"space");
    let alias = ChildInfo::new_default(b"alias");
    let data = (0..keys / 10)
        .map(|key| (BlakeTwo256::hash(&key.to_le_bytes()).0.to_vec(), value(key)))
        .collect::<BTreeMap<_, _>>();
    let storage = Storage {
        top: (0..keys)
            .map(|key| (BlakeTwo256::hash(&key.to_be_bytes()).0.to_vec(), value(key)))
            .collect(),
        children_default: [child, alias]
            .into_iter()
            .map(|child_info| {
                (child_info.storage_key().to_vec(), StorageChild { data: data.clone(), child_info })
            })
            .collect(),
    };
    let empty = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let (root, nodes) = empty.full_storage_root(
        storage.top.iter().map(|(key, value)| (&key[..], Some(&value[..]))),
        storage.children_default.values().map(|child| {
            (&child.child_info, child.data.iter().map(|(key, value)| (&key[..], Some(&value[..]))))
        }),
        StateVersion::V1,
    );
    TrieBackendBuilder::new(nodes, root).build()
}

/// Every range proof of `source` that SDK state sync requests, each at most `limit` bytes.
fn proofs(source: &InMemoryBackend<BlakeTwo256>, limit: usize) -> Vec<(Vec<Vec<u8>>, Vec<u8>)> {
    let mut cursor = smallvec::SmallVec::<[Vec<u8>; 2]>::new();
    let mut proofs = Vec::new();
    loop {
        let (proof, _) = sp_state_machine::prove_range_read_with_child_with_size_on_trie_backend(
            source, limit, &cursor,
        )
        .unwrap();
        let proof = proof.into_compact_proof::<BlakeTwo256>(*source.root()).unwrap();
        let (values, completed) = checked(*source.root(), &proof.encode(), &cursor).1;
        proofs.push((cursor.to_vec(), proof.encode()));
        if completed == 0 {
            return proofs;
        }
        assert!(values.update_last_key(completed, &mut cursor));
    }
}

/// One checked proof's rows, with the SDK range check's values and completed-level count.
type Checked = (Response, (sp_state_machine::KeyValueStates, usize));

/// The SDK client's range-proof check (`client.rs:1367-1387`) and the proof's nodes.
fn checked(root: H256, proof: &[u8], cursor: &[Vec<u8>]) -> Checked {
    let proof = sp_trie::CompactProof::decode(&mut &proof[..]).unwrap();
    let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::new(&[]);
    let _ = sp_trie::decode_compact::<sp_trie::LayoutV0<BlakeTwo256>, _, _>(
        &mut nodes,
        proof.iter_compact_encoded_nodes(),
        Some(&root),
    )
    .unwrap();
    let backend = TrieBackendBuilder::new(nodes, root).build();
    let values =
        sp_state_machine::read_range_proof_check_with_child_on_proving_backend(&backend, cursor)
            .unwrap();
    let rows = Response::proved(backend.backend_storage(), &root, &values.0, cursor).unwrap();
    (rows, values)
}

/// The subtrees a proof names past its last main row hold every key still to come, and each holds
/// one.
#[test]
fn a_proof_names_the_subtrees_still_to_come() {
    let source = sized(300);
    let main: Vec<_> = whole(&source).main.into_iter().map(|row| row.key).collect();
    let mut named = 0;
    for (cursor, proof) in proofs(&source, 1024) {
        let mut rows = checked(*source.root(), &proof, &cursor).0;
        let Some(last) = rows.main.last().map(|row| row.key.clone()) else { continue };
        let starts: BTreeSet<_> = rows.beyond().into_iter().collect();
        let held: BTreeSet<_> = main
            .iter()
            .filter(|key| **key > last)
            .map(|key| starts.range(..=key.clone()).next_back().expect("a key in no subtree"))
            .collect();
        assert!(held.into_iter().eq(&starts), "after {last:?}");
        named = named.max(starts.len());
    }
    assert!(named > 15);
}

#[test]
fn streamed_state_memory_is_independent_of_key_count() {
    let (_directory, store) = crate::store::tests::history::starting();
    let measured = [20_000_u32, 40_000].map(|keys| {
        let source = sized(keys);
        let root = *source.root();
        let proofs = proofs(&source, 16 << 10);
        let header = shukuzo_test_support::history::child(store.chain().genesis(), root);
        let pool = Pool::try_new(&store, header.clone(), CACHE).unwrap();
        let (completed, reception) = crate::tests::allocated(|| {
            for (cursor, proof) in &proofs {
                pool.insert(&checked(root, proof, cursor).0).unwrap();
            }
            pool.complete().unwrap()
        });
        let reception_live = crate::tests::live();
        let write = completed.database.begin_write().unwrap();
        let pages = write.stats().unwrap().allocated_pages();
        write.abort().unwrap();
        assert_eq!(completed.storage_root(iter::empty(), StateVersion::V1).0, root);
        (reception, reception_live, pages)
    });
    let [(small_reception, small_live, small_pages), (large_reception, large_live, large_pages)] =
        measured;
    // reason: debug builds of redb 4.2.0 keep a set of every allocated page
    // (`page_manager.rs:511-513`, `#[cfg(debug_assertions)]`), so each page the larger state
    // adds may cost one hash-set slot of a 12-byte page number at most half full.
    let debug_pages = if cfg!(debug_assertions) {
        usize::try_from((large_pages - small_pages) * 32).unwrap()
    } else {
        0
    };
    // reason: one response's decoded proof and the two redb caches bound reception's heap.
    assert!(large_reception <= small_reception + small_reception / 8 + debug_pages, "{measured:?}");
    assert!(
        large_live <= small_live + small_live / 8 + isize::try_from(debug_pages).unwrap(),
        "{measured:?}"
    );
}

#[derive(Debug)]
struct ReadFailure {
    bytes: redb::backends::InMemoryBackend,
    armed: Arc<AtomicBool>,
    fired: Arc<AtomicBool>,
}

impl StorageBackend for ReadFailure {
    fn len(&self) -> io::Result<u64> {
        self.bytes.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        if self.armed.swap(false, Ordering::Relaxed) {
            self.fired.store(true, Ordering::Relaxed);
            return Err(io::Error::other("reception read refused"));
        }
        self.bytes.read(offset, out)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.bytes.set_len(len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.bytes.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.bytes.write(offset, data)
    }
}

#[test]
fn completed_reception_preserves_local_read_errors() {
    let (_directory, store) = crate::store::tests::history::starting();
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    source.insert(
        [(None, (0_u32..512).map(|key| (key.to_be_bytes().to_vec(), Some(vec![7; 64]))).collect())],
        StateVersion::V1,
    );
    let response = Response::whole(source.backend_storage(), source.root()).unwrap();
    let header = shukuzo_test_support::history::child(store.chain().genesis(), *source.root());
    let armed = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let mut builder = redb::Database::builder();
    let _ = builder.set_cache_size(0);
    let db = builder
        .create_with_backend(ReadFailure {
            bytes: redb::backends::InMemoryBackend::new(),
            armed: Arc::clone(&armed),
            fired: Arc::clone(&fired),
        })
        .unwrap();
    let pool = with_database(&store, header.clone(), db);
    pool.insert(&response).unwrap();
    let completed = pool.complete().unwrap();
    armed.store(true, Ordering::Relaxed);
    let before = crate::store::tests::finalization::snapshot(&store);
    let error = completed
        .trie(None, &Bound::Unbounded)
        .and_then(|mut rows| rows.try_for_each(|row| row.map(drop)))
        .map_err(sp_blockchain::Error::from)
        .expect_err("a local failure reading the received rows");
    armed.store(false, Ordering::Relaxed);
    let sp_blockchain::Error::Backend(message) = error else {
        panic!("local storage failure lost its backend classification: {error}")
    };
    assert!(fired.load(Ordering::Relaxed));
    assert!(message.contains("the database refused the operation"), "{message}");
    assert!(message.contains("reception read refused"), "{message}");
    assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
}
