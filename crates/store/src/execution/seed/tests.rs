use std::collections::{BTreeMap, BTreeSet};

use parity_scale_codec::{Decode as _, Encode as _};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, TrieBackendBuilder};
use sp_storage::{ChildInfo, StateVersion, Storage, StorageChild};
use sp_trie::PrefixedMemoryDB;

use crate::execution::{
    Completed, Pool, Response, StoredRow, scratch::Seeding, seed::position, trie,
};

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

fn source(version: StateVersion) -> sp_state_machine::InMemoryBackend<BlakeTwo256> {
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
    let pool = Pool::new(store, header, 1 << 20).unwrap();
    pool.insert(response).unwrap();
    pool.complete().unwrap()
}

/// Every row of `source`'s state.
fn whole(source: &sp_state_machine::InMemoryBackend<BlakeTwo256>) -> Response {
    Response::whole(source.backend_storage(), source.root()).unwrap()
}

/// The scratch seed's rows: node key, then node bytes and reference count.
type SeedRows = BTreeMap<Vec<u8>, (Vec<u8>, i32)>;

/// Positions `completed` and retains its seeded database for SDK reads and updates.
fn positioned(
    store: &std::sync::Arc<crate::Store>,
    completed: &Completed,
) -> Result<Seeding, crate::StoreError> {
    let seeding = Seeding::new(store, completed.header().clone(), 1 << 20).unwrap();
    let _ = position(completed, &seeding)?;
    Ok(seeding)
}

fn rows(mut nodes: PrefixedMemoryDB<BlakeTwo256>) -> SeedRows {
    nodes.drain().into_iter().filter(|(_, (_, rc))| *rc > 0).collect()
}

/// Both SDK layouts produce identical positioned bytes and multiplicities, excluding inline nodes,
/// and the scratch seed written by the same walk holds exactly those rows.
#[test]
fn received_state_positions_every_child_keyspace() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    for version in [StateVersion::V0, StateVersion::V1] {
        let source = source(version);
        let completed = received(&store, &whole(&source), *source.root());
        let seed = positioned(&store, &completed).unwrap();
        let nodes = seed.view().unwrap();
        assert_eq!(nodes.rows(), rows(source.backend_storage().clone()));
        let mut received = TrieBackendBuilder::new(nodes, *source.root()).build();
        let child = ChildInfo::new_default(b"space");
        let alias = ChildInfo::new_default(b"alias");
        if version == StateVersion::V1 {
            let hash = BlakeTwo256::hash(&[7; 64]);
            assert_eq!(
                received.backend_storage().raw(&hash, &(b"spacekey", None)).unwrap().1,
                2_i32
            );
        }
        let (root, changes) = received.full_storage_root(
            core::iter::empty(),
            core::iter::once((
                &child,
                core::iter::once((b"key".as_slice(), Some([8; 64].as_slice()))),
            )),
            version,
        );
        received =
            TrieBackendBuilder::new(seed.apply(received.backend_storage(), changes).unwrap(), root)
                .build();
        assert_eq!(received.storage(b"spacekey").unwrap(), Some(vec![7; 64]));
        assert_eq!(received.child_storage(&alias, b"key").unwrap(), Some(vec![7; 64]));
        assert_eq!(received.child_storage(&child, b"key").unwrap(), Some(vec![8; 64]));
        let (main_root, main_changes) = received.storage_root(
            core::iter::once((b"spacekey".as_slice(), Some([9; 64].as_slice()))),
            version,
        );
        received = TrieBackendBuilder::new(
            seed.apply(received.backend_storage(), main_changes).unwrap(),
            main_root,
        )
        .build();
        assert_eq!(received.child_storage(&alias, b"key").unwrap(), Some(vec![7; 64]));
        assert_eq!(received.child_storage(&child, b"key").unwrap(), Some(vec![8; 64]));
    }
}

/// A V1 update must keep the untouched V0 encodings, including those of child tries.
#[test]
fn received_state_keeps_mixed_representation() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let mut source = source(StateVersion::V0);
    source.insert([(None, vec![(b"new".to_vec(), Some(vec![6; 80]))])], StateVersion::V1);
    let completed = received(&store, &whole(&source), *source.root());
    let seed = positioned(&store, &completed).unwrap();
    let nodes = seed.view().unwrap();
    assert_eq!(nodes.rows(), rows(source.backend_storage().clone()));
    let received = TrieBackendBuilder::new(nodes, *source.root()).build();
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
    assert_ne!(rebuilt, *received.root());
}

#[test]
fn child_trie_walks_borrow_the_owned_namespace() {
    const CHILD_BYTES: usize = 113;
    let child = ChildInfo::new_default(&[7; CHILD_BYTES]);
    let key = b"key".to_vec();
    let value = vec![7; 8];
    let root = BlakeTwo256::trie_root(vec![(key.clone(), value.clone())], StateVersion::V1);
    let mut source = sp_state_machine::new_in_mem::<BlakeTwo256>();
    source.insert(
        [(Some(child.clone()), vec![(key.clone(), Some(value.clone()))])],
        StateVersion::V1,
    );
    let sdk = |prefixed| {
        crate::tests::allocations_of(CHILD_BYTES, || {
            let spaced = sp_trie::KeySpacedDB::<_, BlakeTwo256>::new(
                source.backend_storage(),
                child.keyspace(),
            );
            let trie =
                sp_trie::TrieDBBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(&spaced, &root)
                    .build();
            let mut iter = trie_db::TrieDBNodeIterator::new(&trie).unwrap();
            if prefixed {
                iter.prefix(&[]).unwrap();
            }
            iter.map(Result::unwrap).count()
        })
    };
    let (nodes, sdk_rows) = sdk(true);
    assert_eq!(nodes, 1);
    let (nodes, sdk_inventory) = sdk(false);
    assert_eq!(nodes, 1);
    let owned = child.clone();
    let (rows, row_copies) = crate::tests::allocations_of(CHILD_BYTES, || {
        trie::rows_in(source.backend_storage(), Some(owned), &[], &root)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    });
    assert_eq!(rows, [StoredRow { key, value: StorageBytes::inline(value) }]);
    let (trie::Inventory { merkle, live }, inventory_copies) =
        crate::tests::allocations_of(CHILD_BYTES, || {
            trie::tests::inventory(source.backend_storage(), *source.root()).unwrap()
        });
    assert_eq!(merkle.root(), *source.root());
    let entry = Entry::Child(child.storage_key().to_vec().into_boxed_slice());
    assert_eq!(live.get(&entry), Some(&1));

    // Inventory owns the pending child, two map keys and one temporary count-lookup key.
    assert!(
        row_copies <= sdk_rows && inventory_copies <= sdk_inventory + 4,
        "namespace allocations: SDK rows {sdk_rows}, SDK inventory {sdk_inventory}, rows {row_copies}, inventory {inventory_copies}"
    );
}

/// An absent main or child row, a value in the wrong form or a wrong root cannot seed an
/// execution.
#[test]
fn received_state_requires_every_row_in_its_form() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let source = source(StateVersion::V1);
    let full = whole(&source);
    assert!(!full.children.is_empty() && full.main.len() > 4);
    assert!(
        full.main
            .iter()
            .any(|StoredRow { key: _, value: StorageBytes { hashed, bytes: _ } }| *hashed)
    );
    let refused = |response: &Response, root: H256| {
        let completed = received(&store, response, root);
        matches!(
            positioned(&store, &completed).map_err(sp_blockchain::Error::from),
            Err(sp_blockchain::Error::InvalidStateRoot)
        )
    };
    for index in 0..full.main.len() {
        let mut response = whole(&source);
        let _ = response.main.remove(index);
        assert!(refused(&response, *source.root()), "main row {index}");
    }
    for index in 0..full.children[0].1.len() {
        let mut response = whole(&source);
        // Both parent keys name the one child root, so each copy loses the row.
        for (_, rows) in &mut response.children {
            let _ = rows.remove(index);
        }
        assert!(refused(&response, *source.root()), "child row {index}");
    }
    for index in 0..full.main.len() {
        let mut response = whole(&source);
        let hashed = &mut response.main[index].value.hashed;
        *hashed = !*hashed;
        assert!(refused(&response, *source.root()), "main form {index}");
    }
    assert!(refused(&Response::default(), H256::repeat_byte(1)));
    let completed = received(&store, &Response::default(), shukuzo_core::merkle::EMPTY_TRIE_ROOT);
    let seed = positioned(&store, &completed).unwrap();
    assert!(seed.view().unwrap().rows().is_empty());
}

/// A state of `keys` main keys, half of them with values the V1 layout hashes, and a child trie
/// with a tenth as many under two parent keys.
fn sized(keys: u32) -> sp_state_machine::InMemoryBackend<BlakeTwo256> {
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
fn proofs(
    source: &sp_state_machine::InMemoryBackend<BlakeTwo256>,
    limit: usize,
) -> Vec<(Vec<Vec<u8>>, Vec<u8>)> {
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

/// Reception and positioning keep no RAM collection of the whole state: at N and 2N keys,
/// reception's heap stays under the same ceiling, with redb's transaction bookkeeping included.
/// Positioning, including its page cache, stays within the historical worker's budget.
#[test]
fn streamed_state_memory_is_independent_of_key_count() {
    const CACHE: usize = 64 << 10;
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let measured = [20_000_u32, 40_000].map(|keys| {
        let source = sized(keys);
        let root = *source.root();
        let proofs = proofs(&source, 16 << 10);
        let header = shukuzo_test_support::history::child(store.chain().genesis(), root);
        let pool = Pool::new(&store, header.clone(), CACHE).unwrap();
        let (completed, reception) = crate::tests::allocated(|| {
            for (cursor, proof) in &proofs {
                pool.insert(&checked(root, proof, cursor).0).unwrap();
            }
            pool.complete().unwrap()
        });
        let reception_live = crate::tests::live();
        let pages = completed.allocated_pages();
        let ((seeding, inventory), positioning) = crate::tests::allocated(|| {
            let seeding = Seeding::new(&store, header, CACHE).unwrap();
            let inventory = position(&completed, &seeding).unwrap();
            (seeding, inventory)
        });
        assert_eq!(seeding.view().unwrap().rows(), rows(source.backend_storage().clone()));
        assert_eq!(inventory.merkle.root(), root);
        (reception, reception_live, positioning, pages)
    });
    let [
        (small_reception, small_live, small_positioning, small_pages),
        (large_reception, large_live, large_positioning, large_pages),
    ] = measured;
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
    assert!(small_positioning <= crate::execution::scratch::WORKER_BYTES, "{measured:?}");
    assert!(large_positioning <= crate::execution::scratch::WORKER_BYTES, "{measured:?}");
}

/// A reproducible mix of inserts, overwrites and removals in main and two child keyspaces.
#[test]
fn disk_trie_matches_sdk_across_seeded_random_history() {
    use hash_db::HashDB as _;

    let (_directory, store, _backend) = crate::execution::tests::starting();
    let mut oracle = source(StateVersion::V0);
    let completed = received(&store, &whole(&oracle), *oracle.root());
    let seed = positioned(&store, &completed).unwrap();
    let mut disk = TrieBackendBuilder::new(seed.view().unwrap(), *oracle.root()).build();
    let children = [ChildInfo::new_default(b"space"), ChildInfo::new_default(b"alias")];
    let mut random = 0x06F3_7CB9_u32;
    for block in 0_u8..96 {
        let version = if block < 16 { StateVersion::V0 } else { StateVersion::V1 };
        let [main, child, alias] = core::array::from_fn(|space| {
            let mut changes = BTreeMap::new();
            for _ in 0_u8..12 {
                random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let slot = u8::try_from(random >> 27_u32).unwrap();
                let path = if space == 0 { b"space".as_slice() } else { &[] };
                let key = [path, &[slot]].concat();
                let length = if random & 8 == 0 { 8 } else { 64 };
                let value = if random & 3 == 0 { None } else { Some(vec![slot ^ block; length]) };
                let _ = changes.insert(key, value);
            }
            changes
        });
        let previous = disk.backend_storage().rows();
        let (root, changes) = disk.full_storage_root(
            main.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            children.iter().zip([&child, &alias]).map(|(info, rows)| {
                (info, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
            }),
            version,
        );
        oracle.insert(
            [
                (None, main.into_iter().collect()),
                (Some(children[0].clone()), child.into_iter().collect()),
                (Some(children[1].clone()), alias.into_iter().collect()),
            ],
            version,
        );
        assert_eq!(root, *oracle.root(), "block {block}");
        disk = TrieBackendBuilder::new(seed.apply(disk.backend_storage(), changes).unwrap(), root)
            .build();
        let expected = rows(oracle.backend_storage().clone());
        assert_eq!(disk.backend_storage().rows(), expected, "block {block}");
        for key in previous.keys().chain(expected.keys()) {
            let (prefix, tail) = key.split_at_checked(key.len() - 32).unwrap();
            let hash = H256::from_slice(tail);
            assert_eq!(
                disk.backend_storage().node(&hash, &(prefix, None)).unwrap(),
                oracle.backend_storage().get(&hash, (prefix, None)),
                "block {block}, node {hash:?}"
            );
        }
        for slot in 0..32_u8 {
            let key = [b"space".as_slice(), &[slot]].concat();
            assert_eq!(disk.storage(&key).unwrap(), oracle.storage(&key).unwrap());
            for info in &children {
                assert_eq!(
                    disk.child_storage(info, &[slot]).unwrap(),
                    oracle.child_storage(info, &[slot]).unwrap()
                );
            }
        }
    }
}

/// The seeded value nodes alone exceed the worker's byte budget.
#[test]
fn historical_worker_bounds_seed_and_reads_over_a_large_trie() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    let budget = crate::execution::scratch::WORKER_BYTES;
    let storage = Storage {
        top: (0..40_000_u32)
            .map(|key| {
                let prefix = key.to_be_bytes();
                (Vec::from(prefix), prefix.repeat(512))
            })
            .collect(),
        children_default: std::collections::HashMap::default(),
    };
    assert!(storage.top.values().map(Vec::len).sum::<usize>() > budget);
    let header = store.chain().genesis().clone();
    let (_, peak) = crate::tests::allocated(|| {
        let seed = Seeding::new(&store, header, 1 << 20).unwrap();
        let root = super::genesis(&storage, StateVersion::V1, &seed).unwrap();
        let inventory = seed.inventory(&root).unwrap();
        assert_eq!(inventory.merkle.root(), root);
        let mut disk = TrieBackendBuilder::new(seed.view().unwrap(), root).build();
        for (key, expected) in &storage.top {
            assert_eq!(disk.storage(key).unwrap().as_ref(), Some(expected));
        }
        for block in 0..64_u32 {
            let first = block * 127;
            let keys: [[u8; 4]; 64] =
                core::array::from_fn(|at| (first + u32::try_from(at).unwrap()).to_be_bytes());
            let value = [7; 2048];
            let (next_root, changes) = disk.storage_root(
                keys.iter().map(|key| (key.as_slice(), Some(value.as_slice()))),
                StateVersion::V1,
            );
            disk = TrieBackendBuilder::new(
                seed.apply(disk.backend_storage(), changes).unwrap(),
                next_root,
            )
            .build();
            for key in keys {
                assert_eq!(disk.storage(&key).unwrap().as_deref(), Some(value.as_slice()));
            }
        }
    });
    assert!(peak <= budget, "historical heap peak {peak} exceeds {budget} bytes");
}

#[test]
fn positioned_inventory_matches_received_rows() {
    let (_directory, store, _backend) = crate::execution::tests::starting();
    for (version, upgraded) in
        [(StateVersion::V0, false), (StateVersion::V1, false), (StateVersion::V0, true)]
    {
        let mut source = source(version);
        let mut received_rows = storage();
        if upgraded {
            let value = vec![6; 80];
            source.insert([(None, vec![(b"new".to_vec(), Some(value.clone()))])], StateVersion::V1);
            let _ = received_rows.top.insert(b"new".to_vec(), value);
        }
        let completed = received(&store, &whole(&source), *source.root());
        let seeding = Seeding::new(&store, completed.header().clone(), 1 << 20).unwrap();
        let trie::Inventory { merkle, live } = position(&completed, &seeding).unwrap();
        assert_eq!(merkle.root(), *source.root());

        let mut counts = BTreeMap::<Entry, u64>::new();
        for key in received_rows.top.keys() {
            *counts.entry(Entry::Main(Entry::of(key).into_owned())).or_default() += 1;
        }
        for child in received_rows.children_default.values() {
            let root_key = child.child_info.prefixed_storage_key();
            *counts.entry(Entry::Main(Entry::of(&root_key).into_owned())).or_default() += 1;
            let entry = Entry::Child(child.child_info.storage_key().to_vec().into_boxed_slice());
            let _ = counts.insert(entry, child.data.len() as u64);
        }
        assert_eq!(live, counts);
    }
}

#[test]
fn inventory_emits_each_boundary_once_for_exact_depth_branches_short_keys_and_child_roots() {
    let mut storage = storage();
    for byte in [0x42, 0x43] {
        for suffix in [&[][..], &[0x10], &[0x20], &[0x10, 0x30]] {
            let mut key = vec![byte; 32];
            key.extend_from_slice(suffix);
            let _ = storage.top.insert(key, vec![7; if suffix.len() == 2 { 64 } else { 8 }]);
        }
    }
    for key in [b"ab".as_slice(), b":", b":c"] {
        let _ = storage.top.insert(key.to_vec(), vec![6; 40]);
    }
    for (version, upgraded) in
        [(StateVersion::V0, false), (StateVersion::V1, false), (StateVersion::V0, true)]
    {
        let mut source =
            sp_state_machine::InMemoryBackend::<BlakeTwo256>::from((storage.clone(), version));
        if upgraded {
            let mut key = vec![0x42; 32];
            key.push(0x10);
            source.insert([(None, vec![(key, Some(vec![8; 64]))])], StateVersion::V1);
        }
        let main =
            source.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>();
        let expected =
            main.iter().map(|(key, _)| Entry::of(key).bytes().to_vec()).collect::<BTreeSet<_>>();
        let mut visited = BTreeMap::<_, i32>::new();
        let trie::Inventory { merkle, live } = trie::inventory_with(
            source.backend_storage(),
            source.root(),
            |space, hash, (prefix, nibble), _| {
                let prefix = [space, prefix].concat();
                let key = sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&prefix, nibble));
                *visited.entry(key).or_default() += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(merkle.root(), *source.root());
        assert_eq!(
            merkle.elements().iter().map(|element| element.key().to_vec()).collect::<Vec<_>>(),
            expected.into_iter().collect::<Vec<_>>()
        );
        assert_eq!(
            visited,
            source.backend_storage().keys().into_iter().filter(|(_, count)| *count > 0).collect()
        );
        assert_eq!(live.values().sum::<u64>(), main.len() as u64 + 4);
        for byte in [0x42, 0x43] {
            let entry = Entry::Main(Entry::of(&[byte; 32]).into_owned());
            assert_eq!(live.get(&entry), Some(&4));
        }
        for child in [b"alias".as_slice(), b"space"] {
            assert_eq!(live.get(&Entry::Child(child.to_vec().into_boxed_slice())), Some(&2));
        }
    }
}
