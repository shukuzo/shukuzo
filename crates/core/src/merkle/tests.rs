use core::cell::Cell;
use std::alloc::System;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_test_utils::allocations::{self, Counting};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, well_known_keys};
use sp_trie::{LayoutV1, MemoryDB, TrieDBBuilder, TrieDBMutBuilder};
use trie_db::node::{Node, Value};
use trie_db::{NibbleSlice, NodeCodec as _, TrieDBNodeIterator, TrieMut as _};

use crate::merkle::{self, EMPTY_TRIE_ROOT, Element, Entry, Key, MerkleValues, Row, StorageBytes};

type Changes = Vec<(Key<Box<[u8]>>, Option<StorageBytes<Vec<u8>>>)>;

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

#[test]
fn empty_trie_root_matches_sdk() {
    assert_eq!(EMPTY_TRIE_ROOT, sp_trie::NodeCodec::<BlakeTwo256>::hashed_null_node());
    assert_eq!(EMPTY_TRIE_ROOT, sp_trie::empty_trie_root::<sp_trie::LayoutV0<BlakeTwo256>>());
}

fn values(value: u32) -> MerkleValues {
    MerkleValues::new(vec![
        Row {
            entry: Entry::of(b"a").into_owned(),
            value: StorageBytes::inline(value.to_le_bytes().to_vec()),
        },
        Row { entry: Entry::of(b"b").into_owned(), value: StorageBytes::inline(vec![7]) },
    ])
    .unwrap()
}

#[test]
fn root_folded_once_per_block() {
    let reference = values(0);
    let before = allocations::thread().unwrap();
    let expected = reference.fold(None);
    let folding = allocations::thread().unwrap().since(before);
    assert!(folding.allocations > 0);
    let mut parent = values(0);
    let uninitialized = parent.clone();
    let before = allocations::thread().unwrap();
    let root = parent.root();
    assert_eq!(allocations::thread().unwrap().since(before), folding);
    assert_eq!(root, expected);
    let before = allocations::thread().unwrap();
    assert_eq!(uninitialized.root(), root);
    assert_eq!(allocations::thread().unwrap().since(before).allocations, 0);
    for block in 1..=4 {
        // reason: commit materializes the block's values, verification reads their root, the store
        // keeps a clone, and the next block reads it as its parent root; `root` folds only while
        // its `OnceLock` is empty.
        let mut nodes =
            MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
        assert_eq!(parent.clone().root.get(), Some(&parent.root()));
        let next = values(block);
        assert!(next.root.get().is_none());
        let root = next.materialize(&mut nodes);
        assert_eq!(next.root.get(), Some(&root));
        let kept = next.clone();
        assert_eq!(kept.root.get(), Some(&root));
        let before = allocations::thread().unwrap();
        for values in [&next, &kept] {
            assert_eq!(values.root(), root);
            assert_eq!(values.root(), root);
        }
        assert_eq!(allocations::thread().unwrap().since(before).allocations, 0);
        let mut written = MemoryDB::<BlakeTwo256>::default();
        assert_eq!(kept.materialize(&mut written), root);
        assert!(hash_db::HashDB::contains(&written, &root, hash_db::EMPTY_PREFIX));
        parent = kept;
    }
    let cached = values(1);
    let _ = cached.root();
    assert_eq!(cached, values(1), "the cached root takes no part in equality");
}

#[test]
fn uninitialized_clones_share_the_root_fold() {
    let first = values(7);
    let second = first.clone();
    assert!(first.root.get().is_none());
    assert!(second.root.get().is_none());
    let root = first.root();
    assert_eq!(second.root.get(), Some(&root));
}

#[test]
fn merkle_changed_boundaries_keep_every_unchanged_memo() {
    let mut keys: Vec<_> =
        (0_usize..309).map(|index| sp_crypto_hashing::blake2_256(&index.to_le_bytes())).collect();
    keys.sort_unstable();
    let depths = merkle::descendant_depths(keys.iter().map(<[u8; 32]>::as_slice));
    let rows = keys
        .iter()
        .zip(depths)
        .map(|(key, depth)| {
            let partial = NibbleSlice::new_offset(key, depth);
            let node = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                partial.right_iter(),
                partial.len(),
                Value::Inline(&[7]),
            );
            Row { entry: Entry::of(key).into_owned(), value: StorageBytes::inline(node) }
        })
        .collect();
    let parent = MerkleValues::new(rows).unwrap();
    let _ = parent.root();
    let changes = parent
        .elements()
        .iter()
        .take(60)
        .enumerate()
        .map(|(index, element)| {
            let partial = NibbleSlice::new_offset(element.key(), parent.depth(index));
            let node = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                partial.right_iter(),
                partial.len(),
                Value::Inline(&[8]),
            );
            (Entry::of(element.key()).into_owned(), Some(StorageBytes::inline(node)))
        })
        .collect();
    let next = parent.apply(changes, |_, depth| depth).unwrap();
    assert_eq!(next.derived.iter().filter(|(_, memo)| memo.get().is_some()).count(), 249);
    for index in 60..309 {
        let (Element::Prefix { node: old, id: _ }, Element::Prefix { node: new, id: _ }) =
            (&parent.elements[index], &next.elements[index])
        else {
            panic!("prefix entries")
        };
        assert!(Arc::ptr_eq(old, new));
    }
    let expected = BlakeTwo256::trie_root(
        keys.iter()
            .enumerate()
            .map(|(index, key)| (key.to_vec(), vec![if index < 60 { 8 } else { 7 }]))
            .collect(),
        StateVersion::V1,
    );
    assert_eq!(next.root(), expected);
    assert_eq!(next.derived.iter().filter(|(_, memo)| memo.get().is_some()).count(), 309);
}

#[test]
fn empty_apply_preserves_backing_and_cached_root() {
    let first = values(7);
    let root = first.root();
    let second =
        first.apply(Vec::new(), |_, _| panic!("empty changes have no depth work")).unwrap();
    assert!(Arc::ptr_eq(&first.elements, &second.elements));
    assert!(Arc::ptr_eq(&first.derived, &second.derived));
    assert!(Arc::ptr_eq(&first.root, &second.root));
    assert_eq!(second.root.get(), Some(&root));
    assert_eq!(first.encode(8), second.encode(8));
}

#[test]
fn apply_shares_short_payloads_and_refreshes_descendant_branches() {
    let parent = MerkleValues::new(vec![
        Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![1; 64]) },
        Row { entry: Entry::of(b"aa").into_owned(), value: StorageBytes::inline(vec![2; 32]) },
        Row { entry: Entry::of(b"z").into_owned(), value: StorageBytes::inline(vec![3; 33]) },
    ])
    .unwrap();
    let _ = parent.root();
    let next = parent
        .apply(
            vec![(Entry::of(b"aa").into_owned(), Some(StorageBytes::inline(vec![4; 32])))],
            |_, depth| depth,
        )
        .unwrap();
    let Element::Short { key: first_key, value: first_value, hashed: _ } = &parent.elements[0]
    else {
        panic!("short parent")
    };
    let Element::Short { key: next_key, value: next_value, hashed: _ } = &next.elements[0] else {
        panic!("short successor")
    };
    assert!(Arc::ptr_eq(first_key, next_key));
    assert!(Arc::ptr_eq(first_value, next_value));
    assert_ne!(parent.root(), next.root());
    let expected = BlakeTwo256::trie_root(
        vec![
            (b"a".to_vec(), vec![1; 64]),
            (b"aa".to_vec(), vec![4; 32]),
            (b"z".to_vec(), vec![3; 33]),
        ],
        StateVersion::V0,
    );
    assert_eq!(next.root(), expected);
    let expected = MerkleValues::new(vec![
        Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![1; 64]) },
        Row { entry: Entry::of(b"aa").into_owned(), value: StorageBytes::inline(vec![4; 32]) },
        Row { entry: Entry::of(b"z").into_owned(), value: StorageBytes::inline(vec![3; 33]) },
    ])
    .unwrap();
    assert_eq!(next, expected);
    assert_eq!(next.encode(9), expected.encode(9));
}

#[test]
fn memoized_boundary_nodes_still_materialize_and_follow_root_role() {
    let key = [0x10; 32];
    let partial = NibbleSlice::new(&key);
    let encoded = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
        partial.right_iter(),
        partial.len(),
        Value::Inline(&[7]),
    );
    let parent = MerkleValues::new(vec![Row {
        entry: Entry::of(&key).into_owned(),
        value: StorageBytes::inline(encoded),
    }])
    .unwrap();
    let old_root = parent.root();
    assert!(parent.derived[0].1.get().is_some());
    let mut db = MemoryDB::<BlakeTwo256>::default();
    assert_eq!(parent.materialize(&mut db), old_root);
    assert!(hash_db::HashDB::contains(&db, &old_root, hash_db::EMPTY_PREFIX));
    let next = parent
        .apply(
            vec![(Entry::of(b"z").into_owned(), Some(StorageBytes::inline(vec![8])))],
            |_, depth| depth,
        )
        .unwrap();
    assert!(next.depth(0) > 0);
    assert!(next.derived[0].1.get().is_none());
    assert_ne!(next.root(), old_root);
    let back = next.apply(vec![(Entry::of(b"z").into_owned(), None)], |_, depth| depth).unwrap();
    assert_eq!(back.depth(0), 0);
    assert_eq!(back.root(), old_root);
    let Element::Prefix { node, id: _ } = &back.elements[0] else { panic!("prefix") };
    assert_eq!(node.data(), parent.elements[0].value().bytes);
}

#[test]
fn unchanged_boundary_memo_survives_its_index_shift() {
    let rows = [[0x10; 32], [0x20; 32]]
        .into_iter()
        .map(|key| {
            let partial = NibbleSlice::new_offset(&key, 1);
            let encoded = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                partial.right_iter(),
                partial.len(),
                Value::Inline(&[9]),
            );
            Row { entry: Entry::of(&key).into_owned(), value: StorageBytes::inline(encoded) }
        })
        .collect();
    let parent = MerkleValues::new(rows).unwrap();
    let _ = parent.root();
    assert!(parent.derived[0].1.get().is_some());
    let next = parent
        .apply(
            vec![(Entry::of(&[]).into_owned(), Some(StorageBytes::inline(vec![7])))],
            |_, depth| depth,
        )
        .unwrap();
    assert_eq!(parent.depth(0), next.depth(1));
    assert!(next.derived[1].1.get().is_some());
    let Element::Prefix { node: old, id: _ } = &parent.elements[0] else { panic!("prefix") };
    let Element::Prefix { node: current, id: _ } = &next.elements[1] else { panic!("prefix") };
    assert!(Arc::ptr_eq(old, current));
    let mut expected_rows =
        vec![Row { entry: Entry::of(&[]).into_owned(), value: StorageBytes::inline(vec![7]) }];
    expected_rows.extend(parent.elements().iter().map(|element| {
        let StorageBytes { hashed, bytes: value } = element.value();
        Row {
            entry: Entry::of(element.key()).into_owned(),
            value: StorageBytes { hashed, bytes: value.to_vec() },
        }
    }));
    let expected = MerkleValues::new(expected_rows).unwrap();
    assert_eq!(next.root(), expected.root());
}

#[test]
fn batched_neighbor_edits_match_full_constructor_and_sdk() {
    let first = [0x10; 32];
    let mut adjacent = first;
    adjacent[31] = 0x11;
    let mut keys = [
        Vec::new(),
        vec![0x10],
        first.to_vec(),
        adjacent.to_vec(),
        well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec(),
        b"z".to_vec(),
    ];
    keys.sort();
    let rows = |mask: usize| {
        let selected: Vec<_> = keys
            .iter()
            .enumerate()
            .filter(|(index, _)| mask & (1 << index) != 0)
            .map(|(_, key)| key.as_slice())
            .collect();
        let depths = merkle::descendant_depths(selected.iter().copied());
        selected
            .into_iter()
            .zip(depths)
            .map(|(key, depth)| {
                let entry = Entry::of(key).into_owned();
                let value = if matches!(entry, Key::Short(_)) {
                    vec![9]
                } else {
                    let partial = NibbleSlice::new_offset(key, depth);
                    sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                        partial.right_iter(),
                        partial.len(),
                        Value::Inline(&[9]),
                    )
                };
                Row { entry, value: StorageBytes::inline(value) }
            })
            .collect::<Vec<_>>()
    };
    for after in 0..1 << keys.len() {
        let expected_rows = rows(after);
        let expected = MerkleValues::new(expected_rows.clone()).unwrap();
        let sdk = BlakeTwo256::trie_root(
            keys.iter()
                .enumerate()
                .filter(|(index, _)| after & (1 << index) != 0)
                .map(|(_, key)| (key.clone(), vec![9]))
                .collect(),
            StateVersion::V1,
        );
        assert_eq!(expected.root(), sdk);
        for before in 0..1 << keys.len() {
            let parent = MerkleValues::new(rows(before)).unwrap();
            let _ = parent.root();
            let changes = keys
                .iter()
                .enumerate()
                .filter(|(index, _)| (before ^ after) & (1 << index) != 0)
                .map(|(index, key)| {
                    let value = if after & (1 << index) == 0 {
                        None
                    } else {
                        let row =
                            expected_rows.iter().find(|row| row.entry.bytes() == key).unwrap();
                        Some(StorageBytes {
                            hashed: row.value.hashed,
                            bytes: row.value.bytes.clone(),
                        })
                    };
                    (Entry::of(key).into_owned(), value)
                })
                .collect();
            let calls = Cell::new(0);
            let next = parent
                .apply(changes, |_, depth| {
                    calls.set(calls.get() + 1);
                    depth
                })
                .unwrap();
            assert_eq!(calls.get(), (after & !before).count_ones());
            assert_eq!(next, expected);
            assert_eq!(next.root(), sdk);
            assert_eq!(next.encode(17), expected.encode(17));
            assert_eq!(
                next.derived.iter().map(|(depth, _)| *depth).collect::<Vec<_>>(),
                merkle::descendant_depths(next.elements().iter().map(Element::key))
            );
        }
    }
}

#[test]
fn apply_validates_only_changed_rows() {
    let leaves = |keys: &[[u8; 32]], value: u8| -> Vec<Row> {
        let depths = merkle::descendant_depths(keys.iter().map(<[u8; 32]>::as_slice));
        keys.iter()
            .zip(depths)
            .map(|(key, depth)| {
                let partial = NibbleSlice::new_offset(key, depth);
                let node = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                    partial.right_iter(),
                    partial.len(),
                    Value::Inline(&[value]),
                );
                Row { entry: Entry::of(key).into_owned(), value: StorageBytes::inline(node) }
            })
            .collect()
    };
    let validated = |parent: &MerkleValues, changes: Changes| {
        let positioned = Cell::new(0);
        let next = parent
            .apply(changes, |_, depth| {
                positioned.set(positioned.get() + 1);
                depth
            })
            .unwrap();
        (next, positioned.get())
    };
    let parent = MerkleValues::new(leaves(&[[0x10; 32], [0x20; 32], [0x30; 32]], 9)).unwrap();

    // reason: [0x11; 32] moves its neighbour [0x10; 32] from depth 1 to depth 2.
    let inserted = leaves(&[[0x10; 32], [0x11; 32], [0x20; 32], [0x30; 32]], 9);
    let Row { entry, value: StorageBytes { hashed, bytes: value } } = inserted[1].clone();
    let (next, count) =
        validated(&parent, vec![(entry, Some(StorageBytes { hashed, bytes: value }))]);
    assert_eq!(parent.depth(0), 1);
    assert_eq!(next.depth(0), 2, "insert changes the untouched neighbour's depth");
    assert_eq!(next, MerkleValues::new(inserted).unwrap());
    assert_eq!(count, 1, "insert validates its row alone");

    let (back, count) = validated(&next, vec![(Entry::of(&[0x11; 32]).into_owned(), None)]);
    assert_eq!(back.depth(0), 1, "deletion restores the untouched neighbour's depth");
    assert_eq!(back, parent);
    assert_eq!(count, 0, "deletion validates no row");

    let mut updated = leaves(&[[0x10; 32], [0x20; 32], [0x30; 32]], 9);
    updated[1] = leaves(&[[0x10; 32], [0x20; 32], [0x30; 32]], 8).remove(1);
    let Row { entry, value: StorageBytes { hashed, bytes: value } } = updated[1].clone();
    let (next, count) =
        validated(&parent, vec![(entry, Some(StorageBytes { hashed, bytes: value }))]);
    assert_eq!(next, MerkleValues::new(updated).unwrap());
    assert_eq!(count, 1, "update validates its row alone");

    let (_, count) = validated(&parent, Vec::new());
    assert_eq!(count, 0, "an empty delta validates nothing");
}

#[test]
fn apply_matches_sdk_rebuild_and_shares_unchanged_elements() {
    let rebuilt = |db: &MemoryDB<BlakeTwo256>, root: &H256, entries: &BTreeSet<Vec<u8>>| {
        let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(db, root).build();
        let rows = entries
            .iter()
            .map(|key| {
                let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
                nodes.prefix(key).unwrap();
                let (_, _, node) = nodes.next().unwrap().unwrap();
                let entry = Entry::of(key).into_owned();
                let (hashed, value) = match (&entry, node.node()) {
                    (
                        Key::Short(_),
                        Node::Leaf(_, value) | Node::NibbledBranch(_, _, Some(value)),
                    ) => match value {
                        Value::Inline(value) => (false, value.to_vec()),
                        Value::Node(hash) => (true, hash.to_vec()),
                    },
                    (Key::Short(_), _) => panic!("a short entry's node holds its value"),
                    (Key::Prefix(_) | Key::ChildRoots, _) => (false, node.data().to_vec()),
                };
                Row { entry, value: StorageBytes { hashed, bytes: value } }
            })
            .collect();
        MerkleValues::new(rows).unwrap()
    };
    let child = |name: &[u8]| [well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, name].concat();
    let long = |first: u8, last: u8| {
        let mut key = vec![first; 40];
        key[39] = last;
        key
    };
    let steps = vec![
        (
            "insert",
            vec![
                (b"a".to_vec(), Some(vec![1; 40])),
                (b"ab".to_vec(), Some(vec![2])),
                (long(0x10, 0), Some(vec![3])),
                (long(0x10, 1), Some(vec![4; 33])),
                (long(0x20, 0), Some(vec![5])),
                (long(0x30, 0), Some(vec![6])),
                (child(b"one"), Some(vec![7; 32])),
                (child(b"two"), Some(vec![8; 32])),
            ],
        ),
        ("update", vec![(long(0x10, 1), Some(vec![9])), (b"ab".to_vec(), Some(vec![10; 33]))]),
        ("child root", vec![(child(b"two"), Some(vec![11; 32]))]),
        ("neighbour insert", vec![(long(0x11, 0), Some(vec![12]))]),
        (
            "delete",
            vec![
                (long(0x11, 0), None),
                (long(0x20, 0), None),
                (b"a".to_vec(), None),
                (child(b"one"), None),
            ],
        ),
        ("empty", Vec::new()),
    ];
    let mut state = BTreeMap::new();
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut root = EMPTY_TRIE_ROOT;
    let mut parent = MerkleValues::new(Vec::new()).unwrap();
    for (case, writes) in steps {
        {
            let mut trie =
                TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::from_existing(&mut db, &mut root)
                    .build();
            for (key, value) in &writes {
                let _ = match value {
                    Some(value) => trie.insert(key, value).unwrap(),
                    None => trie.remove(key).unwrap(),
                };
            }
        }
        let touched =
            writes.iter().map(|(key, _)| Entry::of(key).bytes().to_vec()).collect::<BTreeSet<_>>();
        for (key, value) in writes {
            let _ = match value {
                Some(value) => state.insert(key, value),
                None => state.remove(&key),
            };
        }
        let entries =
            state.keys().map(|key| Entry::of(key).bytes().to_vec()).collect::<BTreeSet<_>>();
        let expected = rebuilt(&db, &root, &entries);
        let element = |values: &MerkleValues, key: &[u8]| {
            values.position(key).map(|index| values.elements()[index].clone())
        };
        // reason: a delta names only the entries its writes touch; apply repositions their
        // neighbours itself.
        let changes = touched
            .into_iter()
            .map(|key| {
                let value = element(&expected, &key).map(|element| {
                    let StorageBytes { hashed, bytes: value } = element.value();
                    StorageBytes { hashed, bytes: value.to_vec() }
                });
                (Entry::of(&key).into_owned(), value)
            })
            .collect::<Vec<_>>();
        let empty = changes.is_empty();
        let next = parent.apply(changes, |_, depth| depth).unwrap();
        assert_eq!(next, expected, "{case}");
        for index in 0..next.elements().len() {
            assert_eq!(next.depth(index), expected.depth(index), "{case}: depth at {index}");
        }
        assert_eq!(next.root(), root, "{case}");
        assert_eq!(next.encode(3), expected.encode(3), "{case}");
        if empty {
            assert!(Arc::ptr_eq(&parent.elements, &next.elements), "{case}");
        }
        for current in next.elements() {
            let Some(old) = element(&parent, current.key()) else {
                continue;
            };
            let shared = match (&old, current) {
                (Element::Prefix { node: old, id: _ }, Element::Prefix { node, id: _ })
                | (Element::ChildRoots { node: old }, Element::ChildRoots { node }) => {
                    Arc::ptr_eq(old, node)
                }
                (
                    Element::Short { key: old_key, value: old_value, hashed: _ },
                    Element::Short { key, value, hashed: _ },
                ) => Arc::ptr_eq(old_key, key) && Arc::ptr_eq(old_value, value),
                (
                    Element::Prefix { id: _, node: _ }
                    | Element::ChildRoots { node: _ }
                    | Element::Short { key: _, hashed: _, value: _ },
                    _,
                ) => false,
            };
            assert_eq!(
                shared,
                old == *current,
                "{case}: unchanged elements are shared at {key:?}",
                key = current.key()
            );
        }
        parent = next;
    }
}
