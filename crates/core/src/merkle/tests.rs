use std::alloc::System;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shukuzo_test_utils::allocations::{self, Counting};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, well_known_keys};
use sp_trie::{LayoutV1, MemoryDB, PrefixedMemoryDB, TrieDBBuilder, TrieDBMutBuilder};
use trie_db::node::{Node, Value};
use trie_db::{NibbleSlice, NodeCodec as _, TrieDBNodeIterator, TrieMut as _};

use crate::merkle::{self, Element, Entry, Key, MerkleError, MerkleValues, Row, StorageBytes};

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

#[test]
fn empty_trie_root_matches_sdk() {
    assert_eq!(merkle::EMPTY_TRIE_ROOT, sp_trie::NodeCodec::<BlakeTwo256>::hashed_null_node());
    assert_eq!(
        merkle::EMPTY_TRIE_ROOT,
        sp_trie::empty_trie_root::<sp_trie::LayoutV0<BlakeTwo256>>()
    );
}

fn values(value: u32) -> MerkleValues {
    MerkleValues::try_new(vec![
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
    let expected = reference.visit_nodes(None, |_| true);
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
fn a_cancelled_fold_never_publishes_a_partial_root() {
    let state = values(7);
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let result = state
        .try_fold(Some(&mut nodes), |element| if element.key() == b"b" { Err(()) } else { Ok(()) });
    assert_eq!(result, Err(()));
    assert_eq!(state.computed_root(), None);
    assert_eq!(state.root(), values(7).root());
}

#[test]
fn empty_apply_preserves_backing_and_cached_root() {
    let first = values(7);
    let root = first.root();
    let second = first
        .try_apply(
            Vec::new(),
            |_, _| panic!("empty changes have no depth work"),
            |_| Ok::<_, MerkleError>(()),
        )
        .unwrap();
    assert!(Arc::ptr_eq(&first.elements, &second.elements));
    assert!(Arc::ptr_eq(&first.derived, &second.derived));
    assert!(Arc::ptr_eq(&first.root, &second.root));
    assert_eq!(second.root.get(), Some(&root));
    assert_eq!(first.encode(), second.encode());
}

#[test]
fn apply_shares_short_payloads_and_refreshes_descendant_branches() {
    let parent = MerkleValues::try_new(vec![
        Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![1; 64]) },
        Row { entry: Entry::of(b"aa").into_owned(), value: StorageBytes::inline(vec![2; 32]) },
        Row { entry: Entry::of(b"z").into_owned(), value: StorageBytes::inline(vec![3; 33]) },
    ])
    .unwrap();
    let _ = parent.root();
    let next = parent
        .try_apply(
            vec![(Entry::of(b"aa").into_owned(), Some(StorageBytes::inline(vec![4; 32])))],
            |_, depth| depth,
            |_| Ok::<_, MerkleError>(()),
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
    let expected = MerkleValues::try_new(vec![
        Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![1; 64]) },
        Row { entry: Entry::of(b"aa").into_owned(), value: StorageBytes::inline(vec![4; 32]) },
        Row { entry: Entry::of(b"z").into_owned(), value: StorageBytes::inline(vec![3; 33]) },
    ])
    .unwrap();
    assert_eq!(next, expected);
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
    let parent = MerkleValues::try_new(vec![Row {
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
        .try_apply(
            vec![(Entry::of(b"z").into_owned(), Some(StorageBytes::inline(vec![8])))],
            |_, depth| depth,
            |_| Ok::<_, MerkleError>(()),
        )
        .unwrap();
    assert!(next.depth(0) > 0);
    assert!(next.derived[0].1.get().is_none());
    let mut sdk = PrefixedMemoryDB::<BlakeTwo256>::default();
    let mut root = H256::default();
    {
        let mut trie = TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut sdk, &mut root).build();
        let _ = trie.insert(&key, &[7]).unwrap();
        let _ = trie.insert(b"z", &[8]).unwrap();
    }
    assert_eq!(next.root(), root);
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&sdk, &root).build();
    let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
    nodes.prefix(&key).unwrap();
    let (prefix, hash, node) = nodes.next().unwrap().unwrap();
    assert!(!prefix.is_empty());
    let mut actual = PrefixedMemoryDB::<BlakeTwo256>::default();
    assert_eq!(next.materialize(&mut actual), root);
    assert_eq!(
        hash_db::HashDB::get(&actual, &hash.unwrap(), prefix.as_prefix()),
        Some(node.data().to_vec())
    );
    let back = next
        .try_apply(
            vec![(Entry::of(b"z").into_owned(), None)],
            |_, depth| depth,
            |_| Ok::<_, MerkleError>(()),
        )
        .unwrap();
    assert_eq!(back.depth(0), 0);
    assert_eq!(back.root(), old_root);
    let Element::Prefix { node, id: _ } = &back.elements[0] else { panic!("prefix") };
    assert_eq!(node.data(), parent.elements[0].value().bytes);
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
        MerkleValues::try_new(rows).unwrap()
    };
    let child = |name: &[u8]| [well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, name].concat();
    let long = |first: u8, last: u8| {
        let mut key = vec![first; 40];
        key[39] = last;
        key
    };
    let first = vec![0x10; 32];
    let mut adjacent = first.clone();
    adjacent[31] = 0x11;
    let steps = vec![
        (
            "adjacent prefixes",
            vec![
                (first.clone(), Some(vec![1])),
                (adjacent.clone(), Some(vec![2])),
                (vec![0x18; 32], Some(vec![3])),
                (vec![0x20; 32], Some(vec![4])),
            ],
        ),
        ("absent", vec![(b"missing".to_vec(), None)]),
        ("move untouched neighbour", vec![(adjacent, None), (vec![0x18; 32], None)]),
        ("lone root", vec![(vec![0x20; 32], None)]),
        ("remove last", vec![(first, None)]),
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
    let mut root = merkle::EMPTY_TRIE_ROOT;
    let mut parent = MerkleValues::try_new(Vec::new()).unwrap();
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
        let next =
            parent.try_apply(changes, |_, depth| depth, |_| Ok::<_, MerkleError>(())).unwrap();
        assert_eq!(next, expected, "{case}");
        for index in 0..next.elements().len() {
            assert_eq!(next.depth(index), expected.depth(index), "{case}: depth at {index}");
        }
        assert_eq!(next.root(), root, "{case}");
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
