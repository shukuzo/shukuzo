use std::collections::{BTreeMap, BTreeSet};

use hash_db::{HashDB as _, Hasher as _};
use parity_scale_codec::{DecodeAll, Encode as _};
use shukuzo_core::block::Header;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::merkle;
use shukuzo_core::merkle::{
    EMPTY_TRIE_ROOT, Entry, Key, MerkleError, MerkleValues, RawRow, Row, StorageBytes,
    closest_descendant, rebuild,
};
use shukuzo_core::scale::ScaleError;
use shukuzo_test_utils::vectors::protected;
use sp_core::{Blake2Hasher, H256};
use sp_runtime::traits::BlakeTwo256;
use sp_storage::ChildInfo;
use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX};
use sp_trie::{LayoutV0, LayoutV1, MemoryDB, PrefixedMemoryDB, TrieDBBuilder, TrieDBMutBuilder};
use trie_db::{
    MerkleValue, NodeCodec as _, Trie as _, TrieConfiguration as _, TrieDBNodeIterator,
    TrieMut as _,
};

use crate::merkle::recorded::{entry_key, merkle_from_trie};

#[test]
fn entry_orders_child_before_length() {
    assert_eq!(
        Entry::of(DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned(),
        Key::<Box<[u8]>>::ChildRoots
    );
    for length in 0..=64 {
        let child = ChildInfo::new_default(&vec![0; length]).prefixed_storage_key().into_inner();
        assert_eq!(Entry::of(&child).into_owned(), Key::<Box<[u8]>>::ChildRoots);
    }
    assert_eq!(Entry::of(CODE).into_owned(), Key::Short(Box::<[u8]>::from(CODE)));
    assert_eq!(Entry::of(&[]).into_owned(), Key::Short(Box::<[u8]>::from([].as_slice())));
    assert_eq!(Entry::of(&[7; 31]).into_owned(), Key::Short(Box::<[u8]>::from([7; 31].as_slice())));
    assert_eq!(Entry::of(&[7; 32]).into_owned(), Key::<Box<[u8]>>::Prefix([7; 32]));
    assert_eq!(Entry::of(&[7; 33]).into_owned(), Entry::of(&[7; 32]).into_owned());
}

fn leaf_rows(keys: &[&[u8]]) -> Vec<Row> {
    let mut keys = keys.to_vec();
    keys.sort_unstable();
    let depths = merkle::descendant_depths(keys.iter().copied());
    keys.into_iter()
        .zip(depths)
        .map(|(key, depth)| {
            let entry = Entry::of(key).into_owned();
            let value = if matches!(entry, Key::Short(_)) {
                vec![9]
            } else {
                let partial = trie_db::NibbleSlice::new_offset(key, depth);
                sp_trie::NodeCodec::<Blake2Hasher>::leaf_node(
                    partial.right_iter(),
                    partial.len(),
                    trie_db::node::Value::Inline(&[9]),
                )
            };
            Row { entry, value: StorageBytes::inline(value) }
        })
        .collect()
}

#[test]
fn merkle_values_laws() {
    assert!(matches!(
        MerkleValues::new(vec![Row {
            entry: Entry::of(&[1; 32]).into_owned(),
            value: StorageBytes::inline(vec![255]),
        }]),
        Err(MerkleError::Decode(_))
    ));
    for (value, expected) in [
        (vec![0], MerkleError::UnsupportedNode),
        (
            [leaf_rows(&[&[1; 32]]).remove(0).value.bytes, vec![0]].concat(),
            MerkleError::NonCanonicalNode,
        ),
    ] {
        assert_eq!(
            MerkleValues::new(vec![Row {
                entry: Entry::of(&[1; 32]).into_owned(),
                value: StorageBytes::inline(value),
            }]),
            Err(expected)
        );
    }
    assert!(matches!(
        MerkleValues::new(vec![Row {
            entry: Entry::of(b":code").into_owned(),
            value: StorageBytes::hashed(vec![0; 31]),
        }]),
        Err(MerkleError::HashLengthMismatch { found: 31 })
    ));
    assert!(matches!(
        MerkleValues::new(vec![Row {
            entry: Entry::of(&[1; 32]).into_owned(),
            value: StorageBytes::hashed(vec![0; 32]),
        }]),
        Err(MerkleError::MissingNode)
    ));
    // reason: sp-trie decodes every child other than a 32-byte hash as inline, and a canonical
    // inline child is shorter than a hash.
    let child = <sp_trie::NodeCodec<Blake2Hasher> as trie_db::NodeCodec>::leaf_node(
        [1].into_iter(),
        1,
        trie_db::node::Value::Inline(&[7; 30]),
    );
    let oversized = [
        &[0b1000_0000, 1, 0][..],
        &parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(child.len() as u32)),
        &child,
    ]
    .concat();
    assert!(matches!(
        MerkleValues::new(vec![Row {
            entry: Entry::of(&[1; 32]).into_owned(),
            value: StorageBytes::inline(oversized),
        }]),
        Err(MerkleError::NonCanonicalNode)
    ));
    let wrong_prefix = leaf_rows(&[&[2; 32]]).remove(0).value.bytes;
    assert!(matches!(
        MerkleValues::new(vec![Row {
            entry: Entry::of(&[1; 32]).into_owned(),
            value: StorageBytes::inline(wrong_prefix),
        }]),
        Err(MerkleError::PartialMismatch)
    ));
    assert!(matches!(
        MerkleValues::new(vec![
            Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![]) },
            Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::hashed(vec![0; 32]) }
        ]),
        Err(MerkleError::DuplicateKey)
    ));
    assert_eq!(MerkleValues::new(vec![]).unwrap().elements(), []);
    let short = MerkleValues::new(vec![Row {
        entry: Entry::of(b"key").into_owned(),
        value: StorageBytes::inline(vec![1; 64]),
    }])
    .unwrap();
    assert_eq!(short.elements()[0].key(), b"key");
    let merkle =
        MerkleValues::new(leaf_rows(&[&[255; 32], b":code", DEFAULT_CHILD_STORAGE_KEY_PREFIX]))
            .unwrap();
    assert_eq!(merkle.elements().len(), 3);
    assert_eq!(merkle.elements()[0].key(), DEFAULT_CHILD_STORAGE_KEY_PREFIX);
}

#[test]
fn merkle_scale_round_trip() {
    let mut rows = leaf_rows(&[
        b"",
        b"a",
        b"ab",
        b"b",
        &[3; 16],
        &[3; 32],
        &[5; 32],
        DEFAULT_CHILD_STORAGE_KEY_PREFIX,
    ]);
    for row in &mut rows {
        match row.entry.bytes() {
            b"a" => row.value.bytes.clear(),
            b"ab" => row.value.bytes = vec![0, 7],
            b"b" => {
                row.value.hashed = true;
                row.value.bytes = vec![2; 32];
            }
            _ => {}
        }
    }
    let expected = rows
        .iter()
        .map(|Row { entry, value: StorageBytes { hashed, bytes: value } }| (entry, hashed, value))
        .collect::<Vec<_>>()
        .encode();
    let merkle = MerkleValues::new(rows).unwrap();
    let encoded = merkle.encode();
    assert_eq!(encoded, expected);
    assert_eq!(MerkleValues::decode(&encoded).unwrap(), merkle);
    let decoded =
        Vec::<(Key<Box<[u8]>>, bool, Vec<u8>)>::decode_all(&mut encoded.as_slice()).unwrap();
    assert_eq!(decoded.len(), 8);
    assert_eq!(
        MerkleValues::new(
            decoded
                .into_iter()
                .map(|(entry, hashed, value)| Row {
                    entry,
                    value: StorageBytes { hashed, bytes: value },
                })
                .collect()
        )
        .unwrap(),
        merkle
    );
    let empty = MerkleValues::new(vec![]).unwrap();
    assert_eq!(MerkleValues::decode(&empty.encode()).unwrap(), empty);
    let child = MerkleValues::new(leaf_rows(&[DEFAULT_CHILD_STORAGE_KEY_PREFIX])).unwrap();
    assert_eq!(MerkleValues::decode(&child.encode()).unwrap(), child);
    let invalid = vec![(Entry::of(&[1; 32]).into_owned(), true, vec![0_u8; 32])].encode();
    assert!(matches!(MerkleValues::decode(&invalid), Err(MerkleError::MissingNode)));
    assert_eq!(empty.encode(), vec![0]);
    assert!(matches!(
        MerkleValues::decode(&[255]),
        Err(MerkleError::InvalidRows(ScaleError::Decode(_)))
    ));
    assert!(matches!(
        MerkleValues::decode(&[2]),
        Err(MerkleError::InvalidRows(ScaleError::Decode(_)))
    ));
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert!(matches!(
        MerkleValues::decode(&trailing),
        Err(MerkleError::InvalidRows(ScaleError::UnexpectedBytes { count: 1 }))
    ));

    let mut invalid_short = vec![1];
    vec![0_u8; 32].encode_to(&mut invalid_short);
    let _ = Entry::decode_all(&mut invalid_short.as_slice()).unwrap_err();
    let mut invalid_prefix = vec![0];
    invalid_prefix.extend_from_slice(DEFAULT_CHILD_STORAGE_KEY_PREFIX);
    invalid_prefix.resize(33, 0);
    let _ = Entry::decode_all(&mut invalid_prefix.as_slice()).unwrap_err();
    let _ = Entry::decode_all(&mut [0_u8; 32].as_slice()).unwrap_err();
    let _ = Entry::decode_all(&mut [255_u8].as_slice()).unwrap_err();
}

fn check_closest_descendant(state: &BTreeMap<Vec<u8>, Vec<u8>>, short_depths: bool) -> H256 {
    let mut db = MemoryDB::<Blake2Hasher>::new(sp_trie::NodeCodec::<Blake2Hasher>::empty_node());
    let mut root = H256::default();
    let mut entries = BTreeSet::new();
    {
        let mut trie = TrieDBMutBuilder::<LayoutV1<Blake2Hasher>>::new(&mut db, &mut root).build();
        for (key, value) in state {
            let _ = trie.insert(key, value).unwrap();
            let _ = entries.insert(entry_key(key));
        }
    }
    let merkle = merkle_from_trie(&db, &root, &entries.into_iter().collect::<Vec<_>>());
    assert_eq!(merkle.root(), root);
    let trie = TrieDBBuilder::<LayoutV1<Blake2Hasher>>::new(&db, &root).build();
    for (element, depth) in merkle
        .elements()
        .iter()
        .zip(merkle::descendant_depths(merkle.elements().iter().map(merkle::Element::key)))
    {
        if !short_depths && matches!(Entry::of(element.key()), Key::Short(_)) {
            continue;
        }
        let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
        nodes.prefix(element.key()).unwrap();
        let (prefix, hash, node) = nodes.next().unwrap().unwrap();
        assert_eq!(depth, prefix.len(), "{:?}", element.key());
        if matches!(Entry::of(element.key()), Key::Short(_)) {
            continue;
        }
        let mut suffixes =
            MemoryDB::<Blake2Hasher>::new(sp_trie::NodeCodec::<Blake2Hasher>::empty_node());
        let mut suffix_root = H256::default();
        {
            let mut suffix_trie =
                TrieDBMutBuilder::<LayoutV1<Blake2Hasher>>::new(&mut suffixes, &mut suffix_root)
                    .build();
            for (key, value) in state
                .range(element.key().to_vec()..)
                .take_while(|(key, _)| key.starts_with(element.key()))
            {
                let _ = suffix_trie.insert(&key[element.key().len()..], value).unwrap();
            }
        }
        let bytes = suffixes.get(&suffix_root, hash_db::EMPTY_PREFIX).unwrap();
        let (encoded, value) =
            closest_descendant(element.key(), element.key().len() * 2, depth, &bytes).unwrap();
        assert_eq!(
            closest_descendant(element.key(), depth, element.key().len() * 2, &encoded).unwrap().0,
            bytes
        );
        assert_eq!(encoded, node.data(), "entry {:?} depth {depth}", element.key());
        let expected = match hash {
            Some(hash) => MerkleValue::Hash(hash),
            None => MerkleValue::Node(node.data().to_vec()),
        };
        assert_eq!(value, expected);
        let lookup = sp_trie::read_trie_first_descendant_value::<LayoutV1<Blake2Hasher>, _>(
            &db,
            &root,
            element.key(),
            None,
            None,
        )
        .unwrap()
        .unwrap();
        if matches!(value, MerkleValue::Hash(_)) {
            assert_eq!(value, lookup);
        } else {
            // The pinned lookup returns the last fetched ancestor for an inline descendant.
            assert!(matches!(lookup, MerkleValue::Node(_)));
        }
    }
    root
}

#[test]
fn reencoding_reproduces_closest_descendant() {
    for common in [0, 1, 31] {
        let mut state = BTreeMap::new();
        for nibble in [1, 2] {
            let mut key = vec![0x10; 32];
            key[common] = if common == 31 { nibble } else { nibble << 4 };
            if common == 1 {
                let _ = state.insert(key.clone(), vec![1]);
            }
            for suffix in [0xA0, 0xA1] {
                let mut longer = key.clone();
                longer.push(suffix);
                let _ = state.insert(longer, vec![2; 40]);
            }
        }
        let _ = check_closest_descendant(&state, false);
    }
    let _ = check_closest_descendant(&BTreeMap::from([(vec![1; 32], vec![1])]), false);
    // Short keys that are byte prefixes of other entries' keys, whose nodes are branches with
    // their values.
    let _ = check_closest_descendant(
        &BTreeMap::from([
            (Vec::new(), vec![1]),
            (b":cod".to_vec(), vec![2; 40]),
            (CODE.to_vec(), vec![3; 40]),
            (b":code_old".to_vec(), vec![4]),
            (vec![7; 16], vec![5]),
            (vec![7; 32], vec![6]),
            (vec![7; 40], vec![7; 40]),
            (DEFAULT_CHILD_STORAGE_KEY_PREFIX[..22].to_vec(), vec![8]),
            (ChildInfo::new_default(b"x").prefixed_storage_key().into_inner(), vec![9; 32]),
        ]),
        false,
    );
    let mut adjacent = vec![1; 32];
    adjacent[31] = 2;
    let _ = check_closest_descendant(
        &BTreeMap::from([(vec![1; 32], vec![1]), (adjacent, vec![2])]),
        false,
    );
    let (_, empty) = closest_descendant(&[], 0, 0, &[0]).unwrap();
    assert_eq!(empty, MerkleValue::Hash(EMPTY_TRIE_ROOT));
    assert!(matches!(closest_descendant(&[1], 2, 3, &[0]), Err(MerkleError::DepthTooLarge)));
    assert!(matches!(closest_descendant(&[], 0, 0, &[]), Err(MerkleError::Decode(_))));
    let mut bad_child = vec![0x80, 1, 0, 0x84];
    bad_child.extend([0; 33]);
    assert!(matches!(
        closest_descendant(&[], 0, 0, &bad_child),
        Err(MerkleError::InvalidChildReference)
    ));
}

/// The slice's first-block state, each child trie folded into its root under its prefixed key,
/// re-encodes to the first header's state root with closest-descendant checks at every depth.
#[test]
fn bootstrap_trie_matches_sdk() {
    fn part<T: DecodeAll>(name: &str) -> T {
        let bytes = zstd::decode_all(protected(format!("slice/{name}")).as_slice()).unwrap();
        T::decode_all(&mut bytes.as_slice()).unwrap()
    }
    type Tries = BTreeMap<Option<Vec<u8>>, BTreeMap<Vec<u8>, Vec<u8>>>;
    let mut states: Tries = part("state.scale.zst");
    let (header, _): (Header, Vec<u8>) = part("first.scale.zst");
    let mut top = states.remove(&None).unwrap();
    for (name, child) in states {
        let key = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, &name.unwrap()].concat();
        let child_root = LayoutV1::<Blake2Hasher>::trie_root(child);
        assert_ne!(child_root, EMPTY_TRIE_ROOT);
        let _ = top.insert(key, child_root.as_bytes().to_vec());
    }
    assert_eq!(check_closest_descendant(&top, true), header.state_root);
}

#[test]
fn merkle_root_is_hashed() {
    assert_eq!(MerkleValues::new(vec![]).unwrap().root(), EMPTY_TRIE_ROOT);
    let merkle = MerkleValues::new(leaf_rows(&[DEFAULT_CHILD_STORAGE_KEY_PREFIX])).unwrap();
    let StorageBytes { hashed, bytes } = merkle.elements()[0].value();
    assert!(!hashed);
    assert!(bytes.len() < 32);
    assert_eq!(merkle.root(), BlakeTwo256::hash(bytes));
}

mod recorded;

#[test]
fn neighbour_drop_preserves_root() {
    let first = vec![0x10; 32];
    let mut second = first.clone();
    second[31] = 0x11;
    let third = vec![0x20; 32];
    let state = vec![
        (first.clone(), vec![1; 64]),
        (second.clone(), vec![2; 64]),
        (third.clone(), vec![3; 64]),
    ];
    let mut db = MemoryDB::<Blake2Hasher>::new(sp_trie::NodeCodec::<Blake2Hasher>::empty_node());
    let mut root = H256::default();
    {
        let mut trie = TrieDBMutBuilder::<LayoutV1<Blake2Hasher>>::new(&mut db, &mut root).build();
        for (key, value) in &state {
            let _ = trie.insert(key, value).unwrap();
        }
    }
    let honest = merkle_from_trie(&db, &root, &[first.clone(), second.clone(), third.clone()]);
    let trie = TrieDBBuilder::<LayoutV1<Blake2Hasher>>::new(&db, &root).build();
    let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
    nodes.prefix(&first[..1]).unwrap();
    let (_, merged, merged_node) = nodes.next().unwrap().unwrap();
    let merged = merged.unwrap();
    let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
    nodes.prefix(&third).unwrap();
    let (_, last, last_node) = nodes.next().unwrap().unwrap();
    let refused = MerkleValues::new(vec![
        Row {
            entry: Entry::of(&first).into_owned(),
            value: StorageBytes::inline(merged_node.data().to_vec()),
        },
        Row {
            entry: Entry::of(&third).into_owned(),
            value: StorageBytes::inline(last_node.data().to_vec()),
        },
    ]);
    assert!(matches!(refused, Err(MerkleError::PartialMismatch)));
    assert_eq!(honest.root(), root);
    assert!(honest.elements().iter().all(|element| element.value().bytes != merged_node.data()));
    let mut children = [None; 16];
    children[1] = Some(trie_db::ChildReference::Hash(merged));
    children[2] = Some(trie_db::ChildReference::Hash(last.unwrap()));
    let merged_root = sp_trie::NodeCodec::<Blake2Hasher>::branch_node_nibbled(
        core::iter::empty(),
        0,
        children.into_iter(),
        None,
    );
    assert_eq!(Blake2Hasher::hash(&merged_root), root);
    let old_rows = vec![
        (Entry::of(&first).into_owned(), 0_u32, true, merged.as_bytes().to_vec()),
        (Entry::of(&third).into_owned(), 0_u32, true, last.unwrap().as_bytes().to_vec()),
    ];
    let recorded: serde_json::Value =
        serde_json::from_slice(&protected("merkle/neighbour-drop.json")).unwrap();
    assert_eq!(recorded["root"], hex::encode(root.as_bytes()));
    assert_eq!(
        recorded["state"],
        serde_json::json!(
            state
                .into_iter()
                .map(|(key, value)| [hex::encode(key), hex::encode(value)])
                .collect::<Vec<_>>()
        )
    );
    // reason: the protected vector keys the merged rows as "coarsened".
    assert_eq!(recorded["coarsened"], hex::encode(old_rows.encode()));
    let old_honest = honest
        .elements()
        .iter()
        .map(|element| {
            let StorageBytes { hashed: _, bytes: node } = element.value();
            assert!(node.len() >= 32);
            (
                Entry::of(element.key()).into_owned(),
                0_u32,
                true,
                Blake2Hasher::hash(node).as_bytes().to_vec(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(recorded["honest"], hex::encode(old_honest.encode()));
    // reason: the protected rows carry the block each row had in the earlier encoding; the rows
    // without it are what a proof carries now.
    for kind in ["honest", "coarsened"] {
        let recorded = hex::decode(recorded[kind].as_str().unwrap()).unwrap();
        let rows =
            Vec::<(Key<Box<[u8]>>, u32, bool, Vec<u8>)>::decode_all(&mut recorded.as_slice())
                .unwrap();
        let rows: Vec<_> =
            rows.into_iter().map(|(entry, _, hashed, value)| (entry, hashed, value)).collect();
        assert!(matches!(MerkleValues::decode(&rows.encode()), Err(MerkleError::MissingNode)));
    }
}

#[test]
fn two_phase_rebuild_reproduces_mixed_roots() {
    // Values at the threshold: 33 bytes are hashed under LayoutV1 and 32 bytes are inline under both.
    for keys in
        [[b"changed".as_slice(), b"kept".as_slice(), b"short".as_slice()], [b"a", b"ab", b"abc"]]
    {
        let values = [
            (keys[0].to_vec(), vec![7; 33]),
            (keys[1].to_vec(), vec![8; 128]),
            (keys[2].to_vec(), vec![9; 32]),
        ];
        let v0 = LayoutV0::<BlakeTwo256>::trie_root(values.iter().map(|(key, value)| (key, value)));
        let v1 = LayoutV1::<BlakeTwo256>::trie_root(values.iter().map(|(key, value)| (key, value)));
        let mut db = MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
        let mut mixed = H256::default();
        {
            let mut trie =
                TrieDBMutBuilder::<LayoutV0<BlakeTwo256>>::new(&mut db, &mut mixed).build();
            for (key, value) in &values {
                let _ = trie.insert(key, value).unwrap();
            }
        }
        {
            let mut trie =
                TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::from_existing(&mut db, &mut mixed)
                    .build();
            let _ = trie.insert(&values[0].0, &values[0].1).unwrap();
        }
        assert_ne!(v0, v1);
        assert_ne!(v0, mixed);
        assert_ne!(v1, mixed);
        for (flags, expected) in
            [([false, false, false], v0), ([true, true, false], v1), ([true, false, false], mixed)]
        {
            let rows = values
                .iter()
                .zip(flags)
                .map(|((key, value), hashed)| RawRow {
                    key: key.clone(),
                    value: StorageBytes { hashed, bytes: value.clone() },
                })
                .collect::<Vec<_>>();
            let mut actual =
                MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
            let root = rebuild(&mut actual, &rows).unwrap();
            assert_eq!(root, expected);
            let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&actual, &root).build();
            for (key, value) in &values {
                assert_eq!(trie.get(key).unwrap().as_ref(), Some(value));
            }
        }
    }
    let mut db = MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
    assert_eq!(rebuild(&mut db, &[]).unwrap(), EMPTY_TRIE_ROOT);
}

#[test]
fn whole_entry_rebuild_matches_sdk() {
    fn nodes(mut db: MemoryDB<BlakeTwo256>) -> BTreeMap<H256, Vec<u8>> {
        db.drain()
            .into_iter()
            .filter(|(_, (_, count))| *count > 0)
            .map(|(hash, (node, _))| (hash, node))
            .collect()
    }

    fn sdk(db: &mut dyn hash_db::HashDB<BlakeTwo256, Vec<u8>>, rows: &[RawRow]) -> H256 {
        let mut root = H256::default();
        {
            let mut trie = TrieDBMutBuilder::<LayoutV0<BlakeTwo256>>::new(db, &mut root).build();
            for RawRow { key, value: StorageBytes { hashed, bytes: value } } in rows {
                if !hashed {
                    let _ = trie.insert(key, value).unwrap();
                }
            }
        }
        {
            let mut trie =
                TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::from_existing(db, &mut root).build();
            for RawRow { key, value: StorageBytes { hashed, bytes: value } } in rows {
                if *hashed {
                    let _ = trie.insert(key, value).unwrap();
                }
            }
        }
        root
    }

    for seed in 0u32..64 {
        let mut rows = BTreeMap::new();
        for index in 0..seed * 8 {
            let bytes = BlakeTwo256::hash(&(seed, index).encode());
            let bytes = bytes.as_bytes();
            // Keys over four byte values share prefixes, so branches carry values too.
            let key = bytes[4..4 + usize::from(bytes[0] % 6)]
                .iter()
                .map(|byte| byte % 4)
                .collect::<Vec<_>>();
            let length = match bytes[1] % 4 {
                0 => 32,
                1 => 33,
                _ => usize::from(bytes[2] % 80),
            };
            let _ = rows.insert(key, vec![bytes[3]; length]);
        }
        for layout in 0..3 {
            let rows = rows
                .iter()
                .map(|(key, value)| {
                    let hashed = match layout {
                        0 => false,
                        1 => value.len() >= 33,
                        _ => value.first().is_some_and(|byte| byte % 2 == 0),
                    };
                    RawRow {
                        key: key.clone(),
                        value: StorageBytes { hashed, bytes: value.clone() },
                    }
                })
                .collect::<Vec<_>>();
            let mut expected =
                MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
            let root = sdk(&mut expected, &rows);
            let expected = (root, nodes(expected));
            // A database that answers no read: one pass over the rows reads no node back.
            let mut actual = Missing(MemoryDB::<BlakeTwo256>::new(
                sp_trie::NodeCodec::<BlakeTwo256>::empty_node(),
            ));
            let root = rebuild(&mut actual, &rows).unwrap();
            assert_eq!((root, nodes(actual.0)), expected, "seed {seed}, layout {layout}");
        }
    }

    // Full-key value prefixes differ from a leaf or value-bearing branch's own node prefix.
    let rows = vec![
        RawRow { key: Vec::new(), value: StorageBytes::hashed(vec![1; 33]) },
        RawRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![2; 80]) },
        RawRow { key: b"aa".to_vec(), value: StorageBytes::hashed(vec![3; 128]) },
        RawRow { key: b"ab".to_vec(), value: StorageBytes::hashed(Vec::new()) },
        RawRow { key: b"b".to_vec(), value: StorageBytes::hashed(vec![4; 32]) },
        RawRow { key: b"ba".to_vec(), value: StorageBytes::hashed(vec![5; 33]) },
        RawRow { key: b"bb".to_vec(), value: StorageBytes::inline(vec![6; 33]) },
    ];
    let mut no_reads =
        Missing(MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node()));
    let root = rebuild(&mut no_reads, &rows).unwrap();
    let mut expected =
        MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
    let expected_root = sdk(&mut expected, &rows);
    assert_eq!((root, nodes(no_reads.0)), (expected_root, nodes(expected)));
    let mut expected = PrefixedMemoryDB::<BlakeTwo256>::default();
    let root = sdk(&mut expected, &rows);
    let mut actual = PrefixedMemoryDB::<BlakeTwo256>::default();
    assert_eq!(rebuild(&mut actual, &rows).unwrap(), root);
    {
        let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&actual, &root).build();
        for RawRow { key, value: StorageBytes { hashed: _, bytes: value } } in &rows {
            assert_eq!(trie.get(key).unwrap().as_ref(), Some(value));
        }
    }
    let expected = expected
        .drain()
        .into_iter()
        .filter(|(_, (_, count))| *count > 0)
        .map(|(key, (value, _))| (key, value))
        .collect::<BTreeMap<_, _>>();
    let actual = actual
        .drain()
        .into_iter()
        .filter(|(_, (_, count))| *count > 0)
        .map(|(key, (value, _))| (key, value))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual, expected);
}

struct Missing(MemoryDB<BlakeTwo256>);

impl hash_db::AsHashDB<BlakeTwo256, Vec<u8>> for Missing {
    fn as_hash_db(&self) -> &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> {
        self
    }
    fn as_hash_db_mut(&mut self) -> &mut dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> {
        self
    }
}

impl hash_db::HashDB<BlakeTwo256, Vec<u8>> for Missing {
    fn get(&self, _key: &H256, _prefix: hash_db::Prefix<'_>) -> Option<Vec<u8>> {
        None
    }
    fn contains(&self, _key: &H256, _prefix: hash_db::Prefix<'_>) -> bool {
        false
    }
    fn insert(&mut self, prefix: hash_db::Prefix<'_>, value: &[u8]) -> H256 {
        self.0.insert(prefix, value)
    }
    fn emplace(&mut self, key: H256, prefix: hash_db::Prefix<'_>, value: Vec<u8>) {
        self.0.emplace(key, prefix, value);
    }
    fn remove(&mut self, key: &H256, prefix: hash_db::Prefix<'_>) {
        self.0.remove(key, prefix);
    }
}

#[test]
fn rebuild_refuses_unordered_rows() {
    for rows in [
        vec![
            RawRow { key: b"b".to_vec(), value: StorageBytes::inline(vec![2]) },
            RawRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![1]) },
        ],
        vec![
            RawRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![1]) },
            RawRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![2]) },
        ],
    ] {
        let mut db = MemoryDB::<BlakeTwo256>::new(sp_trie::NodeCodec::<BlakeTwo256>::empty_node());
        let error = rebuild(&mut db, &rows).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(error, MerkleError::InvalidOrder { index: 1 });
    }
}

#[test]
fn incremental_merkle_matches_constructor_through_neighbor_changes() {
    let first = [0x10; 32];
    let mut adjacent = first;
    adjacent[31] = 0x11;
    let odd = [0x18; 32];
    let distant = [0x20; 32];
    let mut keys = vec![first.as_slice(), adjacent.as_slice(), odd.as_slice(), distant.as_slice()];
    let mut parent = MerkleValues::new(leaf_rows(&keys)).unwrap();
    for removed in [adjacent.as_slice(), odd.as_slice(), distant.as_slice(), first.as_slice()] {
        keys.retain(|key| *key != removed);
        let next =
            parent.apply(vec![(Entry::of(removed).into_owned(), None)], |_, depth| depth).unwrap();
        let expected = MerkleValues::new(leaf_rows(&keys)).unwrap();
        assert_eq!(next, expected);
        assert_eq!(next.root(), expected.root());
        assert_eq!(next.encode(), expected.encode());
        for index in 0..next.elements().len() {
            assert_eq!(
                next.depth(index),
                merkle::descendant_depths(next.elements().iter().map(merkle::Element::key))[index]
            );
        }
        parent = next;
    }
    let nodes =
        leaf_rows(&[first.as_slice(), adjacent.as_slice(), odd.as_slice(), distant.as_slice()]);
    let inserted = parent
        .apply(
            nodes
                .into_iter()
                .map(|Row { entry, value: StorageBytes { hashed, bytes: value } }| {
                    (entry, Some(StorageBytes { hashed, bytes: value }))
                })
                .collect(),
            |_, depth| depth,
        )
        .unwrap();
    assert_eq!(
        inserted,
        MerkleValues::new(leaf_rows(&[
            first.as_slice(),
            adjacent.as_slice(),
            odd.as_slice(),
            distant.as_slice()
        ]))
        .unwrap()
    );
    let unchanged =
        inserted.apply(vec![(Entry::of(b"missing").into_owned(), None)], |_, depth| depth).unwrap();
    assert_eq!(unchanged.root(), inserted.root());
}

#[test]
fn incremental_merkle_refuses_changed_boundary_faults() {
    let empty = MerkleValues::new(Vec::new()).unwrap();
    for rows in [
        vec![
            (Entry::of(b"b").into_owned(), Some(StorageBytes::inline(vec![1]))),
            (Entry::of(b"a").into_owned(), Some(StorageBytes::inline(vec![2]))),
        ],
        vec![
            (Entry::of(b"a").into_owned(), None),
            (Entry::of(b"a").into_owned(), Some(StorageBytes::inline(vec![2]))),
        ],
        vec![(Key::Short(vec![1; 32].into()), None)],
        vec![(Entry::of(b"a").into_owned(), Some(StorageBytes::hashed(vec![1; 31])))],
        vec![(Entry::of(&[1; 32]).into_owned(), Some(StorageBytes::hashed(vec![1; 32])))],
        vec![(Entry::of(&[1; 32]).into_owned(), Some(StorageBytes::inline(vec![255])))],
    ] {
        let _ = empty.apply(rows, |_, depth| depth).unwrap_err();
    }
    for (bytes, expected) in [
        (vec![0], MerkleError::UnsupportedNode),
        (leaf_rows(&[&[2; 32]]).remove(0).value.bytes, MerkleError::PartialMismatch),
    ] {
        let error = empty
            .apply(
                vec![(Entry::of(&[1; 32]).into_owned(), Some(StorageBytes::inline(bytes)))],
                |_, depth| depth,
            )
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert_eq!(error, expected);
    }
    let rows = leaf_rows(&[&[1; 32]]);
    let mut wrong = rows[0].value.bytes.clone();
    wrong.push(0);
    let _ = empty
        .apply(
            vec![(Entry::of(&[1; 32]).into_owned(), Some(StorageBytes::inline(wrong)))],
            |_, depth| depth,
        )
        .unwrap_err();
}

#[test]
fn incremental_merkle_names_successor_and_standalone_depths() {
    let first = [0x10; 32];
    let second = [0x11; 32];
    for keys in [
        vec![first.as_slice(), second.as_slice()],
        vec![b":c".as_slice(), DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"a".as_slice(), first.as_slice()],
    ] {
        let expected_rows = leaf_rows(&keys);
        let expected = MerkleValues::new(expected_rows.clone()).unwrap();
        let standalone = expected_rows
            .into_iter()
            .enumerate()
            .map(|(index, Row { entry: key, value: StorageBytes { hashed, bytes: value } })| {
                let bytes = if matches!(key, Key::Short(_)) {
                    value
                } else {
                    closest_descendant(
                        key.bytes(),
                        expected.depth(index),
                        key.bytes().len() * 2,
                        &value,
                    )
                    .unwrap()
                    .0
                };
                (key, Some(StorageBytes { hashed, bytes }))
            })
            .collect();
        let empty = MerkleValues::new(Vec::new()).unwrap();
        let next = empty.apply(standalone, |key, _| key.len() * 2).unwrap();
        assert_eq!(next, expected);
        assert_eq!(next.root(), expected.root());
        let rows = next
            .elements()
            .iter()
            .map(|element| (Entry::of(element.key()).into_owned(), None))
            .collect();
        assert_eq!(next.apply(rows, |_, depth| depth).unwrap().elements(), []);
        let mut actual = MemoryDB::<BlakeTwo256>::default();
        let mut reference = MemoryDB::<BlakeTwo256>::default();
        assert_eq!(next.materialize(&mut actual), expected.materialize(&mut reference));
        assert_eq!(actual.drain(), reference.drain());
    }
    let bytes = leaf_rows(&[first.as_slice()]).remove(0).value.bytes;
    let _ = MerkleValues::new(Vec::new())
        .unwrap()
        .apply(vec![(Entry::of(&first).into_owned(), Some(StorageBytes::inline(bytes)))], |_, _| {
            usize::MAX
        })
        .unwrap_err();
}

#[test]
fn incremental_merkle_keeps_mixed_short_representations_across_forks() {
    let hashed = BlakeTwo256::hash(&[2; 33]).as_bytes().to_vec();
    let parent = MerkleValues::new(vec![
        Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![1; 33]) },
        Row { entry: Entry::of(b"aa").into_owned(), value: StorageBytes::hashed(hashed.clone()) },
        Row { entry: Entry::of(b"b").into_owned(), value: StorageBytes::inline(vec![3; 32]) },
    ])
    .unwrap();
    let root = parent.root();
    for value in [vec![4; 32], vec![5; 33], vec![6; 64]] {
        let next = parent
            .apply(
                vec![(Entry::of(b"b").into_owned(), Some(StorageBytes::inline(value.clone())))],
                |_, depth| depth,
            )
            .unwrap();
        let expected = MerkleValues::new(vec![
            Row { entry: Entry::of(b"a").into_owned(), value: StorageBytes::inline(vec![1; 33]) },
            Row {
                entry: Entry::of(b"aa").into_owned(),
                value: StorageBytes::hashed(hashed.clone()),
            },
            Row { entry: Entry::of(b"b").into_owned(), value: StorageBytes::inline(value) },
        ])
        .unwrap();
        assert_eq!(next.root(), expected.root());
        assert_eq!(next.encode(), expected.encode());
        assert_eq!(parent.root(), root);
    }
}

#[test]
fn incremental_merkle_update_sequence_matches_sdk() {
    let keys = [
        Vec::new(),
        b"a".to_vec(),
        b"aa".to_vec(),
        b"ab".to_vec(),
        vec![0x10; 32],
        vec![0x11; 32],
        vec![0x20; 32],
        DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec(),
    ];
    let mut state = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut db = MemoryDB::<Blake2Hasher>::default();
    let mut root = EMPTY_TRIE_ROOT;
    let mut parent = MerkleValues::new(Vec::new()).unwrap();
    let mut seed = 17u32;
    for step in 0..128 {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let key = &keys[(seed as usize / 16) % keys.len()];
        let value = if step % 3 != 0 {
            Some(vec![(seed >> 24) as u8; [0, 32, 33, 64][step % 4]])
        } else {
            None
        };
        let previous_root = parent.root();
        if step % 2 == 0 {
            let mut trie =
                TrieDBMutBuilder::<LayoutV0<Blake2Hasher>>::from_existing(&mut db, &mut root)
                    .build();
            if let Some(value) = &value {
                let _ = trie.insert(key, value).unwrap();
            } else {
                let _ = trie.remove(key).unwrap();
            }
        } else {
            let mut trie =
                TrieDBMutBuilder::<LayoutV1<Blake2Hasher>>::from_existing(&mut db, &mut root)
                    .build();
            if let Some(value) = &value {
                let _ = trie.insert(key, value).unwrap();
            } else {
                let _ = trie.remove(key).unwrap();
            }
        }
        if let Some(value) = value {
            let _ = state.insert(key.clone(), value);
        } else {
            let _ = state.remove(key);
        }
        let entries = state.keys().cloned().collect::<Vec<_>>();
        let expected = merkle_from_trie(&db, &root, &entries);
        let changed = expected.position(key).map(|index| {
            let StorageBytes { hashed, bytes } = expected.elements()[index].value();
            StorageBytes { hashed, bytes: bytes.to_vec() }
        });
        let next =
            parent.apply(vec![(Entry::of(key).into_owned(), changed)], |_, depth| depth).unwrap();
        assert_eq!(next.root(), root, "SDK root after step {step}");
        assert_eq!(next, expected, "constructor after step {step}");
        assert_eq!(next.encode(), expected.encode());
        assert_eq!(parent.root(), previous_root, "parent fork at step {step}");
        if step % 8 == 0 {
            let sdk = TrieDBBuilder::<LayoutV1<Blake2Hasher>>::new(&db, &root).build();
            for (values, warmed) in [(&next, true), (&expected, false)] {
                assert_eq!(values.computed_root().is_some(), warmed);
                let mut actual_nodes = MemoryDB::<BlakeTwo256>::default();
                // Merkle values carry hashes for external values; their payloads belong to state.
                for value in state.values().filter(|value| value.len() >= 33) {
                    let _ =
                        hash_db::HashDB::insert(&mut actual_nodes, hash_db::EMPTY_PREFIX, value);
                }
                assert_eq!(values.materialize(&mut actual_nodes), root);
                for node in TrieDBNodeIterator::new(&sdk).unwrap() {
                    let (prefix, hash, node) = node.unwrap();
                    if let Some(hash) = hash {
                        assert_eq!(
                            hash_db::HashDB::get(&actual_nodes, &hash, prefix.as_prefix()),
                            Some(node.data().to_vec()),
                            "SDK node at step {step}, warmed {warmed}"
                        );
                    }
                }
                let trie =
                    TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&actual_nodes, &root).build();
                for (key, value) in &state {
                    assert_eq!(
                        trie.get(key).unwrap().as_ref(),
                        Some(value),
                        "SDK value at step {step}, warmed {warmed}"
                    );
                }
            }
        }
        parent = next;
    }
    assert_ne!(root, H256::default());
}

/// `changes` gives the rows `apply` takes, each node at its key's own depth as the store records a
/// block's changes, back to the later values: across insertions beside kept keys, deletions,
/// value changes, inline and hashed short values and the child-root entry, with the SDK's trie
/// root as the oracle at every step.
#[test]
fn changes_derive_the_later_values() {
    let mut near = vec![0x11; 31];
    near.push(0x12);
    let keys = [
        Vec::new(),
        b"a".to_vec(),
        b"aa".to_vec(),
        b"ab".to_vec(),
        vec![0x10; 32],
        vec![0x11; 32],
        near,
        vec![0x20; 32],
        DEFAULT_CHILD_STORAGE_KEY_PREFIX.to_vec(),
    ];
    let mut state = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut db = MemoryDB::<Blake2Hasher>::default();
    let mut root = EMPTY_TRIE_ROOT;
    let mut parent = MerkleValues::new(Vec::new()).unwrap();
    let mut seed = 29u32;
    for step in 0..160_usize {
        {
            let mut trie =
                TrieDBMutBuilder::<LayoutV1<Blake2Hasher>>::from_existing(&mut db, &mut root)
                    .build();
            for _ in 0..=step % 3 {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let key = &keys[(seed as usize / 16) % keys.len()];
                if seed.is_multiple_of(5) {
                    let _ = trie.remove(key).unwrap();
                    let _ = state.remove(key);
                } else {
                    let value = vec![(seed >> 24) as u8; [1, 32, 33, 64][(seed as usize >> 8) % 4]];
                    let _ = trie.insert(key, &value).unwrap();
                    let _ = state.insert(key.clone(), value);
                }
            }
        }
        let next = merkle_from_trie(&db, &root, &state.keys().cloned().collect::<Vec<_>>());
        assert_eq!(next.root(), root, "SDK root after step {step}");
        assert_eq!(next.changes(&next).unwrap(), Vec::new());
        let derived = parent.apply(parent.changes(&next).unwrap(), |key, _| key.len() * 2).unwrap();
        assert_eq!(derived, next, "derived after step {step}");
        assert_eq!(derived.root(), root, "derived root after step {step}");
        parent = next;
    }
    assert_ne!(root, EMPTY_TRIE_ROOT);
}

#[test]
fn warmed_nonroot_boundaries_materialize_at_sdk_prefixes() {
    let keys = [[0x10; 32], [0x20; 32]];
    let mut sdk = PrefixedMemoryDB::<BlakeTwo256>::default();
    let mut root = H256::default();
    {
        let mut trie = TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut sdk, &mut root).build();
        for key in &keys {
            let _ = trie.insert(key, &[7]).unwrap();
        }
    }
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&sdk, &root).build();
    let mut rows = Vec::new();
    let mut expected = Vec::new();
    for key in keys {
        let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
        nodes.prefix(&key).unwrap();
        let (prefix, hash, node) = nodes.next().unwrap().unwrap();
        let hash = hash.expect("SDK boundary is hashed");
        assert!(!prefix.is_empty());
        assert_ne!(hash, root);
        assert!(node.data().len() >= 32);
        rows.push(Row {
            entry: Entry::of(&key).into_owned(),
            value: StorageBytes::inline(node.data().to_vec()),
        });
        expected.push((prefix, hash, node.data().to_vec()));
    }
    let values = MerkleValues::new(rows).unwrap();
    assert_eq!(values.root(), root);
    let mut actual = PrefixedMemoryDB::<BlakeTwo256>::default();
    assert_eq!(values.materialize(&mut actual), root);
    for (prefix, hash, bytes) in expected {
        assert_eq!(
            hash_db::HashDB::get(&actual, &hash, prefix.as_prefix()),
            Some(bytes),
            "warmed non-root boundary must be inserted at its SDK prefix"
        );
    }
}
