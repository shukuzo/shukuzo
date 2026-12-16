//! Received Merkle rows and their encoding beside codec and trie-db operations.
//! Adjacent-key depths vary shared prefix length independently of inventory size.

use core::hint;
use std::sync::Arc;

use parity_scale_codec::{DecodeAll as _, Encode as _};
use shukuzo_core::merkle::{Element, Entry, Key, MerkleValues, Row, StorageBytes};
use sp_runtime::traits::BlakeTwo256;
use sp_trie::NodeCodec;
use trie_db::node::{Node, OwnedNode, Value};
use trie_db::{NibbleSlice, NodeCodec as _};

type Stored = (Key<Box<[u8]>>, bool, Vec<u8>);

const WORK: usize = 1024;

pub(crate) fn run() {
    for (short, kind) in [(true, "short"), (false, "prefix")] {
        for bytes in [8, 64, 4096] {
            for count in [1, 16, 256] {
                let keys = keys(count, 0);
                let depths =
                    shukuzo_core::merkle::descendant_depths(keys.iter().map(Vec::as_slice));
                let mut rows: Vec<Row> = keys
                    .iter()
                    .zip(depths)
                    .map(|(key, depth)| {
                        let value = vec![key[31]; bytes];
                        if short {
                            Row {
                                entry: Entry::of(&key[24..]).into_owned(),
                                value: StorageBytes::inline(value),
                            }
                        } else {
                            let partial = NibbleSlice::new_offset(key, depth);
                            let node = NodeCodec::<BlakeTwo256>::leaf_node(
                                partial.right_iter(),
                                partial.len(),
                                Value::Inline(&value),
                            );
                            Row {
                                entry: Entry::of(key).into_owned(),
                                value: StorageBytes::inline(node),
                            }
                        }
                    })
                    .collect();
                rows.sort_unstable_by(|left, right| left.entry.bytes().cmp(right.entry.bytes()));
                measure(kind, bytes, &rows);
            }
        }
    }
    for shared in [0, 8, 28, 31] {
        for count in [1, 16, 256] {
            let keys = keys(count, shared);
            let keys: Vec<_> = keys.iter().map(Vec::as_slice).collect();
            let ours =
                || shukuzo_core::merkle::descendant_depths(hint::black_box(&keys).iter().copied());
            let sdk = || depths(hint::black_box(&keys));
            assert_eq!(ours(), sdk());
            let name = format!("{count} merkle entries sharing {shared} key bytes");
            let iterations = (WORK / count) as u32;
            shukuzo_test_utils::bench::bench(&format!("derive depths of {name}"), iterations, ours);
            shukuzo_test_utils::bench::bench(
                &format!("derive depths of {name} with trie-db nibbles"),
                iterations,
                sdk,
            );
        }
    }
}

fn measure(kind: &str, bytes: usize, rows: &[Row]) {
    let count = rows.len();
    let inventory = MerkleValues::try_new(rows.to_vec()).unwrap();
    let encoded = inventory.encode();
    assert_eq!(MerkleValues::decode(&encoded).unwrap(), inventory);
    let stored: Vec<_> = inventory
        .elements()
        .iter()
        .map(|element| {
            let StorageBytes { hashed, bytes: value } = element.value();
            (Entry::of(element.key()), hashed, value)
        })
        .collect();
    let encode = || stored.encode();
    assert_eq!(encode(), encoded);
    let decode = || Vec::<Stored>::decode_all(&mut encoded.as_slice()).unwrap();
    let construct = || {
        MerkleValues::try_new(
            decode()
                .into_iter()
                .map(|(entry, hashed, value)| Row {
                    entry,
                    value: StorageBytes { hashed, bytes: value },
                })
                .collect(),
        )
        .unwrap()
    };
    assert_eq!(construct(), inventory);
    let name = format!("{count} {kind} merkle values of {bytes} value bytes");
    let iterations = (WORK / count) as u32;
    shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, || inventory.encode());
    shukuzo_test_utils::bench::bench(
        &format!("encode {name} with parity-scale-codec"),
        iterations,
        encode,
    );
    shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, || {
        MerkleValues::decode(&encoded).unwrap()
    });
    shukuzo_test_utils::bench::bench(
        &format!("decode {name} with parity-scale-codec and construction"),
        iterations,
        construct,
    );
    shukuzo_test_utils::bench::bench(
        &format!("read tagged rows of {name} with parity-scale-codec"),
        iterations,
        decode,
    );

    for (order, rows) in
        [("ordered", rows.to_vec()), ("reversed", rows.iter().rev().cloned().collect())]
    {
        assert_eq!(MerkleValues::try_new(rows.clone()).unwrap(), inventory);
        let (elements, derived) = native(rows.clone());
        assert_eq!(inventory.elements(), elements);
        assert_eq!((0..count).map(|index| inventory.depth(index)).collect::<Vec<_>>(), derived);
        let mut batches = vec![rows.clone(); iterations as usize + 1];
        shukuzo_test_utils::bench::bench(
            &format!("construct {name} from {order} rows"),
            iterations,
            || MerkleValues::try_new(batches.pop().unwrap()).unwrap(),
        );
        let mut batches = vec![rows.clone(); iterations as usize + 1];
        shukuzo_test_utils::bench::bench(
            &format!("validate and order {name} from {order} rows with trie-db"),
            iterations,
            || native(batches.pop().unwrap()),
        );
    }
}

fn keys(count: usize, shared: usize) -> Vec<Vec<u8>> {
    let mut keys: Vec<_> = (0..count)
        .map(|index| {
            let mut key = sp_crypto_hashing::blake2_256(&index.to_le_bytes()).to_vec();
            key[..shared].fill(0x70);
            key[31] = index as u8;
            key
        })
        .collect();
    keys.sort_unstable();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    keys
}

fn depths(keys: &[&[u8]]) -> Vec<usize> {
    keys.iter()
        .enumerate()
        .map(|(index, key)| {
            let key = NibbleSlice::new(key);
            let before = index.checked_sub(1).map(|index| keys[index]);
            let after = keys.get(index + 1).copied();
            [before, after]
                .into_iter()
                .flatten()
                .map(|other| 1 + key.common_prefix(&NibbleSlice::new(other)))
                .fold(0, usize::max)
        })
        .collect()
}

fn native(rows: Vec<Row>) -> (Vec<Element>, Vec<usize>) {
    let mut elements: Vec<_> = rows
        .into_iter()
        .map(|Row { entry, value: StorageBytes { hashed, bytes: value } }| match entry {
            Key::Short(key) => {
                assert!(
                    key.len() < 32
                        && !key.starts_with(
                            sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX
                        )
                );
                assert!(!hashed || value.len() == 32);
                Element::Short { key: key.into(), hashed, value: value.into() }
            }
            Key::Prefix(id) => {
                assert!(
                    !id.starts_with(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                );
                assert!(!hashed);
                let node =
                    OwnedNode::new::<NodeCodec<BlakeTwo256>>(value.into_boxed_slice().into_vec())
                        .unwrap();
                let Node::Leaf(partial, value) = node.node() else {
                    panic!("generated boundary is a leaf")
                };
                assert_eq!(
                    NodeCodec::<BlakeTwo256>::leaf_node(partial.right_iter(), partial.len(), value),
                    node.data()
                );
                Element::Prefix { id, node: Arc::new(node) }
            }
            Key::ChildRoots => unreachable!("short and ordinary prefix rows"),
        })
        .collect();
    elements.sort_unstable_by(|left, right| left.key().cmp(right.key()));
    assert!(elements.windows(2).all(|pair| pair[0].key() < pair[1].key()));
    let keys: Vec<_> = elements.iter().map(Element::key).collect();
    let depths = depths(&keys);
    for (element, &depth) in elements.iter().zip(&depths) {
        if let Element::Prefix { node, id: _ } = element {
            let Node::Leaf(partial, _) = node.node() else {
                panic!("generated boundary is a leaf")
            };
            assert!(partial.starts_with(&NibbleSlice::new_offset(element.key(), depth)));
        }
    }
    (elements, depths)
}
