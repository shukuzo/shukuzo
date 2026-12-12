use core::iter;
use std::io::Write as _;

use crate::StoreError;
use crate::nodes::read::{self, Read};
use crate::nodes::stored::StoredRow;
use hash_db::EMPTY_PREFIX;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_core::merkle::testing::RawRow;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::MemoryDB;

#[test]
fn streaming_nodes_match_mixed_sdk_nodes_and_positioned_roots() {
    let cases = [
        Vec::new(),
        vec![RawRow { key: b"pa".to_vec(), value: StorageBytes::hashed(vec![7; 80]) }],
        vec![RawRow { key: b"pa".to_vec(), value: StorageBytes::inline(vec![7; 3]) }],
        vec![
            RawRow { key: b"p".to_vec(), value: StorageBytes::inline(vec![1; 64]) },
            RawRow { key: b"pa".to_vec(), value: StorageBytes::hashed(vec![2; 96]) },
            RawRow { key: b"paa".to_vec(), value: StorageBytes::inline(Vec::new()) },
            RawRow { key: b"pb".to_vec(), value: StorageBytes::inline(vec![3; 80]) },
            RawRow { key: b"pcx".to_vec(), value: StorageBytes::hashed(vec![4; 64]) },
        ],
    ];
    for rows in cases {
        let mut reference = MemoryDB::<BlakeTwo256>::default();
        let root = shukuzo_core::merkle::testing::rebuild(&mut reference, &rows).unwrap();
        let input =
            rows.iter().map(|RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
                Ok(StoredRow {
                    key: key.clone(),
                    value: StorageBytes { hashed: *hashed, bytes: value.clone() },
                })
            });
        let (actual, root_node) = read::rebuild(&root, 0, input, None).unwrap();
        let root_node = root_node.unwrap();
        assert_eq!(actual, root);
        assert_eq!(BlakeTwo256::hash(&root_node), root);
        drop(root_node);
        for hash in reference.keys().keys() {
            let (expected, count) = reference.raw(hash, EMPTY_PREFIX).unwrap();
            if count <= 0 {
                continue;
            }
            let input =
                rows.iter().map(|RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
                    Ok(StoredRow {
                        key: key.clone(),
                        value: StorageBytes { hashed: *hashed, bytes: value.clone() },
                    })
                });
            let actual = read::rebuild(hash, 0, input, None).unwrap().1.unwrap();
            assert_eq!(&actual, expected);
        }
        if !rows.is_empty() {
            let selected = rows.iter().filter(|row| row.key.starts_with(b"pa"));
            let selected = selected.cloned().collect::<Vec<_>>();
            if !selected.is_empty() {
                let mut reference = MemoryDB::<BlakeTwo256>::default();
                let root =
                    shukuzo_core::merkle::testing::rebuild(&mut reference, &selected).unwrap();
                let encoded = &reference.raw(&root, EMPTY_PREFIX).unwrap().0;
                let expected = shukuzo_core::merkle::reposition(encoded, 3).unwrap();
                let input = selected.iter().map(
                    |RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
                        Ok(StoredRow {
                            key: key.clone(),
                            value: StorageBytes { hashed: *hashed, bytes: value.clone() },
                        })
                    },
                );
                let actual = read::rebuild(&BlakeTwo256::hash(&expected), 3, input, None)
                    .unwrap()
                    .1
                    .unwrap();
                assert_eq!(actual, expected);
            }
        } else {
            let actual = read::rebuild(&root, 0, iter::empty(), None).unwrap().1.unwrap();
            assert_eq!(actual, &[0]);
        }
    }
    let row = StoredRow { key: b"pa".to_vec(), value: StorageBytes::inline(vec![7; 3]) };
    let error = read::rebuild(&H256::zero(), 5, iter::once(Ok(row)), None).err().unwrap();
    assert!(matches!(
        error,
        StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::DepthTooLarge)
    ));
}

#[test]
fn rebuilt_node_moves_into_cache() {
    use trie_db::NodeCodec as _;
    let encoded = super::Codec::empty_node();
    let expected = BlakeTwo256::hash(encoded);
    let cache = crate::nodes::SharedCache::new(64 << 20, crate::SeedableRandomState::fixed());
    let (root, found) = read::rebuild(&expected, 0, iter::empty(), Some(&cache)).unwrap();
    assert_eq!(root, expected);
    let found = found.unwrap();
    assert_eq!(found, encoded);
    assert_eq!(cache.get(&expected).unwrap(), encoded);
    assert_eq!(crate::nodes::tests::snapshot(&cache).1, encoded.len() as u64);
    drop(found);
}

/// Rebuilding caches the SDK's hashed nodes and values, excluding embedded nodes.
#[test]
fn rebuilt_nodes_cache_only_hashed_nodes() {
    let rows = [
        RawRow { key: b"k".to_vec(), value: StorageBytes::inline(vec![1]) },
        RawRow { key: b"ka".to_vec(), value: StorageBytes::inline(vec![2]) },
        RawRow { key: b"kb".to_vec(), value: StorageBytes::inline(vec![3]) },
        RawRow { key: b"kc".to_vec(), value: StorageBytes::hashed(vec![4; 40]) },
        RawRow { key: b"kd".to_vec(), value: StorageBytes::inline(vec![5; 40]) },
        RawRow { key: b"m".to_vec(), value: StorageBytes::hashed(vec![6; 33]) },
        RawRow { key: b"mz".to_vec(), value: StorageBytes::inline(vec![7; 2]) },
    ];
    let mut reference = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::testing::rebuild(&mut reference, &rows).unwrap();
    let cache = crate::nodes::SharedCache::new(64 << 20, crate::SeedableRandomState::fixed());
    let input = rows.iter().map(|RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
        Ok(StoredRow {
            key: key.clone(),
            value: StorageBytes { hashed: *hashed, bytes: value.clone() },
        })
    });
    let (actual, _) = read::rebuild(&H256::zero(), 0, input, Some(&cache)).unwrap();
    assert_eq!(actual, root);
    let cached = crate::nodes::tests::snapshot(&cache).0.keys();
    let expected = reference.keys();
    assert_eq!(
        cached.keys().collect::<std::collections::BTreeSet<_>>(),
        expected.iter().filter(|(_, count)| **count > 0).map(|(hash, _)| hash).collect(),
        "cached nodes"
    );
}

#[test]
fn streaming_rebuild_returns_the_first_row_error() {
    let input = [
        Ok(StoredRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![1; 32]) }),
        Err(StoreError::MalformedPage),
    ];
    assert!(matches!(
        read::rebuild(&H256::zero(), 0, input.into_iter(), None),
        Err(StoreError::MalformedPage)
    ));
}

#[test]
fn streaming_single_long_key_rebuilds_its_leaf() {
    let key = vec![7; 64 << 10];
    let value = vec![9; 64];
    let mut reference = MemoryDB::<BlakeTwo256>::default();
    let expected = shukuzo_core::merkle::testing::rebuild(
        &mut reference,
        &[RawRow { key: key.clone(), value: StorageBytes::hashed(value.clone()) }],
    )
    .unwrap();
    let rows = iter::once(Ok(StoredRow { key, value: StorageBytes::hashed(value) }));
    let (actual, found) = read::rebuild(&H256::zero(), 0, rows, None)
        .expect("a single long native key does not allocate a full depth stack");
    assert_eq!(actual, expected);
    assert!(found.is_none());
}

#[test]
fn streaming_branch_value_chain_rebuilds() {
    let rows = (1..=64)
        .map(|length| RawRow {
            key: vec![7; length],
            value: StorageBytes { hashed: length % 2 == 0, bytes: vec![length as u8; 128] },
        })
        .collect::<Vec<_>>();
    let mut reference = MemoryDB::<BlakeTwo256>::default();
    let expected = shukuzo_core::merkle::testing::rebuild(&mut reference, &rows).unwrap();
    let input =
        rows.into_iter().map(|RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
            Ok(StoredRow { key, value: StorageBytes { hashed, bytes: value } })
        });
    let (actual, found) = read::rebuild(&H256::zero(), 0, input, None).unwrap();
    assert_eq!(actual, expected);
    assert!(found.is_none());
}

#[test]
fn rebuilt_value_reaches_each_consumer() {
    use crate::nodes::SharedCache;

    let value = vec![7; 1024];
    let expected = BlakeTwo256::hash(&value);
    for cached in [false, true] {
        for requested in [false, true] {
            let cache = SharedCache::new(1 << 20, crate::SeedableRandomState::fixed());
            assert!(cache.get(&expected).is_none());
            let mut read = Read {
                output: if requested { expected } else { H256::zero() },
                cache: if cached { Some(&cache) } else { None },
                depth: 0,
                found: None,
            };
            let bytes = value.clone();
            let (hash, copies) = crate::tests::allocations_of(value.len(), || read.keep(bytes));
            writeln!(
                std::io::stdout().lock(),
                "rebuilt_value cached={cached} requested={requested} payload_allocations={copies}"
            )
            .unwrap();
            assert_eq!(copies, usize::from(cached && requested));
            assert_eq!(hash, expected);
            assert_eq!(read.found.as_ref(), requested.then_some(&value));
            assert_eq!(cache.get(&expected).as_ref(), cached.then_some(&value));
        }
    }
}
