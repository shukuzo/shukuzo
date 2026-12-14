use core::iter;

use shukuzo_core::merkle::StorageBytes;
use shukuzo_core::merkle::testing::RawRow;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::MemoryDB;

use crate::StoreError;
use crate::nodes::read;
use crate::nodes::stored::StoredRow;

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
    let stored = |RawRow { key, value }| Ok(StoredRow { key, value });
    for rows in cases {
        let mut reference = MemoryDB::<BlakeTwo256>::default();
        let root = shukuzo_core::merkle::testing::rebuild(&mut reference, &rows).unwrap();
        let input = rows.iter().cloned().map(stored);
        let (actual, root_node) = read::rebuild(&root, 0, input, None).unwrap();
        let root_node = root_node.unwrap();
        assert_eq!(actual, root);
        assert_eq!(BlakeTwo256::hash(&root_node), root);
        drop(root_node);
        for hash in reference.keys().keys() {
            let (expected, count) = reference.raw(hash, hash_db::EMPTY_PREFIX).unwrap();
            if count <= 0 {
                continue;
            }
            let input = rows.iter().cloned().map(stored);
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
                let encoded = &reference.raw(&root, hash_db::EMPTY_PREFIX).unwrap().0;
                let expected = shukuzo_core::merkle::reposition(encoded, 3).unwrap();
                let input = selected.into_iter().map(stored);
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
    let error = read::rebuild(&sp_core::H256::zero(), 5, iter::once(Ok(row)), None).err().unwrap();
    assert!(matches!(
        error,
        StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::DepthTooLarge)
    ));
}

#[test]
fn streaming_rebuild_returns_the_first_row_error() {
    let input = [
        Ok(StoredRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![1; 32]) }),
        Err(StoreError::MalformedPage),
    ];
    assert!(matches!(
        read::rebuild(&sp_core::H256::zero(), 0, input.into_iter(), None),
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
    let (actual, found) = read::rebuild(&sp_core::H256::zero(), 0, rows, None)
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
    let input = rows.into_iter().map(|RawRow { key, value }| Ok(StoredRow { key, value }));
    let (actual, found) = read::rebuild(&sp_core::H256::zero(), 0, input, None).unwrap();
    assert_eq!(actual, expected);
    assert!(found.is_none());
}

#[test]
fn rebuilt_value_reaches_each_consumer() {
    let value = vec![7; 1024];
    let expected = BlakeTwo256::hash(&value);
    let root =
        BlakeTwo256::trie_root(vec![(b"k".to_vec(), value.clone())], sp_storage::StateVersion::V1);
    for cached in [false, true] {
        for requested in [false, true] {
            let cache =
                crate::nodes::SharedCache::new(1 << 20, crate::SeedableRandomState::fixed());
            let output = if requested { expected } else { sp_core::H256::zero() };
            let row = StoredRow { key: b"k".to_vec(), value: StorageBytes::hashed(value.clone()) };
            let ((actual, found), copies) = crate::tests::allocations_of(value.len(), || {
                read::rebuild(&output, 0, iter::once(Ok(row)), cached.then_some(&cache)).unwrap()
            });
            assert_eq!(copies, usize::from(cached && requested));
            assert_eq!(actual, root);
            assert_eq!(found.as_ref(), requested.then_some(&value));
            assert_eq!(cache.get(&expected).as_ref(), cached.then_some(&value));
        }
    }
}
