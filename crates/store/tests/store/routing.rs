use core::assert_matches;

use hash_db::HashDB;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_core::merkle::testing::RawRow;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::{LayoutV1, MemoryDB};

#[test]
fn merkle_materializes_top_nodes() {
    let rows = vec![
        RawRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![1; 64]) },
        RawRow { key: b"b".to_vec(), value: StorageBytes::hashed(vec![2; 64]) },
    ];
    let mut expected = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::testing::rebuild(&mut expected, &rows).unwrap();
    let merkle = shukuzo_core::merkle::MerkleValues::try_new(vec![
        shukuzo_core::merkle::Row {
            entry: shukuzo_core::merkle::Entry::of(b"a").into_owned(),
            value: StorageBytes::inline(rows[0].value.bytes.clone()),
        },
        shukuzo_core::merkle::Row {
            entry: shukuzo_core::merkle::Entry::of(b"b").into_owned(),
            value: StorageBytes::hashed(
                BlakeTwo256::hash(&rows[1].value.bytes).as_bytes().to_vec(),
            ),
        },
    ])
    .unwrap();
    let mut actual = MemoryDB::<BlakeTwo256>::default();
    assert_eq!(merkle.materialize(&mut actual), root);
    assert_eq!(merkle.root(), root);
    assert_eq!(
        HashDB::get(&actual, &root, hash_db::EMPTY_PREFIX),
        HashDB::get(&expected, &root, hash_db::EMPTY_PREFIX)
    );
    assert_eq!(
        sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(&actual, &root, b"a", None, None)
            .unwrap(),
        Some(rows[0].value.bytes.clone())
    );
    let missing =
        sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(&actual, &root, b"b", None, None)
            .unwrap_err();
    assert_matches!(*missing, trie_db::TrieError::IncompleteDatabase(_));
    let _ = actual.insert(hash_db::EMPTY_PREFIX, &rows[1].value.bytes);
    assert_eq!(
        sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(&actual, &root, b"b", None, None)
            .unwrap(),
        Some(rows[1].value.bytes.clone())
    );
}
