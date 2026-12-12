use core::assert_matches;
use core::cell::RefCell;

use hash_db::{HashDB, HashDBRef, Prefix};
use shukuzo_core::merkle::StorageBytes;
use shukuzo_core::merkle::testing::RawRow;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::ChildInfo;
use sp_trie::{LayoutV1, MemoryDB};
use trie_db::NodeCodec as _;

type Request = (H256, Vec<u8>, Option<u8>);

struct Requests {
    nodes: MemoryDB<BlakeTwo256>,
    values: RefCell<Vec<Request>>,
}

impl HashDBRef<BlakeTwo256, Vec<u8>> for Requests {
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Option<Vec<u8>> {
        self.values.borrow_mut().push((*key, prefix.0.to_vec(), prefix.1));
        HashDB::get(&self.nodes, key, prefix)
    }

    fn contains(&self, key: &H256, prefix: Prefix<'_>) -> bool {
        self.get(key, prefix).is_some()
    }
}

#[test]
fn child_keyspace_prefix_is_ambiguous() {
    let child = ChildInfo::new_default(&[1; 32]);
    let child_key = [2; 32];
    let top_key = [child.keyspace(), &child_key].concat();
    let top_value = vec![3; 64];
    let child_value = vec![4; 64];
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let child_root = shukuzo_core::merkle::testing::rebuild(
        &mut nodes,
        &[RawRow { key: child_key.to_vec(), value: StorageBytes::hashed(child_value.clone()) }],
    )
    .unwrap();
    let child_nodes = nodes.clone();
    let mut top_rows = vec![
        RawRow { key: top_key.clone(), value: StorageBytes::hashed(top_value.clone()) },
        RawRow {
            key: child.prefixed_storage_key().to_vec(),
            value: StorageBytes::inline(child_root.as_bytes().to_vec()),
        },
    ];
    top_rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let top_root = shukuzo_core::merkle::testing::rebuild(&mut nodes, &top_rows).unwrap();
    let requests = Requests { nodes, values: RefCell::new(Vec::new()) };
    assert_eq!(
        sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
            &requests, &top_root, &top_key, None, None,
        )
        .unwrap(),
        Some(top_value.clone())
    );
    let top = requests.values.take();
    assert_eq!(
        sp_trie::read_child_trie_value::<LayoutV1<BlakeTwo256>, _>(
            child.keyspace(),
            &requests,
            &child_root,
            &child_key,
            None,
            None,
        )
        .unwrap(),
        Some(child_value.clone())
    );
    let child_requests = requests.values.take();
    let top_hash = BlakeTwo256::hash(&top_value);
    let child_hash = BlakeTwo256::hash(&child_value);
    let top_request = top.iter().find(|request| request.0 == top_hash).unwrap();
    let child_request = child_requests.iter().find(|request| request.0 == child_hash).unwrap();
    assert_ne!(top_hash, child_hash);
    assert_eq!(top_request.1, child_request.1);
    assert_eq!(top_request.2, child_request.2);
    assert_eq!(top_request.1, top_key);
    assert!(top_request.1.starts_with(child.keyspace()));
    assert_eq!(HashDB::get(&child_nodes, &top_hash, (&top_request.1, top_request.2)), None);
}

#[test]
fn merkle_materializes_top_nodes() {
    let rows = vec![
        RawRow { key: b"a".to_vec(), value: StorageBytes::inline(vec![1; 64]) },
        RawRow { key: b"b".to_vec(), value: StorageBytes::hashed(vec![2; 64]) },
    ];
    let mut expected = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::testing::rebuild(&mut expected, &rows).unwrap();
    let merkle = shukuzo_core::merkle::MerkleValues::new(vec![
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

#[test]
fn short_key_can_be_branch_value() {
    let rows = vec![
        RawRow { key: b"a".to_vec(), value: StorageBytes::hashed(vec![1; 64]) },
        RawRow { key: vec![b'a'; 40], value: StorageBytes::hashed(vec![2; 64]) },
    ];
    let mut nodes = MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::testing::rebuild(&mut nodes, &rows).unwrap();
    let encoded = HashDB::get(&nodes, &root, hash_db::EMPTY_PREFIX).unwrap();
    assert!(matches!(
        sp_trie::NodeCodec::<BlakeTwo256>::decode(&encoded).unwrap(),
        trie_db::node::Node::NibbledBranch(_, _, Some(_))
    ));
    for RawRow { key, value: StorageBytes { hashed: _, bytes: value } } in rows {
        assert_eq!(
            sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(&nodes, &root, &key, None, None)
                .unwrap(),
            Some(value)
        );
    }
}
