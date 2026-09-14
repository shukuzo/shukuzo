use shukuzo_core::merkle::{Entry, Key, Row, StorageBytes};

pub(crate) fn merkle_from_trie(
    db: &sp_trie::MemoryDB<sp_core::Blake2Hasher>,
    root: &sp_core::H256,
    entries: &[Vec<u8>],
) -> shukuzo_core::merkle::MerkleValues {
    use sp_trie::{LayoutV1, TrieDBBuilder};
    use trie_db::TrieDBNodeIterator;
    use trie_db::node::{Node, Value};

    let trie = TrieDBBuilder::<LayoutV1<sp_core::Blake2Hasher>>::new(db, root).build();
    let mut rows = Vec::new();
    for key in entries {
        let entry = Entry::of(key).into_owned();
        let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
        nodes.prefix(key).unwrap();
        let (_, _, node) = nodes.next().unwrap().unwrap();
        let (hashed, value) = if matches!(entry, Key::Short(_)) {
            match node.node() {
                Node::Leaf(_, Value::Inline(value))
                | Node::NibbledBranch(_, _, Some(Value::Inline(value))) => (false, value.to_vec()),
                Node::Leaf(_, Value::Node(value))
                | Node::NibbledBranch(_, _, Some(Value::Node(value))) => (true, value.to_vec()),
                Node::Empty
                | Node::Extension(..)
                | Node::Branch(..)
                | Node::NibbledBranch(_, _, None) => {
                    panic!("a short entry's node holds its value")
                }
            }
        } else {
            (false, node.data().to_vec())
        };
        rows.push(Row { entry, value: StorageBytes { hashed, bytes: value } });
    }
    shukuzo_core::merkle::MerkleValues::new(rows).unwrap()
}

pub(crate) fn entry_key(key: &[u8]) -> Vec<u8> {
    Entry::of(key).bytes().to_vec()
}
