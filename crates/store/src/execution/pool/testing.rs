use hash_db::{HashDBRef, Prefix};
use shukuzo_core::merkle::{self, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::TrieBackendStorage;
use sp_storage::ChildInfo;
use sp_trie::{KeySpacedDB, LayoutV1, TrieDBBuilder};
use trie_db::TrieDBNodeIterator;
use trie_db::node::{Node, Value};

use crate::StoreError;
use crate::execution::trie;
use crate::nodes::stored::StoredRow;

/// Rows of the trie at `trie_root` in key order, read from `storage` without positioning.
pub(crate) fn rows_in<S: TrieBackendStorage<BlakeTwo256>>(
    storage: &S,
    child: Option<&ChildInfo>,
    trie_root: &H256,
) -> Result<Vec<StoredRow>, StoreError> {
    let mut db = crate::nodes::delta::Delta::prefixed(move |hash: &H256, position: Prefix<'_>| {
        let Ok(found) = storage.get(hash, position) else {
            return Err(StoreError::ReadState);
        };
        Ok(found)
    });
    let space = child.map_or(&[][..], ChildInfo::keyspace);
    let result = (|| {
        let source: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &db;
        let spaced = KeySpacedDB::<_, BlakeTwo256>::new(&source, space);
        let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&spaced, trie_root).build();
        let iter = TrieDBNodeIterator::new(&trie).map_err(merkle::MerkleError::from)?;
        let mut rows = Vec::new();
        for item in iter {
            let (path, _, node) = item.map_err(merkle::MerkleError::from)?;
            if let Some(row) = row(node.node(), path, &spaced)? {
                rows.push(row);
            }
        }
        Ok(rows)
    })();
    db.finish(result)
}

/// The row a trie node holds, if it holds a value.
fn row(
    node: Node<'_>,
    mut path: trie_db::NibbleVec,
    storage: &dyn HashDBRef<BlakeTwo256, Vec<u8>>,
) -> Result<Option<StoredRow>, StoreError> {
    let Some(value) = trie::node_value(node, &mut path) else { return Ok(None) };
    let (key, nibble) = path.as_prefix();
    if nibble.is_some() {
        return Err(StoreError::MalformedTrie);
    }
    let value = match value {
        Value::Inline(value) => StorageBytes::inline(Vec::from(value)),
        Value::Node(hash) => {
            let hash = H256::from_slice(hash);
            let Some(stored) = storage.get(&hash, (key, None)) else {
                return Err(StoreError::MissingNode { hash });
            };
            StorageBytes::hashed(stored)
        }
    };
    Ok(Some(StoredRow { key: Vec::from(key), value }))
}
