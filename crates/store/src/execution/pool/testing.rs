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
pub(crate) fn rows_in<'input, S: TrieBackendStorage<BlakeTwo256>>(
    storage: &'input S,
    child: Option<ChildInfo>,
    prefix: &'input [u8],
    trie_root: &H256,
) -> Result<impl Iterator<Item = Result<StoredRow, StoreError>> + use<'input, S>, StoreError> {
    let root = *trie_root;
    let mut db = crate::nodes::delta::Delta::prefixed(move |hash: &H256, position: Prefix<'_>| {
        let Ok(found) = storage.get(hash, position) else {
            return Err(StoreError::ReadState);
        };
        Ok(found)
    });
    let raw = {
        let space = match &child {
            Some(child) => child.keyspace(),
            None => &[],
        };
        let source: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &db;
        let spaced = KeySpacedDB::<_, BlakeTwo256>::new(&source, space);
        let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&spaced, &root).build();
        let mut iter = TrieDBNodeIterator::new(&trie).map_err(merkle::MerkleError::from)?;
        iter.prefix(prefix).map_err(merkle::MerkleError::from)?;
        iter.into_raw()
    };
    let mut raw = Some(raw);
    Ok(core::iter::from_fn(move || {
        // Bound: each step consumes one trie node or ends the walk.
        loop {
            let result = {
                let space = match &child {
                    Some(child) => child.keyspace(),
                    None => &[],
                };
                let source: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &db;
                let spaced = KeySpacedDB::<_, BlakeTwo256>::new(&source, space);
                let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&spaced, &root).build();
                let mut iter = TrieDBNodeIterator::from_raw(&trie, raw.take()?);
                let item = iter.next();
                raw = Some(iter.into_raw());
                item.map(|item| match item.map_err(merkle::MerkleError::from) {
                    Ok((path, _, node)) => row(node.node(), path, &spaced),
                    Err(error) => Err(StoreError::from(error)),
                })
            };
            match result {
                Some(result) => match db.finish(result) {
                    Ok(Some(row)) => return Some(Ok(row)),
                    Ok(None) => {}
                    Err(error) => {
                        raw = None;
                        return Some(Err(error));
                    }
                },
                None => {
                    raw = None;
                    return None;
                }
            }
        }
    }))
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
