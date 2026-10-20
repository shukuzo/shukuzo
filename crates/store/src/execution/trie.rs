use std::borrow::Cow;
use std::collections::BTreeMap;

use hash_db::{HashDBRef, Prefix};
use shukuzo_core::merkle::{self, Key, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend;
use sp_state_machine::{Backend, TrieBackendStorage};
use sp_storage::ChildInfo;
use sp_trie::{KeySpacedDB, LayoutV1, TrieDBBuilder};
use trie_db::TrieDBNodeIterator;
use trie_db::node::{Node, Value};

use crate::StoreError;
use crate::nodes::stored::StoredRow;

/// The node's own representation, including V0 values surviving a V1 upgrade.
pub(crate) fn rows<'input, B: Backend<BlakeTwo256> + AsTrieBackend<BlakeTwo256> + 'input>(
    state: &'input B,
    child: Option<ChildInfo>,
    prefix: &'input [u8],
) -> Result<impl Iterator<Item = Result<StoredRow, StoreError>>, StoreError> {
    let backend = state.as_trie_backend();
    let root = match &child {
        Some(child) => {
            let key = child.prefixed_storage_key();
            let Ok(stored) = state.storage(key.as_slice()) else {
                return Err(StoreError::ReadState);
            };
            match stored {
                Some(bytes) => child_root(&bytes)?,
                None => merkle::EMPTY_TRIE_ROOT,
            }
        }
        None => *backend.root(),
    };
    rows_in(backend.backend_storage(), child, prefix, &root)
}

/// Rows of the trie at `trie_root` in key order, read from `storage` without positioning.
pub(crate) fn rows_in<'input, S: TrieBackendStorage<BlakeTwo256>>(
    storage: &'input S,
    child: Option<ChildInfo>,
    prefix: &'input [u8],
    trie_root: &H256,
) -> Result<impl Iterator<Item = Result<StoredRow, StoreError>> + use<'input, S>, StoreError> {
    let root = *trie_root;
    let mut db = crate::nodes::delta::Delta::prefixed(move |hash: &H256, position: Prefix<'_>| {
        let Ok(found) = storage.get(hash, position) else { return Err(StoreError::ReadState) };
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
    let Some(value) = node_value(node, &mut path) else { return Ok(None) };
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

/// The value a trie node holds, with the node's own partial key appended to `path`.
pub(crate) fn node_value<'node>(
    node: Node<'node>,
    path: &mut trie_db::NibbleVec,
) -> Option<Value<'node>> {
    match node {
        Node::Leaf(partial, value) => {
            path.append_partial(partial.right());
            Some(value)
        }
        Node::NibbledBranch(partial, _, value) => {
            path.append_partial(partial.right());
            value
        }
        Node::Branch(_, value) => value,
        Node::Empty | Node::Extension(..) => None,
    }
}

/// The form a value takes in a row: inline bytes, or the reference to its own node.
fn reference(value: &Value<'_>) -> StorageBytes<Vec<u8>> {
    match *value {
        Value::Inline(bytes) => StorageBytes::inline(Vec::from(bytes)),
        Value::Node(hash) => StorageBytes::hashed(Vec::from(hash)),
    }
}

/// Uses a fallible node source with the SDK's read-only `HashDBRef` interface.
pub(crate) fn read<T>(
    node: impl Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError>,
    visit: impl FnOnce(&dyn HashDBRef<BlakeTwo256, Vec<u8>>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let source = NodeReader { node, error: parking_lot::Mutex::new(None) };
    let result = visit(&source);
    match source.error.into_inner() {
        Some(error) => Err(error),
        None => result,
    }
}

struct NodeReader<F> {
    node: F,
    error: parking_lot::Mutex<Option<StoreError>>,
}

impl<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError>>
    HashDBRef<BlakeTwo256, Vec<u8>> for NodeReader<F>
{
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Option<Vec<u8>> {
        match (self.node)(key, prefix) {
            Ok(bytes) => bytes,
            Err(error) => {
                let _ = self.error.lock().get_or_insert(error);
                None
            }
        }
    }

    fn contains(&self, key: &H256, prefix: Prefix<'_>) -> bool {
        self.get(key, prefix).is_some()
    }
}

/// A standalone suffix root at full entry depth, ready for `MerkleValues::apply`.
pub(crate) fn element(
    nodes: &dyn HashDBRef<BlakeTwo256, Vec<u8>>,
    root: &H256,
    entry: &Key<Box<[u8]>>,
) -> Result<Option<StorageBytes<Vec<u8>>>, StoreError> {
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(nodes, root).build();
    let mut iter = TrieDBNodeIterator::new(&trie).map_err(merkle::MerkleError::from)?;
    iter.prefix(entry.bytes()).map_err(merkle::MerkleError::from)?;
    let Some((mut path, _, node)) = iter.next().transpose().map_err(merkle::MerkleError::from)?
    else {
        return Ok(None);
    };
    if matches!(entry, Key::Short(_)) {
        let value = match node.node() {
            Node::Leaf(partial, value) | Node::NibbledBranch(partial, _, Some(value)) => {
                path.append_partial(partial.right());
                if path.as_prefix() != (entry.bytes(), None) {
                    return Ok(None);
                }
                value
            }
            Node::Empty
            | Node::Extension(..)
            | Node::Branch(..)
            | Node::NibbledBranch(_, _, None) => return Ok(None),
        };
        Ok(Some(reference(&value)))
    } else {
        let Some(trim) = (entry.bytes().len() * 2).checked_sub(path.len()) else {
            return Err(StoreError::MalformedTrie);
        };
        Ok(Some(StorageBytes::inline(merkle::reposition(node.data(), trim)?)))
    }
}

/// A trie's merkle values and number of rows under each entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Inventory {
    /// The trie's merkle values.
    pub merkle: MerkleValues,
    /// The rows under each entry.
    pub live: BTreeMap<merkle::Entry, u64>,
}

/// The same walk hands each physical node position, with its encoded bytes, to `position`.
pub(crate) fn inventory_with(
    nodes: &dyn HashDBRef<BlakeTwo256, Vec<u8>>,
    root: &H256,
    mut position: impl FnMut(&[u8], H256, Prefix<'_>, &[u8]) -> Result<(), StoreError>,
) -> Result<Inventory, StoreError> {
    let mut delta = Vec::new();
    let mut live = BTreeMap::<merkle::Entry, u64>::new();
    let mut roots: Vec<(Option<Box<[u8]>>, H256)> = vec![(None, *root)];
    while let Some((child, subroot)) = roots.pop() {
        let space = match &child {
            Some(child) => child.as_ref(),
            None => &[],
        };
        let db = KeySpacedDB::<_, BlakeTwo256>::new(nodes, space);
        let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&db, &subroot).build();
        if let Some(child) = &child {
            let _ = live.entry(merkle::Entry::Child(child.clone())).or_insert(0);
        }
        for item in TrieDBNodeIterator::new(&trie).map_err(merkle::MerkleError::from)? {
            let (mut path, hash, node) = item.map_err(merkle::MerkleError::from)?;
            if let Some(hash) = hash
                && !matches!(node.node(), Node::Empty)
            {
                position(space, hash, path.as_prefix(), node.data())?;
            }
            let start = path.len();
            let value = node_value(node.node(), &mut path);
            let (key, nibble) = path.as_prefix();
            let entry = merkle::Entry::of(key).into_owned();
            let depth = entry.bytes().len() * 2;
            let reaches_depth = start <= depth && path.len() >= depth;
            if child.is_none() && !matches!(entry, Key::Short(_)) && reaches_depth {
                delta.push((
                    entry.clone(),
                    Some(StorageBytes::inline(merkle::reposition(node.data(), depth - start)?)),
                ));
            }
            let Some(value) = value else { continue };
            if nibble.is_some() {
                return Err(StoreError::MalformedTrie);
            }
            if child.is_none() && matches!(entry, Key::Short(_)) {
                delta.push((entry.clone(), Some(reference(&value))));
            }
            let bytes = value_bytes(&db, &value, key)?;
            if let Value::Node(node_reference) = value
                && bytes.as_ref() != [0]
            {
                position(space, H256::from_slice(node_reference), (key, None), &bytes)?;
            }
            if child.is_none()
                && let Some(storage_key) =
                    key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                && !bytes.is_empty()
            {
                roots.push((Some(Box::<[u8]>::from(storage_key)), child_root(&bytes)?));
            }
            let entry = match &child {
                Some(child) => merkle::Entry::Child(child.clone()),
                None => merkle::Entry::Main(entry),
            };
            let count = live.entry(entry).or_insert(0);
            *count = count.checked_add(1).ok_or(StoreError::CountOverflow)?;
        }
    }
    delta.sort_unstable_by(|first, second| first.0.bytes().cmp(second.0.bytes()));
    let inventory = crate::state::successor(&MerkleValues::new(Vec::new())?, delta)?;
    Ok(Inventory { merkle: inventory, live })
}

/// The root a value names, refused unless it is 32 bytes.
pub(crate) fn child_root(bytes: &[u8]) -> Result<H256, StoreError> {
    let Ok(root) = <[u8; size_of::<H256>()]>::try_from(bytes) else {
        return Err(StoreError::InvalidChildRoot);
    };
    Ok(H256::from(root))
}

/// The bytes of a value, read from its own node when the trie stores it apart.
fn value_bytes<'value, D: HashDBRef<BlakeTwo256, Vec<u8>>>(
    db: &D,
    value: &Value<'value>,
    key: &[u8],
) -> Result<Cow<'value, [u8]>, StoreError> {
    match *value {
        Value::Inline(bytes) => Ok(Cow::Borrowed(bytes)),
        Value::Node(hash) => {
            let hash = H256::from_slice(hash);
            let Some(stored) = db.get(&hash, (key, None)) else {
                return Err(StoreError::MissingNode { hash });
            };
            Ok(Cow::Owned(stored))
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    thread_local! {
        #[expect(clippy::disallowed_types, reason = "a test counter that one thread reads and writes")]
        pub(crate) static OLD_VALUE_READS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    }

    /// One forest walk derives standalone main entries and live row counts.
    pub(crate) fn inventory(
        nodes: &sp_trie::PrefixedMemoryDB<BlakeTwo256>,
        root: H256,
    ) -> Result<Inventory, StoreError> {
        inventory_with(nodes, &root, |_, _, _, _| Ok(()))
    }
}
