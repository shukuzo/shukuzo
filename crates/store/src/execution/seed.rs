use core::ops::Bound;
use std::collections::BTreeMap;

use hash_db::{AsHashDB, HashDB, Prefix};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::{
    ChildInfo, StateVersion, Storage, well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX,
};
use sp_trie::{KeySpacedDBMut, LayoutV0, LayoutV1};
use trie_db::{TrieBuilder, TrieConfiguration as _};

use crate::StoreError;
use crate::execution::{scratch, trie};
use crate::nodes::stored;

/// Builds a completed reception's nodes from its rows, then writes the scratch seed and derives
/// the inventory in one walk of them. A child trie whose rebuilt root differs from the main row
/// naming it, or a main root that differs from the header's, refuses the state as
/// `InvalidStateRoot`; a local read or write failure is reported as itself.
pub(crate) fn position(
    completed: &crate::execution::Completed,
    seeding: &scratch::Seeding,
) -> Result<trie::Inventory, StoreError> {
    let mut nodes = Builder::new(seeding);
    let built = build(completed, &mut nodes);
    let root = match nodes.finish().and(built) {
        Ok(root) => root,
        Err(error) if error.kind() == crate::ErrorKind::Source => {
            return Err(StoreError::from(sp_blockchain::Error::InvalidStateRoot));
        }
        Err(error) => return Err(error),
    };
    if root != completed.header().state_root {
        return Err(StoreError::from(sp_blockchain::Error::InvalidStateRoot));
    }
    seeding.inventory(&root)
}

/// Each child trie, then the main trie, built into `nodes` from the rows in their received form.
fn build(
    completed: &crate::execution::Completed,
    nodes: &mut Builder<'_>,
) -> Result<H256, StoreError> {
    let unbounded = Bound::Unbounded;
    let prefix = DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    for row in completed.trie(None, &Bound::Included(prefix))? {
        let stored::StoredRow { key, value } = row?;
        let Some(storage) = key.strip_prefix(prefix) else { break };
        let child = ChildInfo::new_default(storage);
        let mut spaced = KeySpacedDBMut::new(&mut *nodes, child.keyspace());
        let mut builder = TrieBuilder::<LayoutV1<BlakeTwo256>, _>::new(&mut spaced);
        let rows = completed.trie(Some(&child), &unbounded)?;
        let root = stored::build(rows, &mut builder)?;
        if root.as_bytes() != value.bytes.as_slice() {
            return Err(StoreError::ChildRootMismatch);
        }
    }
    let mut builder = TrieBuilder::<LayoutV1<BlakeTwo256>, _>::new(nodes);
    let rows = completed.trie(None, &unbounded)?;
    stored::build(rows, &mut builder)
}

/// Streams the sorted genesis maps through the SDK builder, with the child roots merged into top.
pub(crate) fn genesis(
    storage: &Storage,
    version: StateVersion,
    seeding: &scratch::Seeding,
) -> Result<H256, StoreError> {
    let mut nodes = Builder::new(seeding);
    let mut children = BTreeMap::new();
    #[expect(
        clippy::iter_over_hash_type,
        reason = "the SDK owns the child map and each child's root is keyed before the parent is built in key order"
    )]
    for child in storage.children_default.values() {
        let mut spaced = KeySpacedDBMut::new(&mut nodes, child.child_info.keyspace());
        let root = build_version(&mut spaced, child.data.iter(), version);
        let root = if child.data.is_empty() { None } else { Some(root) };
        let _ = children.insert(child.child_info.prefixed_storage_key().into_inner(), root);
    }
    let mut top = storage.top.iter().peekable();
    let mut children = children.iter().peekable();
    let rows = core::iter::from_fn(|| {
        loop {
            if let Some((top_key, _)) = top.peek()
                && children.peek().is_none_or(|(child, _)| top_key < child)
            {
                return top.next().map(|(key, value)| (key.as_slice(), value.as_slice()));
            }
            let (key, root) = children.next()?;
            if top.peek().is_some_and(|(top, _)| top == &key) {
                let _ = top.next();
            }
            if let Some(root) = root {
                return Some((key.as_slice(), root.as_bytes()));
            }
        }
    });
    let root = build_version(&mut nodes, rows, version);
    nodes.finish()?;
    Ok(root)
}

fn build_version<K: AsRef<[u8]> + Ord, V: AsRef<[u8]>>(
    nodes: &mut impl HashDB<BlakeTwo256, Vec<u8>>,
    rows: impl IntoIterator<Item = (K, V)>,
    version: StateVersion,
) -> H256 {
    match version {
        StateVersion::V0 => LayoutV0::<BlakeTwo256>::trie_build(nodes, rows),
        StateVersion::V1 => LayoutV1::<BlakeTwo256>::trie_build(nodes, rows),
    }
}

/// The SDK's streaming builder only inserts nodes. Its infallible callback carries a first
/// write failure to the caller before any root can be accepted.
struct Builder<'db> {
    batch: scratch::Batch<'db>,
    error: Option<StoreError>,
}

impl<'db> Builder<'db> {
    fn new(seeding: &'db scratch::Seeding) -> Self {
        Self { batch: seeding.builder(), error: None }
    }

    fn finish(mut self) -> Result<(), StoreError> {
        match self.error {
            Some(error) => Err(error),
            None => self.batch.flush(),
        }
    }

    fn position(&mut self, key: &H256, prefix: &Prefix<'_>, bytes: &[u8]) {
        if self.error.is_none() && bytes != [0] {
            self.error =
                self.batch.push(sp_trie::prefixed_key::<BlakeTwo256>(key, *prefix), bytes).err();
        }
    }
}

impl AsHashDB<BlakeTwo256, Vec<u8>> for Builder<'_> {
    fn as_hash_db(&self) -> &dyn HashDB<BlakeTwo256, Vec<u8>> {
        self
    }

    fn as_hash_db_mut(&mut self) -> &mut dyn HashDB<BlakeTwo256, Vec<u8>> {
        self
    }
}

impl HashDB<BlakeTwo256, Vec<u8>> for Builder<'_> {
    fn get(&self, _: &H256, _: Prefix<'_>) -> Option<Vec<u8>> {
        // reason: TrieBuilder only calls insert.
        unreachable!("trie seed is insert-only")
    }

    fn contains(&self, _: &H256, _: Prefix<'_>) -> bool {
        // reason: TrieBuilder only calls insert.
        unreachable!("trie seed is insert-only")
    }

    fn insert(&mut self, prefix: Prefix<'_>, value: &[u8]) -> H256 {
        let hash = <BlakeTwo256 as hash_db::Hasher>::hash(value);
        self.position(&hash, &prefix, value);
        hash
    }

    fn emplace(&mut self, key: H256, prefix: Prefix<'_>, value: Vec<u8>) {
        self.position(&key, &prefix, &value);
    }

    fn remove(&mut self, _: &H256, _: Prefix<'_>) {
        // reason: TrieBuilder only calls insert.
        unreachable!("trie seed is insert-only")
    }
}

#[cfg(test)]
mod tests;
