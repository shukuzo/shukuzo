use hash_db::{AsHashDB, HashDB, Prefix};
use parking_lot::Mutex;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::NodeCodec;
use trie_db::NodeCodec as _;

use crate::StoreError;

mod batch;

type Codec = NodeCodec<BlakeTwo256>;

pub(crate) type Values = Vec<Option<trie_db::triedbmut::Value<sp_trie::LayoutV1<BlakeTwo256>>>>;

pub(crate) struct Delta<F, K: sp_trie::KeyFunction<BlakeTwo256>, S> {
    read: F,
    /// The delta's first refusal of a read.
    refused: Mutex<Option<StoreError>>,
    /// A key's count is the positions holding it less those its parent held, over the tries one
    /// delta writes, so it stays far inside `i32`. A prefixed key has one position per trie, and
    /// sharing it among 2^31 tries takes 2^61 bytes of child keyspaces nested in one another. A
    /// hash key's positions are disjoint subtrees, each with one of the rows rebuilt in memory.
    nodes: sp_trie::GenericMemoryDB<BlakeTwo256, K, S>,
}

impl<
    F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync,
    K: sp_trie::KeyFunction<BlakeTwo256> + Send + Sync,
    S: core::hash::BuildHasher + Default + Send + Sync,
> Delta<F, K, S>
where
    K::Key: Send + Sync,
{
    pub(crate) fn apply_child<L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = Codec>>(
        &mut self,
        child: &[u8],
        root: &H256,
        changes: &[(&[u8], Option<&[u8]>)],
    ) -> Result<H256, StoreError> {
        self.apply::<L, _>(child, root, changes, |_| {})
    }

    /// Old values come from the same SDK insert/remove that writes the native transaction.
    pub(crate) fn apply_captured<
        L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = Codec>,
    >(
        &mut self,
        namespace: &[u8],
        root: &H256,
        changes: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(H256, Values), StoreError> {
        let mut old = Vec::with_capacity(changes.len());
        let root = self.apply::<L, _>(namespace, root, changes, |value| old.push(value))?;
        Ok((root, old))
    }

    pub(crate) fn result<T>(
        &mut self,
        result: Result<T, Box<sp_trie::TrieError<sp_trie::LayoutV1<BlakeTwo256>>>>,
    ) -> Result<T, StoreError> {
        self.finish(
            result
                .map_err(|error| StoreError::from(shukuzo_core::merkle::MerkleError::from(error))),
        )
    }

    pub(crate) fn finish<T>(&mut self, result: Result<T, StoreError>) -> Result<T, StoreError> {
        match self.refused.get_mut().take() {
            Some(error) => Err(error),
            None => result,
        }
    }

    pub(crate) fn into_table(self) -> sp_trie::GenericMemoryDB<BlakeTwo256, K, S> {
        self.nodes
    }

    fn new(read: F, hasher: S) -> Self {
        Self {
            read,
            refused: Mutex::new(None),
            nodes: sp_trie::GenericMemoryDB::with_hasher(hasher),
        }
    }

    fn apply<
        L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = Codec>,
        G: FnMut(Option<trie_db::triedbmut::Value<sp_trie::LayoutV1<BlakeTwo256>>>),
    >(
        &mut self,
        namespace: &[u8],
        root: &H256,
        changes: &[(&[u8], Option<&[u8]>)],
        receive: G,
    ) -> Result<H256, StoreError> {
        let mut db = sp_trie::KeySpacedDBMut::new(self, namespace);
        let result = batch::apply(&mut db, root, changes, L::MAX_INLINE_VALUE, receive);
        self.finish(result)
    }
}

impl<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>
    Delta<F, sp_trie::HashKey<BlakeTwo256>, crate::SeedableRandomState>
{
    pub(crate) fn over(read: F, hasher: crate::SeedableRandomState) -> Self {
        Self::new(read, hasher)
    }
}

impl<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>
    Delta<F, sp_trie::PrefixedKey<BlakeTwo256>, sp_trie::RandomState>
{
    pub(crate) fn prefixed(read: F) -> Self {
        Self::new(read, sp_trie::RandomState::default())
    }

    /// A delta whose table starts as `nodes`, the records of an earlier delta over the same trie;
    /// its reads serve those records before the store.
    pub(crate) fn continuing(
        read: F,
        nodes: sp_state_machine::BackendTransaction<BlakeTwo256>,
    ) -> Self {
        Self { read, refused: Mutex::new(None), nodes }
    }
}

impl<
    F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync,
    K: sp_trie::KeyFunction<BlakeTwo256> + Send + Sync,
    S: core::hash::BuildHasher + Default + Send + Sync,
> AsHashDB<BlakeTwo256, Vec<u8>> for Delta<F, K, S>
where
    K::Key: Send + Sync,
{
    fn as_hash_db(&self) -> &dyn HashDB<BlakeTwo256, Vec<u8>> {
        self
    }
    fn as_hash_db_mut(&mut self) -> &mut dyn HashDB<BlakeTwo256, Vec<u8>> {
        self
    }
}

impl<
    F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync,
    K: sp_trie::KeyFunction<BlakeTwo256> + Send + Sync,
    S: core::hash::BuildHasher + Default + Send + Sync,
> HashDB<BlakeTwo256, Vec<u8>> for Delta<F, K, S>
where
    K::Key: Send + Sync,
{
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Option<Vec<u8>> {
        if let Some((node, count)) = self.nodes.raw(key, prefix)
            && count > 0_i32
        {
            return Some(node.clone());
        }
        let mut refused = self.refused.lock();
        if refused.is_some() {
            return None;
        }
        match (self.read)(key, prefix) {
            Ok(node) => node,
            Err(error) => {
                *refused = Some(error);
                None
            }
        }
    }

    fn contains(&self, key: &H256, prefix: Prefix<'_>) -> bool {
        self.nodes.contains(key, prefix) || self.get(key, prefix).is_some()
    }

    fn insert(&mut self, prefix: Prefix<'_>, value: &[u8]) -> H256 {
        if value == Codec::empty_node() {
            return shukuzo_core::merkle::EMPTY_TRIE_ROOT;
        }
        let hash = BlakeTwo256::hash(value);
        if self.refused.get_mut().is_none() {
            self.nodes.emplace(hash, prefix, Vec::from(value));
        }
        hash
    }

    fn emplace(&mut self, key: H256, prefix: Prefix<'_>, value: Vec<u8>) {
        if value != Codec::empty_node() && self.refused.get_mut().is_none() {
            self.nodes.emplace(key, prefix, value);
        }
    }

    fn remove(&mut self, key: &H256, prefix: Prefix<'_>) {
        if self.refused.get_mut().is_some() {
            return;
        }
        self.nodes.remove(key, prefix);
    }
}

#[cfg(test)]
mod tests;
