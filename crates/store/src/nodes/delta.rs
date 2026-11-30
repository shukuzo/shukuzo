use hash_db::{AsHashDB, HashDB, Prefix};
use parking_lot::Mutex;
use shukuzo_core::merkle::EMPTY_TRIE_ROOT;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_trie::NodeCodec;
use trie_db::{NodeCodec as _, TrieMut as _};

use crate::StoreError;

type Codec = NodeCodec<BlakeTwo256>;

pub(crate) type Values = Vec<Option<trie_db::triedbmut::Value<sp_trie::LayoutV1<BlakeTwo256>>>>;

/// A delta's first refusal of a read or a write, and whether a panic began in the store's code
/// that the trie calls back since the last write.
struct Working {
    refused: Option<StoreError>,
    unwound: bool,
}

pub(crate) struct Delta<F, K: sp_trie::KeyFunction<BlakeTwo256>, S> {
    read: F,
    working: Mutex<Working>,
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
    fn new(read: F, hasher: S) -> Self {
        Self {
            read,
            working: Mutex::new(Working { refused: None, unwound: false }),
            nodes: sp_trie::GenericMemoryDB::with_hasher(hasher),
        }
    }

    pub(crate) fn into_table(self) -> sp_trie::GenericMemoryDB<BlakeTwo256, K, S> {
        self.nodes
    }

    pub(crate) fn apply_child<L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = Codec>>(
        &mut self,
        child: &[u8],
        root: &H256,
        changes: &[(&[u8], Option<&[u8]>)],
    ) -> Result<H256, StoreError> {
        self.apply::<L>(child, *root, changes, |_| {})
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
        let mut old: Values = Vec::with_capacity(changes.len());
        let root = self.apply::<L>(namespace, *root, changes, |value| {
            use trie_db::triedbmut::Value;
            // reason: both layouts use BlakeTwo256; Value's owned fields are unchanged.
            old.push(value.map(|value| match value {
                Value::Inline(bytes) => Value::Inline(bytes),
                Value::Node(hash) => Value::Node(hash),
                Value::NewNode(hash, bytes) => Value::NewNode(hash, bytes),
            }));
        })?;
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
        match self.working.get_mut().refused.take() {
            Some(error) => Err(error),
            None => result,
        }
    }

    /// Runs the store's code that the trie calls back. A panic that begins in it is the store's,
    /// so `apply` resumes it.
    #[expect(
        clippy::disallowed_methods,
        reason = "the panic passes through to the trie's caller after it is marked as the store's"
    )]
    fn own<R>(&mut self, body: impl FnOnce(&mut Self) -> R) -> R {
        match std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| body(self))) {
            Ok(value) => value,
            Err(payload) => {
                self.working.get_mut().unwound = true;
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// `own` for the reads, which hold the delta by reference.
    #[expect(
        clippy::disallowed_methods,
        reason = "the panic passes through to the trie's caller after it is marked as the store's"
    )]
    fn own_shared<R>(&self, body: impl FnOnce() -> R) -> R {
        match std::panic::catch_unwind(core::panic::AssertUnwindSafe(body)) {
            Ok(value) => value,
            Err(payload) => {
                self.working.lock().unwound = true;
                std::panic::resume_unwind(payload)
            }
        }
    }

    /// Applies one SDK trie update while distinguishing store callback panics from trie refusals.
    #[expect(
        clippy::disallowed_methods,
        reason = "the trie panic refuses its update and the store's own panics resume"
    )]
    fn apply<L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = Codec>>(
        &mut self,
        namespace: &[u8],
        mut root: H256,
        changes: &[(&[u8], Option<&[u8]>)],
        mut receive: impl FnMut(Option<trie_db::triedbmut::Value<L>>),
    ) -> Result<H256, StoreError> {
        // reason: trie-db 0.30 panics on an absent key removed at the slot of a branch with a
        // non-empty partial, a value and one child (`fix`, triedbmut.rs:1629). The SDK's trie
        // defines the chain, so its failure refuses the block.
        let written = {
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                let mut db = sp_trie::KeySpacedDBMut::new(self, namespace);
                let mut trie =
                    sp_trie::TrieDBMutBuilder::<L>::from_existing(&mut db, &mut root).build();
                for (key, value) in changes {
                    let old = match value {
                        Some(value) => trie.insert(key, value)?,
                        None => trie.remove(key)?,
                    };
                    receive(old);
                }
                Ok::<_, Box<sp_trie::TrieError<L>>>(())
            }))
        };
        let unwound = core::mem::take(&mut self.working.get_mut().unwound);
        let result = match written {
            Ok(Ok(())) => Ok(root),
            Ok(Err(error)) => Err(shukuzo_core::merkle::MerkleError::from(error).into()),
            Err(payload) if unwound => std::panic::resume_unwind(payload),
            Err(_) => Err(StoreError::UnsupportedChange),
        };
        self.finish(result)
    }

    /// Writes the node `value` at `hash`. A node live there keeps its bytes and takes one more
    /// reference.
    fn write(&mut self, hash: &H256, prefix: &Prefix<'_>, value: impl FnOnce() -> Vec<u8>) {
        if self.nodes.raw(hash, *prefix).is_some_and(|(_, count)| count == i32::MAX) {
            return self.refuse(StoreError::CountOverflow);
        }
        self.nodes.emplace(*hash, *prefix, value());
    }

    fn refuse(&mut self, error: StoreError) {
        let _ = self.working.get_mut().refused.get_or_insert(error);
    }
}

impl<F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync>
    Delta<F, sp_trie::HashKey<BlakeTwo256>, crate::SeedableRandomState>
{
    pub(crate) fn over(read: F, hasher: crate::SeedableRandomState) -> Self {
        Self::new(read, hasher)
    }

    /// The node the trie wrote at `hash` (`branches::held`).
    pub(crate) fn node(&self, hash: &H256) -> Option<Vec<u8>> {
        crate::nodes::branches::held(&self.nodes, hash).map(Vec::from)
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
        Self { read, working: Mutex::new(Working { refused: None, unwound: false }), nodes }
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
        self.own_shared(|| {
            let mut working = self.working.lock();
            if working.refused.is_some() {
                return None;
            }
            match (self.read)(key, prefix) {
                Ok(node) => node,
                Err(error) => {
                    working.refused = Some(error);
                    None
                }
            }
        })
    }

    fn contains(&self, key: &H256, prefix: Prefix<'_>) -> bool {
        self.nodes.contains(key, prefix) || self.get(key, prefix).is_some()
    }

    fn insert(&mut self, prefix: Prefix<'_>, value: &[u8]) -> H256 {
        self.own(|this| {
            if value == Codec::empty_node() {
                return EMPTY_TRIE_ROOT;
            }
            let hash = BlakeTwo256::hash(value);
            if this.working.get_mut().refused.is_none() {
                this.write(&hash, &prefix, || Vec::from(value));
            }
            hash
        })
    }

    fn emplace(&mut self, key: H256, prefix: Prefix<'_>, value: Vec<u8>) {
        self.own(|this| {
            if value != Codec::empty_node() && this.working.get_mut().refused.is_none() {
                this.write(&key, &prefix, || value);
            }
        });
    }

    fn remove(&mut self, key: &H256, prefix: Prefix<'_>) {
        self.own(|this| {
            if this.working.get_mut().refused.is_some() {
                return;
            }
            if this.nodes.raw(key, prefix).is_some_and(|(_, count)| count == i32::MIN) {
                return this.refuse(StoreError::CountOverflow);
            }
            this.nodes.remove(key, prefix);
        });
    }
}

#[cfg(test)]
mod tests;
