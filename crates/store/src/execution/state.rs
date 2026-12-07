//! The execution's ordinary SDK reads and its owned root-result handoff.
use std::sync::Arc;

use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::backend::AsTrieBackend;
use sp_state_machine::{
    Backend, BackendTransaction, DefaultError, IterArgs, StateMachineStats, StorageIterator,
    TrieBackend, TrieBackendBuilder, UsageInfo,
};
use sp_storage::{ChildInfo, StateVersion};
use substrate_prometheus_endpoint::prometheus::HistogramTimer;

use crate::StoreError;
use crate::execution::Nodes;
use crate::nodes::update::{Key, TrieUpdate};

/// Parent reads keep their node guard; the shared result holds owned output only.
pub struct ParentTrie {
    trie: TrieBackend<Nodes, BlakeTwo256>,
    computed: Option<Arc<crate::prepare::Results>>,
    /// The store whose effects take the trie's root requests.
    core: Arc<crate::store::Core>,
    _executing: Option<HistogramTimer>,
}

impl core::fmt::Debug for ParentTrie {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ParentTrie").field("root", self.trie.root()).finish_non_exhaustive()
    }
}
impl ParentTrie {
    pub(crate) fn new(
        nodes: Nodes,
        computed: Option<Arc<crate::prepare::Results>>,
        core: Arc<crate::store::Core>,
    ) -> Self {
        let root = nodes.0.root;
        let trie = TrieBackendBuilder::new(nodes, root).build();
        Self { trie, computed, core, _executing: None }
    }

    pub(crate) fn executing(self, executing: Option<HistogramTimer>) -> Self {
        Self { trie: self.trie, computed: self.computed, core: self.core, _executing: executing }
    }
    /// The state root of the parent trie.
    pub fn root(&self) -> &H256 {
        self.trie.root()
    }

    /// The node `hash` names at `prefix`, read from the parent's nodes.
    pub(crate) fn node(
        &self,
        hash: &H256,
        prefix: &hash_db::Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let storage = self.trie.backend_storage();
        let Ok(found) = sp_state_machine::TrieBackendStorage::get(storage, hash, *prefix) else {
            return Err(StoreError::ReadState);
        };
        Ok(found)
    }
}
impl AsTrieBackend<BlakeTwo256> for ParentTrie {
    type TrieBackendStorage = Nodes;
    fn as_trie_backend(&self) -> &TrieBackend<Nodes, BlakeTwo256> {
        &self.trie
    }
}

/// Raw iterator over a `ParentTrie`.
pub struct RawIter(<TrieBackend<Nodes, BlakeTwo256> as Backend<BlakeTwo256>>::RawIter);
impl core::fmt::Debug for RawIter {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("RawIter").finish_non_exhaustive()
    }
}
impl StorageIterator<BlakeTwo256> for RawIter {
    type Backend = ParentTrie;
    type Error = DefaultError;
    fn next_key(&mut self, backend: &ParentTrie) -> Option<Result<Vec<u8>, DefaultError>> {
        self.0.next_key(&backend.trie)
    }
    fn next_pair(
        &mut self,
        backend: &ParentTrie,
    ) -> Option<Result<(Vec<u8>, Vec<u8>), DefaultError>> {
        self.0.next_pair(&backend.trie)
    }
    fn was_complete(&self) -> bool {
        self.0.was_complete()
    }
}

impl Backend<BlakeTwo256> for ParentTrie {
    type Error = DefaultError;
    type TrieBackendStorage = Nodes;
    type RawIter = RawIter;
    fn storage(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DefaultError> {
        self.trie.storage(key)
    }
    fn storage_hash(&self, key: &[u8]) -> Result<Option<H256>, DefaultError> {
        self.trie.storage_hash(key)
    }
    fn closest_merkle_value(
        &self,
        key: &[u8],
    ) -> Result<Option<sp_trie::MerkleValue<H256>>, DefaultError> {
        self.trie.closest_merkle_value(key)
    }
    fn child_closest_merkle_value(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<sp_trie::MerkleValue<H256>>, DefaultError> {
        self.trie.child_closest_merkle_value(child_info, key)
    }
    fn child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DefaultError> {
        self.trie.child_storage(child_info, key)
    }
    fn child_storage_hash(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<H256>, DefaultError> {
        self.trie.child_storage_hash(child_info, key)
    }
    fn next_storage_key(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DefaultError> {
        self.trie.next_storage_key(key)
    }
    fn next_child_storage_key(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DefaultError> {
        self.trie.next_child_storage_key(child_info, key)
    }
    fn raw_iter(&self, args: IterArgs<'_>) -> Result<RawIter, DefaultError> {
        self.trie.raw_iter(args).map(RawIter)
    }
    fn register_overlay_stats(&self, stats: &StateMachineStats) {
        self.trie.register_overlay_stats(stats);
    }
    fn usage_info(&self) -> UsageInfo {
        self.trie.usage_info()
    }

    fn storage_root<'rows>(
        &self,
        delta: impl Iterator<Item = (&'rows [u8], Option<&'rows [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, BackendTransaction<BlakeTwo256>) {
        let mut delta: Vec<_> = delta.collect();
        crate::unfinalized::normalize(&mut delta, core::mem::swap);
        let result = crate::nodes::update::main_root(
            self.trie.root(),
            &delta,
            state_version,
            &|hash, prefix| self.node(hash, &prefix),
        );
        match result {
            Ok((root, transaction, _)) => (root, transaction),
            Err(error) => crate::state::backend::refuse(&format!(
                "storage_root: {}",
                shukuzo_core::error::report(&error)
            )),
        }
    }
    fn child_storage_root<'rows>(
        &self,
        child_info: &ChildInfo,
        delta: impl Iterator<Item = (&'rows [u8], Option<&'rows [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, bool, BackendTransaction<BlakeTwo256>) {
        let result = (|| {
            let Ok(stored) = self.trie.storage(&child_info.prefixed_storage_key()) else {
                return Err(StoreError::ReadState);
            };
            let root = match stored {
                Some(bytes) => crate::execution::trie::child_root(&bytes)?,
                None => shukuzo_core::merkle::EMPTY_TRIE_ROOT,
            };
            let mut delta: Vec<_> = delta.collect();
            crate::unfinalized::normalize(&mut delta, core::mem::swap);
            let mut nodes = crate::nodes::delta::Delta::prefixed(|hash: &H256, prefix| {
                self.node(hash, &prefix)
            });
            let root = match state_version {
                StateVersion::V0 => nodes.apply_child::<sp_trie::LayoutV0<BlakeTwo256>>(
                    child_info.keyspace(),
                    &root,
                    &delta,
                )?,
                StateVersion::V1 => nodes.apply_child::<sp_trie::LayoutV1<BlakeTwo256>>(
                    child_info.keyspace(),
                    &root,
                    &delta,
                )?,
            };
            Ok::<_, StoreError>((
                root,
                root == shukuzo_core::merkle::EMPTY_TRIE_ROOT,
                nodes.into_table(),
            ))
        })();
        match result {
            Ok(result) => result,
            Err(error) => crate::state::backend::refuse(&format!(
                "child_storage_root: {}",
                shukuzo_core::error::report(&error)
            )),
        }
    }
    fn full_storage_root<'rows>(
        &self,
        delta: impl Iterator<Item = (&'rows [u8], Option<&'rows [u8]>)>,
        child_deltas: impl Iterator<
            Item = (&'rows ChildInfo, impl Iterator<Item = (&'rows [u8], Option<&'rows [u8]>)>),
        >,
        state_version: StateVersion,
    ) -> (H256, BackendTransaction<BlakeTwo256>) {
        self.core.report(&crate::sync::Event::RootRequested);
        let (main, child_deltas) = crate::nodes::update::normalized(
            delta.map(|(key, value)| (Vec::from(key), value.map(Vec::from))).collect(),
            child_deltas
                .map(|(child, rows)| {
                    (
                        Vec::from(child.storage_key()),
                        rows.map(|(key, value)| (Vec::from(key), value.map(Vec::from))).collect(),
                    )
                })
                .collect(),
        );
        let key = Key::new(self.trie.root(), state_version);
        crate::prepare::root_result(
            self.computed.as_deref(),
            &key,
            main,
            child_deltas,
            |previous, main, children| {
                TrieUpdate::compute(
                    self.trie.root(),
                    previous,
                    main,
                    children,
                    state_version,
                    &|hash, prefix| self.node(hash, &prefix),
                )
            },
        )
    }
}
