//! A checked result belongs to one execution, then to that execution's import operation.
use core::fmt;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, MutexGuard};
use sc_client_api::backend::{self, AuxStore, LocalBackend, TrieCacheContext};
use shukuzo_core::block::Block;
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::Justification;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{BackendTransaction, StorageChanges};
use sp_storage::StateVersion;

use crate::nodes::update::{Key, TrieUpdate};
use crate::state::FlatStorage;
use crate::store::Core;
use crate::{BlockTrie, Store, StoreError};

pub(crate) type Active = Mutex<Option<Arc<Results>>>;

#[clippy::has_significant_drop]
pub(crate) struct Results {
    value: Mutex<Option<(Key, TrieUpdate)>>,
    /// The store's count of held results, which the tests read; none outside them.
    #[expect(
        clippy::disallowed_types,
        reason = "every result of the store adds to the one count the tests read"
    )]
    held: [Arc<AtomicUsize>; crate::store::test_counters()],
}
impl Results {
    fn new(core: &Core) -> Self {
        Self { value: Mutex::new(None), held: core.prepared_root_results.clone() }
    }
    /// The held result's root for a request over `key` of exactly `main` and `children`.
    fn cached(
        &self,
        key: &Key,
        main: &sp_state_machine::StorageCollection,
        children: &sp_state_machine::ChildStorageCollection,
    ) -> Option<(H256, BackendTransaction<BlakeTwo256>)> {
        self.value
            .lock()
            .as_ref()
            .filter(|(saved, update)| saved == key && update.requested(main, children))
            .map(|(_, update)| (update.root, BackendTransaction::default()))
    }
    /// The held result over `key`'s parent and version, for a different request to continue.
    fn previous(&self, key: &Key) -> Option<TrieUpdate> {
        let mut value = self.value.lock();
        if !value.as_ref().is_some_and(|(saved, _)| saved == key) {
            return None;
        }
        let previous = value.take().map(|(_, update)| update);
        for held in &self.held {
            // reason: the count is a statistic; no other memory is published through it.
            let _ = held.fetch_sub(1, Ordering::Relaxed);
        }
        previous
    }
    fn record(&self, key: &Key, update: TrieUpdate) -> (H256, BackendTransaction<BlakeTwo256>) {
        let returned = (update.root, BackendTransaction::default());
        let previous = self.value.lock().replace((*key, update));
        if previous.is_none() {
            for held in &self.held {
                // reason: the count is a statistic; no other memory is published through it.
                let _ = held.fetch_add(1, Ordering::Relaxed);
            }
        }
        drop(previous);
        returned
    }
    fn take(&self) -> Option<(Key, TrieUpdate)> {
        let result = self.value.lock().take();
        if result.is_some() {
            for held in &self.held {
                // reason: the count is a statistic; no other memory is published through it.
                let _ = held.fetch_sub(1, Ordering::Relaxed);
            }
        }
        result
    }
}

/// Computes the root of `main` and `children` over `key`, continuing a held result of the same key.
///
/// Under a preparation the transaction returned is empty: the SDK hands it only to
/// `update_db_storage`, and the import takes the nodes from the held update instead.
pub(crate) fn root_result(
    computed: Option<&Results>,
    key: &Key,
    main: sp_state_machine::StorageCollection,
    children: sp_state_machine::ChildStorageCollection,
    compute: impl FnOnce(
        Option<TrieUpdate>,
        sp_state_machine::StorageCollection,
        sp_state_machine::ChildStorageCollection,
    ) -> Result<TrieUpdate, StoreError>,
) -> (H256, BackendTransaction<BlakeTwo256>) {
    if let Some(returned) = computed.and_then(|owner| owner.cached(key, &main, &children)) {
        return returned;
    }
    let previous = computed.and_then(|owner| owner.previous(key));
    let update = match compute(previous, main, children) {
        Ok(update) => update,
        Err(error) => crate::state::backend::refuse(&format!(
            "full_storage_root: {}",
            shukuzo_core::error::report(&error)
        )),
    };
    match computed {
        Some(owner) => owner.record(key, update),
        None => (update.root, update.transaction),
    }
}

/// Every exit detaches the preparation and drops any unconsumed checked output.
#[clippy::has_significant_drop]
pub struct Scope<'active> {
    active: &'active Active,
    results: Arc<Results>,
    /// The store's count of active scopes, which the tests read; none outside them.
    #[expect(
        clippy::disallowed_types,
        reason = "every scope of the store adds to the one count the tests read"
    )]
    active_count: [Arc<AtomicUsize>; crate::store::test_counters()],
}
impl fmt::Debug for Scope<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope").finish_non_exhaustive()
    }
}
impl<'active> Scope<'active> {
    pub(crate) fn new(active: &'active Active, core: &Core) -> Self {
        let results = Arc::new(Results::new(core));
        let mut attached = active.lock();
        // reason: the importer serializes preparations before creating their scope.
        assert!(attached.is_none(), "one active preparation per importer");
        *attached = Some(Arc::clone(&results));
        drop(attached);
        for count in &core.active_preparations {
            // reason: the count is a statistic; no other memory is published through it.
            let _ = count.fetch_add(1, Ordering::Relaxed);
        }
        Self { active, results, active_count: core.active_preparations.clone() }
    }
    /// Takes only the result for the SDK's exact raw main and child changes.
    pub fn finish(
        self,
        root: &H256,
        changes: &StorageChanges<BlakeTwo256>,
        version: StateVersion,
    ) -> Result<Prepared, StoreError> {
        let Some((saved, update)) = self.results.take() else {
            return Err(StoreError::ChangesMismatch);
        };
        let key = Key::new(root, version);
        if saved != key
            || !requested(&update, &changes.main_storage_changes, &changes.child_storage_changes)
        {
            return Err(StoreError::ChangesMismatch);
        }
        Ok(Prepared { key, update })
    }
}
impl Drop for Scope<'_> {
    fn drop(&mut self) {
        let _ = self.active.lock().take();
        for count in &self.active_count {
            // reason: the count is a statistic; no other memory is published through it.
            let _ = count.fetch_sub(1, Ordering::Relaxed);
        }
        let _ = self.results.take();
    }
}
impl Drop for Results {
    fn drop(&mut self) {
        let _ = self.take();
    }
}
/// Whether `update` was computed for `main` and `children`, compared in place where they are
/// already normalized, as the SDK's overlay yields them sorted.
fn requested(
    update: &TrieUpdate,
    main: &sp_state_machine::StorageCollection,
    children: &sp_state_machine::ChildStorageCollection,
) -> bool {
    if sorted(main)
        && children.is_sorted_by(|left, right| left.0 < right.0)
        && children.iter().all(|(_, delta)| sorted(delta))
    {
        return update.requested(main, children);
    }
    let mut main = borrowed_rows(main);
    let mut children =
        children.iter().map(|(child, rows)| (child.as_slice(), borrowed_rows(rows))).collect();
    crate::changes::normalize(&mut main, &mut children);
    update.requested(&main, &children)
}

/// References to the SDK's bytes, sorted by the same normalization as the owned update.
fn borrowed_rows(rows: &sp_state_machine::StorageCollection) -> Vec<(&[u8], Option<&[u8]>)> {
    rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())).collect()
}

/// Whether `rows` are in the normalized form: sorted by key, each key once.
fn sorted(rows: &sp_state_machine::StorageCollection) -> bool {
    rows.is_sorted_by(|left, right| left.0 < right.0)
}

/// What one import's preparation hands its block's commit, bound to the block's hash.
#[expect(
    clippy::large_enum_variant,
    reason = "one handoff slot moves each block's prepared result; boxing adds an allocation per block"
)]
pub(crate) enum Handoff {
    /// A checked execution result for the block's changes.
    Prepared { result: Prepared, successor: Option<crate::finality::Finalized> },
    /// The completed reception of the block's state, imported in place of its pairs.
    Received(Arc<crate::execution::Completed>),
}

/// The checked SDK update and original-parent old Values, moved through execution and commit.
pub struct Prepared {
    key: Key,
    update: TrieUpdate,
}
impl fmt::Debug for Prepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Prepared").field("root", &self.update.root).finish_non_exhaustive()
    }
}
impl Prepared {
    pub(crate) fn checked(
        self,
        root: &H256,
        main: &sp_state_machine::StorageCollection,
        children: &sp_state_machine::ChildStorageCollection,
        version: StateVersion,
    ) -> Result<TrieUpdate, StoreError> {
        if self.key != Key::new(root, version) || !requested(&self.update, main, children) {
            return Err(StoreError::ChangesMismatch);
        }
        Ok(self.update)
    }
}

/// A runtime-call backend which cannot import, finalize or mutate the store.
pub struct Backend {
    store: Arc<Store>,
    active: Active,
}
impl fmt::Debug for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backend").finish_non_exhaustive()
    }
}
impl Backend {
    /// A backend over `store` with no preparation attached.
    pub fn new(store: Arc<Store>) -> Arc<Self> {
        Arc::new(Self { store, active: Mutex::new(None) })
    }
    /// Waits for the preceding block's preparation and GRANDPA/Client import, including backpressure.
    /// The caller holds this guard through publication and the inner import's return.
    pub fn lock(&self) -> MutexGuard<'_, ()> {
        self.store.core().preparing.lock()
    }
    /// The caller serializes this private importer's runtime calls through its preparation lock.
    pub fn scope(&self) -> Scope<'_> {
        Scope::new(&self.active, self.store.core())
    }
    /// Hands the checked result to the state import of the block `hash` names.
    pub fn publish(&self, hash: &H256, result: Prepared) -> Handed<'_> {
        self.hand(hash, Handoff::Prepared { result, successor: None })
    }
    /// Hands the checked execution of a justified first successor to its import. The store
    /// rechecks the proof against its current finalized parent before displacing any held fork.
    pub fn publish_successor(
        &self,
        result: Prepared,
        target: crate::finality::Finalized,
    ) -> Handed<'_> {
        self.hand(&target.hash(), Handoff::Prepared { result, successor: Some(target) })
    }
    /// Hands the target's completed reception to the state import of the block `hash` names.
    pub fn hand_received(
        &self,
        hash: &H256,
        completed: Arc<crate::execution::Completed>,
    ) -> Handed<'_> {
        self.hand(hash, Handoff::Received(completed))
    }
    fn hand(&self, hash: &H256, handoff: Handoff) -> Handed<'_> {
        let mut handed = self.store.core().prepared.lock();
        // reason: the handoff ends before the Store's preparation lock is released.
        assert!(handed.is_none(), "one handoff per prepared import");
        *handed = Some((*hash, handoff));
        drop(handed);
        Handed { store: &self.store }
    }
}

/// Takes back the handed result when dropped.
#[clippy::has_significant_drop]
pub struct Handed<'store> {
    store: &'store Store,
}
impl fmt::Debug for Handed<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handed").finish_non_exhaustive()
    }
}
impl Drop for Handed<'_> {
    fn drop(&mut self) {
        let _ = self.store.core().prepared.lock().take();
    }
}
fn unsupported() -> sp_blockchain::Error {
    sp_blockchain::Error::Backend(String::from("preparation backend is read-only"))
}
impl AuxStore for Backend {
    fn insert_aux<
        'items,
        'deleted: 'items,
        'pair: 'items,
        I: IntoIterator<Item = &'items (&'pair [u8], &'pair [u8])>,
        D: IntoIterator<Item = &'items &'deleted [u8]>,
    >(
        &self,
        _: I,
        _: D,
    ) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    // claim(accessor-prefix): the SDK's `AuxStore` trait names this method.
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        AuxStore::get_aux(self.store.as_ref(), key)
    }
}
impl backend::Backend<Block> for Backend {
    type BlockImportOperation = crate::BlockImportOperation;
    type Blockchain = Store;
    type State = BlockTrie<FlatStorage>;
    type OffchainStorage = InMemOffchainStorage;
    fn begin_operation(&self) -> sp_blockchain::Result<Self::BlockImportOperation> {
        Err(unsupported())
    }
    fn begin_state_operation(
        &self,
        _: &mut Self::BlockImportOperation,
        _: H256,
    ) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn commit_operation(&self, _: Self::BlockImportOperation) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn finalize_block(&self, _: H256, _: Option<Justification>) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn append_justification(&self, _: H256, _: Justification) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn blockchain(&self) -> &Store {
        &self.store
    }
    fn usage_info(&self) -> Option<sc_client_api::UsageInfo> {
        self.store.usage_info()
    }
    fn offchain_storage(&self) -> Option<InMemOffchainStorage> {
        None
    }
    fn pin_block(&self, _: H256) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn unpin_block(&self, _: H256) {
        log::error!("{}", unsupported());
    }
    fn have_state_at(&self, hash: H256, number: u32) -> bool {
        self.store.have_state_at(hash, number)
    }
    fn state_at(
        &self,
        hash: H256,
        trie_cache_context: TrieCacheContext,
    ) -> sp_blockchain::Result<BlockTrie<FlatStorage>> {
        let mut state = self.store.state_at(hash, trie_cache_context)?;
        state.computed_mut().clone_from(&self.active.lock());
        Ok(state)
    }
    fn revert(
        &self,
        _: u32,
        _: bool,
    ) -> sp_blockchain::Result<(u32, std::collections::HashSet<H256>)> {
        Err(unsupported())
    }
    fn remove_leaf_block(&self, _: H256) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    // claim(accessor-prefix): the SDK's `Backend` trait names this method.
    fn get_import_lock(&self) -> &parking_lot::RwLock<()> {
        self.store.import_lock()
    }
    fn requires_full_sync(&self) -> bool {
        self.store.requires_full_sync()
    }
}
impl LocalBackend<Block> for Backend {}

#[cfg(test)]
mod tests {
    use sp_core::H256;
    use sp_storage::StateVersion;

    use crate::nodes::update::{Key, TrieUpdate};
    use crate::prepare::Results;

    /// An update over no key whose rows are `main` and `children`, as `extend` holds them.
    fn update_of(
        main: sp_state_machine::StorageCollection,
        children: sp_state_machine::ChildStorageCollection,
    ) -> TrieUpdate {
        TrieUpdate {
            root: H256::repeat_byte(2),
            transaction: Default::default(),
            main,
            children,
            references: Vec::new(),
            old: (Vec::new(), Vec::new()),
            taken: (Vec::new(), Vec::new()),
            lost: Vec::new(),
        }
    }

    #[test]
    fn unordered_preparation_matches_the_same_rows_without_copying_values() {
        let bytes = 32_769;
        let main = vec![
            (b"z".to_vec(), Some(vec![2; bytes])),
            (b"a".to_vec(), Some(Vec::new())),
            (b"z".to_vec(), None),
        ];
        let children = vec![
            (b"z".to_vec(), vec![(b"b".to_vec(), Some(vec![3; bytes]))]),
            (b"a".to_vec(), Vec::new()),
            (b"z".to_vec(), vec![(b"b".to_vec(), None), (b"a".to_vec(), Some(Vec::new()))]),
            (b"z".to_vec(), vec![(b"b".to_vec(), Some(vec![4; bytes]))]),
        ];
        let (mut ordered, groups) =
            crate::nodes::update::normalized(main.clone(), children.clone());
        for (child, _) in &groups {
            let joined = sp_storage::ChildInfo::new_default(child).prefixed_storage_key();
            ordered.push((joined.into_inner(), Some(vec![9; 32])));
        }
        crate::unfinalized::normalize(&mut ordered, core::mem::swap);
        let update = update_of(ordered, groups);
        let (matched, copies) =
            crate::tests::allocations_of(bytes, || super::requested(&update, &main, &children));
        assert!(matched);
        assert_eq!(copies, 0);
    }

    /// A held result is taken to be continued only by a request of its parent and version.
    #[test]
    fn previous_takes_the_held_result_of_the_same_parent_and_version() {
        let parent = H256::repeat_byte(1);
        let results =
            Results { value: parking_lot::Mutex::new(None), held: [std::sync::Arc::default()] };
        let rows = |value: u8| vec![(vec![value], Some(vec![value]))];
        let _ =
            results.record(&Key::new(&parent, StateVersion::V1), update_of(rows(1), Vec::new()));
        assert!(results.previous(&Key::new(&parent, StateVersion::V0)).is_none());
        assert!(results.previous(&Key::new(&H256::repeat_byte(3), StateVersion::V1)).is_none());
        let previous = results.previous(&Key::new(&parent, StateVersion::V1));
        assert_eq!(previous.map(|update| update.root), Some(H256::repeat_byte(2)));
        assert!(
            results.cached(&Key::new(&parent, StateVersion::V1), &rows(1), &Vec::new()).is_none()
        );
        assert_eq!(results.held[0].load(core::sync::atomic::Ordering::Relaxed), 0);
    }
}
