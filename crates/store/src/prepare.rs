//! A checked result belongs to one execution, then to that execution's import operation.
use core::fmt;
use std::sync::Arc;

use parking_lot::{Mutex, MutexGuard};
use sc_client_api::backend::{self, AuxStore, LocalBackend, TrieCacheContext};
use shukuzo_core::block::Block;
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::Justification;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::BackendTransaction;
use sp_storage::StateVersion;

use crate::nodes::update::{Key, TrieUpdate};
use crate::store::Core;
use crate::{BlockTrie, Store, StoreError};

pub(crate) type Active = Mutex<Option<Arc<Results>>>;

#[clippy::has_significant_drop]
pub(crate) struct Results {
    value: Mutex<Option<(Key, TrieUpdate)>>,
    /// The store whose effects take the results' events.
    core: Arc<Core>,
}
impl Results {
    fn new(core: &Arc<Core>) -> Self {
        Self { value: Mutex::new(None), core: Arc::clone(core) }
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
        drop(value);
        self.core.report(&crate::sync::Event::ResultReleased);
        previous
    }
    fn record(&self, key: &Key, update: TrieUpdate) -> (H256, BackendTransaction<BlakeTwo256>) {
        let returned = (update.root, BackendTransaction::default());
        let previous = self.value.lock().replace((*key, update));
        if previous.is_none() {
            self.core.report(&crate::sync::Event::ResultHeld);
        }
        drop(previous);
        returned
    }
    fn take(&self) -> Option<(Key, TrieUpdate)> {
        let result = self.value.lock().take();
        if result.is_some() {
            self.core.report(&crate::sync::Event::ResultReleased);
        }
        result
    }
}

/// Computes the root of `main` and `children` over `key`, continuing a held result of the same key.
///
/// Under a preparation the transaction returned is empty: the SDK hands it only to
/// `update_db_storage`, and the import takes the nodes from the held update instead.
pub(crate) fn root_result<
    F: FnOnce(
        Option<TrieUpdate>,
        sp_state_machine::StorageCollection,
        sp_state_machine::ChildStorageCollection,
    ) -> Result<TrieUpdate, StoreError>,
>(
    computed: Option<&Results>,
    key: &Key,
    main: sp_state_machine::StorageCollection,
    children: sp_state_machine::ChildStorageCollection,
    compute: F,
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
}
impl fmt::Debug for Scope<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope").finish_non_exhaustive()
    }
}
impl<'active> Scope<'active> {
    pub(crate) fn new(active: &'active Active, core: &Arc<Core>) -> Self {
        let results = Arc::new(Results::new(core));
        let mut attached = active.lock();
        // reason: the importer serializes preparations before creating their scope.
        assert!(attached.is_none(), "one active preparation per importer");
        *attached = Some(Arc::clone(&results));
        drop(attached);
        core.report(&crate::sync::Event::PreparationBegun);
        Self { active, results }
    }
    /// Takes the result of the execution's last root request: the SDK drains its changes over
    /// that root, recomputing it through this scope whenever a write followed the request.
    pub fn finish(self) -> Result<Prepared, StoreError> {
        let Some((key, update)) = self.results.take() else {
            return Err(StoreError::ChangesMismatch);
        };
        Ok(Prepared { update, version: key.version() })
    }
}
impl Drop for Scope<'_> {
    fn drop(&mut self) {
        let _ = self.active.lock().take();
        self.results.core.report(&crate::sync::Event::PreparationEnded);
        let _ = self.results.take();
    }
}
impl Drop for Results {
    fn drop(&mut self) {
        let _ = self.take();
    }
}
/// What one import's preparation hands its block's commit, bound to the block's hash.
#[expect(
    clippy::large_enum_variant,
    reason = "one handoff slot moves each block's prepared result; boxing adds an allocation per block"
)]
enum Handoff {
    /// A checked execution result for the block's changes.
    Prepared(Prepared),
    /// The state of a sync target, imported in place of its pairs.
    Target(Target),
}

/// Only the import permit can fill the store's handoff slot.
#[derive(Default)]
pub(crate) struct Slot(Mutex<Option<(H256, Handoff)>>);

impl Slot {
    pub(crate) fn take(&self, hash: &H256) -> Option<Prepared> {
        let mut slot = self.0.lock();
        match slot.take()? {
            (key, Handoff::Prepared(result)) if key == *hash => Some(result),
            other => {
                *slot = Some(other);
                None
            }
        }
    }

    pub(crate) fn target(&self) -> Option<(H256, Target)> {
        let slot = self.0.lock();
        match slot.as_ref()? {
            (hash, Handoff::Target(target)) => Some((*hash, target.clone())),
            (_, Handoff::Prepared(_)) => None,
        }
    }
}

/// A declared source of a sync target's state, which its import takes in place of the SDK
/// client's pairs.
///
/// The state received at the target, where history starts there, or the history cursor's target,
/// materialized over the committed head with its encoded body, which the import commits.
#[derive(Debug, Clone)]
pub enum Target {
    /// The completed reception of the target's state.
    Received(Arc<crate::execution::Completed>),
    /// The history cursor's target.
    Committed {
        /// The target, materialized over the committed head.
        block: Arc<crate::Materialized>,
        /// The target's encoded body.
        body: Vec<u8>,
    },
}
impl Target {
    /// The target's header.
    pub fn header(&self) -> &shukuzo_core::block::Header {
        match self {
            Self::Received(completed) => completed.header(),
            Self::Committed { block, body: _ } => &block.header,
        }
    }
}

/// The update an execution computed its root with, the one owner of the block's change rows,
/// moved through execution and commit, and the state version that root was computed under.
pub struct Prepared {
    update: TrieUpdate,
    version: StateVersion,
}
impl fmt::Debug for Prepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Prepared").field("root", &self.update.root).finish_non_exhaustive()
    }
}
impl Prepared {
    pub(crate) fn into_parts(self) -> (TrieUpdate, StateVersion) {
        (self.update, self.version)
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
    pub fn lock(&self) -> Permit<'_> {
        Permit { store: &self.store, guard: self.store.core().preparing.lock() }
    }
    /// The caller serializes this private importer's runtime calls through its preparation lock.
    pub fn scope(&self) -> Scope<'_> {
        Scope::new(&self.active, self.store.core())
    }
}

/// Serializes one import through the inner client's return, with or without a handoff.
#[clippy::has_significant_drop]
#[derive(Debug)]
pub struct Permit<'store> {
    store: &'store Store,
    #[expect(dead_code, reason = "holds the import lock until the permit or handoff drops")]
    guard: MutexGuard<'store, ()>,
}

impl<'store> Permit<'store> {
    /// Hands the checked result to the state import of the block `hash` names.
    pub fn publish(self, hash: &H256, result: Prepared) -> Handed<'store> {
        self.hand(hash, Handoff::Prepared(result))
    }
    /// Hands the target's state to the state import of the block `hash` names.
    pub fn hand_target(self, hash: &H256, target: Target) -> Handed<'store> {
        self.hand(hash, Handoff::Target(target))
    }
    fn hand(self, hash: &H256, handoff: Handoff) -> Handed<'store> {
        let core = self.store.core();
        *core.prepared.0.lock() = Some((*hash, handoff));
        let handed = Handed(self);
        core.report(&crate::sync::Event::ResultHeld);
        handed
    }
}

/// Takes back any unclaimed result before releasing the import permit.
#[clippy::has_significant_drop]
#[derive(Debug)]
pub struct Handed<'store>(Permit<'store>);

impl Drop for Handed<'_> {
    fn drop(&mut self) {
        let core = self.0.store.core();
        let taken = core.prepared.0.lock().take();
        if taken.is_some() {
            core.report(&crate::sync::Event::ResultReleased);
        }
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
    // plainstyle-allow(accessor-prefix): the SDK's `AuxStore` trait names this method.
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        AuxStore::get_aux(self.store.as_ref(), key)
    }
}
impl backend::Backend<Block> for Backend {
    type BlockImportOperation = crate::BlockImportOperation;
    type Blockchain = Store;
    type State = BlockTrie;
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
    ) -> sp_blockchain::Result<BlockTrie> {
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
    // plainstyle-allow(accessor-prefix): the SDK's `Backend` trait names this method.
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
    use std::sync::Arc;

    use sc_client_api::backend::{
        AuxStore, Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
    };
    use shukuzo_test_support::{generated, history, justification};
    use sp_blockchain::HeaderBackend as _;
    use sp_core::{H256, Pair as _};
    use sp_state_machine::Backend as _;
    use sp_storage::{ChildInfo, StateVersion};

    type StorageRow<'row> = (&'row [u8], Option<Vec<u8>>);
    type ChildGroup<'row> = (&'row ChildInfo, Vec<StorageRow<'row>>);

    fn root_of<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
        state: &B,
        main: &[StorageRow<'_>],
        groups: &[ChildGroup<'_>],
        version: StateVersion,
    ) -> H256 {
        state
            .full_storage_root(
                main.iter().map(|(key, value)| (*key, value.as_deref())),
                groups.iter().map(|(child, rows)| {
                    (*child, rows.iter().map(|(key, value)| (*key, value.as_deref())))
                }),
                version,
            )
            .0
    }

    /// Repeated preparation root requests share one update only when parent, state version and
    /// normalized main and child rows match, and release their held result when the scope ends.
    #[test]
    fn prepared_root_requests_separate_parent_version_and_child_updates() {
        let directory = shukuzo_test_utils::directory::scratch();
        let chain = crate::store::backend::tests::Signed::new();
        let store = chain.open(directory.path(), None);
        let sdk_genesis =
            sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
                chain.storage(),
                StateVersion::V1,
            ));
        let genesis = chain.headers[0].clone();
        let mut sdk_child = sdk_genesis.clone();
        let parent_write = vec![(b"parent".to_vec(), Some(vec![9; 64]))];
        let (child_root, child_tx) = sdk_child.full_storage_root(
            parent_write.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        sdk_child.insert(core::iter::once((None, parent_write.clone())), StateVersion::V1);
        let child_header = history::child(&genesis, child_root);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, genesis.hash()).unwrap();
        operation.update_db_storage(child_tx).unwrap();
        operation.update_storage(parent_write, Vec::new()).unwrap();
        operation
            .set_block_data(child_header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();

        let bytes = 32_769;
        let main = [
            (b"z".as_slice(), Some(vec![2; bytes])),
            (b"a".as_slice(), Some(Vec::new())),
            (b"z".as_slice(), None),
        ];
        let child_z = ChildInfo::new_default(b"z");
        let child_a = ChildInfo::new_default(b"a");
        let children = [
            (&child_a, Vec::new()),
            (
                &child_z,
                vec![
                    (b"b".as_slice(), Some(vec![3; bytes])),
                    (b"b".as_slice(), None),
                    (b"a".as_slice(), Some(Vec::new())),
                    (b"b".as_slice(), Some(vec![4; bytes])),
                ],
            ),
        ];
        let other_children = [
            (&child_a, Vec::new()),
            (
                &child_z,
                vec![(b"a".as_slice(), Some(Vec::new())), (b"b".as_slice(), Some(vec![5; bytes]))],
            ),
        ];
        let expected_v1 = root_of(&sdk_genesis, &main, &children, StateVersion::V1);
        let expected_other_child = root_of(&sdk_genesis, &main, &other_children, StateVersion::V1);
        let expected_v0 = root_of(&sdk_genesis, &main, &children, StateVersion::V0);
        let expected_child_parent = root_of(&sdk_child, &main, &children, StateVersion::V1);
        assert_ne!(expected_v1, expected_other_child);
        assert_ne!(expected_v1, expected_v0);
        assert_ne!(expected_v1, expected_child_parent);

        let backend = crate::prepare::Backend::new(Arc::clone(&store));
        let _preparing_guard = backend.lock();
        let scope = backend.scope();
        let state = backend.state_at(genesis.hash(), TrieCacheContext::Untrusted).unwrap();
        let before = crate::sync::testing::counts(&store).root_updates;
        assert_eq!(root_of(&state, &main, &children, StateVersion::V1), expected_v1);
        assert_eq!(crate::sync::testing::counts(&store).root_updates, before + 1);
        assert_eq!(crate::sync::testing::counts(&store).root_results_held, 1);
        assert_eq!(root_of(&state, &main, &children, StateVersion::V1), expected_v1);
        assert_eq!(crate::sync::testing::counts(&store).root_updates, before + 1);
        assert_eq!(root_of(&state, &main, &other_children, StateVersion::V1), expected_other_child);
        assert_eq!(crate::sync::testing::counts(&store).root_updates, before + 2);
        assert_eq!(root_of(&state, &main, &children, StateVersion::V0), expected_v0);
        assert_eq!(crate::sync::testing::counts(&store).root_updates, before + 3);
        let child_state =
            backend.state_at(child_header.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(
            root_of(&child_state, &main, &children, StateVersion::V1),
            expected_child_parent
        );
        assert_eq!(crate::sync::testing::counts(&store).root_updates, before + 4);
        let prepared = scope.finish().unwrap();
        drop((prepared, state, child_state));
        assert_eq!(crate::sync::testing::counts(&store).root_results_held, 0);
        assert_eq!(crate::sync::testing::counts(&store).active_preparations, 0);
    }
    #[test]
    fn preparation_backend_refuses_store_mutations() {
        let (_directory, store) = crate::store::tests::history::starting();
        let backend = crate::prepare::Backend::new(Arc::clone(&store));
        let before =
            (store.core().writes.database_bytes.get(), store.core().writes.history_bytes.get());
        let hash = store.chain().genesis_hash();
        let read_only = |result: sp_blockchain::Result<_>| matches!(result, Err(sp_blockchain::Error::Backend(message)) if message == "preparation backend is read-only");
        assert!(read_only(backend.begin_operation().map(drop)));
        let mut operation = store.begin_operation().unwrap();
        assert!(backend.begin_state_operation(&mut operation, hash).is_err());
        assert!(backend.commit_operation(operation).is_err());
        assert!(backend.finalize_block(hash, None).is_err());
        assert!(backend.append_justification(hash, (*b"TEST", vec![1])).is_err());
        assert!(
            AuxStore::insert_aux(backend.as_ref(), &[(b"no".as_slice(), b"write".as_slice())], &[])
                .is_err()
        );
        assert!(read_only(backend.revert(1, false).map(drop)));
        assert!(backend.remove_leaf_block(hash).is_err());
        assert!(backend.offchain_storage().is_none());
        assert_eq!(AuxStore::get_aux(store.as_ref(), b"no").unwrap(), None);
        assert_eq!(
            (store.core().writes.database_bytes.get(), store.core().writes.history_bytes.get()),
            before
        );
    }

    enum End {
        Drop,
        Finished,
        Unwind,
    }

    #[test]
    fn preparation_scope_drops_results_on_finish_and_unwind() {
        let (_directory, store) = crate::store::tests::history::starting();
        let backend = crate::prepare::Backend::new(Arc::clone(&store));
        let _preparing_guard = backend.lock();
        for ending in [End::Drop, End::Finished, End::Unwind] {
            let scope = backend.scope();
            let state = backend
                .state_at(store.chain().genesis_hash(), TrieCacheContext::Untrusted)
                .unwrap();
            let _ = state.full_storage_root(
                [(b"key".as_slice(), Some(b"value".as_slice()))].into_iter(),
                core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
                StateVersion::V1,
            );
            assert_eq!(crate::sync::testing::counts(&store).root_results_held, 1);
            assert_eq!(crate::sync::testing::counts(&store).active_preparations, 1);
            match ending {
                End::Drop => drop(scope),
                End::Finished => drop(scope.finish().unwrap()),
                End::Unwind => {
                    assert!(
                        std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || {
                            let _scope = scope;
                            panic!("refuse after checked root request");
                        }))
                        .is_err()
                    );
                }
            }
            // reason: a captured State must see the emptied scope before that State itself drops.
            assert_eq!(crate::sync::testing::counts(&store).root_results_held, 0);
            assert_eq!(crate::sync::testing::counts(&store).active_preparations, 0);
            drop(state);
        }
    }

    #[test]
    fn unclaimed_prepared_result_drops_before_import_unlocks() {
        let (_directory, store) = crate::store::tests::history::starting();
        let backend = crate::prepare::Backend::new(Arc::clone(&store));
        let permit = backend.lock();
        let scope = backend.scope();
        let state =
            backend.state_at(store.chain().genesis_hash(), TrieCacheContext::Untrusted).unwrap();
        let _ = state.full_storage_root(
            [(b"key".as_slice(), Some(b"value".as_slice()))].into_iter(),
            core::iter::empty::<(&ChildInfo, core::iter::Empty<(&[u8], Option<&[u8]>)>)>(),
            StateVersion::V1,
        );
        let prepared = scope.finish().unwrap();
        assert_eq!(crate::sync::testing::counts(&store).active_preparations, 0);
        let publication = permit.publish(&H256::repeat_byte(9), prepared);
        assert_eq!(crate::sync::testing::counts(&store).root_results_held, 1);
        assert!(store.core().prepared.take(&H256::zero()).is_none());
        assert!(store.core().preparing.is_locked());
        drop(publication);
        assert_eq!(crate::sync::testing::counts(&store).root_results_held, 0);
        assert!(store.core().prepared.0.lock().is_none());
        assert!(!store.core().preparing.is_locked());
    }

    /// A streamed warp target imports only the completed state its preparation handed over for its
    /// own hash, through Storage holding exactly that state's `:code`; missing input leaves the
    /// code-only root the Client refuses, and another hash or code refuses before any write.
    #[test]
    fn streamed_target_refuses_missing_or_mismatched_hash() {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, storage) =
            crate::store::tests::history::generated_store(directory.path(), None);
        // The target's state holds a key beside the code, so its root is not the code-only root.
        let mut storage = storage;
        let _ = storage.top.insert(b"kept".to_vec(), vec![7; 64]);
        let source = sp_state_machine::InMemoryBackend::<sp_runtime::traits::BlakeTwo256>::from((
            storage.clone(),
            StateVersion::V1,
        ));
        let mut headers = vec![store.chain().genesis().clone()];
        for _ in 0..4 {
            headers.push(history::child(headers.last().unwrap(), *source.root()));
        }
        let target = headers[4].clone();
        let pool = crate::execution::Pool::try_new(&store, target.clone(), 1 << 20).unwrap();
        pool.insert(
            &crate::execution::Response::whole(source.backend_storage(), &target.state_root)
                .unwrap(),
        )
        .unwrap();
        let completed = Arc::new(pool.complete().unwrap());
        let code = storage.top[sp_storage::well_known_keys::CODE].clone();
        let only = |code: Vec<u8>| sp_storage::Storage {
            top: [(sp_storage::well_known_keys::CODE.to_vec(), code)].into(),
            children_default: Default::default(),
        };
        let preparation = crate::prepare::Backend::new(Arc::clone(&store));
        // Without a handed state the operation's root is the code-only root, which Client refuses.
        let mut operation = store.begin_operation().unwrap();
        assert_ne!(
            operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap(),
            target.state_root
        );
        drop(operation);
        // A handoff for another hash refuses; one with other code or other keys refuses, naming what
        // differed.
        let received = || crate::prepare::Target::Received(Arc::clone(&completed));
        {
            let hash = H256::repeat_byte(9);
            let _handed_guard = preparation.lock().hand_target(&hash, received());
            assert!(store.core().prepared.take(&hash).is_none());
            let mut operation = store.begin_operation().unwrap();
            assert!(matches!(
                operation.reset_storage(only(code.clone()), StateVersion::V1),
                Err(sp_blockchain::Error::InvalidState)
            ));
        }
        let (block, mut keyed) = (target.number, only(code.clone()));
        let _ = keyed.top.insert(b"extra".to_vec(), vec![1]);
        for (storage, refusal) in [
            (only(vec![0; 8]), crate::StoreError::ImportedCode { block }),
            (keyed, crate::StoreError::ImportedKeys { block }),
        ] {
            let _handed_guard = preparation.lock().hand_target(&target.hash(), received());
            let mut operation = store.begin_operation().unwrap();
            let refused = operation.reset_storage(storage, StateVersion::V1).unwrap_err();
            assert_eq!(refused.to_string(), sp_blockchain::Error::from(refusal).to_string());
        }
        // A best header has no proof yet, even if its hash and every state row agree.
        {
            let _handed_guard = preparation.lock().hand_target(&target.hash(), received());
            let mut operation = store.begin_operation().unwrap();
            let _ = operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap();
            operation
                .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
                .unwrap();
            assert!(store.commit_operation(operation).is_err());
            assert_eq!(store.info().finalized_state, None);
        }
        let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
        store
            .warp(&[crate::finality::WarpSyncFragment {
                header: target.clone(),
                justification: justification::justification(&target, &[key], 1, 0),
            }])
            .unwrap();
        let mut fork = target.clone();
        fork.digest.push(sp_runtime::DigestItem::Other(vec![1]));
        let mut wrong = target.clone();
        wrong.state_root = H256::zero();
        for other in [headers[3].clone(), fork, wrong] {
            let _handed_guard = preparation.lock().hand_target(&target.hash(), received());
            let mut operation = store.begin_operation().unwrap();
            assert_eq!(
                operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap(),
                target.state_root
            );
            operation
                .set_block_data(other, Some(Vec::new()), None, None, NewBlockState::Final)
                .unwrap();
            assert!(store.commit_operation(operation).is_err());
        }
        assert_eq!(store.info().finalized_state, None);
        let _handed_guard = preparation.lock().hand_target(&target.hash(), received());
        let mut operation = store.begin_operation().unwrap();
        let _ = operation.reset_storage(only(code.clone()), StateVersion::V1).unwrap();
        operation
            .set_block_data(target.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
        let state = store.state_at(target.hash(), TrieCacheContext::Trusted).unwrap();
        assert_eq!(state.storage(sp_storage::well_known_keys::CODE).unwrap(), Some(code));
        assert_eq!(
            state.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
            source.pairs(Default::default()).unwrap().map(Result::unwrap).collect::<Vec<_>>()
        );
    }
}
