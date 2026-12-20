//! Serving-process `RemoteClient` implementing all nine `sc_service::gen_rpc_module` traits.

use core::fmt;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use parking_lot::Mutex;
use sc_client_api::backend::{Backend as _, StorageProvider, TrieCacheContext};
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_client_api::notifications::StorageNotifications;
use sc_client_api::{
    BlockBackend, BlockImportNotification, BlockchainEvents, CallExecutor as _, ExecutorProvider,
    FinalityNotification, FinalityNotifications, HeaderBackend, ImportNotifications, KeysIter,
    PairsIter, ProofProvider, StorageEventStream, UnpinWorkerMessage,
};
use sc_utils::mpsc::{self, TracingUnboundedSender};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::frame::FrameError;
use shukuzo_workers::shared_page::SharedPageReader;
use sp_api::{
    ApiError, ApiExt, ApiRef, CallApiAt, CallApiAtParams, ConstructRuntimeApi, Core,
    ProvideRuntimeApi,
};
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderMetadata, Info};
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_externalities::Extensions;
use sp_runtime::generic::SignedBlock;
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_state_machine::{Backend as _, KeyValueStates, KeyValueStorageLevel, StorageProof};
use sp_storage::{ChildInfo, StorageData, StorageKey};
use sp_trie::{CompactProof, MerkleValue};
use sp_version::RuntimeVersion;

use crate::boundary::BoundaryError;
use crate::boundary::wire::{
    BlockChangesCursor, BlockChangesRequest, StateAvailability, StateGetRequest, StateHashRequest,
};
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie};
use crate::rpc::remote::executor::RemoteCallExecutor;
use crate::service::runtime_apis::RuntimeApi;

struct ChildMutations {
    entries: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

/// Warning threshold on unbounded notification channels before tracing logs backpressure.
const NOTIFICATION_WARNING_THRESHOLD: usize = 100_000;

/// Classification of an imported block for `import_notification_stream` vs `every_import_notification_stream`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportSync {
    /// Normal live import; delivered to both `import_notification_stream` and `every_import_notification_stream`.
    Live,
    /// Major sync import; delivered only to `every_import_notification_stream`.
    MajorSync,
}

/// Whether an imported block became the new best head or stayed on a side fork.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadRole {
    /// Imported on a non-best fork.
    Fork,
    /// Imported as the new best chain head.
    NewBest,
}

/// Serving-process RPC client backed by `RemoteBackend`, `RemoteCallExecutor`, and `SharedPageReader`.
pub struct RemoteClient {
    backend: Arc<RemoteBackend>,
    executor: RemoteCallExecutor,
    shared_page: Arc<SharedPageReader>,
    storage_notifications: StorageNotifications<Block>,
    unpin_tx: TracingUnboundedSender<UnpinWorkerMessage<Block>>,
    import_sinks: Mutex<Vec<TracingUnboundedSender<BlockImportNotification<Block>>>>,
    every_import_sinks: Mutex<Vec<TracingUnboundedSender<BlockImportNotification<Block>>>>,
    finality_sinks: Mutex<Vec<TracingUnboundedSender<FinalityNotification<Block>>>>,
}

impl RemoteClient {
    /// Creates a serving-process client sharing `backend`, `executor`, and `shared_page`.
    pub fn new(
        backend: Arc<RemoteBackend>,
        executor: RemoteCallExecutor,
        shared_page: Arc<SharedPageReader>,
    ) -> Self {
        let (unpin_tx, _unpin_rx) =
            mpsc::tracing_unbounded("remote-import-unpin", NOTIFICATION_WARNING_THRESHOLD);
        Self {
            backend,
            executor,
            shared_page,
            storage_notifications: StorageNotifications::new(None),
            unpin_tx,
            import_sinks: Mutex::new(Vec::new()),
            every_import_sinks: Mutex::new(Vec::new()),
            finality_sinks: Mutex::new(Vec::new()),
        }
    }

    /// Returns a reference to the read-only remote backend.
    pub const fn backend(&self) -> &Arc<RemoteBackend> {
        &self.backend
    }

    /// Returns a reference to the shared status page reader.
    pub const fn shared_page(&self) -> &Arc<SharedPageReader> {
        &self.shared_page
    }

    /// Returns `true` iff at least one storage-change subscription is currently registered.
    ///
    /// Probes `StorageNotifications::trigger` with an empty iterator: when no listeners exist,
    /// `trigger` returns before polling the iterator; when listeners exist, it polls once and
    /// returns without emitting an empty notification.
    pub fn has_storage_subscribers(&self) -> bool {
        has_storage_subscribers_in(&self.storage_notifications)
    }

    /// Fetches all paged `BlockChanges` for live imported blocks (new-best and side forks,
    /// matching stock) when storage subscribers exist, triggers storage notifications first, and
    /// then broadcasts the imported block notification.
    pub fn notify_block_import(
        &self,
        header: Header,
        origin: BlockOrigin,
        head_role: HeadRole,
        tree_route: Option<Arc<sp_blockchain::TreeRoute<Block>>>,
        sync: ImportSync,
    ) -> Result<(), BoundaryError> {
        let hash = header.hash();
        if sync == ImportSync::Live && self.has_storage_subscribers() {
            self.trigger_block_changes(&hash)?;
        }

        let notification = BlockImportNotification::new(
            hash,
            origin,
            header,
            head_role == HeadRole::NewBest,
            tree_route,
            self.unpin_tx.clone(),
        );

        broadcast_notification(&self.every_import_sinks, &notification);
        if sync == ImportSync::Live {
            broadcast_notification(&self.import_sinks, &notification);
        }
        Ok(())
    }

    /// Broadcasts a finality notification to active finality subscribers.
    pub fn notify_finality(&self, notification: &FinalityNotification<Block>) {
        broadcast_notification(&self.finality_sinks, notification);
    }

    fn trigger_block_changes(&self, block: &H256) -> Result<(), BoundaryError> {
        let mut top = Vec::new();
        let mut children: BTreeMap<Vec<u8>, ChildMutations> = BTreeMap::new();
        let mut cursor: Option<BlockChangesCursor> = None;
        // Bound: each page with `next.is_some()` must advance the cursor strictly.
        loop {
            let page = self
                .backend
                .boundary()
                .call(BlockChangesRequest { block: *block, cursor: cursor.clone() })?;
            top.extend(page.top);
            for (child, entries) in page.children {
                match children.entry(child) {
                    Entry::Occupied(mut slot) => slot.get_mut().entries.extend(entries),
                    Entry::Vacant(slot) => {
                        let _ = slot.insert(ChildMutations { entries });
                    }
                }
            }
            match page.next {
                None => break,
                Some(next) if cursor.as_ref() == Some(&next) => {
                    return Err(BoundaryError::Frame(FrameError::Malformed));
                }
                Some(next) => cursor = Some(next),
            }
        }
        self.storage_notifications.trigger(
            block,
            top.into_iter(),
            children.into_iter().map(|(child, batch)| (child, batch.entries.into_iter())),
        );
        Ok(())
    }
}

/// Probes `StorageNotifications::trigger` without emitting events to detect active listeners.
pub(crate) fn has_storage_subscribers_in(notifications: &StorageNotifications<Block>) -> bool {
    let mut active = false;
    notifications.trigger(
        &H256::zero(),
        core::iter::from_fn(|| {
            active = true;
            None::<(Vec<u8>, Option<Vec<u8>>)>
        }),
        core::iter::empty::<(Vec<u8>, core::iter::Empty<(Vec<u8>, Option<Vec<u8>>)>)>(),
    );
    active
}

fn broadcast_notification<T: Clone>(sinks: &Mutex<Vec<TracingUnboundedSender<T>>>, event: &T) {
    let mut guard = sinks.lock();
    guard.retain(|sink| sink.unbounded_send(event.clone()).is_ok());
}

impl fmt::Debug for RemoteClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteClient").finish_non_exhaustive()
    }
}

impl ProvideRuntimeApi<Block> for RemoteClient {
    type Api = <RuntimeApi as ConstructRuntimeApi<Block, Self>>::RuntimeApi;

    fn runtime_api(&self) -> ApiRef<'_, Self::Api> {
        <RuntimeApi as ConstructRuntimeApi<Block, Self>>::construct_runtime_api(self)
    }
}

impl CallApiAt<Block> for RemoteClient {
    type StateBackend = RemoteTrie;

    fn call_api_at(&self, params: CallApiAtParams<'_, Block>) -> Result<Vec<u8>, ApiError> {
        self.executor
            .contextual_call(
                params.at,
                params.function,
                &params.arguments,
                params.overlayed_changes,
                params.recorder,
                params.call_context,
                params.extensions,
            )
            .map_err(|error| ApiError::Application(Box::new(error)))
    }

    fn runtime_version_at(&self, at_hash: H256) -> Result<RuntimeVersion, ApiError> {
        self.executor
            .runtime_version(at_hash)
            .map_err(|error| ApiError::Application(Box::new(error)))
    }

    fn state_at(&self, at: H256) -> Result<Self::StateBackend, ApiError> {
        self.backend
            .state_at(at, TrieCacheContext::Untrusted)
            .map_err(|error| ApiError::Application(Box::new(error)))
    }

    fn initialize_extensions(&self, at: H256, extensions: &mut Extensions) -> Result<(), ApiError> {
        let Some(number) =
            self.number(at).map_err(|error| ApiError::Application(Box::new(error)))?
        else {
            return Err(ApiError::Application(Box::new(sp_blockchain::Error::UnknownBlock(
                format!("{at:?}"),
            ))));
        };
        extensions.merge(self.executor.execution_extensions().extensions(at, number));
        Ok(())
    }
}

impl ExecutorProvider<Block> for RemoteClient {
    type Executor = RemoteCallExecutor;

    fn executor(&self) -> &Self::Executor {
        &self.executor
    }

    fn execution_extensions(&self) -> &ExecutionExtensions<Block> {
        self.executor.execution_extensions()
    }
}

impl HeaderBackend<Block> for RemoteClient {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        self.backend.blockchain().header(hash)
    }

    fn info(&self) -> Info<Block> {
        self.backend.blockchain().info()
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        self.backend.blockchain().status(hash)
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.backend.blockchain().number(hash)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.backend.blockchain().hash(number)
    }
}

impl HeaderMetadata<Block> for RemoteClient {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> Result<CachedHeaderMetadata<Block>, Self::Error> {
        self.backend.blockchain().header_metadata(hash)
    }

    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.backend.blockchain().insert_header_metadata(hash, header_metadata);
    }

    fn remove_header_metadata(&self, hash: H256) {
        self.backend.blockchain().remove_header_metadata(hash);
    }
}

impl BlockBackend<Block> for RemoteClient {
    fn block_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        sp_blockchain::Backend::body(self.backend.blockchain(), hash)
    }

    fn block_indexed_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        sp_blockchain::Backend::block_indexed_body(self.backend.blockchain(), hash)
    }

    fn block(&self, hash: H256) -> sp_blockchain::Result<Option<SignedBlock<Block>>> {
        let Some(header) = self.header(hash)? else { return Ok(None) };
        let Some(extrinsics) = self.block_body(hash)? else { return Ok(None) };
        let justifications = self.justifications(hash)?;
        Ok(Some(SignedBlock { block: Block { header, extrinsics }, justifications }))
    }

    fn block_status(&self, hash: H256) -> sp_blockchain::Result<sp_consensus::BlockStatus> {
        match self
            .backend
            .try_state_availability(&hash)
            .map_err(BoundaryError::into_blockchain_error)?
        {
            StateAvailability::Available(_) => Ok(sp_consensus::BlockStatus::InChainWithState),
            StateAvailability::Discarded => Ok(sp_consensus::BlockStatus::InChainPruned),
            StateAvailability::Missing => Ok(sp_consensus::BlockStatus::Unknown),
        }
    }

    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        sp_blockchain::Backend::justifications(self.backend.blockchain(), hash)
    }

    fn block_hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.hash(number)
    }

    fn indexed_transaction(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        sp_blockchain::Backend::indexed_transaction(self.backend.blockchain(), hash)
    }

    fn requires_full_sync(&self) -> bool {
        false
    }
}

impl StorageProvider<Block, RemoteBackend> for RemoteClient {
    fn storage(&self, hash: H256, key: &StorageKey) -> sp_blockchain::Result<Option<StorageData>> {
        self.backend
            .boundary()
            .call(StateGetRequest { block: hash, child: None, key: key.0.clone() })
            .map(|value| value.map(StorageData))
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn storage_hash(&self, hash: H256, key: &StorageKey) -> sp_blockchain::Result<Option<H256>> {
        self.backend
            .boundary()
            .call(StateHashRequest { block: hash, child: None, key: key.0.clone() })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn storage_keys(
        &self,
        hash: H256,
        prefix: Option<&StorageKey>,
        start_key: Option<&StorageKey>,
    ) -> sp_blockchain::Result<KeysIter<RemoteTrie, Block>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        KeysIter::new(state, prefix, start_key)
    }

    fn storage_pairs(
        &self,
        hash: H256,
        prefix: Option<&StorageKey>,
        start_key: Option<&StorageKey>,
    ) -> sp_blockchain::Result<PairsIter<RemoteTrie, Block>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        PairsIter::new(state, prefix, start_key)
    }

    fn child_storage(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<StorageData>> {
        self.backend
            .boundary()
            .call(StateGetRequest {
                block: hash,
                child: Some(Vec::from(child_info.storage_key())),
                key: key.0.clone(),
            })
            .map(|value| value.map(StorageData))
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn child_storage_keys(
        &self,
        hash: H256,
        child_info: ChildInfo,
        prefix: Option<&StorageKey>,
        start_key: Option<&StorageKey>,
    ) -> sp_blockchain::Result<KeysIter<RemoteTrie, Block>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        KeysIter::new_child(state, child_info, prefix, start_key)
    }

    fn child_storage_hash(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<H256>> {
        self.backend
            .boundary()
            .call(StateHashRequest {
                block: hash,
                child: Some(Vec::from(child_info.storage_key())),
                key: key.0.clone(),
            })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn closest_merkle_value(
        &self,
        hash: H256,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<MerkleValue<H256>>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        state.closest_merkle_value(&key.0)
    }

    fn child_closest_merkle_value(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<MerkleValue<H256>>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        state.child_closest_merkle_value(child_info, &key.0)
    }
}

impl ProofProvider<Block> for RemoteClient {
    fn read_proof(
        &self,
        hash: H256,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        sp_state_machine::prove_read(state, keys)
            .map_err(|error| sp_blockchain::Error::Execution(Box::new(format!("{error}"))))
    }

    fn read_child_proof(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        sp_state_machine::prove_child_read(state, child_info, keys)
            .map_err(|error| sp_blockchain::Error::Execution(Box::new(format!("{error}"))))
    }

    fn execution_proof(
        &self,
        _hash: H256,
        _method: &str,
        _call_data: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, StorageProof)> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }

    fn read_proof_collection(
        &self,
        _hash: H256,
        _start_keys: &[Vec<u8>],
        _size_limit: usize,
    ) -> sp_blockchain::Result<(CompactProof, u32)> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }

    fn storage_collection(
        &self,
        _hash: H256,
        _start_key: &[Vec<u8>],
        _size_limit: usize,
    ) -> sp_blockchain::Result<Vec<(KeyValueStorageLevel, bool)>> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }

    fn verify_range_proof(
        &self,
        _root: H256,
        _proof: CompactProof,
        _start_keys: &[Vec<u8>],
    ) -> sp_blockchain::Result<(KeyValueStates, usize)> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }
}

impl BlockchainEvents<Block> for RemoteClient {
    fn import_notification_stream(&self) -> ImportNotifications<Block> {
        let (tx, rx) =
            mpsc::tracing_unbounded("remote-import-notifications", NOTIFICATION_WARNING_THRESHOLD);
        self.import_sinks.lock().push(tx);
        rx
    }

    fn every_import_notification_stream(&self) -> ImportNotifications<Block> {
        let (tx, rx) = mpsc::tracing_unbounded(
            "remote-every-import-notifications",
            NOTIFICATION_WARNING_THRESHOLD,
        );
        self.every_import_sinks.lock().push(tx);
        rx
    }

    fn finality_notification_stream(&self) -> FinalityNotifications<Block> {
        let (tx, rx) = mpsc::tracing_unbounded(
            "remote-finality-notifications",
            NOTIFICATION_WARNING_THRESHOLD,
        );
        self.finality_sinks.lock().push(tx);
        rx
    }

    fn storage_changes_notification_stream(
        &self,
        filter_keys: Option<&[StorageKey]>,
        child_filter_keys: Option<&[(StorageKey, Option<Vec<StorageKey>>)]>,
    ) -> sp_blockchain::Result<StorageEventStream<H256>> {
        Ok(self.storage_notifications.listen(filter_keys, child_filter_keys))
    }
}

/// Compile-time check confirming `RemoteClient::Api` exposes `Core` and `ApiExt`.
pub const fn assert_runtime_api_bounds<A: Core<Block> + ApiExt<Block>>() {}
