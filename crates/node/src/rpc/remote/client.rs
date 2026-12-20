//! Serving-process `RemoteClient` implementing all nine `sc_service::gen_rpc_module` traits.

use core::fmt;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
#[cfg(target_os = "linux")]
use sc_client_api::backend::FinalizeSummary;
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
#[cfg(target_os = "linux")]
use shukuzo_workers::shared_page::Snapshot;
use sp_api::{
    ApiError, ApiExt, ApiRef, CallApiAt, CallApiAtParams, ConstructRuntimeApi, Core,
    ProvideRuntimeApi,
};
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderMetadata, Info};
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_externalities::Extensions;
use sp_runtime::generic::{BlockId, SignedBlock};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, KeyValueStates, KeyValueStorageLevel, StorageProof};
use sp_storage::{ChildInfo, StorageData, StorageKey};
use sp_trie::{CompactProof, MerkleValue};
use sp_version::RuntimeVersion;
use tokio::sync::broadcast;

use crate::boundary::BoundaryError;
#[cfg(target_os = "linux")]
use crate::boundary::OnFatal;
use crate::boundary::wire::{
    BlockChangesCursor, BlockChangesRequest, StateAvailability, StateGetRequest, StateHashRequest,
};
#[cfg(target_os = "linux")]
use crate::boundary::wire::{
    BlockImportRecord, ChainEventKind, ChainEventsRequest, HeaderRequest, WireBlockchainError,
    WireError,
};
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie};
use crate::rpc::remote::executor::RemoteCallExecutor;
#[cfg(target_os = "linux")]
use crate::rpc::remote::services::{RemotePool, RemoteSystem};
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

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakeSource {
    SharedPage,
    Watcher,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct DomainFlags(u8);

/// Capacity of the best-head broadcast channel driving Ethereum `newHeads` and `logs` subscriptions.
const BEST_HEAD_ANNOUNCEMENTS: usize = 64;

#[cfg(target_os = "linux")]
impl DomainFlags {
    const FORMS: u8 = 1 << 0;
    const POOL_UPDATE: u8 = 1 << 1;
    const CHAIN: u8 = 1 << 2;
    const POOL_READY: u8 = 1 << 3;
    const POOL_STATUSES: u8 = 1 << 4;
    const SYNC: u8 = 1 << 5;

    const fn contains(self, flag: u8) -> bool {
        (self.0 & flag) == flag
    }

    fn set(&mut self, flag: u8) {
        self.0 |= flag;
    }
}

#[cfg(target_os = "linux")]
pub(crate) struct ChainTracker {
    chain_seq: u64,
    pool_seq: u64,
    status_seq: u64,
    sync_seq: u64,
    ready_revision: u64,
    pool_maintained: Option<(u32, H256)>,
    forms_seq: u64,
    best_hash: H256,
    finalized_hash: H256,
}

#[cfg(target_os = "linux")]
impl ChainTracker {
    pub(crate) fn from_snapshot(snapshot: &Snapshot) -> Self {
        Self {
            chain_seq: snapshot.chain_seq,
            pool_seq: snapshot.pool_seq,
            status_seq: snapshot.status_seq,
            sync_seq: snapshot.sync_seq,
            ready_revision: snapshot.ready_revision,
            pool_maintained: snapshot
                .pool_maintained()
                .map(|(number, hash)| (number, H256::from(hash))),
            forms_seq: snapshot.forms_seq,
            best_hash: H256::from(snapshot.best_hash),
            finalized_hash: H256::from(snapshot.finalized_hash),
        }
    }

    fn advance_chain_to(&mut self, seq: u64, snapshot: &Snapshot) {
        self.chain_seq = seq.max(snapshot.chain_seq);
        self.best_hash = H256::from(snapshot.best_hash);
        self.finalized_hash = H256::from(snapshot.finalized_hash);
    }
}

#[cfg(target_os = "linux")]
enum ChainOutcome {
    Delivered,
    Lagged,
}

#[cfg(target_os = "linux")]
enum RouteOutcome<T> {
    Found(T),
    Lagged,
}

/// Handle to the dedicated OS thread draining `SharedPageReader::wakeup_fd()` and `RemotePool::wait_for_watcher()`.
#[cfg(target_os = "linux")]
#[clippy::has_significant_drop]
pub struct WakeupThread {
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<Result<(), BoundaryError>>>,
}

#[cfg(target_os = "linux")]
impl WakeupThread {
    /// Signals the wakeup thread to exit and joins it, returning its completion status.
    pub fn stop(mut self) -> Result<(), BoundaryError> {
        self.shutdown = None;
        match self.handle.take() {
            Some(handle) => handle.join().expect("remote wakeup thread panicked unexpectedly"),
            None => Ok(()),
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for WakeupThread {
    fn drop(&mut self) {
        self.shutdown = None;
        if let Some(handle) = self.handle.take() {
            let (Ok(_) | Err(_)) = handle.join();
        }
    }
}

#[cfg(target_os = "linux")]
impl fmt::Debug for WakeupThread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WakeupThread").field("running", &self.handle.is_some()).finish()
    }
}

/// Serving-process RPC client backed by `RemoteBackend`, `RemoteCallExecutor`, and `SharedPageReader`.
pub struct RemoteClient {
    backend: Arc<RemoteBackend>,
    executor: RemoteCallExecutor,
    shared_page: Arc<SharedPageReader>,
    storage_notifications: RwLock<StorageNotifications<Block>>,
    unpin_tx: TracingUnboundedSender<UnpinWorkerMessage<Block>>,
    import_sinks: Mutex<Vec<TracingUnboundedSender<BlockImportNotification<Block>>>>,
    every_import_sinks: Mutex<Vec<TracingUnboundedSender<BlockImportNotification<Block>>>>,
    finality_sinks: Mutex<Vec<TracingUnboundedSender<FinalityNotification<Block>>>>,
    best_head_tx: Mutex<broadcast::Sender<(u32, H256)>>,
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
        let (best_head_tx, _) = broadcast::channel(BEST_HEAD_ANNOUNCEMENTS);
        Self {
            backend,
            executor,
            shared_page,
            storage_notifications: RwLock::new(StorageNotifications::new(None)),
            unpin_tx,
            import_sinks: Mutex::new(Vec::new()),
            every_import_sinks: Mutex::new(Vec::new()),
            finality_sinks: Mutex::new(Vec::new()),
            best_head_tx: Mutex::new(best_head_tx),
        }
    }

    /// Subscribes to best-head `(number, hash)` updates and returns the current best head.
    pub fn subscribe_best_heads(&self) -> ((u32, H256), broadcast::Receiver<(u32, H256)>) {
        let receiver = self.best_head_tx.lock().subscribe();
        let snap = self.shared_page.snapshot();
        ((snap.best_number, H256(snap.best_hash)), receiver)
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
        has_storage_subscribers_in(&self.storage_notifications.read())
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

        let number = header.number;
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
        if head_role == HeadRole::NewBest {
            // reason: no active best-head subscriber is normal when no Ethereum subscription is open.
            self.best_head_tx.lock().send((number, hash)).map(|_| ()).unwrap_or(());
        }
        Ok(())
    }

    /// Broadcasts a finality notification to active finality subscribers.
    pub fn notify_finality(&self, notification: &FinalityNotification<Block>) {
        broadcast_notification(&self.finality_sinks, notification);
    }

    /// Spawns a dedicated OS thread that owns `SharedPageReader::wakeup_fd()` and `RemotePool::wait_for_watcher()`.
    ///
    /// Running the drain loop on its own OS thread rather than on the serving Tokio runtime
    /// guarantees `notify_forms_ready` can never be starved if runtime calls park waiting for
    /// a newly upgraded form to compile. Any non-pruning dispatch error invokes `on_fatal` with
    /// the exact boundary error so the serving process exits cleanly for supervisor respawn
    /// instead of leaving form waiters parked indefinitely.
    #[cfg(target_os = "linux")]
    pub fn spawn_wakeup_thread(
        self: &Arc<Self>,
        pool: Arc<RemotePool>,
        system: Arc<RemoteSystem>,
        on_fatal: OnFatal,
    ) -> Result<WakeupThread, BoundaryError> {
        let initial = self.shared_page.snapshot();
        system.notify_sync_update(&initial);
        self.executor.notify_forms_ready(initial.forms_seq);
        let tracker = ChainTracker::from_snapshot(&initial);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let wakeup = WakeupLoop { client: Arc::clone(self), pool, system, on_fatal, tracker };
        #[expect(
            clippy::disallowed_methods,
            reason = "WakeupThread owns and joins its dedicated OS thread on stop and drop"
        )]
        let handle = std::thread::Builder::new()
            .name(String::from("remote-wakeup"))
            .stack_size(crate::rpc::server::RPC_THREAD_STACK_BYTES)
            .spawn(move || runtime.block_on(run_wakeup_loop(wakeup, shutdown_receiver)))
            .map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;
        Ok(WakeupThread { shutdown: Some(shutdown_sender), handle: Some(handle) })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn dispatch_snapshot(
        &self,
        tracker: &mut ChainTracker,
        snapshot: &Snapshot,
        pool: &RemotePool,
        system: &RemoteSystem,
        source: WakeSource,
    ) -> Result<(), BoundaryError> {
        let pending = pending_domains(tracker, snapshot, source);

        if pending.contains(DomainFlags::SYNC) {
            system.notify_sync_update(snapshot);
            tracker.sync_seq = snapshot.sync_seq;
        }
        if pending.contains(DomainFlags::FORMS) {
            self.executor.notify_forms_ready(snapshot.forms_seq);
            tracker.forms_seq = snapshot.forms_seq;
        }
        if pending.contains(DomainFlags::POOL_UPDATE) {
            pool.notify_pool_update();
            tracker.ready_revision = snapshot.ready_revision;
            tracker.pool_maintained =
                snapshot.pool_maintained().map(|(number, hash)| (number, H256::from(hash)));
        }
        if pending.contains(DomainFlags::CHAIN) {
            self.dispatch_chain_events(tracker, snapshot)?;
        }
        if pending.contains(DomainFlags::POOL_READY) {
            let _ = pool.poll_ready()?;
            tracker.pool_seq = snapshot.pool_seq;
        }
        if pending.contains(DomainFlags::POOL_STATUSES) {
            pool.poll_statuses()?;
            tracker.status_seq = snapshot.status_seq;
        }

        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn has_chain_subscribers(&self) -> bool {
        if !self.import_sinks.lock().is_empty()
            || !self.every_import_sinks.lock().is_empty()
            || self.best_head_tx.lock().receiver_count() > 0
        {
            return true;
        }
        !self.finality_sinks.lock().is_empty() || self.has_storage_subscribers()
    }

    #[cfg(target_os = "linux")]
    fn close_chain_subscriptions(&self) {
        self.import_sinks.lock().clear();
        self.every_import_sinks.lock().clear();
        self.finality_sinks.lock().clear();
        let (fresh, _) = broadcast::channel(BEST_HEAD_ANNOUNCEMENTS);
        *self.best_head_tx.lock() = fresh;
        *self.storage_notifications.write() = StorageNotifications::new(None);
    }

    #[cfg(target_os = "linux")]
    fn lag_chain_subscriptions(&self, tracker: &mut ChainTracker, seq: u64, snapshot: &Snapshot) {
        self.close_chain_subscriptions();
        tracker.advance_chain_to(seq, snapshot);
    }

    #[cfg(target_os = "linux")]
    fn dispatch_chain_events(
        &self,
        tracker: &mut ChainTracker,
        snapshot: &Snapshot,
    ) -> Result<(), BoundaryError> {
        if !self.has_chain_subscribers() {
            tracker.advance_chain_to(snapshot.chain_seq, snapshot);
            return Ok(());
        }

        // Bound: each `has_more` page must strictly advance `since_chain_seq`.
        loop {
            let since_chain_seq = tracker.chain_seq;
            let reply = self.backend.boundary().call(ChainEventsRequest { since_chain_seq })?;
            if since_chain_seq.saturating_add(1) < reply.earliest_seq {
                self.lag_chain_subscriptions(tracker, reply.seq, snapshot);
                return Ok(());
            }

            for record in reply.entries {
                let status = match record.event {
                    ChainEventKind::Imported(import) => {
                        self.deliver_imported_event(tracker, &import)?
                    }
                    ChainEventKind::Finalized { hash, number: _, stale_heads } => {
                        self.deliver_finalized_event(tracker, &hash, stale_heads)?
                    }
                };
                if matches!(status, ChainOutcome::Lagged) {
                    self.lag_chain_subscriptions(tracker, reply.seq, snapshot);
                    return Ok(());
                }
                tracker.chain_seq = record.seq;
            }
            tracker.chain_seq = reply.seq;

            if !reply.has_more {
                return Ok(());
            }
            if reply.seq <= since_chain_seq {
                return Err(BoundaryError::Frame(FrameError::Malformed));
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn deliver_imported_event(
        &self,
        tracker: &mut ChainTracker,
        import: &BlockImportRecord,
    ) -> Result<ChainOutcome, BoundaryError> {
        let header =
            match self.backend.boundary().call(HeaderRequest { block: BlockId::Hash(import.hash) })
            {
                Ok(Some(header)) => header,
                Ok(None) => return Ok(ChainOutcome::Lagged),
                Err(error) if is_block_gone(&error) => return Ok(ChainOutcome::Lagged),
                Err(error) => return Err(error),
            };
        let RouteOutcome::Found(tree_route) =
            self.compute_import_tree_route(&tracker.best_hash, import)
        else {
            return Ok(ChainOutcome::Lagged);
        };
        let sync = if import.is_major_syncing { ImportSync::MajorSync } else { ImportSync::Live };
        let head_role = if import.is_new_best { HeadRole::NewBest } else { HeadRole::Fork };
        let origin = BlockOrigin::from(import.origin);
        match self.notify_block_import(header, origin, head_role, tree_route, sync) {
            Ok(()) => {}
            Err(error) if is_block_gone(&error) => return Ok(ChainOutcome::Lagged),
            Err(error) => return Err(error),
        }
        if import.is_new_best {
            tracker.best_hash = import.hash;
        }
        Ok(ChainOutcome::Delivered)
    }

    #[cfg(target_os = "linux")]
    fn compute_import_tree_route(
        &self,
        prev_best: &H256,
        import: &BlockImportRecord,
    ) -> RouteOutcome<Option<Arc<sp_blockchain::TreeRoute<Block>>>> {
        if !import.is_new_best {
            return RouteOutcome::Found(None);
        }
        if *prev_best == H256::zero() || *prev_best == import.parent || *prev_best == import.hash {
            return RouteOutcome::Found(None);
        }
        match sp_blockchain::tree_route(self.backend.blockchain(), *prev_best, import.parent) {
            Ok(route) => RouteOutcome::Found(Some(Arc::new(route))),
            Err(_) => RouteOutcome::Lagged,
        }
    }

    #[cfg(target_os = "linux")]
    fn deliver_finalized_event(
        &self,
        tracker: &mut ChainTracker,
        hash: &H256,
        stale_heads: Vec<H256>,
    ) -> Result<ChainOutcome, BoundaryError> {
        let header =
            match self.backend.boundary().call(HeaderRequest { block: BlockId::Hash(*hash) }) {
                Ok(Some(header)) => header,
                Ok(None) => return Ok(ChainOutcome::Lagged),
                Err(error) if is_block_gone(&error) => return Ok(ChainOutcome::Lagged),
                Err(error) => return Err(error),
            };
        let RouteOutcome::Found(finalized) = self.finalized_route(&tracker.finalized_hash, hash)
        else {
            return Ok(ChainOutcome::Lagged);
        };
        let summary = FinalizeSummary { header, finalized, stale_heads };
        let notification = FinalityNotification::from_summary(summary, self.unpin_tx.clone());
        self.notify_finality(&notification);
        tracker.finalized_hash = *hash;
        Ok(ChainOutcome::Delivered)
    }

    #[cfg(target_os = "linux")]
    fn finalized_route(&self, prev_finalized: &H256, hash: &H256) -> RouteOutcome<Vec<H256>> {
        if *prev_finalized == H256::zero() || *prev_finalized == *hash {
            return RouteOutcome::Found(vec![*hash]);
        }
        let Ok(route) =
            sp_blockchain::tree_route(self.backend.blockchain(), *prev_finalized, *hash)
        else {
            return RouteOutcome::Lagged;
        };
        if !route.retracted().is_empty() || route.enacted().is_empty() {
            return RouteOutcome::Lagged;
        }
        RouteOutcome::Found(route.enacted().iter().map(|entry| entry.hash).collect())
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
        self.storage_notifications.read().trigger(
            block,
            top.into_iter(),
            children.into_iter().map(|(child, batch)| (child, batch.entries.into_iter())),
        );
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn pending_domains(tracker: &ChainTracker, snapshot: &Snapshot, source: WakeSource) -> DomainFlags {
    let mut flags = DomainFlags::default();
    let chain = snapshot.chain_seq != tracker.chain_seq;
    let maintained = snapshot.pool_maintained().map(|(number, hash)| (number, H256::from(hash)));
    if snapshot.sync_seq != tracker.sync_seq {
        flags.set(DomainFlags::SYNC);
    }
    if snapshot.forms_seq != tracker.forms_seq {
        flags.set(DomainFlags::FORMS);
    }
    if chain
        || snapshot.ready_revision != tracker.ready_revision
        || maintained != tracker.pool_maintained
    {
        flags.set(DomainFlags::POOL_UPDATE);
    }
    if chain {
        flags.set(DomainFlags::CHAIN);
    }
    if snapshot.pool_seq != tracker.pool_seq {
        flags.set(DomainFlags::POOL_READY);
    }
    if source == WakeSource::Watcher || snapshot.status_seq != tracker.status_seq {
        flags.set(DomainFlags::POOL_STATUSES);
    }
    flags
}

#[cfg(target_os = "linux")]
const fn is_block_gone(error: &BoundaryError) -> bool {
    matches!(
        error,
        BoundaryError::Remote(
            WireError::StateDiscarded { hash: _ }
                | WireError::Blockchain(
                    WireBlockchainError::UnknownBlock(_) | WireBlockchainError::MissingHeader(_)
                )
        )
    )
}

#[cfg(target_os = "linux")]
enum WakeReason {
    EventFd,
    Watcher,
    Shutdown,
}

#[cfg(target_os = "linux")]
struct WakeupLoop {
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    system: Arc<RemoteSystem>,
    on_fatal: OnFatal,
    tracker: ChainTracker,
}

#[cfg(target_os = "linux")]
async fn run_wakeup_loop(
    mut wakeup: WakeupLoop,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), BoundaryError> {
    match run_wakeup_inner(&mut wakeup, &mut shutdown).await {
        Ok(()) => Ok(()),
        Err(error) => {
            (wakeup.on_fatal)(&error);
            if matches!(error, BoundaryError::Frame(FrameError::Closed)) {
                Ok(())
            } else {
                Err(error)
            }
        }
    }
}

#[cfg(target_os = "linux")]
async fn run_wakeup_inner(
    wakeup: &mut WakeupLoop,
    shutdown: &mut tokio::sync::oneshot::Receiver<()>,
) -> Result<(), BoundaryError> {
    #[expect(
        deprecated,
        reason = "tokio 1.53 deprecates AsyncFd::with_interest in favor of unsafe register_with_interest; shukuzo-node forbids unsafe_code and BorrowedFd keeps the wakeup fd open for the AsyncFd lifetime"
    )]
    let async_fd = tokio::io::unix::AsyncFd::with_interest(
        wakeup.client.shared_page.wakeup_fd(),
        tokio::io::Interest::READABLE,
    )
    .map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;

    drain_wakeup_fd(&wakeup.client.shared_page)?;
    wakeup.client.dispatch_snapshot(
        &mut wakeup.tracker,
        &wakeup.client.shared_page.snapshot(),
        &wakeup.pool,
        &wakeup.system,
        WakeSource::SharedPage,
    )?;

    // Bound: exits when shutdown is signaled or a boundary error terminates the loop.
    loop {
        match await_wakeup(&async_fd, &wakeup.pool, shutdown).await? {
            WakeReason::Shutdown => return Ok(()),
            WakeReason::EventFd => {
                drain_wakeup_fd(&wakeup.client.shared_page)?;
                wakeup.client.dispatch_snapshot(
                    &mut wakeup.tracker,
                    &wakeup.client.shared_page.snapshot(),
                    &wakeup.pool,
                    &wakeup.system,
                    WakeSource::SharedPage,
                )?;
            }
            WakeReason::Watcher => {
                wakeup.client.dispatch_snapshot(
                    &mut wakeup.tracker,
                    &wakeup.client.shared_page.snapshot(),
                    &wakeup.pool,
                    &wakeup.system,
                    WakeSource::Watcher,
                )?;
            }
        }
    }
}

#[cfg(target_os = "linux")]
async fn await_wakeup(
    async_fd: &tokio::io::unix::AsyncFd<std::os::fd::BorrowedFd<'_>>,
    pool: &RemotePool,
    shutdown: &mut tokio::sync::oneshot::Receiver<()>,
) -> Result<WakeReason, BoundaryError> {
    tokio::select! {
        biased;
        Ok(()) | Err(_) = &mut *shutdown => Ok(WakeReason::Shutdown),
        ready = async_fd.readable() => {
            let mut guard = ready.map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;
            guard.clear_ready();
            Ok(WakeReason::EventFd)
        }
        () = pool.wait_for_watcher() => Ok(WakeReason::Watcher),
    }
}

#[cfg(target_os = "linux")]
fn errno_to_boundary(errno: rustix::io::Errno) -> BoundaryError {
    BoundaryError::Frame(FrameError::Io(std::io::Error::from_raw_os_error(errno.raw_os_error())))
}

#[cfg(target_os = "linux")]
fn drain_wakeup_fd(shared_page: &SharedPageReader) -> Result<(), BoundaryError> {
    shared_page.drain_wakeup().map_err(errno_to_boundary)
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

fn map_api_error(error: sp_blockchain::Error) -> ApiError {
    if let sp_blockchain::Error::UnknownBlock(message) = error {
        ApiError::UnknownBlock(message)
    } else {
        ApiError::Application(Box::new(error))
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
            .map_err(map_api_error)
    }

    fn runtime_version_at(&self, at_hash: H256) -> Result<RuntimeVersion, ApiError> {
        self.executor.runtime_version(at_hash).map_err(map_api_error)
    }

    fn state_at(&self, at: H256) -> Result<Self::StateBackend, ApiError> {
        self.backend.state_at(at, TrieCacheContext::Untrusted).map_err(map_api_error)
    }

    fn initialize_extensions(&self, at: H256, extensions: &mut Extensions) -> Result<(), ApiError> {
        let Some(number) = self.number(at).map_err(map_api_error)? else {
            return Err(ApiError::UnknownBlock(format!(
                "Expect block number from id: {}",
                BlockId::<Block>::Hash(at)
            )));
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
        let db = state.as_trie_backend().backend_storage().clone();
        match sp_state_machine::prove_read(state, keys) {
            Ok(proof) => Ok(proof),
            Err(error) => match db.take_blockchain_error() {
                Some(blockchain_error) => Err(blockchain_error),
                None => Err(sp_blockchain::Error::Execution(Box::new(format!("{error}")))),
            },
        }
    }

    fn read_child_proof(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        let db = state.as_trie_backend().backend_storage().clone();
        match sp_state_machine::prove_child_read(state, child_info, keys) {
            Ok(proof) => Ok(proof),
            Err(error) => match db.take_blockchain_error() {
                Some(blockchain_error) => Err(blockchain_error),
                None => Err(sp_blockchain::Error::Execution(Box::new(format!("{error}")))),
            },
        }
    }

    fn execution_proof(
        &self,
        hash: H256,
        method: &str,
        call_data: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, StorageProof)> {
        self.executor.prove_execution(hash, method, call_data)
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
        Ok(self.storage_notifications.read().listen(filter_keys, child_filter_keys))
    }
}

/// Compile-time check confirming `RemoteClient::Api` exposes `Core` and `ApiExt`.
pub const fn assert_runtime_api_bounds<A: Core<Block> + ApiExt<Block>>() {}
