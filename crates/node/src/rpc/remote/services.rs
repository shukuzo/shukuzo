//! Serving-process `RemotePool`, `RemoteKeystore`, `RemoteSystem`, and `RemoteManualSeal`.

use core::fmt;
use core::pin::Pin;
use core::time::Duration;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::StreamExt as _;
use futures::channel::mpsc::{self, UnboundedSender};
use futures::channel::oneshot;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_consensus_manual_seal::rpc::{CreatedBlock, EngineCommand};
use sc_rpc::system::{self, Health, NodeRole, PeerInfo, SyncState};
use sc_rpc_api::UnsafeRpcError;
use sc_transaction_pool_api::{
    ChainEvent, ImportNotificationStream, InPoolTransaction, MaintainedTransactionPool, PoolStatus,
    ReadyTransactions, TransactionPool, TransactionStatus, TransactionStatusStreamFor,
    TxInvalidityReportMap,
};
use sc_utils::mpsc::TracingUnboundedReceiver;
use shukuzo_core::block::Block;
use shukuzo_store::frame::FrameError;
use shukuzo_workers::shared_page::SharedPageReader;
use sp_core::crypto::{ByteArray, KeyTypeId};
use sp_core::{H256, ecdsa, ed25519, sr25519};
use sp_keystore::Keystore;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionPriority, TransactionSource, TransactionTag,
    TransactionValidityError,
};
use tokio::sync::{Notify, Semaphore, broadcast, watch};

use crate::boundary::wire::{
    InvalidityKind, KeyScheme, KeystoreGenerateNewRequest, KeystoreHasKeysRequest,
    KeystoreInsertRequest, KeystorePublicKeysRequest, KeystoreRawKeysRequest, KeystoreSignRequest,
    ManualSealCreateBlockRequest, ManualSealFinalizeBlockRequest, MetricsGatherRequest,
    NodeStatusRequest, Operation, PoolReadyRequest, PoolRemoveRequest, PoolSnapshotReply,
    PoolSnapshotRequest, PoolStatusesRequest, PoolSubmitRequest, PooledTransaction, ReadyPromotion,
    SystemAddLogFilterRequest, SystemAddReservedPeerRequest, SystemError,
    SystemLocalListenAddressesRequest, SystemLocalPeerIdRequest, SystemNetworkStateRequest,
    SystemNodeRolesRequest, SystemPeersRequest, SystemRemoveReservedPeerRequest,
    SystemReservedPeersRequest, SystemResetLogFilterRequest, SystemSyncStateReply,
    SystemSyncStateRequest, TxStatusOutcome, TxStatusRecord, WireError, WireTransactionSource,
};
use crate::boundary::{self, BoundaryClient, BoundaryError};
use crate::{blocking, pool};

/// Byte length of a prehashed ECDSA signing digest.
const PREHASH_BYTES: usize = 32;

/// One decoded ready-queue promotion fanned out to Ethereum pending subscriptions and filters.
#[derive(Debug, Clone)]
pub struct ReadyEvent {
    /// Substrate transaction hash.
    pub hash: H256,
    /// Native block hash at which the transaction was validated as ready.
    pub at: H256,
    /// Decoded opaque extrinsic bytes.
    pub extrinsic: Arc<OpaqueExtrinsic>,
}

impl ReadyEvent {
    fn try_from_wire(wire: &ReadyPromotion) -> Result<Self, BoundaryError> {
        let extrinsic = OpaqueExtrinsic::from_bytes(&wire.extrinsic)
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        Ok(Self { hash: wire.hash, at: wire.at, extrinsic: Arc::new(extrinsic) })
    }
}

/// Validated native block hash, ready revision, and transactions captured from one pool publication.
#[derive(Debug, Clone)]
pub struct PoolInventory {
    /// Native block hash at which the transactions were validated.
    pub at: H256,
    /// Monotonic pool ready-queue revision for this publication.
    pub ready_revision: u64,
    /// Ordered transactions from that publication.
    pub transactions: Vec<Arc<RemoteTransaction>>,
}

/// Outcome of one `RemotePool::poll_ready` round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadyPoll {
    /// Number of newly-ready transactions fanned out.
    pub delivered: usize,
    /// `true` when the bounded ready log evicted entries before `since_seq + 1` and existing
    /// ready-broadcast subscribers were closed to signal lag.
    pub lagged: bool,
}

/// Transaction record held by `RemotePool` snapshots and removal replies.
#[derive(Debug, Clone)]
pub struct RemoteTransaction {
    hash: H256,
    data: Arc<OpaqueExtrinsic>,
    priority: TransactionPriority,
    longevity: u64,
    requires: Vec<TransactionTag>,
    provides: Vec<TransactionTag>,
    propagate: bool,
}

const _: () = assert!(
    size_of::<RemoteTransaction>() <= 128,
    "RemoteTransaction stays compact inside cached pool snapshot vectors"
);

impl RemoteTransaction {
    /// Converts a wire `PooledTransaction` into a `RemoteTransaction`.
    pub fn try_from_wire(wire: PooledTransaction) -> Result<Self, BoundaryError> {
        let data = OpaqueExtrinsic::from_bytes(&wire.extrinsic)
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        Ok(Self {
            hash: wire.hash,
            data: Arc::new(data),
            priority: wire.priority,
            longevity: wire.longevity,
            requires: wire.requires,
            provides: wire.provides,
            propagate: wire.propagate,
        })
    }
}

impl InPoolTransaction for RemoteTransaction {
    type Transaction = Arc<OpaqueExtrinsic>;
    type Hash = H256;

    fn data(&self) -> &Self::Transaction {
        &self.data
    }

    fn hash(&self) -> &Self::Hash {
        &self.hash
    }

    fn priority(&self) -> &TransactionPriority {
        &self.priority
    }

    fn longevity(&self) -> &u64 {
        &self.longevity
    }

    fn requires(&self) -> &[TransactionTag] {
        &self.requires
    }

    fn provides(&self) -> &[TransactionTag] {
        &self.provides
    }

    fn is_propagable(&self) -> bool {
        self.propagate
    }
}

/// Iterator over ready transactions returned by `RemotePool::ready`.
#[derive(Debug)]
pub struct RemoteReadyIterator {
    inner: std::vec::IntoIter<Arc<RemoteTransaction>>,
}

impl Iterator for RemoteReadyIterator {
    type Item = Arc<RemoteTransaction>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

impl ReadyTransactions for RemoteReadyIterator {
    fn report_invalid(&mut self, _tx: &Self::Item) {}
}

struct CachedSnapshot {
    ready_revision: u64,
    at: Option<H256>,
    ready: Vec<Arc<RemoteTransaction>>,
    future: Vec<RemoteTransaction>,
}

impl CachedSnapshot {
    fn try_from_reply(reply: PoolSnapshotReply) -> Result<Self, BoundaryError> {
        let mut ready = Vec::with_capacity(reply.ready.len());
        for entry in reply.ready {
            ready.push(Arc::new(RemoteTransaction::try_from_wire(entry)?));
        }
        let mut future = Vec::with_capacity(reply.future.len());
        for entry in reply.future {
            future.push(RemoteTransaction::try_from_wire(entry)?);
        }
        Ok(Self { ready_revision: reply.ready_revision, at: reply.at, ready, future })
    }
}

struct Watcher {
    hash: H256,
    next_index: u64,
    sink: UnboundedSender<TransactionStatus<H256, H256>>,
}

struct PoolCache {
    next_watcher_id: u64,
    watchers: BTreeMap<u64, Watcher>,
    cached_snapshot: Option<Arc<CachedSnapshot>>,
    ready_cursor: u64,
    ready_tx: broadcast::Sender<ReadyEvent>,
    import_sinks: Vec<mpsc::Sender<H256>>,
}

/// Serving-process transaction pool forwarding submissions, status polls, and snapshots over the boundary.
pub struct RemotePool {
    client: BoundaryClient,
    shared_page: Arc<SharedPageReader>,
    cache: Arc<Mutex<PoolCache>>,
    watcher_notify: Arc<Notify>,
    pool_notify: Notify,
}

impl RemotePool {
    /// Creates a remote pool sharing `client` and `shared_page`.
    pub fn new(client: BoundaryClient, shared_page: Arc<SharedPageReader>) -> Self {
        let ready_cursor = shared_page.snapshot().pool_seq;
        let (ready_tx, _) = broadcast::channel(pool::ANNOUNCEMENTS);
        let cache = PoolCache {
            next_watcher_id: 0,
            watchers: BTreeMap::new(),
            cached_snapshot: None,
            ready_cursor,
            ready_tx,
            import_sinks: Vec::new(),
        };
        Self {
            client,
            shared_page,
            cache: Arc::new(Mutex::new(cache)),
            watcher_notify: Arc::new(Notify::new()),
            pool_notify: Notify::new(),
        }
    }

    /// Subscribes to newly-ready transaction promotions for Ethereum pending subscriptions and filters.
    pub fn subscribe_ready(&self) -> broadcast::Receiver<ReadyEvent> {
        self.cache.lock().ready_tx.subscribe()
    }

    /// Wakes callers waiting on `pool_maintained` after the shared status page publishes a pool update.
    pub fn notify_pool_update(&self) {
        self.pool_notify.notify_waiters();
    }

    /// Awaits registration of a new transaction watcher so the wakeup task polls immediately
    /// without waiting for a subsequent `eventfd` edge.
    pub async fn wait_for_watcher(&self) {
        self.watcher_notify.notified().await;
    }

    /// Returns ready transactions in execution order from the latest pool publication.
    pub fn ready_transactions(&self) -> Result<Vec<Arc<RemoteTransaction>>, BoundaryError> {
        Ok(self.try_cached_snapshot()?.ready.clone())
    }

    /// Returns the native block hash and all ready + future transactions from one pool publication,
    /// or `None` when the pool is parked.
    pub fn inventory(&self) -> Result<Option<PoolInventory>, BoundaryError> {
        let snapshot = self.try_cached_snapshot()?;
        let Some(at) = snapshot.at else { return Ok(None) };
        let mut transactions = Vec::with_capacity(snapshot.ready.len() + snapshot.future.len());
        transactions.extend(snapshot.ready.iter().cloned());
        transactions.extend(snapshot.future.iter().cloned().map(Arc::new));
        Ok(Some(PoolInventory { at, ready_revision: snapshot.ready_revision, transactions }))
    }

    /// Waits locally on the shared page until the pool maintains `at` (or `timeout` elapses),
    /// then reads a non-waiting `PoolSnapshot` and returns ready transactions only if validated at `at`
    /// (or an empty inventory when the pool is parked with zero transactions).
    pub async fn ready_for_block(
        &self,
        at: &H256,
        timeout: Option<Duration>,
    ) -> Result<Option<PoolInventory>, BoundaryError> {
        self.wait_for_maintained(at, timeout).await;
        let snapshot = self.cached_snapshot_async().await?;
        match snapshot.at {
            Some(validated_at) if validated_at == *at => Ok(Some(PoolInventory {
                at: validated_at,
                ready_revision: snapshot.ready_revision,
                transactions: snapshot.ready.clone(),
            })),
            None if snapshot.ready.is_empty() && snapshot.future.is_empty() => {
                Ok(Some(PoolInventory {
                    at: *at,
                    ready_revision: snapshot.ready_revision,
                    transactions: Vec::new(),
                }))
            }
            Some(_) | None => Ok(None),
        }
    }

    /// Polls per-transaction `PoolStatuses` records for all watched transactions, deduplicating
    /// hashes across all watchers before chunking at `DEFAULT_POOL_COUNT`.
    ///
    /// Watchers whose client sinks closed remain active until their terminal status (or explicit
    /// `TxStatusOutcome::Missing`) so the node frees every watched record without leaking.
    pub fn poll_statuses(&self) -> Result<(), BoundaryError> {
        let deduplicated = {
            let cache = self.cache.lock();
            deduplicate_watchers(&cache.watchers)
        };
        if deduplicated.is_empty() {
            return Ok(());
        }

        let (chunks, remainder) = deduplicated.as_chunks::<{ boundary::DEFAULT_POOL_COUNT }>();
        for chunk in chunks {
            self.poll_status_chunk(chunk)?;
        }
        if !remainder.is_empty() {
            self.poll_status_chunk(remainder)?;
        }
        Ok(())
    }

    /// Polls `PoolReady` for newly-ready transaction promotions and fans them out to pending subscribers.
    ///
    /// When the bounded ready log evicts entries before `since_seq + 1`, rotates the ready
    /// broadcast channel so existing subscribers observe lag (`RecvError::Closed`).
    pub fn poll_ready(&self) -> Result<ReadyPoll, BoundaryError> {
        let mut delivered: usize = 0;
        let mut lagged = false;
        // Bound: each `has_more` page must advance `ready_cursor`.
        loop {
            let since_seq = self.cache.lock().ready_cursor;
            let reply = self.client.call(PoolReadyRequest { since_seq })?;
            let page_lagged = since_seq.saturating_add(1) < reply.earliest_seq;
            lagged |= page_lagged;

            let mut decoded = Vec::with_capacity(reply.entries.len());
            for entry in &reply.entries {
                decoded.push(ReadyEvent::try_from_wire(entry)?);
            }

            {
                let mut cache = self.cache.lock();
                if page_lagged {
                    let (fresh, _) = broadcast::channel(pool::ANNOUNCEMENTS);
                    cache.ready_tx = fresh;
                }
                cache.ready_cursor = reply.seq;
                for event in decoded {
                    let hash = event.hash;
                    // reason: no active broadcast receiver is normal when no pending subscription exists.
                    cache.ready_tx.send(event).map(|_| ()).unwrap_or(());
                    fanout_import(&mut cache.import_sinks, &hash);
                    delivered += 1;
                }
            }

            if !reply.has_more {
                return Ok(ReadyPoll { delivered, lagged });
            }
            if reply.seq <= since_seq {
                return Err(BoundaryError::Frame(FrameError::Malformed));
            }
        }
    }

    async fn wait_for_maintained(&self, at: &H256, timeout: Option<Duration>) {
        let deadline = timeout.map(|limit| tokio::time::Instant::now() + limit);
        // Bound: exits when pool_maintained reaches at, catches up to best_hash, or deadline elapses.
        loop {
            let notified = self.pool_notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            let snap = self.shared_page.snapshot();
            if snap.pool_maintained().is_none() && snap.ready == 0 && snap.future == 0 {
                return;
            }
            if let Some((_, maintained)) = snap.pool_maintained()
                && (maintained == at.0 || maintained == snap.best_hash)
            {
                return;
            }
            match deadline {
                Some(end) => {
                    if tokio::time::timeout_at(end, notified).await.is_err() {
                        return;
                    }
                }
                None => notified.await,
            }
        }
    }

    fn poll_status_chunk(&self, initial_watches: &[(H256, u64)]) -> Result<(), BoundaryError> {
        let mut watches = Vec::from(initial_watches);
        // Bound: each `has_more` page must advance at least one watcher index or remove a watcher.
        while !watches.is_empty() {
            let reply = self.client.call(PoolStatusesRequest { watches: watches.clone() })?;
            let mut cache = self.cache.lock();
            let mut progressed = false;

            for record in reply.records {
                let requested = requested_watch_index(&watches, &record.hash)?;
                progressed |= deliver_status_record(&mut cache, requested, record)?;
            }

            if !reply.has_more {
                return Ok(());
            }
            if !progressed {
                return Err(BoundaryError::Frame(FrameError::Malformed));
            }
            watches = collect_remaining_watches(&cache.watchers, &watches);
        }
        Ok(())
    }

    fn try_cached_snapshot(&self) -> Result<Arc<CachedSnapshot>, BoundaryError> {
        let revision = self.shared_page.snapshot().ready_revision;
        if let Some(cached) = self.cached_snapshot_at(revision) {
            return Ok(cached);
        }
        let reply = self.client.call(PoolSnapshotRequest)?;
        let snapshot = Arc::new(CachedSnapshot::try_from_reply(reply)?);
        self.store_snapshot(&snapshot);
        Ok(snapshot)
    }

    async fn cached_snapshot_async(&self) -> Result<Arc<CachedSnapshot>, BoundaryError> {
        let revision = self.shared_page.snapshot().ready_revision;
        if let Some(cached) = self.cached_snapshot_at(revision) {
            return Ok(cached);
        }
        let reply = self.call_blocking(PoolSnapshotRequest).await?;
        let snapshot = Arc::new(CachedSnapshot::try_from_reply(reply)?);
        self.store_snapshot(&snapshot);
        Ok(snapshot)
    }

    fn cached_snapshot_at(&self, ready_revision: u64) -> Option<Arc<CachedSnapshot>> {
        let cache = self.cache.lock();
        cache.cached_snapshot.as_ref().filter(|snap| snap.ready_revision == ready_revision).cloned()
    }

    fn store_snapshot(&self, snapshot: &Arc<CachedSnapshot>) {
        let mut cache = self.cache.lock();
        let should_store = cache
            .cached_snapshot
            .as_ref()
            .is_none_or(|existing| snapshot.ready_revision >= existing.ready_revision);
        if should_store {
            cache.cached_snapshot = Some(Arc::clone(snapshot));
        }
    }

    fn ready_iterator(&self) -> Box<dyn ReadyTransactions<Item = Arc<RemoteTransaction>> + Send> {
        let snapshot = self
            .try_cached_snapshot()
            .expect("boundary pool snapshot call succeeds on live connection");
        Box::new(RemoteReadyIterator { inner: snapshot.ready.clone().into_iter() })
    }

    async fn call_blocking<Op: Operation + Send + 'static>(
        &self,
        op: Op,
    ) -> Result<Op::Reply, BoundaryError>
    where
        Op::Reply: Send + 'static,
    {
        let client = self.client.clone();
        blocking::run(move || client.call(op))
            .await
            .map_err(|_join| BoundaryError::Frame(FrameError::Closed))?
    }
}

#[derive(Clone, Copy)]
enum StatusLife {
    Ongoing,
    Terminal,
}

fn requested_watch_index(watches: &[(H256, u64)], target: &H256) -> Result<u64, BoundaryError> {
    for &(hash, next_index) in watches {
        if hash == *target {
            return Ok(next_index);
        }
    }
    Err(BoundaryError::Frame(FrameError::Malformed))
}

fn deliver_status_record(
    cache: &mut PoolCache,
    requested_index: u64,
    record: TxStatusRecord,
) -> Result<bool, BoundaryError> {
    match record.outcome {
        TxStatusOutcome::Missing => {
            let before = cache.watchers.len();
            cache.watchers.retain(|_, watcher| watcher.hash != record.hash);
            Ok(cache.watchers.len() < before)
        }
        TxStatusOutcome::Entries { start_index, statuses } => {
            deliver_status_entries(cache, &record.hash, requested_index, start_index, statuses)
        }
    }
}

fn deliver_status_entries(
    cache: &mut PoolCache,
    record_hash: &H256,
    requested_index: u64,
    start_index: u64,
    statuses: Vec<boundary::wire::TxStatus>,
) -> Result<bool, BoundaryError> {
    if start_index > requested_index {
        return Err(BoundaryError::Frame(FrameError::Malformed));
    }
    let mut progressed = false;
    for (offset, wire_status) in statuses.into_iter().enumerate() {
        let step =
            u64::try_from(offset).map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let index =
            start_index.checked_add(step).ok_or(BoundaryError::Frame(FrameError::Malformed))?;
        let next_index = index.checked_add(1).ok_or(BoundaryError::Frame(FrameError::Malformed))?;
        let life =
            if wire_status.is_terminal() { StatusLife::Terminal } else { StatusLife::Ongoing };
        let status = TransactionStatus::from(wire_status);
        progressed |= deliver_status_step(cache, record_hash, index, next_index, &status, life);
    }
    Ok(progressed)
}

fn deliver_status_step(
    cache: &mut PoolCache,
    record_hash: &H256,
    index: u64,
    next_index: u64,
    status: &TransactionStatus<H256, H256>,
    life: StatusLife,
) -> bool {
    let mut progressed = false;
    let mut completed = Vec::new();
    for (&id, watcher) in &mut cache.watchers {
        if watcher.hash != *record_hash || watcher.next_index != index {
            continue;
        }
        watcher.next_index = next_index;
        progressed = true;
        // reason: a disconnected subscriber's closed sink must not drop the watcher before
        // terminal delivery so the node always frees its status record without leaking.
        let _ = watcher.sink.unbounded_send(status.clone()).ok();
        if matches!(life, StatusLife::Terminal) {
            completed.push(id);
        }
    }
    for id in completed {
        let _ = cache.watchers.remove(&id);
    }
    progressed
}

fn collect_remaining_watches(
    watchers: &BTreeMap<u64, Watcher>,
    previous: &[(H256, u64)],
) -> Vec<(H256, u64)> {
    let mut per_hash: BTreeMap<H256, u64> = BTreeMap::new();
    for watcher in watchers.values() {
        if !previous.iter().any(|&(hash, _)| hash == watcher.hash) {
            continue;
        }
        match per_hash.entry(watcher.hash) {
            Entry::Vacant(slot) => {
                let _ = slot.insert(watcher.next_index);
            }
            Entry::Occupied(mut slot) => {
                let value = slot.get_mut();
                *value = (*value).min(watcher.next_index);
            }
        }
    }
    per_hash.into_iter().collect()
}

fn deduplicate_watchers(watchers: &BTreeMap<u64, Watcher>) -> Vec<(H256, u64)> {
    let mut per_hash: BTreeMap<H256, u64> = BTreeMap::new();
    for watcher in watchers.values() {
        match per_hash.entry(watcher.hash) {
            Entry::Vacant(slot) => {
                let _ = slot.insert(watcher.next_index);
            }
            Entry::Occupied(mut slot) => {
                let value = slot.get_mut();
                *value = (*value).min(watcher.next_index);
            }
        }
    }
    per_hash.into_iter().collect()
}

fn deliver_import(sink: &mut mpsc::Sender<H256>, hash: &H256) -> bool {
    if sink.is_closed() {
        return false;
    }
    // reason: a full subscriber drops the overflow announcement rather than blocking the pool loop.
    sink.try_send(*hash).map_err(|_error| ()).unwrap_or(());
    true
}

fn fanout_import(sinks: &mut Vec<mpsc::Sender<H256>>, hash: &H256) {
    sinks.retain_mut(|sink| deliver_import(sink, hash));
}

impl fmt::Debug for RemotePool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemotePool").finish_non_exhaustive()
    }
}

/// Error returned by `RemotePool` operations, keeping pool errors distinct from transport failures.
#[derive(Debug)]
pub enum RemotePoolError {
    /// Framing, transport, or non-pool boundary error.
    Boundary(BoundaryError),
    /// Structured transaction-pool rejection reported by the node.
    Pool(sc_transaction_pool_api::error::Error),
}

impl fmt::Display for RemotePoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boundary(error) => write!(f, "{error}"),
            Self::Pool(error) => write!(f, "{error}"),
        }
    }
}

impl core::error::Error for RemotePoolError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Boundary(error) => Some(error),
            Self::Pool(error) => Some(error),
        }
    }
}

impl RemotePoolError {
    /// Classifies a boundary error into a structured pool rejection or a transport error.
    pub fn from_boundary(error: BoundaryError) -> Self {
        match error {
            BoundaryError::Remote(WireError::Pool(pool_error)) => {
                Self::Pool(pool_error.into_sdk_error())
            }
            other @ (BoundaryError::Frame(_)
            | BoundaryError::ReadOnly
            | BoundaryError::Remote(_)
            | BoundaryError::Unsupported) => Self::Boundary(other),
        }
    }
}

impl From<sc_transaction_pool_api::error::Error> for RemotePoolError {
    fn from(error: sc_transaction_pool_api::error::Error) -> Self {
        Self::Pool(error)
    }
}

impl sc_transaction_pool_api::error::IntoPoolError for RemotePoolError {
    fn into_pool_error(self) -> Result<sc_transaction_pool_api::error::Error, Self> {
        match self {
            Self::Pool(error) => Ok(error),
            Self::Boundary(error) => Err(Self::Boundary(error)),
        }
    }
}

#[jsonrpsee::core::async_trait]
impl TransactionPool for RemotePool {
    type Block = Block;
    type Hash = H256;
    type InPoolTransaction = RemoteTransaction;
    type Error = RemotePoolError;

    async fn submit_at(
        &self,
        at: H256,
        source: TransactionSource,
        xts: Vec<OpaqueExtrinsic>,
    ) -> Result<Vec<Result<Self::Hash, Self::Error>>, Self::Error> {
        let wire_source = WireTransactionSource::try_from(source)
            .map_err(|error| RemotePoolError::Pool(error.into_sdk_error()))?;
        let client = self.client.clone();
        tokio::task::spawn_blocking(move || {
            let mut results = Vec::with_capacity(xts.len());
            for xt in xts {
                let request = PoolSubmitRequest {
                    at,
                    source: wire_source,
                    extrinsic: xt.encode(),
                    watch: false,
                };
                results.push(
                    client
                        .call(request)
                        .map(|reply| reply.hash)
                        .map_err(RemotePoolError::from_boundary),
                );
            }
            results
        })
        .await
        .map_err(|_join| RemotePoolError::Boundary(BoundaryError::Frame(FrameError::Closed)))
    }

    async fn submit_one(
        &self,
        at: H256,
        source: TransactionSource,
        xt: OpaqueExtrinsic,
    ) -> Result<Self::Hash, Self::Error> {
        let wire_source = WireTransactionSource::try_from(source)
            .map_err(|error| RemotePoolError::Pool(error.into_sdk_error()))?;
        let request =
            PoolSubmitRequest { at, source: wire_source, extrinsic: xt.encode(), watch: false };
        self.call_blocking(request)
            .await
            .map(|reply| reply.hash)
            .map_err(RemotePoolError::from_boundary)
    }

    async fn submit_and_watch(
        &self,
        at: H256,
        source: TransactionSource,
        xt: OpaqueExtrinsic,
    ) -> Result<Pin<Box<TransactionStatusStreamFor<Self>>>, Self::Error> {
        let wire_source = WireTransactionSource::try_from(source)
            .map_err(|error| RemotePoolError::Pool(error.into_sdk_error()))?;
        let request =
            PoolSubmitRequest { at, source: wire_source, extrinsic: xt.encode(), watch: true };
        let client = self.client.clone();
        let cache = Arc::clone(&self.cache);
        let watcher_notify = Arc::clone(&self.watcher_notify);
        let rx = tokio::task::spawn_blocking(move || {
            let submitted = client.call(request).map_err(RemotePoolError::from_boundary)?;
            let next_index = submitted.start_index;
            let (tx, rx) = mpsc::unbounded();
            {
                let mut guard = cache.lock();
                guard.next_watcher_id = guard.next_watcher_id.wrapping_add(1);
                let id = guard.next_watcher_id;
                let _ = guard
                    .watchers
                    .insert(id, Watcher { hash: submitted.hash, next_index, sink: tx });
            }
            watcher_notify.notify_one();
            Ok::<_, RemotePoolError>(rx)
        })
        .await
        .map_err(|_join| RemotePoolError::Boundary(BoundaryError::Frame(FrameError::Closed)))??;
        Ok(Box::pin(rx))
    }

    async fn ready_at(
        &self,
        at: H256,
    ) -> Box<dyn ReadyTransactions<Item = Arc<Self::InPoolTransaction>> + Send> {
        self.wait_for_maintained(&at, None).await;
        let snapshot = self
            .cached_snapshot_async()
            .await
            .expect("boundary pool snapshot call succeeds on live connection");
        Box::new(RemoteReadyIterator { inner: snapshot.ready.clone().into_iter() })
    }

    fn ready(&self) -> Box<dyn ReadyTransactions<Item = Arc<Self::InPoolTransaction>> + Send> {
        self.ready_iterator()
    }

    fn futures(&self) -> Vec<Self::InPoolTransaction> {
        let snapshot = self
            .try_cached_snapshot()
            .expect("boundary pool snapshot call succeeds on live connection");
        snapshot.future.clone()
    }

    fn status(&self) -> PoolStatus {
        let snap = self.shared_page.snapshot();
        PoolStatus {
            ready: usize::try_from(snap.ready).expect("pool ready count fits inside usize"),
            ready_bytes: usize::try_from(snap.ready_bytes)
                .expect("pool ready byte count fits inside usize"),
            future: usize::try_from(snap.future).expect("pool future count fits inside usize"),
            future_bytes: usize::try_from(snap.future_bytes)
                .expect("pool future byte count fits inside usize"),
        }
    }

    fn import_notification_stream(&self) -> ImportNotificationStream<Self::Hash> {
        let (tx, rx) = mpsc::channel(pool::ANNOUNCEMENTS);
        self.cache.lock().import_sinks.push(tx);
        rx
    }

    fn on_broadcasted(&self, _propagations: HashMap<Self::Hash, Vec<String>>) {}

    fn hash_of(&self, xt: &OpaqueExtrinsic) -> Self::Hash {
        BlakeTwo256::hash(&xt.encode())
    }

    fn ready_transaction(&self, hash: &Self::Hash) -> Option<Arc<Self::InPoolTransaction>> {
        let snapshot = self
            .try_cached_snapshot()
            .expect("boundary pool snapshot call succeeds on live connection");
        snapshot.ready.iter().find(|tx| tx.hash() == hash).cloned()
    }

    fn report_invalid(
        &self,
        at: Option<H256>,
        invalid_tx_errors: TxInvalidityReportMap<Self::Hash>,
    ) -> Vec<Arc<Self::InPoolTransaction>> {
        let reports: Vec<(H256, InvalidityKind)> = invalid_tx_errors
            .into_iter()
            .map(|(hash, error)| (hash, classify_invalidity(error)))
            .collect();
        if reports.is_empty() {
            return Vec::new();
        }
        let mut output = Vec::new();
        let (chunks, remainder) = reports.as_chunks::<{ boundary::DEFAULT_POOL_COUNT }>();
        for chunk in chunks {
            remove_chunk(&self.client, at.as_ref(), chunk, &mut output);
        }
        if !remainder.is_empty() {
            remove_chunk(&self.client, at.as_ref(), remainder, &mut output);
        }
        output
    }

    async fn ready_at_with_timeout(
        &self,
        at: H256,
        timeout: Duration,
    ) -> Box<dyn ReadyTransactions<Item = Arc<Self::InPoolTransaction>> + Send> {
        self.wait_for_maintained(&at, Some(timeout)).await;
        let snapshot = self
            .cached_snapshot_async()
            .await
            .expect("boundary pool snapshot call succeeds on live connection");
        Box::new(RemoteReadyIterator { inner: snapshot.ready.clone().into_iter() })
    }
}

#[jsonrpsee::core::async_trait]
impl MaintainedTransactionPool for RemotePool {
    async fn maintain(&self, _event: ChainEvent<Self::Block>) {}
}

/// Marker proving `RemotePool` implements `MaintainedTransactionPool` over `Block`.
pub const fn assert_pool_bounds<P: MaintainedTransactionPool<Block = Block, Hash = H256>>() {}

const fn classify_invalidity(error: Option<TransactionValidityError>) -> InvalidityKind {
    if matches!(
        error,
        Some(TransactionValidityError::Invalid(
            InvalidTransaction::Future | InvalidTransaction::Stale
        ))
    ) {
        InvalidityKind::Momentary
    } else {
        InvalidityKind::Permanent
    }
}

fn remove_chunk(
    client: &BoundaryClient,
    at: Option<&H256>,
    chunk: &[(H256, InvalidityKind)],
    output: &mut Vec<Arc<RemoteTransaction>>,
) {
    let removed = client
        .call(PoolRemoveRequest { at: at.copied(), reports: Vec::from(chunk) })
        .expect("boundary pool remove call succeeds on live connection");
    for wire in removed {
        let decoded = RemoteTransaction::try_from_wire(wire)
            .expect("node pool remove reply contains valid SCALE extrinsic");
        output.push(Arc::new(decoded));
    }
}

#[derive(Clone, Copy)]
enum SignMode {
    Message,
    Prehashed,
}

/// Serving-process `sp_keystore::Keystore` forwarding unsafe-gated keystore operations to the node.
pub struct RemoteKeystore {
    client: BoundaryClient,
}

impl RemoteKeystore {
    /// Creates a remote keystore over `client`.
    pub const fn new(client: BoundaryClient) -> Self {
        Self { client }
    }

    fn call_keystore<Op: Operation>(&self, op: Op) -> Result<Op::Reply, sp_keystore::Error> {
        self.client.call(op).map_err(|error| match error {
            BoundaryError::Remote(WireError::Keystore(ks_error)) => ks_error.into_keystore_error(),
            other @ (BoundaryError::Frame(_)
            | BoundaryError::ReadOnly
            | BoundaryError::Remote(_)
            | BoundaryError::Unsupported) => sp_keystore::Error::Other(format!("{other}")),
        })
    }

    fn public_keys<T: ByteArray>(&self, scheme: KeyScheme, key_type: KeyTypeId) -> Vec<T> {
        let keys = self
            .call_keystore(KeystorePublicKeysRequest { scheme, key_type: key_type.0 })
            .expect("boundary keystore public keys call succeeds on live connection");
        keys.into_iter()
            .map(|raw| T::from_slice(&raw).expect("node keystore returned valid public key bytes"))
            .collect()
    }

    fn generate<T: ByteArray>(
        &self,
        scheme: KeyScheme,
        key_type: KeyTypeId,
        seed: Option<String>,
    ) -> Result<T, sp_keystore::Error> {
        let bytes =
            self.call_keystore(KeystoreGenerateNewRequest { scheme, key_type: key_type.0, seed })?;
        T::from_slice(&bytes)
            .map_err(|()| sp_keystore::Error::ValidationError(String::from("bad key length")))
    }

    fn sign<T: ByteArray>(
        &self,
        scheme: KeyScheme,
        key_type: KeyTypeId,
        public: Vec<u8>,
        message: &[u8],
        mode: SignMode,
    ) -> Result<Option<T>, sp_keystore::Error> {
        let prehashed = matches!(mode, SignMode::Prehashed);
        let Some(bytes) = self.call_keystore(KeystoreSignRequest {
            scheme,
            key_type: key_type.0,
            public,
            message: Vec::from(message),
            prehashed,
        })?
        else {
            return Ok(None);
        };
        T::from_slice(&bytes)
            .map(Some)
            .map_err(|()| sp_keystore::Error::ValidationError(String::from("bad signature length")))
    }
}

impl fmt::Debug for RemoteKeystore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteKeystore").finish_non_exhaustive()
    }
}

impl Keystore for RemoteKeystore {
    fn sr25519_public_keys(&self, key_type: KeyTypeId) -> Vec<sr25519::Public> {
        self.public_keys(KeyScheme::Sr25519, key_type)
    }

    fn sr25519_generate_new(
        &self,
        key_type: KeyTypeId,
        seed: Option<&str>,
    ) -> Result<sr25519::Public, sp_keystore::Error> {
        self.generate(KeyScheme::Sr25519, key_type, seed.map(String::from))
    }

    fn sr25519_sign(
        &self,
        key_type: KeyTypeId,
        public: &sr25519::Public,
        msg: &[u8],
    ) -> Result<Option<sr25519::Signature>, sp_keystore::Error> {
        self.sign(KeyScheme::Sr25519, key_type, Vec::from(public.0), msg, SignMode::Message)
    }

    fn sr25519_vrf_sign(
        &self,
        _key_type: KeyTypeId,
        _public: &sr25519::Public,
        _data: &sr25519::vrf::VrfSignData,
    ) -> Result<Option<sr25519::vrf::VrfSignature>, sp_keystore::Error> {
        // VRF secret keys stay inside the node; BABE RPC uses `BabeEpochAuthorship`.
        Err(sp_keystore::Error::Unavailable)
    }

    fn sr25519_vrf_pre_output(
        &self,
        _key_type: KeyTypeId,
        _public: &sr25519::Public,
        _input: &sr25519::vrf::VrfInput,
    ) -> Result<Option<sr25519::vrf::VrfPreOutput>, sp_keystore::Error> {
        Err(sp_keystore::Error::Unavailable)
    }

    fn ed25519_public_keys(&self, key_type: KeyTypeId) -> Vec<ed25519::Public> {
        self.public_keys(KeyScheme::Ed25519, key_type)
    }

    fn ed25519_generate_new(
        &self,
        key_type: KeyTypeId,
        seed: Option<&str>,
    ) -> Result<ed25519::Public, sp_keystore::Error> {
        self.generate(KeyScheme::Ed25519, key_type, seed.map(String::from))
    }

    fn ed25519_sign(
        &self,
        key_type: KeyTypeId,
        public: &ed25519::Public,
        msg: &[u8],
    ) -> Result<Option<ed25519::Signature>, sp_keystore::Error> {
        self.sign(KeyScheme::Ed25519, key_type, Vec::from(public.0), msg, SignMode::Message)
    }

    fn ecdsa_public_keys(&self, key_type: KeyTypeId) -> Vec<ecdsa::Public> {
        self.public_keys(KeyScheme::Ecdsa, key_type)
    }

    fn ecdsa_generate_new(
        &self,
        key_type: KeyTypeId,
        seed: Option<&str>,
    ) -> Result<ecdsa::Public, sp_keystore::Error> {
        self.generate(KeyScheme::Ecdsa, key_type, seed.map(String::from))
    }

    fn ecdsa_sign(
        &self,
        key_type: KeyTypeId,
        public: &ecdsa::Public,
        msg: &[u8],
    ) -> Result<Option<ecdsa::Signature>, sp_keystore::Error> {
        self.sign(KeyScheme::Ecdsa, key_type, Vec::from(public.0), msg, SignMode::Message)
    }

    fn ecdsa_sign_prehashed(
        &self,
        key_type: KeyTypeId,
        public: &ecdsa::Public,
        msg: &[u8; PREHASH_BYTES],
    ) -> Result<Option<ecdsa::Signature>, sp_keystore::Error> {
        self.sign(KeyScheme::Ecdsa, key_type, Vec::from(public.0), msg, SignMode::Prehashed)
    }

    // plainstyle-allow(erased-error): the SDK's `sp_keystore::Keystore::insert` trait requires a unit error.
    fn insert(&self, key_type: KeyTypeId, suri: &str, public: &[u8]) -> Result<(), ()> {
        self.call_keystore(KeystoreInsertRequest {
            key_type: key_type.0,
            suri: String::from(suri),
            public: Vec::from(public),
        })
        .map_err(|_error| ())
    }

    fn keys(&self, key_type: KeyTypeId) -> Result<Vec<Vec<u8>>, sp_keystore::Error> {
        self.call_keystore(KeystoreRawKeysRequest { key_type: key_type.0 })
    }

    fn has_keys(&self, public_keys: &[(Vec<u8>, KeyTypeId)]) -> bool {
        let keys = public_keys.iter().map(|(raw, id)| (raw.clone(), id.0)).collect();
        self.call_keystore(KeystoreHasKeysRequest { keys })
            .expect("boundary keystore has_keys call succeeds on live connection")
    }
}

/// Serving-process forwarder for `sc_rpc::system::Request`, `NodeStatus`, and `MetricsGather`.
#[derive(Clone)]
pub struct RemoteSystem {
    client: BoundaryClient,
    shared_page: Arc<SharedPageReader>,
    sync_tx: Arc<watch::Sender<bool>>,
}

impl RemoteSystem {
    /// Creates a remote system forwarder over `client` and `shared_page`.
    pub fn new(client: BoundaryClient, shared_page: Arc<SharedPageReader>) -> Self {
        let initial = shared_page.snapshot().is_major_syncing();
        let (sync_tx, _rx) = watch::channel(initial);
        Self { client, shared_page, sync_tx: Arc::new(sync_tx) }
    }

    /// Reads `system_health` directly from the shared status page with zero boundary IPC.
    pub fn health(&self) -> Health {
        let snap = self.shared_page.snapshot();
        Health {
            peers: usize::try_from(snap.connected_peers)
                .expect("connected peer count fits inside usize"),
            is_syncing: snap.is_major_syncing(),
            should_have_peers: snap.should_have_peers(),
        }
    }

    /// Returns whether the node is currently performing a major sync directly from the shared page.
    pub fn is_major_syncing(&self) -> bool {
        self.shared_page.snapshot().is_major_syncing()
    }

    /// Returns whether the node is currently listening on at least one address directly from the shared page.
    pub fn is_listening(&self) -> bool {
        self.shared_page.snapshot().is_listening()
    }

    /// Returns the live connected peer count directly from the shared page.
    pub fn connected_peers(&self) -> u64 {
        self.shared_page.snapshot().connected_peers
    }

    /// Subscribes to major-sync transitions driven by the shared-page wakeup loop.
    pub fn subscribe_syncing(&self) -> watch::Receiver<bool> {
        self.sync_tx.subscribe()
    }

    /// Publishes an updated major-sync state when it differs from the current watched value.
    pub fn notify_sync_update(&self, snapshot: &shukuzo_workers::shared_page::Snapshot) {
        let is_major_syncing = snapshot.is_major_syncing();
        let _ = self.sync_tx.send_if_modified(|current| {
            let changed = *current != is_major_syncing;
            *current = is_major_syncing;
            changed
        });
    }

    /// Reads the node's current sync progress (`starting_block`, `current_block`, `highest_block`).
    pub async fn sync_state(&self) -> Result<SystemSyncStateReply, BoundaryError> {
        self.call_blocking(SystemSyncStateRequest).await
    }

    /// Reads raw JSON bytes of `sc_informant::rpc::Response` from the node.
    pub async fn node_status_json(&self) -> Result<Vec<u8>, BoundaryError> {
        self.call_blocking(NodeStatusRequest).await
    }

    /// Streams Prometheus exposition text bytes from the node's registry.
    pub async fn metrics_gather(&self) -> Result<Vec<u8>, BoundaryError> {
        self.call_blocking(MetricsGatherRequest).await
    }

    /// Forwards `system_addLogFilter` directives to the node (unsafe-gated).
    pub async fn add_log_filter(&self, directives: String) -> Result<(), BoundaryError> {
        self.call_blocking(SystemAddLogFilterRequest { directives }).await
    }

    /// Forwards `system_resetLogFilter` to the node (unsafe-gated).
    pub async fn reset_log_filter(&self) -> Result<(), BoundaryError> {
        self.call_blocking(SystemResetLogFilterRequest).await
    }

    /// Spawns [`RemoteSystem::run`] on `spawner` and returns the channel feeding SDK `system_*` RPCs.
    pub fn spawn(
        self: &Arc<Self>,
        spawner: &sc_service::SpawnTaskHandle,
        max_concurrency: usize,
    ) -> sc_utils::mpsc::TracingUnboundedSender<system::Request<Block>> {
        let (tx, rx) = sc_utils::mpsc::tracing_unbounded("serving_system_rpc", 10_000);
        let runner = Arc::clone(self);
        spawner.spawn("remote-system", None, async move {
            runner.run(rx, max_concurrency).await;
        });
        tx
    }

    /// Drains `sc_rpc::system::Request<Block>` messages, answering `Health` inline from the shared
    /// page and bounding blocking boundary IPC concurrency to `max_in_flight`.
    pub async fn run(
        self: &Arc<Self>,
        mut rx: TracingUnboundedReceiver<system::Request<Block>>,
        max_in_flight: usize,
    ) {
        let permits = Arc::new(Semaphore::new(max_in_flight.max(1)));
        // Bound: exits once every `sc_rpc::system::System` sender drops.
        while let Some(request) = rx.next().await {
            if let system::Request::Health(sender) = request {
                deliver(sender, self.health());
                continue;
            }
            let Ok(permit) = Arc::clone(&permits).acquire_owned().await else { break };
            let this = Arc::clone(self);
            drop(tokio::spawn(async move {
                let _permit_guard = permit;
                match blocking::run(move || this.handle_request(request)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(target: "rpc", %error, "remote system RPC request failed");
                    }
                    Err(error) => {
                        tracing::warn!(target: "rpc", %error, "remote system RPC blocking task canceled");
                    }
                }
            }));
        }
    }

    /// Handles one `sc_rpc::system::Request<Block>` over the shared page or boundary socket (blocking).
    pub(crate) fn handle_request(
        &self,
        request: system::Request<Block>,
    ) -> Result<(), BoundaryError> {
        match request {
            system::Request::Health(sender) => {
                deliver(sender, self.health());
            }
            system::Request::LocalPeerId(sender) => {
                deliver(sender, self.client.call(SystemLocalPeerIdRequest)?);
            }
            system::Request::LocalListenAddresses(sender) => {
                deliver(sender, self.client.call(SystemLocalListenAddressesRequest)?);
            }
            system::Request::Peers(sender) => {
                let peers = self.client.call(SystemPeersRequest)?;
                deliver(sender, peers.into_iter().map(PeerInfo::from).collect());
            }
            system::Request::NetworkState(sender) => {
                let bytes = self.client.call(SystemNetworkStateRequest)?;
                let value = serde_json::from_slice(&bytes)
                    .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
                deliver(sender, value);
            }
            system::Request::NetworkAddReservedPeer(peer, sender) => {
                self.handle_reserved_peer(SystemAddReservedPeerRequest { peer }, sender);
            }
            system::Request::NetworkRemoveReservedPeer(peer, sender) => {
                self.handle_reserved_peer(SystemRemoveReservedPeerRequest { peer }, sender);
            }
            system::Request::NetworkReservedPeers(sender) => {
                deliver(sender, self.client.call(SystemReservedPeersRequest)?);
            }
            system::Request::NodeRoles(sender) => {
                let roles = self.client.call(SystemNodeRolesRequest)?;
                deliver(sender, roles.into_iter().map(NodeRole::from).collect());
            }
            system::Request::SyncState(sender) => {
                let state = SyncState::from(self.client.call(SystemSyncStateRequest)?);
                deliver(sender, state);
            }
        }
        Ok(())
    }

    async fn call_blocking<Op: Operation + Send + 'static>(
        &self,
        op: Op,
    ) -> Result<Op::Reply, BoundaryError>
    where
        Op::Reply: Send + 'static,
    {
        let client = self.client.clone();
        blocking::run(move || client.call(op))
            .await
            .map_err(|_join| BoundaryError::Frame(FrameError::Closed))?
    }

    fn handle_reserved_peer<Op: Operation<Reply = ()>>(
        &self,
        op: Op,
        sender: oneshot::Sender<Result<(), system::error::Error>>,
    ) {
        let outcome = match self.client.call(op) {
            Ok(()) => Ok(()),
            Err(BoundaryError::Remote(WireError::System(SystemError::InvalidAddress(message)))) => {
                Err(system::error::Error::MalformattedPeerArg(message))
            }
            Err(BoundaryError::Remote(WireError::UnsafeDenied)) => {
                Err(system::error::Error::UnsafeRpcCalled(UnsafeRpcError))
            }
            Err(other) => Err(system::error::Error::Internal(format!("{other}"))),
        };
        deliver(sender, outcome);
    }
}

impl fmt::Debug for RemoteSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteSystem").finish_non_exhaustive()
    }
}

/// Serving-process forwarder for `sc_consensus_manual_seal::EngineCommand<H256>`.
#[derive(Clone)]
pub struct RemoteManualSeal {
    client: BoundaryClient,
}

impl RemoteManualSeal {
    /// Creates a remote manual-seal forwarder over `client`.
    pub const fn new(client: BoundaryClient) -> Self {
        Self { client }
    }

    /// Spawns [`RemoteManualSeal::run`] on `spawner` and returns the manual-seal command sink.
    pub fn spawn(
        client: BoundaryClient,
        spawner: &sc_service::SpawnTaskHandle,
    ) -> mpsc::Sender<EngineCommand<H256>> {
        let (tx, rx) = mpsc::channel(1024);
        let runner = Arc::new(Self::new(client));
        spawner.spawn("remote-manual-seal", None, async move {
            runner.run(rx).await;
        });
        tx
    }

    /// Drains manual-seal RPC engine commands sequentially, offloading each boundary call.
    pub async fn run(self: &Arc<Self>, mut rx: mpsc::Receiver<EngineCommand<H256>>) {
        // Bound: exits once every manual-seal RPC sender drops.
        while let Some(command) = rx.next().await {
            let this = Arc::clone(self);
            // reason: joining fails only on runtime shutdown when the reply channel is already closing.
            blocking::run(move || this.handle_command(command)).await.unwrap_or(());
        }
    }

    /// Forwards one `EngineCommand<H256>` to the node, preserving stock JSON-RPC error codes.
    pub(crate) fn handle_command(&self, command: EngineCommand<H256>) {
        match command {
            EngineCommand::SealNewBlock { create_empty, finalize, parent_hash, sender } => {
                let result = self
                    .client
                    .call(ManualSealCreateBlockRequest { create_empty, finalize, parent_hash })
                    .map(CreatedBlock::from)
                    .map_err(map_manual_seal_error);
                if let Some(channel) = sender {
                    deliver(channel, result);
                }
            }
            EngineCommand::FinalizeBlock { hash, sender, justification } => {
                let result = self
                    .client
                    .call(ManualSealFinalizeBlockRequest { hash, justification })
                    .map_err(map_manual_seal_error);
                if let Some(channel) = sender {
                    deliver(channel, result);
                }
            }
        }
    }
}

impl fmt::Debug for RemoteManualSeal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteManualSeal").finish_non_exhaustive()
    }
}

fn map_manual_seal_error(error: BoundaryError) -> sc_consensus_manual_seal::Error {
    match error {
        BoundaryError::Remote(WireError::ManualSeal(seal_error)) => seal_error.into_sdk_error(),
        other @ (BoundaryError::Frame(_)
        | BoundaryError::ReadOnly
        | BoundaryError::Remote(_)
        | BoundaryError::Unsupported) => sc_consensus_manual_seal::Error::Other(Box::new(other)),
    }
}

fn deliver<T>(sender: oneshot::Sender<T>, value: T) {
    // reason: the RPC caller may cancel or time out before the boundary reply arrives.
    sender.send(value).map(|_| ()).unwrap_or(());
}
