//! Serving-process `RemotePool` and shared-page-backed `RemoteSystem`.

use core::fmt;
use core::pin::Pin;
use core::time::Duration;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::channel::mpsc;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_rpc::system::{Health, SyncState};
use sc_transaction_pool_api::{
    ChainEvent, ImportNotificationStream, InPoolTransaction, MaintainedTransactionPool, PoolStatus,
    ReadyTransactions, TransactionPool, TransactionStatus, TransactionStatusStreamFor,
    TxInvalidityReportMap,
};
use shukuzo_core::block::Block;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::frame::FrameError;
use shukuzo_workers::shared_page::SharedPageReader;
use sp_core::H256;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{TransactionPriority, TransactionSource, TransactionTag};
use tokio::sync::{Notify, broadcast, watch};

use crate::boundary::wire::{
    PoolReadyRequest, PoolRemoveRequest, PoolSnapshotReply, PoolSnapshotRequest,
    PoolStatusesRequest, PoolSubmitRequest, PooledTransaction, ReadyPromotion, ServiceCallReply,
    ServiceCallRequest, TxStatusOutcome, TxStatusRecord, WireError, WireTransactionSource,
};
use crate::boundary::{self, BoundaryClient, BoundaryError};
use crate::pool;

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

/// Transaction record held by `RemotePool` snapshots and removal replies: what the JSON-RPC methods
/// read. Priority, longevity, requirements and propagation stay in the node, which alone orders
/// and gossips.
#[derive(Debug, Clone)]
pub struct RemoteTransaction {
    hash: H256,
    data: Arc<OpaqueExtrinsic>,
    first_provides: Option<TransactionTag>,
}

const _: () = assert!(
    size_of::<RemoteTransaction>() <= 64,
    "RemoteTransaction stays compact inside cached pool snapshot vectors"
);

impl RemoteTransaction {
    /// Decodes a wire `PooledTransaction` into a `RemoteTransaction`.
    pub fn decode(wire: PooledTransaction) -> Result<Self, BoundaryError> {
        let data = OpaqueExtrinsic::from_bytes(&wire.extrinsic)
            .map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        Ok(Self { hash: wire.hash, data: Arc::new(data), first_provides: wire.first_provides })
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
        &0
    }

    fn longevity(&self) -> &u64 {
        &u64::MAX
    }

    fn requires(&self) -> &[TransactionTag] {
        &[]
    }

    fn provides(&self) -> &[TransactionTag] {
        self.first_provides.as_slice()
    }

    fn is_propagable(&self) -> bool {
        true
    }
}

/// Iterator over ready transactions returned by `RemotePool::ready`, holding the publication's
/// memory charge until the iterator drops.
pub struct RemoteReadyIterator {
    inventory: Option<Arc<PoolInventory>>,
    index: usize,
}

impl fmt::Debug for RemoteReadyIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let remaining = self
            .inventory
            .as_ref()
            .map(|inventory| inventory.ready.len().saturating_sub(self.index))
            .unwrap_or(0);
        f.debug_struct("RemoteReadyIterator").field("remaining", &remaining).finish()
    }
}

impl Iterator for RemoteReadyIterator {
    type Item = Arc<RemoteTransaction>;

    fn next(&mut self) -> Option<Self::Item> {
        let inventory = self.inventory.as_ref()?;
        let item = inventory.ready.get(self.index).cloned()?;
        self.index += 1;
        Some(item)
    }
}

impl ReadyTransactions for RemoteReadyIterator {
    fn report_invalid(&mut self, _tx: &Self::Item) {}
}

/// One pool publication as every call reads it, charged until the last of them lets go.
pub struct PoolInventory {
    /// Native block hash at which the transactions were validated, or `None` when the pool is
    /// parked and empty.
    pub at: Option<H256>,
    /// Monotonic pool ready-queue revision for this publication.
    pub ready_revision: u64,
    /// Ready transactions in execution order.
    pub ready: Vec<Arc<RemoteTransaction>>,
    /// Transactions whose requirements are not met yet.
    pub future: Vec<Arc<RemoteTransaction>>,
    /// Returned when the last reader lets go.
    pub room: Charge,
}

impl PoolInventory {
    fn decode(reply: PoolSnapshotReply, room: Charge) -> Result<Self, BoundaryError> {
        let PoolSnapshotReply { ready_revision, at, ready, future } = reply;
        let ready = transactions(ready)?;
        let future = transactions(future)?;
        Ok(Self { at, ready_revision, ready, future, room })
    }

    /// What the transactions of `reply` take once decoded.
    fn bytes(reply: &PoolSnapshotReply) -> usize {
        reply.ready.iter().chain(&reply.future).map(decoded_bytes).sum()
    }
}

/// What a decoded transaction takes beside its bytes: the place in the list, and the two shared
/// allocations with their counts.
const TRANSACTION_BYTES: usize =
    size_of::<RemoteTransaction>() + size_of::<OpaqueExtrinsic>() + size_of::<[usize; 8]>();

fn decoded_bytes(entry: &PooledTransaction) -> usize {
    let provides = entry.first_provides.as_ref().map(Vec::len).unwrap_or(0);
    TRANSACTION_BYTES + entry.extrinsic.len() + provides
}

fn transactions(
    entries: Vec<PooledTransaction>,
) -> Result<Vec<Arc<RemoteTransaction>>, BoundaryError> {
    entries.into_iter().map(|entry| RemoteTransaction::decode(entry).map(Arc::new)).collect()
}

/// Statuses a watcher's stream holds for a client that has not read them yet.
const QUEUED_STATUSES: usize = 64;

struct Watcher {
    next_index: u64,
    /// `None` once the client left or fell behind; the cursor still advances to the terminal
    /// status, which is when the node frees the record.
    sink: Option<mpsc::Sender<TransactionStatus<H256, H256>>>,
}

struct PoolCache {
    watchers: BTreeMap<H256, Vec<Watcher>>,
    inventory: Option<Arc<PoolInventory>>,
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
    memory: Arc<Budget>,
}

impl RemotePool {
    /// Creates a remote pool sharing `client` and `shared_page`, whose publications are charged to
    /// `memory`.
    pub fn new(
        memory: &Arc<Budget>,
        client: BoundaryClient,
        shared_page: Arc<SharedPageReader>,
    ) -> Self {
        let ready_cursor = shared_page.snapshot().pool_seq;
        let (ready_tx, _) = broadcast::channel(pool::ANNOUNCEMENTS);
        let cache = PoolCache {
            watchers: BTreeMap::new(),
            inventory: None,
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
            memory: Arc::clone(memory),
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
    /// without waiting for a subsequent wakeup.
    pub async fn wait_for_watcher(&self) {
        self.watcher_notify.notified().await;
    }

    /// Submits the SCALE-encoded `extrinsic` and returns its statuses.
    pub(crate) async fn watch(
        &self,
        at: &H256,
        source: WireTransactionSource,
        extrinsic: bytes::Bytes,
    ) -> Result<mpsc::Receiver<TransactionStatus<H256, H256>>, RemotePoolError> {
        let request = PoolSubmitRequest { at: *at, source, extrinsic, watch: true };
        let client = self.client.clone();
        let cache = Arc::clone(&self.cache);
        let watcher_notify = Arc::clone(&self.watcher_notify);
        tokio::task::spawn_blocking(move || {
            let submitted = client.call(request).map_err(RemotePoolError::from_boundary)?;
            let (tx, rx) = mpsc::channel(QUEUED_STATUSES);
            cache
                .lock()
                .watchers
                .entry(submitted.hash)
                .or_insert(Vec::new())
                .push(Watcher { next_index: submitted.start_index, sink: Some(tx) });
            watcher_notify.notify_one();
            Ok::<_, RemotePoolError>(rx)
        })
        .await
        .map_err(|_join| RemotePoolError::Boundary(BoundaryError::Frame(FrameError::Closed)))?
    }

    /// Removes invalid or cancelled transactions via `PoolRemove`, propagating boundary errors.
    pub(crate) fn remove_invalid(
        &self,
        at: Option<&H256>,
        invalid_tx_errors: TxInvalidityReportMap<H256>,
    ) -> Result<Vec<Arc<RemoteTransaction>>, BoundaryError> {
        let report = PoolRemoveRequest::from_invalidity(at, invalid_tx_errors);
        if report.is_noop() {
            return Ok(Vec::new());
        }
        let mut output = Vec::new();
        let mut momentary = report.momentary.into_iter().peekable();
        let mut invalid = report.invalid.into_iter().peekable();
        // Bound: each iteration drains up to DEFAULT_POOL_COUNT hashes across both lists.
        while momentary.peek().is_some() || invalid.peek().is_some() {
            let chunk_momentary: Vec<H256> =
                momentary.by_ref().take(pool::DEFAULT_POOL_COUNT).collect();
            let remaining = pool::DEFAULT_POOL_COUNT - chunk_momentary.len();
            let chunk_invalid: Vec<H256> = invalid.by_ref().take(remaining).collect();
            let removed = self.client.call(PoolRemoveRequest {
                at: report.at,
                momentary: chunk_momentary,
                invalid: chunk_invalid,
            })?;
            for wire in removed {
                output.push(Arc::new(RemoteTransaction::decode(wire)?));
            }
        }
        Ok(output)
    }

    /// The latest pool publication.
    pub fn inventory(&self) -> Result<Arc<PoolInventory>, BoundaryError> {
        if let Some(cached) = self.cached_inventory() {
            return Ok(cached);
        }
        let reply = self.client.call(PoolSnapshotRequest)?;
        let room = self.memory.charge(PoolInventory::bytes(&reply)).map_err(no_room)?;
        Ok(self.install(PoolInventory::decode(reply, room)?))
    }

    /// Waits locally on the shared page until the pool maintains `at` (or `timeout` elapses),
    /// then reads a non-waiting `PoolSnapshot` and returns ready transactions only if validated at `at`
    /// (or an empty inventory when the pool is parked with zero transactions).
    pub async fn ready_for_block(
        &self,
        at: &H256,
        timeout: Option<Duration>,
    ) -> Result<Option<Arc<PoolInventory>>, BoundaryError> {
        self.wait_for_maintained(at, timeout).await;
        let inventory = self.inventory_async().await?;
        let usable = inventory.at.is_none_or(|validated| validated == *at);
        Ok(if usable { Some(inventory) } else { None })
    }

    /// Polls per-transaction `PoolStatuses` records for all watched transactions, requesting each
    /// hash's minimum next index in chunks of `DEFAULT_POOL_COUNT`.
    ///
    /// A watcher whose client left drops its stream here and stays active until its terminal status
    /// (or explicit `TxStatusOutcome::Missing`) so the node frees every watched record.
    pub fn poll_statuses(&self) -> Result<(), BoundaryError> {
        let watches: Vec<(H256, u64)> = {
            let mut cache = self.cache.lock();
            for watcher in cache.watchers.values_mut().flatten() {
                if watcher.sink.as_ref().is_some_and(mpsc::Sender::is_closed) {
                    watcher.sink = None;
                }
            }
            cache
                .watchers
                .iter()
                .filter_map(|(&hash, entries)| {
                    entries.iter().map(|entry| entry.next_index).min().map(|min| (hash, min))
                })
                .collect()
        };
        if watches.is_empty() {
            return Ok(());
        }

        let (chunks, remainder) = watches.as_chunks::<{ pool::DEFAULT_POOL_COUNT }>();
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
    pub fn poll_ready(&self) -> Result<(), BoundaryError> {
        // Bound: each `has_more` page must advance `ready_cursor`.
        loop {
            let since_seq = self.cache.lock().ready_cursor;
            let reply = self.client.call(PoolReadyRequest { since_seq })?;
            let page_lagged = since_seq.saturating_add(1) < reply.earliest_seq;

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
                }
            }

            if !reply.has_more {
                return Ok(());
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
                progressed |= deliver_status_record(&mut cache.watchers, requested, record)?;
            }

            if !reply.has_more {
                return Ok(());
            }
            if !progressed {
                return Err(BoundaryError::Frame(FrameError::Malformed));
            }
            watches.retain_mut(|watch| advance_watch(&cache.watchers, watch));
        }
        Ok(())
    }

    async fn inventory_async(&self) -> Result<Arc<PoolInventory>, BoundaryError> {
        if let Some(cached) = self.cached_inventory() {
            return Ok(cached);
        }
        let reply = self.client.call_blocking(PoolSnapshotRequest).await?;
        let room = self.memory.charge_async(PoolInventory::bytes(&reply)).await.map_err(no_room)?;
        Ok(self.install(PoolInventory::decode(reply, room)?))
    }

    fn cached_inventory(&self) -> Option<Arc<PoolInventory>> {
        let revision = self.shared_page.snapshot().ready_revision;
        let stale = {
            let mut cache = self.cache.lock();
            if cache.inventory.as_ref().is_some_and(|kept| kept.ready_revision == revision) {
                return cache.inventory.clone();
            }
            cache.inventory.take()
        };
        drop(stale);
        None
    }

    fn install(&self, inventory: PoolInventory) -> Arc<PoolInventory> {
        let inventory = Arc::new(inventory);
        let replaced = {
            let mut cache = self.cache.lock();
            if cache
                .inventory
                .as_ref()
                .is_none_or(|existing| inventory.ready_revision >= existing.ready_revision)
            {
                cache.inventory.replace(Arc::clone(&inventory))
            } else {
                None
            }
        };
        drop(replaced);
        inventory
    }
}

fn no_room(_refused: MemoryError) -> BoundaryError {
    BoundaryError::Frame(FrameError::Limit)
}

fn ready_iterator(
    inventory: Result<Arc<PoolInventory>, BoundaryError>,
) -> Box<dyn ReadyTransactions<Item = Arc<RemoteTransaction>> + Send> {
    Box::new(RemoteReadyIterator { inventory: inventory.ok(), index: 0 })
}

fn requested_watch_index(watches: &[(H256, u64)], target: &H256) -> Result<u64, BoundaryError> {
    watches
        .binary_search_by_key(target, |&(hash, _)| hash)
        .ok()
        .and_then(|index| watches.get(index))
        .map(|&(_, next_index)| next_index)
        .ok_or(BoundaryError::Frame(FrameError::Malformed))
}

fn advance_watch(watchers: &BTreeMap<H256, Vec<Watcher>>, watch: &mut (H256, u64)) -> bool {
    let Some(next) = watchers
        .get(&watch.0)
        .and_then(|entries| entries.iter().map(|entry| entry.next_index).min())
    else {
        return false;
    };
    watch.1 = next;
    true
}

struct StatusStep {
    index: u64,
    next_index: u64,
    terminal: bool,
    status: TransactionStatus<H256, H256>,
}

fn deliver_step(watcher: &mut Watcher, step: &StatusStep, progressed: &mut bool) -> bool {
    if watcher.next_index != step.index {
        return true;
    }
    watcher.next_index = step.next_index;
    *progressed = true;
    // A client that left or lets its queue fill loses the stream, never the cursor.
    if let Some(sink) = &mut watcher.sink
        && sink.try_send(step.status.clone()).is_err()
    {
        watcher.sink = None;
    }
    !step.terminal
}

fn deliver_status_record(
    watchers: &mut BTreeMap<H256, Vec<Watcher>>,
    requested_index: u64,
    record: TxStatusRecord,
) -> Result<bool, BoundaryError> {
    let TxStatusOutcome::Entries { start_index, statuses } = record.outcome else {
        return Ok(watchers.remove(&record.hash).is_some());
    };
    if start_index > requested_index {
        return Err(BoundaryError::Frame(FrameError::Malformed));
    }
    let Some(entries) = watchers.get_mut(&record.hash) else { return Ok(false) };
    let mut progressed = false;
    for (offset, wire_status) in statuses.into_iter().enumerate() {
        let step_offset =
            u64::try_from(offset).map_err(|_error| BoundaryError::Frame(FrameError::Malformed))?;
        let index = start_index
            .checked_add(step_offset)
            .ok_or(BoundaryError::Frame(FrameError::Malformed))?;
        let next_index = index.checked_add(1).ok_or(BoundaryError::Frame(FrameError::Malformed))?;
        let step = StatusStep {
            index,
            next_index,
            terminal: wire_status.is_terminal(),
            status: TransactionStatus::from(wire_status),
        };
        entries.retain_mut(|watcher| deliver_step(watcher, &step, &mut progressed));
    }
    if entries.is_empty() {
        let _ = watchers.remove(&record.hash);
    }
    Ok(progressed)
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
            | BoundaryError::Ended { ran: _, waited: _ }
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
                    extrinsic: bytes::Bytes::from(xt.encode()),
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
        let request = PoolSubmitRequest {
            at,
            source: wire_source,
            extrinsic: bytes::Bytes::from(xt.encode()),
            watch: false,
        };
        self.client
            .call_blocking(request)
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
        Ok(Box::pin(self.watch(&at, wire_source, bytes::Bytes::from(xt.encode())).await?))
    }

    async fn ready_at(
        &self,
        at: H256,
    ) -> Box<dyn ReadyTransactions<Item = Arc<Self::InPoolTransaction>> + Send> {
        self.wait_for_maintained(&at, None).await;
        ready_iterator(self.inventory_async().await)
    }

    fn ready(&self) -> Box<dyn ReadyTransactions<Item = Arc<Self::InPoolTransaction>> + Send> {
        ready_iterator(self.inventory())
    }

    fn futures(&self) -> Vec<Self::InPoolTransaction> {
        match self.inventory() {
            Ok(inventory) => inventory.future.iter().map(|tx| (**tx).clone()).collect(),
            Err(_) => Vec::new(),
        }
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
        BlakeTwo256::hash_of(xt)
    }

    fn ready_transaction(&self, hash: &Self::Hash) -> Option<Arc<Self::InPoolTransaction>> {
        let inventory = self.inventory().ok()?;
        inventory.ready.iter().find(|tx| tx.hash() == hash).cloned()
    }

    fn report_invalid(
        &self,
        at: Option<H256>,
        invalid_tx_errors: TxInvalidityReportMap<Self::Hash>,
    ) -> Vec<Arc<Self::InPoolTransaction>> {
        match self.remove_invalid(at.as_ref(), invalid_tx_errors) {
            Ok(removed) => removed,
            Err(_) => Vec::new(),
        }
    }

    async fn ready_at_with_timeout(
        &self,
        at: H256,
        timeout: Duration,
    ) -> Box<dyn ReadyTransactions<Item = Arc<Self::InPoolTransaction>> + Send> {
        self.wait_for_maintained(&at, Some(timeout)).await;
        ready_iterator(self.inventory_async().await)
    }
}

#[jsonrpsee::core::async_trait]
impl MaintainedTransactionPool for RemotePool {
    async fn maintain(&self, _event: ChainEvent<Self::Block>) {}
}

/// Serving-process reader of node health, listener/peer counts, and sync transitions.
#[derive(Clone)]
pub struct RemoteSystem {
    client: BoundaryClient,
    shared_page: Arc<SharedPageReader>,
    sync_tx: Arc<watch::Sender<bool>>,
}

impl RemoteSystem {
    /// Creates a remote system reader over `client` and `shared_page`.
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

    /// Reads the node's current sync progress from N's `system_syncState` service method.
    pub async fn sync_state(&self) -> Result<SyncState<u32>, BoundaryError> {
        let request = ServiceCallRequest {
            method: String::from("system_syncState"),
            params: None,
            deny_unsafe: true,
            max_response: u32::try_from(boundary::CALL_BYTES).expect("CALL_BYTES fits in u32"),
        };
        let reply = self.client.call_blocking(request).await?;
        match reply {
            ServiceCallReply::Result(raw) => serde_json::from_str(&raw)
                .map_err(|_error| BoundaryError::Frame(FrameError::Malformed)),
            ServiceCallReply::Error { code: _, message, data: _ } => {
                Err(BoundaryError::Remote(WireError::Internal(message)))
            }
        }
    }
}

impl fmt::Debug for RemoteSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteSystem").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use shukuzo_workers::shared_page::Snapshot;

    use super::*;
    use crate::boundary::wire::Request;
    use crate::rpc::remote::tests;

    #[test]
    fn a_watcher_without_a_reader_still_reaches_its_terminal_status() {
        let step = |index, terminal| StatusStep {
            index,
            next_index: index + 1,
            terminal,
            status: TransactionStatus::Ready,
        };
        let (slow, unread) = mpsc::channel(QUEUED_STATUSES);
        let (left, stream) = mpsc::channel(QUEUED_STATUSES);
        drop(stream);
        for sink in [slow, left] {
            let mut watcher = Watcher { next_index: 0, sink: Some(sink) };
            let last = 2 * u64::try_from(QUEUED_STATUSES).unwrap();
            for index in 0..last {
                assert!(deliver_step(&mut watcher, &step(index, false), &mut false));
            }
            assert!(watcher.sink.is_none());
            assert!(!deliver_step(&mut watcher, &step(last, true), &mut false));
        }
        drop(unread);
    }

    #[test]
    fn remove_invalid_and_inventory_propagate_boundary_limit() {
        let transport = tests::scripted(|request, _| match request {
            Request::PoolSnapshot(_) | Request::PoolRemove(_) => {
                Err(BoundaryError::Remote(WireError::Limit))
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let reader = tests::make_reader(&Snapshot::initial(&[1; 32], 0));
        let pool = RemotePool::new(&tests::memory(), BoundaryClient::new(transport), reader);

        assert!(matches!(pool.inventory(), Err(BoundaryError::Remote(WireError::Limit))));
        assert!(matches!(
            pool.remove_invalid(None, core::iter::once((H256::repeat_byte(7), None)).collect()),
            Err(BoundaryError::Remote(WireError::Limit))
        ));
        assert!(pool.ready().next().is_none());
        assert!(pool.futures().is_empty());
        assert!(pool.ready_transaction(&H256::repeat_byte(7)).is_none());
        assert!(
            pool.report_invalid(None, core::iter::once((H256::repeat_byte(7), None)).collect())
                .is_empty()
        );
    }

    #[test]
    fn advancing_ready_revision_releases_the_stale_inventory_before_charging_the_next() {
        let payload = vec![0xAB; 4096].encode();
        let entry = |bytes: &[u8], byte| PooledTransaction {
            hash: H256::repeat_byte(byte),
            extrinsic: Vec::from(bytes),
            first_provides: None,
        };
        let revision = Arc::new(core::sync::atomic::AtomicU64::new(1));
        let seen = Arc::clone(&revision);
        let reply_payload = payload.clone();
        let transport = tests::scripted(move |request, _| match request {
            Request::PoolSnapshot(_) => {
                let current = seen.load(core::sync::atomic::Ordering::Relaxed);
                let reply = PoolSnapshotReply {
                    ready_revision: current,
                    at: Some(H256::repeat_byte(1)),
                    ready: vec![entry(&reply_payload, u8::try_from(current).unwrap())],
                    future: Vec::new(),
                };
                Ok(reply.encode())
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let initial = Snapshot { ready_revision: 1, ..Snapshot::initial(&[1; 32], 0) };
        let writer = shukuzo_workers::shared_page::SharedPageWriter::try_new(&initial).unwrap();
        let reader = Arc::new(writer.reader().unwrap());
        let one = PoolInventory::bytes(&PoolSnapshotReply {
            ready_revision: 1,
            at: Some(H256::repeat_byte(1)),
            ready: vec![entry(&payload, 1)],
            future: Vec::new(),
        });
        let memory = Arc::new(Budget::try_new(one).unwrap());
        let pool = RemotePool::new(&memory, BoundaryClient::new(transport), reader);

        let first = pool.inventory().unwrap();
        assert_eq!(first.ready_revision, 1);
        drop(first);

        revision.store(2, core::sync::atomic::Ordering::Relaxed);
        writer.publish_pool(&shukuzo_workers::shared_page::PoolUpdate {
            seq: 1,
            status_seq: 0,
            ready_revision: 2,
            maintained: Some((0, [1; 32])),
            ready: 1,
            ready_bytes: 4096,
            future: 0,
            future_bytes: 0,
        });
        let second = pool.inventory().unwrap();
        assert_eq!(second.ready_revision, 2);
        assert_eq!(second.ready[0].hash(), &H256::repeat_byte(2));
    }
}
