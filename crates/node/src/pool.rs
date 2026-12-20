mod bans;
mod entries;
mod forks;
mod graph;
#[cfg(test)]
mod tests;
pub(crate) mod validation;
mod worker;

use core::pin::Pin;
use core::time::Duration;
use core::{error, fmt, iter, mem};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) use forks::{Ready, SdkError};
use futures::channel::mpsc::Sender;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_service::Role;
use sc_transaction_pool::PoolLimit;
use sc_transaction_pool_api::error::Error;
use sc_transaction_pool_api::{
    ChainEvent, ImportNotificationStream, InPoolTransaction as _, LocalTransactionPool,
    MaintainedTransactionPool, PoolStatus, ReadyTransactions, TransactionStatusStream,
    TxInvalidityReportMap,
};
use shukuzo_core::block::Block;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::{SeedableRandomState, Store, StoreError};
use shukuzo_workers::shared_page::SharedPageWriter;
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionTag, TransactionValidityError,
};
use substrate_prometheus_endpoint::{Counter, PrometheusError, Registry, U64};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::boundary::wire::{
    InvalidityKind, PoolReadyReply, PoolSnapshotReply, PoolStatusesReply, PoolSubmitReply,
    PooledTransaction, ReadyPromotion, WireTransactionSource,
};
use crate::pool::validation::Valid;
use crate::pool::worker::{Chain, Maintenance, Metrics, StatusLog, Worker};
use crate::service::Client;

/// sc-cli's default `--pool-limit`.
pub(crate) const DEFAULT_POOL_COUNT: usize = 8192;
/// sc-cli's default `--pool-kbytes`.
const POOL_KBYTES: usize = 20480;
/// The SDK's ban time where no `--tx-ban-seconds` states one.
const BAN_SECONDS: u64 = 30 * 60;
/// How many commands wait for the pool's task before a sender waits or sheds.
const COMMANDS: usize = 16;
/// How many announcements of ready transactions wait for one subscriber before the pool sheds.
pub(crate) const ANNOUNCEMENTS: usize = 1024;
// reason: both Arc allocations retain their control words beside the transaction and extrinsic.
const TRANSACTION_BYTES: usize =
    size_of::<Transaction>() + size_of::<OpaqueExtrinsic>() + 4 * size_of::<usize>();

/// Reasons the transaction pool fails on its own rather than refusing a transaction.
#[derive(Debug)]
pub(crate) enum PoolError {
    /// The pool refused to hold the transactions of a new best block's route.
    GatherRoute(Box<Error>),
    /// The runtime refused to initialize the block a transaction is validated in.
    InitializeBlock(Box<sp_api::ApiError>),
    /// A configured limit of the pool overflows the address space.
    LimitOverflow,
    /// The runtime's transaction validity does not decode.
    MalformedValidity(parity_scale_codec::Error),
    /// The runtime has no `TaggedTransactionQueue` API.
    MissingApi,
    /// The allocator refused a request.
    OutOfMemory,
    /// The store refused to pin a validation's block.
    PinBlock(Box<sp_blockchain::Error>),
    /// The ready transactions could not be published.
    PublishReady(Box<Error>),
    /// The client could not read the number of a validation's block.
    ReadBlockNumber(Box<sp_blockchain::Error>),
    /// The client could not read the route to a new best block.
    ReadTreeRoute(Box<sp_blockchain::Error>),
    /// The runtime's API version could not be read.
    ReadVersion(Box<sp_api::ApiError>),
    /// The metrics registry refused the pool's metrics.
    RegisterMetrics(Box<PrometheusError>),
    /// The validation thread pool could not be started.
    StartValidationThreads(Box<rayon::ThreadPoolBuildError>),
    /// The store refused a memory charge or a read; the inner error says why.
    Store(StoreError),
    /// The client holds no block `hash` to validate in.
    UnknownBlock {
        /// The block's hash.
        hash: H256,
    },
    /// The runtime refused to validate the transaction.
    ValidateTransaction(Box<sp_api::ApiError>),
    /// A validation's job ended without recording its answer.
    ValidationClosed,
}

impl fmt::Display for PoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::GatherRoute(_) => f.write_str("gather route transactions"),
            Self::InitializeBlock(_) => f.write_str("initialize transaction validation"),
            Self::LimitOverflow => {
                f.write_str("a transaction pool limit exceeds addressable memory")
            }
            Self::MalformedValidity(_) => f.write_str("decode transaction validity"),
            Self::MissingApi => f.write_str("runtime has no TaggedTransactionQueue API"),
            Self::OutOfMemory => f.write_str("allocator refused the request"),
            Self::PinBlock(_) => f.write_str("pin validation block"),
            Self::PublishReady(_) => f.write_str("publish transaction pool"),
            Self::ReadBlockNumber(_) => f.write_str("read validation block number"),
            Self::ReadTreeRoute(_) => f.write_str("read route to best block"),
            Self::RegisterMetrics(_) => f.write_str("register transaction pool metrics"),
            Self::ReadVersion(_) => f.write_str("read transaction API version"),
            Self::StartValidationThreads(_) => f.write_str("start transaction validation threads"),
            Self::Store(_) => f.write_str("transaction pool failed in the store"),
            Self::UnknownBlock { hash } => write!(f, "validation block {hash:#x} is unknown"),
            Self::ValidateTransaction(_) => f.write_str("validate transaction"),
            Self::ValidationClosed => f.write_str("validation ended without its answer"),
        }
    }
}

impl error::Error for PoolError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::InitializeBlock(source)
            | Self::ReadVersion(source)
            | Self::ValidateTransaction(source) => Some(source.as_ref()),
            Self::MalformedValidity(source) => Some(source),
            Self::GatherRoute(source) | Self::PublishReady(source) => Some(source.as_ref()),
            Self::PinBlock(source)
            | Self::ReadBlockNumber(source)
            | Self::ReadTreeRoute(source) => Some(source.as_ref()),
            Self::RegisterMetrics(source) => Some(source.as_ref()),
            Self::StartValidationThreads(source) => Some(source.as_ref()),
            Self::Store(source) => Some(source),
            Self::LimitOverflow
            | Self::MissingApi
            | Self::OutOfMemory
            | Self::UnknownBlock { hash: _ }
            | Self::ValidationClosed => None,
        }
    }
}

// plainstyle-allow(error-from): pool failures retain the store transport classification of each memory refusal.
impl From<MemoryError> for PoolError {
    fn from(source: MemoryError) -> Self {
        Self::Store(StoreError::from(source))
    }
}

impl From<StoreError> for PoolError {
    fn from(source: StoreError) -> Self {
        Self::Store(source)
    }
}

pub(crate) struct Transaction {
    hash: H256,
    data: Arc<OpaqueExtrinsic>,
    bytes: Charge,
    #[expect(dead_code, reason = "keeps the transaction metadata charged for its lifetime")]
    metadata: Charge,
}

pub(crate) struct Incoming {
    hash: H256,
    data: OpaqueExtrinsic,
    bytes: Charge,
}

impl Incoming {
    fn try_new(data: OpaqueExtrinsic, bytes: &Arc<Budget>) -> Result<Self, Error> {
        let size = data.encoded_size();
        let Ok(charge) = bytes.charge(size) else { return Err(Error::ImmediatelyDropped) };
        // reason: hash_of uses the codec's loose size hint; encode_to keeps exact capacity.
        let Ok(_workspace) = bytes.charge(size) else { return Err(Error::ImmediatelyDropped) };
        let mut encoded = Vec::with_capacity(size);
        data.encode_to(&mut encoded);
        let hash = BlakeTwo256::hash(&encoded);
        Ok(Self { hash, data, bytes: charge })
    }
}

impl Transaction {
    fn try_new(
        data: OpaqueExtrinsic,
        bytes: &Arc<Budget>,
        metadata: &Arc<Budget>,
    ) -> Result<Arc<Self>, Error> {
        Self::capture(Incoming::try_new(data, bytes)?, metadata)
    }

    fn capture(incoming: Incoming, metadata: &Arc<Budget>) -> Result<Arc<Self>, Error> {
        let Ok(charge) = metadata.charge(TRANSACTION_BYTES) else {
            return Err(Error::ImmediatelyDropped);
        };
        let Incoming { hash, data, bytes } = incoming;
        Ok(Arc::new(Self { hash, data: Arc::new(data), bytes, metadata: charge }))
    }

    fn encoded_len(&self) -> usize {
        self.bytes.bytes()
    }
}

/// Whether a submission records per-transaction status transitions in the node.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatchMode {
    Unwatched,
    Watched { generation: u64 },
}

/// Error returned when a boundary pool command arrives after the pool worker has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolStopped;

/// What the handle asks of the pool's task.
pub(crate) enum Command {
    Submit {
        at: H256,
        source: TransactionSource,
        transaction: Incoming,
        watch: WatchMode,
        reply: oneshot::Sender<Result<PoolSubmitReply, SdkError>>,
    },
    /// A local transaction, whose submitter's thread waits for the answer.
    Local { at: H256, transaction: Incoming, reply: oneshot::Sender<Result<H256, SdkError>> },
    /// The ready transactions at a block, once the pool has a fork there.
    Ready { at: H256, reply: oneshot::Sender<Arc<Ready>> },
    /// The ready transactions at a block from what the pool holds now.
    Light { at: H256, reply: oneshot::Sender<Arc<Ready>> },
    /// An invalidity report takes effect before the caller receives the removed transactions.
    Report { report: Report, reply: oneshot::Sender<Vec<Arc<Valid>>> },
}

/// The best fork's transactions as the pool's task last published them.
pub(crate) struct Snapshot {
    ready: Option<Arc<Ready>>,
    future: Vec<Arc<Valid>>,
}

impl Snapshot {
    pub(crate) fn ready(&self) -> Option<&Ready> {
        self.ready.as_deref()
    }

    pub(crate) fn status(&self) -> Option<&PoolStatus> {
        self.ready.as_ref().map(|ready| ready.status())
    }

    pub(crate) fn transactions(&self) -> impl Iterator<Item = &Arc<Valid>> {
        self.ready.iter().flat_map(|ready| ready.transactions()).chain(&self.future)
    }
}

/// The transactions one caller reported, for the pool's task to take out.
pub(crate) struct Report {
    /// The block whose fork alone gives up the stale and future transactions.
    pub at: Option<H256>,
    /// The transactions reported stale or future.
    pub momentary: Vec<H256>,
    pub invalid: Vec<H256>,
}

impl Report {
    fn is_noop(&self) -> bool {
        self.invalid.is_empty() && (self.at.is_none() || self.momentary.is_empty())
    }
}

struct Published {
    snapshot: Arc<Snapshot>,
    ready_revision: u64,
    former: forks::FormerReady,
    sinks: Vec<Sender<H256>>,
    promotions: Option<broadcast::Sender<(H256, Arc<Valid>)>>,
}

impl Published {
    fn promote(&mut self, hashes: &[H256]) {
        let Some(promotions) = &self.promotions else { return };
        for hash in hashes {
            let entry = self.snapshot.ready.as_ref().and_then(|ready| {
                ready.find(hash).map(|(transaction, _)| (ready.at(), Arc::clone(transaction)))
            });
            let Some(entry) = entry else {
                // A reader must resubscribe if any promotion lacks its original payload.
                self.promotions = None;
                return;
            };
            if promotions.send(entry).is_err() {
                self.promotions = None;
                return;
            }
        }
    }
}

/// What the pool's task publishes for the answers that do not wait for it.
pub(crate) struct Shared {
    published: Mutex<Published>,
    status_log: Arc<StatusLog>,
}

impl Shared {
    /// An active ready transaction has a mempool entry in the same publication.
    fn imported(&self, hash: &H256) -> bool {
        let published = self.published.lock();
        published.snapshot.ready.as_ref().is_some_and(|ready| ready.find(hash).is_some())
    }

    /// Publishes `snapshot` and announces the transactions that became ready to the subscribers.
    fn publish(
        &self,
        snapshot: Snapshot,
        maintained: Option<&(u32, H256)>,
        former: Option<forks::FormerReady>,
        announced: &[H256],
    ) {
        let counts = snapshot.status().cloned().unwrap_or(PoolStatus {
            ready: 0,
            ready_bytes: 0,
            future: 0,
            future_bytes: 0,
        });
        let mut ready_promotions = Vec::new();
        if !announced.is_empty()
            && let Some(ready) = &snapshot.ready
        {
            let at = ready.at();
            for hash in announced {
                if let Some((transaction, _)) = ready.find(hash) {
                    let mut extrinsic = Vec::with_capacity(transaction.data().encoded_size());
                    transaction.data().encode_to(&mut extrinsic);
                    ready_promotions.push(ReadyPromotion { hash: *hash, at, extrinsic });
                }
            }
        }
        let snapshot = Arc::new(snapshot);
        let (ready_revision, previous, previous_ready) = {
            let mut published = self.published.lock();
            let same_ready = match (&published.snapshot.ready, &snapshot.ready) {
                (Some(current), Some(next)) => Arc::ptr_eq(current, next),
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if !same_ready {
                published.ready_revision = published.ready_revision.saturating_add(1);
            }
            let ready_revision = published.ready_revision;
            let previous = mem::replace(&mut published.snapshot, snapshot);
            if !announced.is_empty() {
                published.sinks.retain_mut(|sink| announce(sink, announced));
                published.promote(announced);
            }
            (
                ready_revision,
                previous,
                former.map(|replacement| mem::replace(&mut published.former, replacement)),
            )
        };
        let maintained_raw = maintained.map(|(number, hash)| (*number, hash.0));
        self.status_log.publish_snapshot(
            ready_revision,
            maintained_raw.as_ref(),
            &counts,
            &ready_promotions,
        );
        drop((previous, previous_ready));
    }

    fn ready(&self) -> Option<Arc<Ready>> {
        self.published.lock().snapshot.ready.clone()
    }

    fn ready_at(&self, at: &H256) -> Option<Arc<Ready>> {
        let published = self.published.lock();
        if let Some(ready) = &published.snapshot.ready
            && ready.at() == *at
        {
            return Some(Arc::clone(ready));
        }
        published.former.at(at)
    }
}

/// Whether `sink` still has its subscriber after the announcement.
fn announce(sink: &mut Sender<H256>, hashes: &[H256]) -> bool {
    for hash in hashes {
        if let Err(error) = sink.try_send(*hash) {
            // reason: a full sink sheds; the network's periodic propagation covers the rest.
            return !error.is_disconnected();
        }
    }
    true
}

/// The ready transactions of one fork in the order a block takes them: the best one first, by
/// priority and then by earlier promotion, among those whose providers are all before it.
struct Transactions {
    ready: Arc<Ready>,
    next: usize,
    /// The tags of the transactions reported invalid or passed over, each with the promotion of
    /// its provider.
    withheld: HashMap<TransactionTag, u64, SeedableRandomState>,
}

impl Transactions {
    /// Withholds the transaction's provided tags from the transactions that waited for them.
    fn withhold(&mut self, transaction: &Valid, promotion: u64) {
        for tag in transaction.provides() {
            let _ = self.withheld.insert(tag.clone(), promotion);
        }
    }

    fn waits(&self, transaction: &Valid, promotion: u64) -> bool {
        transaction
            .requires()
            .iter()
            .any(|tag| self.withheld.get(tag).is_some_and(|provider| *provider < promotion))
    }
}

impl Iterator for Transactions {
    type Item = Arc<Valid>;

    fn next(&mut self) -> Option<Arc<Valid>> {
        // Bound: advance one ready slot until a transaction passes or the view ends.
        loop {
            let (transaction, promotion) = self.ready.at_position(self.next)?;
            let transaction = Arc::clone(transaction);
            self.next += 1;
            if self.withheld.is_empty() || !self.waits(&transaction, promotion) {
                return Some(transaction);
            }
            self.withhold(&transaction, promotion);
        }
    }
}

impl ReadyTransactions for Transactions {
    /// Passes over the transactions that need `transaction`, as the SDK's iterator skips the
    /// chains of a transaction its block refused.
    fn report_invalid(&mut self, transaction: &Arc<Valid>) {
        let ready = Arc::clone(&self.ready);
        if let Some((transaction, promotion)) = ready.find(transaction.hash()) {
            self.withhold(transaction, promotion);
        }
    }
}

fn transactions(
    ready: Option<Arc<Ready>>,
    hasher: SeedableRandomState,
) -> Box<dyn ReadyTransactions<Item = Arc<Valid>> + Send> {
    match ready {
        Some(ready) => {
            Box::new(Transactions { ready, next: 0, withheld: HashMap::with_hasher(hasher) })
        }
        None => Box::new(iter::empty()),
    }
}

fn stopped() -> SdkError {
    SdkError::from(Error::ImmediatelyDropped)
}

/// Converts one pool-validated transaction into its wire `PooledTransaction`, charging its owned
/// byte buffers against `charge`.
pub(crate) fn pooled_transaction(
    transaction: &Valid,
    charge: &mut Charge,
) -> Result<PooledTransaction, MemoryError> {
    let extrinsic_len = transaction.data().encoded_size();
    let requires_bytes: usize =
        transaction.requires().iter().map(|tag| size_of::<TransactionTag>() + tag.len()).sum();
    let provides_bytes: usize =
        transaction.provides().iter().map(|tag| size_of::<TransactionTag>() + tag.len()).sum();
    charge
        .grow(size_of::<PooledTransaction>() + extrinsic_len + requires_bytes + provides_bytes)?;
    let mut extrinsic = Vec::with_capacity(extrinsic_len);
    transaction.data().encode_to(&mut extrinsic);
    Ok(PooledTransaction {
        hash: *transaction.hash(),
        extrinsic,
        priority: *transaction.priority(),
        longevity: *transaction.longevity(),
        requires: Vec::from(transaction.requires()),
        provides: Vec::from(transaction.provides()),
        propagate: transaction.is_propagable(),
        source: match transaction.source() {
            TransactionSource::Local => WireTransactionSource::Local,
            TransactionSource::External | TransactionSource::InBlock => {
                WireTransactionSource::External
            }
        },
    })
}

/// What bounds the pool: the limits of its ready and future queues, and how long a refused
/// transaction stays out.
pub(crate) struct Limits {
    pub ready: PoolLimit,
    pub future: PoolLimit,
    pub ban_time: Duration,
}

impl Limits {
    /// The SDK's default limits (`transaction_pool_params.rs:46-61`), as its
    /// `TransactionPoolOptions::new_with_params` derives them: the future queue holds a tenth of
    /// the ready queue.
    pub(crate) const fn sdk() -> Self {
        let total_bytes = POOL_KBYTES * 1024;
        Self {
            ready: PoolLimit { count: DEFAULT_POOL_COUNT, total_bytes },
            future: PoolLimit { count: DEFAULT_POOL_COUNT / 10, total_bytes: total_bytes / 10 },
            ban_time: Duration::from_secs(BAN_SECONDS),
        }
    }
}

/// The node's transaction pool: the handle of the task that owns the transactions.
///
/// It serves the SDK's pool traits. Submissions, maintenance and the ready transactions of a
/// named block are answered by the task in order; status, the best fork's transactions and
/// subscriptions are answered from what the task last published.
pub struct TransactionPool {
    hasher: SeedableRandomState,
    commands: mpsc::Sender<Command>,
    maintenance: mpsc::Sender<Maintenance>,
    shared: Arc<Shared>,
    bytes: Arc<Budget>,
    submitted: Option<Counter<U64>>,
}

impl TransactionPool {
    /// The pool over `client` within `limits` and the task that serves it, whose validations
    /// `spawn` runs.
    pub(crate) fn try_new(
        client: Arc<Client>,
        store: Arc<Store>,
        spawn: Arc<dyn SpawnNamed>,
        registry: Option<&Registry>,
        limits: Limits,
        role: Role,
    ) -> Result<(Self, Worker), PoolError> {
        let metrics = registry
            .map(Metrics::try_new)
            .transpose()
            .map_err(|error| PoolError::RegisterMetrics(Box::new(error)))?;
        let (commands, received) = mpsc::channel(COMMANDS);
        let (maintenance, events) = mpsc::channel(COMMANDS);
        let snapshot = Arc::new(Snapshot { ready: None, future: Vec::new() });
        let published = Mutex::new(Published {
            snapshot,
            ready_revision: 0,
            former: forks::FormerReady::EMPTY,
            sinks: Vec::new(),
            promotions: None,
        });
        let hasher = *store.hasher();
        let status_log = Arc::new(StatusLog::new(hasher, &limits.ready));
        let shared = Arc::new(Shared { published, status_log });
        let validators = validation::threads()?;
        let chain = Chain { client, store, spawn, validators, limits, role };
        let submitted = metrics.as_ref().map(Metrics::submitted);
        let worker = Worker::try_new(chain, received, events, Arc::clone(&shared), metrics)?;
        let bytes = Arc::clone(worker.bytes());
        Ok((Self { hasher, commands, maintenance, shared, bytes, submitted }, worker))
    }

    /// The native block and its ready and queued transactions, taken from one publication.
    pub fn inventory(&self) -> Option<(H256, Vec<Arc<Valid>>)> {
        let snapshot = self.snapshot();
        let ready = snapshot.ready.as_ref()?;
        let transactions = ready.transactions().chain(&snapshot.future).map(Arc::clone).collect();
        Some((ready.at(), transactions))
    }

    pub(crate) fn snapshot(&self) -> Arc<Snapshot> {
        Arc::clone(&self.shared.published.lock().snapshot)
    }

    /// Attaches the node's shared status page so every pool status append and count change
    /// publishes `PoolUpdate` atomically.
    pub(crate) fn attach_shared_page(&self, writer: Arc<SharedPageWriter>) {
        self.shared.status_log.attach_shared_page(writer);
    }

    /// Submits one transaction with explicit watch mode.
    pub(crate) async fn submit_boundary(
        &self,
        at: &H256,
        source: TransactionSource,
        xt: OpaqueExtrinsic,
        watch: WatchMode,
    ) -> Result<PoolSubmitReply, Box<SdkError>> {
        let transaction = self.incoming(xt).map_err(|error| Box::new(SdkError::from(error)))?;
        let (reply, answer) = oneshot::channel();
        let command = Command::Submit { at: *at, source, transaction, watch, reply };
        if self.commands.send(command).await.is_err() {
            return Err(Box::new(stopped()));
        }
        match answer.await {
            Ok(result) => result.map_err(Box::new),
            Err(_) => Err(Box::new(stopped())),
        }
    }

    /// Reads per-transaction watched status transitions from each watcher's `next_index`.
    pub(crate) fn poll_statuses(
        &self,
        watches: &[(H256, u64)],
        charge: &mut Charge,
    ) -> Result<PoolStatusesReply, MemoryError> {
        self.shared.status_log.poll_statuses(watches, charge)
    }

    /// Reads newly-ready transaction promotions with `entry.seq > since_seq`.
    pub(crate) fn poll_ready(
        &self,
        since_seq: u64,
        charge: &mut Charge,
    ) -> Result<PoolReadyReply, MemoryError> {
        self.shared.status_log.poll_ready(since_seq, charge)
    }

    /// Captures the current published pool snapshot immediately without waiting for any block.
    pub(crate) fn snapshot_reply(
        &self,
        charge: &mut Charge,
    ) -> Result<PoolSnapshotReply, MemoryError> {
        let (snapshot, ready_revision) = {
            let published = self.shared.published.lock();
            (Arc::clone(&published.snapshot), published.ready_revision)
        };
        let at = snapshot.ready().map(Ready::at);
        let mut ready = Vec::new();
        if let Some(view) = snapshot.ready() {
            charge.reserve(&mut ready, view.transactions().len())?;
            for transaction in view.transactions() {
                ready.push(pooled_transaction(transaction, charge)?);
            }
        }
        let mut future = Vec::new();
        charge.reserve(&mut future, snapshot.future.len())?;
        for transaction in &snapshot.future {
            future.push(pooled_transaction(transaction, charge)?);
        }
        Ok(PoolSnapshotReply { ready_revision, at, ready, future })
    }

    /// Removes transactions reported invalid or momentarily stale/future on `at`.
    pub(crate) async fn remove_invalid(
        &self,
        at: Option<&H256>,
        reports: &[(H256, InvalidityKind)],
    ) -> Result<Vec<Arc<Valid>>, PoolStopped> {
        let mut report = Report {
            at: at.copied(),
            momentary: Vec::new(),
            invalid: Vec::with_capacity(reports.len()),
        };
        for &(hash, kind) in reports {
            match kind {
                InvalidityKind::Momentary => report.momentary.push(hash),
                InvalidityKind::Permanent => report.invalid.push(hash),
            }
        }
        if report.is_noop() {
            return Ok(Vec::new());
        }
        let (reply, answer) = oneshot::channel();
        if self.commands.send(Command::Report { report, reply }).await.is_err() {
            return Err(PoolStopped);
        }
        answer.await.map_err(|_closed| PoolStopped)
    }

    /// Starts a new boundary-server watch generation so an unwinding prior server cannot clear
    /// watches registered by a newly respawned serving process.
    pub(crate) fn begin_watch_generation(&self) -> u64 {
        self.shared.status_log.begin_generation()
    }

    /// Drops watched status records belonging to `generation` or earlier when a serving process
    /// disconnects, leaving any newer generation's watches intact.
    pub(crate) fn clear_watched_statuses(&self, generation: u64) {
        self.shared.status_log.clear_watched(generation);
    }

    /// Ready promotions carry their transaction through removal. A slow reader receives
    /// the broadcast channel's lag error when the retained events no longer cover its cursor.
    pub fn subscribe_ready(&self) -> broadcast::Receiver<(H256, Arc<Valid>)> {
        self.shared
            .published
            .lock()
            .promotions
            .get_or_insert_with(|| broadcast::Sender::new(ANNOUNCEMENTS))
            .subscribe()
    }

    /// A pending block needs a ready view at its exact parent. A failed or dropped request
    /// cannot establish that the pool has no transactions.
    pub(crate) async fn ready_for_block(&self, at: &H256) -> Option<Arc<Ready>> {
        self.awaited(at).await
    }

    /// A parked pool has no published view and no ready candidates. The caller's parent
    /// still distinguishes its empty views across best blocks.
    pub(crate) fn pending_revision(&self, ready: &Arc<Ready>) -> Option<u64> {
        let published = self.shared.published.lock();
        let current = match &published.snapshot.ready {
            Some(current) => Arc::ptr_eq(current, ready),
            None => ready.transactions().len() == 0,
        };
        if current { Some(published.ready_revision) } else { None }
    }

    fn incoming(&self, data: OpaqueExtrinsic) -> Result<Incoming, Error> {
        if let Some(submitted) = &self.submitted {
            submitted.inc();
        }
        let incoming = Incoming::try_new(data, &self.bytes)?;
        if self.commands.is_closed() {
            return Err(Error::ImmediatelyDropped);
        }
        if self.shared.imported(&incoming.hash) {
            return Err(Error::AlreadyImported(Box::new(incoming.hash)));
        }
        Ok(incoming)
    }

    fn synchronous<T, F: FnOnce(oneshot::Sender<T>) -> Command>(&self, command: F) -> Option<T> {
        let (reply, answer) = oneshot::channel();
        let command = command(reply);
        // reason: a node runtime worker hands its other tasks, including the pool, to another
        // worker while the SDK's synchronous call waits.
        tokio::task::block_in_place(|| {
            self.commands.blocking_send(command).ok()?;
            answer.blocking_recv().ok()
        })
    }

    /// The ready transactions at block `at`, once the pool has a fork there.
    async fn awaited(&self, at: &H256) -> Option<Arc<Ready>> {
        if let Some(ready) = self.shared.ready_at(at) {
            return Some(ready);
        }
        let (reply, ready) = oneshot::channel();
        self.commands.send(Command::Ready { at: *at, reply }).await.ok()?;
        ready.await.ok()
    }

    /// The ready transactions at block `at` from what the pool holds now.
    async fn light(&self, at: &H256) -> Option<Arc<Ready>> {
        let (reply, ready) = oneshot::channel();
        self.commands.send(Command::Light { at: *at, reply }).await.ok()?;
        ready.await.ok()
    }
}

#[jsonrpsee::core::async_trait]
impl sc_transaction_pool_api::TransactionPool for TransactionPool {
    type Block = Block;
    type Hash = H256;
    type InPoolTransaction = Valid;
    type Error = SdkError;

    async fn submit_at(
        &self,
        at: H256,
        source: TransactionSource,
        xts: Vec<OpaqueExtrinsic>,
    ) -> Result<Vec<Result<H256, SdkError>>, SdkError> {
        let mut results = Vec::with_capacity(xts.len());
        for xt in xts {
            results.push(self.submit_one(at, source, xt).await);
        }
        Ok(results)
    }

    async fn submit_one(
        &self,
        at: H256,
        source: TransactionSource,
        xt: OpaqueExtrinsic,
    ) -> Result<H256, SdkError> {
        self.submit_boundary(&at, source, xt, WatchMode::Unwatched)
            .await
            .map(|reply| reply.hash)
            .map_err(|error| *error)
    }

    async fn submit_and_watch(
        &self,
        at: H256,
        source: TransactionSource,
        xt: OpaqueExtrinsic,
    ) -> Result<Pin<Box<TransactionStatusStream<H256, H256>>>, SdkError> {
        let reply = self
            .submit_boundary(&at, source, xt, WatchMode::Watched { generation: u64::MAX })
            .await
            .map_err(|error| *error)?;
        Ok(self.shared.status_log.watch_stream(&reply.hash, reply.start_index))
    }

    async fn ready_at(&self, at: H256) -> Box<dyn ReadyTransactions<Item = Arc<Valid>> + Send> {
        transactions(self.awaited(&at).await, self.hasher)
    }

    fn ready(&self) -> Box<dyn ReadyTransactions<Item = Arc<Valid>> + Send> {
        transactions(self.shared.ready(), self.hasher)
    }

    /// Reports transactions a block's author or an operator found invalid, as the SDK's pool
    /// takes them: a stale or future one leaves the fork at `at` alone, and any other leaves
    /// every fork and the pool, and is banned. The answer names the latter the pool held.
    fn report_invalid(
        &self,
        at: Option<H256>,
        invalid_tx_errors: TxInvalidityReportMap<H256>,
    ) -> Vec<Arc<Valid>> {
        let mut report = Report {
            at,
            momentary: Vec::new(),
            invalid: Vec::with_capacity(invalid_tx_errors.len()),
        };
        for (hash, error) in &invalid_tx_errors {
            let momentary = matches!(
                error,
                Some(TransactionValidityError::Invalid(
                    InvalidTransaction::Future | InvalidTransaction::Stale
                ))
            );
            if momentary {
                report.momentary.push(*hash);
            } else {
                report.invalid.push(*hash);
            }
        }
        if report.is_noop() {
            return Vec::new();
        }
        self.synchronous(|reply| Command::Report { report, reply }).unwrap_or(Vec::new())
    }

    fn futures(&self) -> Vec<Valid> {
        let snapshot = self.snapshot();
        snapshot.future.iter().map(|transaction| Valid::clone(transaction)).collect()
    }

    fn status(&self) -> PoolStatus {
        match self.shared.ready() {
            Some(ready) => ready.status().clone(),
            None => PoolStatus { ready: 0, ready_bytes: 0, future: 0, future_bytes: 0 },
        }
    }

    fn import_notification_stream(&self) -> ImportNotificationStream<H256> {
        let (sink, stream) = futures::channel::mpsc::channel(ANNOUNCEMENTS);
        self.shared.published.lock().sinks.push(sink);
        stream
    }

    fn on_broadcasted(&self, propagations: HashMap<H256, Vec<String>>) {
        self.shared.status_log.broadcast(propagations);
    }

    fn hash_of(&self, xt: &OpaqueExtrinsic) -> H256 {
        BlakeTwo256::hash_of(xt)
    }

    fn ready_transaction(&self, hash: &H256) -> Option<Arc<Valid>> {
        let ready = self.shared.ready()?;
        ready.find(hash).map(|(transaction, _)| Arc::clone(transaction))
    }

    async fn ready_at_with_timeout(
        &self,
        at: H256,
        timeout: Duration,
    ) -> Box<dyn ReadyTransactions<Item = Arc<Valid>> + Send> {
        match tokio::time::timeout(timeout, self.awaited(&at)).await {
            Ok(ready) => transactions(ready, self.hasher),
            Err(_) => transactions(self.light(&at).await, self.hasher),
        }
    }
}

#[jsonrpsee::core::async_trait]
impl MaintainedTransactionPool for TransactionPool {
    async fn maintain(&self, event: ChainEvent<Block>) {
        let (done, maintained) = oneshot::channel();
        if self.maintenance.send(Maintenance { event, done }).await.is_ok() {
            // reason: a task that ended has nothing left to maintain.
            maintained.await.unwrap_or(());
        }
    }
}

impl LocalTransactionPool for TransactionPool {
    type Block = Block;
    type Hash = H256;
    type Error = SdkError;

    /// Submits a local transaction and waits for the pool's task on the caller's thread, as
    /// the SDK's pool answers where it is called. The answer is the SDK's: an error for a
    /// transaction the pool already holds or has no room for, and otherwise the hash, also of
    /// a transaction no fork admits.
    fn submit_local(&self, at: H256, xt: OpaqueExtrinsic) -> Result<H256, SdkError> {
        let transaction = self.incoming(xt)?;
        match self.synchronous(|reply| Command::Local { at, transaction, reply }) {
            Some(result) => result,
            None => Err(stopped()),
        }
    }
}
