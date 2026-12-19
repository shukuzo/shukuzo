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
use std::sync::mpsc::SyncSender;

use futures::channel::mpsc::{Receiver, Sender};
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
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionTag, TransactionValidityError,
};
use substrate_prometheus_endpoint::{Counter, PrometheusError, Registry, U64};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::pool::validation::Valid;
use crate::pool::worker::{Chain, Maintenance, Metrics, WatchStreams, Worker};
use crate::service::Client;

/// sc-cli's default `--pool-limit`.
const DEFAULT_POOL_COUNT: usize = 8192;
/// sc-cli's default `--pool-kbytes`.
const POOL_KBYTES: usize = 20480;
/// The SDK's ban time where no `--tx-ban-seconds` states one.
const BAN_SECONDS: u64 = 30 * 60;
/// How many commands wait for the pool's task before a sender waits or sheds.
const COMMANDS: usize = 16;
/// How many announcements of ready transactions wait for one subscriber before the pool sheds.
const ANNOUNCEMENTS: usize = 1024;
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

/// What the handle asks of the pool's task.
pub(crate) enum Command {
    Submit {
        at: H256,
        source: TransactionSource,
        transaction: Incoming,
        reply: oneshot::Sender<Result<H256, forks::SdkError>>,
    },
    /// A local transaction, whose submitter's thread waits for the answer.
    Local { at: H256, transaction: Incoming, reply: SyncSender<Result<H256, forks::SdkError>> },
    Watch {
        at: H256,
        source: TransactionSource,
        transaction: Incoming,
        reply: oneshot::Sender<Result<Receiver<forks::Status>, forks::SdkError>>,
    },
    /// The ready transactions at a block, once the pool has a fork there.
    Ready { at: H256, reply: oneshot::Sender<Arc<Ready>> },
    /// The ready transactions at a block from what the pool holds now.
    Light { at: H256, reply: oneshot::Sender<Arc<Ready>> },
    /// An invalidity report takes effect before the caller receives the removed transactions.
    Report { report: Report, reply: SyncSender<Vec<Arc<Valid>>> },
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

struct Published {
    snapshot: Arc<Snapshot>,
    ready_revision: Option<u64>,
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
    watches: Arc<WatchStreams>,
}

impl Shared {
    /// An active ready transaction has a mempool entry in the same publication.
    fn imported(&self, hash: &H256) -> bool {
        let published = self.published.lock();
        published.snapshot.ready.as_ref().is_some_and(|ready| ready.find(hash).is_some())
    }

    /// Publishes `snapshot` and announces the transactions that became ready to the subscribers.
    fn publish(&self, snapshot: Snapshot, former: Option<forks::FormerReady>, announced: &[H256]) {
        let snapshot = Arc::new(snapshot);
        let (previous, previous_ready) = {
            let mut published = self.published.lock();
            let same_ready = match (&published.snapshot.ready, &snapshot.ready) {
                (Some(current), Some(next)) => Arc::ptr_eq(current, next),
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if !same_ready {
                published.ready_revision =
                    published.ready_revision.and_then(|revision| revision.checked_add(1));
            }
            let previous = mem::replace(&mut published.snapshot, snapshot);
            if !announced.is_empty() {
                published.sinks.retain_mut(|sink| announce(sink, announced));
                published.promote(announced);
            }
            (previous, former.map(|replacement| mem::replace(&mut published.former, replacement)))
        };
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

pub(crate) use forks::Ready;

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

fn stopped() -> forks::SdkError {
    forks::SdkError::from(Error::ImmediatelyDropped)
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
            ready_revision: Some(0),
            former: forks::FormerReady::EMPTY,
            sinks: Vec::new(),
            promotions: None,
        });
        let hasher = *store.hasher();
        let shared = Arc::new(Shared { published, watches: Arc::new(WatchStreams::new(hasher)) });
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
        if current { published.ready_revision } else { None }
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

    fn synchronous<T, F: FnOnce(SyncSender<T>) -> Command>(&self, command: F) -> Option<T> {
        let (reply, answer) = std::sync::mpsc::sync_channel(1);
        let command = command(reply);
        let rpc_thread = Handle::try_current()
            .is_ok_and(|runtime| matches!(runtime.runtime_flavor(), RuntimeFlavor::CurrentThread));
        if rpc_thread {
            // reason: the RPC serving thread has its own runtime; the pool runs on the node's.
            futures::executor::block_on(self.commands.send(command)).ok()?;
            return answer.recv().ok();
        }
        // reason: a node runtime worker hands its other tasks, including the pool, to another
        // worker while the SDK's synchronous call waits.
        tokio::task::block_in_place(|| {
            self.commands.blocking_send(command).ok()?;
            answer.recv().ok()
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
    type Error = forks::SdkError;

    async fn submit_at(
        &self,
        at: H256,
        source: TransactionSource,
        xts: Vec<OpaqueExtrinsic>,
    ) -> Result<Vec<Result<H256, forks::SdkError>>, forks::SdkError> {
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
    ) -> Result<H256, forks::SdkError> {
        let transaction = self.incoming(xt)?;
        let (reply, answer) = oneshot::channel();
        let command = Command::Submit { at, source, transaction, reply };
        if self.commands.send(command).await.is_err() {
            return Err(stopped());
        }
        match answer.await {
            Ok(result) => result,
            Err(_) => Err(stopped()),
        }
    }

    async fn submit_and_watch(
        &self,
        at: H256,
        source: TransactionSource,
        xt: OpaqueExtrinsic,
    ) -> Result<Pin<Box<TransactionStatusStream<H256, H256>>>, forks::SdkError> {
        let transaction = self.incoming(xt)?;
        let (reply, answer) = oneshot::channel();
        let command = Command::Watch { at, source, transaction, reply };
        if self.commands.send(command).await.is_err() {
            return Err(stopped());
        }
        match answer.await {
            Ok(Ok(statuses)) => Ok(Box::pin(statuses)),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(stopped()),
        }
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
        if report.invalid.is_empty() && (report.at.is_none() || report.momentary.is_empty()) {
            return Vec::new();
        }
        match self.synchronous(|reply| Command::Report { report, reply }) {
            Some(removed) => removed,
            None => Vec::new(),
        }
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
        self.shared.watches.broadcast(propagations);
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
    type Error = forks::SdkError;

    /// Submits a local transaction and waits for the pool's task on the caller's thread, as
    /// the SDK's pool answers where it is called. The answer is the SDK's: an error for a
    /// transaction the pool already holds or has no room for, and otherwise the hash, also of
    /// a transaction no fork admits.
    fn submit_local(&self, at: H256, xt: OpaqueExtrinsic) -> Result<H256, forks::SdkError> {
        let transaction = self.incoming(xt)?;
        match self.synchronous(|reply| Command::Local { at, transaction, reply }) {
            Some(result) => result,
            None => Err(stopped()),
        }
    }
}
