use core::pin::Pin;
use core::{error, future, iter, mem};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use sc_client_api::backend::Backend as _;
use sc_client_api::{BlockBackend as _, HeaderBackend as _};
use sc_service::Role;
use sc_transaction_pool_api::{ChainEvent, PoolStatus, TransactionStatus, TransactionStatusStream};
use shukuzo_core::block::Block;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::{SeedableRandomState, Store};
use shukuzo_workers::shared_page::{self, PoolUpdate, SharedPageWriter};
use sp_blockchain::{Backend as _, HashAndNumber, TreeRoute};
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError,
};
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{
    Counter, Histogram, HistogramOpts, PrometheusError, Registry, U64,
};
use tokio::sync::{Notify, oneshot};

use crate::boundary::wire::{
    PoolReadyReply, PoolStatusesReply, PoolSubmitReply, ReadyPromotion, TxStatus, TxStatusOutcome,
    TxStatusRecord,
};
use crate::pool::forks::{
    self, Changed, Enactment, Forks, FormerReady, Stale, StaleTransaction, Status, Submission,
    Submitted,
};
use crate::pool::validation::{At, Completed, Queue, Valid, Validation};
use crate::pool::{
    self, Command, Incoming, Limits, PoolError, Report, Shared, Snapshot, Transaction, WatchMode,
};
use crate::service::Client;

/// The SDK's count of blocks after which an included transaction that is not finalized leaves
/// the pool.
const FINALITY_TIMEOUT: u32 = 128;
/// How many requests may wait for the ready transactions of a block that is not best yet.
const WAITING: usize = 16;
/// How many finalized blocks can wait for a mempool validation to finish.
const FINALITY_BACKLOG: usize = 16;

/// The SDK pool's metrics whose events this pool has, under the SDK's names.
pub(crate) struct Metrics {
    submitted: Counter<U64>,
    finalized: Counter<U64>,
    invalid: Counter<U64>,
    maintain: Histogram,
    revalidation: Histogram,
}

impl Metrics {
    pub(crate) fn try_new(registry: &Registry) -> Result<Self, PrometheusError> {
        Ok(Self {
            submitted: substrate_prometheus_endpoint::register(
                Counter::new(
                    "substrate_sub_txpool_submitted_txs_total",
                    "Total number of transactions submitted",
                )?,
                registry,
            )?,
            finalized: substrate_prometheus_endpoint::register(
                Counter::new(
                    "substrate_sub_txpool_finalized_txs_total",
                    "Total number of finalized transactions.",
                )?,
                registry,
            )?,
            invalid: substrate_prometheus_endpoint::register(
                Counter::new(
                    "substrate_sub_txpool_removed_invalid_txs_total",
                    "Total number of transactions removed as invalid.",
                )?,
                registry,
            )?,
            maintain: substrate_prometheus_endpoint::register(
                Histogram::with_opts(
                    HistogramOpts::new(
                        "substrate_sub_txpool_maintain_duration_seconds",
                        "Histogram of maintain durations.",
                    )
                    .buckets(substrate_prometheus_endpoint::linear_buckets(0.0, 0.25, 13)?),
                )?,
                registry,
            )?,
            revalidation: substrate_prometheus_endpoint::register(
                Histogram::with_opts(
                    HistogramOpts::new(
                        "substrate_sub_txpool_view_revalidation_duration_seconds",
                        "Histogram of view revalidation durations.",
                    )
                    .buckets(substrate_prometheus_endpoint::linear_buckets(0.0, 0.25, 13)?),
                )?,
                registry,
            )?,
        })
    }

    pub(crate) fn submitted(&self) -> Counter<U64> {
        self.submitted.clone()
    }
}

/// The queue a transaction has already been reported as reaching.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Seen {
    Nothing,
    Future,
    Ready,
}

/// Where the best chain includes a transaction of the pool.
struct Included {
    transaction: H256,
    block: H256,
    number: u32,
    index: usize,
}

const _: () = assert!(
    size_of::<Included>() == 2 * size_of::<H256>() + 2 * size_of::<usize>(),
    "an inclusion is two hashes, a block number and an index"
);

pub(crate) struct Chain {
    pub client: Arc<Client>,
    pub store: Arc<Store>,
    pub spawn: Arc<dyn SpawnNamed>,
    pub validators: Arc<rayon::ThreadPool>,
    pub limits: Limits,
    pub role: Role,
}

pub(crate) struct Maintenance {
    pub event: ChainEvent<Block>,
    pub done: oneshot::Sender<()>,
}

struct PruningInput {
    at: Arc<At>,
    transaction: Arc<Transaction>,
    source: TransactionSource,
    restore: bool,
}

const _: () = assert!(
    size_of::<PruningInput>() == 3 * size_of::<usize>(),
    "a route input holds two pointers and its validation source and purpose"
);

struct RouteInputs {
    transactions: Vec<PruningInput>,
    charge: Charge,
}

impl RouteInputs {
    fn reserve(&mut self, count: usize) -> Result<(), PoolError> {
        let bytes = count * (size_of::<PruningInput>() + size_of::<Arc<Valid>>());
        self.charge.grow(bytes)?;
        self.transactions.reserve_exact(count);
        Ok(())
    }
}

struct Pruned {
    provided: Vec<Arc<Valid>>,
    restored: Vec<Arc<Valid>>,
    #[expect(dead_code, reason = "keeps the pruned route entries charged for their lifetime")]
    charge: Charge,
}

struct Pruning {
    event: Maintenance,
    validation: BoxFuture<'static, Pruned>,
    timer: Option<HistogramTimer>,
}

struct CheckedMempool {
    number: u32,
    answers: Vec<(H256, bool)>,
    #[expect(dead_code, reason = "keeps the checked mempool answers charged for their lifetime")]
    charge: Charge,
}

struct MempoolRevalidation {
    blocks: VecDeque<HashAndNumber<Block>>,
    checked: Option<BoxFuture<'static, CheckedMempool>>,
}

impl MempoolRevalidation {
    const EMPTY: Self = Self { blocks: VecDeque::new(), checked: None };
}

impl Chain {
    fn at(&self, hash: &H256) -> Result<Arc<At>, PoolError> {
        At::try_new(Arc::clone(&self.client), Arc::clone(&self.store), hash)
    }

    /// The forks at the chain's leaves, the best one at the client's best block, which has no
    /// state while the node receives it.
    fn start(&self) -> Result<Forks, PoolError> {
        let best = self.client.info().best_hash;
        let mut others = Vec::new();
        for leaf in self.leaves() {
            // reason: a leaf without state has nothing to validate in.
            if leaf != best
                && let Ok(at) = self.at(&leaf)
            {
                others.push(at);
            }
        }
        self.capture(&best, &others)
    }

    fn capture(&self, best: &H256, others: &[Arc<At>]) -> Result<Forks, PoolError> {
        let hasher = *self.store.hasher();
        let queue = Queue::try_new(
            Arc::clone(&self.spawn),
            Arc::clone(&self.validators),
            self.limits.ready.total_bytes,
            hasher,
        )?;
        Forks::try_new(self.at(best)?, others, &self.limits, queue, self.role, hasher)
    }

    fn leaves(&self) -> Vec<H256> {
        // reason: without the leaves the pool keeps its best fork only.
        let Ok(leaves) = self.store.blockchain().leaves() else { return Vec::new() };
        leaves
    }

    /// Gathers enacted extrinsics for their tags, retracted extrinsics to restore, and
    /// canonical transactions the origin view lacks. The new view waits for these inputs;
    /// `None` where the route leaves nothing to prune.
    fn pruning_inputs(
        &self,
        new_best: &H256,
        forks: &Forks,
        bytes: &Arc<Budget>,
        included: &[Included],
    ) -> Result<Option<RouteInputs>, PoolError> {
        if forks.captured(new_best) {
            return Ok(None);
        }
        let route = sp_blockchain::tree_route(&*self.client, forks.best().hash, *new_best)
            .map_err(|source| PoolError::ReadTreeRoute(Box::new(source)))?;
        let origin = forks.parent(&route);
        let has_retractions = !route.retracted().is_empty();
        let has_transactions = forks.needs_pruning(&origin);
        if !has_retractions && !has_transactions && forks.is_empty() {
            return Ok(None);
        }
        let mut charge = forks.budget().charge(0)?;
        let mut inputs =
            RouteInputs { transactions: Vec::new(), charge: forks.budget().charge(0)? };
        let mut enacted = Vec::new();
        let parents = iter::once(route.common_block()).chain(route.enacted());
        // reason: the extra parent is the new tip, which has no enacted child.
        for (parent, block) in parents.zip(route.enacted()) {
            let Ok(Some(mut body)) = self.client.block_body(block.hash) else { continue };
            if has_retractions || !forks.is_empty() {
                charge.grow(body.len() * size_of::<H256>())?;
                enacted.reserve_exact(body.len());
                enacted.extend(body.iter().map(BlakeTwo256::hash_of));
            }
            body.retain(|extrinsic| {
                has_transactions && !forks.placed_at(&origin, &BlakeTwo256::hash_of(extrinsic))
            });
            if body.is_empty() {
                continue;
            }
            let Ok(at) = self.at(&parent.hash) else { continue };
            inputs.reserve(body.len())?;
            for extrinsic in body {
                let transaction = Transaction::try_new(extrinsic, bytes, forks.budget())
                    .map_err(|source| PoolError::GatherRoute(Box::new(source)))?;
                inputs.transactions.push(PruningInput {
                    at: Arc::clone(&at),
                    transaction,
                    source: TransactionSource::InBlock,
                    restore: false,
                });
            }
        }
        enacted.sort_unstable();
        let missing = forks
            .missing_at(&origin, |hash| {
                enacted.binary_search(hash).is_ok()
                    || included.iter().any(|record| record.transaction == *hash)
            })
            .map_err(|source| PoolError::GatherRoute(Box::new(source)))?;
        if !has_retractions && missing.transactions.is_empty() {
            return Ok(if inputs.transactions.is_empty() { None } else { Some(inputs) });
        }
        let at = self.at(new_best)?;
        self.retraction_inputs(&route, &at, forks, bytes, &enacted, &mut inputs)?;
        inputs.reserve(missing.transactions.len())?;
        for StaleTransaction { transaction, source } in missing.transactions {
            inputs.transactions.push(PruningInput {
                at: Arc::clone(&at),
                transaction,
                source,
                restore: true,
            });
        }
        Ok(if inputs.transactions.is_empty() { None } else { Some(inputs) })
    }

    fn retraction_inputs(
        &self,
        route: &TreeRoute<Block>,
        at: &Arc<At>,
        forks: &Forks,
        bytes: &Arc<Budget>,
        enacted: &[H256],
        inputs: &mut RouteInputs,
    ) -> Result<(), PoolError> {
        for block in route.retracted() {
            let Ok(Some(body)) = self.client.block_body(block.hash) else { continue };
            inputs.reserve(body.len())?;
            for extrinsic in body {
                let hash = BlakeTwo256::hash_of(&extrinsic);
                if enacted.binary_search(&hash).is_ok() {
                    continue;
                }
                let (transaction, source) = match forks.transaction(&hash) {
                    Some(known) => known,
                    None => (
                        Transaction::try_new(extrinsic, bytes, forks.budget())
                            .map_err(|source| PoolError::GatherRoute(Box::new(source)))?,
                        TransactionSource::External,
                    ),
                };
                inputs.transactions.push(PruningInput {
                    at: Arc::clone(at),
                    transaction,
                    source,
                    restore: true,
                });
            }
        }
        Ok(())
    }
}

/// Validates enacted extrinsics for their tags and missing extrinsics for admission while the
/// worker serves other pool commands.
async fn validate_route(queue: Arc<Queue>, inputs: RouteInputs) -> Pruned {
    let RouteInputs { transactions, charge } = inputs;
    let returning = transactions.iter().filter(|input| input.restore).count();
    let mut provided = Vec::with_capacity(transactions.len() - returning);
    let mut restored = Vec::with_capacity(returning);
    for input in transactions {
        let Ok(validation) = queue.validate(&input.transaction, input.source, input.at).await
        else {
            continue;
        };
        let Ok(completed) = Validation::wait(validation).await else { continue };
        if let Ok(Ok(valid)) = completed.result() {
            if input.restore {
                restored.push(Arc::clone(valid));
            } else {
                provided.push(Arc::clone(valid));
            }
        }
    }
    Pruned { provided, restored, charge }
}

async fn check_finalized_mempool(
    queue: Arc<Queue>,
    at: Arc<At>,
    candidates: Stale,
    charge: Charge,
) -> CheckedMempool {
    let number = at.block().number;
    let mut answers = Vec::with_capacity(candidates.transactions.len());
    for candidate in candidates.transactions {
        let at = Arc::clone(&at);
        let Ok(validation) = queue.validate(&candidate.transaction, candidate.source, at).await
        else {
            continue;
        };
        let Ok(completed) = Validation::wait(validation).await else { continue };
        let valid = matches!(
            completed.result(),
            Ok(Ok(_) | Err(TransactionValidityError::Invalid(InvalidTransaction::Future)))
        );
        answers.push((candidate.transaction.hash, !valid));
    }
    answers.sort_unstable_by_key(|(hash, _)| *hash);
    CheckedMempool { number, answers, charge }
}

fn started<'forks>(
    forks: &'forks mut Option<Forks>,
    chain: &Chain,
) -> Result<&'forks mut Forks, PoolError> {
    match forks {
        Some(running) => Ok(running),
        None => Ok(forks.insert(chain.start()?)),
    }
}

struct WatchedTx {
    generation: u64,
    seen: Seen,
    start_index: u64,
    statuses: VecDeque<TxStatus>,
    terminal: bool,
}

const _: () =
    assert!(size_of::<WatchedTx>() <= 64, "WatchedTx stays compact inside watched status records");

impl WatchedTx {
    fn end_index(&self) -> u64 {
        self.start_index.saturating_add(u64::try_from(self.statuses.len()).unwrap_or(u64::MAX))
    }

    fn trim_before(&mut self, next_index: u64) {
        let drop_count = usize::try_from(next_index.saturating_sub(self.start_index))
            .unwrap_or(usize::MAX)
            .min(self.statuses.len());
        for _ in 0..drop_count {
            let _ = self.statuses.pop_front();
        }
        self.start_index = self
            .start_index
            .saturating_add(u64::try_from(drop_count).expect("trimmed status count fits u64"));
    }
}

struct ReadyEntry {
    seq: u64,
    promotion: ReadyPromotion,
}

const _: () = assert!(
    size_of::<ReadyEntry>() <= 128,
    "ReadyEntry stays compact inside bounded ready promotion queues"
);

struct StatusRecords {
    generation: u64,
    pool_seq: u64,
    status_seq: u64,
    ready_revision: u64,
    maintained: Option<(u32, [u8; shared_page::HASH_BYTES])>,
    counts: PoolStatus,
    ready_limit_count: usize,
    ready_limit_bytes: usize,
    ready_entries: VecDeque<ReadyEntry>,
    ready_log_bytes: usize,
    records: HashMap<H256, WatchedTx, SeedableRandomState>,
    shared_page: Option<Arc<SharedPageWriter>>,
    closed: bool,
}

impl StatusRecords {
    fn earliest_ready_seq(&self) -> u64 {
        match self.ready_entries.front() {
            Some(entry) => entry.seq,
            None => self.pool_seq.saturating_add(1),
        }
    }

    fn begin_watch(&mut self, hash: &H256, generation: u64) -> u64 {
        match self.records.get_mut(hash) {
            Some(watched) => {
                // Continue the existing index so prior watchers finish draining their terminal
                // status without leaking into the new watch starting at `start_index`.
                let start_index = watched.end_index();
                watched.generation = watched.generation.max(generation);
                watched.seen = Seen::Nothing;
                watched.terminal = false;
                start_index
            }
            None => {
                let start_index = self.status_seq;
                let _ = self.records.insert(
                    *hash,
                    WatchedTx {
                        generation,
                        seen: Seen::Nothing,
                        start_index,
                        statuses: VecDeque::new(),
                        terminal: false,
                    },
                );
                start_index
            }
        }
    }

    fn push_ready(&mut self, promotion: ReadyPromotion) {
        self.pool_seq = self.pool_seq.saturating_add(1);
        let added = promotion.extrinsic.len();
        let count_cap = self.ready_limit_count.max(1);
        // Bound: evicts oldest entries until count and retained bytes fit within configured limits.
        while self.ready_entries.len() >= count_cap
            || (!self.ready_entries.is_empty()
                && self.ready_log_bytes.saturating_add(added) > self.ready_limit_bytes)
        {
            if let Some(evicted) = self.ready_entries.pop_front() {
                self.ready_log_bytes =
                    self.ready_log_bytes.saturating_sub(evicted.promotion.extrinsic.len());
            }
        }
        self.ready_log_bytes = self.ready_log_bytes.saturating_add(added);
        self.ready_entries.push_back(ReadyEntry { seq: self.pool_seq, promotion });
    }

    fn append_status(&mut self, hash: &H256, status: TxStatus) -> bool {
        let Some(watched) = self.records.get_mut(hash) else { return false };
        if watched.terminal {
            return false;
        }
        let terminal = status.is_terminal();
        watched.statuses.push_back(status);
        watched.terminal = terminal;
        self.status_seq = self.status_seq.saturating_add(1);
        true
    }

    fn progress(&mut self, hash: &H256, status: &Status) -> bool {
        let Some(watched) = self.records.get_mut(hash) else { return false };
        if watched.terminal {
            return false;
        }
        let next = match status {
            TransactionStatus::Ready if watched.seen != Seen::Ready => Seen::Ready,
            TransactionStatus::Future if watched.seen == Seen::Nothing => Seen::Future,
            TransactionStatus::Ready
            | TransactionStatus::Future
            | TransactionStatus::Broadcast(_)
            | TransactionStatus::InBlock(_)
            | TransactionStatus::Retracted(_)
            | TransactionStatus::FinalityTimeout(_)
            | TransactionStatus::Finalized(_)
            | TransactionStatus::Usurped(_)
            | TransactionStatus::Dropped
            | TransactionStatus::Invalid => return false,
        };
        watched.seen = next;
        self.append_status(hash, TxStatus::from(status.clone()))
    }

    fn end(&mut self, hash: &H256, status: Status) -> bool {
        self.append_status(hash, TxStatus::from(status))
    }

    fn publish_shared_page(&self) {
        if let Some(writer) = &self.shared_page {
            writer.publish_pool(&PoolUpdate {
                seq: self.pool_seq,
                status_seq: self.status_seq,
                ready_revision: self.ready_revision,
                maintained: self.maintained,
                ready: u64::try_from(self.counts.ready).unwrap_or(u64::MAX),
                ready_bytes: u64::try_from(self.counts.ready_bytes).unwrap_or(u64::MAX),
                future: u64::try_from(self.counts.future).unwrap_or(u64::MAX),
                future_bytes: u64::try_from(self.counts.future_bytes).unwrap_or(u64::MAX),
            });
        }
    }
}

fn tx_status_bytes(status: &TxStatus) -> usize {
    let extra = match status {
        TxStatus::Broadcast(peers) => {
            peers.iter().map(|peer| size_of::<String>() + peer.len()).sum()
        }
        TxStatus::Future
        | TxStatus::Ready
        | TxStatus::InBlock(_)
        | TxStatus::Retracted(_)
        | TxStatus::FinalityTimeout(_)
        | TxStatus::Finalized(_)
        | TxStatus::Usurped(_)
        | TxStatus::Dropped
        | TxStatus::Invalid => 0,
    };
    size_of::<TxStatus>() + extra
}

/// Per-transaction watched status records and bounded ready-promotion log shared between the pool
/// worker and boundary handlers.
///
/// Holds zero per-watcher channels in the node: status records exist only for transactions
/// submitted with `watch = true`, are freed as soon as a `PoolStatuses` reply delivers their
/// terminal status, and are dropped wholesale when the serving process disconnects.
pub(crate) struct StatusLog {
    state: Mutex<StatusRecords>,
    changed: Notify,
}

impl StatusLog {
    pub(crate) fn new(
        hasher: SeedableRandomState,
        ready_limit: &sc_transaction_pool::PoolLimit,
    ) -> Self {
        Self {
            state: Mutex::new(StatusRecords {
                generation: 0,
                pool_seq: 0,
                status_seq: 0,
                ready_revision: 0,
                maintained: None,
                counts: PoolStatus { ready: 0, ready_bytes: 0, future: 0, future_bytes: 0 },
                ready_limit_count: ready_limit.count,
                ready_limit_bytes: ready_limit.total_bytes,
                ready_entries: VecDeque::new(),
                ready_log_bytes: 0,
                records: HashMap::with_hasher(hasher),
                shared_page: None,
                closed: false,
            }),
            changed: Notify::new(),
        }
    }

    pub(crate) fn attach_shared_page(&self, writer: Arc<SharedPageWriter>) {
        let mut state = self.state.lock();
        state.shared_page = Some(writer);
        state.publish_shared_page();
    }

    pub(crate) fn begin_generation(&self) -> u64 {
        let mut state = self.state.lock();
        state.generation = state.generation.saturating_add(1);
        state.generation
    }

    pub(crate) fn publish_snapshot(
        &self,
        ready_revision: u64,
        maintained: Option<&(u32, [u8; shared_page::HASH_BYTES])>,
        counts: &PoolStatus,
        promotions: &[ReadyPromotion],
    ) {
        let mut state = self.state.lock();
        for promotion in promotions {
            state.push_ready(promotion.clone());
        }
        state.ready_revision = ready_revision;
        state.maintained = maintained.copied();
        state.counts = counts.clone();
        state.publish_shared_page();
    }

    pub(crate) fn clear_watched(&self, generation: u64) {
        let mut state = self.state.lock();
        state.records.retain(|_, watched| watched.generation > generation);
        drop(state);
        self.changed.notify_waiters();
    }

    pub(crate) fn broadcast(&self, peers: HashMap<H256, Vec<String>>) {
        let mut ordered = Vec::with_capacity(peers.len());
        ordered.extend(peers);
        ordered.sort_unstable_by_key(|(hash, _)| *hash);
        let mut state = self.state.lock();
        let before = state.status_seq;
        for (hash, recipients) in ordered {
            let _ = state.append_status(&hash, TxStatus::Broadcast(recipients));
        }
        if state.status_seq != before {
            state.publish_shared_page();
            drop(state);
            self.changed.notify_waiters();
        }
    }

    pub(crate) fn poll_statuses(
        &self,
        watches: &[(H256, u64)],
        charge: &mut Charge,
    ) -> Result<PoolStatusesReply, MemoryError> {
        let mut state = self.state.lock();
        let mut records = Vec::new();
        let mut page_bytes: usize = 0;
        let mut has_more = false;
        let mut completed = Vec::new();

        for &(hash, next_index) in watches {
            let fill = if records.is_empty() { PageFill::Empty } else { PageFill::NonEmpty };
            let outcome = match state.records.get_mut(&hash) {
                None => PollRecord::Missing,
                Some(watched) => poll_watched_tx(watched, next_index, fill, page_bytes, charge)?,
            };
            match outcome {
                PollRecord::Unchanged => {}
                PollRecord::Deferred => {
                    has_more = true;
                    break;
                }
                PollRecord::Missing | PollRecord::MissingTerminal => {
                    if !push_missing(&mut records, &mut page_bytes, &hash, charge)? {
                        has_more = true;
                        break;
                    }
                    if matches!(outcome, PollRecord::MissingTerminal) {
                        completed.push(hash);
                    }
                }
                PollRecord::Batch {
                    start_index,
                    statuses,
                    bytes,
                    remove,
                    more_after,
                    truncated,
                } => {
                    charge.grow(size_of::<TxStatusRecord>())?;
                    records.push(TxStatusRecord {
                        hash,
                        outcome: TxStatusOutcome::Entries { start_index, statuses },
                    });
                    page_bytes = page_bytes.saturating_add(bytes);
                    if remove {
                        completed.push(hash);
                    }
                    if more_after {
                        has_more = true;
                    }
                    if truncated {
                        has_more = true;
                        break;
                    }
                }
            }
        }
        for hash in completed {
            let _ = state.records.remove(&hash);
        }
        Ok(PoolStatusesReply { records, has_more })
    }

    pub(crate) fn poll_ready(
        &self,
        since_seq: u64,
        charge: &mut Charge,
    ) -> Result<PoolReadyReply, MemoryError> {
        let state = self.state.lock();
        let latest_seq = state.pool_seq;
        let earliest_seq = state.earliest_ready_seq();
        let start_seq = since_seq.saturating_add(1).max(earliest_seq);
        if state.ready_entries.is_empty() || start_seq > latest_seq {
            return Ok(PoolReadyReply {
                seq: latest_seq,
                earliest_seq,
                entries: Vec::new(),
                has_more: false,
            });
        }
        let start_idx =
            usize::try_from(start_seq - earliest_seq).expect("ready log offset fits usize");
        let mut entries = Vec::new();
        let mut page_bytes: usize = 0;
        let mut last_seq = latest_seq;
        let mut has_more = false;
        for entry in state.ready_entries.iter().skip(start_idx) {
            let entry_bytes = size_of::<ReadyPromotion>() + entry.promotion.extrinsic.len();
            if !entries.is_empty()
                && page_bytes.saturating_add(entry_bytes) > crate::boundary::FRAME_BYTES
            {
                has_more = true;
                break;
            }
            charge.grow(entry_bytes)?;
            entries.push(entry.promotion.clone());
            page_bytes = page_bytes.saturating_add(entry_bytes);
            last_seq = entry.seq;
        }
        let seq = if has_more { last_seq } else { latest_seq };
        Ok(PoolReadyReply { seq, earliest_seq, entries, has_more })
    }

    pub(crate) fn watch_stream(
        self: &Arc<Self>,
        hash: &H256,
        start_index: u64,
    ) -> Pin<Box<TransactionStatusStream<H256, H256>>> {
        let initial = WatchCursor {
            log: Arc::clone(self),
            hash: *hash,
            next_index: start_index,
            done: false,
        };
        Box::pin(futures::stream::unfold(initial, async move |mut watch| {
            if watch.done {
                return None;
            }
            // Bound: each pass reads the next status transition or awaits an append until terminal
            // delivery, record eviction, or pool worker shutdown.
            let status = loop {
                let notified = watch.log.changed.notified();
                tokio::pin!(notified);
                let _ = notified.as_mut().enable();
                match watch.log.next_for_watch(&watch.hash, &mut watch.next_index) {
                    WatchStep::Emit(status) => break status,
                    WatchStep::Ended => {
                        watch.done = true;
                        return None;
                    }
                    WatchStep::Pending => {}
                }
                notified.await;
            };
            watch.done = status.is_terminal();
            Some((TransactionStatus::from(status), watch))
        }))
    }

    fn next_for_watch(&self, hash: &H256, next_index: &mut u64) -> WatchStep {
        let mut state = self.state.lock();
        let closed = state.closed;
        let Some(watched) = state.records.get_mut(hash) else { return WatchStep::Ended };
        watched.trim_before(*next_index);
        if *next_index < watched.start_index {
            return WatchStep::Ended;
        }
        let offset = usize::try_from(*next_index - watched.start_index).unwrap_or(usize::MAX);
        if let Some(status) = watched.statuses.get(offset).cloned() {
            *next_index = next_index.saturating_add(1);
            watched.trim_before(*next_index);
            if status.is_terminal() && *next_index >= watched.end_index() && watched.terminal {
                let _ = state.records.remove(hash);
            }
            return WatchStep::Emit(status);
        }
        if watched.terminal || closed {
            if *next_index >= watched.end_index() {
                let _ = state.records.remove(hash);
            }
            WatchStep::Ended
        } else {
            WatchStep::Pending
        }
    }

    fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        drop(state);
        self.changed.notify_waiters();
    }
}

enum PollRecord {
    Unchanged,
    Deferred,
    Missing,
    MissingTerminal,
    Batch {
        start_index: u64,
        statuses: Vec<TxStatus>,
        bytes: usize,
        remove: bool,
        more_after: bool,
        truncated: bool,
    },
}

#[derive(Clone, Copy)]
enum PageFill {
    Empty,
    NonEmpty,
}

fn push_missing(
    records: &mut Vec<TxStatusRecord>,
    page_bytes: &mut usize,
    hash: &H256,
    charge: &mut Charge,
) -> Result<bool, MemoryError> {
    let entry_bytes = size_of::<TxStatusRecord>();
    if !records.is_empty() && page_bytes.saturating_add(entry_bytes) > crate::boundary::FRAME_BYTES
    {
        return Ok(false);
    }
    charge.grow(entry_bytes)?;
    records.push(TxStatusRecord { hash: *hash, outcome: TxStatusOutcome::Missing });
    *page_bytes = page_bytes.saturating_add(entry_bytes);
    Ok(true)
}

fn poll_watched_tx(
    watched: &mut WatchedTx,
    requested: u64,
    fill: PageFill,
    page_bytes: usize,
    charge: &mut Charge,
) -> Result<PollRecord, MemoryError> {
    watched.trim_before(requested);
    if requested < watched.start_index {
        return Ok(PollRecord::Missing);
    }
    let offset = usize::try_from(requested - watched.start_index).unwrap_or(usize::MAX);
    if offset >= watched.statuses.len() {
        return Ok(if watched.terminal {
            PollRecord::MissingTerminal
        } else {
            PollRecord::Unchanged
        });
    }
    let mut batch = Vec::new();
    let mut record_bytes = size_of::<TxStatusRecord>();
    let mut truncated = false;
    for status in watched.statuses.iter().skip(offset) {
        let status_bytes = tx_status_bytes(status);
        if (matches!(fill, PageFill::NonEmpty) || !batch.is_empty())
            && page_bytes.saturating_add(record_bytes).saturating_add(status_bytes)
                > crate::boundary::FRAME_BYTES
        {
            truncated = true;
            break;
        }
        charge.grow(status_bytes)?;
        record_bytes = record_bytes.saturating_add(status_bytes);
        let terminal = status.is_terminal();
        batch.push(status.clone());
        if terminal {
            break;
        }
    }
    if batch.is_empty() {
        return Ok(PollRecord::Deferred);
    }
    let delivered_end =
        requested.saturating_add(u64::try_from(batch.len()).expect("status batch length fits u64"));
    let ends_terminal = batch.last().is_some_and(TxStatus::is_terminal);
    let end_index = watched.end_index();
    let remove = ends_terminal && delivered_end == end_index && watched.terminal;
    let more_after = delivered_end < end_index;
    Ok(PollRecord::Batch {
        start_index: requested,
        statuses: batch,
        bytes: record_bytes,
        remove,
        more_after,
        truncated,
    })
}

#[clippy::has_significant_drop]
struct WatchCursor {
    log: Arc<StatusLog>,
    hash: H256,
    next_index: u64,
    done: bool,
}

impl Drop for WatchCursor {
    fn drop(&mut self) {
        if !self.done {
            let mut state = self.log.state.lock();
            if let Some(watched) = state.records.get(&self.hash)
                && watched.generation == u64::MAX
            {
                let _ = state.records.remove(&self.hash);
            }
        }
    }
}

enum WatchStep {
    Pending,
    Ended,
    Emit(TxStatus),
}

#[derive(Clone, Copy)]
enum SubmissionOutcome {
    Admitted,
    Refused,
}

#[clippy::has_significant_drop]
struct Watchers {
    log: Arc<StatusLog>,
    included: Vec<Included>,
}

impl Drop for Watchers {
    fn drop(&mut self) {
        self.log.close();
    }
}

impl Watchers {
    fn record_submit(
        &mut self,
        hash: &H256,
        outcome: SubmissionOutcome,
        watch: WatchMode,
        changes: &[(H256, pool::graph::Updates)],
        removed: Vec<(H256, Status)>,
        best: &H256,
    ) -> (u64, Vec<H256>) {
        let mut state = self.log.state.lock();
        let before = state.status_seq;
        let start_index = match (outcome, watch) {
            (SubmissionOutcome::Admitted, WatchMode::Watched { generation }) => {
                state.begin_watch(hash, generation)
            }
            (SubmissionOutcome::Admitted, WatchMode::Unwatched)
            | (SubmissionOutcome::Refused, _) => 0,
        };
        let mut announced = Vec::new();
        for (fork, updates) in changes {
            for (changed, status) in &updates.statuses {
                let _ = state.progress(changed, status);
                if *fork == *best && matches!(status, TransactionStatus::Ready) {
                    announced.push(*changed);
                }
            }
        }
        for (left, status) in removed {
            let _ = state.end(&left, status);
            self.included.retain(|record| record.transaction != left);
        }
        if state.status_seq != before {
            state.publish_shared_page();
            drop(state);
            self.log.changed.notify_waiters();
        }
        (start_index, announced)
    }

    /// Ends the lifecycle of a transaction that left the pool and forgets where it was included.
    fn end(&mut self, hash: &H256, status: Status) {
        let mut state = self.log.state.lock();
        let changed = state.end(hash, status);
        if changed {
            state.publish_shared_page();
            drop(state);
            self.log.changed.notify_waiters();
        }
        self.included.retain(|record| record.transaction != *hash);
    }

    /// Records what the pool changed.
    fn settle(&mut self, changed: Changed) {
        let Changed { statuses, removed } = changed;
        let mut state = self.log.state.lock();
        let before = state.status_seq;
        for (hash, status) in &statuses {
            let _ = state.progress(hash, status);
        }
        for (hash, status) in removed {
            let _ = state.end(&hash, status);
            self.included.retain(|record| record.transaction != hash);
        }
        if state.status_seq != before {
            state.publish_shared_page();
            drop(state);
            self.log.changed.notify_waiters();
        }
    }

    /// Forgets every inclusion `status` answers for, logs its terminal status, and returns the
    /// transactions.
    fn leave<F: Fn(&Included) -> Option<Status>>(&mut self, status: F) -> Vec<H256> {
        let mut left = Vec::new();
        let mut state = self.log.state.lock();
        let before = state.status_seq;
        for record in &self.included {
            if let Some(answer) = status(record) {
                let _ = state.end(&record.transaction, answer);
                left.push(record.transaction);
            }
        }
        if state.status_seq != before {
            state.publish_shared_page();
            drop(state);
            self.log.changed.notify_waiters();
        } else {
            drop(state);
        }
        self.included.retain(|record| status(record).is_none());
        left
    }

    /// Records the pool's transactions that `block` holds and logs each one included.
    fn include(&mut self, client: &Client, forks: &Forks, block: &HashAndNumber<Block>) {
        let Ok(Some(body)) = client.block_body(block.hash) else { return };
        let mut state = self.log.state.lock();
        let before = state.status_seq;
        for (index, extrinsic) in body.iter().enumerate() {
            let transaction = BlakeTwo256::hash_of(extrinsic);
            let recorded = self
                .included
                .iter()
                .any(|record| record.transaction == transaction && record.block == block.hash);
            let known = forks.contains(&transaction) || forks.placed(&transaction);
            if recorded || !known {
                continue;
            }
            self.included.push(Included {
                transaction,
                block: block.hash,
                number: block.number,
                index,
            });
            if let Some(watched) = state.records.get_mut(&transaction) {
                // reason: the SDK's listener reports no queue after an inclusion.
                watched.seen = Seen::Ready;
            }
            let _ = state.append_status(
                &transaction,
                TxStatus::from(TransactionStatus::InBlock((block.hash, index))),
            );
        }
        if state.status_seq != before {
            state.publish_shared_page();
            drop(state);
            self.log.changed.notify_waiters();
        }
    }

    /// Follows the route from the pool's best block to `hash`: the inclusions of retracted
    /// blocks are forgotten without a status, as the SDK's pool over its views sends none, and
    /// the pool's transactions in enacted blocks are reported included.
    fn reroute<'route>(
        &mut self,
        client: &Client,
        forks: &Forks,
        hash: &H256,
        validated: &'route [Arc<Valid>],
    ) -> Enactment<'route> {
        let Ok(route) = sp_blockchain::tree_route(client, forks.best().hash, *hash) else {
            // reason: without a route no transaction is known to stay included.
            self.included.clear();
            return Enactment { parent: forks.best().hash, reorg: true, restored: validated };
        };
        let retracted = route.retracted();
        self.included.retain(|record| !retracted.iter().any(|block| block.hash == record.block));
        if !forks.is_empty() {
            for block in route.enacted() {
                self.include(client, forks, block);
            }
        }
        Enactment {
            parent: forks.parent(&route),
            reorg: !retracted.is_empty(),
            restored: validated,
        }
    }
}

/// The validations that follow a best block, one at a time between the pool's commands.
struct Background {
    /// The transactions still to validate at the best block.
    stale: Option<Stale>,
    running: Option<(Arc<Transaction>, Arc<Validation>)>,
    /// The answers for transactions the best fork holds, applied at the next maintenance event.
    answers: Vec<(H256, Completed)>,
    /// Observes how long the block's validations took when they end.
    timer: Option<HistogramTimer>,
}

impl Background {
    const EMPTY: Self = Self { stale: None, running: None, answers: Vec::new(), timer: None };

    /// Names the transactions to validate at the best block the pool has just reached.
    fn start(&mut self, forks: &Forks, included: &[Included], metrics: Option<&Metrics>) {
        let included: Vec<H256> = included.iter().map(|record| record.transaction).collect();
        // reason: without the list the transactions wait for the next best block.
        self.stale = forks.stale(&included).ok();
        if let Some(stale) = &self.stale {
            self.answers = Vec::with_capacity(stale.transactions.len());
        }
        self.timer = metrics.map(|registered| registered.revalidation.start_timer());
        self.observe_finished();
    }

    fn has_work(&self) -> bool {
        self.stale.as_ref().is_some_and(|stale| !stale.transactions.is_empty())
    }

    fn observe_finished(&mut self) {
        if self.running.is_none() && !self.has_work() {
            self.timer = None;
        }
    }
}

/// The task that owns the pool's transactions and serves its handle's commands in order.
pub(crate) struct Worker {
    chain: Chain,
    commands: tokio::sync::mpsc::Receiver<Command>,
    maintenance: tokio::sync::mpsc::Receiver<Maintenance>,
    bytes: Arc<Budget>,
    forks: Option<Forks>,
    watchers: Watchers,
    waiting: Vec<(H256, oneshot::Sender<Arc<forks::Ready>>)>,
    shared: Arc<Shared>,
    metrics: Option<Metrics>,
    background: Background,
    pruning: Option<Pruning>,
    mempool: MempoolRevalidation,
}

impl Worker {
    pub(crate) fn try_new(
        chain: Chain,
        commands: tokio::sync::mpsc::Receiver<Command>,
        maintenance: tokio::sync::mpsc::Receiver<Maintenance>,
        shared: Arc<Shared>,
        metrics: Option<Metrics>,
    ) -> Result<Self, PoolError> {
        let queued = chain.limits.ready.total_bytes.checked_add(chain.limits.future.total_bytes);
        // reason: a transaction leaving the pool stays charged while a reader holds it.
        let Some(held) = queued.and_then(|bytes| bytes.checked_mul(2)) else {
            return Err(PoolError::LimitOverflow);
        };
        let bytes = Arc::new(Budget::try_new(held).map_err(shukuzo_store::StoreError::from)?);
        let log = Arc::clone(&shared.status_log);
        Ok(Self {
            chain,
            commands,
            maintenance,
            bytes,
            forks: None,
            watchers: Watchers { log, included: Vec::new() },
            waiting: Vec::new(),
            shared,
            metrics,
            background: Background::EMPTY,
            pruning: None,
            mempool: MempoolRevalidation::EMPTY,
        })
    }

    pub(crate) fn bytes(&self) -> &Arc<Budget> {
        &self.bytes
    }

    /// Serves chain maintenance and handle commands until every handle of the pool is gone,
    /// validating the best block's remaining transactions between them. Chain maintenance and
    /// finalized-mempool checks take priority over queued commands; a command behind a
    /// submission waits through that submission's permit wait and validation.
    pub(crate) async fn run(mut self) {
        // Bound: serve one event or background step until a closed channel drains.
        loop {
            let running =
                self.background.running.as_ref().map(|(_, validation)| Arc::clone(validation));
            let can_maintain =
                self.pruning.is_none() && self.mempool.blocks.len() < FINALITY_BACKLOG;
            let can_step = can_maintain && running.is_none() && self.background.has_work();
            let can_recheck = self.mempool.checked.is_none() && !self.mempool.blocks.is_empty();
            let pruning_result = async {
                match &mut self.pruning {
                    Some(pruning) => pruning.validation.as_mut().await,
                    None => future::pending().await,
                }
            };
            let validated = async {
                match running {
                    Some(validation) => Validation::wait(validation).await,
                    None => future::pending().await,
                }
            };
            let mempool = async {
                match &mut self.mempool.checked {
                    Some(task) => task.as_mut().await,
                    None => future::pending().await,
                }
            };
            tokio::select! {
                biased;
                pruned = pruning_result => {
                    let Pruning { event, validation: _, timer } =
                        self.pruning.take().expect("the block whose tags are ready");
                    self.maintain(event, &pruned.provided, &pruned.restored, timer);
                }
                checked = mempool => self.finish_mempool_revalidation(&checked),
                () = future::ready(()), if can_recheck => self.start_mempool_revalidation(),
                event = self.maintenance.recv(), if can_maintain => {
                    let Some(event) = event else { return };
                    self.begin_maintenance(event);
                }
                command = self.commands.recv() => {
                    let Some(command) = command else { return };
                    self.handle(command).await;
                }
                completed = validated => {
                    self.revalidated(completed);
                    self.background.observe_finished();
                }
                () = future::ready(()), if can_step => self.step(),
            }
        }
    }

    fn start_mempool_revalidation(&mut self) {
        let Some(block) = self.mempool.blocks.pop_front() else { return };
        let Some(forks) = &self.forks else { return };
        let Ok(candidates) = forks.finalized_candidates(block.number) else { return };
        let count = candidates.transactions.len();
        if count == 0 {
            return;
        }
        let Ok(at) = self.chain.at(&block.hash) else { return };
        let Ok(charge) = forks.budget().charge(count * size_of::<(H256, bool)>()) else { return };
        let queue = forks.validator();
        self.mempool.checked = Some(check_finalized_mempool(queue, at, candidates, charge).boxed());
    }

    fn finish_mempool_revalidation(&mut self, checked: &CheckedMempool) {
        self.mempool.checked = None;
        let Some(forks) = &mut self.forks else { return };
        let Ok(invalidated) = forks.finalize_mempool(checked.number, &checked.answers) else {
            return;
        };
        if invalidated.is_empty() {
            return;
        }
        self.rest_with_former(&[]);
        for hash in invalidated {
            self.watchers.end(&hash, TransactionStatus::Invalid);
        }
    }

    /// Starts the next validation the best block allows and observes when the batch ends.
    fn step(&mut self) {
        // Bound: pop stale entries until one starts validation or the batch runs out.
        while self.background.running.is_none() {
            let Some(forks) = &self.forks else { return };
            let Some(stale) = &mut self.background.stale else { return };
            let Some(StaleTransaction { transaction, source }) = stale.transactions.pop() else {
                break;
            };
            // reason: a validation the queue refuses is left to a later block.
            if let Ok(validation) = forks.try_validate(&transaction, source) {
                self.background.running = Some((transaction, validation));
            }
        }
        self.background.observe_finished();
    }

    /// Takes the answer of the validation that ran. A transaction the best fork does not hold
    /// enters it at once; the answer for one it holds waits for the block's other answers.
    fn revalidated(&mut self, completed: Result<Completed, PoolError>) {
        let Some((transaction, _)) = self.background.running.take() else { return };
        // reason: a job that ended without an answer leaves the transaction to a later block.
        let Ok(completed) = completed else { return };
        let Some(forks) = &mut self.forks else { return };
        if completed.at() != forks.best().hash {
            return;
        }
        if forks.placed(&transaction.hash) {
            self.background.answers.push((transaction.hash, completed));
            return;
        }
        let Ok(validated) = completed.validated() else { return };
        // reason: a placement the budget refuses is left to a later block.
        let Ok(changed) = forks.place(&transaction, &validated) else { return };
        let announced = entered(&changed);
        self.watchers.settle(changed);
        self.rest(&announced, None);
    }

    /// Finishes the prior view's revalidation before processing a chain event, using answers
    /// already available. Dropping any still-queued validation ends its job immediately; an
    /// already-started runtime call finishes its bounded execution and releases its owners.
    fn conclude(&mut self) {
        if let Some((_, running)) = &self.background.running
            && let Some(completed) = Validation::wait(Arc::clone(running)).now_or_never()
        {
            self.revalidated(completed);
        }
        self.background.running = None;
        let _stale_guard = self.background.stale.take();
        // reason: the dropped timer observes how long the block's validations took.
        self.background.timer = None;
        let answers = mem::take(&mut self.background.answers);
        let Some(forks) = &mut self.forks else { return };
        if answers.is_empty() {
            return;
        }
        // reason: answers the budget refuses to apply leave the transactions to a later block.
        let Ok(changed) = forks.resubmit(&answers) else { return };
        let announced = entered(&changed);
        self.watchers.settle(changed);
        self.rest(&announced, None);
    }

    async fn handle(&mut self, command: Command) {
        match command {
            Command::Submit { at, source, transaction, watch, reply } => {
                let answered =
                    self.submit(&at, Submission::Checked(source), transaction, watch).await;
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(answered.result).unwrap_or(());
            }
            Command::Local { at, transaction, reply } => {
                let hash = transaction.hash;
                let answered =
                    self.submit(&at, Submission::Local, transaction, WatchMode::Unwatched).await;
                // reason: the SDK's pool answers with the hash of a local transaction it took,
                // whatever its views then made of it.
                let result = if answered.held {
                    Ok(hash)
                } else {
                    answered.result.map(|submitted| submitted.hash)
                };
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(result).unwrap_or(());
            }
            Command::Ready { at, reply } => self.ready(&at, reply),
            Command::Light { at, reply } => self.light(&at, reply),
            Command::Report { report, reply } => {
                let removed = self.report(report);
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(removed).unwrap_or(());
            }
        }
    }

    async fn submit(
        &mut self,
        at: &H256,
        submission: Submission,
        incoming: Incoming,
        watch: WatchMode,
    ) -> Answered {
        let forks = match started(&mut self.forks, &self.chain) {
            Ok(forks) => forks,
            Err(error) => return refused(forks::SdkError::RuntimeApi(format!("{error}"))),
        };
        let transaction = match Transaction::capture(incoming, forks.budget()) {
            Ok(transaction) => transaction,
            Err(error) => return refused(forks::SdkError::from(error)),
        };
        let hash = transaction.hash;
        let Submitted { result, held, changes, removed, charge } =
            match forks.submit(transaction, submission).await {
                Ok(submitted) => submitted,
                Err(error) => return refused(forks::SdkError::from(error)),
            };
        if result.is_ok() {
            let best = forks.best();
            let number = if best.hash == *at {
                best.number
            } else {
                match self.chain.client.number(*at) {
                    Ok(Some(number)) => number,
                    Ok(None) | Err(_) => 0,
                }
            };
            forks.note_submission(&hash, number);
        }
        let best = forks.best().hash;
        let outcome =
            if result.is_ok() { SubmissionOutcome::Admitted } else { SubmissionOutcome::Refused };
        let (start_index, announced) =
            self.watchers.record_submit(&hash, outcome, watch, &changes, removed, &best);
        drop((changes, charge));
        publish(&self.shared, forks, None, &announced);
        Answered {
            result: result
                .map(|submitted_hash| PoolSubmitReply { hash: submitted_hash, start_index }),
            held,
        }
    }

    fn begin_maintenance(&mut self, event: Maintenance) {
        let timer = self.metrics.as_ref().map(|metrics| metrics.maintain.start_timer());
        self.conclude();
        if self.forks.is_none()
            && let ChainEvent::NewBestBlock { hash: _, tree_route: Some(route) } = &event.event
            && let Some(former) = route.retracted().first()
        {
            self.forks = self.chain.capture(&former.hash, &[]).ok();
        }
        if let ChainEvent::NewBestBlock { hash, tree_route: _ } = &event.event
            && let Some(forks) = &self.forks
            && let Some(inputs) = match self.chain.pruning_inputs(
                hash,
                forks,
                &self.bytes,
                &self.watchers.included,
            ) {
                Ok(inputs) => inputs,
                Err(error) => {
                    let deferred: &dyn error::Error = &error;
                    tracing::warn!(target: "txpool", ?hash, error = deferred, "Pruning deferred");
                    None
                }
            }
        {
            let validation = validate_route(forks.validator(), inputs).boxed();
            self.pruning = Some(Pruning { event, validation, timer });
        } else {
            self.maintain(event, &[], &[], timer);
        }
    }

    fn maintain(
        &mut self,
        maintenance: Maintenance,
        provided: &[Arc<Valid>],
        restored: &[Arc<Valid>],
        _timer: Option<HistogramTimer>,
    ) {
        let Maintenance { event, done } = maintenance;
        let announced = match event {
            ChainEvent::NewBestBlock { hash, tree_route: _ } => {
                self.best(&hash, provided, restored)
            }
            ChainEvent::Finalized { hash, tree_route: _ } => self.finalized(&hash),
        };
        self.rest_with_former(&announced);
        // reason: a dropped receiver means the caller no longer waits for the answer.
        done.send(()).unwrap_or(());
    }

    /// Publishes the pool after a change and announces the transactions that became ready. A
    /// pool without transactions, bans and waiting requests gives up its forks: it pins no block
    /// and follows no chain until the next submission starts it at the leaves of that time.
    fn rest(&mut self, announced: &[H256], former: Option<FormerReady>) {
        let Some(forks) = &self.forks else { return };
        if forks.idle() && self.waiting.iter().all(|(_, reply)| reply.is_closed()) {
            self.forks = None;
            self.waiting.clear();
            self.background = Background::EMPTY;
            let parked = Snapshot { ready: None, future: Vec::new() };
            self.shared.publish(parked, None, Some(FormerReady::EMPTY), &[]);
        } else {
            publish(&self.shared, forks, former, announced);
        }
    }

    fn rest_with_former(&mut self, announced: &[H256]) {
        let former = self.forks.as_ref().map(Forks::former_ready);
        self.rest(announced, former);
    }

    /// Moves the pool to the best block `hash` and returns the transactions that became ready
    /// there. The transactions the best chain includes leave the best fork with those their
    /// tags make stale, one included too long without finality leaves the pool, and the next
    /// set of validations runs between commands.
    fn best(&mut self, hash: &H256, provided: &[Arc<Valid>], restored: &[Arc<Valid>]) -> Vec<H256> {
        let Self {
            chain,
            commands: _,
            maintenance: _,
            bytes: _,
            forks: Some(forks),
            watchers,
            waiting,
            shared: _,
            metrics,
            background,
            pruning: _,
            mempool: _,
        } = self
        else {
            return Vec::new();
        };
        if forks.best().hash == *hash {
            return Vec::new();
        }
        let Ok(at) = chain.at(hash) else { return Vec::new() };
        let floor = at.block().number.saturating_sub(FINALITY_TIMEOUT);
        forks.forget(floor.max(chain.client.info().finalized_number));
        let enactment = watchers.reroute(&chain.client, forks, hash, restored);
        let retained = chain.leaves();
        let included: Vec<H256> =
            watchers.included.iter().map(|record| record.transaction).collect();
        #[expect(clippy::disallowed_methods, reason = "the transaction pool owns ban time")]
        let now = Instant::now();
        forks.clear_timeouts(now);
        let Ok(changed) = forks.advance(&at, &included, provided, &retained, &enactment) else {
            return Vec::new();
        };
        let announced = entered(&changed);
        watchers.settle(changed);
        let number = forks.best().number;
        let stalled = watchers.leave(|record| {
            if number.saturating_sub(record.number) > FINALITY_TIMEOUT {
                Some(TransactionStatus::FinalityTimeout(record.block))
            } else {
                None
            }
        });
        if !stalled.is_empty() {
            // reason: a removal the budget refuses is made by the next best block.
            forks.remove(&stalled).unwrap_or(());
        }
        background.start(forks, &watchers.included, metrics.as_ref());
        answer(waiting, &forks.ready());
        announced
    }

    /// Whether the pool's best block is `hash` or descends from it.
    fn follows(&self, hash: &H256) -> bool {
        let Some(forks) = &self.forks else { return false };
        sp_blockchain::tree_route(&*self.chain.client, *hash, forks.best().hash)
            .is_ok_and(|route| route.retracted().is_empty())
    }

    /// Reports the transactions included up to the finalized block `hash` finalized and
    /// removes them, then retires the forks that are no longer leaves.
    fn finalized(&mut self, hash: &H256) -> Vec<H256> {
        let mut announced = Vec::new();
        let Ok(Some(number)) = self.chain.client.number(*hash) else { return announced };
        let Some(active) = &mut self.forks else { return announced };
        if active.is_empty() {
            active.forget(number);
            return announced;
        }
        if !self.follows(hash) {
            // reason: finality can be reported before the best block it is on.
            announced = self.best(hash, &[], &[]);
            if !self.follows(hash) {
                return announced;
            }
        }
        let Self {
            chain,
            commands: _,
            maintenance: _,
            bytes: _,
            forks: Some(forks),
            watchers,
            waiting: _,
            shared: _,
            metrics,
            background: _,
            pruning: _,
            mempool,
        } = self
        else {
            return announced;
        };
        // reason: following a finality event ahead of import may have just archived the former view.
        forks.forget(number);
        let finalized = watchers.leave(|record| {
            if record.number <= number {
                Some(TransactionStatus::Finalized((record.block, record.index)))
            } else {
                None
            }
        });
        if let Some(metrics) = metrics {
            for _ in &finalized {
                metrics.finalized.inc();
            }
        }
        if !finalized.is_empty() {
            // reason: a removal the budget refuses leaves the transactions to the pool's limits.
            forks.remove(&finalized).unwrap_or(());
        }
        forks.retire(&chain.leaves());
        if !forks.is_empty() {
            mempool.blocks.push_back(HashAndNumber { number, hash: *hash });
        }
        announced
    }

    fn ready(&mut self, at: &H256, reply: oneshot::Sender<Arc<forks::Ready>>) {
        let Ok(forks) = started(&mut self.forks, &self.chain) else { return };
        match forks.ready_at(at) {
            Ok(Some(ready)) => {
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(ready).unwrap_or(());
            }
            Ok(None) => {
                self.waiting.retain(|(_, waiter)| !waiter.is_closed());
                if self.waiting.len() < WAITING {
                    self.waiting.push((*at, reply));
                }
            }
            Err(_) => {}
        }
    }

    /// Answers with the ready transactions at `at` from what the pool holds now, as the SDK
    /// answers an author that cannot wait: those of the fork there, or else those the nearest
    /// fork before `at` leaves after the blocks between them, or else the best fork's.
    fn light(&mut self, at: &H256, reply: oneshot::Sender<Arc<forks::Ready>>) {
        let Ok(forks) = started(&mut self.forks, &self.chain) else { return };
        let ready = match forks.ready_at(at) {
            Ok(Some(ready)) => ready,
            Ok(None) | Err(_) => match ahead(&self.chain, forks, at) {
                Some(ready) => Arc::new(ready),
                None => forks.ready(),
            },
        };
        // reason: a dropped receiver means the caller no longer waits for the answer.
        reply.send(ready).unwrap_or(());
        self.rest(&[], None);
    }

    fn report(&mut self, report: Report) -> Vec<Arc<Valid>> {
        let Report { at, momentary, invalid } = report;
        let Some(forks) = &mut self.forks else { return Vec::new() };
        if let Some(block) = at
            && !momentary.is_empty()
        {
            // reason: a removal the budget refuses leaves the transactions to the next block.
            forks.unqueue(&block, &momentary).unwrap_or(());
        }
        // reason: a removal the budget refuses leaves the transactions to their validation.
        let Ok(removed) = forks.banish(&invalid) else {
            self.rest_with_former(&[]);
            return Vec::new();
        };
        for hash in &invalid {
            self.watchers.end(hash, TransactionStatus::Invalid);
        }
        if let (Some(metrics), Ok(count)) = (&self.metrics, u64::try_from(removed.len())) {
            metrics.invalid.inc_by(count);
        }
        self.rest_with_former(&[]);
        removed
    }
}

/// The answer to a submission, and whether the pool took the transaction before its forks
/// judged it.
struct Answered {
    result: Result<PoolSubmitReply, forks::SdkError>,
    held: bool,
}

fn refused(error: forks::SdkError) -> Answered {
    Answered { result: Err(error), held: false }
}

/// The ready transactions a fork at `at` would start with, from the nearest fork before it.
fn ahead(chain: &Chain, forks: &Forks, at: &H256) -> Option<forks::Ready> {
    let mut nearest: Option<(H256, TreeRoute<Block>)> = None;
    for block in forks.blocks() {
        let Ok(route) = sp_blockchain::tree_route(&*chain.client, block, *at) else { continue };
        let nearer =
            nearest.as_ref().is_none_or(|(_, known)| route.enacted().len() < known.enacted().len());
        if route.retracted().is_empty() && nearer {
            nearest = Some((block, route));
        }
    }
    let (parent, route) = nearest?;
    let mut included = Vec::new();
    for block in route.enacted() {
        let Ok(Some(body)) = chain.client.block_body(block.hash) else { continue };
        for extrinsic in &body {
            let transaction = BlakeTwo256::hash_of(extrinsic);
            if forks.contains(&transaction) {
                included.push(transaction);
            }
        }
    }
    let state = chain.at(at).ok()?;
    forks.light(state, &parent, &included).ok()?
}

/// Answers the requests that waited for the ready transactions of the block `ready` is at.
fn answer(
    waiting: &mut Vec<(H256, oneshot::Sender<Arc<forks::Ready>>)>,
    ready: &Arc<forks::Ready>,
) {
    if waiting.is_empty() {
        return;
    }
    let mut kept = Vec::with_capacity(waiting.len());
    for (at, reply) in mem::take(waiting) {
        if at == ready.at() {
            // reason: a dropped receiver means the caller no longer waits for the answer.
            reply.send(Arc::clone(ready)).unwrap_or(());
        } else if !reply.is_closed() {
            kept.push((at, reply));
        }
    }
    *waiting = kept;
}

/// The transactions a change made ready.
fn entered(changed: &Changed) -> Vec<H256> {
    let mut ready = Vec::new();
    for (hash, status) in &changed.statuses {
        if matches!(status, TransactionStatus::Ready) {
            ready.push(*hash);
        }
    }
    ready
}

fn publish(shared: &Shared, forks: &Forks, former: Option<FormerReady>, announced: &[H256]) {
    let future = forks.future().map(Arc::clone).collect();
    let best = forks.best();
    let maintained = (best.number, best.hash);
    let snapshot = Snapshot { ready: Some(forks.ready()), future };
    shared.publish(snapshot, Some(&maintained), former, announced);
}

#[cfg(test)]
mod tests;
