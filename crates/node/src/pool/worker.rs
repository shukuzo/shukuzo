use core::{error, fmt, future, iter, mem};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_client_api::backend::Backend as _;
use sc_client_api::{BlockBackend as _, HeaderBackend as _};
use sc_service::Role;
use sc_transaction_pool_api::{ChainEvent, PoolStatus, TransactionStatus};
use shukuzo_core::block::Block;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::{SeedableRandomState, Store};
use shukuzo_workers::shared_page::{self, PoolUpdate, SharedPageWriter};
use sp_blockchain::{Backend as _, HashAndNumber, TreeRoute};
use sp_core::H256;
use sp_core::traits::SpawnNamed;
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError,
};
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use substrate_prometheus_endpoint::{
    Counter, Histogram, HistogramOpts, PrometheusError, Registry, U64,
};
use tokio::sync::oneshot;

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
    self, Command, Incoming, Limits, PoolError, ReadyCommand, ReadyWaitError, Report, Shared,
    Snapshot, Transaction, WatchMode,
};
use crate::service::Client;

/// The SDK's count of blocks after which an included transaction that is not finalized leaves
/// the pool.
pub(crate) const FINALITY_TIMEOUT: u32 = 128;
/// How many requests may wait for the ready transactions of a block that is not best yet.
const WAITING: usize = 16;
/// How many finalized blocks can wait for a mempool validation to finish.
const FINALITY_BACKLOG: usize = 16;

/// Why the pool worker stopped instead of serving further commands or maintenance.
#[derive(Debug)]
pub(crate) enum WorkerError {
    Advance(Box<sc_transaction_pool_api::error::Error>),
    Banish(Box<sc_transaction_pool_api::error::Error>),
    FinalizeMempool(Box<sc_transaction_pool_api::error::Error>),
    PinBlock { hash: H256, source: Box<PoolError> },
    Prepare(Box<PoolError>),
    ReadBody { hash: H256, source: Box<sp_blockchain::Error> },
    ReadLeaves(Box<sp_blockchain::Error>),
    ReadNumber { hash: H256, source: Box<sp_blockchain::Error> },
    ReadRoute(Box<sp_blockchain::Error>),
    ReadyAt(Box<sc_transaction_pool_api::error::Error>),
    RemoveFinalized(Box<sc_transaction_pool_api::error::Error>),
    RemoveStalled(Box<sc_transaction_pool_api::error::Error>),
    Unqueue(Box<sc_transaction_pool_api::error::Error>),
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Advance(source) => write!(f, "pool maintenance failed to advance fork: {source}"),
            Self::Banish(source) => {
                write!(f, "pool failed to banish invalid transactions: {source}")
            }
            Self::FinalizeMempool(source) => {
                write!(f, "pool maintenance failed to finalize mempool: {source}")
            }
            Self::PinBlock { hash, source } => {
                write!(f, "pool maintenance failed to pin block {hash}: {source}")
            }
            Self::Prepare(source) => write!(f, "pool maintenance failed to prepare: {source}"),
            Self::ReadBody { hash, source } => {
                write!(f, "pool maintenance failed to read body of {hash}: {source}")
            }
            Self::ReadLeaves(source) => {
                write!(f, "pool maintenance failed to read leaves: {source}")
            }
            Self::ReadNumber { hash, source } => {
                write!(f, "pool maintenance failed to read number of {hash}: {source}")
            }
            Self::ReadRoute(source) => write!(f, "pool maintenance failed to read route: {source}"),
            Self::ReadyAt(source) => write!(f, "pool failed to read ready view: {source}"),
            Self::RemoveFinalized(source) => {
                write!(f, "pool maintenance failed to remove finalized transactions: {source}")
            }
            Self::RemoveStalled(source) => {
                write!(f, "pool maintenance failed to remove stalled transactions: {source}")
            }
            Self::Unqueue(source) => {
                write!(f, "pool failed to unqueue reported transactions: {source}")
            }
        }
    }
}

impl error::Error for WorkerError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Prepare(source) | Self::PinBlock { hash: _, source } => Some(source),
            Self::ReadRoute(source)
            | Self::ReadBody { hash: _, source }
            | Self::ReadLeaves(source)
            | Self::ReadNumber { hash: _, source } => Some(source),
            Self::Advance(source)
            | Self::Banish(source)
            | Self::FinalizeMempool(source)
            | Self::ReadyAt(source)
            | Self::RemoveFinalized(source)
            | Self::RemoveStalled(source)
            | Self::Unqueue(source) => Some(source),
        }
    }
}

fn is_unknown_block(error: &sp_blockchain::Error) -> bool {
    matches!(error, sp_blockchain::Error::UnknownBlock(_))
}

fn is_memory_refusal(error: &sc_transaction_pool_api::error::Error) -> bool {
    matches!(error, sc_transaction_pool_api::error::Error::ImmediatelyDropped)
}

fn is_pool_memory_refusal(error: &PoolError) -> bool {
    match error {
        PoolError::OutOfMemory => true,
        PoolError::GatherRoute(source) | PoolError::PublishReady(source) => {
            is_memory_refusal(source)
        }
        PoolError::Store(source) => matches!(
            source,
            shukuzo_store::StoreError::InsufficientMemory | shukuzo_store::StoreError::OutOfMemory
        ),
        PoolError::InitializeBlock(_)
        | PoolError::LimitOverflow
        | PoolError::MalformedValidity(_)
        | PoolError::MissingApi
        | PoolError::PinBlock(_)
        | PoolError::ReadBlockNumber(_)
        | PoolError::ReadTreeRoute(_)
        | PoolError::ReadVersion(_)
        | PoolError::RegisterMetrics(_)
        | PoolError::StartValidationThreads(_)
        | PoolError::UnknownBlock { hash: _ }
        | PoolError::ValidateTransaction(_)
        | PoolError::ValidationClosed => false,
    }
}

fn is_obsolete_block(error: &PoolError) -> bool {
    match error {
        PoolError::UnknownBlock { hash: _ } => true,
        PoolError::PinBlock(source) => is_unknown_block(source),
        PoolError::GatherRoute(_)
        | PoolError::InitializeBlock(_)
        | PoolError::LimitOverflow
        | PoolError::MalformedValidity(_)
        | PoolError::MissingApi
        | PoolError::OutOfMemory
        | PoolError::PublishReady(_)
        | PoolError::ReadBlockNumber(_)
        | PoolError::ReadTreeRoute(_)
        | PoolError::ReadVersion(_)
        | PoolError::RegisterMetrics(_)
        | PoolError::StartValidationThreads(_)
        | PoolError::Store(_)
        | PoolError::ValidateTransaction(_)
        | PoolError::ValidationClosed => false,
    }
}

/// The body of `hash`. A displaced block keeps its header alone, and the SDK's pool reads its body
/// as empty too.
fn read_block_body(
    client: &Client,
    hash: &H256,
) -> Result<Option<Vec<OpaqueExtrinsic>>, WorkerError> {
    match client.block_body(*hash) {
        Ok(body) => Ok(body),
        Err(error) if is_unknown_block(&error) => Ok(None),
        Err(error) => Err(WorkerError::ReadBody { hash: *hash, source: Box::new(error) }),
    }
}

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
    fn reserve(&mut self, count: usize) -> Result<(), MemoryError> {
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
        let leaves = self
            .store
            .blockchain()
            .leaves()
            .map_err(|source| PoolError::ReadTreeRoute(Box::new(source)))?;
        let mut others = Vec::new();
        for leaf in leaves {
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
        )?;
        Forks::try_new(self.at(best)?, others, &self.limits, queue, self.role, hasher)
    }

    fn leaves(&self) -> Result<Vec<H256>, WorkerError> {
        self.store.blockchain().leaves().map_err(|source| WorkerError::ReadLeaves(Box::new(source)))
    }

    /// Gathers enacted extrinsics for their tags, retracted extrinsics to restore, and
    /// canonical transactions the origin view lacks. The new view waits for these inputs;
    /// `None` where the route leaves nothing to prune, the target block is obsolete, or the
    /// route exceeds the maintenance memory budget.
    fn pruning_inputs(
        &self,
        new_best: &H256,
        forks: &Forks,
        bytes: &Arc<Budget>,
        included: &[Included],
    ) -> Result<Option<RouteInputs>, WorkerError> {
        if forks.captured(new_best) {
            return Ok(None);
        }
        let route = match sp_blockchain::tree_route(&*self.client, forks.best().hash, *new_best) {
            Ok(route) => route,
            Err(error) if is_unknown_block(&error) => return Ok(None),
            Err(error) => return Err(WorkerError::ReadRoute(Box::new(error))),
        };
        let origin = forks.parent(&route);
        let has_retractions = !route.retracted().is_empty();
        if !has_retractions && !forks.needs_pruning(&origin) && forks.is_empty() {
            return Ok(None);
        }
        let Ok(charge) = forks.workspace().charge(0) else {
            tracing::warn!(target: "txpool", ?new_best, "Pruning deferred on memory budget");
            return Ok(None);
        };
        let mut inputs = RouteInputs { transactions: Vec::new(), charge };
        let Some(enacted) = self.enacted_inputs(&route, &origin, forks, bytes, &mut inputs)? else {
            tracing::warn!(target: "txpool", ?new_best, "Pruning deferred on memory budget");
            return Ok(None);
        };
        let missing = forks.missing_at(&origin, |hash| {
            enacted.binary_search(hash).is_ok()
                || included.iter().any(|record| record.transaction == *hash)
        });
        let missing = match missing {
            Ok(missing) => missing,
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?new_best, %error, "Pruning deferred on memory budget");
                return Ok(None);
            }
            Err(error) => {
                return Err(WorkerError::Prepare(Box::new(PoolError::GatherRoute(Box::new(
                    error,
                )))));
            }
        };
        if !has_retractions && missing.transactions.is_empty() {
            return Ok(if inputs.transactions.is_empty() { None } else { Some(inputs) });
        }
        let at = match self.at(new_best) {
            Ok(at) => at,
            Err(error) if is_obsolete_block(&error) => return Ok(None),
            Err(error) if is_pool_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?new_best, %error, "Pruning deferred on memory budget");
                return Ok(None);
            }
            Err(error) => {
                return Err(WorkerError::PinBlock { hash: *new_best, source: Box::new(error) });
            }
        };
        if !self.retraction_inputs(&route, &at, forks, bytes, &enacted, &mut inputs)?
            || inputs.reserve(missing.transactions.len()).is_err()
        {
            tracing::warn!(target: "txpool", ?new_best, "Pruning deferred on memory budget");
            return Ok(None);
        }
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

    fn enacted_inputs(
        &self,
        route: &TreeRoute<Block>,
        origin: &H256,
        forks: &Forks,
        bytes: &Arc<Budget>,
        inputs: &mut RouteInputs,
    ) -> Result<Option<Vec<H256>>, WorkerError> {
        let has_retractions = !route.retracted().is_empty();
        let has_transactions = forks.needs_pruning(origin);
        let Ok(mut charge) = forks.workspace().charge(0) else { return Ok(None) };
        let mut enacted = Vec::new();
        let parents = iter::once(route.common_block()).chain(route.enacted());
        // reason: the extra parent is the new tip, which has no enacted child.
        for (parent, block) in parents.zip(route.enacted()) {
            let Some(mut body) = read_block_body(&self.client, &block.hash)? else { continue };
            if has_retractions || !forks.is_empty() {
                if charge.grow(body.len() * size_of::<H256>()).is_err() {
                    return Ok(None);
                }
                enacted.reserve_exact(body.len());
                enacted.extend(body.iter().map(BlakeTwo256::hash_of));
            }
            body.retain(|extrinsic| {
                has_transactions && !forks.placed_at(origin, &BlakeTwo256::hash_of(extrinsic))
            });
            if body.is_empty() {
                continue;
            }
            let at = match self.at(&parent.hash) {
                Ok(at) => at,
                Err(error) if is_obsolete_block(&error) => continue,
                Err(error) if is_pool_memory_refusal(&error) => return Ok(None),
                Err(error) => {
                    return Err(WorkerError::PinBlock {
                        hash: parent.hash,
                        source: Box::new(error),
                    });
                }
            };
            if inputs.reserve(body.len()).is_err() {
                return Ok(None);
            }
            for extrinsic in body {
                let transaction = match Transaction::try_new(extrinsic, bytes, forks.budget()) {
                    Ok(transaction) => transaction,
                    Err(error) if is_memory_refusal(&error) => return Ok(None),
                    Err(error) => {
                        return Err(WorkerError::Prepare(Box::new(PoolError::GatherRoute(
                            Box::new(error),
                        ))));
                    }
                };
                inputs.transactions.push(PruningInput {
                    at: Arc::clone(&at),
                    transaction,
                    source: TransactionSource::InBlock,
                    restore: false,
                });
            }
        }
        enacted.sort_unstable();
        Ok(Some(enacted))
    }

    fn retraction_inputs(
        &self,
        route: &TreeRoute<Block>,
        at: &Arc<At>,
        forks: &Forks,
        bytes: &Arc<Budget>,
        enacted: &[H256],
        inputs: &mut RouteInputs,
    ) -> Result<bool, WorkerError> {
        for block in route.retracted() {
            let Some(body) = read_block_body(&self.client, &block.hash)? else { continue };
            if inputs.reserve(body.len()).is_err() {
                return Ok(false);
            }
            for extrinsic in body {
                let hash = BlakeTwo256::hash_of(&extrinsic);
                if enacted.binary_search(&hash).is_ok() {
                    continue;
                }
                let (transaction, source) = match forks.transaction(&hash) {
                    Some(known) => known,
                    None => match Transaction::try_new(extrinsic, bytes, forks.budget()) {
                        Ok(transaction) => (transaction, TransactionSource::External),
                        Err(error) if is_memory_refusal(&error) => return Ok(false),
                        Err(error) => {
                            return Err(WorkerError::Prepare(Box::new(PoolError::GatherRoute(
                                Box::new(error),
                            ))));
                        }
                    },
                };
                inputs.transactions.push(PruningInput {
                    at: Arc::clone(at),
                    transaction,
                    source,
                    restore: true,
                });
            }
        }
        Ok(true)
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

    fn push(&mut self, status: TxStatus) {
        self.terminal = status.is_terminal();
        self.statuses.push_back(status);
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

/// A transaction that became ready, held until the serving process confirms its promotion.
pub(crate) struct ReadyEntry {
    pub hash: H256,
    pub at: H256,
    pub data: Arc<OpaqueExtrinsic>,
}

const _: () = assert!(
    size_of::<ReadyEntry>() == 2 * size_of::<H256>() + size_of::<Arc<OpaqueExtrinsic>>(),
    "a promotion holds two hashes and shares its extrinsic"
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
}

impl StatusRecords {
    fn earliest_ready_seq(&self) -> u64 {
        let retained = u64::try_from(self.ready_entries.len()).unwrap_or(u64::MAX);
        self.pool_seq.saturating_add(1).saturating_sub(retained)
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

    fn push_ready(&mut self, entry: ReadyEntry) {
        self.pool_seq = self.pool_seq.saturating_add(1);
        let added = entry.data.encoded_size();
        let count_cap = self.ready_limit_count.max(1);
        // Bound: evicts oldest entries until count and retained bytes fit within configured limits.
        while self.ready_entries.len() >= count_cap
            || (!self.ready_entries.is_empty()
                && self.ready_log_bytes.saturating_add(added) > self.ready_limit_bytes)
        {
            self.pop_ready();
        }
        self.ready_log_bytes = self.ready_log_bytes.saturating_add(added);
        self.ready_entries.push_back(entry);
    }

    fn pop_ready(&mut self) {
        if let Some(entry) = self.ready_entries.pop_front() {
            self.ready_log_bytes = self.ready_log_bytes.saturating_sub(entry.data.encoded_size());
        }
    }

    fn append_status(&mut self, hash: &H256, status: TxStatus) {
        let Some(watched) = self.records.get_mut(hash) else { return };
        if watched.terminal {
            return;
        }
        watched.push(status);
        self.status_seq = self.status_seq.saturating_add(1);
    }

    fn progress(&mut self, hash: &H256, status: &Status) {
        let Some(watched) = self.records.get_mut(hash) else { return };
        if watched.terminal {
            return;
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
            | TransactionStatus::Invalid => return,
        };
        watched.seen = next;
        watched.push(TxStatus::from(status.clone()));
        self.status_seq = self.status_seq.saturating_add(1);
    }

    fn end(&mut self, hash: &H256, status: Status) {
        self.append_status(hash, TxStatus::from(status));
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
            }),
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
        promotions: Vec<ReadyEntry>,
    ) {
        let mut state = self.state.lock();
        for promotion in promotions {
            state.push_ready(promotion);
        }
        state.ready_revision = ready_revision;
        state.maintained = maintained.copied();
        state.counts = counts.clone();
        state.publish_shared_page();
    }

    pub(crate) fn clear_watched(&self, generation: u64) {
        let mut state = self.state.lock();
        state.records.retain(|_, watched| watched.generation > generation);
    }

    pub(crate) fn broadcast(&self, peers: HashMap<H256, Vec<String>>) {
        let mut ordered = Vec::with_capacity(peers.len());
        ordered.extend(peers);
        ordered.sort_unstable_by_key(|(hash, _)| *hash);
        let mut state = self.state.lock();
        let before = state.status_seq;
        for (hash, recipients) in ordered {
            state.append_status(&hash, TxStatus::Broadcast(recipients));
        }
        if state.status_seq != before {
            state.publish_shared_page();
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

    /// Drops the promotions up to `since_seq`, which the asker holds, and answers those after it.
    pub(crate) fn poll_ready(
        &self,
        since_seq: u64,
        charge: &mut Charge,
    ) -> Result<PoolReadyReply, MemoryError> {
        let mut state = self.state.lock();
        // Bound: each step drops one retained promotion.
        while !state.ready_entries.is_empty() && state.earliest_ready_seq() <= since_seq {
            state.pop_ready();
        }
        let earliest_seq = state.earliest_ready_seq();
        let mut seq = earliest_seq - 1;
        let mut entries = Vec::new();
        let mut page_bytes: usize = 0;
        for entry in &state.ready_entries {
            let extrinsic_bytes = entry.data.encoded_size();
            let entry_bytes = size_of::<ReadyPromotion>() + extrinsic_bytes;
            if !entries.is_empty()
                && page_bytes.saturating_add(entry_bytes) > crate::boundary::FRAME_BYTES
            {
                break;
            }
            charge.grow(entry_bytes)?;
            let mut extrinsic = Vec::with_capacity(extrinsic_bytes);
            entry.data.encode_to(&mut extrinsic);
            entries.push(ReadyPromotion { hash: entry.hash, at: entry.at, extrinsic });
            page_bytes = page_bytes.saturating_add(entry_bytes);
            seq += 1;
        }
        let has_more = seq < state.pool_seq;
        Ok(PoolReadyReply { seq, earliest_seq, entries, has_more })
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
    if requested > watched.start_index || watched.statuses.is_empty() {
        return Ok(if watched.terminal {
            PollRecord::MissingTerminal
        } else {
            PollRecord::Unchanged
        });
    }
    let mut batch = Vec::new();
    let mut record_bytes = size_of::<TxStatusRecord>();
    let mut truncated = false;
    for status in &watched.statuses {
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

#[derive(Clone, Copy)]
enum SubmissionOutcome {
    Admitted,
    Refused,
}

struct Watchers {
    log: Arc<StatusLog>,
    included: Vec<Included>,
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
                state.progress(changed, status);
                if *fork == *best && matches!(status, TransactionStatus::Ready) {
                    announced.push(*changed);
                }
            }
        }
        for (left, status) in removed {
            state.end(&left, status);
            self.included.retain(|record| record.transaction != left);
        }
        if state.status_seq != before {
            state.publish_shared_page();
        }
        (start_index, announced)
    }

    /// Ends the lifecycle of a transaction that left the pool and forgets where it was included.
    fn end(&mut self, hash: &H256, status: Status) {
        let mut state = self.log.state.lock();
        let before = state.status_seq;
        state.end(hash, status);
        if state.status_seq != before {
            state.publish_shared_page();
        }
        drop(state);
        self.included.retain(|record| record.transaction != *hash);
    }

    /// Records what the pool changed.
    fn settle(&mut self, changed: Changed) {
        let Changed { statuses, removed } = changed;
        let mut state = self.log.state.lock();
        let before = state.status_seq;
        for (hash, status) in &statuses {
            state.progress(hash, status);
        }
        for (hash, status) in removed {
            state.end(&hash, status);
            self.included.retain(|record| record.transaction != hash);
        }
        if state.status_seq != before {
            state.publish_shared_page();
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
                state.end(&record.transaction, answer);
                left.push(record.transaction);
            }
        }
        if state.status_seq != before {
            state.publish_shared_page();
        }
        drop(state);
        self.included.retain(|record| status(record).is_none());
        left
    }

    /// Records the pool's transactions that `block` holds and logs each one included.
    fn include(
        &mut self,
        client: &Client,
        forks: &Forks,
        block: &HashAndNumber<Block>,
    ) -> Result<(), WorkerError> {
        let Some(body) = read_block_body(client, &block.hash)? else { return Ok(()) };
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
            state.append_status(
                &transaction,
                TxStatus::from(TransactionStatus::InBlock((block.hash, index))),
            );
        }
        if state.status_seq != before {
            state.publish_shared_page();
        }
        Ok(())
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
    ) -> Result<Option<Enactment<'route>>, WorkerError> {
        let route = match sp_blockchain::tree_route(client, forks.best().hash, *hash) {
            Ok(route) => route,
            Err(error) if is_unknown_block(&error) => return Ok(None),
            Err(error) => return Err(WorkerError::ReadRoute(Box::new(error))),
        };
        let retracted = route.retracted();
        self.included.retain(|record| !retracted.iter().any(|block| block.hash == record.block));
        if !forks.is_empty() {
            for block in route.enacted() {
                self.include(client, forks, block)?;
            }
        }
        Ok(Some(Enactment {
            parent: forks.parent(&route),
            reorg: !retracted.is_empty(),
            restored: validated,
        }))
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
    fn start(
        &mut self,
        forks: &Forks,
        included: &[Included],
        metrics: Option<&Metrics>,
    ) -> Result<(), WorkerError> {
        self.stale = None;
        let included: Vec<H256> = included.iter().map(|record| record.transaction).collect();
        let gathered = forks.stale(&included);
        let stale = match gathered {
            Ok(stale) => stale,
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(
                    target: "txpool",
                    %error,
                    "Background revalidation deferred on memory budget"
                );
                self.answers.clear();
                self.timer = None;
                return Ok(());
            }
            Err(error) => {
                return Err(WorkerError::Prepare(Box::new(PoolError::GatherRoute(Box::new(
                    error,
                )))));
            }
        };
        self.answers = Vec::with_capacity(stale.transactions.len());
        self.stale = Some(stale);
        self.timer = metrics.map(|registered| registered.revalidation.start_timer());
        self.observe_finished();
        Ok(())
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

type ReadyReply = oneshot::Sender<Result<Arc<forks::Ready>, ReadyWaitError>>;

/// The task that owns the pool's transactions and serves its handle's commands in order.
pub(crate) struct Worker {
    chain: Chain,
    commands: tokio::sync::mpsc::Receiver<Command>,
    authors: tokio::sync::mpsc::Receiver<ReadyCommand>,
    maintenance: tokio::sync::mpsc::Receiver<Maintenance>,
    bytes: Arc<Budget>,
    forks: Option<Forks>,
    watchers: Watchers,
    waiting: Vec<(H256, ReadyReply)>,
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
        authors: tokio::sync::mpsc::Receiver<ReadyCommand>,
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
            authors,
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
    /// validating the best block's remaining transactions between them. Chain maintenance,
    /// finalized-mempool checks and then authors take priority over queued commands; an author
    /// waits at most for the submission in progress, and a queued command through the permit wait
    /// and validation of every submission before it.
    pub(crate) async fn run(mut self) -> Result<(), WorkerError> {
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
                    self.maintain(event, &pruned.provided, &pruned.restored, timer)?;
                }
                checked = mempool => self.finish_mempool_revalidation(&checked)?,
                () = future::ready(()), if can_recheck => self.start_mempool_revalidation()?,
                event = self.maintenance.recv(), if can_maintain => {
                    let Some(event) = event else { return Ok(()) };
                    self.begin_maintenance(event)?;
                }
                Some(command) = self.authors.recv() => match command {
                    ReadyCommand::Ready { at, reply } => self.ready(&at, reply)?,
                    ReadyCommand::Light { at, reply } => self.light(&at, reply)?,
                },
                command = self.commands.recv() => {
                    let Some(command) = command else { return Ok(()) };
                    self.handle(command).await?;
                }
                completed = validated => {
                    self.revalidated(completed);
                    self.background.observe_finished();
                }
                () = future::ready(()), if can_step => self.step(),
            }
        }
    }

    fn start_mempool_revalidation(&mut self) -> Result<(), WorkerError> {
        let Some(block) = self.mempool.blocks.pop_front() else { return Ok(()) };
        let Some(forks) = &self.forks else { return Ok(()) };
        let gathered = forks.finalized_candidates(block.number);
        let candidates = match gathered {
            Ok(candidates) => candidates,
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(
                    target: "txpool",
                    hash = %block.hash,
                    %error,
                    "Finalized mempool recheck deferred on memory budget"
                );
                return Ok(());
            }
            Err(error) => {
                return Err(WorkerError::Prepare(Box::new(PoolError::GatherRoute(Box::new(
                    error,
                )))));
            }
        };
        let count = candidates.transactions.len();
        if count == 0 {
            return Ok(());
        }
        let at = match self.chain.at(&block.hash) {
            Ok(at) => at,
            Err(error) if is_obsolete_block(&error) => return Ok(()),
            Err(error) if is_pool_memory_refusal(&error) => {
                tracing::warn!(
                    target: "txpool",
                    hash = %block.hash,
                    %error,
                    "Finalized mempool recheck deferred on memory budget"
                );
                return Ok(());
            }
            Err(error) => {
                return Err(WorkerError::PinBlock { hash: block.hash, source: Box::new(error) });
            }
        };
        let charged = forks.workspace().charge(count * size_of::<(H256, bool)>());
        let charge = match charged {
            Ok(charge) => charge,
            Err(error) => {
                tracing::warn!(
                    target: "txpool",
                    hash = %block.hash,
                    %error,
                    "Finalized mempool recheck deferred on memory budget"
                );
                return Ok(());
            }
        };
        let queue = forks.validator();
        self.mempool.checked = Some(check_finalized_mempool(queue, at, candidates, charge).boxed());
        Ok(())
    }

    fn finish_mempool_revalidation(&mut self, checked: &CheckedMempool) -> Result<(), WorkerError> {
        self.mempool.checked = None;
        let Some(forks) = &mut self.forks else { return Ok(()) };
        let invalidated = match forks.finalize_mempool(checked.number, &checked.answers) {
            Ok(invalidated) => invalidated,
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(
                    target: "txpool",
                    number = checked.number,
                    %error,
                    "Finalized mempool update deferred on memory budget"
                );
                return Ok(());
            }
            Err(error) => return Err(WorkerError::FinalizeMempool(Box::new(error))),
        };
        if invalidated.is_empty() {
            return Ok(());
        }
        self.rest_with_former(&[]);
        for hash in invalidated {
            self.watchers.end(&hash, TransactionStatus::Invalid);
        }
        Ok(())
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

    async fn handle(&mut self, command: Command) -> Result<(), WorkerError> {
        match command {
            Command::Submit { at, source, transaction, watch, reply } => {
                let answered = match transaction.transfer(&self.bytes) {
                    Ok(transaction) => {
                        self.submit(&at, Submission::Checked(source), transaction, watch).await
                    }
                    Err(error) => refused(forks::SdkError::from(error)),
                };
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
            Command::Report { report, reply } => {
                let removed = self.report(report)?;
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(removed).unwrap_or(());
            }
        }
        Ok(())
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

    fn begin_maintenance(&mut self, event: Maintenance) -> Result<(), WorkerError> {
        let timer = self.metrics.as_ref().map(|metrics| metrics.maintain.start_timer());
        self.conclude();
        if self.forks.is_none()
            && let ChainEvent::NewBestBlock { hash: _, tree_route: Some(route) } = &event.event
            && let Some(former) = route.retracted().first()
        {
            let captured = self.chain.capture(&former.hash, &[]);
            match captured {
                Ok(forks) => self.forks = Some(forks),
                Err(error) if is_obsolete_block(&error) => {}
                Err(error) if is_pool_memory_refusal(&error) => {
                    tracing::warn!(
                        target: "txpool",
                        hash = %former.hash,
                        %error,
                        "Fork capture deferred on memory budget"
                    );
                }
                Err(error) => return Err(WorkerError::Prepare(Box::new(error))),
            }
        }
        if let ChainEvent::NewBestBlock { hash, tree_route: _ } = &event.event
            && let Some(forks) = &self.forks
            && let Some(inputs) =
                self.chain.pruning_inputs(hash, forks, &self.bytes, &self.watchers.included)?
        {
            let validation = validate_route(forks.validator(), inputs).boxed();
            self.pruning = Some(Pruning { event, validation, timer });
            Ok(())
        } else {
            self.maintain(event, &[], &[], timer)
        }
    }

    fn maintain(
        &mut self,
        maintenance: Maintenance,
        provided: &[Arc<Valid>],
        restored: &[Arc<Valid>],
        _timer: Option<HistogramTimer>,
    ) -> Result<(), WorkerError> {
        let Maintenance { event, done } = maintenance;
        let announced = match event {
            ChainEvent::NewBestBlock { hash, tree_route: _ } => {
                self.best(&hash, provided, restored)?
            }
            ChainEvent::Finalized { hash, tree_route: _ } => self.finalized(&hash)?,
        };
        self.rest_with_former(&announced);
        // reason: a dropped receiver means the caller no longer waits for the answer.
        done.send(()).unwrap_or(());
        Ok(())
    }

    /// Publishes the pool after a change and announces the transactions that became ready. A
    /// pool without transactions, bans and waiting requests gives up its forks: it pins no block
    /// and follows no chain until the next submission starts it at the leaves of that time. It
    /// keeps them while a reorg is checked, whose transactions return to them.
    fn rest(&mut self, announced: &[H256], former: Option<FormerReady>) {
        let Some(forks) = &self.forks else { return };
        let unasked = self.waiting.iter().all(|(_, reply)| reply.is_closed());
        if forks.idle() && unasked && self.pruning.is_none() {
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
    fn best(
        &mut self,
        hash: &H256,
        provided: &[Arc<Valid>],
        restored: &[Arc<Valid>],
    ) -> Result<Vec<H256>, WorkerError> {
        let Self {
            chain,
            commands: _,
            authors: _,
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
            return Ok(Vec::new());
        };
        if forks.best().hash == *hash {
            return Ok(Vec::new());
        }
        let at = match chain.at(hash) {
            Ok(at) => at,
            Err(error) if is_obsolete_block(&error) => return Ok(Vec::new()),
            Err(error) if is_pool_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?hash, %error, "Fork advance deferred on memory budget");
                return Ok(Vec::new());
            }
            Err(error) => {
                return Err(WorkerError::PinBlock { hash: *hash, source: Box::new(error) });
            }
        };
        let floor = at.block().number.saturating_sub(FINALITY_TIMEOUT);
        forks.forget(floor.max(chain.client.info().finalized_number));
        let Some(enactment) = watchers.reroute(&chain.client, forks, hash, restored)? else {
            return Ok(Vec::new());
        };
        let retained = chain.leaves()?;
        let included: Vec<H256> =
            watchers.included.iter().map(|record| record.transaction).collect();
        #[expect(clippy::disallowed_methods, reason = "the transaction pool owns ban time")]
        let now = Instant::now();
        forks.clear_timeouts(now);
        let advanced = forks.advance(&at, &included, provided, &retained, &enactment);
        let changed = match advanced {
            Ok(changed) => changed,
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?hash, %error, "Fork advance deferred on memory budget");
                return Ok(Vec::new());
            }
            Err(error) => return Err(WorkerError::Advance(Box::new(error))),
        };
        let announced = entered(&changed);
        watchers.settle(changed);
        remove_stalled(forks, watchers, forks.best().number, hash)?;
        background.start(forks, &watchers.included, metrics.as_ref())?;
        answer(waiting, &forks.ready());
        Ok(announced)
    }

    /// Whether the pool's best block is `hash` or descends from it.
    fn follows(&self, hash: &H256) -> bool {
        let Some(forks) = &self.forks else { return false };
        sp_blockchain::tree_route(&*self.chain.client, *hash, forks.best().hash)
            .is_ok_and(|route| route.retracted().is_empty())
    }

    /// Reports the transactions included up to the finalized block `hash` finalized and
    /// removes them, then retires the forks that are no longer leaves.
    fn finalized(&mut self, hash: &H256) -> Result<Vec<H256>, WorkerError> {
        let mut announced = Vec::new();
        let number = match self.chain.client.number(*hash) {
            Ok(Some(number)) => number,
            Ok(None) => return Ok(announced),
            Err(error) if is_unknown_block(&error) => return Ok(announced),
            Err(error) => {
                return Err(WorkerError::ReadNumber { hash: *hash, source: Box::new(error) });
            }
        };
        let Some(active) = &mut self.forks else { return Ok(announced) };
        if active.is_empty() {
            active.forget(number);
            return Ok(announced);
        }
        if !self.follows(hash) {
            // reason: finality can be reported before the best block it is on.
            announced = self.best(hash, &[], &[])?;
            if !self.follows(hash) {
                return Ok(announced);
            }
        }
        let Self {
            chain,
            commands: _,
            authors: _,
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
            return Ok(announced);
        };
        // reason: following a finality event ahead of import may have just archived the former view.
        forks.forget(number);
        remove_finalized(forks, watchers, metrics.as_ref(), number, hash)?;
        forks.retire(&chain.leaves()?);
        if !forks.is_empty() {
            mempool.blocks.push_back(HashAndNumber { number, hash: *hash });
        }
        Ok(announced)
    }

    fn ready(&mut self, at: &H256, reply: ReadyReply) -> Result<(), WorkerError> {
        let started_forks = started(&mut self.forks, &self.chain);
        let forks = match started_forks {
            Ok(forks) => forks,
            Err(error) if is_obsolete_block(&error) => return Ok(()),
            Err(error) if is_pool_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?at, %error, "Ready wait deferred on memory budget");
                return Ok(());
            }
            Err(error) => return Err(WorkerError::Prepare(Box::new(error))),
        };
        let current = forks.ready_at(at);
        match current {
            Ok(Some(ready)) => {
                // reason: a dropped receiver means the caller no longer waits for the answer.
                reply.send(Ok(ready)).unwrap_or(());
            }
            Ok(None) => {
                self.waiting.retain(|(_, waiter)| !waiter.is_closed());
                if self.waiting.len() >= WAITING {
                    // reason: a dropped receiver means the caller no longer waits for the refusal.
                    reply
                        .send(Err(ReadyWaitError::TooManyWaiters { limit: WAITING }))
                        .unwrap_or(());
                } else {
                    self.waiting.push((*at, reply));
                }
            }
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?at, %error, "Ready view deferred on memory budget");
            }
            Err(error) => return Err(WorkerError::ReadyAt(Box::new(error))),
        }
        Ok(())
    }

    /// Answers with the ready transactions at `at` from what the pool holds now, as the SDK
    /// answers an author that cannot wait: those of the fork there, or else those the nearest
    /// fork before `at` leaves after the blocks between them, or else the best fork's.
    fn light(
        &mut self,
        at: &H256,
        reply: oneshot::Sender<Arc<forks::Ready>>,
    ) -> Result<(), WorkerError> {
        let started_forks = started(&mut self.forks, &self.chain);
        let forks = match started_forks {
            Ok(forks) => forks,
            Err(error) if is_obsolete_block(&error) => return Ok(()),
            Err(error) if is_pool_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", ?at, %error, "Ready view deferred on memory budget");
                return Ok(());
            }
            Err(error) => return Err(WorkerError::Prepare(Box::new(error))),
        };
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
        Ok(())
    }

    fn report(&mut self, report: Report) -> Result<Vec<Arc<Valid>>, WorkerError> {
        let Report { at, momentary, invalid } = report;
        let Some(forks) = &mut self.forks else { return Ok(Vec::new()) };
        if let Some(block) = at
            && !momentary.is_empty()
        {
            match forks.unqueue(&block, &momentary) {
                Ok(()) => {}
                Err(error) if is_memory_refusal(&error) => {
                    tracing::warn!(target: "txpool", ?block, %error, "Unqueue deferred on memory budget");
                }
                Err(error) => return Err(WorkerError::Unqueue(Box::new(error))),
            }
        }
        let removed = match forks.banish(&invalid) {
            Ok(removed) => removed,
            Err(error) if is_memory_refusal(&error) => {
                tracing::warn!(target: "txpool", %error, "Banish deferred on memory budget");
                return Ok(Vec::new());
            }
            Err(error) => return Err(WorkerError::Banish(Box::new(error))),
        };
        for hash in &invalid {
            self.watchers.end(hash, TransactionStatus::Invalid);
        }
        if let (Some(metrics), Ok(count)) = (&self.metrics, u64::try_from(removed.len())) {
            metrics.invalid.inc_by(count);
        }
        self.rest_with_former(&[]);
        Ok(removed)
    }
}

fn remove_stalled(
    forks: &mut Forks,
    watchers: &mut Watchers,
    number: u32,
    hash: &H256,
) -> Result<(), WorkerError> {
    let stalled: Vec<H256> = watchers
        .included
        .iter()
        .filter(|record| number.saturating_sub(record.number) > FINALITY_TIMEOUT)
        .map(|record| record.transaction)
        .collect();
    if stalled.is_empty() {
        return Ok(());
    }
    match forks.remove(&stalled) {
        Ok(()) => {
            let _ = watchers.leave(|record| {
                if number.saturating_sub(record.number) > FINALITY_TIMEOUT {
                    Some(TransactionStatus::FinalityTimeout(record.block))
                } else {
                    None
                }
            });
            Ok(())
        }
        Err(error) if is_memory_refusal(&error) => {
            tracing::warn!(target: "txpool", ?hash, %error, "Stalled transaction removal deferred on memory budget");
            Ok(())
        }
        Err(error) => Err(WorkerError::RemoveStalled(Box::new(error))),
    }
}

fn remove_finalized(
    forks: &mut Forks,
    watchers: &mut Watchers,
    metrics: Option<&Metrics>,
    number: u32,
    hash: &H256,
) -> Result<(), WorkerError> {
    let finalized: Vec<H256> = watchers
        .included
        .iter()
        .filter(|record| record.number <= number)
        .map(|record| record.transaction)
        .collect();
    if finalized.is_empty() {
        return Ok(());
    }
    match forks.remove(&finalized) {
        Ok(()) => {
            let left = watchers.leave(|record| {
                if record.number <= number {
                    Some(TransactionStatus::Finalized((record.block, record.index)))
                } else {
                    None
                }
            });
            if let Some(metrics) = metrics {
                for _ in &left {
                    metrics.finalized.inc();
                }
            }
            Ok(())
        }
        Err(error) if is_memory_refusal(&error) => {
            tracing::warn!(target: "txpool", ?hash, %error, "Finalized transaction removal deferred on memory budget");
            Ok(())
        }
        Err(error) => Err(WorkerError::RemoveFinalized(Box::new(error))),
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
fn answer(waiting: &mut Vec<(H256, ReadyReply)>, ready: &Arc<forks::Ready>) {
    if waiting.is_empty() {
        return;
    }
    let mut kept = Vec::with_capacity(waiting.len());
    for (at, reply) in mem::take(waiting) {
        if at == ready.at() {
            // reason: a dropped receiver means the caller no longer waits for the answer.
            reply.send(Ok(Arc::clone(ready))).unwrap_or(());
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
