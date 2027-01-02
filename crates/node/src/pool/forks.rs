use core::{iter, mem, slice};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use sc_service::Role;
use sc_transaction_pool::{ChainApi, FullChainApi, PoolLimit};
use sc_transaction_pool_api::{InPoolTransaction as _, PoolStatus, TransactionStatus, error};
use shukuzo_core::block::Block;
use shukuzo_core::memory::{Budget, Charge};
use sp_blockchain::{HashAndNumber, TreeRoute};
use sp_core::H256;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError,
};

use crate::pool::bans::Bans;
use crate::pool::entries::{Entries, Entry};
use crate::pool::graph::{Changes, Graph, Updates};
use crate::pool::validation::{At, Completed, Queue, Valid, Validated, Validation};
use crate::pool::{Limits, Transaction};
use crate::service::Client;

pub(crate) type SdkError = <FullChainApi<Client, Block> as ChainApi>::Error;
pub(crate) type Status = TransactionStatus<H256, H256>;

/// The SDK's eligibility period between validations against finalized state.
const MEMPOOL_REVALIDATION_PERIOD: u64 = 10;
/// The SDK's maximum number of mempool entries checked at one finality event.
const MAX_MEMPOOL_REVALIDATIONS: usize = 1000;
/// The SDK's limit on candidates taken from the mempool when building a new view.
const MAX_MEMPOOL_IMPORTS: usize = 7000;
/// Bounded inactive views retained for `ready_at` lookups within the finality window.
const MAX_INACTIVE_VIEWS: usize =
    crate::cast::widen_u32_to_usize(crate::pool::worker::FINALITY_TIMEOUT);
/// Headroom for pruned block tag slices and route hashes during one maintenance pass.
const MAINTENANCE_TAG_BYTES: usize = 256 << 10;

/// Pre-reserved slice of the metadata budget used exclusively by pool maintenance.
struct Workspace {
    #[expect(
        dead_code,
        reason = "holds the maintenance reservation on the shared metadata budget"
    )]
    held: Charge,
    budget: Arc<Budget>,
    #[expect(dead_code, reason = "keeps the pre-allocated inactive view ring charged")]
    inactive: Charge,
    others: Charge,
}

fn maintenance_bytes(ready_count: usize, future_count: usize) -> usize {
    let total = ready_count + future_count;
    let statuses =
        3 * (total + 1) * size_of::<(H256, Status)>() + 2 * total * size_of::<Arc<Valid>>();
    let stale = total * (size_of::<StaleTransaction>() + size_of::<(H256, Completed)>())
        + 5 * (total + 1) * size_of::<H256>()
        + (total + 1) * size_of::<usize>();
    let views = MAX_INACTIVE_VIEWS
        * (size_of::<InactiveFork>()
            + size_of::<Fork>()
            + size_of::<Arc<Ready>>()
            + size_of::<H256>());
    statuses + stale + views + MAINTENANCE_TAG_BYTES
}

struct Fork {
    at: Arc<At>,
    graph: Graph,
    bans: Bans,
}

const _: () = assert!(
    size_of::<Fork>() == size_of::<Arc<At>>() + size_of::<Graph>() + size_of::<Bans>(),
    "a fork holds its block, graph and bans"
);

/// A former best fork that answers `ready_at` until finality passes it. It admits no
/// transaction, so it keeps no bans.
struct InactiveFork {
    at: Arc<At>,
    graph: Graph,
    /// Its publication until an invalidity report changes it.
    ready: Option<Arc<Ready>>,
}

const _: () = assert!(
    size_of::<InactiveFork>()
        == size_of::<Arc<At>>() + size_of::<Graph>() + size_of::<Option<Arc<Ready>>>(),
    "an inactive fork holds its block, graph and optional publication"
);

pub(crate) struct Ready {
    /// The block of the transactions, whose state stays while a reader holds them.
    at: Arc<At>,
    transactions: crate::pool::graph::ready::Ready,
    // plainstyle-allow(underscore-item): the charge is held for the value's lifetime and read only by tests; a role name needs a dead_code expectation the test target leaves unfulfilled.
    _charge: Charge,
}

impl Ready {
    pub(crate) fn at(&self) -> H256 {
        self.at.block().hash
    }
    pub(crate) fn transactions(&self) -> impl ExactSizeIterator<Item = &Arc<Valid>> {
        self.transactions.transactions()
    }
    pub(crate) fn at_position(&self, position: usize) -> Option<(&Arc<Valid>, u64)> {
        self.transactions.at(position)
    }
    pub(crate) fn find(&self, hash: &H256) -> Option<(&Arc<Valid>, u64)> {
        self.transactions.find(hash)
    }
    pub(crate) fn status(&self) -> &PoolStatus {
        self.transactions.status()
    }
}

/// Inactive publications available without waiting for the pool worker.
pub(crate) struct FormerReady {
    #[expect(
        clippy::disallowed_types,
        reason = "a dropped view gives its memory back while it is still published"
    )]
    views: Vec<std::sync::Weak<Ready>>,
    #[expect(dead_code, reason = "keeps the inactive ready views charged for their lifetime")]
    charge: Option<Charge>,
}

impl FormerReady {
    pub(crate) const EMPTY: Self = Self { views: Vec::new(), charge: None };

    pub(crate) fn at(&self, block: &H256) -> Option<Arc<Ready>> {
        self.views
            .iter()
            .filter_map(|ready| ready.upgrade().filter(|ready| ready.at() == *block))
            .next()
    }
}

struct NewView {
    fork: Fork,
    statuses: Vec<(H256, Status)>,
    ready: Ready,
    status_charge: Option<Charge>,
}

pub(crate) struct Submitted {
    pub result: Result<H256, SdkError>,
    /// Whether the pool took the transaction before its forks judged it.
    pub held: bool,
    pub changes: Vec<(H256, Updates)>,
    /// The transactions that left the pool, each with its last status.
    pub removed: Vec<(H256, Status)>,
    pub charge: Charge,
}

/// What maintenance changed: the statuses at the best fork, and the transactions that left the pool.
pub(crate) struct Changed {
    pub statuses: Vec<(H256, Status)>,
    pub removed: Vec<(H256, Status)>,
}

pub(crate) struct Enactment<'route> {
    pub parent: H256,
    pub reorg: bool,
    pub restored: &'route [Arc<Valid>],
}

pub(crate) struct Forks {
    best: Fork,
    others: Vec<Fork>,
    inactive: VecDeque<InactiveFork>,
    queue: Arc<Queue>,
    entries: Entries,
    ready: Arc<Ready>,
    role: Role,
    #[expect(dead_code, reason = "keeps the fork container charged for its lifetime")]
    charge: Charge,
    workspace: Workspace,
}

#[derive(Clone, Copy)]
pub(crate) enum Submission {
    Checked(TransactionSource),
    Local,
}

impl Submission {
    pub(crate) fn checks_bans(self) -> bool {
        match self {
            Self::Checked(_) => true,
            Self::Local => false,
        }
    }

    fn source(self) -> TransactionSource {
        match self {
            Self::Checked(source) => source,
            Self::Local => TransactionSource::Local,
        }
    }
}

#[derive(Clone, Copy)]
enum Room {
    Free,
    Full,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Precedence {
    Alternative,
    Best,
    Unjudged,
    Operational,
}

impl Precedence {
    fn for_fork(index: usize) -> Self {
        if index == 0 { Self::Best } else { Self::Alternative }
    }
}

struct Pass {
    failure: Option<(Precedence, SdkError)>,
    admitted_priority: Option<u64>,
    evicted: Vec<H256>,
    hashes: Vec<H256>,
    changes: Vec<(H256, Updates)>,
    removed: Vec<(H256, Status)>,
    charge: Charge,
}

impl Forks {
    pub(crate) fn try_new(
        best: Arc<At>,
        others: &[Arc<At>],
        limits: &Limits,
        queue: Queue,
        role: Role,
        hasher: shukuzo_store::SeedableRandomState,
    ) -> Result<Self, crate::pool::PoolError> {
        let Limits { ready, future, ban_time } = limits;
        let budget = Arc::clone(queue.budget());
        let Some(count) = ready.count.checked_add(future.count) else {
            return Err(crate::pool::PoolError::LimitOverflow);
        };
        let Some(total_bytes) = ready.total_bytes.checked_add(future.total_bytes) else {
            return Err(crate::pool::PoolError::LimitOverflow);
        };
        let limit = PoolLimit { count, total_bytes };
        let expected = limit.count;
        let entries = Entries::try_new(limit, Arc::clone(&budget), hasher)?;
        let charge = budget.charge(size_of::<Self>() + others.len() * size_of::<Fork>())?;
        let maintenance = maintenance_bytes(ready.count, future.count);
        let held = budget.charge(maintenance)?;
        let workspace_budget =
            Arc::new(Budget::try_new(maintenance).map_err(shukuzo_store::StoreError::from)?);
        let inactive_charge = workspace_budget
            .charge(MAX_INACTIVE_VIEWS * size_of::<InactiveFork>())
            .map_err(shukuzo_store::StoreError::from)?;
        let others_charge = workspace_budget.charge(0).map_err(shukuzo_store::StoreError::from)?;
        let workspace = Workspace {
            held,
            budget: workspace_budget,
            inactive: inactive_charge,
            others: others_charge,
        };
        let graph = Graph::try_new(ready.clone(), future.clone(), Arc::clone(&budget), hasher)?;
        let mut best = Fork {
            at: best,
            graph,
            bans: Bans::try_new(expected, *ban_time, Arc::clone(&budget), hasher)?,
        };
        let mut forks = Vec::with_capacity(others.len());
        for at in others {
            forks.push(Fork {
                at: Arc::clone(at),
                graph: Graph::try_new(ready.clone(), future.clone(), Arc::clone(&budget), hasher)?,
                bans: Bans::try_new(expected, *ban_time, Arc::clone(&budget), hasher)?,
            });
        }
        let published_charge = budget.charge(size_of::<Ready>() + 2 * size_of::<usize>())?;
        let published = Ready {
            at: Arc::clone(&best.at),
            transactions: best
                .graph
                .ready()
                .map_err(|error| crate::pool::PoolError::PublishReady(Box::new(error)))?,
            _charge: published_charge,
        };
        Ok(Self {
            best,
            others: forks,
            inactive: VecDeque::with_capacity(MAX_INACTIVE_VIEWS),
            queue: Arc::new(queue),
            entries,
            ready: Arc::new(published),
            role,
            charge,
            workspace,
        })
    }

    pub(crate) fn ready(&self) -> Arc<Ready> {
        Arc::clone(&self.ready)
    }

    pub(crate) fn former_ready(&self) -> FormerReady {
        let cached = self.inactive.iter().filter_map(|fork| fork.ready.as_ref());
        let count = cached.clone().count();
        if count == 0 {
            return FormerReady::EMPTY;
        }
        let Ok(charge) = self.workspace().charge(count * size_of::<Arc<Ready>>()) else {
            return FormerReady::EMPTY;
        };
        let mut views = Vec::with_capacity(count);
        views.extend(cached.map(Arc::downgrade));
        FormerReady { views, charge: Some(charge) }
    }

    pub(crate) fn budget(&self) -> &Arc<Budget> {
        self.queue.budget()
    }

    pub(crate) fn workspace(&self) -> &Arc<Budget> {
        &self.workspace.budget
    }

    pub(crate) fn validator(&self) -> Arc<Queue> {
        Arc::clone(&self.queue)
    }

    pub(crate) fn captured(&self, hash: &H256) -> bool {
        self.active(hash).is_some()
    }

    /// The SDK clones the first active view when walking back from the enacted tip.
    pub(crate) fn parent(&self, route: &TreeRoute<Block>) -> H256 {
        let best = self.best.at.block().hash;
        if self.others.is_empty() {
            return best;
        }
        let enacted = route.enacted().iter().rev().chain(iter::once(route.common_block()));
        let active =
            enacted.chain(route.retracted().iter().rev()).find(|block| self.captured(&block.hash));
        match active {
            Some(block) => block.hash,
            None => best,
        }
    }

    pub(crate) fn needs_pruning(&self, at: &H256) -> bool {
        self.active(at).is_some_and(|fork| !fork.graph.status().is_empty())
    }

    pub(crate) fn placed_at(&self, at: &H256, transaction: &H256) -> bool {
        if self.best.at.block().hash == *at {
            return self.placed(transaction);
        }
        self.active(at).is_some_and(|fork| fork.graph.contains(transaction))
    }

    /// Canonical transactions eligible for admission to the cloned view.
    pub(crate) fn missing_at<F: Fn(&H256) -> bool>(
        &self,
        at: &H256,
        excluded: F,
    ) -> Result<Stale, error::Error> {
        let origin = self.active(at).unwrap_or(&self.best);
        let missing = self.unplaced(origin).filter(|entry| !excluded(&entry.transaction.hash));
        let selected = missing.take(MAX_MEMPOOL_IMPORTS);
        let count = selected.clone().count();
        let budget = self.workspace();
        let Ok(charge) = budget.charge(count * size_of::<StaleTransaction>()) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let mut transactions = Vec::with_capacity(count);
        transactions.extend(selected.map(|entry| StaleTransaction {
            transaction: Arc::clone(&entry.transaction),
            source: entry.source,
        }));
        Ok(Stale { transactions, charge })
    }

    pub(crate) fn best(&self) -> HashAndNumber<Block> {
        self.best.at.block()
    }

    pub(crate) fn contains(&self, hash: &H256) -> bool {
        self.entries.contains(hash)
    }

    pub(crate) fn transaction(&self, hash: &H256) -> Option<(Arc<Transaction>, TransactionSource)> {
        let entry = self.entries.entry(hash)?;
        Some((Arc::clone(&entry.transaction), entry.source))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.len() == 0
            && self.ready.status().is_empty()
            && self.others.iter().all(|fork| fork.graph.status().is_empty())
    }

    /// Whether the pool holds no transaction and no ban, so that nothing depends on its forks.
    pub(crate) fn idle(&self) -> bool {
        self.is_empty()
            && self.inactive.is_empty()
            && iter::once(&self.best).chain(&self.others).all(|fork| fork.bans.is_empty())
    }

    pub(crate) fn future(&self) -> impl Iterator<Item = &Arc<Valid>> {
        self.best.graph.future()
    }
    /// The blocks of the forks, the best one first.
    pub(crate) fn blocks(&self) -> impl Iterator<Item = H256> {
        iter::once(&self.best)
            .chain(&self.others)
            .map(|fork| &fork.at)
            .chain(self.inactive.iter().map(|fork| &fork.at))
            .map(|at| at.block().hash)
    }
    /// The ready transactions a fork at `at` would start with after the fork at `parent`, of
    /// whose transactions the blocks between them hold `included`. No transaction is validated
    /// and no fork is captured, as the SDK answers for a block its pool has not reached.
    pub(crate) fn light(
        &self,
        at: Arc<At>,
        parent: &H256,
        included: &[H256],
    ) -> Result<Option<Ready>, error::Error> {
        let captured = iter::once(&self.best)
            .chain(&self.others)
            .map(|fork| (&fork.at, &fork.graph))
            .chain(self.inactive.iter().map(|fork| (&fork.at, &fork.graph)))
            .find(|(fork, _)| fork.block().hash == *parent);
        let Some((_, former)) = captured else { return Ok(None) };
        let charge = published_charge(self.queue.budget())?;
        let enactment = Enactment { parent: *parent, reorg: false, restored: &[] };
        let (mut graph, _) = self.descend(former, included, &[], &enactment)?;
        Ok(Some(Ready { at, transactions: graph.ready()?, _charge: charge }))
    }
    /// Names missing mempool transactions first, then the current view's ready iterator in
    /// the order the SDK revalidates it.
    pub(crate) fn stale(&self, included: &[H256]) -> Result<Stale, error::Error> {
        let status = self.best.graph.status();
        let count = self.entries.len() + status.ready;
        let bytes = count * (size_of::<StaleTransaction>() + size_of::<(H256, Completed)>());
        let Ok(charge) = self.workspace().charge(bytes) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let mut transactions = Vec::with_capacity(count);
        for entry in self.unplaced(&self.best) {
            if !included.contains(&entry.transaction.hash) {
                transactions.push(StaleTransaction {
                    transaction: Arc::clone(&entry.transaction),
                    source: entry.source,
                });
            }
        }
        for fact in self.ready.transactions() {
            transactions.push(StaleTransaction {
                transaction: Arc::clone(fact.transaction()),
                source: fact.source(),
            });
        }
        // reason: the worker takes the transactions from the end.
        transactions.reverse();
        Ok(Stale { transactions, charge })
    }

    pub(crate) fn finalized_candidates(&self, number: u32) -> Result<Stale, error::Error> {
        let eligible = self
            .entries
            .iter()
            .filter(|entry| entry.validated_at + MEMPOOL_REVALIDATION_PERIOD < u64::from(number));
        let count = eligible.clone().count();
        let selected = count.min(MAX_MEMPOOL_REVALIDATIONS);
        let budget = self.workspace();
        let Ok(_sorting_guard) = budget.charge(count * size_of::<&Entry>()) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let Ok(charge) = budget.charge(selected * size_of::<StaleTransaction>()) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let mut by_age = Vec::with_capacity(count);
        by_age.extend(eligible);
        by_age.sort_unstable_by_key(|entry| (entry.validated_at, entry.admission));
        let mut transactions = Vec::with_capacity(selected);
        for entry in by_age.into_iter().take(selected) {
            transactions.push(StaleTransaction {
                transaction: Arc::clone(&entry.transaction),
                source: entry.source,
            });
        }
        Ok(Stale { transactions, charge })
    }

    /// Starts the validation of `transaction` in the best block's state if a job permit is free.
    pub(crate) fn try_validate(
        &self,
        transaction: &Arc<Transaction>,
        source: TransactionSource,
    ) -> Result<Arc<Validation>, error::Error> {
        self.queue.try_validate(transaction, source, Arc::clone(&self.best.at))
    }

    /// Whether the best fork holds the transaction.
    pub(crate) fn placed(&self, hash: &H256) -> bool {
        self.best.graph.contains(hash)
    }

    pub(crate) async fn submit(
        &mut self,
        transaction: Arc<Transaction>,
        submission: Submission,
    ) -> Result<Submitted, error::Error> {
        let source = submission.source();
        let budget = Arc::clone(self.queue.budget());
        let hash = transaction.hash;
        if self.entries.contains(&hash) {
            return self.duplicate(&hash);
        }
        self.free_half();
        let contexts = self.others.len() + 1;
        let bytes = transaction.encoded_len();
        let room = if self.entries.full(bytes) { Room::Full } else { Room::Free };
        let affected = self.admission_changes(bytes, room);
        let Ok(reserved) = budget.charge(
            2 * contexts * size_of::<(H256, Updates)>()
                + affected * (2 * size_of::<H256>() + size_of::<(H256, Status)>()),
        ) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let published = Ready {
            at: Arc::clone(&self.best.at),
            transactions: self.best.graph.submission_ready()?,
            _charge: published_charge(&budget)?,
        };
        #[expect(clippy::disallowed_methods, reason = "the transaction pool owns admission time")]
        let now = Instant::now();
        let mut entry = Entry::try_new(Arc::clone(&transaction), source, now, contexts, &budget)?;
        let preflight = if matches!(room, Room::Full) {
            let Some(validated) = self.preflight(&transaction, submission, &mut entry).await?
            else {
                return Ok(refused_submission(error::Error::ImmediatelyDropped, reserved));
            };
            Some(validated)
        } else {
            None
        };
        let displaced = match self.entries.displaced(&entry) {
            Ok(displaced) => displaced,
            Err(error) => return Ok(refused_submission(error, reserved)),
        };
        let answers = self.judge(&mut entry, submission, preflight).await;
        let mut pass = Pass::new(contexts, affected, reserved);
        let displaced = self.apply(&mut pass, displaced, answers, submission)?;
        let concluded = self.conclude(pass, entry, &displaced);
        if !concluded.changes.is_empty() {
            self.publish_submission(&concluded, published);
        }
        Ok(concluded)
    }

    pub(crate) fn select(&mut self, hash: &H256) -> Result<bool, error::Error> {
        if self.best.at.block().hash == *hash {
            return Ok(true);
        }
        let Some(selected) = self.others.iter_mut().find(|fork| fork.at.block().hash == *hash)
        else {
            return Ok(false);
        };
        let ready = publication(self.queue.budget(), &selected.at, &mut selected.graph)?;
        mem::swap(&mut self.best, selected);
        self.ready = Arc::new(ready);
        Ok(true)
    }

    pub(crate) fn clear_timeouts(&mut self, now: Instant) {
        for fork in iter::once(&mut self.best).chain(&mut self.others) {
            fork.bans.clear_timeouts(now);
        }
    }
    pub(crate) fn retire(&mut self, retained: &[H256]) {
        let before = self.others.len();
        self.others.retain(|fork| retained.contains(&fork.at.block().hash));
        let dropped = before - self.others.len();
        if dropped > 0 {
            let released = (dropped * (size_of::<Fork>() + size_of::<H256>()))
                .min(self.workspace.others.bytes());
            self.workspace.others.shrink(released);
        }
        let best = self.best.at.block().hash;
        let others = &self.others;
        self.entries
            .retire(|at| *at == best || others.iter().any(|fork| fork.at.block().hash == *at));
    }
    /// Retires views below finality or past the finality-stall window.
    pub(crate) fn forget(&mut self, floor: u32) {
        self.inactive.retain(|fork| fork.at.block().number >= floor);
    }
    pub(crate) fn note_submission(&mut self, hash: &H256, number: u32) {
        if let Some(entry) = self.entries.entry_mut(hash) {
            entry.validated_at = u64::from(number);
        }
    }
    /// The ready transactions of the fork at `hash`, when one is captured there.
    pub(crate) fn ready_at(&mut self, hash: &H256) -> Result<Option<Arc<Ready>>, error::Error> {
        if self.best.at.block().hash == *hash {
            return Ok(Some(self.ready()));
        }
        let active = self.others.iter_mut().find(|fork| fork.at.block().hash == *hash);
        if let Some(fork) = active {
            let ready = publication(self.queue.budget(), &fork.at, &mut fork.graph)?;
            return Ok(Some(Arc::new(ready)));
        }
        let inactive = self.inactive.iter_mut().find(|fork| fork.at.block().hash == *hash);
        let Some(fork) = inactive else { return Ok(None) };
        if let Some(ready) = &fork.ready {
            return Ok(Some(Arc::clone(ready)));
        }
        let ready = Arc::new(publication(self.queue.budget(), &fork.at, &mut fork.graph)?);
        fork.ready = Some(Arc::clone(&ready));
        Ok(Some(ready))
    }
    /// Makes the fork at `at` the best fork. A fork already captured there is selected; otherwise
    /// the best fork's transactions enter a new fork there with the validity they have: those
    /// `included` names and those their tags make stale leave it, and the future transactions
    /// those tags complete are promoted, as the SDK prunes a view by the tags of a block. No
    /// transaction is validated here. The former best fork remains active while `retained`
    /// names its block; otherwise it remains available to `ready_at` as an inactive view.
    pub(crate) fn advance(
        &mut self,
        at: &Arc<At>,
        included: &[H256],
        provided: &[Arc<Valid>],
        retained: &[H256],
        enactment: &Enactment<'_>,
    ) -> Result<Changed, error::Error> {
        let mut removed = Vec::with_capacity(self.entries.len());
        let statuses = if self.select(&at.block().hash)? {
            Vec::new()
        } else {
            self.enter(at, included, provided, retained, enactment)?
        };
        self.retire(retained);
        for (candidate, status) in &statuses {
            let left_fork =
                matches!(status, TransactionStatus::Dropped | TransactionStatus::Invalid);
            if left_fork && self.unadmitted(candidate) {
                let _ = self.entries.remove_one(candidate);
                removed.push((*candidate, left(&statuses, candidate)));
            }
        }
        Ok(Changed { statuses, removed })
    }
    /// Takes `hashes` and the transactions that need them out of the fork at `at` alone, as the
    /// SDK does with transactions a block's author found stale or future there. They stay in the
    /// pool for `stale` to name at the next best block.
    pub(crate) fn unqueue(&mut self, at: &H256, hashes: &[H256]) -> Result<(), error::Error> {
        if self.best.at.block().hash != *at {
            let active = self.others.iter_mut().find(|fork| fork.at.block().hash == *at);
            if let Some(fork) = active {
                fork.graph.remove_roots(hashes);
                return Ok(());
            }
            let inactive = self.inactive.iter_mut().find(|fork| fork.at.block().hash == *at);
            if let Some(fork) = inactive {
                fork.graph.remove_roots(hashes);
                fork.ready = None;
            }
            return Ok(());
        }
        let mut published = self.prepare_best_publication()?;
        self.best.graph.remove_roots(hashes);
        self.best.graph.fill_ready(&mut published.transactions);
        self.ready = Arc::new(published);
        Ok(())
    }
    /// Takes the validity the runtime gave, in the best block's state, a transaction of the
    /// pool that the best fork does not hold, as the SDK submits its pool's transactions to a
    /// new view. A valid one enters the fork. A refused one, and one the runtime could not
    /// judge, is banned there and leaves the pool as invalid where no other fork holds it; one
    /// refused as future stays for a later block, as the SDK keeps it.
    pub(crate) fn place(
        &mut self,
        transaction: &Arc<Transaction>,
        completed: &Validated,
    ) -> Result<Changed, error::Error> {
        let hash = transaction.hash;
        let mut changed = Changed { statuses: Vec::new(), removed: Vec::new() };
        let stale = completed.at() != self.best.at.block().hash;
        let placed_or_banned = self.placed(&hash) || self.best.bans.contains(&hash);
        if stale || !self.entries.contains(&hash) || placed_or_banned {
            return Ok(changed);
        }
        let status = self.best.graph.status();
        let count = status.ready + status.future;
        let Ok(_removed_guard) = self
            .workspace()
            .charge((count + 1) * (2 * size_of::<H256>() + size_of::<(H256, Status)>()))
        else {
            return Err(error::Error::ImmediatelyDropped);
        };
        changed.removed = Vec::with_capacity(count + 1);
        let mut doomed = Vec::with_capacity(count + 1);
        let mut evicted = Vec::with_capacity(count + 1);
        let mut updates = self.best.graph.updates(self.workspace())?;
        let mut published = self.prepare_best_publication()?;
        self.best.reserve_bans(transaction.encoded_len())?;
        let refused = match completed.result() {
            Ok(valid) => {
                let changes = self.best.graph.submit(
                    Arc::clone(valid),
                    Submission::Checked(valid.source()),
                    self.role,
                );
                self.record_admission(&hash, changes, &mut updates, &mut evicted, &mut doomed);
                false
            }
            Err(TransactionValidityError::Invalid(InvalidTransaction::Future)) => false,
            Err(TransactionValidityError::Invalid(_) | TransactionValidityError::Unknown(_)) => {
                // reason: the reservation above holds one record beyond the fork's transactions.
                ban(&mut self.best.bans, &[hash]).expect("the reserved ban of a refusal");
                doomed.push(hash);
                true
            }
        };
        if let Some(entry) = self.entries.entry_mut(&hash) {
            // reason: an answer the budget refuses to keep leaves the transaction undetermined
            // at this fork, which only delays its removal.
            entry.remember(completed.judgement()).unwrap_or(());
        }
        for candidate in doomed {
            if self.unadmitted(&candidate) {
                let _ = self.entries.remove_one(&candidate);
                let last = if refused {
                    TransactionStatus::Invalid
                } else {
                    left(&updates.statuses, &candidate)
                };
                changed.removed.push((candidate, last));
            }
        }
        changed.statuses = updates.statuses;
        self.best.graph.fill_ready(&mut published.transactions);
        self.ready = Arc::new(published);
        Ok(changed)
    }

    /// Takes the validities the runtime gave transactions of the best fork in its block's
    /// state, as the SDK ends a view's revalidation. The refused transactions, and those the
    /// runtime could not judge, are banned there and leave with the transactions that need
    /// them. Then each transaction with a valid answer leaves the queues with those that need
    /// it, in the order of `answers`, and all of them enter again in the order they left, each
    /// with its new validity or else the one it had. What the fork no longer holds leaves the
    /// pool where no other fork holds it.
    pub(crate) fn resubmit(
        &mut self,
        answers: &[(H256, Completed)],
    ) -> Result<Changed, error::Error> {
        let best = self.best.at.block().hash;
        let mut published = self.prepare_best_publication()?;
        let workspace = Arc::clone(self.workspace());
        if self.best.graph.renew_independent(&best, answers, &workspace) {
            self.entries.remember_answers(&best, answers);
            self.best.graph.fill_ready(&mut published.transactions);
            self.ready = Arc::new(published);
            return Ok(Changed { statuses: Vec::new(), removed: Vec::new() });
        }
        self.resubmit_subtrees(&best, answers, published)
    }

    /// Removes `hashes` from the pool and every fork. The transactions that need them leave the
    /// forks too and stay in the pool for `stale` to name, as the SDK keeps them in its mempool.
    pub(crate) fn remove(&mut self, hashes: &[H256]) -> Result<(), error::Error> {
        let mut published = self.prepare_best_publication()?;
        self.entries.remove(hashes);
        for fork in iter::once(&mut self.best).chain(&mut self.others) {
            fork.graph.remove_roots(hashes);
        }
        self.best.graph.fill_ready(&mut published.transactions);
        self.ready = Arc::new(published);
        Ok(())
    }

    /// Removes expired mempool roots and their view subtrees after finalized-state validation.
    pub(crate) fn finalize_mempool(
        &mut self,
        number: u32,
        answers: &[(H256, bool)],
    ) -> Result<Vec<H256>, error::Error> {
        let invalid =
            answers.iter().filter_map(|(hash, invalid)| if *invalid { Some(hash) } else { None });
        let roots = invalid.clone().count();
        if roots == 0 {
            self.entries.rechecked(number, answers);
            return Ok(Vec::new());
        }
        let graphs = iter::once(&self.best).chain(&self.others).map(|fork| &fork.graph);
        let mut largest = 0;
        for graph in graphs.chain(self.inactive.iter().map(|fork| &fork.graph)) {
            let status = graph.status();
            largest = largest.max(status.ready + status.future);
        }
        let count = self.entries.len();
        let bytes = size_of::<H256>() * (roots + count) + size_of::<Arc<Valid>>() * largest;
        let Ok(_guard) = self.workspace().charge(bytes) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let mut invalidated = Vec::with_capacity(roots + count);
        invalidated.extend(invalid.clone().copied());
        let mut left = Vec::with_capacity(largest);
        let mut published = self.prepare_best_publication()?;
        self.entries.rechecked(number, answers);
        self.entries.remove(&invalidated);
        let active = iter::once(&mut self.best).chain(&mut self.others);
        let inactive =
            self.inactive.iter_mut().map(|fork| (&mut fork.graph, Some(&mut fork.ready)));
        for (graph, ready) in active.map(|fork| (&mut fork.graph, None)).chain(inactive) {
            graph.remove_facts(invalid.clone(), &mut left);
            if left.is_empty() {
                continue;
            }
            if let Some(ready) = ready {
                *ready = None;
            }
            for fact in &left {
                let hash = fact.hash();
                if self.entries.remove_one(hash) {
                    invalidated.push(*hash);
                }
            }
            left.clear();
        }
        self.best.graph.fill_ready(&mut published.transactions);
        self.ready = Arc::new(published);
        Ok(invalidated)
    }

    /// Removes each reported root from every view. Its descendants leave the views and stay
    /// in the mempool unless they are independently removed as another reported root.
    pub(crate) fn banish(&mut self, hashes: &[H256]) -> Result<Vec<Arc<Valid>>, error::Error> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }
        let Ok(_banish_guard) =
            self.workspace().charge(hashes.len() * (size_of::<H256>() + size_of::<Arc<Valid>>()))
        else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let mut published = self.prepare_best_publication()?;
        for fork in iter::once(&mut self.best).chain(&mut self.others) {
            let present = hashes.iter().filter(|hash| fork.graph.contains(hash)).count();
            fork.bans.reserve(present)?;
        }
        let mut extracted = Vec::with_capacity(hashes.len());
        let mut removed = Vec::with_capacity(hashes.len());
        for hash in hashes {
            let mut root = None;
            for fork in iter::once(&mut self.best).chain(&mut self.others) {
                if let Some(found) = fork.graph.remove_root(hash) {
                    // reason: every reported root originally in this fork has a reserved slot.
                    ban(&mut fork.bans, slice::from_ref(hash)).expect("a reserved invalidity ban");
                    let _ = root.get_or_insert(found);
                }
            }
            for fork in &mut self.inactive {
                if let Some(found) = fork.graph.remove_root(hash) {
                    fork.ready = None;
                    let _ = root.get_or_insert(found);
                }
            }
            if let Some(transaction) = root {
                extracted.push(*hash);
                removed.push(transaction);
            }
        }
        self.entries.remove(&extracted);
        self.best.graph.fill_ready(&mut published.transactions);
        self.ready = Arc::new(published);
        Ok(removed)
    }

    /// The runtime's answer at every fork, the best one first.
    async fn judge(
        &mut self,
        entry: &mut Entry,
        submission: Submission,
        mut preflight: Option<Validated>,
    ) -> Vec<Result<Validated, Box<(Precedence, SdkError)>>> {
        let mut answers = Vec::with_capacity(self.others.len() + 1);
        for (index, fork) in iter::once(&mut self.best).chain(&mut self.others).enumerate() {
            let answer = match preflight.take() {
                Some(validated) => match fork.reserve_bans(entry.transaction.encoded_len()) {
                    Ok(()) => Ok(validated),
                    Err(error) => Err(Box::new((Precedence::Operational, SdkError::from(error)))),
                },
                None => fork.validate(&self.queue, index, &entry.transaction, submission).await,
            };
            if let Ok(completed) = &answer {
                // reason: try_new reserved one validity answer per fork.
                entry
                    .remember(completed.judgement())
                    .expect("one validity answer per captured fork");
            }
            answers.push(answer);
        }
        answers
    }

    /// Applies every fork's answer, removing `displaced` first only once a fork admits the new
    /// transaction, and names the transactions that left.
    fn apply(
        &mut self,
        pass: &mut Pass,
        displaced: Vec<H256>,
        answers: Vec<Result<Validated, Box<(Precedence, SdkError)>>>,
        submission: Submission,
    ) -> Result<Vec<H256>, error::Error> {
        let any_valid = answers.iter().any(|answer| valid_answer(answer).is_some());
        if displaced.is_empty() || !any_valid {
            self.import(pass, answers, None, submission);
            return Ok(Vec::new());
        }
        self.displace(pass, displaced, answers, submission)
    }

    /// Tries removing `displaced` and admitting the candidate on a copy of each fork's graph until
    /// one admits it, then commits the displacement and every fork's answer.
    fn displace(
        &mut self,
        pass: &mut Pass,
        displaced: Vec<H256>,
        mut answers: Vec<Result<Validated, Box<(Precedence, SdkError)>>>,
        submission: Submission,
    ) -> Result<Vec<H256>, error::Error> {
        let contexts = self.others.len() + 1;
        if pass.charge.grow(contexts * size_of::<Updates>()).is_err() {
            return Err(error::Error::ImmediatelyDropped);
        }
        let mut removals = Vec::with_capacity(contexts);
        for fork in iter::once(&mut self.best).chain(&mut self.others) {
            fork.bans.reserve(fork.graph.entries_and_candidate())?;
            removals.push(fork.graph.updates(self.queue.budget())?);
        }
        let mut trials = Vec::with_capacity(contexts);
        let mut banned = Vec::with_capacity(displaced.len());
        let mut admitted = None;
        let forks = iter::once(&self.best).chain(&self.others);
        // reason: answers and removals each hold one entry for every fork, in this order.
        for (index, ((fork, answer), removal)) in forks.zip(&answers).zip(&mut removals).enumerate()
        {
            let Some(valid) = valid_answer(answer) else {
                trials.push(None);
                continue;
            };
            let mut graph = fork.graph.duplicate()?;
            remove_displaced(&mut graph, &displaced, removal, &mut banned);
            match graph.submit(Arc::clone(valid), submission, self.role) {
                Ok(changes) => match changes.outcome {
                    Ok(()) => {
                        admitted = Some((index, graph, changes));
                        break;
                    }
                    Err(error) => {
                        removal.statuses.clear();
                        trials.push(Some((Precedence::for_fork(index), error, true)));
                    }
                },
                Err(error) => {
                    removal.statuses.clear();
                    let ban_candidate = matches!(error, error::Error::NoTagsProvided);
                    trials.push(Some((refusal_precedence(index, &error), error, ban_candidate)));
                }
            }
        }
        if let Some((admitter, graph, changes)) = admitted {
            self.commit_displaced(pass, &displaced, removals, admitter, graph, &banned);
            self.import(pass, answers, Some((admitter, changes)), submission);
            return Ok(displaced);
        }
        // reason: answers and trials each hold one entry for every fork, in this order.
        for ((fork, answer), refusal) in
            iter::once(&mut self.best).chain(&mut self.others).zip(&mut answers).zip(trials)
        {
            let Some((precedence, error, ban_candidate)) = refusal else { continue };
            if ban_candidate && let Ok(completed) = &*answer {
                // reason: judge reserved the candidate's ban.
                ban(&mut fork.bans, &[completed.hash()]).expect("a reserved refusal ban");
            }
            *answer = Err(Box::new((precedence, SdkError::from(error))));
        }
        self.import(pass, answers, None, submission);
        Ok(Vec::new())
    }

    fn commit_displaced(
        &mut self,
        pass: &mut Pass,
        displaced: &[H256],
        removals: Vec<Updates>,
        admitter: usize,
        trial: Graph,
        admitter_banned: &[H256],
    ) {
        for leaving in displaced {
            pass.removed.push((*leaving, TransactionStatus::Dropped));
        }
        let mut trial = Some(trial);
        let mut banned = Vec::with_capacity(displaced.len());
        let forks = iter::once(&mut self.best).chain(&mut self.others);
        // reason: removals holds one entry for each fork, in this order.
        for (index, (fork, mut removal)) in forks.zip(removals).enumerate() {
            if index == admitter {
                if !admitter_banned.is_empty() {
                    // reason: the replacement reserved every occupied entry and the candidate.
                    ban(&mut fork.bans, admitter_banned)
                        .expect("the replacement reserved its bans");
                }
                fork.graph = trial.take().expect("the admitting fork is visited once");
            } else {
                remove_displaced(&mut fork.graph, displaced, &mut removal, &mut banned);
                if !banned.is_empty() {
                    // reason: the replacement reserved every occupied entry and the candidate.
                    ban(&mut fork.bans, &banned).expect("the replacement reserved its bans");
                }
            }
            for (changed, status) in &removal.statuses {
                if matches!(status, TransactionStatus::Dropped | TransactionStatus::Invalid) {
                    refuse(&mut pass.hashes, changed);
                }
            }
            pass.changes.push((fork.at.block().hash, removal));
        }
    }

    /// Hands every fork's answer to its graph.
    fn import(
        &mut self,
        pass: &mut Pass,
        answers: Vec<Result<Validated, Box<(Precedence, SdkError)>>>,
        mut admitted: Option<(usize, Changes)>,
        submission: Submission,
    ) {
        let forks = iter::once(&mut self.best).chain(&mut self.others);
        // reason: judge answers once for each fork, in this order.
        for (index, (fork, answer)) in forks.zip(answers).enumerate() {
            match answer {
                Ok(completed) => {
                    if admitted.as_ref().is_some_and(|(at, _)| *at == index) {
                        let (_, changes) =
                            admitted.take().expect("the admitting fork is checked above");
                        let valid = completed.result().as_ref().expect("an admitted fork is valid");
                        pass.record(fork, index, valid, changes);
                    } else {
                        pass.import(fork, index, &completed, submission, self.role);
                    }
                }
                Err(refusal) => {
                    let (precedence, error) = *refusal;
                    choose(&mut pass.failure, precedence, error);
                }
            }
        }
    }

    fn duplicate(&self, hash: &H256) -> Result<Submitted, error::Error> {
        let Ok(charge) = self.queue.budget().charge(size_of::<H256>()) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        Ok(Submitted {
            result: Err(SdkError::from(error::Error::AlreadyImported(Box::new(*hash)))),
            held: false,
            changes: Vec::new(),
            removed: Vec::new(),
            charge,
        })
    }

    /// Bounds hashes affected across views and by a replacement in the canonical pool.
    fn admission_changes(&self, bytes: usize, room: Room) -> usize {
        let forks = iter::once(&self.best).chain(&self.others);
        if matches!(room, Room::Full) {
            return self.entries.len()
                + 1
                + forks.map(|fork| fork.graph.entries_and_candidate()).sum::<usize>();
        }
        forks.map(|fork| fork.affected(bytes)).sum()
    }

    fn publish_submission(&mut self, submitted: &Submitted, mut published: Ready) {
        let at = self.best.at.block().hash;
        let statuses = submitted.changes.iter().filter(|(block, _)| *block == at);
        let mut statuses = statuses.flat_map(|(_, updates)| &updates.statuses);
        let first = statuses.next();
        let second = statuses.next();
        let added_root = match (first, second, statuses.next()) {
            (Some((root, TransactionStatus::Ready)), None, None) => {
                self.best.graph.insert_ready_root(
                    &mut published.transactions,
                    &self.ready.transactions,
                    root,
                    None,
                )
            }
            (
                Some((root, TransactionStatus::Ready)),
                Some((removed, TransactionStatus::Dropped)),
                None,
            ) => self.best.graph.insert_ready_root(
                &mut published.transactions,
                &self.ready.transactions,
                root,
                Some(removed),
            ),
            _ => false,
        };
        if !added_root {
            self.best.graph.fill_ready(&mut published.transactions);
        }
        self.ready = Arc::new(published);
    }

    async fn preflight(
        &self,
        transaction: &Arc<Transaction>,
        submission: Submission,
        entry: &mut Entry,
    ) -> Result<Option<Validated>, error::Error> {
        if submission.checks_bans() && self.best.bans.contains(&transaction.hash) {
            return Ok(None);
        }
        // reason: SDK global replacement obtains priority at best before mutating any view;
        // failed validation and missing tags are refused as pool capacity here.
        let Ok(validation) =
            self.queue.validate(transaction, submission.source(), Arc::clone(&self.best.at)).await
        else {
            return Ok(None);
        };
        let Ok(completed) = Validation::wait(validation).await else { return Ok(None) };
        let Ok(completed) = completed.validated() else { return Ok(None) };
        match completed.result() {
            Ok(valid) => {
                if submission.checks_bans() && valid.provides().is_empty() {
                    return Ok(None);
                }
                entry.priority = Some(*valid.priority());
            }
            Err(TransactionValidityError::Invalid(error)) => {
                return match submission {
                    Submission::Checked(_) => Ok(None),
                    Submission::Local => Err(error::Error::InvalidTransaction(*error)),
                };
            }
            Err(TransactionValidityError::Unknown(error)) => {
                return match submission {
                    Submission::Checked(_) => Ok(None),
                    Submission::Local => Err(error::Error::UnknownTransaction(*error)),
                };
            }
        }
        Ok(Some(completed))
    }

    fn conclude(&mut self, pass: Pass, mut entry: Entry, displaced: &[H256]) -> Submitted {
        let hash = entry.transaction.hash;
        let Pass { failure, admitted_priority, evicted: _, hashes, changes, mut removed, charge } =
            pass;
        let result = if let Some(priority) = admitted_priority {
            entry.priority = Some(priority);
            self.entries.insert(entry, displaced);
            Ok(hash)
        } else {
            // reason: best exists and every unsuccessful branch records its refusal.
            Err(failure.expect("at least one captured refusal").1)
        };
        for candidate in hashes {
            if candidate != hash && !self.undetermined(&candidate) && self.unadmitted(&candidate) {
                let _ = self.entries.remove_one(&candidate);
                removed.push((candidate, last(&changes, &candidate)));
            }
        }
        Submitted { result, held: true, changes, removed, charge }
    }

    /// Whether a fork has still to judge the transaction: the runtime could not say there, or
    /// the fork neither bans the transaction nor has an answer for it.
    fn undetermined(&mut self, hash: &H256) -> bool {
        let Some(entry) = self.entries.entry_mut(hash) else { return false };
        entry.uncertain()
            || iter::once(&self.best).chain(&self.others).any(|fork| unjudged(entry, fork, hash))
    }

    fn unadmitted(&self, hash: &H256) -> bool {
        self.entries.contains(hash)
            && !iter::once(&self.best).chain(&self.others).any(|fork| fork.graph.contains(hash))
            && !self.inactive.iter().any(|fork| fork.graph.contains(hash))
    }

    fn active(&self, hash: &H256) -> Option<&Fork> {
        iter::once(&self.best).chain(&self.others).find(|fork| fork.at.block().hash == *hash)
    }

    fn unplaced<'fork>(
        &'fork self,
        origin: &'fork Fork,
    ) -> impl Iterator<Item = &'fork Entry> + Clone {
        self.entries.iter().filter(|entry| {
            !origin.graph.contains(&entry.transaction.hash)
                && !origin.bans.contains(&entry.transaction.hash)
        })
    }

    /// The transactions of `parent` as a fork after it starts with them, in the validity they
    /// have: those `included` names and those their tags make stale are left out, and the future
    /// transactions those tags complete are promoted, as the SDK prunes a view by the tags of a
    /// block. Returns the statuses the transactions took.
    fn descend(
        &self,
        parent: &Graph,
        included: &[H256],
        provided: &[Arc<Valid>],
        enactment: &Enactment<'_>,
    ) -> Result<(Graph, Vec<(H256, Status)>), error::Error> {
        let mut graph = parent.duplicate()?;
        if enactment.reorg {
            graph.clear_pruned();
        }
        if included.is_empty() && provided.is_empty() {
            graph.remember_pruned(&[])?;
            return Ok((graph, Vec::new()));
        }
        let facts = included.iter().filter_map(|hash| parent.fact(hash)).chain(provided);
        let count: usize = facts.clone().map(|fact| fact.provides().len()).sum();
        let Ok(_tags_guard) = self.workspace().charge(count * size_of::<&[u8]>()) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        let mut tags = Vec::with_capacity(count);
        for fact in facts {
            tags.extend(fact.provides().iter().map(Vec::as_slice));
        }
        let updates = graph.prune_tags(&tags, self.workspace(), drop)?;
        Ok((graph, updates.statuses))
    }

    fn prepare_best_publication(&mut self) -> Result<Ready, error::Error> {
        self.free_half();
        let charge = published_charge(self.queue.budget())?;
        let transactions = self.best.graph.next_ready()?;
        Ok(Ready { at: Arc::clone(&self.best.at), transactions, _charge: charge })
    }

    /// Makes a new fork at `at` the best fork and returns the statuses its transactions took.
    fn enter(
        &mut self,
        at: &Arc<At>,
        included: &[H256],
        provided: &[Arc<Valid>],
        retained: &[H256],
        enactment: &Enactment<'_>,
    ) -> Result<Vec<(H256, Status)>, error::Error> {
        self.free_half();
        let kept = retained.contains(&self.best.at.block().hash);
        let NewView { fork, statuses, ready, status_charge: _status_charge } =
            self.new_view(at, included, provided, enactment)?;
        if kept {
            let Ok(()) = self.workspace.others.grow(size_of::<Fork>() + size_of::<H256>()) else {
                return Err(error::Error::ImmediatelyDropped);
            };
            self.others.reserve(1);
            let former = mem::replace(&mut self.best, fork);
            self.others.push(former);
        } else {
            let former = mem::replace(&mut self.best, fork);
            self.deactivate(former);
        }
        self.ready = Arc::new(ready);
        Ok(statuses)
    }

    /// Drops the oldest inactive views until half of the budget is free. A pool at its limits
    /// and the answers of its checks fit in that half, so an operation that calls this before it
    /// takes memory is never refused for an inactive view.
    fn free_half(&mut self) {
        let budget = self.queue.budget();
        // Bound: each step drops one inactive view.
        while budget.remaining() < budget.limit() / 2 && self.inactive.pop_front().is_some() {}
    }

    fn new_view(
        &self,
        at: &Arc<At>,
        included: &[H256],
        provided: &[Arc<Valid>],
        enactment: &Enactment<'_>,
    ) -> Result<NewView, error::Error> {
        let parent = self.active(&enactment.parent).unwrap_or(&self.best);
        let (mut graph, mut statuses) =
            self.descend(&parent.graph, included, provided, enactment)?;
        let bans = parent.bans.duplicate()?;
        let status_charge = if enactment.restored.is_empty() {
            None
        } else {
            Some(self.restore(&mut graph, &mut statuses, enactment.restored)?)
        };
        let ready = publication(self.queue.budget(), at, &mut graph)?;
        let fork = Fork { at: Arc::clone(at), graph, bans };
        Ok(NewView { fork, statuses, ready, status_charge })
    }

    fn restore(
        &self,
        graph: &mut Graph,
        statuses: &mut Vec<(H256, Status)>,
        restored: &[Arc<Valid>],
    ) -> Result<Charge, error::Error> {
        let width = size_of::<(H256, Status)>();
        let Ok(mut charge) = self.workspace().charge(statuses.capacity() * width) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        for fact in restored {
            let imported =
                graph.submit(Arc::clone(fact), Submission::Checked(fact.source()), self.role);
            let Ok(Changes { outcome: _, updates }) = imported else { continue };
            let additional = updates.statuses.len();
            if additional > statuses.capacity() - statuses.len() {
                let old = statuses.capacity() * width;
                let Ok(()) = charge.grow((statuses.len() + additional) * width) else {
                    return Err(error::Error::ImmediatelyDropped);
                };
                let Ok(()) = statuses.try_reserve_exact(additional) else {
                    return Err(error::Error::ImmediatelyDropped);
                };
                charge.shrink(old);
            }
            statuses.extend(updates.statuses);
        }
        Ok(charge)
    }

    fn deactivate(&mut self, former: Fork) {
        let Fork { at, graph, bans: _ } = former;
        if graph.facts().next().is_none() {
            return;
        }
        if self.inactive.len() == MAX_INACTIVE_VIEWS {
            let _ = self.inactive.pop_front();
        }
        self.inactive.push_back(InactiveFork { at, graph, ready: Some(self.ready()) });
    }

    fn resubmit_subtrees(
        &mut self,
        best: &H256,
        answers: &[(H256, Completed)],
        mut published: Ready,
    ) -> Result<Changed, error::Error> {
        let status = self.best.graph.status();
        let count = status.ready + status.future;
        let mut changed = Changed { statuses: Vec::new(), removed: Vec::new() };
        let Ok(_removed_guard) = self.workspace().charge(
            (count + 1)
                * (4 * size_of::<H256>() + size_of::<(H256, Status)>() + size_of::<Arc<Valid>>())
                + answers.len() * size_of::<(H256, &Arc<Valid>)>(),
        ) else {
            return Err(error::Error::ImmediatelyDropped);
        };
        changed.removed = Vec::with_capacity(count + 1);
        let mut doomed = Vec::with_capacity(count + 1);
        let mut refused = Vec::with_capacity(count + 1);
        let mut evicted = Vec::with_capacity(count + 1);
        let mut left_queues = Vec::with_capacity(count + 1);
        let mut updates = self.best.graph.updates(self.workspace())?;
        self.best.bans.reserve(status.ready + status.future + 1)?;
        let mut ready = Vec::with_capacity(count + 1);
        for fact in self.ready.transactions() {
            ready.push(*fact.hash());
        }
        ready.sort_unstable();
        let current = answers.iter().filter(|(_, completed)| completed.at() == *best);
        self.remove_refused(current.clone(), &mut refused, &mut updates);
        doomed.extend(updates.statuses.iter().map(|(hash, _)| *hash));
        let invalid = doomed.len();
        updates.statuses.clear();
        let mut accepted = Vec::with_capacity(answers.len());
        for (hash, completed) in current {
            if let Some(valid) = completed.accepted() {
                accepted.push((*hash, valid));
            }
        }
        self.best.graph.remove_facts(accepted.iter().map(|(hash, _)| hash), &mut left_queues);
        accepted.sort_unstable_by_key(|(hash, _)| *hash);
        for fact in &left_queues {
            let renewed = accepted
                .binary_search_by_key(fact.hash(), |(hash, _)| *hash)
                .ok()
                .and_then(|index| accepted.get(index))
                .map(|(_, valid)| *valid);
            let validity = renewed.unwrap_or(fact);
            let changes = self.best.graph.import_validated(Arc::clone(validity));
            self.record_admission(
                validity.hash(),
                changes,
                &mut updates,
                &mut evicted,
                &mut doomed,
            );
        }
        self.entries.remember_answers(best, answers);
        for (index, candidate) in doomed.iter().enumerate() {
            if self.unadmitted(candidate) {
                let _ = self.entries.remove_one(candidate);
                let last = if index < invalid {
                    TransactionStatus::Invalid
                } else {
                    left(&updates.statuses, candidate)
                };
                changed.removed.push((*candidate, last));
            }
        }
        changed.statuses = updates.statuses;
        // reason: as in the SDK, a transaction that was ready and is ready again has no news.
        changed.statuses.retain(|(hash, emitted)| {
            !matches!(emitted, TransactionStatus::Ready) || ready.binary_search(hash).is_err()
        });
        self.best.graph.fill_ready(&mut published.transactions);
        self.ready = Arc::new(published);
        Ok(changed)
    }

    fn remove_refused<'answer, I: Iterator<Item = &'answer (H256, Completed)>>(
        &mut self,
        answers: I,
        refused: &mut Vec<H256>,
        updates: &mut Updates,
    ) {
        for (hash, completed) in answers {
            if completed.accepted().is_some() || !self.best.graph.contains(hash) {
                continue;
            }
            // reason: a call that failed judged nothing, so its transaction may come again at once.
            if completed.result().is_ok() {
                // reason: resubmit reserved one record for each of the fork's transactions.
                ban(&mut self.best.bans, slice::from_ref(hash))
                    .expect("the reserved ban of a refusal");
            }
            refused.push(*hash);
        }
        if refused.is_empty() {
            return;
        }
        self.best.graph.remove_into(refused, updates);
    }

    /// Records an admission into the best fork, banning what the fork's limits evicted for it.
    fn record_admission(
        &mut self,
        hash: &H256,
        changed: Result<Changes, error::Error>,
        updates: &mut Updates,
        evicted: &mut Vec<H256>,
        doomed: &mut Vec<H256>,
    ) {
        match changed {
            Ok(Changes { outcome, updates: imported }) => {
                if outcome.is_err() {
                    refuse(doomed, hash);
                }
                record_evictions(&mut self.best.bans, &imported, evicted, doomed);
                updates.statuses.extend(imported.statuses);
            }
            Err(error) => {
                if matches!(error, error::Error::NoTagsProvided) {
                    // reason: the caller reserved one record beyond the fork's transactions.
                    ban(&mut self.best.bans, slice::from_ref(hash))
                        .expect("a reserved missing-tag ban");
                }
                refuse(doomed, hash);
            }
        }
    }
}

impl Fork {
    /// The transactions an admission of `bytes` changes here at most: the candidate and those
    /// it can evict.
    fn affected(&self, bytes: usize) -> usize {
        match self.graph.admission_statuses(bytes) {
            Some(statuses) => statuses,
            None => self.graph.entries_and_candidate(),
        }
    }

    /// Makes room for the bans the admission of a transaction of `bytes` can need.
    fn reserve_bans(&mut self, bytes: usize) -> Result<(), error::Error> {
        self.bans.reserve(self.affected(bytes))
    }

    /// Bans a transaction without tags, and ranks why the graph refuses one.
    fn refusal(
        &mut self,
        index: usize,
        hash: &H256,
        error: error::Error,
    ) -> (Precedence, SdkError) {
        if matches!(error, error::Error::NoTagsProvided) {
            // reason: the candidate's ban slot was reserved before validation.
            ban(&mut self.bans, slice::from_ref(hash)).expect("a reserved missing-tag ban");
        }
        (refusal_precedence(index, &error), SdkError::from(error))
    }

    async fn validate(
        &mut self,
        queue: &Queue,
        index: usize,
        transaction: &Arc<Transaction>,
        submission: Submission,
    ) -> Result<Validated, Box<(Precedence, SdkError)>> {
        let hash = transaction.hash;
        if submission.checks_bans() && self.bans.contains(&hash) {
            // reason: refreshing an existing record needs no additional slot.
            ban(&mut self.bans, &[hash]).expect("an existing ban record");
            let error = SdkError::from(error::Error::TemporarilyBanned);
            return Err(Box::new((Precedence::for_fork(index), error)));
        }
        self.reserve_bans(transaction.encoded_len())
            .map_err(|error| Box::new((Precedence::Operational, SdkError::from(error))))?;
        let validation = queue
            .validate(transaction, submission.source(), Arc::clone(&self.at))
            .await
            .map_err(|error| Box::new((Precedence::Operational, SdkError::from(error))))?;
        let completed = Validation::wait(validation).await.map_err(|error| {
            Box::new((Precedence::Operational, SdkError::RuntimeApi(format!("{error}"))))
        })?;
        match completed.validated() {
            Ok(validated) => Ok(validated),
            Err(failed) => {
                // reason: validated returns its input only for an operational failure.
                let error = failed.result().as_ref().expect_err("a failed runtime call");
                Err(Box::new((Precedence::Operational, SdkError::RuntimeApi(format!("{error}")))))
            }
        }
    }
}

impl Pass {
    fn new(contexts: usize, affected: usize, charge: Charge) -> Self {
        Self {
            failure: None,
            admitted_priority: None,
            evicted: Vec::with_capacity(affected),
            hashes: Vec::with_capacity(affected),
            changes: Vec::with_capacity(2 * contexts),
            removed: Vec::with_capacity(affected),
            charge,
        }
    }

    fn import(
        &mut self,
        fork: &mut Fork,
        index: usize,
        completed: &Validated,
        submission: Submission,
        role: Role,
    ) {
        let hash = completed.hash();
        match completed.result() {
            Ok(valid) => match fork.graph.submit(Arc::clone(valid), submission, role) {
                Ok(changes) => self.record(fork, index, valid, changes),
                Err(error) => {
                    let (precedence, error) = fork.refusal(index, &hash, error);
                    choose(&mut self.failure, precedence, error);
                }
            },
            Err(TransactionValidityError::Invalid(error)) => {
                if submission.checks_bans() {
                    // reason: the candidate's ban slot was reserved before validation.
                    ban(&mut fork.bans, &[hash]).expect("a reserved invalidity ban");
                }
                choose(
                    &mut self.failure,
                    Precedence::for_fork(index),
                    SdkError::from(error::Error::InvalidTransaction(*error)),
                );
            }
            Err(TransactionValidityError::Unknown(error)) => {
                choose(
                    &mut self.failure,
                    Precedence::Unjudged,
                    SdkError::from(error::Error::UnknownTransaction(*error)),
                );
            }
        }
    }

    fn record(&mut self, fork: &mut Fork, index: usize, valid: &Valid, changes: Changes) {
        let Changes { outcome, updates } = changes;
        match outcome {
            Ok(()) => {
                let _ = self.admitted_priority.get_or_insert_with(|| *valid.priority());
            }
            Err(error) => {
                choose(&mut self.failure, Precedence::for_fork(index), SdkError::from(error));
            }
        }
        record_evictions(&mut fork.bans, &updates, &mut self.evicted, &mut self.hashes);
        self.changes.push((valid.at().hash, updates));
    }
}

fn ban(bans: &mut Bans, hashes: &[H256]) -> Result<(), error::Error> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the transaction pool stamps each ban when its transition completes"
    )]
    let now = Instant::now();
    bans.ban(now, hashes)
}

fn record_evictions(
    bans: &mut Bans,
    updates: &Updates,
    evicted: &mut Vec<H256>,
    hashes: &mut Vec<H256>,
) {
    evicted.clear();
    for (changed, status) in &updates.statuses {
        if matches!(status, TransactionStatus::Dropped) {
            evicted.push(*changed);
        }
        if matches!(status, TransactionStatus::Dropped | TransactionStatus::Invalid)
            && !hashes.contains(changed)
        {
            hashes.push(*changed);
        }
    }
    if !evicted.is_empty() {
        // reason: at most every previous entry and the candidate can be evicted.
        ban(bans, evicted).expect("reserved queue eviction bans");
    }
}

fn refused_submission(error: error::Error, charge: Charge) -> Submitted {
    Submitted {
        result: Err(SdkError::from(error)),
        held: false,
        changes: Vec::new(),
        removed: Vec::new(),
        charge,
    }
}

fn valid_answer(answer: &Result<Validated, Box<(Precedence, SdkError)>>) -> Option<&Arc<Valid>> {
    match answer {
        Ok(completed) => completed.result().as_ref().ok(),
        Err(_) => None,
    }
}

fn refusal_precedence(index: usize, error: &error::Error) -> Precedence {
    if matches!(error, error::Error::ImmediatelyDropped) {
        Precedence::Operational
    } else {
        Precedence::for_fork(index)
    }
}

fn remove_displaced(
    graph: &mut Graph,
    displaced: &[H256],
    updates: &mut Updates,
    banned: &mut Vec<H256>,
) {
    banned.clear();
    for leaving in displaced {
        if graph.contains(leaving) {
            banned.push(*leaving);
            graph.remove_into(slice::from_ref(leaving), updates);
        }
    }
}

fn choose(failure: &mut Option<(Precedence, SdkError)>, priority: Precedence, error: SdkError) {
    if failure.as_ref().is_none_or(|(previous, _)| priority > *previous) {
        *failure = Some((priority, error));
    }
}

/// The transactions to validate at the best block, the next one last.
pub(crate) struct Stale {
    pub transactions: Vec<StaleTransaction>,
    #[expect(dead_code, reason = "keeps the stale transactions buffer charged for its lifetime")]
    pub charge: Charge,
}

pub(crate) struct StaleTransaction {
    pub transaction: Arc<Transaction>,
    pub source: TransactionSource,
}

const _: () =
    assert!(size_of::<StaleTransaction>() == 16, "a revalidation candidate fits two words");

fn unjudged(entry: &Entry, fork: &Fork, hash: &H256) -> bool {
    let at = fork.at.block().hash;
    !fork.bans.contains(hash) && !entry.judgements.iter().any(|judgement| judgement.at == at)
}

fn published_charge(budget: &Arc<Budget>) -> Result<Charge, error::Error> {
    let Ok(charge) = budget.charge(size_of::<Ready>() + 2 * size_of::<usize>()) else {
        return Err(error::Error::ImmediatelyDropped);
    };
    Ok(charge)
}

fn publication(
    budget: &Arc<Budget>,
    at: &Arc<At>,
    graph: &mut Graph,
) -> Result<Ready, error::Error> {
    let charge = published_charge(budget)?;
    Ok(Ready { at: Arc::clone(at), transactions: graph.ready()?, _charge: charge })
}

fn refuse(hashes: &mut Vec<H256>, hash: &H256) {
    if !hashes.contains(hash) {
        hashes.push(*hash);
    }
}

/// The status of a transaction that left the pool: dropped when a fork evicted it for room,
/// otherwise invalid.
fn left(statuses: &[(H256, Status)], hash: &H256) -> Status {
    let dropped = statuses
        .iter()
        .any(|(changed, status)| changed == hash && matches!(status, TransactionStatus::Dropped));
    if dropped { TransactionStatus::Dropped } else { TransactionStatus::Invalid }
}

fn last(changes: &[(H256, Updates)], hash: &H256) -> Status {
    let dropped = changes
        .iter()
        .any(|(_, updates)| matches!(left(&updates.statuses, hash), TransactionStatus::Dropped));
    if dropped { TransactionStatus::Dropped } else { TransactionStatus::Invalid }
}

#[cfg(test)]
mod tests;
