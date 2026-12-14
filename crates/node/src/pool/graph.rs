use core::cmp::Reverse;
use core::mem;
use core::num::NonZeroUsize;
use std::collections::BinaryHeap;
use std::sync::Arc;

use sc_service::Role;
use sc_transaction_pool::PoolLimit;
use sc_transaction_pool_api::error::Error;
use sc_transaction_pool_api::{InPoolTransaction as _, PoolStatus, TransactionStatus};
use shukuzo_core::memory::{Budget, Charge};
use sp_core::H256;
use sp_runtime::transaction_validity::TransactionTag;

use crate::pool::forks::Submission;
use crate::pool::graph::ready::{Ready, Row, Traversal};
use crate::pool::validation::{Completed, Valid};

// reason: match Vec's first small allocation; later growth follows occupied slots only.
const INITIAL_SLOTS: usize = 4;
/// The slot index that ends a list of waiters.
const NO_WAITER: usize = usize::MAX;
const SLOT_BYTES: usize = size_of::<Option<Entry>>()
    + 2 * size_of::<usize>()
    + size_of::<bool>()
    + size_of::<(NonZeroUsize, usize, usize)>()
    + size_of::<(u64, Reverse<u64>, usize)>()
    + 2 * size_of::<usize>()
    + size_of::<(u64, u64, usize)>();
const _: () = assert!(
    size_of::<Dependency>() == 3 * size_of::<usize>(),
    "a dependency is three words, the work position using the niche of zero",
);

#[derive(Clone, Copy)]
enum Stage {
    Future,
    Pending,
    Ready(u64),
}

struct Dependency {
    provider: usize,
    order: usize,
    // reason: staged removals must leave the parent's unlock positions unchanged.
    work: Option<NonZeroUsize>,
}

struct Entry {
    fact: Arc<Valid>,
    admission: u64,
    stage: Stage,
    missing: Vec<usize>,
    dependencies: Vec<Dependency>,
    // plainstyle-allow(underscore-item): the charge is held for the value's lifetime and read only by tests; a role name needs a dead_code expectation the test target leaves unfulfilled.
    _charge: Charge,
}

impl Entry {
    fn rank(&self) -> (u64, Reverse<u64>) {
        (*self.fact.priority(), Reverse(self.admission))
    }
}

fn occupied(entries: &[Option<Entry>], index: usize) -> &Entry {
    entries.get(index).and_then(Option::as_ref).expect("an occupied transaction slot")
}

fn occupied_mut(entries: &mut [Option<Entry>], index: usize) -> &mut Entry {
    entries.get_mut(index).and_then(Option::as_mut).expect("an occupied transaction slot")
}

fn take(
    entries: &mut [Option<Entry>],
    status: &mut PoolStatus,
    indices: &mut Indices,
    index: usize,
) -> Entry {
    indices.remove(entries, index);
    let entry =
        entries.get_mut(index).and_then(Option::take).expect("an occupied transaction slot");
    remove_from_status(status, &entry);
    entry
}

fn remove_from_status(status: &mut PoolStatus, entry: &Entry) {
    let bytes = entry.fact.transaction().encoded_len();
    match entry.stage {
        Stage::Ready(_) => {
            status.ready -= 1;
            status.ready_bytes -= bytes;
        }
        Stage::Future => {
            status.future -= 1;
            status.future_bytes -= bytes;
        }
        Stage::Pending => {}
    }
}

fn dependency_mut(entries: &mut [Option<Entry>], index: usize, edge: usize) -> &mut Dependency {
    let entry = occupied_mut(entries, index);
    entry.dependencies.get_mut(edge).expect("an existing dependency of an occupied slot")
}

fn flag(flags: &[bool], index: usize) -> bool {
    *flags.get(index).expect("a selection flag for every slot")
}

fn mark(flags: &mut [bool], index: usize) {
    *flags.get_mut(index).expect("a selection flag for every slot") = true;
}

fn commit(dependency: &mut Dependency, selected: &[bool]) -> bool {
    if flag(selected, dependency.provider) {
        return false;
    }
    // reason: only removed transactions lose incoming edges to surviving providers.
    dependency.order = dependency.work.expect("a surviving unlock position").get() - 1;
    true
}

fn ready_candidate(candidate: (usize, &Option<Entry>)) -> Option<((u64, u64), usize)> {
    let (index, slot) = candidate;
    let entry = slot.as_ref()?;
    match entry.stage {
        Stage::Ready(insertion) => Some(((*entry.fact.priority(), insertion), index)),
        Stage::Future | Stage::Pending => None,
    }
}

fn future_candidate(candidate: (usize, &Option<Entry>)) -> Option<(u64, usize)> {
    let (index, slot) = candidate;
    let entry = slot.as_ref()?;
    if matches!(entry.stage, Stage::Future) { Some((entry.admission, index)) } else { None }
}

#[derive(Clone, Copy)]
struct Provider {
    slot: usize,
    tag: usize,
}

const _: () = assert!(
    size_of::<Provider>() == 2 * size_of::<usize>(),
    "a provider holds one word each for its slot and tag index"
);

fn provided(entries: &[Option<Entry>], provider: Provider) -> &[u8] {
    occupied(entries, provider.slot)
        .fact
        .provides()
        .get(provider.tag)
        .expect("an indexed provider names its tag")
}

struct Indices {
    hashes: Vec<usize>,
    vacant: BinaryHeap<Reverse<usize>>,
    eviction: BinaryHeap<Reverse<(u64, u64, usize)>>,
    providers: Vec<Provider>,
    tags: usize,
    charge: Charge,
}

impl Indices {
    fn try_new(budget: &Arc<Budget>, slots: usize) -> Result<Self, shukuzo_store::StoreError> {
        let charge = budget.charge(slots * size_of::<Provider>())?;
        Ok(Self {
            hashes: Vec::new(),
            vacant: BinaryHeap::new(),
            eviction: BinaryHeap::new(),
            providers: Vec::with_capacity(slots),
            tags: 0,
            charge,
        })
    }

    fn duplicate(&self, slots: usize, budget: &Arc<Budget>) -> Result<Self, Error> {
        let capacity = self.providers.capacity();
        let Ok(charge) = budget.charge(capacity * size_of::<Provider>()) else {
            return Err(Error::ImmediatelyDropped);
        };
        let mut hashes = Vec::with_capacity(slots);
        hashes.extend_from_slice(&self.hashes);
        let mut vacant = BinaryHeap::with_capacity(slots);
        vacant.extend(self.vacant.iter().copied());
        let mut eviction = BinaryHeap::with_capacity(slots);
        eviction.extend(self.eviction.iter().copied());
        let mut providers = Vec::with_capacity(capacity);
        providers.extend_from_slice(&self.providers);
        Ok(Self { hashes, vacant, eviction, providers, tags: self.tags, charge })
    }

    fn grow(&mut self, old: usize, count: usize) {
        let mut hashes = Vec::with_capacity(count);
        hashes.append(&mut self.hashes);
        self.hashes = hashes;
        let mut vacant = BinaryHeap::with_capacity(count);
        vacant.extend(mem::take(&mut self.vacant));
        vacant.extend((old..count).map(Reverse));
        self.vacant = vacant;
        let mut eviction = BinaryHeap::with_capacity(count);
        eviction.extend(mem::take(&mut self.eviction));
        self.eviction = eviction;
    }

    fn reserve_tags(&mut self, count: usize) -> Result<(), Error> {
        let old = self.providers.capacity();
        let needed = self.tags + count;
        if needed <= old {
            return Ok(());
        }
        let capacity = needed.next_power_of_two().max(INITIAL_SLOTS);
        let Ok(()) = self.charge.grow(capacity * size_of::<Provider>()) else {
            return Err(Error::ImmediatelyDropped);
        };
        let mut providers = Vec::with_capacity(capacity);
        providers.append(&mut self.providers);
        self.providers = providers;
        self.charge.shrink(old * size_of::<Provider>());
        Ok(())
    }

    fn hash_bound(&self, entries: &[Option<Entry>], hash: &H256) -> usize {
        self.hashes.partition_point(|slot| occupied(entries, *slot).fact.hash() < hash)
    }

    fn slot(&self, entries: &[Option<Entry>], hash: &H256) -> Option<usize> {
        let index = self.hash_bound(entries, hash);
        let slot = *self.hashes.get(index)?;
        if occupied(entries, slot).fact.hash() == hash { Some(slot) } else { None }
    }

    fn provider(&self, entries: &[Option<Entry>], tag: &[u8]) -> Option<usize> {
        let index =
            self.providers.binary_search_by(|entry| provided(entries, *entry).cmp(tag)).ok()?;
        self.providers.get(index).map(|provider| provider.slot)
    }

    fn insert(&mut self, entries: &[Option<Entry>], slot: usize) {
        let fact = &occupied(entries, slot).fact;
        let position = self.hash_bound(entries, fact.hash());
        #[expect(clippy::disallowed_methods, reason = "the partition point is in the hash index")]
        self.hashes.insert(position, slot);
        self.tags += fact.provides().len();
    }

    fn remove(&mut self, entries: &[Option<Entry>], slot: usize) {
        let entry = occupied(entries, slot);
        let position = self.hash_bound(entries, entry.fact.hash());
        #[expect(clippy::disallowed_methods, reason = "the transaction is in the hash index")]
        let _ = self.hashes.remove(position);
        self.tags -= entry.fact.provides().len();
        if matches!(entry.stage, Stage::Ready(_)) {
            self.remove_provided(entries, &entry.fact);
        }
        self.vacant.push(Reverse(slot));
    }

    /// A provided tag can belong to only one ready transaction, even if it lists it twice.
    fn remove_provided(&mut self, entries: &[Option<Entry>], fact: &Valid) {
        for tag in fact.provides() {
            let start =
                self.providers.partition_point(|other| provided(entries, *other) < tag.as_slice());
            let end =
                self.providers.partition_point(|other| provided(entries, *other) <= tag.as_slice());
            #[expect(
                clippy::disallowed_methods,
                reason = "both bounds are positions in this index"
            )]
            drop(self.providers.drain(start..end));
        }
    }

    fn promoted(&mut self, entries: &[Option<Entry>], slot: usize, promotion: u64) {
        let entry = occupied(entries, slot);
        for (tag, bytes) in entry.fact.provides().iter().enumerate() {
            let position = self
                .providers
                .partition_point(|other| provided(entries, *other) <= bytes.as_slice());
            #[expect(
                clippy::disallowed_methods,
                reason = "the partition point is in the provider index"
            )]
            self.providers.insert(position, Provider { slot, tag });
        }
        if self.eviction.len() == self.eviction.capacity() {
            self.rebuild_eviction(entries);
        } else {
            self.eviction.push(Reverse((*entry.fact.priority(), promotion, slot)));
        }
    }

    fn rebuild_eviction(&mut self, entries: &[Option<Entry>]) {
        let mut rows = mem::take(&mut self.eviction).into_vec();
        rows.clear();
        rows.extend(
            entries
                .iter()
                .enumerate()
                .filter_map(ready_candidate)
                .map(|((priority, order), slot)| Reverse((priority, order, slot))),
        );
        self.eviction = BinaryHeap::from(rows);
    }

    /// Old heap entries can survive unrelated removals. The insertion count distinguishes
    /// them from a later transaction in the same slot.
    fn worst_ready(&mut self, entries: &[Option<Entry>]) -> Option<usize> {
        // Bound: pop stale promotions until a live one is found or the heap is empty.
        while let Some(&Reverse((_, promotion, slot))) = self.eviction.peek() {
            if entries.get(slot).and_then(Option::as_ref).is_some_and(
                |entry| matches!(entry.stage, Stage::Ready(current) if promotion == current),
            ) {
                return Some(slot);
            }
            let _ = self.eviction.pop();
        }
        None
    }
}

pub(crate) struct Changes {
    pub outcome: Result<(), Error>,
    pub updates: Updates,
}

pub(crate) struct Updates {
    pub statuses: Vec<(H256, TransactionStatus<H256, H256>)>,
    #[expect(dead_code, reason = "keeps the status updates buffer charged for its lifetime")]
    pub charge: Charge,
}

struct Recent {
    tags: Vec<TransactionTag>,
    #[expect(dead_code, reason = "keeps the recent pruned tags charged for their lifetime")]
    charge: Charge,
}

struct Renewal<'answer> {
    valid: &'answer Arc<Valid>,
    order: usize,
    slot: usize,
}

const _: () = assert!(
    size_of::<Renewal<'_>>() == 3 * size_of::<usize>(),
    "a renewal holds one word each for its validity reference, order and slot"
);

pub(crate) struct Graph {
    entries: Vec<Option<Entry>>,
    indices: Indices,
    stack: Vec<usize>,
    group: Vec<usize>,
    selected: Vec<bool>,
    edges: Vec<(NonZeroUsize, usize, usize)>,
    ranked: BinaryHeap<(u64, Reverse<u64>, usize)>,
    recent: [Option<Arc<Recent>>; 2],
    max_slots: usize,
    admission: u64,
    insertion: u64,
    has_dependencies: bool,
    ready_limit: PoolLimit,
    future_limit: PoolLimit,
    status: PoolStatus,
    budget: Arc<Budget>,
    charge: Charge,
}

impl Graph {
    pub(crate) fn try_new(
        ready_limit: PoolLimit,
        future_limit: PoolLimit,
        budget: Arc<Budget>,
    ) -> Result<Self, crate::pool::PoolError> {
        // reason: the extra slot admits one candidate before the SDK's queue eviction.
        let Some(slots) = ready_limit
            .count
            .checked_add(future_limit.count)
            .and_then(|count| count.checked_add(1))
        else {
            return Err(crate::pool::PoolError::LimitOverflow);
        };
        let Some(_) =
            slots.checked_mul(SLOT_BYTES).and_then(|bytes| bytes.checked_add(size_of::<Self>()))
        else {
            return Err(crate::pool::PoolError::LimitOverflow);
        };
        let charge = budget.charge(size_of::<Self>())?;
        let mut graph = Self {
            entries: Vec::new(),
            indices: Indices::try_new(&budget, slots.min(INITIAL_SLOTS))?,
            stack: Vec::new(),
            group: Vec::new(),
            selected: Vec::new(),
            edges: Vec::new(),
            ranked: BinaryHeap::new(),
            recent: [None, None],
            max_slots: slots,
            admission: 0,
            insertion: 0,
            has_dependencies: false,
            ready_limit,
            future_limit,
            status: PoolStatus { ready: 0, ready_bytes: 0, future: 0, future_bytes: 0 },
            budget,
            charge,
        };
        graph.grow()?;
        Ok(graph)
    }

    /// A graph of the same transactions in the same slots, holding charges of its own.
    pub(crate) fn duplicate(&self) -> Result<Self, Error> {
        let slots = self.entries.len();
        let Ok(charge) = self.budget.charge(size_of::<Self>() + slots * SLOT_BYTES) else {
            return Err(Error::ImmediatelyDropped);
        };
        let mut entries = Vec::with_capacity(slots);
        for slot in &self.entries {
            let Some(entry) = slot else {
                entries.push(None);
                continue;
            };
            let requires = entry.fact.requires().len();
            let Ok(entry_charge) =
                self.budget.charge(requires * (size_of::<usize>() + size_of::<Dependency>()))
            else {
                return Err(Error::ImmediatelyDropped);
            };
            let mut missing = Vec::with_capacity(requires);
            missing.extend_from_slice(&entry.missing);
            let mut dependencies = Vec::with_capacity(requires);
            for dependency in &entry.dependencies {
                dependencies.push(Dependency {
                    provider: dependency.provider,
                    order: dependency.order,
                    work: dependency.work,
                });
            }
            entries.push(Some(Entry {
                fact: Arc::clone(&entry.fact),
                admission: entry.admission,
                stage: entry.stage,
                missing,
                dependencies,
                _charge: entry_charge,
            }));
        }
        Ok(Self {
            entries,
            indices: self.indices.duplicate(slots, &self.budget)?,
            stack: Vec::with_capacity(slots),
            group: Vec::with_capacity(slots),
            selected: vec![false; slots],
            edges: Vec::with_capacity(slots),
            ranked: BinaryHeap::with_capacity(slots),
            recent: self.recent.clone(),
            max_slots: self.max_slots,
            admission: self.admission,
            insertion: self.insertion,
            has_dependencies: self.has_dependencies,
            ready_limit: self.ready_limit.clone(),
            future_limit: self.future_limit.clone(),
            status: self.status.clone(),
            budget: Arc::clone(&self.budget),
            charge,
        })
    }

    pub(crate) fn updates(&self) -> Result<Updates, Error> {
        Ok(self.changes(2 * self.entries.len())?.updates)
    }

    /// The exact bound on the status changes an admission can make without future promotions or
    /// existing ready dependencies; `None` where only the general bound, two per entry, holds.
    pub(crate) fn admission_statuses(&self, bytes: usize) -> Option<usize> {
        let room = self.ready_limit.total_bytes.saturating_sub(self.status.ready_bytes);
        if self.status.future != 0 || bytes > room {
            return None;
        }
        if self.status.ready < self.ready_limit.count {
            // reason: a candidate in an empty future queue can still be evicted.
            return Some(2);
        }
        // reason: count pressure removes at most one old root and the candidate that needs it.
        if self.has_dependencies { None } else { Some(3) }
    }

    pub(crate) fn entries_and_candidate(&self) -> usize {
        self.status.ready + self.status.future + 1
    }

    pub(crate) fn contains(&self, hash: &H256) -> bool {
        self.fact(hash).is_some()
    }

    /// The transaction `hash` names, when the graph holds it.
    pub(crate) fn fact(&self, hash: &H256) -> Option<&Arc<Valid>> {
        self.slot(hash).map(|slot| &self.entry(slot).fact)
    }

    /// Every transaction of the graph, in slot order.
    pub(crate) fn facts(&self) -> impl Iterator<Item = &Arc<Valid>> {
        self.entries.iter().flatten().map(|entry| &entry.fact)
    }

    pub(crate) fn hashes(&self) -> impl ExactSizeIterator<Item = &H256> {
        self.indices.hashes.iter().map(|slot| self.entry(*slot).fact.hash())
    }

    /// The future transactions, in slot order.
    pub(crate) fn future(&self) -> impl Iterator<Item = &Arc<Valid>> {
        let entries =
            self.entries.iter().flatten().filter(|entry| matches!(entry.stage, Stage::Future));
        entries.take(self.status.future).map(|entry| &entry.fact)
    }

    pub(crate) fn status(&self) -> PoolStatus {
        self.status.clone()
    }

    pub(crate) fn next_ready(&self) -> Result<Ready, Error> {
        let mut ready = self.submission_ready()?;
        ready.prepare();
        Ok(ready)
    }

    /// Reserves room for a rebuild without allocating pages the old view can provide.
    pub(crate) fn submission_ready(&self) -> Result<Ready, Error> {
        let slots = self.entries.len() + 1;
        let capacity = self.ready_limit.count.max(self.status.ready).min(slots);
        Ready::reserve(slots, capacity, self.status(), &self.budget)
    }

    /// Inserts a new ready root into a publication after at most one eviction. It is eligible
    /// from the first step of the traversal and leaves the order of surviving entries intact.
    pub(crate) fn insert_ready_root(
        &self,
        ready: &mut Ready,
        previous: &Ready,
        hash: &H256,
        removed: Option<&H256>,
    ) -> bool {
        let Some(slot) = self.slot(hash) else { return false };
        let added = self.entry(slot);
        let Stage::Ready(promotion) = added.stage else { return false };
        if !added.dependencies.is_empty() {
            return false;
        }
        ready.update_status(self.status());
        ready.insert(previous, slot, Row { fact: Arc::clone(&added.fact), promotion }, removed)
    }

    pub(crate) fn submit(
        &mut self,
        fact: Arc<Valid>,
        submission: Submission,
        role: Role,
    ) -> Result<Changes, Error> {
        if submission.checks_bans() && fact.provides().is_empty() {
            return Err(Error::NoTagsProvided);
        }
        if !fact.is_propagable() && !role.is_authority() {
            return Err(Error::Unactionable);
        }
        self.import_validated(fact)
    }

    pub(crate) fn import_validated(&mut self, fact: Arc<Valid>) -> Result<Changes, Error> {
        if self.contains(fact.hash()) {
            return Err(Error::AlreadyImported(Box::new(*fact.hash())));
        }
        if self.indices.vacant.is_empty() {
            let Ok(()) = self.grow() else { return Err(Error::ImmediatelyDropped) };
        }
        let statuses = self
            .admission_statuses(fact.transaction().encoded_len())
            .unwrap_or(2 * self.entries.len());
        let mut changes = self.changes(statuses)?;
        let Ok(charge) = self
            .budget
            .charge(fact.requires().len() * (size_of::<usize>() + size_of::<Dependency>()))
        else {
            return Err(Error::ImmediatelyDropped);
        };
        let mut missing = Vec::with_capacity(fact.requires().len());
        for (index, tag) in fact.requires().iter().enumerate() {
            if self.provider(tag).is_none()
                && !self.recent.iter().flatten().any(|recent| recent.tags.contains(tag))
                && !missing.iter().any(|earlier| fact.requires().get(*earlier) == Some(tag))
            {
                missing.push(index);
            }
        }
        self.indices.reserve_tags(fact.provides().len())?;
        // reason: eviction completes each import; construction reserves one additional slot.
        let Reverse(index) = self.indices.vacant.pop().expect("one candidate slot remains free");
        self.admission += 1;
        let future = !missing.is_empty();
        let dependencies = Vec::with_capacity(fact.requires().len());
        *self.entries.get_mut(index).expect("a position found among the slots") = Some(Entry {
            fact,
            admission: self.admission,
            stage: if future { Stage::Future } else { Stage::Pending },
            missing,
            dependencies,
            _charge: charge,
        });
        self.indices.insert(&self.entries, index);
        if future {
            self.status.future += 1;
            self.status.future_bytes += self.entry(index).fact.transaction().encoded_len();
            changes
                .updates
                .statuses
                .push((*self.entry(index).fact.hash(), TransactionStatus::Future));
        } else {
            self.promote(index, &mut changes.updates)?;
        }
        self.enforce_limits(&mut changes);
        if self.entries.get(index).is_none_or(Option::is_none) {
            changes.outcome = Err(Error::ImmediatelyDropped);
        }
        Ok(changes)
    }

    pub(crate) fn remove_into(&mut self, hashes: &[H256], updates: &mut Updates) {
        self.select(hashes);
        self.drop_selected(updates);
    }

    /// Replaces a batch of independent ready transactions in place when its dependencies and
    /// provided tags are unchanged. Their new insertion order is the order of the SDK's
    /// remove and reimport pass.
    pub(crate) fn renew_independent(&mut self, at: &H256, answers: &[(H256, Completed)]) -> bool {
        let Ok(_guard) = self.budget.charge(answers.len() * size_of::<Renewal<'_>>()) else {
            return false;
        };
        let mut renewals = Vec::with_capacity(answers.len());
        for (order, (_, answer)) in answers.iter().enumerate() {
            if answer.at() != *at {
                continue;
            }
            let Some(valid) = answer.accepted() else { return false };
            if !valid.requires().is_empty() {
                return false;
            }
            renewals.push(Renewal { valid, order, slot: NO_WAITER });
        }
        renewals.sort_unstable_by_key(|renewal| *renewal.valid.hash());
        for (slot, entry) in self.entries.iter().enumerate() {
            let Some(entry) = entry else { continue };
            if !matches!(entry.stage, Stage::Ready(_)) || !entry.fact.requires().is_empty() {
                return false;
            }
            let found = renewals.binary_search_by_key(entry.fact.hash(), |item| *item.valid.hash());
            if let Ok(index) = found {
                let renewal = renewals.get_mut(index).expect("the binary search found a renewal");
                if renewal.valid.provides() != entry.fact.provides() {
                    return false;
                }
                renewal.slot = slot;
            }
        }
        if renewals.iter().any(|renewal| renewal.slot == NO_WAITER) {
            return false;
        }
        renewals.sort_unstable_by_key(|renewal| renewal.order);
        for Renewal { valid, order: _, slot } in renewals {
            self.admission += 1;
            self.insertion += 1;
            // reason: the complete batch was matched to occupied slots before replacing anything.
            let entry = occupied_mut(&mut self.entries, slot);
            entry.fact = Arc::clone(valid);
            entry.admission = self.admission;
            entry.stage = Stage::Ready(self.insertion);
        }
        self.indices.rebuild_eviction(&self.entries);
        true
    }

    /// Removes a reported root and its subtree, returning the root.
    pub(crate) fn remove_root(&mut self, hash: &H256) -> Option<Arc<Valid>> {
        let index = self.slot(hash)?;
        self.reset_edges();
        self.select_subtree(index);
        let root = take(&mut self.entries, &mut self.status, &mut self.indices, index).fact;
        #[expect(clippy::disallowed_methods, reason = "the full range cannot be out of bounds")]
        let removed = self.group.drain(..);
        for child in removed {
            if child != index {
                drop(take(&mut self.entries, &mut self.status, &mut self.indices, child));
            }
        }
        self.commit_edges();
        Some(root)
    }

    /// Removes each subtree in revalidation order, keeping its transactions for resubmission.
    pub(crate) fn remove_facts<'hash, I: IntoIterator<Item = &'hash H256>>(
        &mut self,
        hashes: I,
        left: &mut Vec<Arc<Valid>>,
    ) {
        self.reset_edges();
        for hash in hashes {
            let index = self.slot(hash);
            if let Some(index) = index
                && !flag(&self.selected, index)
            {
                self.select_subtree(index);
            }
        }
        #[expect(clippy::disallowed_methods, reason = "the full range cannot be out of bounds")]
        let removed = self.group.drain(..);
        for index in removed {
            // reason: the removal traversal records each occupied slot once.
            left.push(take(&mut self.entries, &mut self.status, &mut self.indices, index).fact);
        }
        self.commit_edges();
    }

    pub(crate) fn clear_pruned(&mut self) {
        self.recent = [None, None];
    }

    /// Advances the SDK's two batches of recently pruned tags.
    pub(crate) fn remember_pruned(&mut self, tags: &[TransactionTag]) -> Result<(), Error> {
        let next = if tags.is_empty() {
            None
        } else {
            let bytes =
                tags.iter().map(|tag| size_of::<TransactionTag>() + tag.len()).sum::<usize>();
            let bytes = bytes + size_of::<Recent>() + 2 * size_of::<usize>();
            let Ok(charge) = self.budget.charge(bytes) else {
                return Err(Error::ImmediatelyDropped);
            };
            Some(Arc::new(Recent { tags: Vec::from(tags), charge }))
        };
        let [newest, oldest] = &mut self.recent;
        *oldest = mem::replace(newest, next);
        Ok(())
    }

    pub(crate) fn prune_tags<F: FnMut(Arc<Valid>)>(
        &mut self,
        tags: &[TransactionTag],
        observe: F,
    ) -> Result<Updates, Error> {
        self.reset_edges();
        for tag in tags {
            self.select_pruned(tag);
        }
        let future = self.status().future;
        let Ok(updates_charge) =
            self.budget.charge(future * size_of::<(H256, TransactionStatus<H256, H256>)>())
        else {
            return Err(Error::ImmediatelyDropped);
        };
        let Ok(_workspace_guard) =
            self.budget.charge(future * (size_of::<usize>() + size_of::<H256>()))
        else {
            return Err(Error::ImmediatelyDropped);
        };
        self.remember_pruned(tags)?;
        let mut pending = Vec::with_capacity(future);
        let mut failed = Vec::with_capacity(future);
        let mut updates = Updates { statuses: Vec::with_capacity(future), charge: updates_charge };
        for slot in 0..self.entries.len() {
            let entry = self.entries.get(slot).and_then(Option::as_ref);
            if entry.is_some_and(|entry| {
                matches!(entry.stage, Stage::Future)
                    && entry.fact.provides().iter().any(|provided| tags.contains(provided))
            }) {
                let removed = take(&mut self.entries, &mut self.status, &mut self.indices, slot);
                failed.push(*removed.fact.hash());
            }
        }
        self.take_pruned(observe);
        // reason: future missing tags are independent of the ready removals; every root is
        // collected before any promotion, in the SDK's input-tag order.
        for tag in tags {
            self.satisfy_tag(tag);
            #[expect(
                clippy::disallowed_methods,
                reason = "the full range cannot be out of bounds"
            )]
            pending.extend(self.group.drain(..).rev());
        }
        for root in pending {
            let hash = *self.entry(root).fact.hash();
            if self.promote(root, &mut updates).is_err() {
                failed.push(hash);
            }
        }
        for hash in failed {
            updates.statuses.push((hash, TransactionStatus::Dropped));
        }
        Ok(updates)
    }

    pub(crate) fn ready(&mut self) -> Result<Ready, Error> {
        let status = self.status();
        let mut ready = Ready::reserve(self.entries.len(), status.ready, status, &self.budget)?;
        self.fill_ready(&mut ready);
        Ok(ready)
    }

    /// Fills `ready` with the ready transactions in the SDK's order: the best one first, by
    /// priority and then by earlier promotion, among those whose providers are all before it.
    /// A transaction taken before one of its providers waits in that provider's list, which
    /// the two work buffers hold as one first waiter for each slot and one next waiter.
    pub(crate) fn fill_ready(&mut self, ready: &mut Ready) {
        ready.prepare();
        ready.update_status(self.status());
        self.selected.fill(false);
        let slots = self.entries.len();
        self.stack.clear();
        self.stack.resize_with(slots, || NO_WAITER);
        self.group.clear();
        self.group.resize_with(slots, || NO_WAITER);
        let mut ranked = mem::take(&mut self.ranked).into_vec();
        ranked.clear();
        for (index, slot) in self.entries.iter().enumerate() {
            let Some(entry) = slot else { continue };
            if let Stage::Ready(promotion) = entry.stage {
                ranked.push((*entry.fact.priority(), Reverse(promotion), index));
            }
        }
        let mut ranked = BinaryHeap::from(ranked);
        // Bound: drain the heap. A slot waits at most once per unselected provider.
        while let Some((_, Reverse(promotion), index)) = ranked.pop() {
            let entry = occupied(&self.entries, index);
            let awaited = entry
                .dependencies
                .iter()
                .map(|dependency| dependency.provider)
                .find(|provider| !flag(&self.selected, *provider));
            if let Some(provider) = awaited {
                let first = self.stack.get_mut(provider).expect("a first waiter for every slot");
                let next = mem::replace(first, index);
                *self.group.get_mut(index).expect("a next waiter for every slot") = next;
                continue;
            }
            mark(&mut self.selected, index);
            ready.push(index, Row { fact: Arc::clone(&entry.fact), promotion });
            let first = self.stack.get_mut(index).expect("a first waiter for every slot");
            let mut waiter = mem::replace(first, NO_WAITER);
            // Bound: unlink one waiter at a time until the list ends at NO_WAITER.
            while waiter != NO_WAITER {
                let waiting = occupied(&self.entries, waiter);
                if let Stage::Ready(waited) = waiting.stage {
                    ranked.push((*waiting.fact.priority(), Reverse(waited), waiter));
                }
                let next = self.group.get_mut(waiter).expect("a next waiter for every slot");
                waiter = mem::replace(next, NO_WAITER);
            }
        }
        self.stack.clear();
        self.group.clear();
        self.ranked = ranked;
        let traversal =
            if self.has_dependencies { Traversal::Dependent } else { Traversal::Independent };
        ready.finish(traversal);
    }

    fn grow(&mut self) -> Result<(), shukuzo_store::StoreError> {
        let old = self.entries.len();
        let slots = old + (self.max_slots - old).min(old.max(INITIAL_SLOTS));
        self.charge.grow(slots * SLOT_BYTES)?;
        let mut entries = Vec::with_capacity(slots);
        entries.append(&mut self.entries);
        entries.resize_with(slots, || None);
        self.entries = entries;
        self.indices.grow(old, slots);
        self.stack = Vec::with_capacity(slots);
        self.group = Vec::with_capacity(slots);
        self.selected = vec![false; slots];
        self.edges = Vec::with_capacity(slots);
        self.ranked = BinaryHeap::with_capacity(slots);
        self.charge.shrink(old * SLOT_BYTES);
        Ok(())
    }

    fn changes(&self, count: usize) -> Result<Changes, Error> {
        let Ok(charge) =
            self.budget.charge(count * size_of::<(H256, TransactionStatus<H256, H256>)>())
        else {
            return Err(Error::ImmediatelyDropped);
        };
        Ok(Changes {
            outcome: Ok(()),
            updates: Updates { statuses: Vec::with_capacity(count), charge },
        })
    }

    fn slot(&self, hash: &H256) -> Option<usize> {
        self.indices.slot(&self.entries, hash)
    }

    fn provider(&self, tag: &[u8]) -> Option<usize> {
        self.indices.provider(&self.entries, tag)
    }

    fn entry(&self, index: usize) -> &Entry {
        // reason: work indices are minted only for occupied slots and consumed before reuse.
        occupied(&self.entries, index)
    }

    fn promote(&mut self, root: usize, updates: &mut Updates) -> Result<(), Error> {
        let start = updates.statuses.len();
        self.stack.push(root);
        // Bound: drain the root and each slot leaving Future once, or refuse the root.
        while let Some(current) = self.stack.pop() {
            self.unlock(current);
            self.insertion += 1;
            let conflict =
                self.entry(current).fact.provides().iter().any(|tag| self.provider(tag).is_some());
            if conflict {
                // reason: pending slots have been removed from the future set by unlock.
                let entry = take(&mut self.entries, &mut self.status, &mut self.indices, current);
                if current == root {
                    self.discard_pending();
                    return Err(Error::TemporarilyBanned);
                }
                updates.statuses.push((*entry.fact.hash(), TransactionStatus::Invalid));
            } else {
                self.make_ready(current, updates);
            }
        }
        let mut failed = start + 1;
        for index in start + 1..updates.statuses.len() {
            let window = updates
                .statuses
                .get_mut(failed..=index)
                .expect("the failed count never passes the status index");
            if matches!(window.last(), Some((_, TransactionStatus::Invalid))) {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the window holds the status at index, so a rotation of one is within its length"
                )]
                window.rotate_right(1);
                failed += 1;
            }
        }
        Ok(())
    }

    fn make_ready(&mut self, current: usize, updates: &mut Updates) {
        let requires = self.entry(current).fact.requires().len();
        for required in 0..requires {
            let tag = self
                .entry(current)
                .fact
                .requires()
                .get(required)
                .expect("a required tag below the requirement count");
            if let Some(provider) = self.provider(tag) {
                self.has_dependencies = true;
                let order = self
                    .entries
                    .iter()
                    .flatten()
                    .flat_map(|entry| &entry.dependencies)
                    .filter(|dependency| dependency.provider == provider)
                    .count();
                // reason: current remains occupied until this transition completes.
                occupied_mut(&mut self.entries, current).dependencies.push(Dependency {
                    provider,
                    order,
                    work: None,
                });
            }
        }
        let insertion = self.insertion;
        // reason: current remains occupied until this transition completes.
        occupied_mut(&mut self.entries, current).stage = Stage::Ready(insertion);
        self.indices.promoted(&self.entries, current, insertion);
        self.status.ready += 1;
        self.status.ready_bytes += self.entry(current).fact.transaction().encoded_len();
        updates.statuses.push((*self.entry(current).fact.hash(), TransactionStatus::Ready));
    }

    fn unlock(&mut self, provider: usize) {
        let fact = Arc::clone(&self.entry(provider).fact);
        for provided in fact.provides() {
            self.satisfy_tag(provided);
            // reason: ordered tag groups and depth-first promotion retain the SDK's traversal.
            self.stack.append(&mut self.group);
        }
    }

    fn satisfy_tag(&mut self, provided: &[u8]) {
        self.group.clear();
        if self.status.future == 0 {
            return;
        }
        for (index, slot) in self.entries.iter_mut().enumerate() {
            let Some(entry) = slot else { continue };
            if !matches!(entry.stage, Stage::Future) {
                continue;
            }
            let matching = entry.missing.iter().position(|required| {
                entry.fact.requires().get(*required).expect("a missing tag names a requirement")
                    == provided
            });
            if let Some(matching) = matching {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "matching is a position found in this entry's missing list"
                )]
                let _ = entry.missing.swap_remove(matching);
                if entry.missing.is_empty() {
                    remove_from_status(&mut self.status, entry);
                    entry.stage = Stage::Pending;
                    self.group.push(index);
                }
            }
        }
        let entries = &self.entries;
        // reason: group contains only occupied, newly pending slots.
        self.group.sort_unstable_by_key(|index| occupied(entries, *index).rank());
    }

    fn discard_pending(&mut self) {
        #[expect(clippy::disallowed_methods, reason = "the full range cannot be out of bounds")]
        let pending = self.stack.drain(..);
        for index in pending {
            drop(take(&mut self.entries, &mut self.status, &mut self.indices, index));
        }
    }

    fn reset_edges(&mut self) {
        self.selected.fill(false);
        self.group.clear();
        if !self.has_dependencies {
            return;
        }
        for dependency in
            self.entries.iter_mut().flatten().flat_map(|entry| &mut entry.dependencies)
        {
            dependency.work = NonZeroUsize::new(dependency.order + 1);
        }
    }

    fn unlock_positions(
        &self,
        index: usize,
        provider: usize,
    ) -> impl Iterator<Item = (NonZeroUsize, usize)> {
        self.entry(index)
            .dependencies
            .iter()
            .enumerate()
            .filter(move |(_, dependency)| dependency.provider == provider)
            .filter_map(|(edge, dependency)| dependency.work.map(|order| (order, edge)))
    }

    fn detach_edges(&mut self, index: usize) {
        for position in 0..self.entry(index).dependencies.len() {
            let slot = self
                .entry(index)
                .dependencies
                .get(position)
                .expect("a dependency below the dependency count");
            let provider = slot.provider;
            if flag(&self.selected, provider) || slot.work.is_none() {
                continue;
            }
            let removed = self
                .entry(index)
                .dependencies
                .iter()
                .filter(|dependency| dependency.provider == provider && dependency.work.is_some())
                .count();
            let remaining = self
                .entries
                .iter()
                .flatten()
                .flat_map(|entry| &entry.dependencies)
                .filter(|dependency| dependency.provider == provider && dependency.work.is_some())
                .count()
                - removed;
            let mut edges = BinaryHeap::from(mem::take(&mut self.edges));
            for (child, entry) in self.entries.iter().enumerate() {
                if entry.is_some()
                    && child != index
                    && let Some((order, edge)) = self.unlock_positions(child, provider).max()
                {
                    edges.push((order, child, edge));
                }
            }
            self.refill(index, provider, remaining, &mut edges);
            self.edges = edges.into_vec();
            self.edges.clear();
        }
    }

    fn refill(
        &mut self,
        index: usize,
        provider: usize,
        remaining: usize,
        edges: &mut BinaryHeap<(NonZeroUsize, usize, usize)>,
    ) {
        // Bound: clear one position for this entry and provider until none remain.
        while let Some((order, edge)) = self.unlock_positions(index, provider).min() {
            // reason: index remains occupied for the whole staged removal.
            dependency_mut(&mut self.entries, index, edge).work = None;
            if order.get() <= remaining {
                // reason: each removed position below the final length has a surviving tail edge.
                let (_, child, child_edge) =
                    edges.pop().expect("an unlock edge filling the removed position");
                // reason: heap positions refer to occupied transactions and their existing dependencies.
                dependency_mut(&mut self.entries, child, child_edge).work = Some(order);
                if let Some((next_order, next_edge)) = self.unlock_positions(child, provider).max()
                {
                    edges.push((next_order, child, next_edge));
                }
            }
        }
    }

    fn child(&self, provider: usize) -> Option<usize> {
        let mut best = None;
        for (index, slot) in self.entries.iter().enumerate() {
            let Some(entry) = slot else { continue };
            if flag(&self.selected, index) || !matches!(entry.stage, Stage::Ready(_)) {
                continue;
            }
            let order = entry
                .dependencies
                .iter()
                .filter(|dependency| dependency.provider == provider)
                .filter_map(|dependency| dependency.work)
                .max()
                .map(|order| (order, index));
            best = best.max(order);
        }
        best.map(|(_, index)| index)
    }

    fn select_subtree(&mut self, root: usize) {
        mark(&mut self.selected, root);
        self.group.push(root);
        if !self.has_dependencies {
            return;
        }
        self.detach_edges(root);
        self.stack.push(root);
        // Bound: push each child once and pop spent parents until the stack empties.
        while let Some(&parent) = self.stack.last() {
            if let Some(child) = self.child(parent) {
                mark(&mut self.selected, child);
                self.detach_edges(child);
                self.group.push(child);
                self.stack.push(child);
            } else {
                let _ = self.stack.pop();
            }
        }
    }

    fn commit_edges(&mut self) {
        if !self.has_dependencies {
            return;
        }
        self.has_dependencies = false;
        let selected = &self.selected;
        for entry in self.entries.iter_mut().flatten() {
            entry.dependencies.retain_mut(|dependency| commit(dependency, selected));
            self.has_dependencies |= !entry.dependencies.is_empty();
        }
    }

    fn drop_selected(&mut self, updates: &mut Updates) {
        #[expect(clippy::disallowed_methods, reason = "the full range cannot be out of bounds")]
        let removed = self.group.drain(..);
        for index in removed {
            // reason: the removal traversal records each occupied slot once.
            let entry = take(&mut self.entries, &mut self.status, &mut self.indices, index);
            updates.statuses.push((*entry.fact.hash(), TransactionStatus::Dropped));
        }
        self.commit_edges();
    }

    /// Selects `hashes` and the transactions that need them into the group, in the order the
    /// SDK removes them.
    fn select(&mut self, hashes: &[H256]) {
        self.reset_edges();
        for hash in hashes.iter().rev() {
            if let Some(index) = self.slot(hash)
                && matches!(self.entry(index).stage, Stage::Ready(_))
                && !flag(&self.selected, index)
            {
                self.select_subtree(index);
            }
        }
        for hash in hashes {
            if let Some(index) = self.slot(hash)
                && matches!(self.entry(index).stage, Stage::Future)
                && !flag(&self.selected, index)
            {
                self.select_subtree(index);
            }
        }
    }

    fn enforce_limits(&mut self, changes: &mut Changes) {
        // Bound: each eviction removes at least one entry until both queues fit.
        loop {
            let status = self.status();
            let worst = if self.ready_limit.is_exceeded(status.ready, status.ready_bytes) {
                self.indices.worst_ready(&self.entries)
            } else if self.future_limit.is_exceeded(status.future, status.future_bytes) {
                self.entries
                    .iter()
                    .enumerate()
                    .filter_map(future_candidate)
                    .min()
                    .map(|(_, index)| index)
            } else {
                break;
            };
            // reason: an exceeded queue contains at least one entry of that queue.
            let worst = worst.expect("an entry exceeding its queue limit");
            if !self.has_dependencies || matches!(self.entry(worst).stage, Stage::Future) {
                let entry = take(&mut self.entries, &mut self.status, &mut self.indices, worst);
                changes.updates.statuses.push((*entry.fact.hash(), TransactionStatus::Dropped));
            } else {
                self.reset_edges();
                self.select_subtree(worst);
                self.drop_selected(&mut changes.updates);
            }
        }
    }

    fn select_pruned(&mut self, tag: &[u8]) {
        if let Some(provider) =
            self.provider(tag).filter(|provider| !flag(&self.selected, *provider))
        {
            self.stack.push(provider);
        }
        // Bound: pop the root, then each parent freed by its last child, until empty.
        while let Some(index) = self.stack.pop() {
            mark(&mut self.selected, index);
            self.detach_edges(index);
            self.group.push(index);
            let dependencies = &occupied(&self.entries, index).dependencies;
            for (required, dependency) in dependencies.iter().enumerate() {
                let parent = dependency.provider;
                // reason: the SDK's repeated unlock edges release a parent only at the last tag.
                let repeated =
                    dependencies.iter().skip(required + 1).any(|later| later.provider == parent);
                if flag(&self.selected, parent) || repeated {
                    continue;
                }
                if self.unlocked(parent) {
                    self.stack.push(parent);
                }
            }
        }
    }

    fn unlocked(&self, parent: usize) -> bool {
        self.entries.iter().enumerate().all(|(child, entry)| {
            flag(&self.selected, child)
                || entry.as_ref().is_none_or(|entry| {
                    !matches!(entry.stage, Stage::Ready(_))
                        || !entry
                            .dependencies
                            .iter()
                            .any(|dependency| dependency.provider == parent)
                })
        })
    }

    fn take_pruned<F: FnMut(Arc<Valid>)>(&mut self, mut observe: F) {
        #[expect(clippy::disallowed_methods, reason = "the full range cannot be out of bounds")]
        let pruned = self.group.drain(..);
        for index in pruned {
            // reason: the traversal records each ready slot once, before any slot is removed.
            let entry = take(&mut self.entries, &mut self.status, &mut self.indices, index);
            observe(entry.fact);
        }
        self.commit_edges();
    }
}

pub(crate) mod ready;

#[cfg(test)]
mod tests;
