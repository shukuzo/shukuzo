use std::sync::Arc;
use std::time::Instant;

use sc_transaction_pool::{PoolLimit, TimedTransactionSource};
use sc_transaction_pool_api::error::Error;
use shukuzo_core::memory::{Budget, Charge};
use sp_core::H256;
use sp_runtime::transaction_validity::TransactionSource;

use crate::pool::Transaction;
use crate::pool::validation::{Completed, Validated};

// reason: grow from Vec's small allocation as entries arrive, never from configured capacity.
const INITIAL_ENTRIES: usize = 4;
const ENTRY_BYTES: usize = size_of::<Option<Entry>>() + 2 * size_of::<usize>();

const _: () = assert!(
    size_of::<Entry>()
        == size_of::<Arc<Transaction>>()
            + size_of::<TimedTransactionSource>()
            + size_of::<Option<u64>>()
            + size_of::<u64>()
            + size_of::<Vec<Validated>>()
            + size_of::<Charge>(),
    "an entry is its fields with no padding",
);

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Order {
    pending: bool,
    priority: Option<u64>,
    time: Instant,
    hash: H256,
}

pub(crate) struct Entry {
    pub transaction: Arc<Transaction>,
    pub source: TimedTransactionSource,
    pub priority: Option<u64>,
    pub validated_at: u64,
    pub validations: Vec<Validated>,
    pub charge: Charge,
}

impl Entry {
    pub(crate) fn try_new(
        transaction: Arc<Transaction>,
        source: TransactionSource,
        now: Instant,
        contexts: usize,
        budget: &Arc<Budget>,
    ) -> Result<Self, Error> {
        let Ok(charge) = budget.charge(contexts * size_of::<Validated>()) else {
            return Err(Error::ImmediatelyDropped);
        };
        Ok(Self {
            transaction,
            source: TimedTransactionSource { source, timestamp: Some(now) },
            priority: None,
            validated_at: 0,
            validations: Vec::with_capacity(contexts),
            charge,
        })
    }

    pub(crate) fn source(&self) -> TransactionSource {
        self.source.source
    }

    pub(crate) fn transaction(&self) -> &Arc<Transaction> {
        &self.transaction
    }
    pub(crate) fn uncertain(&self, contexts: usize) -> bool {
        self.validations.len() < contexts
            || self.validations.iter().any(|validation| {
                matches!(
                    validation.result(),
                    Err(sp_runtime::transaction_validity::TransactionValidityError::Unknown(_))
                )
            })
    }
    pub(crate) fn remember(&mut self, validation: Validated) -> Result<(), Error> {
        let found = self.validations.iter_mut().find(|previous| {
            previous.at() == validation.at() && previous.source() == validation.source()
        });
        if let Some(previous) = found {
            *previous = validation;
            return Ok(());
        }
        if self.validations.len() == self.validations.capacity() {
            let old = self.validations.capacity();
            let capacity = (old + 1).next_power_of_two().max(INITIAL_ENTRIES);
            let Ok(()) = self.charge.grow(capacity * size_of::<Validated>()) else {
                return Err(Error::ImmediatelyDropped);
            };
            let mut validations = Vec::with_capacity(capacity);
            validations.append(&mut self.validations);
            self.validations = validations;
            self.charge.shrink(old * size_of::<Validated>());
        }
        self.validations.push(validation);
        Ok(())
    }

    fn order(&self) -> Order {
        // reason: try_new sets the timestamp, and admission finishes before the next mutation.
        let time = self.source.timestamp.expect("a submitted transaction's time");
        // reason: the SDK protects pending priorities from capacity replacement.
        Order {
            pending: self.priority.is_none(),
            priority: self.priority,
            time,
            hash: self.transaction.hash,
        }
    }

    fn bytes(&self) -> usize {
        self.transaction.encoded_len()
    }
}

pub(crate) struct Removed {
    pub entries: Vec<Entry>,
    #[expect(dead_code, reason = "keeps the removed entries buffer charged for its lifetime")]
    pub charge: Charge,
}

pub(crate) struct Entries {
    entries: Vec<Option<Entry>>,
    by_hash: Vec<usize>,
    /// The occupied slots in admission order followed by the free slots.
    order: Vec<usize>,
    bytes: usize,
    limit: PoolLimit,
    budget: Arc<Budget>,
    charge: Charge,
}

impl Entries {
    pub(crate) fn try_new(
        limit: PoolLimit,
        budget: Arc<Budget>,
    ) -> Result<Self, crate::pool::PoolError> {
        let Some(_) = limit
            .count
            .checked_mul(ENTRY_BYTES)
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
        else {
            return Err(crate::pool::PoolError::LimitOverflow);
        };
        let charge = budget.charge(size_of::<Self>())?;
        Ok(Self {
            entries: Vec::new(),
            by_hash: Vec::new(),
            order: Vec::new(),
            bytes: 0,
            limit,
            budget,
            charge,
        })
    }

    pub(crate) fn contains(&self, hash: &H256) -> bool {
        self.hash_index(hash).is_some()
    }

    pub(crate) fn len(&self) -> usize {
        self.by_hash.len()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Entry> + Clone {
        self.order.iter().take(self.len()).map(|slot| self.occupied(*slot))
    }

    pub(crate) fn hashes(&self) -> impl ExactSizeIterator<Item = &H256> {
        self.by_hash.iter().map(|slot| &self.occupied(*slot).transaction.hash)
    }

    pub(crate) fn entry(&self, hash: &H256) -> Option<&Entry> {
        self.slot(hash).map(|slot| self.occupied(slot))
    }
    pub(crate) fn full(&self, additional_bytes: usize) -> bool {
        self.len() == self.limit.count || additional_bytes > self.limit.total_bytes - self.bytes()
    }
    pub(crate) fn removed(&self, count: usize) -> Result<Removed, Error> {
        let Ok(charge) = self.budget.charge(count * size_of::<Entry>()) else {
            return Err(Error::ImmediatelyDropped);
        };
        Ok(Removed { entries: Vec::with_capacity(count), charge })
    }
    pub(crate) fn entry_mut(&mut self, hash: &H256) -> Option<&mut Entry> {
        let slot = self.slot(hash)?;
        self.entries.get_mut(slot).and_then(Option::as_mut)
    }
    pub(crate) fn remember_answers(&mut self, ordered: &[&(H256, Completed)]) {
        for entry in self.entries.iter_mut().flatten() {
            let hash = &entry.transaction.hash;
            let Ok(index) = ordered.binary_search_by_key(hash, |(hash, _)| *hash) else {
                continue;
            };
            let (_, answer) = ordered.get(index).expect("the binary search found an answer");
            if let Ok(validated) = answer.clone().validated() {
                // reason: a refused charge leaves the runtime answer undetermined for this view.
                entry.remember(validated).unwrap_or(());
            }
        }
    }
    pub(crate) fn rechecked(&mut self, number: u32, ordered: &[(H256, bool)]) {
        for entry in self.entries.iter_mut().flatten() {
            let hash = &entry.transaction.hash;
            if ordered.binary_search_by_key(hash, |(hash, _)| *hash).is_ok() {
                entry.validated_at = u64::from(number);
            }
        }
    }

    pub(crate) fn insert(&mut self, entry: Entry) -> Result<Removed, Error> {
        if self.contains(&entry.transaction.hash) {
            return Err(Error::AlreadyImported(Box::new(entry.transaction.hash)));
        }
        if self.limit.count == 0 || entry.bytes() > self.limit.total_bytes {
            return Err(Error::ImmediatelyDropped);
        }
        if !self.full(entry.bytes()) {
            let removed = self.removed(0)?;
            self.reserve()?;
            self.push(entry);
            return Ok(removed);
        }
        let Some(priority) = entry.priority else { return Err(Error::ImmediatelyDropped) };
        let Ok(_workspace_guard) = self.budget.charge(self.len() * size_of::<usize>()) else {
            return Err(Error::ImmediatelyDropped);
        };
        let mut order = self.by_hash.clone();
        order.sort_unstable_by_key(|index| self.occupied(*index).order());
        let mut removed_bytes = 0;
        let mut count = 0;
        let free = self.limit.total_bytes - self.bytes();
        for index in &order {
            let old = self.occupied(*index);
            let old_order = old.order();
            let outranks = old_order.priority > Some(priority)
                || (old_order.priority == Some(priority) && old_order.time < entry.order().time);
            if old_order.pending || outranks {
                return Err(Error::ImmediatelyDropped);
            }
            removed_bytes += old.bytes();
            count += 1;
            if free + removed_bytes >= entry.bytes() && self.len() + 1 - count <= self.limit.count {
                break;
            }
        }
        if free + removed_bytes < entry.bytes() {
            return Err(Error::ImmediatelyDropped);
        }
        let mut removed = self.removed(count)?;
        for slot in order.get(..count).expect("the count never passes the order length") {
            let hash = self.occupied(*slot).transaction.hash;
            let index = self.hash_index(&hash).expect("the replacement candidate is still indexed");
            removed.entries.push(self.take(index));
        }
        self.push(entry);
        Ok(removed)
    }

    pub(crate) fn remove_into(&mut self, hashes: &[H256], removed: &mut Removed) {
        for hash in hashes {
            if let Some(index) = self.hash_index(hash) {
                removed.entries.push(self.take(index));
            }
        }
    }

    pub(crate) fn retire(&mut self, retained: &[H256]) {
        for entry in self.entries.iter_mut().flatten() {
            entry.validations.retain(|validation| retained.contains(&validation.at()));
        }
    }

    fn occupied(&self, slot: usize) -> &Entry {
        self.entries.get(slot).and_then(Option::as_ref).expect("an indexed mempool entry")
    }

    fn hash_bound(&self, hash: &H256) -> usize {
        self.by_hash.partition_point(|slot| self.occupied(*slot).transaction.hash < *hash)
    }

    fn hash_index(&self, hash: &H256) -> Option<usize> {
        let index = self.hash_bound(hash);
        let slot = *self.by_hash.get(index)?;
        if self.occupied(slot).transaction.hash == *hash { Some(index) } else { None }
    }

    fn slot(&self, hash: &H256) -> Option<usize> {
        self.by_hash.get(self.hash_index(hash)?).copied()
    }

    fn reserve(&mut self) -> Result<(), Error> {
        if self.len() == self.entries.capacity() {
            let old = self.entries.capacity();
            let capacity = old + (self.limit.count - old).min(old.max(INITIAL_ENTRIES));
            let Ok(()) = self.charge.grow(capacity * ENTRY_BYTES) else {
                return Err(Error::ImmediatelyDropped);
            };
            let mut entries = Vec::with_capacity(capacity);
            entries.append(&mut self.entries);
            self.entries = entries;
            let mut by_hash = Vec::with_capacity(capacity);
            by_hash.append(&mut self.by_hash);
            self.by_hash = by_hash;
            let mut order = Vec::with_capacity(capacity);
            order.append(&mut self.order);
            self.order = order;
            self.charge.shrink(old * ENTRY_BYTES);
        }
        Ok(())
    }

    fn push(&mut self, entry: Entry) {
        let index = self.hash_bound(&entry.transaction.hash);
        let incoming = self.len();
        // reason: the free suffix can supply a slot if previous removals left one.
        let slot = match self.order.get(incoming) {
            Some(&slot) => {
                *self.entries.get_mut(slot).expect("a free index names a slot") = Some(entry);
                slot
            }
            None => {
                let slot = self.entries.len();
                self.entries.push(Some(entry));
                self.order.push(slot);
                slot
            }
        };
        self.bytes += self.occupied(slot).bytes();
        #[expect(
            clippy::disallowed_methods,
            reason = "the partition position is in the hash index"
        )]
        self.by_hash.insert(index, slot);
    }

    fn take(&mut self, index: usize) -> Entry {
        #[expect(clippy::disallowed_methods, reason = "the index was found in the hash list")]
        let slot = self.by_hash.remove(index);
        let order =
            self.order.iter().position(|ordered| *ordered == slot).expect("every slot is ordered");
        #[expect(clippy::disallowed_methods, reason = "the order position was found in the list")]
        let vacant = self.order.remove(order);
        self.order.push(vacant);
        let entry =
            self.entries.get_mut(slot).and_then(Option::take).expect("an indexed mempool entry");
        self.bytes -= entry.bytes();
        entry
    }
}

#[cfg(test)]
mod tests;
