use core::cmp::Reverse;
use std::sync::Arc;

use sc_transaction_pool_api::error::Error;
use sc_transaction_pool_api::{InPoolTransaction as _, PoolStatus};
use shukuzo_core::memory::{Budget, Charge};
use sp_core::H256;

use crate::pool::validation::Valid;

/// Slots sharing one allocation in a ready publication. Root admissions copy only the
/// pages holding the incoming and outgoing transactions.
const PAGE: usize = 256;
const NO_SLOT: usize = usize::MAX;

#[derive(Clone, Copy)]
pub(crate) enum Traversal {
    Independent,
    Dependent,
}

#[derive(Clone)]
pub(crate) struct Row {
    pub fact: Arc<Valid>,
    pub promotion: u64,
}

impl Row {
    fn rank(&self) -> (u64, Reverse<u64>) {
        (*self.fact.priority(), Reverse(self.promotion))
    }
}

const _: () = assert!(
    size_of::<Option<Row>>() == size_of::<Arc<Valid>>() + size_of::<u64>(),
    "a ready slot holds a fact and the order in which it became ready"
);

struct Page {
    slots: Box<[Option<Row>]>,
    charge: Option<Charge>,
}

fn page_bytes(slots: usize) -> usize {
    size_of::<Page>() + 2 * size_of::<usize>() + slots * size_of::<Option<Row>>()
}

pub(crate) struct Ready {
    slots: usize,
    pages: Vec<Arc<Page>>,
    order: Vec<usize>,
    by_hash: Vec<usize>,
    traversal: Traversal,
    status: PoolStatus,
    charge: Charge,
}

impl Ready {
    pub(crate) fn reserve(
        slots: usize,
        capacity: usize,
        status: PoolStatus,
        budget: &Arc<Budget>,
    ) -> Result<Self, Error> {
        let slots = if capacity == 0 { 0 } else { slots };
        let count = slots.div_ceil(PAGE);
        let bytes = size_of::<Self>()
            + 2 * capacity * size_of::<usize>()
            + count * (size_of::<Arc<Page>>() + page_bytes(0))
            + slots * size_of::<Option<Row>>();
        let Ok(charge) = budget.charge(bytes) else { return Err(Error::ImmediatelyDropped) };
        Ok(Self {
            slots,
            pages: Vec::with_capacity(count),
            order: Vec::with_capacity(capacity),
            by_hash: Vec::with_capacity(capacity),
            traversal: Traversal::Independent,
            status,
            charge,
        })
    }

    pub(crate) fn status(&self) -> &PoolStatus {
        &self.status
    }

    pub(crate) fn transactions(&self) -> impl ExactSizeIterator<Item = &Arc<Valid>> {
        self.order.iter().map(|slot| &row(&self.pages, *slot).fact)
    }

    pub(crate) fn at(&self, position: usize) -> Option<(&Arc<Valid>, u64)> {
        let slot = *self.order.get(position)?;
        let row = row(&self.pages, slot);
        Some((&row.fact, row.promotion))
    }

    pub(crate) fn find(&self, hash: &H256) -> Option<(&Arc<Valid>, u64)> {
        let index = self.hash_bound(hash);
        let slot = *self.by_hash.get(index)?;
        let row = row(&self.pages, slot);
        if row.fact.hash() == hash { Some((&row.fact, row.promotion)) } else { None }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.order.capacity()
    }

    pub(crate) fn prepare(&mut self) {
        let used = self.pages.len() * PAGE;
        for start in (used..self.slots).step_by(PAGE) {
            self.pages.push(Arc::new(self.empty_page(start)));
        }
    }

    pub(crate) fn update_status(&mut self, status: PoolStatus) {
        self.status = status;
    }

    /// Reuses all untouched pages and splices the two lists of slot indices.
    pub(crate) fn insert(
        &mut self,
        previous: &Self,
        slot: usize,
        item: Row,
        dropped: Option<&H256>,
    ) -> bool {
        let hash_split = previous.hash_bound(item.fact.hash());
        let (removed, order_index, hash_index) = match dropped {
            Some(hash) => {
                let index = previous.hash_bound(hash);
                let Some(&removed) = previous.by_hash.get(index) else { return false };
                if row(&previous.pages, removed).fact.hash() != hash {
                    return false;
                }
                let Some(order) = previous.order_index(removed) else { return false };
                (removed, order, index)
            }
            None => (NO_SLOT, NO_SLOT, NO_SLOT),
        };
        let order_split = previous.split(*item.fact.priority());
        // reason: the submission reserved the whole draft's budget before modifying the graph.
        for start in (0..self.slots).step_by(PAGE) {
            let index = start / PAGE;
            let old = previous.pages.get(index);
            let edited = index == slot / PAGE || index == removed / PAGE;
            if !edited && let Some(page) = old {
                self.pages.push(Arc::clone(page));
                continue;
            }
            let mut page = self.empty_page(start);
            if let Some(old) = old {
                let (occupied, _) = page
                    .slots
                    .split_at_mut_checked(old.slots.len())
                    .expect("graph slots only grow across admissions");
                #[expect(clippy::disallowed_methods, reason = "the cut uses the source length")]
                occupied.clone_from_slice(&old.slots);
            }
            self.pages.push(Arc::new(page));
        }
        if removed != NO_SLOT {
            *self.draft_slot(removed) = None;
        }
        *self.draft_slot(slot) = Some(item);
        splice(&mut self.order, &previous.order, order_split, slot, order_index);
        splice(&mut self.by_hash, &previous.by_hash, hash_split, slot, hash_index);
        self.traversal = previous.traversal;
        self.seal();
        true
    }

    pub(crate) fn push(&mut self, slot: usize, item: Row) {
        *self.draft_slot(slot) = Some(item);
        self.order.push(slot);
    }

    pub(crate) fn finish(&mut self, traversal: Traversal) {
        self.traversal = traversal;
        self.by_hash.extend_from_slice(&self.order);
        let pages = &self.pages;
        self.by_hash.sort_unstable_by_key(|slot| *row(pages, *slot).fact.hash());
        self.seal();
    }

    fn empty_page(&self, start: usize) -> Page {
        let slots = vec![None; (self.slots - start).min(PAGE)].into_boxed_slice();
        Page { slots, charge: None }
    }

    fn hash_bound(&self, hash: &H256) -> usize {
        self.by_hash.partition_point(|slot| row(&self.pages, *slot).fact.hash() < hash)
    }

    fn split(&self, priority: u64) -> usize {
        if matches!(self.traversal, Traversal::Independent) {
            return self
                .order
                .partition_point(|slot| *row(&self.pages, *slot).fact.priority() >= priority);
        }
        self.transactions().position(|fact| *fact.priority() < priority).unwrap_or(self.order.len())
    }

    fn order_index(&self, slot: usize) -> Option<usize> {
        if matches!(self.traversal, Traversal::Independent) {
            let key = row(&self.pages, slot).rank();
            return self
                .order
                .binary_search_by(|other| key.cmp(&row(&self.pages, *other).rank()))
                .ok();
        }
        self.order.iter().position(|other| *other == slot)
    }

    fn draft_slot(&mut self, slot: usize) -> &mut Option<Row> {
        let page = self.pages.get_mut(slot / PAGE).expect("a page was reserved for every slot");
        let editable = Arc::get_mut(page).expect("a reserved page belongs to this draft");
        editable.slots.get_mut(slot % PAGE).expect("a row was reserved for this slot")
    }

    /// Shared pages already own their reservations. Transfer each new page's charge before
    /// dropping the spare reservations.
    fn seal(&mut self) {
        for page in &mut self.pages {
            if let Some(owned) = Arc::get_mut(page) {
                owned.charge = Some(self.charge.split(page_bytes(owned.slots.len())));
            }
        }
        let fixed = size_of::<Self>()
            + self.pages.capacity() * size_of::<Arc<Page>>()
            + (self.capacity() + self.by_hash.capacity()) * size_of::<usize>();
        self.charge.shrink(self.charge.bytes() - fixed);
    }
}

fn row(pages: &[Arc<Page>], slot: usize) -> &Row {
    pages
        .get(slot / PAGE)
        .and_then(|page| page.slots.get(slot % PAGE))
        .and_then(Option::as_ref)
        .expect("a ready index names a populated slot")
}

fn splice(
    target: &mut Vec<usize>,
    source: &[usize],
    split: usize,
    inserted: usize,
    removed: usize,
) {
    let (before, after) = source.split_at_checked(split).expect("the split belongs to this index");
    copy_except(target, before, removed);
    target.push(inserted);
    let removed_after = removed.checked_sub(split).unwrap_or(NO_SLOT);
    copy_except(target, after, removed_after);
}

fn copy_except(target: &mut Vec<usize>, source: &[usize], skip: usize) {
    if let Some((left, right)) = source.split_at_checked(skip)
        && let Some((_, rest)) = right.split_first()
    {
        target.extend_from_slice(left);
        target.extend_from_slice(rest);
    } else {
        target.extend_from_slice(source);
    }
}
