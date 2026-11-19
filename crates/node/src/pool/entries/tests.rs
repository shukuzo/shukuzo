use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use parity_scale_codec::Encode as _;
use sc_transaction_pool::{Options, PoolLimit};
use sc_transaction_pool_api::error::{Error, IntoPoolError as _};
use sc_transaction_pool_api::{
    ChainEvent, InPoolTransaction as _, MaintainedTransactionPool as _, TransactionPool as _,
};
use shukuzo_core::memory::Budget;
use shukuzo_test_support::generated::development;
use sp_runtime::transaction_validity::TransactionSource;

use crate::pool::entries::{ENTRY_BYTES, Entries, Entry};
use crate::pool::tests::{sdk, transaction};
use crate::pool::validation::tests::Node;
use shukuzo_test_utils::wait::{ANSWER, eventually};

impl Entries {
    fn remove(&mut self, hashes: &[sp_core::H256]) -> Result<crate::pool::entries::Removed, Error> {
        let count = self.iter().filter(|entry| hashes.contains(&entry.transaction.hash)).count();
        let mut removed = self.removed(count)?;
        self.remove_into(hashes, &mut removed);
        Ok(removed)
    }
}

fn now() -> Instant {
    #[expect(clippy::disallowed_methods, reason = "supply one monotonic time to the ledger")]
    Instant::now()
}

fn new(count: usize, bytes: usize) -> (Entries, Arc<Budget>) {
    let budget = Arc::new(Budget::new(4 << 20).unwrap());
    (Entries::new(PoolLimit { count, total_bytes: bytes }, Arc::clone(&budget)).unwrap(), budget)
}

fn entry(id: u32, priority: Option<u64>, at: Instant, budget: &Arc<Budget>) -> Entry {
    let mut entry = Entry::new(
        transaction(development::extrinsic(id)),
        TransactionSource::External,
        at,
        0,
        budget,
    )
    .unwrap();
    entry.priority = priority;
    entry
}

#[test]
fn count_capacity_replaces_lower_priority_and_keeps_older_equal_priority() {
    let (mut entries, budget) = new(2, 1024);
    let time = now();
    for id in 1..=2 {
        assert!(
            entries
                .insert(entry(
                    id,
                    Some(u64::from(id)),
                    time + Duration::from_millis(u64::from(id)),
                    &budget
                ))
                .unwrap()
                .entries
                .is_empty()
        );
    }
    let removed =
        entries.insert(entry(3, Some(3), time + Duration::from_millis(3), &budget)).unwrap();
    assert_eq!(
        removed.entries.iter().map(|entry| entry.transaction.hash).collect::<Vec<_>>(),
        [sdk::hash(&development::extrinsic(1))]
    );
    assert!(matches!(
        entries.insert(entry(4, Some(2), time + Duration::from_millis(4), &budget)),
        Err(Error::ImmediatelyDropped)
    ));
    assert_eq!(entries.len(), 2);
    assert_eq!(entries.bytes(), 2 * development::extrinsic(1).encoded_size());
    assert!(entries.contains(&sdk::hash(&development::extrinsic(2))));
    assert!(entries.contains(&sdk::hash(&development::extrinsic(3))));
    assert!(matches!(
        entries.insert(entry(3, Some(4), time, &budget)),
        Err(Error::AlreadyImported(_))
    ));
}

#[test]
fn byte_capacity_removes_only_the_lowest_priority_prefix_that_fits() {
    let size = development::extrinsic(1).encoded_size();
    let (mut entries, budget) = new(10, 3 * size);
    let time = now();
    for id in 1..=3 {
        drop(entries.insert(entry(id, Some(u64::from(id)), time, &budget)).unwrap());
    }
    let data = sp_runtime::OpaqueExtrinsic::from_bytes(&vec![1u8; 2 * size - 1].encode()).unwrap();
    assert_eq!(data.encoded_size(), 2 * size);
    let mut next =
        Entry::new(transaction(data), TransactionSource::Local, time, 0, &budget).unwrap();
    next.priority = Some(4);
    let removed = entries.insert(next).unwrap();
    assert_eq!(
        removed.entries.iter().map(|entry| entry.priority).collect::<Vec<_>>(),
        [Some(1), Some(2)]
    );
    assert_eq!(entries.len(), 2);
    assert_eq!(entries.bytes(), 3 * size);
    assert!(entries.iter().any(|entry| entry.source() == TransactionSource::Local));
}

#[test]
fn failed_replacement_leaves_every_existing_owner_and_byte_count_intact() {
    let size = development::extrinsic(1).encoded_size();
    let (mut entries, budget) = new(10, 3 * size);
    let time = now();
    for (id, priority) in [(1, 1), (2, 100), (3, 200)] {
        drop(entries.insert(entry(id, Some(priority), time, &budget)).unwrap());
    }
    let before: Vec<_> = entries.iter().map(|entry| entry.transaction.hash).collect();
    let data = sp_runtime::OpaqueExtrinsic::from_bytes(&vec![1u8; 2 * size - 1].encode()).unwrap();
    let mut next = Entry::new(
        transaction(data),
        TransactionSource::External,
        time + Duration::from_secs(1),
        0,
        &budget,
    )
    .unwrap();
    next.priority = Some(50);
    assert!(matches!(entries.insert(next), Err(Error::ImmediatelyDropped)));
    assert_eq!(entries.iter().map(|entry| entry.transaction.hash).collect::<Vec<_>>(), before);
    assert_eq!(entries.bytes(), 3 * size);
    assert!(matches!(
        entries.insert(entry(5, None, time, &budget)),
        Err(Error::ImmediatelyDropped)
    ));
    let charge = budget.charge(budget.remaining_shared()).unwrap();
    assert!(matches!(
        entries.insert(entry(6, Some(1000), time, &budget)),
        Err(Error::ImmediatelyDropped)
    ));
    drop(charge);
    assert_eq!(entries.iter().map(|entry| entry.transaction.hash).collect::<Vec<_>>(), before);
}

#[test]
fn zero_capacity_and_oversized_transactions_are_refused_without_an_owner() {
    let time = now();
    for (count, bytes) in [(0, 1024), (10, 0), (10, 1)] {
        let (mut entries, budget) = new(count, bytes);
        let next = entry(1, Some(1), time, &budget);
        let held = Arc::downgrade(&next.transaction);
        assert!(matches!(entries.insert(next), Err(Error::ImmediatelyDropped)));
        assert!(held.upgrade().is_none());
        assert_eq!(entries.len(), 0);
        assert_eq!(entries.bytes(), 0);
    }
}

#[test]
fn capacity_replacement_does_not_discard_pending_validation() {
    let (mut entries, budget) = new(1, 1024);
    let time = now();
    drop(entries.insert(entry(1, None, time, &budget)).unwrap());
    assert!(matches!(
        entries.insert(entry(2, Some(u64::MAX), time + Duration::from_secs(1), &budget)),
        Err(Error::ImmediatelyDropped)
    ));
    assert!(entries.contains(&sdk::hash(&development::extrinsic(1))));
    assert_eq!(entries.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_count_replacement_and_duplicate_answers_match_the_sdk_pool() {
    let node = Node::new();
    let rows = [(1, 1), (2, 3), (3, 2), (4, 3), (5, 0), (6, 4), (7, 3)]
        .map(|(id, priority)| (id, sdk::validity(priority, &[], &[u8::try_from(id).unwrap()])));
    let mut options = Options::default();
    options.ready.count = 3;
    options.future.count = 0;
    let pool = node.sdk(options.clone());
    let at = node.runtime_table(&rows);
    tokio::time::timeout(
        ANSWER,
        pool.maintain(ChainEvent::NewBestBlock { hash: at, tree_route: None }),
    )
    .await
    .unwrap();
    let (mut entries, budget) =
        new(options.total_count(), options.ready.total_bytes + options.future.total_bytes);
    let time = now();
    for (index, &(id, ref validity)) in
        rows.iter().enumerate().chain(core::iter::once((1, &rows[1])))
    {
        let expected = tokio::time::timeout(
            ANSWER,
            pool.submit_one(at, TransactionSource::External, development::extrinsic(id)),
        )
        .await
        .unwrap();
        let actual = entries.insert(entry(
            id,
            Some(validity.as_ref().unwrap().priority),
            time + Duration::from_millis(index as u64 + 1),
            &budget,
        ));
        match (actual, expected) {
            (Ok(_), Ok(hash)) => assert_eq!(hash, sdk::hash(&development::extrinsic(id))),
            (Err(actual), Err(expected)) => {
                assert_eq!(actual.to_string(), expected.into_pool_error().unwrap().to_string())
            }
            (Ok(_), Err(error)) => panic!("native ledger admitted {id}; SDK refused {error}"),
            (Err(error), Ok(_)) => panic!("native ledger refused {id}: {error}; SDK admitted it"),
        }
        let mut expected: Vec<_> = pool.ready().map(|entry| *entry.hash()).collect();
        let mut actual: Vec<_> = entries.iter().map(|entry| entry.transaction.hash).collect();
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }
    drop((pool, entries));
    node.shutdown().await;
}

#[test]
fn entry_growth_is_charged_and_owners_return_after_each_removal() {
    let time = now();
    for count in [16, 64, 256] {
        let (mut entries, budget) = new(count, 1 << 20);
        let mut owners = Vec::new();
        for id in 0..count {
            let next = entry(id as u32, Some(1), time, &budget);
            owners.push(Arc::downgrade(&next.transaction));
            let old = entries.entries.capacity();
            let remaining = budget.remaining_shared();
            let before = shukuzo_test_utils::allocations::thread().unwrap();
            drop(entries.insert(next).unwrap());
            let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
            if old != entries.entries.capacity() {
                assert!(
                    allocated.bytes as usize
                        <= remaining - budget.remaining_shared() + old * ENTRY_BYTES
                );
            }
            assert_eq!(
                entries.charge.bytes(),
                size_of::<Entries>() + entries.entries.capacity() * ENTRY_BYTES
            );
        }
        let hashes: Vec<_> = entries.iter().map(|entry| entry.transaction.hash).collect();
        let removed = entries.remove(&hashes).unwrap();
        assert_eq!(removed.entries.len(), count);
        assert!(owners.iter().all(|owner| owner.upgrade().is_some()));
        drop(removed);
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
        let empty = budget.remaining_shared();
        for id in 0..count {
            let next = entry(id as u32, Some(1), time, &budget);
            let hash = next.transaction.hash;
            drop(entries.insert(next).unwrap());
            drop(entries.remove(&[hash]).unwrap());
            assert_eq!(budget.remaining_shared(), empty);
        }
        drop(entries);
        assert_eq!(budget.remaining_shared(), budget.limit());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retiring_validation_contexts_releases_pins_and_keeps_the_canonical_extrinsic() {
    let mut node = Node::new();
    let first = node.at(node.runtime(Some(sdk::validity(1, &[], &[10])), 3));
    let second = node.at(node.runtime(Some(sdk::validity(2, &[], &[10])), 3));
    let held_a = Arc::downgrade(&first);
    let held_b = Arc::downgrade(&second);
    let hash_b = second.block().hash;
    let queue = node.queue();
    let budget = Arc::clone(queue.budget());
    let mut entries =
        Entries::new(PoolLimit { count: 4, total_bytes: 1024 }, Arc::clone(&budget)).unwrap();
    let transaction = transaction(development::extrinsic(37));
    let hash = transaction.hash;
    let canonical = Arc::downgrade(&transaction);
    let mut next =
        Entry::new(Arc::clone(&transaction), TransactionSource::External, now(), 0, &budget)
            .unwrap();
    for at in [Arc::clone(&first), Arc::clone(&second)] {
        let completed = tokio::time::timeout(
            ANSWER,
            crate::pool::validation::Validation::wait(
                queue.validate(&transaction, TransactionSource::External, at).unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let completed = match completed.validated() {
            Ok(validated) => validated,
            Err(_) => panic!("the runtime returns valid transactions"),
        };
        next.remember(completed.clone()).unwrap();
        next.remember(completed).unwrap();
    }
    assert_eq!(next.validations.len(), 2);
    next.priority = Some(1);
    drop(entries.insert(next).unwrap());
    assert!(Arc::ptr_eq(entries.entry_mut(&hash).unwrap().transaction(), &transaction));
    drop((transaction, first, second));
    entries.retire(&[hash_b]);
    eventually(
        "retired validation pin released",
        ANSWER,
        || format!("{} retired validation references remain", held_a.strong_count()),
        node.died(),
        async || held_a.upgrade().is_none(),
    )
    .await;
    assert!(held_b.upgrade().is_some());
    assert!(canonical.upgrade().is_some());
    assert_eq!(entries.entry_mut(&hash).unwrap().validations.len(), 1);
    assert_eq!(queue.calls(), 2);
    entries.retire(&[]);
    eventually(
        "last validation pin released",
        ANSWER,
        || format!("{} validation references remain", held_b.strong_count()),
        node.died(),
        async || held_b.upgrade().is_none(),
    )
    .await;
    assert!(canonical.upgrade().is_some());
    let removed = entries.remove(&[hash]).unwrap();
    assert!(canonical.upgrade().is_some());
    drop(removed);
    eventually(
        "canonical extrinsic released",
        ANSWER,
        || format!("{} canonical transaction references remain", canonical.strong_count()),
        node.died(),
        async || canonical.upgrade().is_none(),
    )
    .await;
    drop((entries, queue));
    eventually(
        "entry metadata released",
        ANSWER,
        || format!("{} of {} metadata bytes available", budget.remaining_shared(), budget.limit()),
        node.died(),
        async || budget.remaining_shared() == budget.limit(),
    )
    .await;
    node.shutdown().await;
}
