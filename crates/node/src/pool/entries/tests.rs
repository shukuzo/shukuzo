use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use parity_scale_codec::Encode as _;
use sc_transaction_pool::PoolLimit;
use sc_transaction_pool_api::error::Error;
use shukuzo_core::memory::Budget;
use shukuzo_test_support::generated::development;
use sp_runtime::transaction_validity::TransactionSource;

use crate::pool::entries::{Entries, Entry};
use crate::pool::tests::{sdk, transaction};
use crate::pool::validation::tests::Node;

impl Entries {
    fn remove(&mut self, hashes: &[sp_core::H256]) -> Result<crate::pool::entries::Removed, Error> {
        let count = self.iter().filter(|entry| hashes.contains(&entry.transaction.hash)).count();
        let mut removed = Self::removed(count, &self.budget)?;
        self.remove_into(hashes, &mut removed);
        Ok(removed)
    }
}

fn now() -> Instant {
    #[expect(clippy::disallowed_methods, reason = "supply one monotonic time to the ledger")]
    Instant::now()
}

fn new(count: usize, bytes: usize) -> (Entries, Arc<Budget>) {
    let budget = Arc::new(Budget::try_new(4 << 20).unwrap());
    (
        Entries::try_new(
            PoolLimit { count, total_bytes: bytes },
            Arc::clone(&budget),
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .unwrap(),
        budget,
    )
}

fn entry(id: u32, priority: Option<u64>, at: Instant, budget: &Arc<Budget>) -> Entry {
    let mut entry = Entry::try_new(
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
    let inventory = |entries: &Entries| {
        assert_eq!(entries.len(), 2);
        assert_eq!(entries.bytes(), 2 * development::extrinsic(1).encoded_size());
        assert!(entries.contains(&sdk::hash(&development::extrinsic(2))));
        assert!(entries.contains(&sdk::hash(&development::extrinsic(3))));
    };
    inventory(&entries);
    assert!(matches!(
        entries.insert(entry(3, Some(4), time, &budget)),
        Err(Error::AlreadyImported(hash)) if hash.downcast_ref::<sp_core::H256>() == Some(&sdk::hash(&development::extrinsic(3)))
    ));
    inventory(&entries);
}

#[test]
fn failed_replacement_leaves_every_existing_owner_and_byte_count_intact() {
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

    let (mut entries, budget) = new(1, 1024);
    drop(entries.insert(entry(1, None, time, &budget)).unwrap());
    assert!(matches!(
        entries.insert(entry(2, Some(u64::MAX), time + Duration::from_secs(1), &budget)),
        Err(Error::ImmediatelyDropped)
    ));
    assert!(entries.contains(&sdk::hash(&development::extrinsic(1))));
    assert_eq!(entries.len(), 1);

    let size = development::extrinsic(1).encoded_size();
    let (mut entries, budget) = new(10, 3 * size);
    for (id, priority) in [(1, 1), (2, 100), (3, 200)] {
        drop(entries.insert(entry(id, Some(priority), time, &budget)).unwrap());
    }
    let before: Vec<_> = entries.iter().map(|entry| entry.transaction.hash).collect();
    let data = sp_runtime::OpaqueExtrinsic::from_bytes(&vec![1_u8; 2 * size - 1].encode()).unwrap();
    assert_eq!(data.encoded_size(), 2 * size);
    let mut next = Entry::try_new(
        transaction(data.clone()),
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
    let charge = budget.charge(budget.remaining()).unwrap();
    assert!(matches!(
        entries.insert(entry(6, Some(1000), time, &budget)),
        Err(Error::ImmediatelyDropped)
    ));
    drop(charge);
    assert_eq!(entries.iter().map(|entry| entry.transaction.hash).collect::<Vec<_>>(), before);
    drop(entries);
    let (mut entries, budget) = new(10, 3 * size);
    for id in 1..=3 {
        drop(entries.insert(entry(id, Some(u64::from(id)), time, &budget)).unwrap());
    }
    let mut next =
        Entry::try_new(transaction(data), TransactionSource::Local, time, 0, &budget).unwrap();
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
fn entry_growth_is_charged_and_owners_return_after_each_removal() {
    let time = now();
    for count in [16, 64, 256] {
        let (mut entries, budget) = new(count, 1 << 20);
        let mut owners = Vec::new();
        for id in 0..count {
            let next = entry(id as u32, Some(1), time, &budget);
            owners.push(Arc::downgrade(&next.transaction));
            let old = entries.entries.capacity();
            let remaining = budget.remaining();
            let before = shukuzo_test_utils::allocations::thread().unwrap();
            drop(entries.insert(next).unwrap());
            let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
            if old != entries.entries.capacity() {
                assert!(
                    allocated.bytes as usize
                        <= remaining - budget.remaining() + old * crate::pool::entries::ENTRY_BYTES
                );
            }
            assert_eq!(
                entries.charge.bytes(),
                size_of::<Entries>()
                    + entries.entries.capacity() * crate::pool::entries::ENTRY_BYTES
            );
        }
        let hashes: Vec<_> = entries.iter().map(|entry| entry.transaction.hash).collect();
        let removed = entries.remove(&hashes).unwrap();
        assert_eq!(removed.entries.len(), count);
        assert!(owners.iter().all(|owner| owner.upgrade().is_some()));
        drop(removed);
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
        let empty = budget.remaining();
        for id in 0..count {
            let next = entry(id as u32, Some(1), time, &budget);
            let hash = next.transaction.hash;
            drop(entries.insert(next).unwrap());
            drop(entries.remove(&[hash]).unwrap());
            assert_eq!(budget.remaining(), empty);
        }
        drop(entries);
        assert_eq!(budget.remaining(), budget.limit());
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
    let mut entries = Entries::try_new(
        PoolLimit { count: 4, total_bytes: 1024 },
        Arc::clone(&budget),
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap();
    let transaction = transaction(development::extrinsic(37));
    let hash = transaction.hash;
    let canonical = Arc::downgrade(&transaction);
    let mut next =
        Entry::try_new(Arc::clone(&transaction), TransactionSource::External, now(), 0, &budget)
            .unwrap();
    for at in [Arc::clone(&first), Arc::clone(&second)] {
        let validation =
            queue.validate(&transaction, TransactionSource::External, at).await.unwrap();
        let completed = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            crate::pool::validation::Validation::wait(validation),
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
    shukuzo_test_utils::wait::eventually(
        "retired validation pin released",
        shukuzo_test_utils::wait::ANSWER,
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
    shukuzo_test_utils::wait::eventually(
        "last validation pin released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} validation references remain", held_b.strong_count()),
        node.died(),
        async || held_b.upgrade().is_none(),
    )
    .await;
    assert!(canonical.upgrade().is_some());
    let removed = entries.remove(&[hash]).unwrap();
    assert!(canonical.upgrade().is_some());
    drop(removed);
    shukuzo_test_utils::wait::eventually(
        "canonical extrinsic released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} canonical transaction references remain", canonical.strong_count()),
        node.died(),
        async || canonical.upgrade().is_none(),
    )
    .await;
    drop((entries, queue));
    shukuzo_test_utils::wait::eventually(
        "entry metadata released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} of {} metadata bytes available", budget.remaining(), budget.limit()),
        node.died(),
        async || budget.remaining() == budget.limit(),
    )
    .await;
    node.shutdown().await;
}
