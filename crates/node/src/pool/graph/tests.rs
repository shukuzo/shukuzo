use std::sync::Arc;

use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::Encode as _;
use sc_transaction_pool::Options;
use sc_transaction_pool_api::error::Error;
use sc_transaction_pool_api::{InPoolTransaction as _, TransactionStatus};
use shukuzo_core::memory::Budget;
use shukuzo_test_support::generated::development;
use sp_core::H256;
use sp_runtime::transaction_validity::{TransactionValidity, ValidTransaction};

use crate::pool::Transaction;
use crate::pool::forks::Submission;
use crate::pool::graph::{
    Changes, Dependency, Graph, Provider, Ready, Recent, SLOT_BYTES, Stage, Updates,
};
use crate::pool::tests::{sdk, transaction};
use crate::pool::validation::Valid;

struct Pruned {
    transactions: Vec<Arc<Valid>>,
    updates: Updates,
}

impl Graph {
    fn prune(&mut self, tags: &[Vec<u8>]) -> Result<Pruned, Error> {
        let mut transactions = Vec::with_capacity(self.status().ready);
        let updates = self.prune_tags(tags, |fact| transactions.push(fact))?;
        Ok(Pruned { transactions, updates })
    }

    fn remove(&mut self, hashes: &[H256]) -> Result<Changes, Error> {
        let mut changes = self.changes(2 * self.entries.len())?;
        self.remove_into(hashes, &mut changes.updates);
        Ok(changes)
    }

    /// The order the transactions leave in when `invalid` and theirs are removed and then
    /// every ready transaction in turn, which is the order the SDK resubmits them in after it
    /// has validated them again. The graph keeps its transactions.
    fn resubmission(&self, invalid: &[H256]) -> Vec<H256> {
        let mut graph = self.duplicate().unwrap();
        let _ = graph.remove(invalid).unwrap();
        let order = hashes(&graph.ready().unwrap());
        let mut left = Vec::new();
        graph.remove_facts(&order, &mut left);
        assert_eq!(graph.status().ready, 0);
        left.iter().map(|fact| *fact.hash()).collect()
    }

    fn import(
        &mut self,
        transaction: Arc<Transaction>,
        validity: ValidTransaction,
    ) -> Result<Changes, Error> {
        let fact =
            crate::pool::validation::tests::valid(transaction, sdk::at(), validity, &self.budget)?;
        let source = fact.source();
        self.submit(fact, Submission::Checked(source), sc_service::Role::Full)
    }
}

fn options() -> Options {
    let mut options = Options::default();
    options.ready.count = 16;
    options.future.count = 16;
    options
}

fn new(rows: &[(u32, TransactionValidity)], options: Options) -> (Graph, sdk::Pool, Arc<Budget>) {
    let (sdk, _) = sdk::new(rows, options.clone());
    let budget = Arc::new(Budget::new(4 << 20).unwrap());
    let graph = Graph::new(options.ready, options.future, Arc::clone(&budget)).unwrap();
    (graph, sdk, budget)
}

fn hashes(ready: &Ready) -> Vec<H256> {
    ready.transactions().map(|transaction| *transaction.hash()).collect()
}

fn status(graph: &Graph, sdk: &sdk::Pool) {
    let native = graph.status();
    let reference = sdk.validated_pool().status();
    assert_eq!(
        (native.ready, native.ready_bytes, native.future, native.future_bytes),
        (reference.ready, reference.ready_bytes, reference.future, reference.future_bytes)
    );
}

async fn submit(graph: &mut Graph, sdk: &sdk::Pool, rows: &[(u32, TransactionValidity)], id: u32) {
    let validity = rows.iter().find(|(candidate, _)| *candidate == id).unwrap().1.clone().unwrap();
    let expected = sdk::submit(sdk, &sdk::at(), id).await;
    let actual = graph
        .import(transaction(development::extrinsic(id)), validity)
        .and_then(|changes| changes.outcome);
    match (actual, expected) {
        (Ok(_), Ok(hash)) => assert_eq!(hash, sdk::hash(&development::extrinsic(id))),
        (Err(actual), Err(expected)) => assert_eq!(actual.to_string(), expected.to_string()),
        (Ok(_), Err(error)) => panic!("native submission succeeded; SDK refused {error}"),
        (Err(error), Ok(_)) => panic!("native submission refused {error}; SDK succeeded"),
    }
    status(graph, sdk);
}

#[test]
fn dependency_priority_and_insertion_match_sdk_for_every_submission_order() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(1, &[], &[10])),
            (2, sdk::validity(2, &[], &[20])),
            (3, sdk::validity(100, &[10], &[30])),
            (4, sdk::validity(90, &[10, 20], &[40])),
        ];
        for first in 1..=4 {
            for second in 1..=4 {
                for third in 1..=4 {
                    for fourth in 1..=4 {
                        let order = [first, second, third, fourth];
                        if (0..4).any(|index| order[..index].contains(&order[index])) {
                            continue;
                        }
                        let (mut graph, sdk, _) = new(&rows, options());
                        for id in order {
                            submit(&mut graph, &sdk, &rows, id).await;
                            assert_eq!(
                                hashes(&graph.ready().unwrap()),
                                sdk::inventory(&sdk),
                                "submission order {order:?}, after {id}"
                            );
                        }
                    }
                }
            }
        }
    });
}

#[test]
fn one_waiting_tag_promotes_by_priority_then_earlier_admission() {
    futures::executor::block_on(async {
        for priorities in [[10, 20], [20, 10], [10, 10]] {
            for order in [[1, 2], [2, 1]] {
                let rows = [
                    (1, sdk::validity(priorities[0], &[10], &[20])),
                    (2, sdk::validity(priorities[1], &[10], &[20])),
                    (3, sdk::validity(0, &[], &[10])),
                ];
                let (mut graph, sdk, _) = new(&rows, options());
                for id in order {
                    submit(&mut graph, &sdk, &rows, id).await;
                }
                submit(&mut graph, &sdk, &rows, 3).await;
                let parent = sdk::hash(&development::extrinsic(3));
                let candidates =
                    [sdk::hash(&development::extrinsic(1)), sdk::hash(&development::extrinsic(2))];
                assert!(
                    [vec![parent, candidates[0]], vec![parent, candidates[1]]]
                        .contains(&sdk::inventory(&sdk))
                );
                let winner = match priorities[0].cmp(&priorities[1]) {
                    core::cmp::Ordering::Greater => 1,
                    core::cmp::Ordering::Less => 2,
                    core::cmp::Ordering::Equal => order[0],
                };
                assert_eq!(
                    hashes(&graph.ready().unwrap()),
                    [parent, sdk::hash(&development::extrinsic(winner))]
                );
            }
        }
    });
}

#[test]
fn ordered_tag_groups_and_depth_first_promotions_match_sdk() {
    futures::executor::block_on(async {
        for (tags, winner) in [([10, 20], 2), ([20, 10], 1)] {
            let rows = [
                (1, sdk::validity(100, &[10], &[30])),
                (2, sdk::validity(1, &[20], &[30])),
                (3, sdk::validity(0, &[], &tags)),
            ];
            let (mut graph, sdk, _) = new(&rows, options());
            for id in [1, 2, 3] {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
            assert_eq!(
                hashes(&graph.ready().unwrap()),
                [sdk::hash(&development::extrinsic(3)), sdk::hash(&development::extrinsic(winner))]
            );
        }
        let rows = [
            (1, sdk::validity(100, &[10], &[20])),
            (2, sdk::validity(1, &[20], &[40])),
            (3, sdk::validity(200, &[30], &[40])),
            (4, sdk::validity(0, &[], &[30, 10])),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        for id in [1, 2, 3, 4] {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        assert_eq!(
            hashes(&graph.ready().unwrap()),
            [4, 1, 2].map(|id| sdk::hash(&development::extrinsic(id)))
        );
    });
}

#[test]
fn ready_insertion_excludes_longevity_and_existing_providers_keep_winning() {
    futures::executor::block_on(async {
        let mut later = sdk::validity(10, &[], &[20]).unwrap();
        later.longevity = 1;
        let rows = [
            (1, sdk::validity(10, &[], &[10])),
            (2, Ok(later)),
            (3, sdk::validity(100, &[], &[10])),
            (4, sdk::validity(200, &[30], &[10])),
            (5, sdk::validity(0, &[], &[30])),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        for id in [1, 2, 3, 4, 5] {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        assert_eq!(
            hashes(&graph.ready().unwrap()),
            [1, 2, 5].map(|id| sdk::hash(&development::extrinsic(id)))
        );
        let ready = graph.ready().unwrap();
        assert_eq!(ready.at(0).unwrap().0.longevity(), &65);
        assert_eq!(ready.at(1).unwrap().0.longevity(), &2);
        assert_eq!(ready.status().ready, 3);
        assert!(ready.transactions().all(|transaction| transaction.is_propagable()));
    });
}

#[test]
fn cycles_missing_tags_duplicates_and_unactionable_results_match_sdk() {
    futures::executor::block_on(async {
        let mut private = sdk::validity(1, &[], &[40]).unwrap();
        private.propagate = false;
        let rows = [
            (1, sdk::validity(1, &[20], &[10])),
            (2, sdk::validity(1, &[10], &[20])),
            (3, sdk::validity(1, &[30], &[30])),
            (4, sdk::validity(1, &[], &[])),
            (5, Ok(private)),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        for id in [1, 2, 3, 4, 5] {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        assert_eq!(graph.ready().unwrap().transactions().len(), 0);
        assert_eq!(graph.status().future, 3);
        let duplicate =
            graph.import(transaction(development::extrinsic(1)), rows[0].1.clone().unwrap());
        assert!(matches!(duplicate, Err(Error::AlreadyImported(_))));
        let duplicate = sdk::submit(&sdk, &sdk::at(), 1).await;
        assert!(matches!(duplicate, Err(Error::AlreadyImported(_))));
    });
}

#[test]
fn ready_count_and_byte_evictions_remove_the_same_dependency_subtree_as_sdk() {
    futures::executor::block_on(async {
        for by_bytes in [false, true] {
            let rows = [
                (1, sdk::validity(1, &[], &[10])),
                (2, sdk::validity(100, &[10], &[20])),
                (3, sdk::validity(50, &[], &[30])),
            ];
            let mut options = options();
            if by_bytes {
                options.ready.total_bytes = 2 * development::extrinsic(1).encoded_size();
            } else {
                options.ready.count = 2;
            }
            let (mut graph, sdk, _) = new(&rows, options);
            for id in [1, 2, 3] {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
            assert_eq!(hashes(&graph.ready().unwrap()), [sdk::hash(&development::extrinsic(3))]);
        }
    });
}

#[test]
fn future_capacity_removes_oldest_and_ready_removal_keeps_unrelated_futures() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(1, &[], &[10])),
            (2, sdk::validity(2, &[10], &[20])),
            (3, sdk::validity(100, &[30], &[40])),
            (4, sdk::validity(1, &[50], &[60])),
        ];
        let mut options = options();
        options.future.count = 1;
        let (mut graph, sdk, _) = new(&rows, options);
        for id in [1, 2, 3, 4] {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        let root = sdk::hash(&development::extrinsic(1));
        let changes = graph.remove(&[root]).unwrap();
        let mut actual: Vec<_> = changes.updates.statuses.iter().map(|(hash, _)| *hash).collect();
        let mut expected: Vec<_> = sdk
            .validated_pool()
            .remove_invalid(&[root])
            .iter()
            .map(|transaction| *transaction.hash())
            .collect();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 2);
        status(&graph, &sdk);
        assert_eq!(graph.status().future, 1);
        assert_eq!(graph.ready().unwrap().transactions().len(), 0);
    });
}

#[test]
fn ready_publication_keeps_shared_extrinsics_and_their_charges_until_drop() {
    let rows = [(1, sdk::validity(1, &[], &[10]))];
    let (mut graph, _, budget) = new(&rows, options());
    let empty = budget.remaining_shared();
    let transaction = transaction(development::extrinsic(1));
    let weak = Arc::downgrade(&transaction);
    let data = Arc::clone(&transaction.data);
    let changes = graph.import(transaction, rows[0].1.clone().unwrap()).unwrap();
    assert!(matches!(changes.updates.statuses.as_slice(), [(_, TransactionStatus::Ready)]));
    drop(changes);
    let ready = graph.ready().unwrap();
    assert!(Arc::ptr_eq(ready.at(0).unwrap().0.data(), &data));
    drop(graph.remove(&[*ready.at(0).unwrap().0.hash()]).unwrap());
    assert!(weak.upgrade().is_some());
    assert!(budget.remaining_shared() < empty);
    drop(ready);
    assert!(weak.upgrade().is_none());
    assert_eq!(budget.remaining_shared(), empty);
    drop(graph);
    assert_eq!(budget.remaining_shared(), budget.limit());
}

#[test]
fn ready_snapshot_replacement_keeps_the_previous_view_and_releases_its_evicted_owner() {
    let mut options = options();
    options.ready.count = 260;
    let (mut graph, _, _) = new(&[], options);
    let first = transaction(development::extrinsic(0));
    let first_hash = first.hash;
    let evicted = Arc::downgrade(&first);
    drop(graph.import(first, sdk::validity(1, &[], &[0]).unwrap()).unwrap());
    for id in 1_u32..260 {
        let mut valid = sdk::validity(1, &[], &[1]).unwrap();
        valid.provides = vec![id.to_le_bytes().to_vec()];
        drop(graph.import(transaction(development::extrinsic(id)), valid).unwrap());
    }
    let previous = graph.ready().unwrap();
    let mut next = graph.submission_ready().unwrap();
    let incoming = transaction(development::extrinsic(260));
    let hash = incoming.hash;
    drop(graph.import(incoming, sdk::validity(2, &[], &[2]).unwrap()).unwrap());
    assert!(graph.insert_ready_root(&mut next, &previous, &hash, Some(&first_hash)));
    assert_eq!(next.transactions().len(), 260);
    assert_eq!(next.transactions().next().unwrap().hash(), &hash);
    assert!(next.find(&first_hash).is_none());
    assert!(previous.find(&hash).is_none());
    assert_eq!(previous.transactions().next().unwrap().hash(), &first_hash);
    assert!(evicted.upgrade().is_some());
    drop(previous);
    assert!(evicted.upgrade().is_none());
    assert_eq!(hashes(&next), hashes(&graph.ready().unwrap()));
}

#[test]
fn submissions_and_removals_release_facts_without_growing_the_reserved_slots() {
    for count in [16, 64, 256] {
        let (mut graph, _, budget) = new(&[], options());
        let empty = budget.remaining_shared();
        let capacity = graph.entries.capacity();
        for id in 0..count {
            let transaction = transaction(development::extrinsic(id));
            let hash = transaction.hash;
            let weak = Arc::downgrade(&transaction);
            drop(graph.import(transaction, sdk::validity(1, &[], &[10]).unwrap()).unwrap());
            drop(graph.ready().unwrap());
            drop(graph.remove(&[hash]).unwrap());
            assert!(weak.upgrade().is_none());
            assert_eq!(budget.remaining_shared(), empty);
            assert_eq!(graph.entries.capacity(), capacity);
        }
    }
}

#[test]
fn refused_metadata_admission_does_not_change_the_ready_publication() {
    let rows = [(1, sdk::validity(1, &[], &[10]))];
    let (mut graph, _, budget) = new(&rows, options());
    drop(graph.import(transaction(development::extrinsic(1)), rows[0].1.clone().unwrap()).unwrap());
    let before = hashes(&graph.ready().unwrap());
    let charge = budget.charge(budget.remaining_shared()).unwrap();
    assert!(matches!(
        graph.import(transaction(development::extrinsic(2)), sdk::validity(1, &[], &[20]).unwrap()),
        Err(Error::ImmediatelyDropped)
    ));
    drop(charge);
    assert_eq!(hashes(&graph.ready().unwrap()), before);
    assert_eq!(
        graph
            .entries
            .iter()
            .flatten()
            .filter(|entry| matches!(entry.stage, Stage::Ready(_)))
            .count(),
        1
    );
}

#[test]
fn graph_metadata_does_not_copy_or_charge_extrinsic_body_bytes() {
    let mut counts = Vec::new();
    for bytes in [1024, 1 << 20, 10 << 20] {
        let (mut graph, _, budget) = new(&[], options());
        let empty = budget.remaining_shared();
        let transaction = transaction(
            sp_runtime::OpaqueExtrinsic::from_bytes(&vec![0u8; bytes].encode()).unwrap(),
        );
        let data = Arc::clone(&transaction.data);
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        drop(graph.import(transaction, sdk::validity(1, &[], &[10]).unwrap()).unwrap());
        let ready = graph.ready().unwrap();
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        assert!(Arc::ptr_eq(ready.at(0).unwrap().0.data(), &data));
        counts.push((empty - budget.remaining_shared(), allocated.allocations, allocated.bytes));
    }
    assert!(
        counts.windows(2).all(|pair| pair[0] == pair[1]),
        "graph metadata counts (charged bytes, allocations, allocated bytes): {counts:?}"
    );
}

#[test]
fn refused_candidate_keeps_eviction_statuses_for_existing_transactions() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(0, &[], &[10])),
            (2, sdk::validity(100, &[20], &[30])),
            (3, sdk::validity(1, &[], &[20])),
        ];
        let mut options = options();
        options.ready.count = 1;
        let (mut graph, sdk, _) = new(&rows, options);
        for id in [1, 2] {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        let changes = graph
            .import(transaction(development::extrinsic(3)), rows[2].1.clone().unwrap())
            .unwrap();
        assert!(matches!(changes.outcome, Err(Error::ImmediatelyDropped)));
        assert!(
            changes
                .updates
                .statuses
                .contains(&(sdk::hash(&development::extrinsic(1)), TransactionStatus::Dropped))
        );
        assert!(matches!(sdk::submit(&sdk, &sdk::at(), 3).await, Err(Error::ImmediatelyDropped)));
        status(&graph, &sdk);
        assert_eq!(graph.ready().unwrap().transactions().len(), 0);
    });
}

#[test]
fn occupied_slots_alone_grow_storage_and_the_growth_overlap_is_charged() {
    for count in [16, 64, 256] {
        let mut options = options();
        options.ready.count = count;
        options.future.count = 0;
        let (mut graph, _, budget) = new(&[], options);
        assert_eq!(graph.entries.len(), 4);
        let mut owners = Vec::with_capacity(count);
        for id in 0..count {
            let transaction = transaction(development::extrinsic(u32::try_from(id).unwrap()));
            owners.push(Arc::downgrade(&transaction));
            let validity = sdk::validity(1, &[], &[u8::try_from(id).unwrap()]).unwrap();
            let old = graph.entries.len();
            let old_providers = graph.indices.charge.bytes();
            let remaining = budget.remaining_shared();
            let before = shukuzo_test_utils::allocations::thread().unwrap();
            let changes = graph.import(transaction, validity).unwrap();
            let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(before);
            if graph.entries.len() != old {
                let released_providers =
                    if graph.indices.charge.bytes() == old_providers { 0 } else { old_providers };
                assert!(
                    usize::try_from(allocated.bytes).unwrap()
                        <= remaining - budget.remaining_shared()
                            + old * SLOT_BYTES
                            + released_providers
                );
            }
            drop(changes);
            assert_eq!(graph.charge.bytes(), size_of::<Graph>() + graph.entries.len() * SLOT_BYTES);
            assert_eq!(
                graph.indices.charge.bytes(),
                graph.indices.providers.capacity() * size_of::<Provider>(),
            );
            assert_eq!(graph.entries.capacity(), graph.entries.len());
            assert_eq!(graph.stack.capacity(), graph.entries.len());
            assert_eq!(graph.group.capacity(), graph.entries.len());
            assert_eq!(graph.selected.capacity(), graph.entries.len());
            assert_eq!(graph.edges.capacity(), graph.entries.len());
            assert!(graph.entries.len() <= count + 1);
        }
        assert_eq!(graph.status().ready, count);
        let ready = graph.ready().unwrap();
        assert_eq!(ready.transactions().len(), count);
        drop(ready);
        drop(graph);
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
        assert_eq!(budget.remaining_shared(), budget.limit());
    }
}

#[test]
fn promotion_statuses_keep_sdk_ready_invalid_and_promoted_order() {
    let (mut graph, _, _) = new(&[], options());
    for (id, priority) in [(1, 10), (2, 20)] {
        drop(
            graph
                .import(
                    transaction(development::extrinsic(id)),
                    sdk::validity(priority, &[10], &[20]).unwrap(),
                )
                .unwrap(),
        );
    }
    let changes = graph
        .import(transaction(development::extrinsic(3)), sdk::validity(0, &[], &[10]).unwrap())
        .unwrap();
    changes.outcome.unwrap();
    assert_eq!(
        changes.updates.statuses,
        [
            (sdk::hash(&development::extrinsic(3)), TransactionStatus::Ready),
            (sdk::hash(&development::extrinsic(1)), TransactionStatus::Invalid),
            (sdk::hash(&development::extrinsic(2)), TransactionStatus::Ready),
        ]
    );
}

#[test]
fn resubmission_keeps_the_sdk_order_with_repeated_dependency_edges() {
    for count in [16, 64, 256] {
        let mut options = options();
        options.ready.count = count;
        options.future.count = 1;
        let budget = Arc::new(Budget::new(8 << 20).unwrap());
        let mut graph = Graph::new(options.ready, options.future, Arc::clone(&budget)).unwrap();
        let mut owners = Vec::new();
        for id in 0..count {
            let transaction = transaction(development::extrinsic(id as u32));
            owners.push(Arc::downgrade(&transaction));
            let mut validity = sdk::validity(1, &[], &[id as u8]).unwrap();
            if id != 0 {
                validity.requires = vec![vec![0]; count];
            }
            graph.import(transaction, validity).unwrap().outcome.unwrap();
        }
        let mut future = sdk::validity(1, &[], &[]).unwrap();
        future.requires = vec![vec![255, 255]];
        future.provides = vec![vec![254, 254]];
        graph
            .import(transaction(development::extrinsic(count as u32 + 1)), future)
            .unwrap()
            .outcome
            .unwrap();
        assert_eq!(graph.status().future, 1);
        for entry in graph.entries.iter().flatten() {
            assert_eq!(
                entry._charge.bytes(),
                entry.fact.requires().len() * (size_of::<usize>() + size_of::<Dependency>())
            );
        }
        let before = hashes(&graph.ready().unwrap());
        let remaining = budget.remaining_shared();
        assert_eq!(
            graph.resubmission(&[]),
            core::iter::once(0)
                .chain((1..count).rev())
                .map(|id| sdk::hash(&development::extrinsic(id as u32)))
                .collect::<Vec<_>>()
        );
        for (id, expected) in [(0, 0), (1, count - 1)] {
            let invalid = [sdk::hash(&development::extrinsic(id))];
            let filtered = graph.resubmission(&invalid);
            assert_eq!(filtered.len(), expected);
            assert!(filtered.iter().all(|hash| !invalid.contains(hash)));
        }
        assert_eq!(budget.remaining_shared(), remaining);
        assert_eq!(graph.stack, Vec::<usize>::new());
        assert_eq!(graph.group, Vec::<usize>::new());
        assert_eq!(hashes(&graph.ready().unwrap()), before);
        assert_eq!(graph.status().future, 1);
        let copy = graph.duplicate().unwrap();
        drop(graph);
        assert!(owners.iter().all(|owner| owner.upgrade().is_some()));
        drop(copy);
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
        assert_eq!(budget.remaining_shared(), budget.limit());
    }
}

#[test]
fn a_refused_duplicate_preserves_inventory_and_charges() {
    let rows = [(1, sdk::validity(1, &[], &[10]))];
    let (mut graph, _, budget) = new(&rows, options());
    graph
        .import(transaction(development::extrinsic(1)), rows[0].1.clone().unwrap())
        .unwrap()
        .outcome
        .unwrap();
    let before = hashes(&graph.ready().unwrap());
    let held = budget.charge(budget.remaining_shared()).unwrap();
    assert!(matches!(graph.duplicate(), Err(Error::ImmediatelyDropped)));
    assert_eq!(graph.stack, Vec::<usize>::new());
    assert_eq!(budget.remaining_shared(), 0);
    drop(held);
    let remaining = budget.remaining_shared();
    assert_eq!(hashes(&graph.ready().unwrap()), before);
    let mut copy = graph.duplicate().unwrap();
    assert_eq!(hashes(&copy.ready().unwrap()), before);
    assert_eq!(copy.status().ready, 1);
    drop(copy);
    assert_eq!(budget.remaining_shared(), remaining);
}

#[test]
fn removed_sibling_edges_keep_sdk_unlock_order_when_the_slot_is_reused() {
    futures::executor::block_on(async {
        for repeats in [1, 2, 4] {
            let requires = vec![10; repeats];
            let rows = [
                (1, sdk::validity(100, &[], &[10])),
                (2, sdk::validity(1, &requires, &[20])),
                (3, sdk::validity(1, &requires, &[30])),
                (4, sdk::validity(1, &requires, &[40])),
                (5, sdk::validity(1, &requires, &[50])),
            ];
            let (mut graph, sdk, budget) = new(&rows, options());
            for id in 1..=4 {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            let removed = sdk::hash(&development::extrinsic(2));
            let allocated = shukuzo_test_utils::allocations::thread().unwrap();
            let actual = graph.remove(&[removed]).unwrap();
            let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(allocated);
            assert_eq!(allocated.allocations, 1);
            assert_eq!(
                allocated.bytes as usize,
                2 * graph.entries.len() * size_of::<(H256, TransactionStatus<H256, H256>)>()
            );
            let expected = sdk.validated_pool().remove_invalid(&[removed]);
            assert_eq!(actual.updates.statuses.len(), 1);
            assert_eq!(expected.len(), 1);
            assert_eq!(*expected[0].hash(), removed);
            submit(&mut graph, &sdk, &rows, 5).await;
            assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
            let before = graph.ready().unwrap();
            let remaining = budget.remaining_shared();
            let resubmission = graph.resubmission(&[]);
            assert_eq!(hashes(&graph.ready().unwrap()), hashes(&before));
            let root = sdk::hash(&development::extrinsic(1));
            let expected = sdk.validated_pool().remove_invalid(&[root]);
            let expected: Vec<_> = expected.iter().map(|fact| *fact.hash()).collect();
            assert_eq!(expected, [1, 5, 3, 4].map(|id| sdk::hash(&development::extrinsic(id))));
            assert_eq!(resubmission, expected);
            assert_eq!(graph.edges, []);
            assert_eq!(graph.edges.capacity(), graph.entries.len());
            assert_eq!(budget.remaining_shared(), remaining);
        }
    });
}

#[test]
fn invalid_sibling_batches_keep_sdk_removal_order_without_changing_parent_edges() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(100, &[], &[10])),
            (2, sdk::validity(1, &[10], &[20])),
            (3, sdk::validity(1, &[10], &[30])),
            (4, sdk::validity(1, &[10], &[40])),
            (5, sdk::validity(1, &[10], &[50])),
        ];
        for (removed, survivors) in [([2, 3], [1, 5, 4]), ([3, 2], [1, 4, 5])] {
            let (mut graph, sdk, _) = new(&rows, options());
            for id in 1..=5 {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            let before = graph.ready().unwrap();
            let invalid = removed.map(|id| sdk::hash(&development::extrinsic(id)));
            let resubmission = graph.resubmission(&invalid);
            let excluded = sdk.validated_pool().remove_invalid(&invalid);
            assert_eq!(excluded.len(), 2);
            let root = sdk::hash(&development::extrinsic(1));
            let expected = sdk.validated_pool().remove_invalid(&[root]);
            let expected: Vec<_> = expected.iter().map(|fact| *fact.hash()).collect();
            assert_eq!(expected, survivors.map(|id| sdk::hash(&development::extrinsic(id))));
            assert_eq!(resubmission, expected);
            assert_eq!(
                graph.resubmission(&[]),
                [1, 5, 4, 3, 2].map(|id| sdk::hash(&development::extrinsic(id)))
            );
            assert_eq!(hashes(&graph.ready().unwrap()), hashes(&before));
        }
    });
}

#[test]
fn shared_providers_keep_sdk_edge_order_after_repeated_dependency_removal() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(100, &[], &[10])),
            (2, sdk::validity(100, &[], &[20])),
            (3, sdk::validity(1, &[10, 10, 20], &[30])),
            (4, sdk::validity(1, &[10, 20, 20], &[40])),
            (5, sdk::validity(1, &[10, 10, 20, 20], &[50])),
            (6, sdk::validity(1, &[10], &[60])),
        ];
        for invalid_id in [3, 4, 5, 6] {
            let (mut graph, sdk, _) = new(&rows, options());
            for id in 1..=6 {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            let before = graph.ready().unwrap();
            let invalid = [sdk::hash(&development::extrinsic(invalid_id))];
            let resubmission = graph.resubmission(&invalid);
            assert_eq!(sdk.validated_pool().remove_invalid(&invalid).len(), 1);
            let mut expected = Vec::new();
            for id in [1, 2] {
                expected.extend(
                    sdk.validated_pool()
                        .remove_invalid(&[sdk::hash(&development::extrinsic(id))])
                        .iter()
                        .map(|fact| *fact.hash()),
                );
            }
            assert_eq!(resubmission, expected, "transaction {invalid_id} became invalid");
            assert_eq!(hashes(&graph.ready().unwrap()), hashes(&before));
            assert_eq!(graph.edges, []);
        }
    });
}

#[test]
fn ready_pruning_preserves_sdk_order_across_shared_and_repeated_dependencies() {
    futures::executor::block_on(async {
        for (requires, removed) in [([20, 30, 21], [4, 2, 3, 1]), ([20, 21, 30], [4, 3, 2, 1])] {
            let rows = [
                (1, sdk::validity(100, &[], &[10])),
                (2, sdk::validity(10, &[10], &[20, 21])),
                (3, sdk::validity(20, &[10], &[30])),
                (4, sdk::validity(1, &requires, &[40])),
                (5, sdk::validity(90, &[10, 99], &[50])),
            ];
            let (mut graph, sdk, _) = new(&rows, options());
            for id in 1..=5 {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            let before = graph.ready().unwrap();
            let actual = graph.prune(&[vec![40]]).unwrap();
            let expected = sdk.validated_pool().prune_tags([vec![40]]);
            assert_eq!(expected.promoted, []);
            assert_eq!(expected.failed, []);
            let hashes: Vec<_> = actual.transactions.iter().map(|fact| *fact.hash()).collect();
            assert_eq!(hashes, expected.pruned.iter().map(|fact| *fact.hash()).collect::<Vec<_>>());
            assert_eq!(
                hashes,
                removed
                    .into_iter()
                    .map(|id| sdk::hash(&development::extrinsic(id)))
                    .collect::<Vec<_>>()
            );
            assert_eq!(graph.ready().unwrap().transactions().len(), 0);
            assert_eq!(before.transactions().len(), 4);
            assert_eq!(graph.status().future, 1);
            status(&graph, &sdk);
            assert_eq!(graph.stack, Vec::<usize>::new());
            assert_eq!(graph.group, Vec::<usize>::new());
        }
    });
}

#[test]
fn ready_pruning_keeps_live_children_and_detaches_reused_slots_as_sdk_does() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(1, &[], &[10])),
            (2, sdk::validity(1, &[10], &[20])),
            (3, sdk::validity(1, &[10], &[30])),
            (4, sdk::validity(100, &[20], &[40])),
            (5, sdk::validity(1, &[99], &[50])),
            (6, sdk::validity(1, &[], &[60])),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        for id in 1..=5 {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        let parent = graph.ready().unwrap();
        let pruned = graph.prune(&[vec![20]]).unwrap();
        let expected = sdk.validated_pool().prune_tags([vec![20]]);
        assert_eq!(
            pruned.transactions.iter().map(|fact| *fact.hash()).collect::<Vec<_>>(),
            expected.pruned.iter().map(|fact| *fact.hash()).collect::<Vec<_>>()
        );
        assert_eq!(pruned.transactions.len(), 1);
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        assert_eq!(parent.transactions().len(), 4);
        assert!(graph.contains(&sdk::hash(&development::extrinsic(1))));
        assert!(graph.contains(&sdk::hash(&development::extrinsic(4))));
        let vacant = graph.entries.iter().position(Option::is_none).unwrap();
        submit(&mut graph, &sdk, &rows, 6).await;
        let replacement = sdk::hash(&development::extrinsic(6));
        assert_eq!(*graph.entry(vacant).fact.hash(), replacement);
        let actual = graph.remove(&[replacement]).unwrap();
        let removed = sdk.validated_pool().remove_invalid(&[replacement]);
        assert_eq!(actual.updates.statuses.len(), 1);
        assert_eq!(removed.len(), 1);
        assert!(graph.contains(&sdk::hash(&development::extrinsic(4))));
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        status(&graph, &sdk);
        let pruned = graph.prune(&[vec![40]]).unwrap();
        let expected = sdk.validated_pool().prune_tags([vec![40]]);
        assert_eq!(
            pruned.transactions.iter().map(|fact| *fact.hash()).collect::<Vec<_>>(),
            expected.pruned.iter().map(|fact| *fact.hash()).collect::<Vec<_>>()
        );
        assert_eq!(pruned.transactions.len(), 1);
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        status(&graph, &sdk);
    });
}

#[test]
fn ready_pruning_allocates_only_retained_tags_and_yields_the_removed_owners() {
    for count in [16, 64, 256] {
        let mut options = options();
        options.ready.count = count;
        let (mut graph, _, budget) = new(&[], options);
        let mut owners = Vec::new();
        for id in 0..count {
            let transaction = transaction(development::extrinsic(id as u32));
            owners.push(Arc::downgrade(&transaction));
            let requires = if id == 0 { Vec::new() } else { vec![(id - 1) as u8] };
            graph
                .import(transaction, sdk::validity(1, &requires, &[id as u8]).unwrap())
                .unwrap()
                .outcome
                .unwrap();
        }
        let tags = [vec![(count - 1) as u8]];
        let remaining = budget.remaining_shared();
        let held = budget.charge(remaining).unwrap();
        assert!(matches!(graph.prune_tags(&tags, drop), Err(Error::ImmediatelyDropped)));
        assert_eq!(graph.status().ready, count);
        assert_eq!(budget.remaining_shared(), 0);
        drop(held);
        let mut pruned = Vec::with_capacity(count);
        let allocated = shukuzo_test_utils::allocations::thread().unwrap();
        let updates = graph.prune_tags(&tags, |fact| pruned.push(fact)).unwrap();
        let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(allocated);
        assert_eq!(updates.statuses, []);
        assert_eq!(allocated.allocations, 3);
        assert_eq!(
            allocated.bytes as usize,
            size_of::<Recent>() + 2 * size_of::<usize>() + size_of::<Vec<u8>>() + 1
        );
        assert_eq!(
            pruned.iter().map(|fact| *fact.hash()).collect::<Vec<_>>(),
            (0..count)
                .rev()
                .map(|id| sdk::hash(&development::extrinsic(id as u32)))
                .collect::<Vec<_>>()
        );
        assert_eq!(graph.status().ready, 0);
        assert_eq!(graph.stack, Vec::<usize>::new());
        assert_eq!(graph.group, Vec::<usize>::new());
        drop(graph);
        assert!(owners.iter().all(|owner| owner.upgrade().is_some()));
        drop(pruned);
        assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
        assert_eq!(budget.remaining_shared(), budget.limit());
    }
}

#[test]
fn pruning_promotes_future_roots_in_tag_order_and_keeps_depth_first_promotions() {
    futures::executor::block_on(async {
        for (tags, winner, loser) in [([10, 20], 1, 2), ([20, 10], 2, 1)] {
            let rows = [
                (1, sdk::validity(100, &[10], &[30])),
                (2, sdk::validity(1, &[20], &[30])),
                (3, sdk::validity(200, &[30], &[40])),
                (4, sdk::validity(0, &[40], &[50])),
            ];
            let (mut graph, sdk, _) = new(&rows, options());
            for id in 1..=4 {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            let tags = tags.map(|tag| vec![tag]);
            let actual = graph.prune(&tags).unwrap();
            let expected = sdk.validated_pool().prune_tags(tags);
            assert_eq!(actual.transactions.len(), 0);
            assert_eq!(expected.pruned.len(), 0);
            assert_eq!(
                expected.promoted.iter().map(|imported| *imported.hash()).collect::<Vec<_>>(),
                [sdk::hash(&development::extrinsic(winner))]
            );
            assert_eq!(expected.failed, [sdk::hash(&development::extrinsic(loser))]);
            assert_eq!(
                actual.updates.statuses,
                [
                    (sdk::hash(&development::extrinsic(winner)), TransactionStatus::Ready),
                    (sdk::hash(&development::extrinsic(3)), TransactionStatus::Ready),
                    (sdk::hash(&development::extrinsic(4)), TransactionStatus::Ready),
                    (sdk::hash(&development::extrinsic(loser)), TransactionStatus::Dropped),
                ]
            );
            assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
            assert_eq!(
                sdk::inventory(&sdk),
                [winner, 3, 4].map(|id| sdk::hash(&development::extrinsic(id)))
            );
            status(&graph, &sdk);
        }
    });
}

#[test]
fn one_pruned_waiting_group_promotes_by_priority_then_earlier_admission() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(10, &[10], &[20])),
            (2, sdk::validity(20, &[10], &[20])),
            (3, sdk::validity(20, &[10], &[20])),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        for id in 1..=3 {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        let actual = graph.prune(&[vec![10]]).unwrap();
        let expected = sdk.validated_pool().prune_tags([vec![10]]);
        let possible = [1, 2, 3].map(|id| sdk::hash(&development::extrinsic(id)));
        let inventory = sdk::inventory(&sdk);
        assert_eq!(inventory.len(), 1);
        assert!(possible.contains(&inventory[0]));
        assert_eq!(expected.promoted.len(), 1);
        assert_eq!(*expected.promoted[0].hash(), inventory[0]);
        assert_eq!(expected.failed.len(), 2);
        assert!(
            expected.failed.iter().all(|hash| possible.contains(hash) && *hash != inventory[0])
        );
        assert_eq!(hashes(&graph.ready().unwrap()), [possible[1]]);
        assert_eq!(
            actual.updates.statuses,
            [
                (possible[1], TransactionStatus::Ready),
                (possible[2], TransactionStatus::Dropped),
                (possible[0], TransactionStatus::Dropped),
            ]
        );
        status(&graph, &sdk);
    });
}

#[test]
fn pruned_future_providers_and_failed_promotions_keep_sdk_watch_statuses() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(1000, &[], &[30])),
            (2, sdk::validity(100, &[10], &[20])),
            (3, sdk::validity(99, &[20], &[30])),
            (4, sdk::validity(0, &[99], &[10])),
            (5, sdk::validity(98, &[20], &[50])),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        let mut watchers = Vec::new();
        for (id, validity) in &rows {
            let actual = graph
                .import(transaction(development::extrinsic(*id)), validity.clone().unwrap())
                .unwrap();
            actual.outcome.unwrap();
            let mut submitted = sdk
                .submit_and_watch(
                    &sdk::at(),
                    sc_transaction_pool::TimedTransactionSource::new_external(false),
                    Arc::new(development::extrinsic(*id)),
                )
                .await
                .unwrap();
            let mut stream = Box::pin(submitted.expect_watcher().into_stream());
            assert_eq!(
                stream.next().now_or_never().unwrap().unwrap(),
                if *id == 1 { TransactionStatus::Ready } else { TransactionStatus::Future }
            );
            watchers.push((sdk::hash(&development::extrinsic(*id)), stream));
        }
        let actual = graph.prune(&[vec![10]]).unwrap();
        let expected = sdk.validated_pool().prune_tags([vec![10]]);
        assert_eq!(expected.failed, [sdk::hash(&development::extrinsic(4))]);
        assert_eq!(expected.promoted.len(), 1);
        assert_eq!(*expected.promoted[0].hash(), sdk::hash(&development::extrinsic(2)));
        assert_eq!(
            actual.updates.statuses,
            [
                (sdk::hash(&development::extrinsic(2)), TransactionStatus::Ready),
                (sdk::hash(&development::extrinsic(3)), TransactionStatus::Invalid),
                (sdk::hash(&development::extrinsic(5)), TransactionStatus::Ready),
                (sdk::hash(&development::extrinsic(4)), TransactionStatus::Dropped),
            ]
        );
        for (hash, mut stream) in watchers {
            if hash == sdk::hash(&development::extrinsic(1)) {
                assert!(stream.next().now_or_never().is_none());
            } else {
                let status =
                    &actual.updates.statuses.iter().find(|(found, _)| *found == hash).unwrap().1;
                assert_eq!(&stream.next().now_or_never().unwrap().unwrap(), status);
                assert!(!matches!(stream.next().now_or_never(), Some(Some(_))));
            }
        }
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        status(&graph, &sdk);
    });
}

#[test]
fn a_failed_pruning_root_keeps_the_sdk_status_of_its_unlocked_future() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(100, &[], &[30])),
            (2, sdk::validity(1, &[10], &[30, 40])),
            (3, sdk::validity(1, &[40], &[50])),
        ];
        let (mut graph, sdk, _) = new(&rows, options());
        for id in 1..=3 {
            submit(&mut graph, &sdk, &rows, id).await;
        }
        let actual = graph.prune(&[vec![10]]).unwrap();
        let expected = sdk.validated_pool().prune_tags([vec![10]]);
        assert_eq!(expected.promoted, []);
        assert_eq!(expected.failed, [sdk::hash(&development::extrinsic(2))]);
        assert_eq!(
            actual.updates.statuses,
            [(sdk::hash(&development::extrinsic(2)), TransactionStatus::Dropped)]
        );
        assert!(!graph.contains(&sdk::hash(&development::extrinsic(3))));
        assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
        status(&graph, &sdk);
    });
}

#[test]
fn pruning_ready_providers_and_promoting_futures_match_sdk_in_both_tag_orders() {
    futures::executor::block_on(async {
        let rows = [
            (1, sdk::validity(100, &[], &[10])),
            (2, sdk::validity(1, &[10], &[20])),
            (3, sdk::validity(1, &[10], &[30])),
            (4, sdk::validity(10, &[99], &[40])),
            (5, sdk::validity(9, &[20, 99], &[50])),
            (6, sdk::validity(1, &[88], &[20])),
        ];
        for tags in [[20, 99], [99, 20]] {
            let (mut graph, sdk, _) = new(&rows, options());
            for id in 1..=6 {
                submit(&mut graph, &sdk, &rows, id).await;
            }
            let before = graph.ready().unwrap();
            let tags = tags.map(|tag| vec![tag]);
            let actual = graph.prune(&tags).unwrap();
            let expected = sdk.validated_pool().prune_tags(tags);
            assert_eq!(
                actual.transactions.iter().map(|fact| *fact.hash()).collect::<Vec<_>>(),
                [sdk::hash(&development::extrinsic(2))]
            );
            assert_eq!(
                expected.pruned.iter().map(|fact| *fact.hash()).collect::<Vec<_>>(),
                [sdk::hash(&development::extrinsic(2))]
            );
            assert_eq!(expected.failed, [sdk::hash(&development::extrinsic(6))]);
            let mut promoted: Vec<_> =
                expected.promoted.iter().map(|imported| *imported.hash()).collect();
            promoted.sort();
            let mut roots = [4, 5].map(|id| sdk::hash(&development::extrinsic(id)));
            roots.sort();
            assert_eq!(promoted, roots);
            assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
            assert_eq!(
                sdk::inventory(&sdk),
                [1, 4, 5, 3].map(|id| sdk::hash(&development::extrinsic(id)))
            );
            assert_eq!(before.transactions().len(), 3);
            status(&graph, &sdk);
        }
    });
}

#[test]
fn pruning_admits_all_buffers_before_mutation_and_publishes_the_sdk_ready_count() {
    futures::executor::block_on(async {
        for count in [16, 64, 256] {
            let mut first = sdk::validity(0, &[], &[]).unwrap();
            first.provides = vec![vec![255, 255]];
            let mut rows = vec![(1000, Ok(first))];
            for id in 0..count {
                let mut validity = sdk::validity((count - id) as u64, &[], &[id as u8]).unwrap();
                validity.requires = vec![vec![254, 255]];
                rows.push((id as u32, Ok(validity)));
            }
            let mut options = options();
            options.ready.count = 1;
            options.future.count = count;
            let (mut graph, sdk, budget) = new(&rows, options);
            for (id, _) in &rows {
                submit(&mut graph, &sdk, &rows, *id).await;
            }
            let before = graph.ready().unwrap();
            let tags = [vec![254, 255]];
            let status_bytes = count * size_of::<(H256, TransactionStatus<H256, H256>)>();
            let scratch_bytes = count * (size_of::<usize>() + size_of::<H256>());
            let recent_bytes =
                size_of::<Recent>() + 2 * size_of::<usize>() + size_of::<Vec<u8>>() + 2;
            let needed = status_bytes + scratch_bytes + recent_bytes;
            let held = budget.charge(budget.remaining_shared() - (needed - 1)).unwrap();
            let prefix = budget.charge(status_bytes + scratch_bytes).unwrap();
            let allocated = shukuzo_test_utils::allocations::thread().unwrap();
            let _ = budget.charge(recent_bytes).unwrap_err();
            let floor = shukuzo_test_utils::allocations::thread().unwrap().since(allocated);
            drop(prefix);
            let allocated = shukuzo_test_utils::allocations::thread().unwrap();
            assert!(matches!(graph.prune_tags(&tags, drop), Err(Error::ImmediatelyDropped)));
            let refused = shukuzo_test_utils::allocations::thread().unwrap().since(allocated);
            assert_eq!((refused.allocations, refused.bytes), (floor.allocations, floor.bytes));
            assert_eq!(graph.status().ready, 1);
            assert_eq!(graph.status().future, count);
            assert_eq!(budget.remaining_shared(), needed - 1);
            drop(held);
            assert_eq!(hashes(&graph.ready().unwrap()), hashes(&before));
            let remaining = budget.remaining_shared();
            let allocated = shukuzo_test_utils::allocations::thread().unwrap();
            let actual =
                graph.prune_tags(&tags, |_| panic!("no ready provider of this tag")).unwrap();
            let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(allocated);
            assert_eq!(allocated.allocations, 6);
            assert_eq!(allocated.bytes as usize, status_bytes + scratch_bytes + recent_bytes);
            assert_eq!(remaining - budget.remaining_shared(), status_bytes + recent_bytes);
            let expected = sdk.validated_pool().prune_tags(tags);
            assert_eq!(expected.pruned.len(), 0);
            assert_eq!(expected.failed, []);
            assert_eq!(expected.promoted.len(), count);
            assert_eq!(actual.statuses.len(), count);
            assert!(
                actual
                    .statuses
                    .iter()
                    .all(|(_, status)| matches!(status, TransactionStatus::Ready))
            );
            assert_eq!(hashes(&graph.ready().unwrap()), sdk::inventory(&sdk));
            status(&graph, &sdk);
            assert_eq!(graph.status().ready, count + 1);
            let mut ready = graph.next_ready().unwrap();
            let capacity = ready.capacity();
            let allocated = shukuzo_test_utils::allocations::thread().unwrap();
            graph.fill_ready(&mut ready);
            let allocated = shukuzo_test_utils::allocations::thread().unwrap().since(allocated);
            assert_eq!(allocated.allocations, 0);
            assert_eq!(ready.capacity(), capacity);
            assert_eq!(hashes(&ready), sdk::inventory(&sdk));
            assert_eq!(hashes(&before), [sdk::hash(&development::extrinsic(1000))]);
        }
    });
}
