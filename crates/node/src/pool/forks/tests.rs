use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use parity_scale_codec::Encode as _;
use sc_service::Role;
use sc_transaction_pool::{Options, PoolLimit};
use sc_transaction_pool_api::error::{Error, IntoPoolError as _};
use sc_transaction_pool_api::{
    ChainEvent, InPoolTransaction as _, MaintainedTransactionPool as _, TransactionPool as _,
    TransactionStatus,
};
use shukuzo_test_support::generated::development;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionSource, TransactionValidityError, UnknownTransaction,
};

use crate::pool::forks::{Changed, Enactment, Forks, StaleTransaction, Submission, Submitted};
use crate::pool::tests::{sdk, transaction};
use crate::pool::validation::tests::Node;
use crate::pool::validation::{At, Queue};

fn new_forks(best: Arc<At>, others: &[Arc<At>], options: &Options, queue: Queue) -> Forks {
    Forks::try_new(
        best,
        others,
        &crate::pool::Limits {
            ready: options.ready.clone(),
            future: options.future.clone(),
            ban_time: options.ban_time,
        },
        queue,
        Role::Full,
        shukuzo_store::SeedableRandomState::fixed(),
    )
    .unwrap()
}

fn now() -> Instant {
    #[expect(clippy::disallowed_methods, reason = "supply ban and cleanup times")]
    Instant::now()
}

async fn submit(forks: &mut Forks, id: u32) -> Submitted {
    tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        forks.submit(
            transaction(development::extrinsic(id)),
            Submission::Checked(TransactionSource::External),
        ),
    )
    .await
    .unwrap()
    .unwrap()
}

/// Moves `forks` to the best block `next` and validates there what the block leaves to
/// validate, as the pool's task does between its commands.
async fn revalidate(forks: &mut Forks, node: &Node, next: sp_core::H256) -> Changed {
    let at = node.at(next);
    let number = at.block().number;
    let enactment = Enactment { parent: forks.best().hash, reorg: false, restored: &[] };
    let entered = forks.advance(&at, &[], &[], &[], &enactment).unwrap();
    assert_eq!(entered.removed, []);
    forks.forget(number);
    let mut stale = forks.stale(&[]).unwrap();
    let mut answers = Vec::new();
    while let Some(StaleTransaction { transaction, source }) = stale.transactions.pop() {
        let validation = forks.try_validate(&transaction, source).unwrap();
        let completed = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            crate::pool::validation::Validation::wait(validation),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(completed.result().is_ok(), "the runtime returns a validity answer");
        assert!(forks.placed(&transaction.hash));
        answers.push((transaction.hash, completed));
    }
    forks.resubmit(&answers).unwrap()
}

fn ready(forks: &Forks) -> Vec<sp_core::H256> {
    forks.ready().transactions().map(|fact| *fact.hash()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_eligible_side_fork_admits_when_best_proves_invalidity() {
    let node = Node::new();
    let options = Options::default();
    for (priority, refusal) in [
        (10, TransactionValidityError::Invalid(InvalidTransaction::BadProof)),
        (1, TransactionValidityError::Unknown(UnknownTransaction::Custom(7))),
    ] {
        let valid = sdk::validity(priority, &[], &[10]);
        let side = node.at(node.runtime(Some(valid.clone()), 3));
        let best = node.at(node.runtime(Some(Err(refusal)), 3));
        let (sdk_side, side_block) = sdk::new_at(&[(37, valid)], options.clone(), side.block());
        let expected = sdk::submit(&sdk_side, &side_block, 37).await.unwrap();
        let mut forks = new_forks(Arc::clone(&best), &[side], &options, node.queue());
        let submitted = submit(&mut forks, 37).await;
        assert_eq!(submitted.result.as_ref().unwrap(), &expected);
        assert_eq!(expected, sdk::hash(&development::extrinsic(37)));
        let entry = forks.entries.entry_mut(&expected).unwrap();
        assert_eq!(entry.judgements.len(), 2);
        if matches!(refusal, TransactionValidityError::Invalid(_)) {
            let (sdk_best, best_block) =
                sdk::new_at(&[(37, Err(refusal))], options.clone(), best.block());
            assert!(matches!(
                sdk::submit(&sdk_best, &best_block, 37).await,
                Err(Error::InvalidTransaction(InvalidTransaction::BadProof))
            ));
            assert!(forks.best.bans.contains(&expected));
            assert!(!forks.others[0].bans.contains(&expected));
            assert_eq!(submitted.changes.len(), 1);
        } else {
            assert!(entry.uncertain());
            assert!(entry.judgements[0].unknown && !entry.judgements[1].unknown);
            assert!(submitted.changes.iter().all(|(_, changes)| {
                changes
                    .statuses
                    .iter()
                    .all(|(_, status)| !matches!(status, TransactionStatus::Invalid))
            }));
        }
        assert_eq!(forks.queue.calls(), 2);
        assert_eq!(forks.ready().at(), best.block().hash);
        assert_eq!(forks.ready().transactions().len(), 0);
    }
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_reply_settles_every_captured_fork_before_the_next_submission() {
    let node = Node::new();
    let best_validity = sdk::validity(10, &[], &[10]);
    let side_validity = sdk::validity(10, &[], &[20]);
    let side = node.at(node.runtime(Some(side_validity.clone()), 3));
    let best = node.at(node.runtime(Some(best_validity.clone()), 3));
    let options = Options::default();
    let (sdk_best, best_block) = sdk::new_at(
        &[(37, best_validity.clone()), (38, best_validity)],
        options.clone(),
        best.block(),
    );
    let (sdk_side, side_block) = sdk::new_at(
        &[(37, side_validity.clone()), (38, side_validity)],
        options.clone(),
        side.block(),
    );
    let mut forks = new_forks(Arc::clone(&best), &[side], &options, node.queue());
    let first = submit(&mut forks, 37).await;
    let hash = *first.result.as_ref().unwrap();
    assert_eq!(forks.entries.entry_mut(&hash).unwrap().judgements.len(), 2);
    assert_eq!(first.changes.len(), 2);
    assert_eq!(forks.queue.calls(), 2);
    assert_eq!(sdk::submit(&sdk_best, &best_block, 37).await.unwrap(), hash);
    assert_eq!(sdk::submit(&sdk_side, &side_block, 37).await.unwrap(), hash);
    let second = submit(&mut forks, 38).await;
    assert!(matches!(
        second.result.unwrap_err().into_pool_error().unwrap(),
        Error::TemporarilyBanned
    ));
    assert!(matches!(sdk::submit(&sdk_best, &best_block, 38).await, Err(Error::TemporarilyBanned)));
    assert!(matches!(sdk::submit(&sdk_side, &side_block, 38).await, Err(Error::TemporarilyBanned)));
    assert_eq!(forks.queue.calls(), 4);
    assert_eq!(
        forks.ready().transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
        sdk::inventory(&sdk_best)
    );
    assert_eq!(forks.entries.entry_mut(&hash).unwrap().judgements[0].at, best.block().hash);
    assert_eq!(forks.ready().transactions().next().unwrap().at().hash, best.block().hash);
    drop((first, forks, best));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolved_context_precedes_unknown_and_best_context_refusal() {
    let node = Node::new();
    let unknown = node.at(node.runtime(Some(Err(UnknownTransaction::Custom(7).into())), 3));
    let unavailable = node.at(node.runtime(None, 3));
    let best = node.at(node.runtime(Some(Err(InvalidTransaction::BadProof.into())), 3));
    let options = Options::default();
    let stale = node.at(node.runtime(Some(Err(InvalidTransaction::Stale.into())), 3));
    let mut forks = new_forks(Arc::clone(&best), &[stale], &options, node.queue());
    let submitted = submit(&mut forks, 37).await;
    assert_eq!(forks.entries.len(), 0);
    assert!(matches!(
        submitted.result.unwrap_err().into_pool_error().unwrap(),
        Error::InvalidTransaction(InvalidTransaction::BadProof)
    ));
    assert_eq!(forks.queue.calls(), 2);
    drop(forks);

    let (best_pool, best_block) = sdk::new_at(
        &[(37, Err(InvalidTransaction::BadProof.into()))],
        options.clone(),
        best.block(),
    );
    let (side_pool, side_block) = sdk::new_at(
        &[(37, Err(UnknownTransaction::Custom(7).into()))],
        options.clone(),
        unknown.block(),
    );
    let mut forks = new_forks(Arc::clone(&best), &[Arc::clone(&unknown)], &options, node.queue());
    for round in 0..2 {
        let actual = submit(&mut forks, 37).await;
        assert!(matches!(
            actual.result.unwrap_err().into_pool_error().unwrap(),
            Error::UnknownTransaction(UnknownTransaction::Custom(7))
        ));
        let refusal = sdk::submit(&best_pool, &best_block, 37).await;
        if round == 0 {
            assert!(matches!(
                refusal,
                Err(Error::InvalidTransaction(InvalidTransaction::BadProof))
            ));
        } else {
            assert!(matches!(refusal, Err(Error::TemporarilyBanned)));
        }
        assert!(matches!(
            sdk::submit(&side_pool, &side_block, 37).await,
            Err(Error::UnknownTransaction(UnknownTransaction::Custom(7)))
        ));
        let hash = sdk::hash(&development::extrinsic(37));
        assert!(forks.best.bans.contains(&hash));
        assert!(!forks.others[0].bans.contains(&hash));
        assert!(best_pool.validated_pool().is_banned(&hash));
        assert!(!side_pool.validated_pool().is_banned(&hash));
    }
    drop((forks, best_pool, side_pool));
    let mut forks = new_forks(best, &[unknown, unavailable], &options, node.queue());
    let submitted = submit(&mut forks, 37).await;
    assert!(submitted.changes.is_empty());
    let error = submitted.result.unwrap_err();
    assert!(error.to_string().starts_with("Runtime error: "));
    assert!(matches!(error.into_pool_error(), Err(crate::pool::forks::SdkError::RuntimeApi(_))));
    assert_eq!(forks.queue.calls(), 3);
    let hash = sdk::hash(&development::extrinsic(37));
    assert!(forks.best.bans.contains(&hash));
    assert!(!forks.others[0].bans.contains(&hash));
    assert!(!forks.others[1].bans.contains(&hash));
    drop(forks);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publication_capacity_is_reserved_before_any_fork_changes() {
    let node = Node::new();
    let best = node.at(node.runtime(Some(sdk::validity(1, &[], &[10])), 3));
    let options = Options::default();
    let mut forks = new_forks(best, &[], &options, node.queue());
    let before = forks.ready();
    let budget = Arc::clone(forks.queue.budget());
    let charge = budget.charge(budget.remaining()).unwrap();
    let answer = tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        forks.submit(
            transaction(development::extrinsic(37)),
            Submission::Checked(TransactionSource::External),
        ),
    )
    .await
    .unwrap();
    let Err(error) = answer else { panic!("publication admission precedes runtime work") };
    assert!(matches!(error.into_pool_error().unwrap(), Error::ImmediatelyDropped));
    assert_eq!(forks.queue.calls(), 0);
    assert!(Arc::ptr_eq(&before, &forks.ready()));
    drop((charge, before, forks));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retiring_side_forks_releases_their_pins_and_preserves_best_ready() {
    let mut node = Node::new();
    let side = node.at(node.runtime(Some(sdk::validity(1, &[], &[10])), 3));
    let best = node.at(node.runtime(Some(sdk::validity(2, &[], &[20])), 3));
    let retired = Arc::downgrade(&side);
    let held = Arc::downgrade(&best);
    let options = Options::default();
    let mut forks = new_forks(best, &[side], &options, node.queue());
    drop(submit(&mut forks, 37).await);
    let ready = forks.ready();
    let hash = sdk::hash(&development::extrinsic(37));
    assert_eq!(forks.entries.entry_mut(&hash).unwrap().judgements.len(), 2);
    assert!(retired.upgrade().is_some());
    forks.retire(&[]);
    shukuzo_test_utils::wait::eventually(
        "retired side fork pin released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} retired state references remain", retired.strong_count()),
        node.died(),
        async || retired.upgrade().is_none(),
    )
    .await;
    assert!(held.upgrade().is_some());
    assert_eq!(forks.entries.entry_mut(&hash).unwrap().judgements.len(), 1);
    assert!(Arc::ptr_eq(&ready, &forks.ready()));
    assert_eq!(forks.queue.calls(), 2);
    assert_eq!(
        ready.transactions().next().unwrap().hash(),
        &sdk::hash(&development::extrinsic(37))
    );
    drop((ready, forks));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_replacement_matches_sdk_and_reuses_its_best_validation() {
    let mut node = Node::new();
    let rows: Vec<_> = [(1, 1), (2, 3), (3, 2), (4, 3), (5, 0), (6, 4), (7, 3)]
        .into_iter()
        .map(|(id, priority)| (id, sdk::validity(priority, &[], &[id as u8])))
        .collect();
    let mut options = Options::default();
    options.ready.count = 3;
    options.future.count = 0;
    let pool = node.sdk(options.clone());
    let at = node.runtime_table(&rows);
    tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        pool.maintain(ChainEvent::NewBestBlock { hash: at, tree_route: None }),
    )
    .await
    .unwrap();
    let mut forks = new_forks(node.at(at), &[], &options, node.queue());
    let mut owners = Vec::new();
    for (id, calls) in [(1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (2, 7)] {
        let expected = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.submit_one(at, TransactionSource::External, development::extrinsic(id)),
        )
        .await
        .unwrap();
        let transaction = transaction(development::extrinsic(id));
        let weak = Arc::downgrade(&transaction);
        let actual = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            forks.submit(transaction, Submission::Checked(TransactionSource::External)),
        )
        .await
        .unwrap()
        .unwrap();
        match (actual.result, expected) {
            (Ok(actual), Ok(expected)) => {
                assert_eq!(actual, expected);
                owners.push((actual, weak));
            }
            (Err(actual), Err(expected)) => assert_eq!(
                actual.into_pool_error().unwrap().to_string(),
                expected.into_pool_error().unwrap().to_string()
            ),
            (Ok(_), Err(error)) => panic!("native pool admitted {id}; SDK refused {error}"),
            (Err(error), Ok(_)) => panic!("native pool refused {id}: {error}; SDK admitted it"),
        }
        assert_eq!(forks.queue.calls(), calls);
        assert_eq!(
            forks.ready().transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
            pool.ready().map(|entry| *entry.hash()).collect::<Vec<_>>()
        );
        let mut canonical: Vec<_> =
            forks.entries.iter().map(|entry| entry.transaction.hash).collect();
        let mut expected: Vec<_> = pool.ready().map(|entry| *entry.hash()).collect();
        canonical.sort_unstable();
        expected.sort_unstable();
        assert_eq!(canonical, expected);
        shukuzo_test_utils::wait::eventually(
            "only admitted canonical transactions remain",
            shukuzo_test_utils::wait::ANSWER,
            || {
                format!(
                    "canonical entries and retained references: {:?}",
                    owners
                        .iter()
                        .map(|(hash, weak)| (
                            *hash,
                            forks.entries.contains(hash),
                            weak.strong_count()
                        ))
                        .collect::<Vec<_>>()
                )
            },
            node.died(),
            async || {
                owners
                    .iter()
                    .all(|(hash, weak)| weak.upgrade().is_some() == forks.entries.contains(hash))
            },
        )
        .await;
    }
    assert_eq!(forks.entries.len(), 3);
    drop(forks);
    shukuzo_test_utils::wait::eventually(
        "canonical transactions released",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "canonical transaction references: {:?}",
                owners.iter().map(|(hash, weak)| (*hash, weak.strong_count())).collect::<Vec<_>>()
            )
        },
        node.died(),
        async || owners.iter().all(|(_, weak)| weak.upgrade().is_none()),
    )
    .await;
    drop(pool);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicates_keep_the_canonical_owner_without_revalidating_any_fork() {
    let mut node = Node::new();
    let side = node.at(node.runtime(Some(sdk::validity(1, &[], &[10])), 3));
    let best = node.at(node.runtime(Some(sdk::validity(2, &[], &[20])), 3));
    let options = Options::default();
    let mut forks = new_forks(best, &[side], &options, node.queue());
    let transaction = transaction(development::extrinsic(37));
    let hash = transaction.hash;
    let owner = Arc::downgrade(&transaction);
    let submitted = tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        forks.submit(transaction, Submission::Checked(TransactionSource::External)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(submitted.result.unwrap(), hash);
    let before = forks.ready();
    for _ in 0..16 {
        let duplicate = submit(&mut forks, 37).await;
        assert!(
            matches!(duplicate.result.unwrap_err().into_pool_error().unwrap(), Error::AlreadyImported(duplicate) if duplicate.downcast_ref::<sp_core::H256>() == Some(&hash))
        );
        assert!(duplicate.changes.is_empty());
        assert_eq!(forks.queue.calls(), 2);
        assert_eq!(forks.entries.len(), 1);
        assert!(Arc::ptr_eq(&before, &forks.ready()));
        assert!(core::ptr::eq(
            forks.entries.entry_mut(&hash).unwrap().transaction.as_ref(),
            owner.as_ptr()
        ));
    }
    drop((before, forks));
    shukuzo_test_utils::wait::eventually(
        "the single canonical owner released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} canonical transaction references remain", owner.strong_count()),
        node.died(),
        async || owner.upgrade().is_none(),
    )
    .await;
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_pool_refusal_keeps_every_fork_and_the_ready_publication() {
    let node = Node::new();
    let rows = [
        (1, sdk::validity(10, &[], &[1])),
        (2, Err(UnknownTransaction::Custom(7).into())),
        (3, Err(InvalidTransaction::BadProof.into())),
        (4, sdk::validity(20, &[], &[])),
        (5, sdk::validity(1, &[], &[5])),
    ];
    let options = Options {
        ready: PoolLimit { count: 1, total_bytes: 1024 },
        future: PoolLimit { count: 0, total_bytes: 0 },
        ..Options::default()
    };
    let pool = node.sdk(options.clone());
    let at = node.runtime_table(&rows);
    tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        pool.maintain(ChainEvent::NewBestBlock { hash: at, tree_route: None }),
    )
    .await
    .unwrap();
    let mut forks = new_forks(node.at(at), &[], &options, node.queue());
    assert_eq!(submit(&mut forks, 1).await.result.unwrap(), sdk::hash(&development::extrinsic(1)));
    let _ = tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        pool.submit_one(at, TransactionSource::External, development::extrinsic(1)),
    )
    .await
    .unwrap()
    .unwrap();
    let before = forks.ready();
    for (calls, id) in (2..).zip(2..=5) {
        let actual = submit(&mut forks, id).await;
        let expected = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.submit_one(at, TransactionSource::External, development::extrinsic(id)),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(
            actual.result.unwrap_err().into_pool_error().unwrap(),
            Error::ImmediatelyDropped
        ));
        assert!(matches!(expected.into_pool_error().unwrap(), Error::ImmediatelyDropped));
        assert!(actual.changes.is_empty());
        assert!(Arc::ptr_eq(&before, &forks.ready()));
        assert_eq!(forks.queue.calls(), calls);
        assert_eq!(forks.entries.len(), 1);
        assert_eq!(
            pool.ready().map(|entry| *entry.hash()).collect::<Vec<_>>(),
            [sdk::hash(&development::extrinsic(1))]
        );
    }
    drop((before, forks, pool));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_makes_room_only_once_a_fork_admits_it() {
    let node = Node::new();
    let mut unshared = sdk::validity(10, &[], &[4]).unwrap();
    unshared.propagate = false;
    let rows = [
        (1, sdk::validity(1, &[], &[1])),
        (2, sdk::validity(5, &[], &[2])),
        (3, sdk::validity(10, &[], &[2])),
        (4, Ok(unshared)),
        (5, sdk::validity(10, &[], &[1])),
    ];
    let options = Options {
        ready: PoolLimit { count: 2, total_bytes: 1024 },
        future: PoolLimit { count: 0, total_bytes: 0 },
        ..Options::default()
    };
    let mut forks = new_forks(node.at(node.runtime_table(&rows)), &[], &options, node.queue());
    let hash = |id| sdk::hash(&development::extrinsic(id));
    for id in [1, 2] {
        assert_eq!(submit(&mut forks, id).await.result.unwrap(), hash(id));
    }
    for id in [3, 4] {
        let before = forks.ready();
        let refused = submit(&mut forks, id).await;
        let error = refused.result.unwrap_err().into_pool_error().unwrap();
        assert!(matches!((id, error), (3, Error::TemporarilyBanned) | (4, Error::Unactionable)));
        assert!(refused.changes.is_empty() && refused.removed.is_empty());
        assert!(Arc::ptr_eq(&before, &forks.ready()));
        assert_eq!(ready(&forks), [hash(2), hash(1)]);
        assert_eq!(forks.entries.len(), 2);
        assert!((1..=4).all(|id| !forks.best.bans.contains(&hash(id))));
    }
    let admitted = submit(&mut forks, 5).await;
    assert_eq!(admitted.result.unwrap(), hash(5));
    assert_eq!(admitted.removed, [(hash(1), TransactionStatus::Dropped)]);
    assert_eq!(ready(&forks), [hash(5), hash(2)]);
    assert!(forks.best.bans.contains(&hash(1)));
    drop(forks);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_pool_keeps_its_entries_and_bans_when_budget_refuses_displacement() {
    let node = Node::new();
    let mut heavy = sdk::validity(10, &[], &[3]).unwrap();
    heavy.requires = vec![vec![2]; 2000];
    let rows = [(1, sdk::validity(1, &[], &[1])), (2, sdk::validity(5, &[], &[2])), (3, Ok(heavy))];
    let options = Options {
        ready: PoolLimit { count: 2, total_bytes: 1024 },
        future: PoolLimit { count: 0, total_bytes: 0 },
        ..Options::default()
    };
    let best = node.at(node.runtime_table(&rows));
    let mut others = Vec::new();
    for _ in 0..5 {
        others.push(node.at(node.runtime_table(&rows)));
    }
    let mut forks = new_forks(best, &others, &options, node.queue());
    let hash = |id| sdk::hash(&development::extrinsic(id));
    for id in [1, 2] {
        assert_eq!(submit(&mut forks, id).await.result.unwrap(), hash(id));
    }
    let before = forks.ready();
    let remaining = forks.queue.budget().remaining();
    let hold = forks.queue.budget().charge(remaining - 90_000).unwrap();
    let outcome = tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        forks.submit(
            transaction(development::extrinsic(3)),
            Submission::Checked(TransactionSource::External),
        ),
    )
    .await
    .unwrap();
    drop(hold);
    let refused = outcome.unwrap();
    assert!(matches!(
        refused.result.unwrap_err().into_pool_error().unwrap(),
        Error::ImmediatelyDropped
    ));
    assert!(refused.changes.is_empty() && refused.removed.is_empty());
    assert!(Arc::ptr_eq(&before, &forks.ready()));
    assert_eq!(ready(&forks), [hash(2), hash(1)]);
    assert_eq!(forks.entries.len(), 2);
    assert!(!forks.best.bans.contains(&hash(1)) && !forks.best.bans.contains(&hash(2)));
    assert!(forks.others.iter().all(|fork| {
        fork.graph.contains(&hash(1))
            && fork.graph.contains(&hash(2))
            && !fork.bans.contains(&hash(1))
    }));
    drop((before, forks, others));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_displacement_trial_leaves_earlier_fork_bans_untouched() {
    let node = Node::new();
    let mut heavy_existing = sdk::validity(5, &[], &[2]).unwrap();
    heavy_existing.requires = vec![vec![1]; 4000];
    let best_rows = [
        (1, sdk::validity(1, &[], &[1])),
        (2, sdk::validity(5, &[], &[2])),
        (3, sdk::validity(10, &[99], &[3])),
    ];
    let other_rows = [
        (1, sdk::validity(1, &[], &[1])),
        (2, Ok(heavy_existing)),
        (3, sdk::validity(10, &[], &[3])),
    ];
    let options = Options {
        ready: PoolLimit { count: 2, total_bytes: 1024 },
        future: PoolLimit { count: 0, total_bytes: 0 },
        ..Options::default()
    };
    let best = node.at(node.runtime_table(&best_rows));
    let other = node.at(node.runtime_table(&other_rows));
    let mut forks = new_forks(best, &[other], &options, node.queue());
    let hash = |id| sdk::hash(&development::extrinsic(id));
    for id in [1, 2] {
        assert_eq!(submit(&mut forks, id).await.result.unwrap(), hash(id));
    }
    let before = forks.ready();
    let remaining = forks.queue.budget().remaining();
    let hold = forks.queue.budget().charge(remaining - 48_000).unwrap();
    let outcome = tokio::time::timeout(
        shukuzo_test_utils::wait::ANSWER,
        forks.submit(
            transaction(development::extrinsic(3)),
            Submission::Checked(TransactionSource::External),
        ),
    )
    .await
    .unwrap();
    drop(hold);
    assert!(matches!(outcome, Err(Error::ImmediatelyDropped)));
    assert!(Arc::ptr_eq(&before, &forks.ready()));
    assert!(!forks.best.bans.contains(&hash(3)));
    assert!(!forks.others[0].bans.contains(&hash(3)));
    assert_eq!(ready(&forks), [hash(2), hash(1)]);
    assert_eq!(forks.entries.len(), 2);
    drop((before, forks));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn global_and_view_eviction_release_the_same_dependency_subtree_as_sdk() {
    let rows = [
        (1, sdk::validity(1, &[], &[1])),
        (2, sdk::validity(100, &[1], &[2])),
        (3, sdk::validity(50, &[], &[3])),
    ];
    for future_count in [0, 1] {
        let mut node = Node::new();
        let options = Options {
            ready: PoolLimit { count: 2, total_bytes: 1024 },
            future: PoolLimit { count: future_count, total_bytes: 1024 },
            ..Options::default()
        };
        let pool = node.sdk(options.clone());
        let at = node.runtime_table(&rows);
        tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.maintain(ChainEvent::NewBestBlock { hash: at, tree_route: None }),
        )
        .await
        .unwrap();
        let mut forks = new_forks(node.at(at), &[], &options, node.queue());
        let mut owners = Vec::new();
        for id in 1..=3 {
            let transaction = transaction(development::extrinsic(id));
            owners.push(Arc::downgrade(&transaction));
            let actual = tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                forks.submit(transaction, Submission::Checked(TransactionSource::External)),
            )
            .await
            .unwrap()
            .unwrap();
            let expected = tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                pool.submit_one(at, TransactionSource::External, development::extrinsic(id)),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(actual.result.unwrap(), expected);
            assert_eq!(
                forks.ready().transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
                pool.ready().map(|entry| *entry.hash()).collect::<Vec<_>>()
            );
        }
        assert_eq!(forks.queue.calls(), 3);
        assert_eq!(forks.entries.len(), 1);
        assert!(forks.entries.contains(&sdk::hash(&development::extrinsic(3))));
        assert_eq!(
            forks.ready().transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
            [sdk::hash(&development::extrinsic(3))]
        );
        shukuzo_test_utils::wait::eventually(
            "SDK dependency subtree removed from canonical inventory",
            shukuzo_test_utils::wait::ANSWER,
            || format!("SDK pool status {:?}; expected mempool (1, 0)", pool.status()),
            node.died(),
            async || pool.mempool_len().await == (1, 0),
        )
        .await;
        shukuzo_test_utils::wait::eventually(
            "removed dependency owners released",
            shukuzo_test_utils::wait::ANSWER,
            || {
                format!(
                    "{} parent references; {} child references",
                    owners[0].strong_count(),
                    owners[1].strong_count()
                )
            },
            node.died(),
            async || owners[0].upgrade().is_none() && owners[1].upgrade().is_none(),
        )
        .await;
        assert!(owners[2].upgrade().is_some());
        let parent = sdk::hash(&development::extrinsic(1));
        let child = sdk::hash(&development::extrinsic(2));
        assert!(forks.best.bans.contains(&parent));
        assert_eq!(forks.best.bans.contains(&child), future_count == 1);
        let actual = submit(&mut forks, 2).await.result.unwrap_err().into_pool_error().unwrap();
        let expected = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.submit_one(at, TransactionSource::External, development::extrinsic(2)),
        )
        .await
        .unwrap()
        .unwrap_err()
        .into_pool_error()
        .unwrap();
        assert_eq!(actual.to_string(), expected.to_string());
        if future_count == 0 {
            assert!(matches!(actual, Error::ImmediatelyDropped));
            assert_eq!(forks.queue.calls(), 4);
        } else {
            assert!(matches!(actual, Error::TemporarilyBanned));
            assert_eq!(forks.queue.calls(), 3);
        }
        drop(forks);
        shukuzo_test_utils::wait::eventually(
            "remaining canonical owner released",
            shukuzo_test_utils::wait::ANSWER,
            || format!("{} canonical transaction references remain", owners[2].strong_count()),
            node.died(),
            async || owners[2].upgrade().is_none(),
        )
        .await;
        drop(pool);
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submission_bans_match_sdk_without_banning_unknown_or_ready_conflicts() {
    let node = Node::new();
    let mut local = sdk::validity(1, &[], &[4]).unwrap();
    local.propagate = false;
    let rows = [
        (1, Err(InvalidTransaction::BadProof.into())),
        (2, Err(UnknownTransaction::Custom(7).into())),
        (3, sdk::validity(1, &[], &[])),
        (4, Ok(local)),
        (5, sdk::validity(1, &[], &[5])),
        (6, sdk::validity(10, &[], &[5])),
    ];
    let at = node.at(node.runtime_table(&rows));
    let options = Options { ban_time: Duration::from_secs(7), ..Options::default() };
    let (pool, block) = sdk::new_at(&rows, options.clone(), at.block());
    let mut forks = new_forks(at, &[], &options, node.queue());
    for id in [1, 1, 2, 2, 3, 3, 4, 4, 5, 6, 6] {
        let hash = sdk::hash(&development::extrinsic(id));
        let banned = forks.best.bans.contains(&hash);
        let calls = forks.queue.calls();
        let actual = submit(&mut forks, id).await;
        let expected = sdk::submit(&pool, &block, id).await;
        match (actual.result, expected) {
            (Ok(actual), Ok(expected)) => assert_eq!(actual, expected),
            (Err(actual), Err(expected)) => {
                assert_eq!(actual.into_pool_error().unwrap().to_string(), expected.to_string())
            }
            (Ok(_), Err(error)) => panic!("native pool admitted {id}; SDK refused {error}"),
            (Err(error), Ok(_)) => panic!("native pool refused {id}: {error}; SDK admitted it"),
        }
        assert_eq!(forks.best.bans.contains(&hash), matches!(id, 1 | 3));
        assert_eq!(forks.best.bans.contains(&hash), pool.validated_pool().is_banned(&hash));
        if banned {
            assert_eq!(forks.queue.calls(), calls);
        }
        assert_eq!(
            forks.ready().transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
            sdk::inventory(&pool)
        );
    }
    drop((forks, pool));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn banned_retries_refresh_until_cleanup_passes_the_configured_duration() {
    let node = Node::new();
    let at = node.at(node.runtime(Some(Err(InvalidTransaction::BadProof.into())), 3));
    let options = Options { ban_time: Duration::from_secs(7), ..Options::default() };
    let mut forks = new_forks(at, &[], &options, node.queue());
    let hash = sdk::hash(&development::extrinsic(37));
    let first = submit(&mut forks, 37).await;
    assert!(matches!(
        first.result.unwrap_err().into_pool_error().unwrap(),
        Error::InvalidTransaction(InvalidTransaction::BadProof)
    ));
    let start = now();
    forks.best.bans.ban(start - Duration::from_secs(1), &[hash]).unwrap();
    let retry = submit(&mut forks, 37).await;
    assert!(matches!(
        retry.result.unwrap_err().into_pool_error().unwrap(),
        Error::TemporarilyBanned
    ));
    assert_eq!(forks.queue.calls(), 1);
    forks.clear_timeouts(start + Duration::from_secs(6) + Duration::from_nanos(1));
    assert!(forks.best.bans.contains(&hash));
    forks.clear_timeouts(now() + options.ban_time + Duration::from_nanos(1));
    assert!(!forks.best.bans.contains(&hash));
    let retry = submit(&mut forks, 37).await;
    assert!(matches!(
        retry.result.unwrap_err().into_pool_error().unwrap(),
        Error::InvalidTransaction(InvalidTransaction::BadProof)
    ));
    assert!(forks.best.bans.contains(&hash));
    drop(forks);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn captured_fork_selection_preserves_settled_admissions_and_sdk_ready_order() {
    let mut node = Node::new();
    let best_table = [
        (1, sdk::validity(5, &[], &[10])),
        (2, sdk::validity(1, &[10], &[11])),
        (3, sdk::validity(10, &[], &[20])),
        (4, sdk::validity(20, &[], &[10])),
    ];
    let side_table = [
        (1, sdk::validity(5, &[30], &[31])),
        (2, sdk::validity(1, &[], &[30])),
        (3, Err(InvalidTransaction::BadProof.into())),
        (4, sdk::validity(20, &[], &[32])),
    ];
    let side = node.at(node.runtime_table(&side_table));
    let best = node.at(node.runtime_table(&best_table));
    let held_a = Arc::downgrade(&best);
    let held_b = Arc::downgrade(&side);
    let options = Options::default();
    let (pool_a, block_a) = sdk::new_at(&best_table, options.clone(), best.block());
    let (pool_b, block_b) = sdk::new_at(&side_table, options.clone(), side.block());
    let mut forks = new_forks(best, &[side], &options, node.queue());
    for id in [1, 3, 2] {
        let actual = submit(&mut forks, id).await.result.unwrap();
        assert_eq!(actual, sdk::submit(&pool_a, &block_a, id).await.unwrap());
        let expected = sdk::submit(&pool_b, &block_b, id).await;
        if id == 3 {
            assert!(matches!(
                expected,
                Err(Error::InvalidTransaction(InvalidTransaction::BadProof))
            ));
        } else {
            assert_eq!(actual, expected.unwrap());
        }
    }
    let ready_a = forks.ready();
    let body_a = Arc::downgrade(ready_a.transactions().next().unwrap().data());
    assert_eq!(ready_a.at(), block_a.hash);
    assert_eq!(
        ready_a.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
        sdk::inventory(&pool_a)
    );
    assert_eq!(forks.queue.calls(), 6);
    assert!(forks.select(&block_b.hash).unwrap());
    let ready_b = forks.ready();
    assert_eq!(ready_b.at(), block_b.hash);
    assert_eq!(
        ready_b.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
        sdk::inventory(&pool_b)
    );
    assert_eq!(forks.queue.calls(), 6);
    assert!(ready_b.transactions().all(|entry| entry.at().hash == block_b.hash));
    assert_eq!(
        submit(&mut forks, 4).await.result.unwrap(),
        sdk::submit(&pool_b, &block_b, 4).await.unwrap()
    );
    assert!(matches!(sdk::submit(&pool_a, &block_a, 4).await, Err(Error::TemporarilyBanned)));
    assert_eq!(forks.queue.calls(), 8);
    for (hash, pool) in [(block_a.hash, &pool_a), (block_b.hash, &pool_b)] {
        assert!(forks.select(&hash).unwrap());
        let ready = forks.ready();
        assert_eq!(ready.at(), hash);
        assert!(ready.transactions().all(|entry| entry.at().hash == hash));
        assert_eq!(
            ready.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
            sdk::inventory(pool)
        );
        assert_eq!(forks.queue.calls(), 8);
    }
    assert_eq!(
        ready_a.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
        [3, 1, 2].map(|id| sdk::hash(&development::extrinsic(id)))
    );
    assert_eq!(
        ready_b.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
        [2, 1].map(|id| sdk::hash(&development::extrinsic(id)))
    );
    drop(forks);
    assert!(held_a.upgrade().is_some());
    assert!(held_b.upgrade().is_some());
    assert!(body_a.upgrade().is_some());
    drop(ready_a);
    shukuzo_test_utils::wait::eventually(
        "old ready state and its exclusive transaction released",
        shukuzo_test_utils::wait::ANSWER,
        || {
            format!(
                "{} state references; {} transaction references",
                held_a.strong_count(),
                body_a.strong_count()
            )
        },
        node.died(),
        async || held_a.upgrade().is_none() && body_a.upgrade().is_none(),
    )
    .await;
    assert!(held_b.upgrade().is_some());
    drop(ready_b);
    shukuzo_test_utils::wait::eventually(
        "last ready state released",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} state references remain", held_b.strong_count()),
        node.died(),
        async || held_b.upgrade().is_none(),
    )
    .await;
    drop((pool_a, pool_b));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_selection_reserves_its_complete_publication_before_changing_best() {
    let node = Node::new();
    let side = node.at(node.runtime(Some(sdk::validity(1, &[], &[10])), 3));
    let best = node.at(node.runtime(Some(sdk::validity(2, &[], &[20])), 3));
    let hash = side.block().hash;
    let options = Options::default();
    let mut forks = new_forks(best, &[side], &options, node.queue());
    assert_eq!(
        submit(&mut forks, 37).await.result.unwrap(),
        sdk::hash(&development::extrinsic(37))
    );
    let before = forks.ready();
    let budget = Arc::clone(forks.queue.budget());
    let available = before._charge.bytes();
    let held = budget.charge(budget.remaining() - available).unwrap();
    assert!(matches!(forks.select(&hash), Err(Error::ImmediatelyDropped)));
    assert_eq!(budget.remaining(), available);
    assert!(Arc::ptr_eq(&before, &forks.ready()));
    assert_eq!(forks.best.at.block().hash, before.at());
    assert_eq!(forks.others[0].at.block().hash, hash);
    assert_eq!(forks.entries.len(), 1);
    assert_eq!(forks.queue.calls(), 2);
    drop(held);
    assert!(forks.select(&hash).unwrap());
    assert_eq!(forks.ready().at(), hash);
    assert_eq!(forks.queue.calls(), 2);
    assert_ne!(before.at(), hash);
    drop((before, forks));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maintenance_workspace_reservation_serves_maintenance_under_exhausted_shared_budget() {
    let node = Node::new();
    let base = node.runtime_table(&[(37, sdk::validity(10, &[], &[10]))]);
    let next = node.child(base);
    let options = Options::default();
    let queue = node.queue();
    let budget = Arc::clone(queue.budget());
    let before = budget.remaining();
    let mut forks = new_forks(node.at(base), &[], &options, queue);
    let expected = crate::pool::forks::maintenance_bytes(options.ready.count, options.future.count);
    assert!(before - budget.remaining() >= expected);
    assert_eq!(
        submit(&mut forks, 37).await.result.unwrap(),
        sdk::hash(&development::extrinsic(37))
    );
    let enactment = Enactment { parent: base, reorg: false, restored: &[] };
    let _ = forks.advance(&node.at(next), &[], &[], &[], &enactment).unwrap();
    // Exhaust the shared metadata budget completely: transient maintenance operations draw from
    // the pre-reserved workspace and still succeed without touching shared headroom.
    let held = budget.charge(budget.remaining()).unwrap();
    assert_eq!(budget.remaining(), 0);
    assert!(!forks.stale(&[]).unwrap().transactions.is_empty());
    assert!(forks.finalized_candidates(100).unwrap().transactions.len() <= 1);
    assert!(!forks.former_ready().views.is_empty());
    assert!(forks.missing_at(&next, |_| false).unwrap().transactions.is_empty());
    drop((held, forks));
    assert_eq!(budget.remaining(), before);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn views_waiting_for_finality_make_room_for_every_operation() {
    let node = Node::new();
    let mut tip = node
        .runtime_table(&[(37, sdk::validity(10, &[], &[10])), (38, sdk::validity(5, &[], &[20]))]);
    let mut forks = new_forks(node.at(tip), &[], &Options::default(), node.queue());
    let first = submit(&mut forks, 37).await.result.unwrap();
    let budget = Arc::clone(forks.queue.budget());
    let mut held = None;
    let mut next = |forks: &mut Forks| {
        tip = node.child(tip);
        let enactment = Enactment { parent: forks.best().hash, reorg: false, restored: &[] };
        let _ = forks.advance(&node.at(tip), &[], &[], &[], &enactment).unwrap();
    };
    for _ in 0..10 {
        let before = budget.remaining();
        next(&mut forks);
        if held.is_none() {
            let view = before - budget.remaining();
            held = Some(budget.charge(budget.remaining() - budget.limit() / 2 - 3 * view).unwrap());
        }
    }
    let published = forks.former_ready();
    assert!((2..10).contains(&published.views.len()));
    // Submissions took the free half before the next block, submission and removal.
    let filled = budget.charge(budget.remaining()).unwrap();
    next(&mut forks);
    drop(filled);
    next(&mut forks);
    let filled = budget.charge(budget.remaining()).unwrap();
    let second = submit(&mut forks, 38).await.result.unwrap();
    drop(filled);
    next(&mut forks);
    let filled = budget.charge(budget.remaining()).unwrap();
    forks.remove(&[first]).unwrap();
    assert_eq!(ready(&forks), [second]);
    assert!(published.views.iter().all(|view| view.upgrade().is_none()));
    drop((filled, held, forks));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admission_reserves_every_ban_of_a_queue_a_block_left_above_its_limit() {
    let node = Node::new();
    let future: Vec<_> = (2..=62).map(|id| u8::try_from(id).unwrap()).collect();
    let mut rows = vec![(1, sdk::validity(1, &[], &[1])), (63, sdk::validity(9, &[], &[63]))];
    rows.extend(future.iter().map(|id| (u32::from(*id), sdk::validity(1, &[100 + id], &[*id]))));
    let options = Options {
        ready: PoolLimit { count: 1, total_bytes: 1 << 20 },
        future: PoolLimit { count: 64, total_bytes: 1 << 20 },
        ..Options::default()
    };
    let base = node.runtime_table(&rows);
    let mut forks = new_forks(node.at(base), &[], &options, node.queue());
    for id in 1..=62 {
        let _ = submit(&mut forks, id).await.result.unwrap();
    }
    let budget = Arc::clone(forks.queue.budget());
    let next = node.at(node.child(base));
    let tags: Vec<_> = future.iter().map(|id| 100 + id).collect();
    let included = crate::pool::validation::tests::valid(
        transaction(development::extrinsic(64)),
        next.block(),
        sdk::validity(1, &[], &tags).unwrap(),
        &budget,
    )
    .unwrap();
    let enactment = Enactment { parent: base, reorg: false, restored: &[] };
    let _ = forks.advance(&next, &[], &[included], &[], &enactment).unwrap();
    assert_eq!(ready(&forks).len(), 62);
    let (entered, resume) = forks.validator().hold_validating();
    let exhaust = async {
        entered.await.unwrap();
        let held = budget.charge(budget.remaining() - 1024).unwrap();
        resume.send(()).unwrap();
        held
    };
    let (refused, held) = tokio::join!(submit(&mut forks, 63), exhaust);
    let error = refused.result.unwrap_err().into_pool_error().unwrap();
    assert!(matches!(error, Error::ImmediatelyDropped));
    assert_eq!(ready(&forks).len(), 62);
    drop(held);
    let last = submit(&mut forks, 63).await.result.unwrap();
    assert_eq!(ready(&forks), [last]);
    for id in 1..=62 {
        assert!(forks.best.bans.contains(&sdk::hash(&development::extrinsic(id))));
    }
    drop((forks, next));
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revalidation_gives_the_sdk_subtree_order_at_the_next_state() {
    for siblings in [false, true] {
        let node = Node::new();
        let rows = [
            (1, sdk::validity(100, &[], &[10])),
            (2, sdk::validity(1, &[10], &[20])),
            (3, sdk::validity(1, if siblings { &[10][..] } else { &[] }, &[30])),
        ];
        let pool = node.sdk_revalidation();
        let parent = node.runtime_table(&rows);
        tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.maintain(ChainEvent::NewBestBlock { hash: parent, tree_route: None }),
        )
        .await
        .unwrap();
        let options = Options::default();
        let mut forks = new_forks(node.at(parent), &[], &options, node.queue());
        for id in if siblings { [1, 2, 3] } else { [3, 1, 2] } {
            let actual = submit(&mut forks, id).await.result.unwrap();
            assert_eq!(
                actual,
                tokio::time::timeout(
                    shukuzo_test_utils::wait::ANSWER,
                    pool.submit_one(
                        parent,
                        TransactionSource::External,
                        development::extrinsic(id)
                    )
                )
                .await
                .unwrap()
                .unwrap()
            );
        }
        let before = forks.ready();
        assert_eq!(
            before.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
            pool.ready().map(|entry| *entry.hash()).collect::<Vec<_>>()
        );
        assert_eq!(forks.queue.calls(), 3);
        let next = node.child(parent);
        for _ in 0..2 {
            tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                pool.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None }),
            )
            .await
            .unwrap();
        }
        let expected: Vec<_> = pool.ready().map(|entry| *entry.hash()).collect();
        assert_ne!(before.transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(), expected);
        let changed = revalidate(&mut forks, &node, next).await;
        assert_eq!(changed.statuses, [], "a ready transaction that stays ready has no news");
        assert_eq!(changed.removed, []);
        assert_eq!(ready(&forks), expected);
        assert_eq!(forks.ready().at(), next);
        assert!(forks.ready().transactions().all(|entry| entry.at().hash == next));
        assert_eq!(forks.queue.calls(), 6);
        assert_eq!(before.at(), parent);
        assert_eq!(before.transactions().len(), 3);
        drop((before, forks, pool));
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_fork_calls_release_workers_before_following_submissions() {
    let mut node = Node::new();
    let first_side = node.at(node.runtime(None, 1));
    let second_side = node.at(node.runtime(None, 2));
    let best = node.at(node
        .runtime_table(&[(37, sdk::validity(1, &[], &[37])), (38, sdk::validity(1, &[], &[38]))]));
    let options = Options::default();
    let mut forks = new_forks(best, &[first_side, second_side], &options, node.queue());
    let first = submit(&mut forks, 37).await.result.unwrap();
    assert_eq!(first, sdk::hash(&development::extrinsic(37)));
    assert_eq!(forks.entries.entry_mut(&first).unwrap().judgements.len(), 1);
    assert!(forks.others.iter().all(|fork| !fork.bans.contains(&first)));
    shukuzo_test_utils::wait::eventually(
        "failed calls released their workers",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} workers available", forks.queue.available_work()),
        node.died(),
        async || forks.queue.available_work() == 2,
    )
    .await;
    let second = submit(&mut forks, 38).await.result.unwrap();
    assert_eq!(second, sdk::hash(&development::extrinsic(38)));
    assert_eq!(forks.entries.entry_mut(&second).unwrap().judgements.len(), 1);
    assert_eq!(forks.queue.calls(), 2);
    shukuzo_test_utils::wait::eventually(
        "following calls released their workers",
        shukuzo_test_utils::wait::ANSWER,
        || format!("{} workers available", forks.queue.available_work()),
        node.died(),
        async || forks.queue.available_work() == 2,
    )
    .await;
    assert_eq!(
        forks.ready().transactions().map(|entry| *entry.hash()).collect::<Vec<_>>(),
        [first, second]
    );
    drop(forks);
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revalidation_excludes_invalid_dependency_subtrees_as_sdk_does() {
    for invalid_id in [1, 2, 4] {
        let node = Node::new();
        let rows = [
            (1, sdk::validity(100, &[], &[10])),
            (2, sdk::validity(20, &[10], &[20])),
            (3, sdk::validity(30, &[10], &[30])),
            (4, sdk::validity(10, &[20, 30], &[40])),
            (5, sdk::validity(5, &[], &[50])),
            (6, sdk::validity(99, &[99], &[60])),
        ];
        let pool = node.sdk_revalidation();
        let parent = node.runtime_table(&rows);
        tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.maintain(ChainEvent::NewBestBlock { hash: parent, tree_route: None }),
        )
        .await
        .unwrap();
        let options = Options::default();
        let mut forks = new_forks(node.at(parent), &[], &options, node.queue());
        for id in 1..=6 {
            let actual = submit(&mut forks, id).await.result.unwrap();
            let expected = tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                pool.submit_one(parent, TransactionSource::External, development::extrinsic(id)),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(actual, expected);
        }
        let before = forks.ready();
        assert_eq!(before.transactions().len(), 5);
        assert_eq!(forks.best.graph.status().future, 1);
        let updated: Vec<_> = rows
            .into_iter()
            .map(|(id, validity)| {
                (
                    id,
                    if id == invalid_id || id == 6 {
                        Err(InvalidTransaction::Stale.into())
                    } else {
                        validity
                    },
                )
            })
            .collect();
        let next = node.runtime_table_at(parent, &updated);
        for _ in 0..2 {
            tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                pool.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None }),
            )
            .await
            .unwrap();
        }
        let expected: Vec<_> = pool.ready().map(|entry| *entry.hash()).collect();
        let expected_ids: &[u32] = match invalid_id {
            1 => &[5],
            2 => &[1, 3, 5],
            4 => &[1, 3, 2, 5],
            // reason: the loop selects only these three invalid transactions.
            _ => unreachable!("the three selected invalid transactions"),
        };
        assert_eq!(
            expected,
            expected_ids
                .iter()
                .map(|id| sdk::hash(&development::extrinsic(*id)))
                .collect::<Vec<_>>()
        );
        let changed = revalidate(&mut forks, &node, next).await;
        assert_eq!(ready(&forks), expected, "transaction {invalid_id} became invalid");
        assert!(forks.ready().transactions().all(|fact| fact.at().hash == next));
        let mut left: Vec<_> = (1..=5)
            .filter(|id| !expected_ids.contains(id))
            .map(|id| sdk::hash(&development::extrinsic(id)))
            .collect();
        left.sort_unstable();
        let mut removed: Vec<_> = changed.removed.iter().map(|(hash, _)| *hash).collect();
        removed.sort_unstable();
        assert_eq!(removed, left);
        assert!(
            changed.removed.iter().all(|(_, status)| *status == TransactionStatus::Invalid),
            "a refused transaction and those that need it end as invalid"
        );
        assert_eq!(changed.statuses, []);
        assert_eq!(forks.queue.calls(), 11);
        assert_eq!(forks.best.graph.status().future, 1);
        assert_eq!(forks.best.graph.status().future, pool.status().future);
        let refused = submit(&mut forks, invalid_id).await.result.unwrap_err();
        assert!(matches!(refused.into_pool_error(), Ok(Error::TemporarilyBanned)));
        assert_eq!(before.at(), parent);
        assert_eq!(before.transactions().len(), 5);
        drop((before, forks, pool));
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revalidation_keeps_sdk_unlock_order_after_sibling_invalidation() {
    for (invalid_id, surviving) in [(2, [1, 3, 4]), (3, [1, 4, 2]), (4, [1, 3, 2])] {
        let node = Node::new();
        let rows = [
            (1, sdk::validity(100, &[], &[10])),
            (2, sdk::validity(1, &[10], &[20])),
            (3, sdk::validity(1, &[10], &[30])),
            (4, sdk::validity(1, &[10], &[40])),
        ];
        let pool = node.sdk_revalidation();
        let parent = node.runtime_table(&rows);
        tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            pool.maintain(ChainEvent::NewBestBlock { hash: parent, tree_route: None }),
        )
        .await
        .unwrap();
        let options = Options::default();
        let mut forks = new_forks(node.at(parent), &[], &options, node.queue());
        for id in 1..=4 {
            let actual = submit(&mut forks, id).await.result.unwrap();
            let expected = tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                pool.submit_one(parent, TransactionSource::External, development::extrinsic(id)),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(actual, expected);
        }
        let before = forks.ready();
        let updated: Vec<_> = rows
            .into_iter()
            .map(|(id, validity)| {
                (
                    id,
                    if id == invalid_id { Err(InvalidTransaction::Stale.into()) } else { validity },
                )
            })
            .collect();
        let next = node.runtime_table_at(parent, &updated);
        for _ in 0..2 {
            tokio::time::timeout(
                shukuzo_test_utils::wait::ANSWER,
                pool.maintain(ChainEvent::NewBestBlock { hash: next, tree_route: None }),
            )
            .await
            .unwrap();
        }
        let expected: Vec<_> = pool.ready().map(|fact| *fact.hash()).collect();
        assert_eq!(expected, surviving.map(|id| sdk::hash(&development::extrinsic(id))));
        let changed = revalidate(&mut forks, &node, next).await;
        assert_eq!(ready(&forks), expected, "sibling {invalid_id} became invalid");
        assert_eq!(
            forks.ready().transactions().map(|fact| fact.data().encode()).collect::<Vec<_>>(),
            pool.ready().map(|fact| fact.data().encode()).collect::<Vec<_>>()
        );
        assert_eq!(
            changed.removed,
            [(sdk::hash(&development::extrinsic(invalid_id)), TransactionStatus::Invalid)]
        );
        assert_eq!(forks.queue.calls(), 8);
        assert!(forks.ready().transactions().all(|fact| fact.at().hash == next));
        assert_eq!(before.at(), parent);
        assert_eq!(before.transactions().len(), 4);
        drop((before, forks, pool));
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operational_revalidation_errors_stay_unbanned() {
    let node = Node::new();
    let rows = [
        (1, sdk::validity(30, &[], &[10])),
        (2, sdk::validity(20, &[], &[20])),
        (3, sdk::validity(10, &[], &[30])),
    ];
    let parent = node.runtime_table(&rows);
    let options = Options::default();
    let mut forks = new_forks(node.at(parent), &[], &options, node.queue());
    let mut submitted = Vec::new();
    for id in 1..=3 {
        submitted.push(submit(&mut forks, id).await.result.unwrap());
    }
    let next = node.runtime_at(parent, None, 3);
    let at = node.at(next);
    let number = at.block().number;
    let enactment = Enactment { parent: forks.best().hash, reorg: false, restored: &[] };
    assert_eq!(forks.advance(&at, &[], &[], &[], &enactment).unwrap().removed, []);
    forks.forget(number);
    let mut stale = forks.stale(&[]).unwrap();
    let mut answers = Vec::new();
    while let Some(StaleTransaction { transaction, source }) = stale.transactions.pop() {
        let validation = forks.try_validate(&transaction, source).unwrap();
        let completed = tokio::time::timeout(
            shukuzo_test_utils::wait::ANSWER,
            crate::pool::validation::Validation::wait(validation),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(completed.result().is_err());
        answers.push((transaction.hash, completed));
    }
    assert_eq!(answers.len(), 3);
    let changed = forks.resubmit(&answers).unwrap();
    assert_eq!(changed.removed.len(), 3);
    assert_eq!(ready(&forks), []);
    assert!(submitted.iter().all(|hash| !forks.best.bans.contains(hash)));
    drop((answers, at, forks));
    node.shutdown().await;
}
