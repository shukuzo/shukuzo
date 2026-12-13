use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Waker};
use core::time::Duration;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{ReadableDatabase as _, ReadableTableMetadata as _};
use sc_client_api::backend::{
    Backend as _, BlockImportOperation as _, NewBlockState, TrieCacheContext,
};
use shukuzo_core::block::Block;
use shukuzo_test_support::{generated, history, justification};
use sp_core::Pair as _;
use sp_state_machine::Backend as _;
use sp_storage::StateVersion;

use crate::execution::validation::{Trust, joined, next, ranges};

impl crate::Store {
    pub(crate) fn history_trust(&self) -> Result<Trust, crate::StoreError> {
        Ok(self.check_validation()?.trust)
    }
}

#[test]
fn widening_a_window_reconsiders_validation_without_pending_files() {
    let chain = crate::store::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(1));
    let mut head = chain.headers[0].clone();
    for value in [1, 2] {
        let (header, writes) = chain.child(&store, &head, (b"window", vec![value]), &[]);
        crate::store::tests::import(&store, &header, writes, Vec::new(), NewBlockState::Final)
            .unwrap();
        head = header;
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::execution::EXECUTED)
        .unwrap()
        .insert(head.number, head.number)
        .unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::VALIDATED, head.number)
        .unwrap();
    store.commit_unfinalized(write).unwrap();
    assert_eq!(store.validated().unwrap(), Some(head.number));
    assert_eq!(store.core().published.load().published.first_kept, 0);
    assert!(
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::store::PENDING)
            .unwrap()
            .is_empty()
            .unwrap()
    );
    drop(store);

    let store = chain.reopen_pruned(
        directory.path(),
        crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(2),
            blocks: core::num::NonZeroU32::new(2),
        },
    );
    assert_eq!(store.window().start, head.number - 1);
    assert_eq!(store.validated().unwrap(), None);
    assert_eq!(store.execution_status().unwrap().1, None);
    let read = store.core().db.begin_read().unwrap();
    assert!(
        read.open_table(crate::store::METADATA)
            .unwrap()
            .get(crate::store::VALIDATED)
            .unwrap()
            .is_none()
    );
    assert!(read.open_table(crate::store::PENDING).unwrap().is_empty().unwrap());
    let mut published = store.core().opened(store.core().facts()).unwrap();
    published.published.validated = Some(head.number);
    store.core().install(published);
    assert_eq!(store.validated().unwrap(), Some(head.number));
    assert_eq!(store.execution_status().unwrap().1, Some(head.number));
}

/// Repeated ticks and unrelated commits have no validation update to serialize.
#[test]
fn unchanged_validation_opens_no_write() {
    let (_directory, store, _execution) = crate::execution::tests::starting();
    store.refresh_validated().unwrap();
    let pool = rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap();
    for unrelated_commit in [false, true] {
        if unrelated_commit {
            store.commit_unfinalized(store.core().db.begin_write().unwrap()).unwrap();
        }
        let write = store.core().db.begin_write().unwrap();
        let captured = Arc::clone(&store);
        let (finished, completion) = std::sync::mpsc::sync_channel(1);
        pool.spawn(move || {
            crate::probe::tests::clear(crate::probe::Site::ValidationStarted);
            crate::probe::tests::clear(crate::probe::Site::ValidatedRangeJoined);
            let result = (|| {
                for _ in 0..3 {
                    captured.refresh_validated()?;
                    let _ = captured.history_trust()?;
                }
                Ok::<_, crate::StoreError>((
                    crate::probe::tests::counted(crate::probe::Site::ValidationStarted),
                    crate::probe::tests::counted(crate::probe::Site::ValidatedRangeJoined),
                ))
            })();
            finished.send(result).unwrap();
        });
        let result = completion.recv_timeout(Duration::from_secs(10));
        drop(write);
        assert_eq!(
            result.unwrap().unwrap(),
            (0, 0),
            "validation completes without a writer; unrelated commit: {unrelated_commit}"
        );
    }
}

/// Records whether unpin wakes a pending change before releasing the writer.
struct PinWake {
    store: Arc<crate::Store>,
    under_writing: AtomicBool,
}

impl std::task::Wake for PinWake {
    fn wake(self: Arc<Self>) {
        self.under_writing.store(self.store.core().writing.is_locked(), Ordering::Relaxed);
    }
}

/// Under `--state-pruning 1`, a pin two blocks below the head lowers the floor below the
/// executed range, so the refresh records no VALIDATED with the pin and the head without it.
/// The refresh derives that floor and unpin changes the tree under writing.
#[test]
fn refresh_validated_orders_against_a_pin_change() {
    for unpin_first in [true, false] {
        let chain = crate::store::tests::Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(1));
        let pinned = chain.headers[0].clone();
        store.pin_block(pinned.hash()).unwrap();
        let mut head = pinned.clone();
        for value in [1, 2] {
            let (header, writes) = chain.child(&store, &head, (b"refresh", vec![value]), &[]);
            crate::store::tests::import(&store, &header, writes, Vec::new(), NewBlockState::Final)
                .unwrap();
            head = header;
        }
        let write = store.core().db.begin_write().unwrap();
        let _ = write
            .open_table(crate::execution::EXECUTED)
            .unwrap()
            .insert(pinned.number + 1, head.number)
            .unwrap();
        let _ = write
            .open_table(crate::store::METADATA)
            .unwrap()
            .insert(crate::store::VALIDATED, pinned.number + 1)
            .unwrap();
        store.commit_unfinalized(write).unwrap();
        let unpin = || {
            let signal = Arc::new(PinWake {
                store: Arc::clone(&store),
                under_writing: AtomicBool::new(false),
            });
            let waker = Waker::from(Arc::clone(&signal));
            let mut changed = core::pin::pin!(store.changed().unwrap());
            assert!(changed.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
            std::thread::scope(|scope| {
                let tree = store.tree().read();
                let unpin = std::thread::Builder::new()
                    .spawn_scoped(scope, || store.unpin_block(pinned.hash()))
                    .unwrap();
                shukuzo_test_utils::wait::until(
                    "unpin queues to write the pin tree",
                    shukuzo_test_utils::wait::START,
                    || format!("lowest pin: {:?}", tree.lowest_pin()),
                    || store.tree().try_read().is_none(),
                );
                assert!(store.core().writing.is_locked(), "unpin takes writing before the tree");
                assert_eq!(tree.lowest_pin(), Some(pinned.number));
                drop(tree);
                unpin.join().unwrap();
            });
            assert!(
                signal.under_writing.load(Ordering::Relaxed),
                "unpin wakes the waiter under writing"
            );
            assert_eq!(store.tree().read().lowest_pin(), None);
        };
        if unpin_first {
            unpin();
        }
        let refreshing = Arc::clone(&store);
        crate::probe::tests::once(crate::probe::Site::Committing, move || {
            assert!(
                refreshing.core().writing.is_locked(),
                "refresh derives the floor under writing"
            );
            assert_eq!(
                refreshing.tree().read().lowest_pin(),
                (!unpin_first).then_some(pinned.number)
            );
        });
        store.refresh_validated().unwrap();
        assert!(!crate::probe::tests::waiting(crate::probe::Site::Committing));
        assert_eq!(store.validated().unwrap(), unpin_first.then_some(head.number));
        if !unpin_first {
            unpin();
            assert_eq!(store.validated().unwrap(), None);
        }
    }
}

/// An upper range never releases itself; the fold can delay a joined prefix further.
#[test]
fn joined_history_waits_for_both_execution_and_finality() {
    let directory = shukuzo_test_utils::directory::scratch();
    let db = redb::Database::create(directory.path().join("join.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let mut executed = write.open_table(crate::execution::EXECUTED).unwrap();
    let _ = executed.insert(4096, 12287).unwrap();
    assert_eq!(joined(ranges(&executed).unwrap(), 0), None);
    let _ = executed.insert(0, 0).unwrap();
    assert_eq!(joined(ranges(&executed).unwrap(), 0), Some(0));
    let _ = executed.insert(1, 4095).unwrap();
    let held = ranges(&executed).unwrap();
    drop(executed);
    assert_eq!(next(held.clone(), 0, Trust::Warp, None), Some(0));
    // reason: the validated prefix ends where a joined range does, so a range the fold has not
    // passed waits whole.
    assert_eq!(next(held.clone(), 0, Trust::Fold { through: 199 }, Some(0)), Some(0));
    assert_eq!(next(held.clone(), 0, Trust::Fold { through: 199 }, None), Some(0));
    // reason: each transaction joins one executed range past the validated prefix.
    assert_eq!(next(held.clone(), 0, Trust::Fold { through: 12287 }, Some(0)), Some(4095));
    assert_eq!(next(held, 0, Trust::Fold { through: 12287 }, Some(4095)), Some(12287));
    write.commit().unwrap();
    drop(db);
    let db = redb::Database::open(directory.path().join("join.redb")).unwrap();
    assert_eq!(
        joined(
            ranges(&db.begin_read().unwrap().open_table(crate::execution::EXECUTED).unwrap())
                .unwrap(),
            0
        ),
        Some(12287)
    );
}

/// A fold limit inside an executed range leaves the validated prefix at the range before it: the
/// range waits whole, its blocks refuse, and refreshing under the same limit repeats no
/// validation. The enactment proof moves the limit past the range's end, and one validation joins
/// it.
#[test]
fn a_range_the_fold_has_not_passed_waits_whole() {
    const ENACTED: u32 = 47;
    const FORK: usize = 100;
    const WARP: usize = 128;
    let keys = [
        sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32]),
    ];
    let mut headers = vec![generated::genesis()];
    while headers.len() <= WARP {
        let parent = headers.last().unwrap();
        let mut header = history::child(parent, parent.state_root);
        if header.number == 2 {
            header.digest.push(sp_runtime::DigestItem::Consensus(
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
                    sp_consensus_grandpa::ScheduledChange {
                        next_authorities: vec![(keys[1].public(), 1)],
                        delay: ENACTED - 2,
                    },
                )
                .encode(),
            ));
        }
        headers.push(header);
    }
    let forks = [(0, 0, 0), (FORK, 1, 1)].map(|(number, set_id, key)| {
        sc_consensus_grandpa::AuthoritySetHardFork::<Block> {
            block: (headers[number].hash(), number as u32),
            set_id,
            authorities: vec![(keys[key].public(), 1)],
            last_finalized: None,
        }
    });
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        [(sp_storage::well_known_keys::CODE.to_vec(), generated::code())],
        &forks,
    ))
    .unwrap();
    let (chain, storage) = crate::chain::Request::new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::Store::open(
        directory.path(),
        chain,
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let proof = |number: usize, key: usize| {
        justification::justification(
            &headers[number],
            core::slice::from_ref(&keys[key]),
            1,
            key as u64,
        )
    };
    store
        .warp(&[
            crate::finality::WarpSyncFragment {
                header: headers[FORK].clone(),
                justification: proof(FORK, 1),
            },
            crate::finality::WarpSyncFragment {
                header: headers[WARP].clone(),
                justification: proof(WARP, 1),
            },
        ])
        .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage.clone(), StateVersion::V1).unwrap();
    operation
        .set_block_data(headers[WARP].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let _ = crate::testing::record_ancestry(
        &store,
        headers[..WARP].iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
    let (first, second) = (31, 63);
    let execution = crate::execution::Backend::genesis(Arc::clone(&store), &storage).unwrap();
    let mut run = crate::execution::Run::new(Arc::clone(&execution), 1 << 20).unwrap();
    for number in 1..=second {
        let index = number as usize;
        run.apply_raw(
            headers[index].hash(),
            crate::execution::tests::empty_changes(&execution, &headers[index - 1]),
            StateVersion::V1,
        )
        .unwrap();
        if number == first {
            run.record().unwrap();
        }
    }
    run.record().unwrap();
    drop((run, execution));
    assert_eq!(store.history_trust().unwrap(), Trust::Fold { through: ENACTED - 1 });
    assert_eq!(store.validated().unwrap(), Some(first));
    let answers = |number: u32| {
        store.state_at(headers[number as usize].hash(), TrieCacheContext::Trusted).is_ok_and(
            |state| matches!(state.storage(sp_storage::well_known_keys::CODE), Ok(Some(_))),
        )
    };
    assert!(answers(first));
    for number in [first + 1, ENACTED - 1, second] {
        assert!(!answers(number), "block {number} waits for its range");
    }
    let waiting = || {
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::store::PENDING)
            .unwrap()
            .len()
            .unwrap()
    };
    assert_ne!(waiting(), 0);
    crate::probe::tests::clear(crate::probe::Site::ValidationStarted);
    crate::probe::tests::clear(crate::probe::Site::ValidatedRangeJoined);
    for _ in 0..3 {
        store.refresh_validated().unwrap();
    }
    assert_eq!(
        (
            crate::probe::tests::counted(crate::probe::Site::ValidationStarted),
            crate::probe::tests::counted(crate::probe::Site::ValidatedRangeJoined)
        ),
        (0, 0),
        "an unchanged limit repeats no validation"
    );
    let received = [ENACTED as usize, FORK + 10].map(|number| {
        (
            headers[number].hash(),
            Some(sp_runtime::Justifications::from((
                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                proof(number, usize::from(number > ENACTED as usize)).encode(),
            ))),
        )
    });
    let _ = store.settle_justifications(1, &received).unwrap();
    store.refresh_validated().unwrap();
    assert_eq!(store.validated().unwrap(), Some(second));
    assert_eq!(
        (
            crate::probe::tests::counted(crate::probe::Site::ValidationStarted),
            crate::probe::tests::counted(crate::probe::Site::ValidatedRangeJoined)
        ),
        (1, 1),
        "the moved limit validates once and joins the range"
    );
    assert_eq!(waiting(), 0);
    for number in [first + 1, ENACTED - 1, second] {
        assert!(answers(number), "block {number}");
    }
}

#[test]
fn validation_cache_reconsiders_an_unpin_without_a_commit() {
    let chain = crate::store::tests::Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(1));
    let first = &chain.headers[0];
    store.pin_block(first.hash()).unwrap();
    let mut head = first.clone();
    for value in [1, 2] {
        let (header, writes) = chain.child(&store, &head, (b"pinned", vec![value]), &[]);
        crate::store::tests::import(&store, &header, writes, Vec::new(), NewBlockState::Final)
            .unwrap();
        head = header;
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::execution::EXECUTED)
        .unwrap()
        .insert(first.number + 1, head.number)
        .unwrap();
    store.commit_unfinalized(write).unwrap();
    let published = store.core().published.load_full();
    let before = crate::store::tests::finalization::snapshot(&store);
    let pinned = store.check_validation().unwrap();
    assert_eq!(pinned.inputs, (published.commit, u64::from(first.number)));
    assert_eq!(pinned.floor, first.number);
    assert_eq!(pinned.trust, Trust::Fold { through: head.number });
    assert_eq!(pinned.through, None);
    assert!(Arc::ptr_eq(&pinned, &store.check_validation().unwrap()));

    store.unpin_block(first.hash());
    assert!(Arc::ptr_eq(&published, &store.core().published.load_full()));
    let unpinned = store.check_validation().unwrap();
    assert!(!Arc::ptr_eq(&pinned, &unpinned));
    assert_eq!(unpinned.inputs, (published.commit, u64::MAX));
    assert_eq!(unpinned.floor, head.number);
    assert_eq!(unpinned.trust, Trust::Warp);
    assert_eq!(unpinned.through, Some(head.number));
    assert!(Arc::ptr_eq(&unpinned, &store.check_validation().unwrap()));
    assert_eq!(crate::store::tests::finalization::snapshot(&store), before);
}
