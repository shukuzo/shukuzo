use core::assert_matches;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::Arc;

use shukuzo_store::chain::{Chain, Request};

use crate::execution::{
    Connection, ExecutionError, Pending, Phase, Run, Scheduler, Span, Step, Work, consensus_error,
    instances, runtimes,
};

fn chain_with_blocks_per_file(blocks_per_file: u32) -> Arc<Chain> {
    let directory = shukuzo_test_utils::directory::scratch();
    let document =
        shukuzo_test_support::spec::small(&[shukuzo_test_support::spec::small_genesis()]);
    let input = Request::new(
        &document,
        &crate::tests::executor(),
        core::num::NonZeroU32::new(blocks_per_file),
    )
    .unwrap()
    .0;
    let store = shukuzo_store::Store::open(
        directory.path(),
        input,
        Vec::new(),
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::tests::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: crate::service::CACHE_BYTES,
                open_files: crate::service::OPEN_FILES,
            },
        },
        None,
        &crate::tests::RANDOMNESS,
    )
    .unwrap();
    Arc::clone(store.chain())
}

fn chain() -> Arc<Chain> {
    static CHAIN: std::sync::LazyLock<Arc<Chain>> =
        std::sync::LazyLock::new(|| chain_with_blocks_per_file(32));
    Arc::clone(&CHAIN)
}

fn end(files: u32) -> u32 {
    files.checked_mul(chain().blocks_per_file()).unwrap().checked_sub(1).unwrap()
}
fn scheduler(slots: usize, files: u32) -> Scheduler {
    Scheduler::new(
        NonZeroUsize::new(slots).unwrap(),
        Span::new(&chain(), 0, end(files)).unwrap(),
        chain(),
    )
}
fn known(scheduler: &Scheduler, lowest: u32, end: u32, babe: Option<u32>) {
    let blocks_per_file = scheduler.0.lock().chain.blocks_per_file();
    let header = |number| {
        let mut header = shukuzo_test_support::history::header(
            number,
            sp_core::H256::zero(),
            sp_core::H256::zero(),
        );
        let id = if babe.is_some_and(|start| number >= start) {
            sp_consensus_babe::BABE_ENGINE_ID
        } else {
            sp_consensus_aura::AURA_ENGINE_ID
        };
        header.digest.logs.push(sp_runtime::DigestItem::PreRuntime(id, Vec::new()));
        header
    };
    let pair = |parent: shukuzo_core::block::Header| {
        let mut child = header(parent.number + 1);
        child.parent_hash = parent.hash();
        [parent, child]
    };
    let mut pairs = Vec::new();
    if lowest <= 1 {
        pairs.push(pair(shukuzo_test_support::history::header(
            0,
            sp_core::H256::zero(),
            sp_core::H256::zero(),
        )));
    }
    for file in lowest / blocks_per_file + 1..=end / blocks_per_file {
        pairs.push(pair(header(file * blocks_per_file - 1)));
    }
    scheduler.available(&pairs);
}
fn pending(run: Run) -> Pending {
    match run.next() {
        Step::Block(block) => block,
        Step::Complete(_) => panic!("expected another block"),
    }
}
fn finish(mut run: Run, elapsed: Duration) {
    loop {
        match run.next() {
            Step::Block(block) => run = block.progress(elapsed),
            Step::Complete(done) => {
                assert!(done.recorded().is_none());
                break;
            }
        }
    }
}

/// Each slot adds a runtime to the head's cache and a call to the head's 64, refusing
/// either overflow instead of reducing the head's share.
#[test]
fn execution_runtime_limits() {
    assert_eq!(runtimes(4, 2).unwrap(), 6);
    assert_eq!(runtimes(0, 2).unwrap(), 2);
    assert_matches!(runtimes(254, 2), Err(ExecutionError::Cache));
    assert_eq!(instances(4).unwrap(), 68);
    assert_eq!(instances(0).unwrap(), 64);
    assert_matches!(instances(usize::MAX), Err(ExecutionError::Instances));
    let limit = usize::try_from(u32::MAX).unwrap();
    assert_eq!(instances(limit - 64).unwrap(), limit);
    assert_matches!(instances(limit - 63), Err(ExecutionError::Instances));
}

/// File geometry is fixed by the store, including the last u32 file boundary.
#[test]
fn execution_spans_use_the_store_file_boundary() {
    for requested in [32, 64, 96, 4096] {
        let chain = chain_with_blocks_per_file(requested);
        let size = chain.blocks_per_file();
        assert_eq!(Span::new(&chain, 0, size - 1).unwrap().end(), size - 1);
        assert_eq!(Span::new(&chain, size - 1, 2 * size - 1).unwrap().end(), 2 * size - 1);
        assert_matches!(Span::new(&chain, 0, size / 2 - 1), Err(ExecutionError::Span { .. }));
        assert_matches!(
            Span::new(&chain, size / 2 - 1, size - 1),
            Err(ExecutionError::Span { .. })
        );
    }
    assert_eq!(Span::new(&chain(), 0, end(1)).unwrap().end(), end(1));
    assert_eq!(Span::new(&chain(), end(1), end(2)).unwrap().end(), end(2));
    assert_matches!(Span::new(&chain(), 1, end(2)), Err(ExecutionError::Span { .. }));
    assert_matches!(Span::new(&chain(), 0, end(2) - 1), Err(ExecutionError::Span { .. }));
    let span = Span::new(&chain(), u32::MAX - chain().blocks_per_file(), u32::MAX).unwrap();
    let scheduler = Scheduler::new(NonZeroUsize::new(1).unwrap(), span, chain());
    known(&scheduler, span.parent, span.end, None);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(reservation.span(), span);
    finish(reservation.start(Duration::ZERO), Duration::from_nanos(1));
    assert!(scheduler.reserve(Connection::Connected).is_none());
}

/// Seed requests descend with authenticated ancestry, while refused spans remain in status.
#[test]
fn scheduler_follows_backfill_and_keeps_refusals() {
    let scheduler = scheduler(4, 10);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    known(&scheduler, end(9) + 13, end(10), None);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    known(&scheduler, end(8), end(10), None);
    let upper = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(upper.span(), Span::new(&chain(), end(8), end(10)).unwrap());
    assert!(scheduler.reserve(Connection::Connected).is_none());
    let block = pending(upper.start(Duration::from_secs(1)));
    assert_eq!(block.number(), end(8) + 1);
    block.refuse("invalid state root".to_owned());
    known(&scheduler, 1, end(10), None);
    assert_eq!(scheduler.reserve(Connection::Connected).unwrap().span().parent, 0);
    assert_eq!(scheduler.status().refused[0].block, end(8) + 1);
    assert_eq!(scheduler.status().refused[0].cause, "invalid state root");
}

#[test]
fn refusal_status_shares_its_message_and_preserves_earlier_spans() {
    let scheduler = scheduler(1, 2);
    let target = end(2);
    known(&scheduler, 1, target, None);
    let run = pending(scheduler.reserve(Connection::Connected).unwrap().start(Duration::ZERO))
        .progress(Duration::ZERO);
    pending(run).refuse("authenticated mismatch".to_owned());
    let original = scheduler.status();
    let before = shukuzo_test_utils::allocations::thread().unwrap();
    let current = scheduler.status();
    let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
    assert_eq!(current, original);
    scheduler.floor(1, target, &[]);
    let moved = scheduler.status();
    assert_eq!(original.refused[0].span.parent(), 0);
    assert_eq!(current.refused[0].span.parent(), 0);
    assert_eq!(moved.refused[0].span.parent(), 1);
    assert_eq!(moved.refused[0].span.end(), target);
    assert_eq!(moved.refused[0].block, 2);
    assert_eq!(moved.refused[0].cause, "authenticated mismatch");
    assert_eq!(calls.allocations, 1, "{calls:?}");
    assert_eq!(original.refused[0].cause.as_ptr(), current.refused[0].cause.as_ptr());
}

#[test]
fn refusal_is_reported_before_pruning_its_span() {
    enum Completion {
        Waiting,
        Receiving,
        Pending,
    }
    for (completion, block, cause) in [
        (Completion::Waiting, 0, "starting-state boundary headers do not link"),
        (Completion::Receiving, 0, "authenticated mismatch"),
        (Completion::Pending, 1, "authenticated mismatch"),
    ] {
        let scheduler = scheduler(1, 1);
        known(&scheduler, 1, end(1), None);
        let written = crate::cli::logging::tests::capture(crate::cli::logging::Mode::Json, || {
            match completion {
                Completion::Waiting => {
                    let parent = shukuzo_test_support::history::header(
                        0,
                        sp_core::H256::zero(),
                        sp_core::H256::zero(),
                    );
                    let child = shukuzo_test_support::history::header(
                        2,
                        parent.hash(),
                        sp_core::H256::zero(),
                    );
                    scheduler.available(&[[parent, child]]);
                }
                Completion::Receiving => {
                    scheduler.reserve(Connection::Connected).unwrap().refuse(cause.to_owned())
                }
                Completion::Pending => {
                    pending(scheduler.reserve(Connection::Connected).unwrap().start(Duration::ZERO))
                        .refuse(cause.to_owned())
                }
            }
            let (published, latest) = tokio::sync::watch::channel(scheduler.status());
            assert_eq!(latest.borrow().refused.len(), 1);
            scheduler.floor(end(1), end(1), &[]);
            let _ = published.send_replace(scheduler.status());
            assert_eq!(latest.borrow().refused, []);
        });
        let warnings: Vec<serde_json::Value> =
            written.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(warnings.len(), 1, "{written}");
        assert_eq!(warnings[0]["level"], "WARN");
        assert_eq!(warnings[0]["refused"], block);
        assert_eq!(warnings[0]["from"], 0);
        assert_eq!(warnings[0]["to"], end(1));
        assert_eq!(warnings[0]["cause"], cause);
    }
}

/// The window is cut once into one span per slot at file-range ends, the lowest starting at the
/// window's first block; a window shorter than the slots' file ranges has fewer.
#[test]
fn window_is_cut_once_into_one_span_per_slot() {
    for slots in 1..=5 {
        let scheduler = scheduler(slots, 10);
        let work = scheduler
            .0
            .lock()
            .work
            .iter()
            .map(|(&parent, work)| (parent, work.end))
            .collect::<Vec<_>>();
        assert_eq!(work.len(), slots);
        assert_eq!(work[0].0, 0);
        assert_eq!(work.last().unwrap().1, end(10));
        for pair in work.windows(2) {
            assert_eq!(pair[0].1, pair[1].0, "a hole between spans");
            assert!(chain().is_file_range_end(pair[1].0));
        }
    }
    assert_eq!(scheduler(8, 3).0.lock().work.len(), 3);
}

/// Bottom first: the first span reserved starts at the window's first block.
#[test]
fn the_first_span_reserved_starts_at_the_window() {
    for slots in [1, 2, 4] {
        let scheduler = scheduler(slots, 10);
        known(&scheduler, 1, end(10), None);
        let bottom = scheduler.reserve(Connection::Connected).unwrap();
        assert_eq!(bottom.span().parent(), 0);
        if slots == 1 {
            assert_eq!(bottom.span().end(), end(10));
        }
    }
    let first = end(1) + 3;
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: first, end: end(10) },
        chain(),
        &[],
        &std::collections::BTreeSet::new(),
        first,
    );
    known(&scheduler, first, end(10), None);
    let header =
        shukuzo_test_support::history::header(first, sp_core::H256::zero(), sp_core::H256::zero());
    let child = shukuzo_test_support::history::child(&header, sp_core::H256::zero());
    scheduler.available(&[[header, child]]);
    assert_eq!(scheduler.reserve(Connection::Connected).unwrap().span().parent(), first);
}

/// Unserved states join their spans to the span below, so execution from the window's first block
/// eventually covers the window.
#[test]
fn scheduler_unserved_boundary_joins_the_lower_span() {
    let scheduler = scheduler(4, 10);
    known(&scheduler, 1, end(10), None);
    let bottom = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(bottom.span().parent, 0);
    let run = pending(bottom.start(Duration::from_millis(1))).progress(Duration::from_secs(1));
    let mut previous = 0;
    while let Some(reservation) = scheduler.reserve(Connection::Connected) {
        assert!(reservation.span().parent > previous);
        previous = reservation.span().parent;
        reservation.unserved();
    }
    assert_eq!(run.span().end, end(10));
}

#[tokio::test(start_paused = true)]
async fn an_unserved_starting_state_becomes_schedulable_again() {
    let scheduler = scheduler(1, 1);
    known(&scheduler, 0, end(1), None);
    scheduler.reserve(Connection::Connected).unwrap().unserved();
    assert!(scheduler.reserve(Connection::Connected).is_none());
    tokio::time::advance(Duration::from_secs(80)).await;
    assert!(scheduler.reserve(Connection::Connected).is_none());
    known(&scheduler, 0, end(1), None);
    assert!(scheduler.reserve(Connection::Connected).is_some());
}

#[test]
fn renewed_availability_survives_an_in_flight_unserved_reception() {
    let first = 10;
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: first, end: end(1) },
        chain(),
        &[],
        &std::collections::BTreeSet::new(),
        first,
    );
    let parent =
        shukuzo_test_support::history::header(first, sp_core::H256::zero(), sp_core::H256::zero());
    let child = shukuzo_test_support::history::child(&parent, sp_core::H256::zero());
    let pairs = [[parent, child]];
    scheduler.available(&pairs);
    let reception = scheduler.reserve(Connection::Connected).unwrap();
    scheduler.available(&pairs);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    reception.unserved();
    let retry = scheduler
        .reserve(Connection::Connected)
        .expect("the earlier unserved result cannot consume renewed availability");
    assert_eq!(retry.span().parent(), first);
    retry.unserved();
    assert!(scheduler.reserve(Connection::Connected).is_none());
}

/// A refused lower execution keeps its end even if the upper state is unserved.
#[test]
fn scheduler_unserved_does_not_enlarge_a_refused_span() {
    let scheduler = scheduler(3, 10);
    known(&scheduler, 1, end(10), None);
    let lower = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(lower.span().parent, 0);
    let run = pending(lower.start(Duration::from_nanos(1))).progress(Duration::from_secs(1000));
    let upper = scheduler.reserve(Connection::Connected).unwrap();
    let block = pending(run);
    block.refuse("invalid block".to_owned());
    let refused_end = scheduler.status().refused[0].span.end;
    assert_eq!(refused_end, upper.span().parent);
    upper.unserved();
    assert_eq!(scheduler.status().refused[0].span.end, refused_end);
    assert_eq!(scheduler.status().waiting, 2);
}

/// A BABE span starts at genesis and is never split inside its epoch tree.
#[test]
fn scheduler_babe_span_is_not_split() {
    let scheduler = scheduler(4, 10);
    known(&scheduler, end(9), end(10), Some(0));
    assert!(scheduler.reserve(Connection::Connected).is_none());
    known(&scheduler, 1, end(10), Some(0));
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(reservation.span().parent, 0);
    assert_eq!(reservation.span().end, end(10));
    let run = pending(reservation.start(Duration::from_secs(1))).progress(Duration::from_millis(8));
    assert!(scheduler.reserve(Connection::Connected).is_none());
    finish(run, Duration::from_millis(8));
    assert_eq!(scheduler.status().running, 0);
}

/// Authenticated Aura->BABE boundaries decide every span before any state is reserved: a cut
/// inside a BABE era joins the span below it.
#[test]
fn scheduler_never_receives_a_start_inside_a_babe_era() {
    let first_babe = 3 * chain().blocks_per_file() + chain().blocks_per_file() / 2;
    for slots in [1, 4, 8] {
        let scheduler = scheduler(slots, 10);
        known(&scheduler, end(7), end(10), Some(first_babe));
        known(&scheduler, 1, end(10), Some(first_babe));
        let mut runs = Vec::new();
        while let Some(reservation) = scheduler.reserve(Connection::Connected) {
            assert!(reservation.span().parent < first_babe);
            runs.push(reservation.start(Duration::from_nanos(1)));
        }
        assert!(!runs.is_empty());
    }
    let boundary = scheduler(4, 10);
    let first_babe = 3 * chain().blocks_per_file();
    known(&boundary, 1, end(10), Some(first_babe));
    assert_eq!(boundary.0.lock().work.keys().copied().collect::<Vec<_>>(), [0, first_babe - 1]);
    let span = Span::new(&chain(), end(5), end(10)).unwrap();
    let scheduler = Scheduler::new(NonZeroUsize::new(4).unwrap(), span, chain());
    known(&scheduler, end(5), end(10), Some(first_babe));
    assert!(scheduler.reserve(Connection::Connected).is_none());
    let refused = scheduler.status().refused;
    assert_eq!(refused[0].span.parent, span.parent);
    assert_eq!(refused.last().unwrap().span.end, span.end);
    assert!(refused.iter().all(|refusal| refusal.cause.contains("BABE")));
}

/// A window of N blocks executed by k slots asks one starting state per span of its single cut,
/// one per slot, and every block executes exactly once.
#[test]
fn starting_states_are_one_per_slot() {
    enum Event {
        Seed(crate::execution::Reservation),
        Block(Pending),
    }
    let chain = chain_with_blocks_per_file(32);
    let first = 5;
    let end = 64 * chain.blocks_per_file() - 1;
    let seed = Duration::from_secs(30);
    let block = Duration::from_secs(1);
    for slots in 1..=6 {
        let scheduler = Scheduler::restart(
            NonZeroUsize::new(slots).unwrap(),
            Span { parent: first, end },
            Arc::clone(&chain),
            &[],
            &std::collections::BTreeSet::new(),
            first,
        );
        known(&scheduler, first, end, None);
        let header = shukuzo_test_support::history::header(
            first,
            sp_core::H256::zero(),
            sp_core::H256::zero(),
        );
        let child = shukuzo_test_support::history::child(&header, sp_core::H256::zero());
        scheduler.available(&[[header, child]]);
        let mut now = Duration::ZERO;
        let mut events = Vec::<(Duration, Event)>::new();
        let mut states = Vec::new();
        let mut executed = vec![0_u32; end as usize + 1];
        loop {
            if let Some(reservation) = scheduler.reserve(Connection::Connected) {
                states.push(reservation.span().parent());
                events.push((now + seed, Event::Seed(reservation)));
            }
            let Some(index) =
                events.iter().enumerate().min_by_key(|(_, event)| event.0).map(|(index, _)| index)
            else {
                break;
            };
            let (at, event) = events.swap_remove(index);
            now = at;
            let mut run = match event {
                Event::Seed(reservation) => reservation.start(seed),
                Event::Block(pending) => {
                    executed[pending.number() as usize] += 1;
                    pending.progress(block)
                }
            };
            loop {
                match run.next() {
                    Step::Block(pending) => {
                        events.push((now + block, Event::Block(pending)));
                        break;
                    }
                    Step::Complete(done) => match done.recorded() {
                        Some(continued) => run = continued,
                        None => break,
                    },
                }
            }
            assert!(scheduler.status().running + scheduler.status().receiving <= slots);
        }
        assert_eq!(states[0], first, "slots={slots}");
        assert_eq!(states.len(), slots, "slots={slots} states={states:?}");
        assert!(
            executed[first as usize + 1..].iter().all(|count| *count == 1),
            "slots={slots}: a block executed twice or never"
        );
        assert!(scheduler.0.lock().work.is_empty());
    }
}

/// A span the slot below reaches before its state would arrive is joined, never asked for.
#[test]
fn a_span_reached_before_its_state_arrives_is_joined() {
    let scheduler = scheduler(2, 2);
    known(&scheduler, 1, end(2), None);
    let lower = scheduler.reserve(Connection::Connected).unwrap();
    let run = lower.start(Duration::from_secs(1000));
    assert!(
        scheduler.reserve(Connection::Connected).is_none(),
        "asked before the lower slot measured a block"
    );
    let _run = pending(run).progress(Duration::from_millis(1));
    assert!(scheduler.reserve(Connection::Connected).is_none());
    let work = scheduler
        .0
        .lock()
        .work
        .iter()
        .map(|(&parent, work)| (parent, work.end))
        .collect::<Vec<_>>();
    assert_eq!(work, [(0, end(2))]);
}

/// A run reaching waiting work above it continues into it without a starting state.
#[test]
fn a_finished_span_continues_into_waiting_work_above() {
    let scheduler = scheduler(2, 2);
    known(&scheduler, 1, end(2), None);
    let mut run = scheduler.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
    let continued = loop {
        match run.next() {
            Step::Block(block) => run = block.progress(Duration::ZERO),
            Step::Complete(done) => break done.recorded().expect("the span above continues"),
        }
    };
    assert_eq!(continued.span().end(), end(2));
    assert_eq!(scheduler.status().waiting, 0);
    finish(continued, Duration::ZERO);
    assert!(scheduler.0.lock().work.is_empty());
}

/// A rising window keeps every span's starting block: the window's first block rises a thousand
/// times while the lowest slot executes ahead of it, and nothing is reseeded or requested.
#[test]
fn a_risen_window_reseeds_nothing() {
    let chain = chain_with_blocks_per_file(4096);
    let first = 10;
    let target = 4 * chain.blocks_per_file() - 1;
    for slots in [1, 2] {
        let scheduler = Scheduler::restart(
            NonZeroUsize::new(slots).unwrap(),
            Span { parent: first, end: target },
            Arc::clone(&chain),
            &[],
            &std::collections::BTreeSet::new(),
            first,
        );
        let window = |scheduler: &Scheduler, floor: u32| {
            let header = shukuzo_test_support::history::header(
                floor,
                sp_core::H256::zero(),
                sp_core::H256::zero(),
            );
            let child = shukuzo_test_support::history::child(&header, sp_core::H256::zero());
            scheduler.available(&[[header, child]]);
        };
        window(&scheduler, first);
        let parents = scheduler.0.lock().work.keys().copied().collect::<Vec<_>>();
        assert_eq!(parents.len(), slots);
        let mut run =
            scheduler.reserve(Connection::Connected).unwrap().start(Duration::from_secs(1));
        assert_eq!(run.span().parent(), first);
        for rise in 1..=1000 {
            for _ in 0..2 {
                run = pending(run).progress(Duration::from_secs(1));
            }
            scheduler.floor(first + rise, target, &[]);
            window(&scheduler, first + rise);
            if let Some(reservation) = scheduler.reserve(Connection::Connected) {
                assert_ne!(reservation.span().parent(), first + rise, "reseeded");
                assert!(parents.contains(&reservation.span().parent()));
                drop(reservation.start(Duration::from_secs(1)));
            }
            assert_eq!(run.span().parent(), first);
            assert_eq!(scheduler.0.lock().work.keys().copied().collect::<Vec<_>>(), parents);
        }
    }
}

fn released(scheduler: &Scheduler, parent: u32) {
    assert_eq!(scheduler.status().receiving, 0);
    assert_eq!(scheduler.reserve(Connection::Connected).unwrap().span().parent(), parent);
}

/// Cancelling reception returns its slot and boundary to scheduling.
#[tokio::test]
async fn scheduler_cancelled_receive_releases_reservation() {
    let scheduler = scheduler(2, 2);
    known(&scheduler, 1, end(2), None);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    let parent = reservation.span().parent();
    let mut receiving = Box::pin(async move {
        let _reservation = reservation;
        core::future::pending::<()>().await;
    });
    assert!(futures::poll!(&mut receiving).is_pending());
    drop(receiving);
    released(&scheduler, parent);
}

/// An error propagated from reception cannot leave the only receiving slot occupied.
#[tokio::test]
async fn scheduler_receive_error_releases_reservation() {
    let scheduler = scheduler(2, 2);
    known(&scheduler, 1, end(2), None);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    let parent = reservation.span().parent();
    let receiving = async move {
        let _reservation = reservation;
        Err::<(), _>(())?;
        Ok::<(), ()>(())
    };
    assert!(receiving.await.is_err());
    released(&scheduler, parent);
}

/// Unwinding a reception releases ownership without poisoning the scheduler.
#[test]
fn scheduler_receive_panic_releases_reservation() {
    let scheduler = scheduler(2, 2);
    known(&scheduler, 1, end(2), None);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    let parent = reservation.span().parent();
    assert!(
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || {
            let _reservation = reservation;
            panic!("reception failed");
        }))
        .is_err()
    );
    released(&scheduler, parent);
}

/// A dropped execution keeps its saved scratch separate until restart.
#[test]
fn scheduler_dropped_run_waits_for_restart() {
    let scheduler = scheduler(1, 2);
    known(&scheduler, 1, end(2), None);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    drop(reservation.start(Duration::ZERO));
    let status = scheduler.status();
    assert_eq!(status.running, 0);
    assert_eq!(status.refused, []);
    assert_eq!(status.waiting, 1);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    assert!(scheduler.restore().is_none());
}

/// A dropped in-flight block keeps its saved scratch separate until restart.
#[test]
fn scheduler_dropped_pending_waits_for_restart() {
    let scheduler = scheduler(1, 2);
    known(&scheduler, 1, end(2), None);
    let block = pending(scheduler.reserve(Connection::Connected).unwrap().start(Duration::ZERO));
    drop(block);
    let status = scheduler.status();
    assert_eq!(status.running, 0);
    assert_eq!(status.refused, []);
    assert_eq!(status.waiting, 1);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    assert!(scheduler.restore().is_none());
}

/// Consecutive numbers with a different parent cannot supply a starting-state boundary.
#[test]
fn scheduler_rejects_unlinked_boundary_headers() {
    let span = Span::new(&chain(), end(1), end(2)).unwrap();
    let scheduler = Scheduler::new(NonZeroUsize::new(1).unwrap(), span, chain());
    let parent = shukuzo_test_support::history::header(
        span.parent(),
        sp_core::H256::zero(),
        sp_core::H256::zero(),
    );
    let child = shukuzo_test_support::history::header(
        span.parent() + 1,
        sp_core::H256::repeat_byte(4),
        sp_core::H256::zero(),
    );
    scheduler.available(&[[parent, child]]);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    assert_eq!(scheduler.status().refused[0].block, span.parent());
}

/// A storage failure is never replaced by the panic the host creates while reporting it.
#[test]
fn execution_storage_error_precedes_executor_trap() {
    let errors = parking_lot::Mutex::new(shukuzo_store::execution::Errors {
        storage: Some(shukuzo_store::StoreError::MissingNode { hash: sp_core::H256::zero() }),
        executor: Some(Arc::new(shukuzo_executor::Failure::Sdk(Box::new(
            sc_executor::error::Error::RuntimePanicked("host read failed".to_owned()),
        )))),
    });
    assert!(matches!(
        crate::execution::error(&errors, 1, sp_blockchain::Error::Backend("erased".to_owned())),
        ExecutionError::Store(_)
    ));
    assert!(errors.lock().storage.is_none());
    assert!(errors.lock().executor.is_none());
}

/// Native resource errors remain operational even after an SDK runtime API erases their type.
#[test]
fn execution_runtime_construction_error_is_not_a_refusal() {
    let errors = parking_lot::Mutex::new(shukuzo_store::execution::Errors {
        storage: None,
        executor: Some(Arc::new(shukuzo_executor::Failure::Sdk(Box::new(
            sc_executor::error::Error::RuntimeConstruction(
                sc_executor::error::WasmError::Instantiation("allocation failed".to_owned()),
            ),
        )))),
    });
    let result =
        crate::execution::error(&errors, 1, sp_blockchain::Error::Backend("erased".to_owned()));
    assert!(matches!(result, ExecutionError::Executor(_)));
    assert!(shukuzo_core::error::report(&result).contains("allocation failed"));
}

/// Code this binary cannot prepare refuses the block that runs it with the fact the live import
/// states, naming the block and the host function, rather than failing the execution.
#[test]
fn code_this_binary_cannot_prepare_refuses_its_block() {
    let missing =
        shukuzo_executor::Unpreparable::new(vec!["env:ext_probe_missing_version_1".to_owned()]);
    let errors = parking_lot::Mutex::new(shukuzo_store::execution::Errors {
        storage: None,
        executor: Some(Arc::new(shukuzo_executor::Failure::Unpreparable(Arc::new(missing)))),
    });
    let result =
        crate::execution::error(&errors, 2, sp_blockchain::Error::Backend("erased".to_owned()));
    let ExecutionError::Unsupported(unsupported) = &result else { panic!("{result:?}") };
    assert_eq!(unsupported.block, 2);
    assert_eq!(
        result.to_string(),
        "block #2 runs code that needs host function env:ext_probe_missing_version_1, which this \
         Shukuzo lacks; a newer Shukuzo runs it"
    );
}

/// Extending a finishing lower execution must not discard the unserved upper blocks.
#[test]
fn completing_execution_keeps_an_unserved_extension() {
    let schedule = scheduler(2, 2);
    known(&schedule, 1, end(2), None);
    let mut lower = schedule.reserve(Connection::Connected).unwrap().start(Duration::ZERO);
    assert_eq!(lower.span().parent(), 0);
    lower = pending(lower).progress(Duration::from_secs(1));
    let unavailable = schedule.reserve(Connection::Connected).unwrap();
    assert_eq!(unavailable.span().parent(), end(1));
    for _ in 2..=end(1) {
        lower = pending(lower).progress(Duration::from_nanos(1));
    }
    let Step::Complete(complete) = lower.next() else { panic!("lower range finished") };
    unavailable.unserved();
    let continued = complete.recorded().expect("the upper span extended this execution");
    assert_eq!(continued.span().end(), end(2));
    let next = pending(continued);
    assert_eq!(next.number(), end(1) + 1);
    drop(next);
    let status = schedule.status();
    assert_eq!(status.running + status.waiting, 1, "unserved upper blocks were lost");
}

/// A saved range end starts locally, while peer-recorded history alone never creates saved work.
#[test]
fn scratch_restart_uses_recorded_ends() {
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: 0, end: end(4) },
        chain(),
        &[(0, end(1)), (end(2) + 1, end(3))],
        &std::collections::BTreeSet::from([end(1)]),
        0,
    );
    let run = scheduler.restore().expect("saved lower range end");
    assert_eq!(run.span(), Span { parent: end(1), end: end(2) });
    assert_eq!(pending(run).number(), end(1) + 1);
    assert!(scheduler.restore().is_none());
    assert_eq!(scheduler.status().waiting, 2);
}

#[test]
fn a_restored_lower_run_admits_the_second_slot_without_a_reception_time() {
    for measured in [0, 1, 2] {
        let scheduler = Scheduler::restart(
            NonZeroUsize::new(2).unwrap(),
            Span { parent: 0, end: end(4) },
            chain(),
            &[(1, end(1))],
            &std::collections::BTreeSet::from([end(1)]),
            0,
        );
        known(&scheduler, end(2), end(4), None);
        let mut lower = scheduler.restore().unwrap();
        assert_eq!(lower.span().parent(), end(1));
        assert_eq!(lower.span().end(), end(2));
        for _ in 0..measured {
            lower = pending(lower).progress(Duration::from_secs(1));
        }
        let upper = scheduler
            .reserve(Connection::Connected)
            .expect("the restored run leaves a slot for an authenticated starting state");
        assert_eq!(upper.span().parent(), end(2));
        assert_eq!(upper.span().end(), end(4));
        let _upper = upper.start(Duration::from_secs(1));
        assert_eq!(scheduler.status().running, 2);
        assert_eq!(scheduler.status().waiting, 0);
        assert!(scheduler.reserve(Connection::Connected).is_none());
    }
}

/// A restart before an upper span recorded its first range keeps that span's saved starting
/// state: the gap above the lower span's saved end is cut there, and both resume without a peer;
/// a restart with nothing saved cuts the window as a new scheduler does.
#[test]
fn restart_keeps_a_saved_state_inside_a_gap() {
    let span = Span { parent: 0, end: end(4) };
    let restarted = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        span,
        chain(),
        &[(0, end(1))],
        &std::collections::BTreeSet::from([end(1), end(2)]),
        span.parent,
    );
    let work = restarted
        .0
        .lock()
        .work
        .iter()
        .map(|(&parent, work)| (parent, work.end))
        .collect::<Vec<_>>();
    assert_eq!(work, [(end(1), end(2)), (end(2), end(4))]);
    assert_eq!(restarted.restore().unwrap().span().parent(), end(1));
    assert_eq!(restarted.restore().unwrap().span().parent(), end(2));
    let fresh = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        span,
        chain(),
        &[],
        &std::collections::BTreeSet::new(),
        span.parent,
    );
    assert_eq!(
        fresh.0.lock().work.keys().copied().collect::<Vec<_>>(),
        scheduler(2, 4).0.lock().work.keys().copied().collect::<Vec<_>>()
    );
}

/// Every start of one execution cuts the same blocks: a restart after the lowest span saved a
/// checkpoint at any block, or after the window rose past the first cut, resumes the stopped
/// spans and asks for no state between them.
#[test]
fn restart_keeps_the_cuts_of_the_stopped_run() {
    let cuts = scheduler(4, 10).0.lock().work.keys().copied().skip(1).collect::<Vec<_>>();
    assert_eq!(cuts, [end(3), end(5), end(8)]);
    let parents =
        |restarted: Scheduler| restarted.0.lock().work.keys().copied().collect::<Vec<_>>();
    for checkpoint in [end(1), end(2)] {
        let restarted = Scheduler::restart(
            NonZeroUsize::new(4).unwrap(),
            Span { parent: 0, end: end(10) },
            chain(),
            &[(0, checkpoint)],
            &std::collections::BTreeSet::from([checkpoint]),
            0,
        );
        let mut expected = vec![checkpoint];
        expected.extend(&cuts);
        assert_eq!(parents(restarted), expected);
    }
    let risen = end(3) + 5;
    let restarted = Scheduler::restart(
        NonZeroUsize::new(4).unwrap(),
        Span { parent: risen, end: end(10) },
        chain(),
        &[],
        &cuts.iter().copied().collect(),
        0,
    );
    assert_eq!(
        restarted.0.lock().work.keys().copied().collect::<Vec<_>>(),
        [risen, end(5), end(8)]
    );
    assert_eq!(restarted.restore().unwrap().span().end(), end(8));
    assert_eq!(restarted.restore().unwrap().span().end(), end(10));
}

/// A reception that completes after the window passed its span starts a run the worker retires:
/// starting it leaves the work for that run to retire.
#[test]
fn a_reception_started_below_the_window_is_retired_by_its_run() {
    let first = end(1) + 3;
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: first, end: end(3) },
        chain(),
        &[],
        &std::collections::BTreeSet::new(),
        first,
    );
    let header =
        shukuzo_test_support::history::header(first, sp_core::H256::zero(), sp_core::H256::zero());
    let child = shukuzo_test_support::history::child(&header, sp_core::H256::zero());
    scheduler.available(&[[header, child]]);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    let lowest = reservation.span();
    scheduler.floor(lowest.end(), end(3), &[]);
    let run = reservation.start(Duration::ZERO);
    assert!(run.lease.obsolete());
    run.lease.retire();
    assert!(!scheduler.0.lock().work.contains_key(&lowest.parent()));
}

/// A store record preceding its scratch commit repeats only that final range before continuing.
#[test]
fn scratch_restart_reexecutes_only_the_unfinished_range() {
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: 0, end: end(4) },
        chain(),
        &[(0, end(1)), (end(1) + 1, end(2))],
        &std::collections::BTreeSet::from([end(1)]),
        0,
    );
    let run = scheduler.restore().expect("saved state before the final range");
    assert_eq!(pending(run).number(), end(1) + 1);
}

/// Recorded ranges adjacent at a boundary are one validated prefix: neither the restart nor the
/// window rising inside them schedules work below the validated head.
#[test]
fn adjacent_recorded_ranges_schedule_nothing_below_the_validated_head() {
    let ranges = [(1, end(1)), (end(1) + 1, end(2))];
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: 2, end: end(3) },
        chain(),
        &ranges,
        &std::collections::BTreeSet::from([end(2)]),
        2,
    );
    let parents =
        |scheduler: &Scheduler| scheduler.0.lock().work.keys().copied().collect::<Vec<_>>();
    assert_eq!(parents(&scheduler), [end(2)]);
    scheduler.floor(3, end(3), &ranges);
    assert_eq!(parents(&scheduler), [end(2)]);
    let run = scheduler.restore().expect("saved validated head");
    assert_eq!(run.span(), Span { parent: end(2), end: end(3) });
    scheduler.floor(4, end(3), &ranges);
    assert_eq!(parents(&scheduler), [end(2)]);
    assert!(scheduler.reserve(Connection::Connected).is_none());
}

/// A checked saved end below the current floor is retired, never offered for restoration.
#[test]
fn scratch_restart_reseeds_above_a_pruned_saved_end() {
    let floor = end(2);
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: floor, end: end(4) },
        chain(),
        &[],
        &std::collections::BTreeSet::from([floor - 1]),
        floor,
    );
    assert!(scheduler.restore().is_none(), "a pruned saved end must not run");
    assert!(
        !scheduler.0.lock().work.contains_key(&(floor - 1)),
        "the checked obsolete scratch must be retired"
    );
    known(&scheduler, floor, floor + 1, None);
    assert_eq!(scheduler.reserve(Connection::Connected).unwrap().span().parent(), floor);
}

/// A cancelled restore keeps its saved scratch separate across window changes until restart.
#[test]
fn cancelled_scratch_restore_keeps_its_saved_owner() {
    let saved = end(1);
    let floor = saved + 1;
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: saved, end: end(4) },
        chain(),
        &[],
        &std::collections::BTreeSet::from([saved]),
        saved,
    );
    let run = scheduler.restore().unwrap();
    scheduler.floor(floor, end(4), &[]);
    drop(run);
    assert!(scheduler.0.lock().work.contains_key(&saved));
    let parent =
        shukuzo_test_support::history::header(floor, sp_core::H256::zero(), sp_core::H256::zero());
    let child = shukuzo_test_support::history::child(&parent, sp_core::H256::zero());
    scheduler.available(&[[parent, child]]);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    scheduler.floor(end(4), end(4), &[]);
    assert!(scheduler.0.lock().work.contains_key(&saved));
}

/// A completed restore is a held state: the window rising above it leaves it executing.
#[test]
fn completed_scratch_restore_continues_below_a_risen_floor() {
    let saved = end(1);
    let floor = saved + 1;
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(1).unwrap(),
        Span { parent: saved, end: end(4) },
        chain(),
        &[],
        &std::collections::BTreeSet::from([saved]),
        saved,
    );
    let run = scheduler.restore().unwrap();
    scheduler.floor(floor, end(4), &[]);
    assert!(!run.lease.obsolete(), "a held state cannot be discarded by the window");
    assert!(scheduler.reserve(Connection::Connected).is_none(), "the held state covers the floor");
    finish(run, Duration::ZERO);
    assert!(scheduler.0.lock().work.is_empty());
}

#[test]
fn sliding_floor_moves_waiting_work_without_allocating() {
    let scheduler = scheduler(2, 4);
    let floor = end(1);
    let middle = end(2);
    let target = end(4);
    let before = shukuzo_test_utils::allocations::thread().unwrap();
    scheduler.floor(floor, target, &[]);
    let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
    let work = scheduler
        .0
        .lock()
        .work
        .iter()
        .map(|(&parent, work)| (parent, work.end))
        .collect::<Vec<_>>();
    assert_eq!(work, [(floor, middle), (middle, target)]);
    assert_eq!(calls.allocations, 0, "{calls:?}");
}

/// Reception, execution and an in-flight block give way only once the window passes their end;
/// a failed request reseeds at the window's first block.
#[test]
fn sliding_floor_retires_each_execution_phase() {
    for phase in ["receiving", "running", "pending", "unserved"] {
        let parent = end(1);
        let scheduler = Scheduler::restart(
            NonZeroUsize::new(1).unwrap(),
            Span { parent, end: end(2) },
            chain(),
            &[],
            &std::collections::BTreeSet::new(),
            parent,
        );
        known(&scheduler, parent, parent + 1, None);
        let reservation = scheduler.reserve(Connection::Connected).unwrap();
        let floor = if phase == "unserved" { parent + 1 } else { end(2) };
        match phase {
            "receiving" => {
                scheduler.floor(end(2) - 1, end(2), &[]);
                assert!(!reservation.lease.obsolete(), "{phase}");
                scheduler.floor(floor, end(2), &[]);
                assert!(reservation.lease.obsolete(), "{phase}");
                drop(reservation);
            }
            "running" => {
                let run = reservation.start(Duration::ZERO);
                scheduler.floor(end(2) - 1, end(2), &[]);
                assert!(!run.lease.obsolete(), "{phase}");
                scheduler.floor(floor, end(2), &[]);
                assert!(run.lease.obsolete(), "{phase}");
                run.lease.retire();
            }
            "pending" => {
                let block = pending(reservation.start(Duration::ZERO));
                scheduler.floor(end(2) - 1, end(2), &[]);
                assert!(!block.lease.obsolete(), "{phase}");
                scheduler.floor(floor, end(2), &[]);
                assert!(block.lease.obsolete(), "{phase}");
                block.lease.retire();
            }
            "unserved" => {
                scheduler.floor(floor, end(2), &[]);
                reservation.unserved();
            }
            _ => unreachable!(),
        }
        assert!(!scheduler.0.lock().work.contains_key(&parent), "{phase}");
        if phase != "unserved" {
            assert!(scheduler.0.lock().work.is_empty(), "{phase}");
            continue;
        }
        let header = shukuzo_test_support::history::header(
            floor,
            sp_core::H256::zero(),
            sp_core::H256::zero(),
        );
        let child = shukuzo_test_support::history::child(&header, sp_core::H256::zero());
        scheduler.available(&[[header, child]]);
        assert_eq!(
            scheduler.reserve(Connection::Connected).unwrap().span().parent(),
            floor,
            "{phase}"
        );
    }
}

/// A refused span the window reaches at its end leaves, so it cannot take over the running
/// span starting there.
#[test]
fn refused_span_ending_at_the_floor_leaves_its_upper_neighbour() {
    let scheduler = scheduler(2, 3);
    known(&scheduler, 1, end(3), None);
    let lower = scheduler.reserve(Connection::Connected).unwrap();
    let mut run = pending(lower.start(Duration::from_secs(1))).progress(Duration::from_secs(1));
    let upper = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(upper.span().parent(), end(2));
    assert_eq!(run.span().end(), end(2));
    let upper = pending(upper.start(Duration::from_secs(1)));
    let refused = loop {
        let block = pending(run);
        if block.number() == end(2) {
            break block;
        }
        run = block.progress(Duration::ZERO);
    };
    refused.refuse("authenticated mismatch".to_owned());
    assert_eq!(scheduler.status().refused[0].block, end(2));
    scheduler.floor(end(2), end(3), &[]);
    assert_eq!(scheduler.status().refused, []);
    assert!(!upper.lease.obsolete());
    assert_eq!(
        scheduler.0.lock().work[&end(2)].end,
        end(3),
        "the refused span replaced the running one"
    );
    drop(upper);
}

/// The starting state requested at the window's first block keeps that block while finality
/// raises the window: the reception, its run and its blocks stay, the risen window's first block
/// is never requested or split off, and the span executes through its end from the one request.
#[test]
fn rising_window_keeps_a_requested_starting_state() {
    let parent = end(1) + 3;
    let target = end(3);
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        Span { parent, end: target },
        chain(),
        &[],
        &std::collections::BTreeSet::new(),
        parent,
    );
    let window = |scheduler: &Scheduler, floor: u32| {
        let header = shukuzo_test_support::history::header(
            floor,
            sp_core::H256::zero(),
            sp_core::H256::zero(),
        );
        let child = shukuzo_test_support::history::child(&header, sp_core::H256::zero());
        scheduler.available(&[[header, child]]);
    };
    window(&scheduler, parent);
    let reservation = scheduler.reserve(Connection::Connected).unwrap();
    assert_eq!(reservation.span().parent(), parent);
    let mut floor = parent;
    for _ in 0..4 {
        floor += 2;
        scheduler.floor(floor, target, &[]);
        window(&scheduler, floor);
        assert!(
            !reservation.lease.obsolete(),
            "the window's rise to #{floor} discarded the reception at #{parent}"
        );
        assert!(scheduler.reserve(Connection::Connected).is_none(), "#{floor} was requested");
    }
    // A fast reception and slow blocks make every boundary inside the run worth a split.
    let mut run = reservation.start(Duration::from_millis(1));
    let mut executed = Vec::new();
    loop {
        if executed.len() % 2 == 0 {
            floor += 1;
            scheduler.floor(floor, target, &[]);
            window(&scheduler, floor);
        }
        assert!(!run.lease.obsolete(), "the window's rise to #{floor} retired the run");
        let block = match run.next() {
            Step::Block(block) => block,
            Step::Complete(complete) => {
                assert!(complete.recorded().is_none());
                break;
            }
        };
        assert!(!block.lease.obsolete(), "the window's rise to #{floor} retired the block");
        executed.push(block.number());
        run = block.progress(Duration::from_secs(1));
        assert!(
            scheduler.reserve(Connection::Connected).is_none(),
            "a reception split the running span at the window's first block #{floor}"
        );
    }
    assert_eq!(executed, (parent + 1..=target).collect::<Vec<_>>());
    assert!(scheduler.0.lock().work.is_empty());
}

/// The mandatory first window state is usable inside BABE; independent splits remain excluded.
#[test]
fn babe_window_seed_is_not_an_independent_split() {
    let floor = end(1);
    let scheduler = Scheduler::restart(
        NonZeroUsize::new(2).unwrap(),
        Span { parent: floor, end: end(4) },
        chain(),
        &[],
        &std::collections::BTreeSet::new(),
        floor,
    );
    known(&scheduler, floor, end(4), Some(1));
    let reservation =
        scheduler.reserve(Connection::Connected).expect("mandatory first window state");
    assert_eq!(reservation.span().parent(), floor);
    assert_eq!(scheduler.status().refused, []);
}

/// A floor change preserves stopped work and still-kept refusals.
#[test]
fn sliding_window_keeps_stopped_work_and_refusals() {
    let scheduler = scheduler(2, 4);
    known(&scheduler, 1, end(4), None);
    let lower = scheduler.reserve(Connection::Connected).unwrap();
    let run = pending(lower.start(Duration::from_secs(1))).progress(Duration::from_secs(1));
    let upper = scheduler.reserve(Connection::Connected).unwrap();
    let refused = upper.span();
    upper.refuse("authenticated mismatch".to_owned());
    drop(run);
    let floor = end(1);
    scheduler.floor(floor, end(4), &[]);
    known(&scheduler, floor, end(4), None);
    assert_eq!(scheduler.status().refused[0].span, refused);
    assert!(scheduler.reserve(Connection::Connected).is_none());
    assert!(scheduler.0.lock().work.contains_key(&0));
    scheduler.floor(end(4) + 1, end(4), &[]);
    assert_eq!(scheduler.status().refused, []);
    assert!(scheduler.reserve(Connection::Connected).is_none());
}

/// Native lookup/API causes and string-erased BABE errors never guess that a block is invalid.
#[test]
fn babe_import_errors_do_not_guess_a_refusal() {
    for cause in [
        sc_consensus_babe::Error::<shukuzo_core::block::Block>::ParentBlockNoAssociatedWeight(
            sp_core::H256::zero(),
        ),
        sc_consensus_babe::Error::FetchEpoch(sp_core::H256::zero()),
        sc_consensus_babe::Error::Client(sp_blockchain::Error::Backend("read failed".to_owned())),
    ] {
        assert!(!matches!(
            consensus_error(sp_consensus::Error::Other(Box::new(cause))),
            ExecutionError::Refused(_)
        ));
    }
    assert!(!matches!(
        consensus_error(sp_consensus::Error::ClientImport("Slot number must increase".to_owned())),
        ExecutionError::Refused(_)
    ));
    assert!(matches!(
        consensus_error(sp_consensus::Error::Other(Box::new(sc_consensus_babe::Error::<
            shukuzo_core::block::Block,
        >::HeaderBadSeal(
            sp_core::H256::zero()
        )))),
        ExecutionError::Refused(_)
    ));
}

/// A conflicting floor owner cannot silently consume the cancelled execution's work.
#[test]
fn waiting_refuses_a_conflicting_floor_owner() {
    let scheduler = scheduler(1, 4);
    let mut schedule = scheduler.0.lock();
    let floor = end(1);
    schedule.floor = floor;
    let _ = schedule.work.insert(
        floor,
        Work { cursor: floor, end: end(2), in_flight: None, phase: Phase::Waiting, last: None },
    );
    schedule.waiting(0);
    assert_eq!(schedule.work.len(), 2, "cancelled work was silently dropped");
    assert_eq!(schedule.work[&0].end, end(4));
    assert_eq!(schedule.work[&floor].end, end(2));
    drop(schedule);
    assert!(matches!(scheduler.check(), Err(ExecutionError::Overlap { parent: 0, .. })));
}
