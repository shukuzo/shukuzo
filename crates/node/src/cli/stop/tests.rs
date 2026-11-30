use core::time::Duration;
use std::process::ExitCode;
use std::sync::Arc;

use futures::FutureExt as _;
use nix::sys::signal::{Signal, raise};
use sc_service::TaskManager;
use shukuzo_store::{Cause, End};
use tokio::runtime::Handle;

use crate::cli::logging::tests::{collecting, filtered, terminal};
use crate::cli::stop::{Ended, Signals, Wait, status, until, wait};

/// A stop's deadline starting now, on Tokio's clock, for tests of the waits.
pub(crate) fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + crate::cli::stop::SHUTDOWN
}

/// Signals delivered before shutdown completes are readable before a runtime driver dispatches
/// notifications, even when both signals were pending together.
#[test]
fn pending_stop_signals_do_not_wait_for_runtime_dispatch() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
            async {
                for (pair, first) in [
                    ([Signal::SIGINT, Signal::SIGTERM], Cause::Interrupt),
                    ([Signal::SIGTERM, Signal::SIGINT], Cause::Interrupt),
                    ([Signal::SIGINT, Signal::SIGINT], Cause::Interrupt),
                    ([Signal::SIGTERM, Signal::SIGTERM], Cause::Terminate),
                ] {
                    let signals = Signals::capture().unwrap();
                    for signal in pair {
                        raise(signal).unwrap();
                    }
                    assert_eq!(
                        signals.next().now_or_never().transpose().unwrap(),
                        Some(first),
                        "a delivered signal is ready without a driver turn"
                    );
                    assert!(
                        signals.pending().unwrap(),
                        "the second delivered signal is ready before shutdown can complete"
                    );
                    assert!(!signals.pending().unwrap());
                }
            },
        )
    })
}

/// A signal delivered after the task wait but before the final decision still interrupts.
#[test]
fn final_status_reads_signals_delivered_after_the_wait() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
            async {
                let signals = Signals::capture().unwrap();
                raise(Signal::SIGINT).unwrap();
                assert_eq!(signals.next().now_or_never().unwrap().unwrap(), Cause::Interrupt);
                assert_eq!(status(Wait::Completed, &signals).unwrap(), ExitCode::SUCCESS);
                assert_eq!(
                    status(Wait::Interrupted, &signals).unwrap(),
                    ExitCode::from(crate::cli::stop::INTERRUPTED)
                );
                let tasks = TaskManager::new(Handle::current(), None).unwrap().into_task_registry();
                for signal in [Signal::SIGINT, Signal::SIGTERM] {
                    assert_eq!(
                        wait(async { Ok(tasks.clone()) }, None, deadline(), &mut None,)
                            .now_or_never()
                            .unwrap()
                            .unwrap(),
                        Vec::<&str>::new()
                    );
                    raise(signal).unwrap();
                    assert_eq!(
                        status(Wait::Completed, &signals).unwrap(),
                        ExitCode::from(crate::cli::stop::INTERRUPTED)
                    );
                    assert!(!signals.pending().unwrap());
                }
            },
        )
    })
}

/// A task of Shukuzo's that fails ends the node with its own error as the cause, the value its
/// store holds, and returns as an ordinary task, so the SDK's task manager never sees an essential
/// end. An independent SDK essential failure also ends the node through its task-manager future,
/// and ends the store with it, so every wait on the store returns the same error.
#[tokio::test]
async fn essential_failure_names_its_cause() {
    const ANSWER: Duration = Duration::from_secs(10);
    let (_directory, store, _finalized) = crate::tests::closing_store();
    let mut manager = TaskManager::new(Handle::current(), None).unwrap();
    let (returned, ended) = tokio::sync::oneshot::channel();
    let failing = crate::service::supervised(Arc::downgrade(&store), "closing", async {
        Err::<(), std::io::Error>(std::io::Error::other(
            "close the file range 0 to 3599: disk full",
        ))
    });
    manager.spawn_handle().spawn("closing", None, async move {
        failing.await;
        returned.send(()).unwrap();
    });
    let signals = Signals::capture().unwrap();
    match until(&mut manager, &store, &signals).await {
        Ended::Failed(error) => {
            assert_eq!(
                shukuzo_core::error::report(&*error),
                "close the file range 0 to 3599: disk full"
            );
            let Some(End::Failed(held)) = store.ended() else {
                panic!("the store holds the task's failure");
            };
            assert!(Arc::ptr_eq(&error, &held));
        }
        Ended::Signal(signal) => panic!("{signal}"),
        Ended::Crossed { set, block } => panic!("crossed to set {set} at block {block}"),
    }
    tokio::time::timeout(ANSWER, ended)
        .await
        .expect("the failed task returns once it has ended the store")
        .unwrap();
    core::future::poll_fn(|context| {
        assert!(Future::poll(manager.future().as_mut(), context).is_pending());
        core::task::Poll::Ready(())
    })
    .await;
    drop(manager);

    let (_directory, store, _finalized) = crate::tests::closing_store();
    let mut manager = TaskManager::new(Handle::current(), None).unwrap();
    manager.spawn_essential_handle().spawn("sdk", None, async {});
    let ended = tokio::time::timeout(ANSWER, until(&mut manager, &store, &signals))
        .await
        .expect("the SDK essential failure reaches stop");
    match ended {
        Ended::Failed(error) => {
            assert!(error.is::<sc_service::Error>(), "{error}");
            let waited = store.changed().map(drop).unwrap_err();
            assert!(matches!(waited, shukuzo_store::StoreError::MissingWorker), "{waited:?}");
            let Some(End::Failed(held)) = store.ended() else {
                panic!("the store holds the SDK's failure");
            };
            assert!(Arc::ptr_eq(&held, &error));
        }
        Ended::Signal(signal) => panic!("{signal}"),
        Ended::Crossed { set, block } => panic!("crossed to set {set} at block {block}"),
    }
}

/// The store's crossing of a configured hard fork during live import ends the node as an orderly
/// end naming the set and block, the value every wait on the store returns too.
#[tokio::test]
async fn a_crossing_ends_the_node_in_order() {
    const ANSWER: Duration = Duration::from_secs(10);
    let (_directory, store, _finalized) = crate::tests::closing_store();
    let mut manager = TaskManager::new(Handle::current(), None).unwrap();
    let signals = Signals::capture().unwrap();
    let until = until(&mut manager, &store, &signals);
    let _ = store.end(End::Crossed { set: 7, block: 2 });
    match tokio::time::timeout(ANSWER, until).await.expect("the crossing reaches the stop") {
        Ended::Crossed { set, block } => assert_eq!((set, block), (7, 2)),
        Ended::Signal(signal) => panic!("{signal}"),
        Ended::Failed(error) => panic!("{error}"),
    }
    let waited = store.changed().map(drop).unwrap_err();
    assert_eq!(waited.kind(), shukuzo_store::ErrorKind::Ended);
    assert!(
        matches!(waited, shukuzo_store::StoreError::AuthoritySetExpired { block: 2, set: 7 }),
        "{waited:?}"
    );
}

/// A panic in one of the node's own tasks ends the node as a failure naming the task.
#[tokio::test]
async fn supervised_panic_ends_the_node() {
    const ANSWER: Duration = Duration::from_secs(10);
    let (_directory, store, _finalized) = crate::tests::closing_store();
    let mut manager = TaskManager::new(Handle::current(), None).unwrap();
    manager.spawn_handle().spawn(
        "backfill",
        None,
        crate::service::supervised(Arc::downgrade(&store), "backfill", async {
            panic!("backfill");
            #[expect(unreachable_code, reason = "the task's type is the backfill's")]
            Ok::<(), shukuzo_store::StoreError>(())
        }),
    );
    let signals = Signals::capture().unwrap();
    let ended = tokio::time::timeout(ANSWER, until(&mut manager, &store, &signals));
    match ended.await.expect("the panic ends the node") {
        Ended::Failed(error) => {
            assert_eq!(shukuzo_core::error::report(&*error), "task `backfill` panicked")
        }
        Ended::Signal(signal) => panic!("{signal}"),
        Ended::Crossed { set, block } => panic!("crossed to set {set} at block {block}"),
    }
}

/// A stop names the tasks still running after its grace, with closing's file range, and returns
/// none still running once they end within the bound.
#[tokio::test(start_paused = true)]
async fn waiting_names_running_tasks() {
    let manager = TaskManager::new(Handle::current(), None).unwrap();
    let (began, started) = tokio::sync::oneshot::channel();
    let (release, ending) = std::sync::mpsc::sync_channel::<()>(0);
    // reason: a blocking poll ends only when its work does, as a closing under way does.
    manager.spawn_handle().spawn_blocking("closing", None, async move {
        began.send(()).unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "the std channel also ends this cleanup wait when its sender disconnects"
        )]
        shukuzo_test_utils::wait::receive("the shutdown cleanup task is released", &ending)
            .unwrap_or_default();
    });
    shukuzo_test_utils::wait::completed("the shutdown task starts", started).await.unwrap();
    let tasks = manager.into_task_registry();
    let (_guard, written) = collecting(terminal());
    let mut registry = None;
    let waiting =
        wait(async { Ok(tasks.clone()) }, Some(9_280_800..=9_287_999), deadline(), &mut registry);
    tokio::pin!(waiting);
    core::future::poll_fn(|context| {
        assert!(Future::poll(waiting.as_mut(), context).is_pending());
        core::task::Poll::Ready(())
    })
    .await;
    assert_eq!(written(), "");
    tokio::time::advance(crate::cli::stop::GRACE).await;
    core::future::poll_fn(|context| {
        assert!(Future::poll(waiting.as_mut(), context).is_pending());
        core::task::Poll::Ready(())
    })
    .await;
    let written = written();
    assert!(
        written.ends_with("     Waiting  closing range #9,280,800 to #9,287,999  59 s left\n"),
        "{written:?}"
    );
    // reason: task completion runs on a real blocking thread, so its wait uses the real clock.
    tokio::time::resume();
    release.send(()).unwrap();
    let running = waiting.await.unwrap();
    assert!(running.is_empty(), "{running:?}");
}

/// Waiting for a voter poll ends at the stop's deadline, not a fresh bound: with 30 s of the
/// allowance already spent before the wait, it names the voter and returns 30 s later.
#[tokio::test(start_paused = true)]
async fn waiting_for_the_voter_ends_at_the_stop_deadline() {
    const SPENT: Duration = Duration::from_secs(30);
    let (_guard, written) = collecting(terminal());
    let deadline = deadline() - SPENT;
    let running = wait(core::future::pending(), None, deadline, &mut None).await.unwrap();
    assert_eq!(running, ["grandpa-voter"]);
    assert_eq!(self::deadline() - crate::cli::stop::SHUTDOWN, deadline);
    assert!(written().ends_with("     Waiting  grandpa-voter  29 s left\n"), "{:?}", written());
}

/// The node's own clock for the stop's deadline.
#[expect(clippy::disallowed_methods, reason = "the test owns its stop's clock, as the binary does")]
fn now() -> std::time::Instant {
    std::time::Instant::now()
}

/// A multi-threaded runtime of the service command's shape.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap()
}

/// The closing store's chain input, opened again over `directory` after its stop.
fn reopened(directory: &std::path::Path) -> Arc<shukuzo_store::Store> {
    use shukuzo_test_support::{history, spec};
    let initial = crate::tests::chain(&[spec::small_genesis()]);
    let next = history::child(initial.genesis(), initial.genesis().state_root);
    let mut database = redb::Database::builder();
    let _ = database.set_repair_callback(redb::RepairSession::abort);
    for file in ["store.redb", "state.redb"] {
        drop(
            database
                .open(directory.join(file))
                .expect("the stop closed both databases, so the next open needs no repair"),
        );
    }
    let (chain, _) = shukuzo_store::chain::Request::new(
        &spec::small(&[spec::small_genesis(), spec::fork(1, (next.hash(), 1))]),
        &crate::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    shukuzo_store::Store::open(
        directory,
        chain,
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
    .unwrap()
}

/// A failed start's or essential failure's teardown, as a running node's ends: blocking work
/// that never ends does not hold it, but a store capture without the `Store` does, past the
/// deadline, named, until the capture drops and redb closes. A second signal delivered during
/// that wait is read. The acknowledged commit survives, and the reopen needs no repair.
#[test]
fn teardown_waits_for_the_database_close_of_a_surviving_capture() {
    shukuzo_test_utils::process::alone(|| {
        let (directory, store, finalized) = crate::tests::closing_store();
        crate::tests::closing_commit(&store, &finalized).unwrap();
        let capture = store
            .history(
                &finalized,
                &[shukuzo_store::import::Requested { entries: None, blocks: 0..=0 }],
                None,
            )
            .unwrap();
        let runtime = runtime();
        let signals = runtime.block_on(async { Signals::capture() }).unwrap();
        let (_stalled, stall) = std::sync::mpsc::sync_channel::<()>(0);
        let _blocking = runtime.spawn_blocking(move || {
            // reason: never sent; this work blocks until the test process ends.
            let _never = shukuzo_test_utils::wait::receive("the blocking task is released", &stall);
        });
        let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
        let _blocking = runtime.spawn_blocking(move || {
            let _capture = capture;
            #[expect(
                clippy::disallowed_methods,
                reason = "a dropped sender also releases the capture"
            )]
            shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
                .unwrap_or_default();
        });
        let closed = store.closed();
        drop(store);
        let (_guard, written) = collecting(terminal());
        let deadline = now() + Duration::from_millis(200);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test releases the capture from its own thread while teardown waits"
        )]
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            raise(Signal::SIGINT).unwrap();
            std::thread::sleep(Duration::from_millis(200));
            release.send(()).unwrap();
        });
        let interrupted = crate::cli::stop::teardown(
            runtime,
            crate::cli::stop::Held { closed: Some(closed.clone()), store: None },
            || vec!["closing"],
            &signals,
            deadline,
            Wait::Completed,
        )
        .unwrap();
        shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
        assert!(closed.wait(Duration::ZERO), "teardown returned before redb closed");
        assert_eq!(
            interrupted,
            Wait::Interrupted,
            "a signal delivered during teardown went unread"
        );
        assert!(
            written()
                .contains("     Waiting  store close, may be held by closing or a store capture\n"),
            "{:?}",
            written()
        );
        assert_eq!(reopened(directory.path()).head().map(|(number, _)| number), Some(1));
    })
}

/// A second signal while the GRANDPA voter is stalled in a poll that holds a store capture: the
/// stop waits for the voter acknowledgement only until its deadline, names the voter running,
/// then names it holding the store and waits for the database's close once its poll ends. The
/// status is 130 and the reopen needs no repair.
#[test]
fn second_signal_names_a_stalled_voter_and_waits_for_the_close() {
    shukuzo_test_utils::process::alone(|| {
        let (directory, store, finalized) = crate::tests::closing_store();
        crate::tests::closing_commit(&store, &finalized).unwrap();
        let capture = store
            .history(
                &finalized,
                &[shukuzo_store::import::Requested { entries: None, blocks: 0..=0 }],
                None,
            )
            .unwrap();
        let runtime = runtime();
        let manager = TaskManager::new(runtime.handle().clone(), None).unwrap();
        let (began, started) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
        let voter = async move {
            let _capture = capture;
            began.send(()).unwrap();
            // reason: the poll under way blocks, as a stalled voter poll does.
            #[expect(
                clippy::disallowed_methods,
                reason = "a dropped sender also ends the stalled poll"
            )]
            shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
                .unwrap_or_default();
            core::future::pending::<()>().await;
        };
        let shutdown = {
            let _entered = runtime.enter();
            crate::service::consensus::spawn_voter(&manager.spawn_essential_handle(), voter.boxed())
        };
        shukuzo_test_utils::wait::receive("the stalled voter enters its poll", &started).unwrap();
        let signals = runtime.block_on(async { Signals::capture() }).unwrap();
        raise(Signal::SIGINT).unwrap();
        let closed = store.closed();
        let (_guard, written) = collecting(terminal());
        #[expect(
            clippy::disallowed_methods,
            reason = "the test ends the stalled poll from its own thread while the stop waits"
        )]
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(800));
            release.send(()).unwrap();
        });
        let stopped = crate::cli::stop::stop(
            runtime,
            &signals,
            shutdown(manager),
            store,
            now() + Duration::from_millis(300),
        )
        .unwrap();
        shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
        assert!(closed.wait(Duration::ZERO), "the stop returned before redb closed");
        assert_eq!(stopped.status, ExitCode::from(crate::cli::stop::INTERRUPTED));
        assert_eq!(stopped.running, ["grandpa-voter"]);
        assert_eq!(stopped.head, Some(1));
        assert!(
            written().contains(
                "     Waiting  store close, may be held by grandpa-voter or a store capture\n"
            ),
            "{:?}",
            written()
        );
        assert_eq!(reopened(directory.path()).head().map(|(number, _)| number), Some(1));
    })
}

/// A task registry with no task, as a shutdown whose tasks all ended returns.
fn ended(runtime: &tokio::runtime::Runtime) -> sc_service::TaskRegistry {
    TaskManager::new(runtime.handle().clone(), None).unwrap().into_task_registry()
}

/// The stop reports the head the database closed at: a writer that outlives the stop's wait
/// and commits during teardown moves the printed head, which the reopen matches.
#[test]
fn stopped_head_is_the_last_commit_before_the_close() {
    shukuzo_test_utils::process::alone(|| {
        let (directory, store, finalized) = crate::tests::closing_store();
        let runtime = runtime();
        let signals = runtime.block_on(async { Signals::capture() }).unwrap();
        let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
        let writer = Arc::clone(&store);
        let _blocking = runtime.spawn_blocking(move || {
            #[expect(
                clippy::disallowed_methods,
                reason = "the test's release starts the commit; a dropped sender starts it too"
            )]
            shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
                .unwrap_or_default();
            crate::tests::closing_commit(&writer, &finalized).unwrap();
        });
        raise(Signal::SIGINT).unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "the test starts the commit from its own thread while the stop waits"
        )]
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            release.send(()).unwrap();
        });
        let registry = ended(&runtime);
        let stopped = crate::cli::stop::stop(
            runtime,
            &signals,
            async { Ok(registry) },
            store,
            now() + Duration::from_millis(200),
        )
        .unwrap();
        shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
        assert_eq!(stopped.head, Some(1), "the head was read before the commit");
        assert_eq!(reopened(directory.path()).head().map(|(number, _)| number), stopped.head);
    })
}

/// A second signal during the runtime's blocking join ends the join: blocking work that holds
/// no store does not keep the stop past the signal.
#[test]
fn second_signal_during_the_join_ends_it() {
    shukuzo_test_utils::process::alone(|| {
        let runtime = runtime();
        let signals = runtime.block_on(async { Signals::capture() }).unwrap();
        let (_stalled, stall) = std::sync::mpsc::sync_channel::<()>(0);
        let _blocking = runtime.spawn_blocking(move || {
            // reason: never sent; this work blocks until the test process ends.
            let _never = shukuzo_test_utils::wait::receive("the blocking task is released", &stall);
        });
        #[expect(
            clippy::disallowed_methods,
            reason = "the test signals from its own thread while the join runs"
        )]
        let signaller = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(300));
            raise(Signal::SIGINT).unwrap();
        });
        let started = now();
        let interrupted = crate::cli::stop::teardown(
            runtime,
            crate::cli::stop::Held { closed: None, store: None },
            Vec::new,
            &signals,
            started + Duration::from_secs(20),
            Wait::Completed,
        )
        .unwrap();
        shukuzo_test_utils::wait::joined("the shutdown signaller returns", signaller).unwrap();
        assert_eq!(interrupted, Wait::Interrupted, "the signal during the join went unread");
        #[expect(
            clippy::disallowed_methods,
            reason = "the test measures its own stop against its own clock"
        )]
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(10),
            "the join held the stop for {elapsed:?} after the signal"
        );
    })
}

/// A database close that stalls as the stop drops the last `Store` is still observed: at the
/// deadline the stop names what may hold the store, and returns once redb has closed.
#[test]
fn stalled_database_close_is_named_at_the_deadline() {
    let (directory, store, finalized) = crate::tests::closing_store();
    crate::tests::closing_commit(&store, &finalized).unwrap();
    let runtime = runtime();
    let signals = runtime.block_on(async { Signals::capture() }).unwrap();
    let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
    let released = parking_lot::Mutex::new(Some(released));
    let database = directory.path().join("store.redb");
    let observer: shukuzo_store::sync::testing::Observer = Arc::new(move |_, path, _| {
        if path == database
            && let Some(released) = released.lock().take()
        {
            #[expect(
                clippy::disallowed_methods,
                reason = "a dropped sender also resumes the close"
            )]
            shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
                .unwrap_or_default();
        }
    });
    let closed = store.closed();
    let registry = ended(&runtime);
    let (_guard, written) = collecting(terminal());
    #[expect(
        clippy::disallowed_methods,
        reason = "the test resumes the close from its own thread while the stop waits"
    )]
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(800));
        release.send(()).unwrap();
    });
    let observing = shukuzo_store::sync::testing::observe(directory.path(), observer);
    let stopped = crate::cli::stop::stop(
        runtime,
        &signals,
        async { Ok(registry) },
        store,
        now() + Duration::from_millis(300),
    );
    drop(observing);
    shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
    assert_eq!(stopped.unwrap().head, Some(1));
    assert!(closed.wait(Duration::ZERO), "the stop returned before redb closed");
    assert!(
        written().contains("     Waiting  store close, may be held by a store capture\n"),
        "{:?}",
        written()
    );
}

/// A shutdown that fails still takes the bounded teardown: past the deadline it names what may
/// hold the store, waits for the database close, then returns the failure.
#[test]
fn failed_shutdown_waits_for_the_database_close() {
    let (_directory, store, finalized) = crate::tests::closing_store();
    crate::tests::closing_commit(&store, &finalized).unwrap();
    let capture = store
        .history(
            &finalized,
            &[shukuzo_store::import::Requested { entries: None, blocks: 0..=0 }],
            None,
        )
        .unwrap();
    let runtime = runtime();
    let signals = runtime.block_on(async { Signals::capture() }).unwrap();
    let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
    let _blocking = runtime.spawn_blocking(move || {
        let _capture = capture;
        #[expect(
            clippy::disallowed_methods,
            reason = "a dropped sender also releases the capture"
        )]
        shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
            .unwrap_or_default();
    });
    let closed = store.closed();
    let (_guard, written) = collecting(terminal());
    #[expect(
        clippy::disallowed_methods,
        reason = "the test releases the capture from its own thread while the stop waits"
    )]
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(800));
        release.send(()).unwrap();
    });
    let stopped = crate::cli::stop::stop(
        runtime,
        &signals,
        async { Err(std::io::Error::other("the voter did not acknowledge")) },
        store,
        now() + Duration::from_millis(300),
    );
    shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
    assert_eq!(stopped.err().unwrap().to_string(), "the voter did not acknowledge");
    assert!(closed.wait(Duration::ZERO), "the stop returned before redb closed");
    // reason: the voter that failed to acknowledge kept the registry, so it may hold the store.
    assert!(
        written().contains(
            "     Waiting  store close, may be held by grandpa-voter or a store capture\n"
        ),
        "{:?}",
        written()
    );
}

/// How long a test waits for a step it signals before failing.
const STEP: Duration = Duration::from_secs(10);

/// An essential task's failure is reported once, before its teardown: the error line precedes the
/// teardown naming what holds the store past the deadline, the SDK's report of an essential task
/// ending during the teardown does not follow it, and the command's status is 1 once the database
/// closes.
#[test]
fn essential_failure_reports_its_cause_before_the_teardown() {
    const CAUSE: &str = "close the file range 0 to 3599: disk full";
    const WAITING: &str = "     Waiting  store close, may be held by closing or a store capture\n";
    let (_directory, store, finalized) = crate::tests::closing_store();
    crate::tests::closing_commit(&store, &finalized).unwrap();
    let capture = store
        .history(
            &finalized,
            &[shukuzo_store::import::Requested { entries: None, blocks: 0..=0 }],
            None,
        )
        .unwrap();
    let (dispatch, filter, written, [reported, wrapped]) =
        filtered(terminal(), "sc_service::task_manager", "closing-task");
    // reason: the SDK's essential-task wrapper reports through `log` on the runtime's threads.
    tracing_log::LogTracer::init().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start({
            let dispatch = dispatch.clone();
            move || core::mem::forget(tracing::dispatcher::set_default(&dispatch))
        })
        .build()
        .unwrap();
    let _guard = tracing::dispatcher::set_default(&dispatch);
    let signals = runtime.block_on(async { Signals::capture() }).unwrap();
    let tasks = runtime.block_on(async { TaskManager::new(Handle::current(), None) }).unwrap();
    let (started, polled) = std::sync::mpsc::sync_channel::<()>(1);
    let (end, ended) = std::sync::mpsc::sync_channel::<()>(0);
    // reason: an SDK essential task whose poll is running as its manager drops ends after the
    // drop, and the SDK reports that end as a failure. The SDK instruments the task with the span
    // current at its spawn, which closes only once the whole task, its report included, has
    // dropped.
    let wrapper = tracing::info_span!("closing-task");
    let entered = wrapper.enter();
    tasks.spawn_essential_handle().spawn_blocking(
        "closing",
        None,
        futures::future::poll_fn(move |_| {
            started.send(()).unwrap();
            #[expect(clippy::disallowed_methods, reason = "a dropped sender also ends the task")]
            shukuzo_test_utils::wait::receive("the essential task is released", &ended)
                .unwrap_or_default();
            core::task::Poll::Ready(())
        }),
    );
    drop(entered);
    drop(wrapper);
    polled.recv_timeout(STEP).unwrap();
    let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
    let _blocking = runtime.spawn_blocking(move || {
        let _capture = capture;
        #[expect(
            clippy::disallowed_methods,
            reason = "a dropped sender also releases the capture"
        )]
        shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
            .unwrap_or_default();
    });
    let closed = store.closed();
    // reason: the SDK's wrapper drops the ended task before it reports the end, so the capture
    // that holds the database past the deadline outlives that report.
    #[expect(
        clippy::disallowed_methods,
        reason = "the test ends the task and releases the capture from its own thread while the \
                  teardown waits"
    )]
    let releaser = std::thread::spawn({
        let written = written.clone();
        move || {
            let waiting = written.wait(WAITING, STEP);
            end.send(()).unwrap();
            let reported = reported.recv_timeout(STEP).is_ok();
            let wrapped = wrapped.recv_timeout(STEP).is_ok();
            release.send(()).unwrap();
            (waiting, reported, wrapped)
        }
    });
    let error: Box<dyn core::error::Error + Send + Sync> = CAUSE.into();
    let status = crate::cli::stop::failed(
        runtime,
        Arc::from(error),
        &filter,
        Some(tasks),
        crate::cli::stop::Held { closed: Some(store.closed()), store: Some(store) },
        &signals,
        now() + Duration::from_millis(300),
    )
    .unwrap();
    let (waiting, reported, wrapped) =
        shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
    let written = written.text();
    assert!(waiting, "the teardown waits for the close: {written:?}");
    assert!(reported, "the SDK reports the task's end: {written:?}");
    assert!(wrapped, "the SDK's report of the task's end completes: {written:?}");
    assert_eq!(status, ExitCode::FAILURE);
    assert!(closed.wait(Duration::ZERO), "the failure returned before redb closed");
    assert_eq!(written.matches(CAUSE).count(), 1, "{written:?}");
    assert!(
        precedes(&written, &format!("       Error  {CAUSE}\n"), WAITING),
        "the failure is reported before its teardown: {written:?}"
    );
    assert!(
        !written.contains("Essential task"),
        "no SDK essential-task report follows the cause: {written:?}"
    );
}

/// A failed start is reported once, before its teardown: the error line precedes the teardown
/// naming a capture the failed step left holding the database, and the command's status is 1
/// once the database closes.
#[test]
fn failed_start_reports_its_cause_before_the_teardown() {
    const CAUSE: &str = "the client did not build";
    const WAITING: &str = "     Waiting  store close, may be held by a store capture\n";
    let (_directory, store, finalized) = crate::tests::closing_store();
    crate::tests::closing_commit(&store, &finalized).unwrap();
    let runtime = runtime();
    let signals = runtime.block_on(async { Signals::capture() }).unwrap();
    let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
    let prepared = {
        let capture = store
            .history(
                &finalized,
                &[shukuzo_store::import::Requested { entries: None, blocks: 0..=0 }],
                None,
            )
            .unwrap();
        let _blocking = runtime.spawn_blocking(move || {
            let _capture = capture;
            #[expect(
                clippy::disallowed_methods,
                reason = "a dropped sender also releases the capture"
            )]
            shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
                .unwrap_or_default();
        });
        Err::<(), _>(std::io::Error::other(CAUSE))
    };
    let closed = store.closed();
    let error = prepared.err().unwrap();
    let (dispatch, filter, written, _signals) =
        filtered(terminal(), "sc_service::task_manager", "closing-task");
    let _guard = tracing::dispatcher::set_default(&dispatch);
    #[expect(
        clippy::disallowed_methods,
        reason = "the test releases the capture from its own thread while the teardown waits"
    )]
    let releaser = std::thread::spawn({
        let written = written.clone();
        move || {
            let waiting = written.wait(WAITING, STEP);
            release.send(()).unwrap();
            waiting
        }
    });
    let status = crate::cli::stop::failed(
        runtime,
        Arc::new(error),
        &filter,
        None,
        crate::cli::stop::Held { closed: Some(closed.clone()), store: Some(store) },
        &signals,
        now() + Duration::from_millis(300),
    )
    .unwrap();
    let waiting =
        shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
    let written = written.text();
    assert!(waiting, "the teardown waits for the close: {written:?}");
    assert_eq!(status, ExitCode::FAILURE);
    assert!(closed.wait(Duration::ZERO), "the failure returned before redb closed");
    assert_eq!(written.matches(CAUSE).count(), 1, "{written:?}");
    assert!(
        precedes(&written, &format!("       Error  {CAUSE}\n"), WAITING),
        "the failure is reported before its teardown: {written:?}"
    );
}

/// Whether `written` holds both lines, `first` before `second`.
fn precedes(written: &str, first: &str, second: &str) -> bool {
    let position =
        |line: &str| written.find(line).ok_or_else(|| format!("{line:?} in {written:?}")).unwrap();
    position(first) < position(second)
}

/// A start that fails after its store opened carries the store out of the failed step:
/// a capture that step left running holds the database, and the failed start's teardown names it
/// at the deadline and waits for its close. The acknowledged commit survives without repair.
#[test]
fn failed_start_after_the_open_waits_for_a_surviving_capture() {
    let (directory, store, finalized) = crate::tests::closing_store();
    crate::tests::closing_commit(&store, &finalized).unwrap();
    let runtime = runtime();
    let signals = runtime.block_on(async { Signals::capture() }).unwrap();
    let (release, released) = std::sync::mpsc::sync_channel::<()>(0);
    let prepared = {
        let capture = store
            .history(
                &finalized,
                &[shukuzo_store::import::Requested { entries: None, blocks: 0..=0 }],
                None,
            )
            .unwrap();
        let _blocking = runtime.spawn_blocking(move || {
            let _capture = capture;
            #[expect(
                clippy::disallowed_methods,
                reason = "a dropped sender also releases the capture"
            )]
            shukuzo_test_utils::wait::receive("the test releases the retained store", &released)
                .unwrap_or_default();
        });
        Err::<(), _>(std::io::Error::other("the client did not build"))
    };
    let closed = store.closed();
    assert_eq!(prepared.err().unwrap().to_string(), "the client did not build");
    let (_guard, written) = collecting(terminal());
    #[expect(
        clippy::disallowed_methods,
        reason = "the test releases the capture from its own thread while teardown waits"
    )]
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(800));
        release.send(()).unwrap();
    });
    let _ = crate::cli::stop::teardown(
        runtime,
        crate::cli::stop::Held { closed: Some(closed.clone()), store: Some(store) },
        Vec::new,
        &signals,
        now() + Duration::from_millis(300),
        Wait::Completed,
    )
    .unwrap();
    shukuzo_test_utils::wait::joined("the shutdown releaser returns", releaser).unwrap();
    assert!(closed.wait(Duration::ZERO), "teardown returned before redb closed");
    assert!(
        written().contains("     Waiting  store close, may be held by a store capture\n"),
        "{:?}",
        written()
    );
    assert_eq!(reopened(directory.path()).head().map(|(number, _)| number), Some(1));
}

/// A worker the node cannot run without that fails ends every wait on the store and the stop with
/// its own error, the same value: a wait registered before the failure returns it, the stop names
/// it, and a later failure replaces neither.
#[test]
fn a_worker_failure_ends_store_waits_and_the_stop_with_its_own_error() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                const ANSWER: Duration = Duration::from_secs(10);
                let (_directory, store, _finalized) = crate::tests::closing_store();
                let changed = store.changed().unwrap();
                let (woken, waited) = std::sync::mpsc::sync_channel(1);
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the child owns the blocking progress waiter and joins it after the failure"
                )]
                let waiting = std::thread::spawn(move || woken.send(changed.wait()).unwrap());
                let mut manager = TaskManager::new(Handle::current(), None).unwrap();
                manager.spawn_handle().spawn(
                    "block-backfill",
                    None,
                    crate::service::supervised(Arc::downgrade(&store), "block-backfill", async {
                        Err::<(), std::io::Error>(std::io::Error::other("backfill failed"))
                    }),
                );
                let signals = Signals::capture().unwrap();
                let ended = tokio::time::timeout(ANSWER, until(&mut manager, &store, &signals))
                    .await
                    .expect("the worker's failure ends the node");
                let Ended::Failed(stopped) = ended else {
                    panic!("the node ended without the worker's failure");
                };
                assert_eq!(shukuzo_core::error::report(&*stopped), "backfill failed");
                let waited = tokio::task::spawn_blocking(move || waited.recv_timeout(ANSWER))
                    .await
                    .unwrap()
                    .expect("a wait on the store outlived the worker's failure");
                shukuzo_test_utils::wait::joined("the blocking progress waiter ends", waiting).unwrap();
                let error = waited.unwrap_err();
                assert!(
                    matches!(error, shukuzo_store::StoreError::MissingWorker),
                    "a wait returns the worker's failure as a missing worker: {error:?}"
                );
                let _ = store.end(End::Failed(Arc::new(std::io::Error::other("a later failure"))));
                let Some(End::Failed(held)) = store.ended() else {
                    panic!("the store holds the worker's failure");
                };
                assert!(
                    Arc::ptr_eq(&held, &stopped),
                    "a later failure replaces neither"
                );
            });
    });
}

/// A close in flight when an orderly stop begins, which then fails, is the store's own failure:
/// the stop returns it after the database close, the same value the store's end holds.
#[test]
fn a_close_failing_during_the_stop_is_its_end() {
    let (directory, store, finalized) = crate::tests::closing_store();
    crate::tests::closing_commit(&store, &finalized).unwrap();
    let runtime = runtime();
    let signals = runtime.block_on(async { Signals::capture() }).unwrap();
    let (paused, pause) = std::sync::mpsc::sync_channel::<()>(0);
    let (resume, resumed) = std::sync::mpsc::sync_channel::<()>(0);
    shukuzo_store::testing::before_close(&store, move || {
        paused.send(()).unwrap();
        // reason: a dropped sender also resumes the close.
        let _resumed = resumed.recv();
    });
    let closing = Arc::clone(&store);
    let _closing = runtime.spawn_blocking(move || crate::closing::close_all(&closing));
    pause.recv_timeout(STEP).unwrap();
    assert!(matches!(store.end(End::Stopping(Cause::Interrupt)), End::Stopping(Cause::Interrupt)));
    // reason: closing writes its files into the store's directory, which refuses them now.
    crate::tests::store_mode(directory.path(), 0o555);
    let closed = store.closed();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test resumes the close from its own thread while the stop waits"
    )]
    let resuming = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        resume.send(()).unwrap();
    });
    let registry = ended(&runtime);
    let stopped = crate::cli::stop::stop(
        runtime,
        &signals,
        async { Ok(registry) },
        store,
        now() + Duration::from_millis(300),
    );
    resuming.join().unwrap();
    crate::tests::store_mode(directory.path(), 0o755);
    assert!(closed.wait(Duration::ZERO), "the stop returned before redb closed");
    let Some(End::Failed(failure)) = closed.end() else {
        panic!("the failed close is not the store's end: {:?}", closed.end());
    };
    let error = stopped.err().expect("the stop returned without the close's failure");
    let returned = error
        .get_ref()
        .and_then(|error| error.downcast_ref::<Arc<dyn core::error::Error + Send + Sync>>())
        .expect("the stop returns the store's end");
    assert!(Arc::ptr_eq(returned, &failure));
    assert!(failure.is::<shukuzo_store::StoreError>(), "{failure}");
}

/// A stop signal ends the store's progress before any task is cancelled: a wait on the store
/// returns the orderly stop naming the signal, and a worker that carries that wait's error up, as
/// every worker does with `?`, ends without its error being recorded: the store's end stays the
/// stop, so the stop reports no failure.
#[test]
fn a_signal_ends_store_waits_as_stopping() {
    shukuzo_test_utils::process::alone(|| {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
            async {
                const ANSWER: Duration = Duration::from_secs(10);
                let (_directory, store, _finalized) = crate::tests::closing_store();
                let mut manager = TaskManager::new(Handle::current(), None).unwrap();
                let changed = store.changed().unwrap();
                let (returned, worker) = tokio::sync::oneshot::channel();
                let waiting =
                    crate::service::supervised(Arc::downgrade(&store), "block-backfill", {
                        let store = Arc::clone(&store);
                        async move {
                            loop {
                                store.changed()?.await?;
                            }
                            #[expect(
                                unreachable_code,
                                reason = "the task's type is the backfill's"
                            )]
                            Ok::<(), shukuzo_store::StoreError>(())
                        }
                    });
                manager.spawn_handle().spawn("block-backfill", None, async move {
                    waiting.await;
                    returned.send(()).unwrap();
                });
                let signals = Signals::capture().unwrap();
                raise(Signal::SIGTERM).unwrap();
                let ended = tokio::time::timeout(ANSWER, until(&mut manager, &store, &signals))
                    .await
                    .expect("the signal ends the node");
                assert!(matches!(ended, Ended::Signal(Cause::Terminate)));
                let waited = tokio::time::timeout(ANSWER, changed)
                    .await
                    .expect("a wait on the store outlived the stop")
                    .unwrap_err();
                assert_eq!(
                    (waited.kind(), shukuzo_core::error::report(&waited)),
                    (shukuzo_store::ErrorKind::Ended, "the node is stopping: terminate".to_owned())
                );
                tokio::time::timeout(ANSWER, worker)
                    .await
                    .expect("the worker outlived the stop")
                    .unwrap();
                assert!(
                    matches!(store.ended(), Some(End::Stopping(Cause::Terminate))),
                    "{:?}",
                    store.ended()
                );
                drop(manager);
            },
        )
    })
}
