//! What the store's waiters wait on: each commit, and the end of the store's progress, a failure
//! of a worker it depends on or an orderly stop. A wait registers before it checks, so neither a commit nor an end between the
//! check and the wait is missed, and every wake returns the end once it is set: a waiter cannot
//! wait again for a commit no worker will make.

use core::pin::Pin;
use core::task::{Context, Poll};
use core::{error, fmt};
use std::sync::Arc;

use event_listener::{Event, EventListener};
use parking_lot::Mutex;

use crate::StoreError;

/// Why the store's progress ended; every wait on the store returns it once it is set. One
/// transition sets it, under one lock:
/// - none -> any end.
/// - Stopping or Crossed -> Failed only by the store's own failure; another worker's is the
///   orderly end's fallout.
/// - Stopping or Crossed -> Stopping or Crossed, and Failed -> any end, keep the first.
#[derive(Debug, Clone)]
pub enum End {
    /// A worker the node cannot run without failed, with its own error.
    Failed(Arc<dyn error::Error + Send + Sync>),
    /// An orderly stop, by its cause.
    Stopping(Cause),
    /// Import reached the configured hard fork at `block`, which declares set `set`. The next
    /// start records it before any importer or voter exists and continues under that set.
    Crossed {
        /// The set recorded at the fork.
        set: u64,
        /// The fork's block number.
        block: u32,
    },
}

/// What began an orderly stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// The interrupt signal.
    Interrupt,
    /// The terminate signal.
    Terminate,
}

impl Cause {
    /// The name the node's lines give the cause.
    pub fn name(self) -> &'static str {
        match self {
            Self::Interrupt => "interrupt",
            Self::Terminate => "terminate",
        }
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl error::Error for Cause {}

pub(crate) struct Progress {
    committed: Arc<Event>,
    state: Mutex<Option<Termination>>,
}

/// An end requested by the node, or a failure of the store itself.
enum Termination {
    Requested(End),
    Failed(Arc<StoreError>),
}

impl Termination {
    fn end(&self) -> End {
        match self {
            Self::Requested(end) => end.clone(),
            Self::Failed(failure) => {
                let cause: Arc<dyn error::Error + Send + Sync> = Arc::<StoreError>::clone(failure);
                End::Failed(cause)
            }
        }
    }
}

impl Progress {
    /// Starts a progress without an end.
    pub(crate) fn start() -> Arc<Self> {
        Arc::new(Self { committed: Arc::new(Event::new()), state: Mutex::default() })
    }

    /// The event the overlay and the generation roots notify when they release a generation;
    /// they notify it, and only `changed` listens to it.
    pub(crate) fn committed(&self) -> &Arc<Event> {
        &self.committed
    }

    /// Wakes every waiter to check again.
    pub(crate) fn notify(&self) {
        self.committed.notify(usize::MAX);
    }

    /// Ends the progress with `end` by `End`'s transitions, waking every waiter, and returns
    /// the end in effect.
    pub(crate) fn end(&self, end: End) -> End {
        self.end_by(Termination::Requested(end))
    }

    /// Ends the progress with the store's own `failure` by `End`'s transitions, waking every
    /// waiter, and returns the failure as every wait returns it.
    pub(crate) fn fail(&self, failure: StoreError) -> StoreError {
        let failure = Arc::new(failure);
        let _ = self.end_by(Termination::Failed(Arc::clone(&failure)));
        StoreError::ProgressClosed(failure)
    }

    fn end_by(&self, ending: Termination) -> End {
        let ended = {
            let mut state = self.state.lock();
            let orderly = matches!(
                state.as_ref(),
                Some(Termination::Requested(End::Stopping(_) | End::Crossed { set: _, block: _ }))
            );
            if state.is_none() || (orderly && matches!(ending, Termination::Failed(_))) {
                *state = Some(ending);
            }
            // reason: this transition stores an end whenever there was none.
            state.as_ref().expect("an end was just set or kept").end()
        };
        self.notify();
        ended
    }

    /// The end in effect, once set.
    pub(crate) fn ended(&self) -> Option<End> {
        self.state.lock().as_ref().map(Termination::end)
    }

    /// The end as a wait returns it: the store's own failure as `ProgressClosed` holding it,
    /// another worker's as `MissingWorker`, an orderly stop as `StoreClosed` naming its cause and
    /// a crossing as `AuthoritySetExpired` naming the set and block.
    fn waited(&self) -> Result<(), StoreError> {
        match self.state.lock().as_ref() {
            None => Ok(()),
            Some(Termination::Failed(failure)) => {
                Err(StoreError::ProgressClosed(Arc::clone(failure)))
            }
            Some(Termination::Requested(End::Failed(_))) => Err(StoreError::MissingWorker),
            Some(Termination::Requested(End::Stopping(cause))) => {
                Err(StoreError::StoreClosed { cause: *cause })
            }
            Some(Termination::Requested(End::Crossed { set, block })) => {
                Err(StoreError::AuthoritySetExpired { block: *block, set: *set })
            }
        }
    }

    /// The next commit or the end, registered before the end is checked.
    pub(crate) fn changed(self: &Arc<Self>) -> Result<Changed, StoreError> {
        let listener = self.committed.listen();
        self.waited()?;
        Ok(Changed { listener, progress: Arc::clone(self) })
    }
}

/// The store's next commit, or the end of its progress.
///
/// `wait` blocks for it, and awaiting it does the same asynchronously. Both return the end once
/// it is set, so a waiter's loop over `Store::changed` ends with it.
#[must_use = "a change is observed by waiting for it"]
pub struct Changed {
    listener: EventListener,
    progress: Arc<Progress>,
}

impl fmt::Debug for Changed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Changed").field("end", &self.progress.ended()).finish_non_exhaustive()
    }
}

impl Changed {
    /// Blocks until the next commit, then returns the end if one is set.
    pub fn wait(self) -> Result<(), StoreError> {
        self.listener.wait();
        self.progress.waited()
    }
}

impl Future for Changed {
    type Output = Result<(), StoreError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(&mut self.listener).poll(cx) {
            Poll::Ready(()) => Poll::Ready(self.progress.waited()),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use core::error;
    use core::pin::Pin;
    use core::sync::atomic::{AtomicBool, Ordering};
    use core::task::{Context, Poll, Waker};
    use core::time::Duration;
    use std::sync::Arc;

    use crate::StoreError;
    use crate::store::progress::{Cause, End, Progress};

    impl Progress {
        /// A bare listener, for tests that observe whether a waiter has registered.
        pub(crate) fn probe(&self) -> super::EventListener {
            self.committed.listen()
        }
    }

    struct Woken(AtomicBool);

    impl std::task::Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn failure() -> StoreError {
        StoreError::Write(std::io::Error::from(std::io::ErrorKind::StorageFull))
    }

    /// Whether `waited` is the store's own failure `failure`, the value the store holds.
    fn own(waited: Result<(), StoreError>, failure: &Arc<StoreError>) -> bool {
        matches!(waited, Err(StoreError::ProgressClosed(held)) if Arc::ptr_eq(&held, failure))
    }

    /// Whether `end` holds the store's own failure `failure`.
    fn holds(end: &End, failure: &Arc<StoreError>) -> bool {
        matches!(end, End::Failed(held) if core::ptr::addr_eq(Arc::as_ptr(held), Arc::as_ptr(failure)))
    }

    /// The store's own failure `failure` ends `progress`; returns the failure every wait returns.
    fn fail(progress: &Progress, failure: StoreError) -> Arc<StoreError> {
        let StoreError::ProgressClosed(failure) = progress.fail(failure) else {
            panic!("the store's own failure is returned as its progress's end");
        };
        failure
    }

    /// Every way to wait on the store's progress returns the worker's own failure: a wait that
    /// was pending when the worker failed, a wait registered before the failure that starts after
    /// it, and a registration after it; a commit before the failure returns `Ok`, and a later
    /// failure does not replace the first.
    #[test]
    fn every_wait_returns_the_failure() {
        let progress = Progress::start();
        let committed = progress.changed().unwrap();
        progress.notify();
        committed.wait().unwrap();

        let mut pending = progress.changed().unwrap();
        let mut unpolled = progress.changed().unwrap();
        let blocking = progress.changed().unwrap();
        let signal = Arc::new(Woken(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&signal));
        let mut context = Context::from_waker(&waker);
        assert!(Pin::new(&mut pending).poll(&mut context).is_pending());
        assert!(!signal.0.load(Ordering::Relaxed));
        let error = fail(&progress, failure());
        assert!(signal.0.load(Ordering::Relaxed));
        let same = |ended: Result<(), StoreError>| own(ended, &error);
        let Poll::Ready(woken) = Pin::new(&mut pending).poll(&mut context) else {
            panic!("a pending wait was not woken by the failure");
        };
        assert!(same(woken));
        let Poll::Ready(first) = Pin::new(&mut unpolled).poll(&mut context) else {
            panic!("a wait registered before the failure missed it");
        };
        assert!(same(first));
        let (done, waited) = std::sync::mpsc::sync_channel(1);
        #[expect(
            clippy::disallowed_methods,
            reason = "the waiter starts after the failure and is not joined, so a wait the failure \
                      does not end fails at the bounded receive instead of hanging the test"
        )]
        let _ = std::thread::spawn(move || done.send(blocking.wait()).unwrap());
        assert!(same(waited.recv_timeout(Duration::from_secs(10)).unwrap()));
        assert!(same(progress.changed().map(drop)));
        let _ = progress.fail(StoreError::MissingRecord);
        assert!(same(progress.changed().map(drop)), "the first failure stays the end");
    }

    /// A worker's failure that is not the store's own reaches every wait as `MissingWorker`, while
    /// the store holds the worker's own error; the store's own failure reaches every wait as the
    /// value the store holds.
    #[test]
    fn a_wait_returns_the_workers_own_error() {
        let progress = Progress::start();
        let worker: Arc<dyn error::Error + Send + Sync> =
            Arc::new(std::io::Error::other("backfill failed"));
        let _ = progress.end(End::Failed(Arc::clone(&worker)));
        let waited = progress.changed().map(drop).unwrap_err();
        assert_eq!(waited.kind(), crate::ErrorKind::Backend);
        assert!(matches!(waited, StoreError::MissingWorker), "{waited:?}");
        let Some(End::Failed(held)) = progress.ended() else {
            panic!("the store holds the worker's failure");
        };
        assert!(Arc::ptr_eq(&held, &worker));

        let progress = Progress::start();
        let file = crate::file::File::import(&mut b"closing".as_slice()).unwrap();
        let closing = fail(&progress, StoreError::MalformedFile { file });
        assert!(holds(&progress.ended().unwrap(), &closing));
        let waited = progress.changed().map(drop).unwrap_err();
        assert_eq!(waited.kind(), crate::ErrorKind::Damaged);
        assert!(
            matches!(waited.innermost(), StoreError::MalformedFile { file: found } if *found == file),
            "{waited:?}"
        );
        assert!(own(Err(waited), &closing));
    }

    /// Each of `End`'s transitions: from none to each end, from Stopping to the store's own
    /// failure and to another worker's, from Failed to anything, from Stopping to Stopping; an
    /// orderly stop reaches every wait as `ErrorKind::Ended` naming its cause.
    #[test]
    fn an_orderly_end_keeps_only_the_stores_own_failure() {
        let failed = |message: &'static str| -> Arc<dyn error::Error + Send + Sync> {
            Arc::new(std::io::Error::other(message))
        };
        let is_failure = |end: End, failure: &Arc<dyn error::Error + Send + Sync>| matches!(end, End::Failed(held) if Arc::ptr_eq(&held, failure));
        let stopping = |end: End, cause: Cause| matches!(end, End::Stopping(held) if held == cause);
        let progress = Progress::start();
        let first = failed("first");
        assert!(is_failure(progress.end(End::Failed(Arc::clone(&first))), &first));
        for later in [End::Failed(failed("later")), End::Stopping(Cause::Interrupt)] {
            assert!(is_failure(progress.end(later), &first), "a failure is final");
        }
        let _ = progress.fail(failure());
        assert!(is_failure(progress.ended().unwrap(), &first), "the first failure stays");

        let progress = Progress::start();
        let mut pending = progress.changed().unwrap();
        let mut unpolled = progress.changed().unwrap();
        let blocking = progress.changed().unwrap();
        let signal = Arc::new(Woken(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&signal));
        let mut context = Context::from_waker(&waker);
        assert!(Pin::new(&mut pending).poll(&mut context).is_pending());
        assert!(!signal.0.load(Ordering::Relaxed));
        assert!(stopping(progress.end(End::Stopping(Cause::Terminate)), Cause::Terminate));
        assert!(signal.0.load(Ordering::Relaxed));
        let orderly = |waited: Result<(), StoreError>| {
            let error = waited.unwrap_err();
            error.kind() == crate::ErrorKind::Ended
                && matches!(error, StoreError::StoreClosed { cause: Cause::Terminate })
        };
        let Poll::Ready(woken) = Pin::new(&mut pending).poll(&mut context) else {
            panic!("a pending wait was not woken by the stop");
        };
        assert!(orderly(woken));
        let Poll::Ready(first) = Pin::new(&mut unpolled).poll(&mut context) else {
            panic!("a wait registered before the stop missed it");
        };
        assert!(orderly(first));
        let (done, waited) = std::sync::mpsc::sync_channel(1);
        #[expect(
            clippy::disallowed_methods,
            reason = "the waiter is not joined, so a wait the stop does not end fails at the \
                  bounded receive instead of hanging the test"
        )]
        let _ = std::thread::spawn(move || done.send(blocking.wait()).unwrap());
        assert!(orderly(waited.recv_timeout(Duration::from_secs(10)).unwrap()));
        assert!(orderly(progress.changed().map(drop)));

        assert!(
            stopping(progress.end(End::Stopping(Cause::Interrupt)), Cause::Terminate),
            "the first cause stays"
        );
        assert!(
            stopping(progress.end(End::Failed(failed("fallout"))), Cause::Terminate),
            "another worker's failure during a stop is the stop's fallout"
        );
        let closing = fail(&progress, failure());
        assert!(
            holds(&progress.ended().unwrap(), &closing),
            "the store's own failure during a stop is its end"
        );
        assert!(own(progress.changed().map(drop), &closing));
        let crossed = |end: End| matches!(end, End::Crossed { set: 7, block: 2 });
        let crossing = || End::Crossed { set: 7, block: 2 };
        let progress = Progress::start();
        let pending = progress.changed().unwrap();
        assert!(crossed(progress.end(crossing())));
        let waited = pending.wait().unwrap_err();
        assert_eq!(waited.kind(), crate::ErrorKind::Ended);
        assert!(
            matches!(waited, StoreError::AuthoritySetExpired { block: 2, set: 7 }),
            "{waited:?}"
        );
        for later in [
            End::Stopping(Cause::Interrupt),
            End::Crossed { set: 8, block: 3 },
            End::Failed(Arc::new(std::io::Error::other("fallout"))),
        ] {
            assert!(crossed(progress.end(later)), "the crossing stays");
        }
        let closing = fail(&progress, failure());
        assert!(holds(&progress.ended().unwrap(), &closing));
        assert!(own(progress.changed().map(drop), &closing));

        for first in
            [End::Stopping(Cause::Terminate), End::Failed(Arc::new(std::io::Error::other("first")))]
        {
            let progress = Progress::start();
            let _ = progress.end(first);
            assert!(!crossed(progress.end(crossing())));
        }
    }
}
