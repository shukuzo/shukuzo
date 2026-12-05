//! Log capture in a test process.
//!
//! A test that reads what code logs gives its own thread a subscriber for a while. `tracing`
//! decides once per callsite whether any subscriber wants it: while one subscriber is alive, by
//! the subscriber of the thread that reaches the callsite first (`tracing-core` 0.1.36,
//! `callsite.rs:545-566`), and once two are alive by all of them (`callsite.rs:490-507`). A thread
//! without a subscriber that reaches a callsite first, while the test's subscriber is the only one
//! alive, records that nobody wants it, and the test's event is lost. [`levels::levels`] installs
//! the process's own subscriber, which stays alive, so the test's is never alone: every capture
//! goes through [`register`] or [`scope`]. A thread that registered nothing delivers its events to
//! the process's subscriber, which keeps none.

use tracing::Dispatch;
use tracing::dispatcher::DefaultGuard;

/// Makes `dispatch` the subscriber of this thread until the guard drops.
pub fn register(dispatch: &Dispatch) -> DefaultGuard {
    crate::levels::levels();
    tracing::dispatcher::set_default(dispatch)
}

/// Runs `run` with `subscriber` as the subscriber of this thread.
pub fn scope<R>(
    subscriber: impl tracing::Subscriber + Send + Sync + 'static,
    run: impl FnOnce() -> R,
) -> R {
    crate::levels::levels();
    tracing::subscriber::with_default(subscriber, run)
}
