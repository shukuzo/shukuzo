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

#[cfg(test)]
mod tests {
    use super::*;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tracing_subscriber::layer::SubscriberExt as _;

    struct Counted(Arc<AtomicUsize>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Counted {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            let _ = self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn event() {
        tracing::info!("probe");
    }

    #[test]
    fn an_event_is_captured_when_another_thread_reaches_its_callsite_first() {
        shukuzo_test_utils::process::alone(|| {
            let seen = Arc::new(AtomicUsize::new(0));
            scope(tracing_subscriber::registry().with(Counted(Arc::clone(&seen))), || {
                std::thread::scope(|threads| threads.spawn(event).join().unwrap());
                event();
            });
            assert_eq!(seen.load(Ordering::Relaxed), 1);
        });
    }
}
