//! Closing of the store's snapshots and file ranges at the end of a service or an import.

use core::{error, fmt};
use std::sync::Arc;

/// The closing worker stopped without a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClosingError;

impl fmt::Display for ClosingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("closing worker stopped without a result")
    }
}

impl error::Error for ClosingError {}

// reason: the service's queued guard must not keep its store alive after the task manager drops.
pub(crate) fn guard(fail: impl FnOnce(ClosingError)) -> sp_core::defer::DeferGuard<impl FnOnce()> {
    sp_core::defer::DeferGuard::new(move || fail(ClosingError))
}

/// Closes every snapshot and file range awaiting closing, pruning after each, as
/// `Store::close_all` does, and reports each closing as its `Closed` line, so the service and the
/// archive import report their closings alike.
pub(crate) fn close_all(
    store: &Arc<shukuzo_store::Store>,
) -> Result<(), shukuzo_store::StoreError> {
    store.close_each(started, |started, blocks| {
        #[expect(
            clippy::disallowed_methods,
            reason = "the node's clock times each closing for its Closed line"
        )]
        let elapsed = started.elapsed();
        let ms = u64::try_from(elapsed.as_millis())
            .expect("a closing time fits in 64 bits of milliseconds");
        crate::cli::logging::event::Network::Closed {
            from: *blocks.start(),
            to: *blocks.end(),
            ms,
        }
        .emit();
    })
}

/// The start of one closing, which its `Closed` line times.
#[expect(
    clippy::disallowed_methods,
    reason = "the node's clock times each closing for its Closed line"
)]
fn started() -> std::time::Instant {
    std::time::Instant::now()
}
