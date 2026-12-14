//! Closing of the store's snapshots and file ranges at the end of a service or an import.

use core::{error, fmt};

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
pub(crate) fn guard<F: FnOnce(ClosingError)>(fail: F) -> sp_core::defer::DeferGuard<impl FnOnce()> {
    sp_core::defer::DeferGuard::new(move || fail(ClosingError))
}
