//! Work on Tokio's blocking pool.

use tokio::task::{self, JoinError};

/// Runs `work` on Tokio's blocking pool.
///
/// As `DataFusion`'s `SpawnedTask::join_unwind` does for SQL, a panic resumes unwinding in the
/// caller, and only runtime shutdown returns the native error. Dropping the returned future
/// leaves `work` running to its end, so a caller states that stall.
pub async fn run<T: Send + 'static, W: FnOnce() -> T + Send + 'static>(
    work: W,
) -> Result<T, JoinError> {
    unwound(task::spawn_blocking(work).await)
}

#[expect(
    clippy::disallowed_methods,
    reason = "a panic of a blocking task is the caller's panic, as a join of a thread would make it"
)]
pub(crate) fn unwound<T>(joined: Result<T, JoinError>) -> Result<T, JoinError> {
    joined.map_err(|error| match error.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(cancelled) => cancelled,
    })
}
