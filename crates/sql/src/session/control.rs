//! Statement cancellation and the statement's panic boundary.

use arrow::array::RecordBatch;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::Poll;
use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use datafusion::common::{DataFusionError, Result};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt as _};
use std::sync::Arc;

/// One statement's cancellation.
#[derive(Default)]
pub struct StatementControl {
    #[expect(
        clippy::disallowed_types,
        reason = "any thread cancels while the statement's tasks poll"
    )]
    cancelled: AtomicBool,
}

impl core::fmt::Debug for StatementControl {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StatementControl").field("cancelled", &self.cancelled).finish()
    }
}

impl StatementControl {
    /// Signals cancellation to the statement's planning and readers.
    pub fn cancel(&self) {
        // reason: the cancelling thread's earlier writes are visible to the statement that sees the flag.
        self.cancelled.store(true, Ordering::Release);
    }

    pub(crate) fn check(&self) -> Result<()> {
        // reason: pairs with the release in `cancel`.
        if self.cancelled.load(Ordering::Acquire) {
            return Err(DataFusionError::External(Box::new(tonic::Status::cancelled(
                "SQL statement cancelled",
            ))));
        }
        Ok(())
    }
}

/// Cancels its statement when dropped: the result stream holds it, so a reader that drops the
/// stream stops the statement's tasks.
#[clippy::has_significant_drop]
pub(crate) struct Cancellation(Arc<StatementControl>);

impl Cancellation {
    pub(crate) const fn new(control: Arc<StatementControl>) -> Self {
        Self(control)
    }
}

impl Drop for Cancellation {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// A panic's payload, and the output `DataFusion`'s tracer erases from each task.
#[expect(
    clippy::disallowed_types,
    reason = "a panic's payload and DataFusion's traced task output are `dyn Any`"
)]
type Erased = Box<dyn core::any::Any + Send>;

/// Runs `work`, a statement's planning or one poll of its results, so that a panic in it ends the
/// statement with an error and not the node. The SDK's panic hook exits the process unless the
/// panicking thread holds an unwind guard (`sp-panic-handler` `lib.rs:152-188`).
#[expect(
    clippy::disallowed_methods,
    reason = "a statement is one request: a panic in its planning or execution ends that statement with an error, not the node"
)]
pub(crate) fn contained<T>(work: impl FnOnce() -> T) -> Result<T> {
    let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
    std::panic::catch_unwind(core::panic::AssertUnwindSafe(work)).map_err(panicked)
}

/// The statement's error for a panic's `payload`, naming its message when it has one.
fn panicked(payload: Erased) -> DataFusionError {
    let message = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => {
            String::from(payload.downcast_ref::<&str>().copied().unwrap_or("a non-text payload"))
        }
    };
    DataFusionError::Execution(format!("the statement panicked: {message}"))
}

/// `rows` with each poll `contained`. A panic drops `rows` and ends the stream after its error.
pub(crate) fn contained_stream(
    rows: impl Stream<Item = Result<RecordBatch>> + Send + 'static,
) -> impl Stream<Item = Result<RecordBatch>> + Send + 'static {
    let mut rows = Some(Box::pin(rows));
    futures::stream::poll_fn(move |context| {
        let Some(polled) = &mut rows else { return Poll::Ready(None) };
        match contained(|| polled.poll_next_unpin(context)) {
            Ok(next) => next,
            Err(error) => {
                rows = None;
                Poll::Ready(Some(Err(error)))
            }
        }
    })
}

/// `work` with each poll `contained`, as a statement's planning runs on the serving thread. A
/// panic drops `work` and answers its error.
pub(crate) async fn contained_future<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    let mut work = core::pin::pin!(work);
    futures::future::poll_fn(|context| match contained(|| work.as_mut().poll(context)) {
        Ok(polled) => polled,
        Err(error) => Poll::Ready(Err(error)),
    })
    .await
}

/// Holds the unwind guard over each poll of a task `DataFusion` spawns. Tokio keeps the task's
/// panic in its join handle, and `DataFusion` raises it again in the statement awaiting the task,
/// inside `contained`.
struct Unwinding;

impl JoinSetTracer for Unwinding {
    fn trace_future(&self, mut fut: BoxFuture<'static, Erased>) -> BoxFuture<'static, Erased> {
        Box::pin(futures::future::poll_fn(move |context| {
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            fut.as_mut().poll(context)
        }))
    }

    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Erased + Send>,
    ) -> Box<dyn FnOnce() -> Erased + Send> {
        Box::new(move || {
            let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
            f()
        })
    }
}

/// Installs the SDK's panic hook, naming `version` in its report, and the `Unwinding` tracer.
///
/// The hook ends the process on a panic; the tracer lets a panic in a task `DataFusion` spawns
/// unwind into the statement awaiting it, which `contained` ends.
pub fn install_panic_handler(version: &str) {
    sp_panic_handler::set("", version);
    // reason: the tracer is set only here, so an earlier call already set this one.
    set_join_set_tracer(&Unwinding).unwrap_or(());
}

#[cfg(test)]
mod tests;
