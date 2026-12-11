//! Statement cancellation, serving permits and the statement's panic boundary.

use arrow::array::RecordBatch;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::Poll;
use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt as _};
use std::sync::Arc;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

/// An owned permit of `semaphore`, waited for; no path closes a SQL serving semaphore.
pub(crate) async fn owned_permit(semaphore: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    Arc::clone(semaphore).acquire_owned().await.expect("no path closes a SQL serving semaphore")
}

/// One statement's cancellation and serving limits.
pub struct StatementControl {
    serving: Option<(Arc<Semaphore>, Arc<Semaphore>)>,
    #[expect(
        clippy::disallowed_types,
        reason = "any thread cancels while the statement's tasks poll"
    )]
    cancelled: AtomicBool,
    changed: Notify,
}

impl core::fmt::Debug for StatementControl {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StatementControl")
            .field("cancelled", &self.cancelled)
            .finish_non_exhaustive()
    }
}

tokio::task_local! {
    static PLANNING: ();
}

/// The process and connection slots shared by a statement's stream and its running tasks.
pub(crate) struct StatementPermit {
    _connection: OwnedSemaphorePermit,
    _process: OwnedSemaphorePermit,
}

impl StatementControl {
    /// Captures the process and connection semaphores, in that order.
    /// `None` authority is for an embedded reader without serving limits.
    #[expect(clippy::disallowed_types, reason = "the flag that the `cancelled` field declares")]
    pub fn new(serving: Option<(Arc<Semaphore>, Arc<Semaphore>)>) -> Arc<Self> {
        Arc::new(Self { serving, cancelled: AtomicBool::new(false), changed: Notify::new() })
    }

    /// Signals cancellation. Running tasks release their permits when they finish.
    pub fn cancel(&self) {
        // reason: the cancelling thread's earlier writes are visible to the statement that sees the flag.
        self.cancelled.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub(crate) fn check(&self) -> Result<()> {
        // reason: pairs with the release in `cancel`.
        if self.cancelled.load(Ordering::Acquire) {
            return Err(failure(tonic::Status::cancelled("SQL statement cancelled")));
        }
        Ok(())
    }

    async fn stopped(&self) -> DataFusionError {
        let notified = self.changed.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        if let Err(error) = self.check() {
            return error;
        }
        notified.await;
        failure(tonic::Status::cancelled("SQL statement cancelled"))
    }

    pub(crate) async fn wait<T>(&self, future: impl Future<Output = T>) -> Result<T> {
        self.check()?;
        futures::pin_mut!(future);
        let stopped = self.stopped();
        futures::pin_mut!(stopped);
        match futures::future::select(future, stopped).await {
            futures::future::Either::Left((result, _)) => {
                self.check()?;
                Ok(result)
            }
            futures::future::Either::Right((error, _)) => Err(error),
        }
    }

    pub(crate) async fn acquire(&self) -> Result<Option<StatementPermit>> {
        self.check()?;
        let Some((process, connection)) = &self.serving else { return Ok(None) };
        let connection = self.wait(owned_permit(connection)).await?;
        let process = self.wait(owned_permit(process)).await?;
        Ok(Some(StatementPermit { _connection: connection, _process: process }))
    }
}

fn failure(status: tonic::Status) -> DataFusionError {
    DataFusionError::External(Box::new(status))
}

/// Each planning worker's stack. At P workers a process reserves 8 P MiB of stack address space.
pub const PLANNING_STACK_BYTES: usize = 8 << 20;

/// A process-owned planning dispatcher. Its threads and queue belong to the supplied executor.
#[derive(Clone)]
pub struct PlanningWorker {
    dispatch: Arc<dyn Fn(PlanningJob) + Send + Sync>,
}

impl core::fmt::Debug for PlanningWorker {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("PlanningWorker").finish_non_exhaustive()
    }
}

/// One planning job, which retains its statement's reservation and serving permits.
pub type PlanningJob = Box<dyn FnOnce() + Send>;

impl PlanningWorker {
    /// Receives jobs on a bounded process pool with an explicitly configured planning stack.
    pub fn new<D: Fn(PlanningJob) + Send + Sync + 'static>(dispatch: D) -> Self {
        Self { dispatch: Arc::new(dispatch) }
    }
}

pub(crate) fn on_worker() -> bool {
    PLANNING.try_with(|_scope| ()).is_ok()
}

#[clippy::has_significant_drop]
pub(crate) struct Cancellation {
    control: Arc<StatementControl>,
    armed: bool,
}

impl Cancellation {
    pub(crate) fn new(control: Arc<StatementControl>) -> Self {
        Self { control, armed: true }
    }
}

impl Drop for Cancellation {
    fn drop(&mut self) {
        if self.armed {
            self.control.cancel();
        }
    }
}

pub(crate) async fn run<T: Send + 'static>(
    worker: Option<Arc<PlanningWorker>>,
    control: Arc<StatementControl>,
    work: Vec<Arc<OwnedSemaphorePermit>>,
    memory: MemoryReservation,
    operation: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let mut cancellation = Cancellation::new(Arc::clone(&control));
    let permit = if work.is_empty() {
        control.acquire().await?
    } else {
        control.check()?;
        None
    };
    let running = Arc::clone(&control);
    let (sent, received) = tokio::sync::oneshot::channel();
    let job = Box::new(move || {
        let result = contained(|| planned(&running, operation)).and_then(|planned| planned);
        drop(memory);
        drop(permit);
        drop(work);
        // reason: the receiver is gone when the statement was cancelled, and nobody awaits the result.
        sent.send(result).unwrap_or(());
    });
    match worker {
        Some(worker) => (worker.dispatch)(job),
        None => spawn_blocking(job),
    }
    let Ok(result) = control.wait(received).await? else {
        return Err(DataFusionError::Execution(String::from(
            "SQL planning worker ended without a result",
        )));
    };
    cancellation.armed = false;
    result
}

fn planned<T>(control: &StatementControl, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    PLANNING.sync_scope((), || {
        control.check()?;
        let value = operation()?;
        control.check()?;
        Ok(value)
    })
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
fn contained<T>(work: impl FnOnce() -> T) -> Result<T> {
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

/// The crate's one use of Tokio's spawn API, holding the guard `Unwinding` holds over the tasks
/// `DataFusion` spawns.
pub(crate) fn spawn_blocking(job: impl FnOnce() + Send + 'static) {
    drop(tokio::task::spawn_blocking(move || {
        let _unwind_guard = sp_panic_handler::AbortGuard::force_unwind();
        job();
    }));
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
