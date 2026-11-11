//! Statement cancellation and serving permits.

use core::sync::atomic::{AtomicBool, Ordering};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use std::sync::Arc;
use tokio::sync::{AcquireError, Notify, OwnedSemaphorePermit, Semaphore};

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
        if let Some((process, connection)) = &self.serving
            && (process.is_closed() || connection.is_closed())
        {
            return Err(closed(None));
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
        let connection = self
            .wait(Arc::clone(connection).acquire_owned())
            .await?
            .map_err(|error| closed(Some(error)))?;
        let process = self
            .wait(Arc::clone(process).acquire_owned())
            .await?
            .map_err(|error| closed(Some(error)))?;
        Ok(Some(StatementPermit { _connection: connection, _process: process }))
    }
}

fn failure(status: tonic::Status) -> DataFusionError {
    DataFusionError::External(Box::new(status))
}

fn closed(source: Option<AcquireError>) -> DataFusionError {
    let mut status = tonic::Status::unavailable("SQL serving capacity closed");
    if let Some(source) = source {
        let _ = status.set_source(Arc::new(source));
    }
    failure(status)
}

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
        #[expect(
            clippy::disallowed_methods,
            reason = "the planning thread reports a panic of the operation to the awaiting statement instead of dying"
        )]
        let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            planned(&running, operation)
        }));
        drop(memory);
        drop(permit);
        drop(work);
        // reason: the receiver is gone when the statement was cancelled, and nobody awaits the result.
        sent.send(result).unwrap_or(());
    });
    match worker {
        Some(worker) => (worker.dispatch)(job),
        None => {
            drop(tokio::task::spawn_blocking(job));
        }
    }
    let Ok(result) = control.wait(received).await? else {
        return Err(DataFusionError::Execution(String::from(
            "SQL planning worker ended without a result",
        )));
    };
    cancellation.armed = false;
    match result {
        Ok(result) => result,
        #[expect(
            clippy::disallowed_methods,
            reason = "the panic of the operation continues on the statement that awaited it"
        )]
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

fn planned<T>(control: &StatementControl, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    PLANNING.sync_scope((), || {
        control.check()?;
        let value = operation()?;
        control.check()?;
        Ok(value)
    })
}

#[cfg(test)]
mod tests;
