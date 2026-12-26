//! How the service command ends: at a stop signal, or at the failure of an essential task.
//!
//! The end carries that failure's cause. The task wait, the voter acknowledgement and the
//! runtime's blocking join share the `SHUTDOWN` deadline from the stop; a second signal skips the
//! remaining task wait and join. Only work holding the store outlasts it: the stop names the tasks
//! that may hold it and waits for the database's close.

use core::ops::RangeInclusive;
use core::time::Duration;
use std::io::{Error, ErrorKind};
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::time::Instant;

use futures::FutureExt as _;
use futures::future::FusedFuture as _;
use sc_service::{TaskManager, TaskRegistry};
use shukuzo_store::{Cause, End};

use crate::cli::logging::event;

/// The shell's interrupted exit status, also used when a second signal ends service shutdown.
pub const INTERRUPTED: u8 = 130;

/// How long a stopping node waits for its tasks, as sc-cli's `Runner` waits (`runner.rs:98-102`).
pub const SHUTDOWN: Duration = Duration::from_secs(60);
/// How long a stopping node's tasks may take to end before it names those it waits for.
const GRACE: Duration = Duration::from_secs(1);
/// How often a stopping node looks for its tasks' end.
const POLL: Duration = Duration::from_millis(100);
const _: () = assert!(
    POLL.as_millis() < GRACE.as_millis() && GRACE.as_secs() < SHUTDOWN.as_secs(),
    "the stop poll interval is shorter than the grace window, which is shorter than the shutdown limit",
);

/// The two native signal pipes, read directly before choosing the status and watched by Tokio
/// while waiting. Reading them needs no runtime-driver dispatch of pending notifications.
pub struct Signals {
    interrupt: Signal,
    terminate: Signal,
}

/// One registration owns the pipe's write end. The read end remains readable directly after
/// runtime shutdown and provides Tokio readiness while the runtime is running.
#[clippy::has_significant_drop]
struct Signal {
    pipe: tokio::net::UnixStream,
    registration: signal_hook::SigId,
}

impl Signal {
    fn capture(number: i32) -> std::io::Result<Self> {
        let (pipe, write) = UnixStream::pair()?;
        pipe.set_nonblocking(true)?;
        let pipe = tokio::net::UnixStream::from_std(pipe)?;
        let registration = signal_hook::low_level::pipe::register(number, write)?;
        Ok(Self { pipe, registration })
    }

    /// One handler write is one delivered signal; the registration owns the writer until drop.
    fn read(&self) -> std::io::Result<()> {
        match rustix::io::read(&self.pipe, &mut [0]).map_err(Error::from)? {
            0 => Err(Error::new(ErrorKind::UnexpectedEof, "stop signal pipe closed")),
            _ => Ok(()),
        }
    }

    fn pending(&self) -> std::io::Result<bool> {
        match self.read() {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn next(&self) -> std::io::Result<()> {
        if self.pending()? {
            return Ok(());
        }
        self.pipe.async_io(tokio::io::Interest::READABLE, || self.read()).await
    }
}

impl Drop for Signal {
    fn drop(&mut self) {
        let _ = signal_hook::low_level::unregister(self.registration);
    }
}

impl Signals {
    /// Captures both signals for the process, as sc-cli's `Signals` does.
    pub fn capture() -> std::io::Result<Self> {
        Ok(Self {
            interrupt: Signal::capture(signal_hook::consts::SIGINT)?,
            terminate: Signal::capture(signal_hook::consts::SIGTERM)?,
        })
    }

    /// The next delivered signal; either may win when both are pending together.
    pub async fn next(&self) -> std::io::Result<Cause> {
        tokio::select! {
            biased;
            signal = self.interrupt.next() => signal.map(|()| Cause::Interrupt),
            signal = self.terminate.next() => signal.map(|()| Cause::Terminate),
        }
    }

    /// The next delivered SIGINT.
    pub async fn interrupted(&self) -> std::io::Result<()> {
        self.interrupt.next().await
    }

    /// A further delivered signal, checked by a direct nonblocking read before the exit decision.
    pub fn pending(&self) -> std::io::Result<bool> {
        Ok(self.interrupt.pending()? || self.terminate.pending()?)
    }
}

/// Whether the wait itself ended on a stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// The wait completed without a stop.
    Completed,
    /// The wait ended because a stop was requested.
    Interrupted,
}

/// Decide the service's exit status from the completed wait and every delivered stop signal.
pub fn status(wait: Wait, signals: &Signals) -> std::io::Result<ExitCode> {
    Ok(if wait == Wait::Interrupted || signals.pending()? {
        ExitCode::from(INTERRUPTED)
    } else {
        ExitCode::SUCCESS
    })
}

/// How a running node ended: the store's end, which every wait on the store returns too.
pub enum Ended {
    /// A stop signal.
    Signal(Cause),
    /// A task the node cannot run without failed: one of Shukuzo's with its error, or one of the
    /// SDK's, whose task manager states no cause.
    Failed(std::sync::Arc<dyn core::error::Error + Send + Sync>),
    /// Import reached the configured hard fork at `block`, which declares set `set`: an orderly
    /// end, from which the next start crosses it and continues under that set.
    Crossed {
        /// The set the fork declares.
        set: u64,
        /// The fork's block number.
        block: u32,
    },
}

/// Runs `task_manager` until `store`'s progress ends (`Store::end`).
///
/// The end comes at the failure of a task the node cannot run without, at the failure of one of
/// the SDK's essential tasks, at the store's crossing of a configured hard fork or at a signal,
/// each of which this records as the store's end before any task is cancelled. Returns the end
/// in effect, the value every wait on the store returns.
pub async fn until(
    task_manager: &mut TaskManager,
    store: &shukuzo_store::Store,
    signals: &Signals,
) -> Ended {
    let end = tokio::select! {
        biased;
        end = first_end(store) => end,
        // reason: the manager's future ends without an error only when its exit signal fires,
        // which only dropping the manager does (`task_manager/mod.rs:316-317,386-406`), and
        // `until` holds it borrowed.
        Err(error) = task_manager.future() => store.end(End::Failed(std::sync::Arc::new(error))),
        signal = signals.next() => store.end(match signal {
            Ok(cause) => End::Stopping(cause),
            Err(error) => End::Failed(std::sync::Arc::new(error)),
        }),
    };
    match end {
        End::Stopping(cause) => Ended::Signal(cause),
        End::Failed(error) => Ended::Failed(error),
        End::Crossed { set, block } => Ended::Crossed { set, block },
    }
}

/// The end of `store`'s progress, once one is set.
async fn first_end(store: &shukuzo_store::Store) -> End {
    // Bound: each pass awaits a store change and stops once `store.ended()` is set or the caller cancels the future.
    loop {
        // reason: registered before the end is read, so an end between them wakes it.
        let changed = store.changed();
        if let Some(end) = store.ended() {
            return end;
        }
        if let Ok(changed) = changed {
            // reason: a commit or the end wakes it; the end is read at the next pass.
            changed.await.unwrap_or(());
        }
    }
}

/// Waits until `deadline` for the voter to stop, then the task manager's remaining tasks.
///
/// Tasks still running after `GRACE` are named, with closing's range when closing is among them.
/// `shutdown` drops the voter before cancelling the network; its running registry is kept in
/// `tasks`.
pub(crate) async fn wait<Shutdown: Future<Output = std::io::Result<TaskRegistry>>>(
    shutdown: Shutdown,
    closing: Option<RangeInclusive<u32>>,
    deadline: tokio::time::Instant,
    tasks: &mut Option<TaskRegistry>,
) -> std::io::Result<Vec<&'static str>> {
    tokio::pin!(shutdown);
    if let Ok(result) = tokio::time::timeout_at(
        deadline.min(tokio::time::Instant::now() + GRACE),
        ended(shutdown.as_mut(), tasks),
    )
    .await
    {
        return result.map(|()| Vec::new());
    }
    let current = running_now(tasks.as_ref());
    let closing = closing.filter(|_| current.contains(&"closing"));
    event::Ending::Waiting {
        tasks: &(current.join(", ")),
        closing: closing.as_ref().map(|range| (*range.start(), *range.end())),
        seconds: deadline.saturating_duration_since(tokio::time::Instant::now()).as_secs(),
    }
    .emit();
    match tokio::time::timeout_at(deadline, ended(shutdown.as_mut(), tasks)).await {
        Ok(result) => result.map(|()| Vec::new()),
        Err(_) => Ok(running_now(tasks.as_ref())),
    }
}

/// Waits for `shutdown` to hand over the registry, keeps it in `tasks`, then waits for its tasks
/// to end.
async fn ended<Shutdown: Future<Output = std::io::Result<TaskRegistry>>>(
    shutdown: core::pin::Pin<&mut Shutdown>,
    tasks: &mut Option<TaskRegistry>,
) -> std::io::Result<()> {
    if tasks.is_none() {
        *tasks = Some(shutdown.await?);
    }
    // Bound: each pass sleeps `POLL` and stops once no task remains running or `wait`'s `timeout_at(deadline)` cancels the future.
    while tasks.as_ref().is_some_and(|registry| !registry.running_tasks().is_empty()) {
        tokio::time::sleep(POLL).await;
    }
    Ok(())
}

/// How a running node's stop ended.
pub struct Stopped {
    pub status: ExitCode,
    /// The store's consistent head as its database closed, after its last commit.
    pub head: Option<u32>,
    /// The tasks still running at the bound.
    pub running: Vec<&'static str>,
}

/// A running node's stop after its first signal.
///
/// The task wait and the voter acknowledgement share `deadline`; a second signal skips the rest of the task wait but still waits, within
/// `deadline`, for the voter acknowledgement, so network teardown cannot race its poll. Then
/// `teardown` takes this stop's last owner of `store`. A failure of any step is returned after
/// that teardown, so it waits for the database close as a stop does; first among them the store's
/// own failure during the stop, a close in flight, which is the store's end. The status is
/// decided after teardown, so a signal delivered during it is read.
pub fn stop<Shutdown: Future<Output = std::io::Result<TaskRegistry>>>(
    runtime: tokio::runtime::Runtime,
    signals: &Signals,
    shutdown: Shutdown,
    store: std::sync::Arc<shukuzo_store::Store>,
    deadline: Instant,
) -> std::io::Result<Stopped> {
    let mut tasks = None;
    let until = tokio::time::Instant::from_std(deadline);
    let (closing, unclosed) = match store.unclosed() {
        Ok(closing) => (closing, Ok(())),
        Err(error) => (None, Err(Error::other(error))),
    };
    let shutdown = shutdown.fuse();
    let waited = runtime.block_on(async {
        tokio::pin!(shutdown);
        tokio::select! {
            biased;
            signal = signals.next() => {
                let _ = signal?;
            }
            running = wait(shutdown.as_mut(), closing, until, &mut tasks) => {
                return Ok::<_, Error>((Wait::Completed, running?));
            }
        }
        if shutdown.is_terminated() {
            return Ok((Wait::Interrupted, Vec::new()));
        }
        match tokio::time::timeout_at(until, shutdown.as_mut()).await {
            Ok(registry) => {
                let registry = registry?;
                let _ = tasks.get_or_insert(registry);
                Ok((Wait::Interrupted, Vec::new()))
            }
            Err(_) => Ok((Wait::Interrupted, vec![crate::service::consensus::GRANDPA_VOTER])),
        }
    });
    let closed = store.closed();
    let torn = teardown(
        runtime,
        Held { closed: Some(closed.clone()), store: Some(store) },
        || running_now(tasks.as_ref()),
        signals,
        deadline,
        match &waited {
            Ok((wait, _)) => *wait,
            Err(_) => Wait::Completed,
        },
    );
    if let Some(End::Failed(error)) = closed.end() {
        return Err(Error::other(error));
    }
    let torn = torn?;
    unclosed?;
    let (_, running) = waited?;
    // reason: teardown returns only once the database it was given has closed.
    let head = closed.head().expect("a closed database's head");
    Ok(Stopped {
        status: status(torn, signals)?,
        head: head.map_err(Error::other)?.map(|(number, _)| number),
        running,
    })
}

/// The store a stop releases, and the handle that observes its database close.
pub struct Held {
    /// Observes the database close; none when there is no store to wait for.
    pub closed: Option<shukuzo_store::Closed>,
    /// The store, dropped by the stop; none when its owner already dropped it.
    pub store: Option<std::sync::Arc<shukuzo_store::Store>>,
}

/// The service command's end at a failed start or at the failure of an essential task.
///
/// The failure is `error`, recorded as `store`'s end before any task is cancelled, or the end
/// already in effect, as the command's Failed line at once, so the cause precedes the
/// teardown, which may wait minutes for the database close; then the bounded teardown of the
/// start's `closed` store or the running `tasks` and `store`, with status 1.
pub fn failed(
    runtime: tokio::runtime::Runtime,
    error: std::sync::Arc<dyn core::error::Error + Send + Sync>,
    tasks: Option<TaskManager>,
    held: Held,
    signals: &Signals,
    deadline: Instant,
) -> std::io::Result<ExitCode> {
    let error = match held
        .store
        .as_ref()
        .map(|store| store.end(End::Failed(std::sync::Arc::clone(&error))))
    {
        Some(End::Failed(first)) => first,
        Some(End::Stopping(_) | End::Crossed { set: _, block: _ }) | None => error,
    };
    event::Ending::Failed { error: &shukuzo_core::error::report(&*error), status: 1 }.emit();
    let tasks = tasks.map(TaskManager::into_task_registry);
    let _ = teardown(
        runtime,
        held,
        || match &tasks {
            Some(tasks) => names(tasks),
            None => Vec::new(),
        },
        signals,
        deadline,
        Wait::Completed,
    )?;
    Ok(ExitCode::FAILURE)
}

/// Ends `runtime` and waits for the store's database close.
///
/// Both are observed from this thread while another drops `store` and joins the runtime. The join takes what remains until
/// `deadline`, and a second signal ends the wait for it; blocking work still running then is left
/// to the process exit, as sc-cli's `Runner` leaves it (`runner.rs:99-101`). Work holding the store
/// has no bound: redb closes only once its last owner drops, which makes acknowledged commits
/// durable and spares the next open a repair, and that close may itself take as long as its last
/// flush. Past `deadline` this names the tasks still running, from `holders`, as what may hold the
/// store, and keeps waiting only for the close. Returns whether a second signal has been
/// delivered, reading signals throughout, `wait` saying whether one was before; a failed read is
/// returned after the close.
fn teardown<Holders: FnOnce() -> Vec<&'static str>>(
    runtime: tokio::runtime::Runtime,
    held: Held,
    holders: Holders,
    signals: &Signals,
    deadline: Instant,
    wait: Wait,
) -> std::io::Result<Wait> {
    let Held { closed, store } = held;
    let mut interrupted = wait == Wait::Interrupted;
    let join = if interrupted { Duration::ZERO } else { deadline.saturating_duration_since(now()) };
    let (ended, joining) = std::sync::mpsc::sync_channel(1);
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns its threads: the store's last drop and the runtime's join run \
                  beside the stop, which keeps reading signals and the close"
    )]
    let _ = std::thread::Builder::new().name("shukuzo-stop".into()).spawn(move || {
        drop(store);
        runtime.shutdown_timeout(join);
        // reason: a stop that a second signal or its deadline ended no longer receives.
        ended.send(()).unwrap_or(());
    })?;
    let mut unread = None;
    let mut joined = false;
    let mut holders = Some(holders);
    // Bound: each pass waits up to `POLL` and stops once the database has closed and the runtime join has ended, `deadline` has passed, or a second signal arrived.
    loop {
        // reason: a failed signal read is returned once the database has closed.
        match signals.pending() {
            Ok(pending) => interrupted |= pending,
            Err(error) => {
                let _ = unread.get_or_insert(error);
            }
        }
        let open = closed.as_ref().is_some_and(|closed| !closed.wait(Duration::ZERO));
        let past = now() >= deadline;
        let finished = joined || interrupted || past;
        if !open && finished {
            break;
        }
        if open
            && past
            && let Some(holders) = holders.take()
        {
            event::Ending::Held { holders: &holders().join(", ") }.emit();
        }
        match &closed {
            Some(closed) if joined => {
                let _ = closed.wait(POLL);
            }
            _ => {
                joined = !matches!(
                    joining.recv_timeout(POLL),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                );
            }
        }
    }
    match unread {
        Some(error) => Err(error),
        None if interrupted || signals.pending()? => Ok(Wait::Interrupted),
        None => Ok(Wait::Completed),
    }
}

/// The tasks running now, or the voter, which keeps the registry until it acknowledges a stop.
fn running_now(tasks: Option<&TaskRegistry>) -> Vec<&'static str> {
    match tasks {
        Some(tasks) => names(tasks),
        None => vec![crate::service::consensus::GRANDPA_VOTER],
    }
}

/// The wall clock a stop's deadline was set on.
#[expect(
    clippy::disallowed_methods,
    reason = "the stop owns its bound's clock: the deadline the binary set at the signal"
)]
fn now() -> Instant {
    Instant::now()
}

/// The running tasks' names, sorted.
fn names(tasks: &TaskRegistry) -> Vec<&'static str> {
    let mut names: Vec<_> = tasks.running_tasks().keys().map(|task| task.name).collect();
    names.sort_unstable();
    names
}

#[cfg(test)]
pub(crate) mod tests;
