//! Waits on an observable condition, bounded by a deadline, which is a resource bound: a
//! condition that never holds fails the test, naming what it waited for.

use core::time::Duration;
use std::io::{BufRead as _, Read as _, Write as _};
use std::process::{Child, Command, ExitStatus};
use std::sync::mpsc::{self, RecvTimeoutError};

use crate::process::{INTERVAL, PROGRESS};

/// The existing bound for each server-announcement line.
pub const START: Duration = Duration::from_secs(120);

/// The existing bound for a node process to exit after its stop signal.
pub const STOP: Duration = Duration::from_secs(60);

/// The existing bound for a socket response or released descriptors.
pub const ANSWER: Duration = Duration::from_secs(10);

const _: () = assert!(ANSWER.as_secs() < STOP.as_secs() && STOP.as_secs() < START.as_secs());

pub struct Deadline {
    started: std::time::Instant,
    limit: Duration,
}

impl Deadline {
    pub fn new(limit: Duration) -> Self {
        #[expect(clippy::disallowed_methods, reason = "this helper owns the wait's clock")]
        let started = std::time::Instant::now();
        Self { started, limit }
    }

    pub fn remaining(&self) -> Duration {
        self.limit.saturating_sub(self.elapsed())
    }

    #[expect(clippy::disallowed_methods, reason = "this helper owns the wait's clock")]
    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    pub fn read<D: Fn() -> String>(
        &self,
        what: &str,
        stream: &mut std::net::TcpStream,
        bytes: &mut [u8],
        describe: D,
    ) -> std::io::Result<usize> {
        let remaining = self.remaining();
        assert!(
            !remaining.is_zero(),
            "timed out waiting until {what} after {:?}; last state: {}",
            self.elapsed(),
            describe()
        );
        stream.set_read_timeout(Some(remaining))?;
        stream.read(bytes).inspect_err(|error| {
            assert!(
                !matches!(
                    error.kind(),
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                ),
                "timed out waiting until {what} after {:?}: {error}; last state: {}",
                self.elapsed(),
                describe()
            )
        })
    }

    pub fn write(
        &self,
        what: &str,
        stream: &mut std::net::TcpStream,
        bytes: &[u8],
    ) -> std::io::Result<()> {
        let mut written = 0;
        while written < bytes.len() {
            let remaining = self.remaining();
            assert!(
                !remaining.is_zero(),
                "timed out waiting until {what} after {:?}; last state: {written} of {} bytes written",
                self.elapsed(),
                bytes.len()
            );
            stream.set_write_timeout(Some(remaining))?;
            let count = stream
                .write(bytes.get(written..).expect("written stays below the length"))
                .inspect_err(|error| {
                    assert!(
                        !matches!(
                            error.kind(),
                            std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                        ),
                        "timed out waiting until {what} after {:?}: {error}; last state: {written} of {} bytes written",
                        self.elapsed(),
                        bytes.len()
                    )
                })?;
            if count == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::WriteZero));
            }
            written += count;
        }
        Ok(())
    }
}

/// Uses the channel's timed receive, with one deadline for the whole awaited condition.
pub fn received<T, D: Fn() -> String>(
    what: &str,
    deadline: &Deadline,
    describe: D,
    receiver: &mpsc::Receiver<T>,
) -> T {
    let remaining = deadline.remaining();
    let result = if remaining.is_zero() {
        Err(RecvTimeoutError::Timeout)
    } else {
        receiver.recv_timeout(remaining)
    };
    assert!(
        result.is_ok(),
        "waiting until {what} failed after {:?} (bound {:?}): {:?}; last state: {}",
        deadline.elapsed(),
        deadline.limit,
        result.as_ref().err(),
        describe(),
    );
    result.expect("the assertion above leaves a received value")
}

pub fn receive<T>(what: &str, receiver: &mpsc::Receiver<T>) -> Result<T, mpsc::RecvError> {
    let deadline = Deadline::new(PROGRESS);
    let result = receiver.recv_timeout(deadline.remaining());
    assert!(
        !matches!(result, Err(RecvTimeoutError::Timeout)),
        "timed out waiting until {what} after {:?}; last state: no message received",
        deadline.elapsed(),
    );
    let Ok(value) = result else { return Err(mpsc::RecvError) };
    Ok(value)
}

pub fn drained<T>(what: &str, receiver: &mpsc::Receiver<T>) -> Vec<T> {
    let deadline = Deadline::new(PROGRESS);
    let mut values = Vec::new();
    loop {
        let remaining = deadline.remaining();
        let next = if remaining.is_zero() {
            Err(RecvTimeoutError::Timeout)
        } else {
            receiver.recv_timeout(remaining)
        };
        assert!(
            !matches!(next, Err(RecvTimeoutError::Timeout)),
            "timed out waiting until {what} after {:?}; last state: {} messages received, channel closure not observed",
            deadline.elapsed(),
            values.len(),
        );
        match next {
            Ok(value) => values.push(value),
            Err(_) => return values,
        }
    }
}

/// A single rendezvous whose participants cannot wait beyond the progress bound.
#[derive(Debug)]
pub struct Barrier {
    what: &'static str,
    parties: usize,
    arrived: parking_lot::Mutex<usize>,
    changed: parking_lot::Condvar,
}

impl Barrier {
    pub fn new(what: &'static str, parties: usize) -> Self {
        Self {
            what,
            parties,
            arrived: parking_lot::Mutex::new(0),
            changed: parking_lot::Condvar::new(),
        }
    }

    pub fn wait(&self) {
        self.wait_until(PROGRESS);
    }

    fn wait_until(&self, limit: Duration) {
        let deadline = Deadline::new(limit);
        let mut arrived = self.arrived.lock();
        *arrived += 1;
        let _ = self.changed.notify_all();
        while *arrived < self.parties {
            let remaining = deadline.remaining();
            assert!(
                !remaining.is_zero(),
                "timed out waiting until {} after {:?}; last state: {} of {} participants arrived",
                self.what,
                deadline.elapsed(),
                *arrived,
                self.parties,
            );
            let _waited = self.changed.wait_for(&mut arrived, remaining);
        }
    }
}

/// Reads until a child prints the awaited line; a failed wait kills and reaps the child.
#[expect(
    clippy::disallowed_methods,
    reason = "the wait's panic is caught only to reap the child, then raised again"
)]
pub fn stdout<R: FnMut(&str) -> bool + Send + 'static>(
    child: &mut Child,
    what: &str,
    limit: Duration,
    mut ready: R,
) {
    let pipe = child.stdout.take().expect("the child's stdout is piped");
    let state = std::sync::Arc::new(parking_lot::Mutex::new(String::new()));
    let last = std::sync::Arc::clone(&state);
    let (sender, receiver) = mpsc::sync_channel(1);
    #[expect(
        clippy::disallowed_methods,
        reason = "the child owns a blocking stdout pipe; this reader is joined after its result or the child's bounded stop"
    )]
    let reader = std::thread::spawn(move || {
        let result = (|| {
            for line in std::io::BufReader::new(pipe).lines() {
                let line = line.map_err(|error| error.to_string())?;
                last.lock().clone_from(&line);
                if ready(&line) {
                    return Ok::<(), String>(());
                }
            }
            Err("the child's stdout closed".to_owned())
        })();
        sender.send(result).expect("the receiver outlives the reader");
    });
    let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        let observed = received(
            what,
            &Deadline::new(limit),
            || format!("last stdout line: {:?}", *state.lock()),
            &receiver,
        );
        if let Err(error) = observed {
            panic!("waiting until {what} failed: {error}; last stdout line: {:?}", *state.lock());
        }
    }));
    if result.is_err() {
        if child.try_wait().expect("the child can be polled").is_none() {
            child.kill().expect("a running child can be killed");
        }
        let _ = exit(child, STOP);
    }
    if let Err(panic) = joined("the child's stdout reader ends", reader) {
        std::panic::resume_unwind(panic);
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

pub fn output(command: &mut Command) -> std::io::Result<std::process::Output> {
    crate::process::output("the command returns its output", command, PROGRESS, None)
}

/// Waits for `event`, or fails with the watched worker's error or the last state at the deadline.
pub async fn value<T, D: Fn() -> String, F: Future<Output = String>, E: Future<Output = T>>(
    what: &str,
    limit: Duration,
    describe: D,
    failed: F,
    event: E,
) -> T {
    let started = tokio::time::Instant::now();
    #[expect(
        clippy::disallowed_methods,
        reason = "a test wait has no caller to pass a stream; progress goes to standard error"
    )]
    let mut stderr = std::io::stderr();
    let mut event = core::pin::pin!(event);
    let mut failed = core::pin::pin!(failed);
    let mut timeout = core::pin::pin!(tokio::time::sleep(limit));
    let mut last = None;
    core::future::poll_fn(move |cx| {
        let failure = match failed.as_mut().poll(cx) {
            core::task::Poll::Ready(error) => Some(error),
            core::task::Poll::Pending => None,
        };
        assert!(failure.is_none(), "{}", failure.unwrap_or(String::new()));
        let state = describe();
        if last.as_ref() != Some(&state) {
            // reason: a process deadline or a blocked poll can prevent this wait's timeout from running.
            let elapsed = started.elapsed().as_secs_f64();
            let bound = limit.as_secs_f64();
            // reason: an unbuffered stream takes one write per piece of a formatted line, so the line is built first.
            let line = format!(
                "waiting until {what} after {elapsed:.3}s (bound {bound:.3}s); last state: {state}\n",
            );
            // reason: standard error is the last channel; a failed write has nowhere to be reported.
            stderr.write_all(line.as_bytes()).unwrap_or(());
        }
        if let core::task::Poll::Ready(result) = event.as_mut().poll(cx) {
            let elapsed = started.elapsed().as_secs_f64();
            // reason: standard error is the last channel; a failed write has nowhere to be reported.
            writeln!(stderr, "finished waiting until {what} after {elapsed:.3}s").unwrap_or(());
            return core::task::Poll::Ready(result);
        }
        assert!(
            timeout.as_mut().poll(cx).is_pending(),
            "timed out waiting until {what} after {:?}; last state: {state}",
            started.elapsed(),
        );
        last = Some(state);
        core::task::Poll::Pending
    })
    .await
}

pub async fn completed<T, E: Future<Output = T>>(what: &str, event: E) -> T {
    value(what, PROGRESS, || String::from("no result received"), core::future::pending(), event)
        .await
}

pub fn block_on<T, E: Future<Output = T>>(what: &str, event: E) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime builds")
        .block_on(completed(what, event))
}

pub fn joined<T>(what: &str, thread: std::thread::JoinHandle<T>) -> std::thread::Result<T> {
    // reason: std's thread handle has no timed join or completion notification.
    until(what, PROGRESS, || String::from("the thread is still running"), || thread.is_finished());
    thread.join()
}

/// Waits until `ready` holds, for at most `limit` of waiting.
#[expect(
    clippy::disallowed_methods,
    reason = "`ready` polls state that has no notification to block on"
)]
pub fn until<D: Fn() -> String, R: FnMut() -> bool>(
    what: &str,
    limit: Duration,
    describe: D,
    mut ready: R,
) {
    let deadline = Deadline::new(limit);
    loop {
        if ready() {
            return;
        }
        let remaining = deadline.remaining();
        assert!(
            !remaining.is_zero(),
            "timed out waiting until {what} after {:?} (bound {limit:?}); last state: {}",
            deadline.elapsed(),
            describe(),
        );
        std::thread::sleep(INTERVAL.min(remaining));
    }
}

/// Waits until `ready` holds, as `until` does, without blocking the runtime; `limit` is the time
/// the runtime's clock allows, so a paused clock reaches it by advancing.
pub async fn eventually<D: Fn() -> String, F: Future<Output = String>, R: AsyncFnMut() -> bool>(
    what: &str,
    limit: Duration,
    describe: D,
    failed: F,
    mut ready: R,
) {
    value(what, limit, describe, failed, async {
        while !ready().await {
            tokio::time::sleep(INTERVAL).await;
        }
    })
    .await;
}

/// Waits for `child` to exit and returns its status, killing and reaping it at the bound.
#[expect(
    clippy::disallowed_methods,
    reason = "a missed deadline's panic is caught only to kill and reap the child, then raised again"
)]
pub fn exit(child: &mut Child, limit: Duration) -> ExitStatus {
    let id = child.id();
    let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        let mut status = None;
        // reason: std's child handle has no timed wait or completion notification.
        until(
            &format!("process {id} exits"),
            limit,
            || "the process is still running".to_owned(),
            || {
                status = child.try_wait().expect("the child can be polled");
                status.is_some()
            },
        );
        status.expect("the wait ended with a status")
    }));
    match result {
        Ok(status) => status,
        Err(panic) => {
            if child.try_wait().expect("the child can be polled").is_none() {
                child.kill().expect("a running child can be killed");
            }
            let _ = child.wait().expect("a killed child can be reaped");
            std::panic::resume_unwind(panic);
        }
    }
}
