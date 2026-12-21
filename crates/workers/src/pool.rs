//! One query memory pool shared across workers, with CPU-bounded concurrency and pre-fork burst.

use core::future;
use core::num::NonZero;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::task::{Context, Poll};
use std::collections::BTreeMap;
use std::io::{self, Error, ErrorKind, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;

use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, Interest};
use tokio::net;
use tokio::process::{Child, Command};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::{control, zygote};

/// Maximum workers alive at once per available CPU.
pub const PER_CORE: usize = 32;

/// Maximum live workers admitted for `cpus`.
#[must_use]
pub const fn max_workers(cpus: NonZero<usize>) -> usize {
    cpus.get().saturating_mul(PER_CORE)
}

const fn slot_and_minimum(
    query: usize,
    stack: usize,
    call: usize,
    image: usize,
) -> Option<(usize, usize)> {
    let Some(base) = stack.checked_add(call) else { return None };
    let Some(floor) = image.checked_add(query) else { return None };
    let Some(slot_cost) = base.checked_add(floor) else { return None };
    let Some(slot_cost) = charge(slot_cost) else { return None };
    let Some(parents) = image.checked_mul(2) else { return None };
    let Some(parents) = charge(parents) else { return None };
    let Some(minimum) = parents.checked_add(slot_cost) else { return None };
    Some((slot_cost, minimum))
}

/// Minimum query memory budget in bytes required for two zygotes and one active worker slot.
#[must_use]
pub const fn minimum_budget(limits: &Limits, image: usize) -> Option<usize> {
    let Some((_, minimum)) =
        slot_and_minimum(limits.query_bytes, limits.stack_bytes, limits.call_bytes, image)
    else {
        return None;
    };
    Some(minimum)
}

const PAGE_ENTRIES: usize = 512;

/// Charge `bytes` with its kernel page tables (one part in 512).
#[must_use]
pub const fn charge(bytes: usize) -> Option<usize> {
    bytes.checked_add(bytes / PAGE_ENTRIES)
}

/// The node's total allowance, per-statement charges, pre-fork burst and available CPU count.
pub struct Limits {
    /// Total bytes reserved for queries.
    pub query_memory: usize,
    /// Initial writable memory floor per admitted statement (including allocator metadata reserve).
    pub query_bytes: usize,
    /// Main stack per worker.
    pub stack_bytes: usize,
    /// Bytes held on the node's side of a call.
    pub call_bytes: usize,
    /// CPUs available to the node, used to bound live workers.
    pub cpus: NonZero<usize>,
    /// Maximum waiting workers forked ahead (bounded by `cpus * PER_CORE`).
    pub pre_fork: usize,
}

impl Limits {
    /// Maximum concurrent workers this pool configuration can admit (`0` when SQL is disabled).
    ///
    /// When `query_memory > 0` is below one worker slot, returns `1` so the serving process still
    /// opens one Flight socket and receives the node's structured four-figure refusal.
    pub fn max_workers(&self) -> io::Result<usize> {
        if self.query_memory == 0 {
            return Ok(0);
        }
        let cpu_cap = self.cpus.get().saturating_mul(PER_CORE);
        let Some((slot, _)) =
            slot_and_minimum(self.query_bytes, self.stack_bytes, self.call_bytes, 0)
        else {
            return Err(Error::other("slot budget overflow"));
        };
        Ok(self
            .query_memory
            .checked_div(slot)
            .map(|fit| cpu_cap.min(fit.max(1)))
            .unwrap_or(cpu_cap))
    }
}

/// The node's exact ledger at the statement's first refused ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refusal {
    /// Writable memory bytes the statement had reached.
    pub held: usize,
    /// Additional writable memory bytes needed above the current grant.
    pub needed: usize,
    /// Query memory free in the pool at that moment.
    pub free: usize,
    /// Total query budget.
    pub budget: usize,
}

/// The worker's kernel status, first refused request, and whether the serving process preempted it.
#[derive(Debug)]
pub struct Ending {
    /// Unmodified wait status.
    pub status: ExitStatus,
    /// The first refusal, preserved through later grants and releases.
    pub refusal: Option<Refusal>,
    /// Whether the serving process preempted this statement worker for pool memory.
    pub preempted: bool,
}

#[clippy::has_significant_drop]
struct Reservation {
    memory: Arc<Memory>,
    #[expect(
        clippy::disallowed_types,
        reason = "updated by the supervisor on admission, grant and release, read on drop"
    )]
    charged: AtomicUsize,
}

impl Reservation {
    fn new(memory: Arc<Memory>, initial: usize) -> Self {
        #[expect(clippy::disallowed_types, reason = "initial pool charge owned by this guard")]
        let charged = AtomicUsize::new(initial);
        Self { memory, charged }
    }

    fn held(&self) -> usize {
        // reason: only the supervisor updates this guard while live.
        self.charged.load(Ordering::Relaxed)
    }

    fn absorb(&self, mut other: Self) {
        let bytes = *other.charged.get_mut();
        *other.charged.get_mut() = 0;
        if bytes > 0 {
            // reason: only the supervisor updates this guard while live.
            let _ = self.charged.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            // reason: only the supervisor updates this guard while live.
            let _ = self.charged.fetch_sub(bytes, Ordering::Relaxed);
            self.memory.release(bytes);
        }
    }

    fn current_limit(&self, extra_held: usize, base: usize) -> usize {
        // Each 513 charged bytes include one page-table byte.
        let held = extra_held.saturating_add(self.held());
        (held - held / (PAGE_ENTRIES + 1)).saturating_sub(base)
    }

    fn try_up(
        &self,
        extra_held: usize,
        base: usize,
        needed: usize,
        wanted: usize,
    ) -> Result<usize, Refusal> {
        let held = extra_held.saturating_add(self.held());
        let mut free = self.memory.free();
        for limit in [wanted, needed] {
            let Some(cost) = base.checked_add(limit).and_then(charge) else { continue };
            let Some(delta) = cost.checked_sub(held) else { continue };
            match self.memory.try_reserve(delta) {
                Reserve::Taken(guard) => {
                    self.absorb(guard);
                    return Ok(limit);
                }
                Reserve::Refused(available) => free = available,
            }
        }
        let current = self.current_limit(extra_held, base);
        Err(Refusal {
            held: current,
            needed: needed.saturating_sub(current),
            free,
            budget: self.memory.budget,
        })
    }

    async fn wait_up(&self, needed: usize, wanted: usize) -> usize {
        if charge(needed).is_none_or(|cost| cost > self.memory.budget) {
            return 0;
        }
        // Bound: wait until releases free enough pool for the declaration.
        loop {
            let notified = self.memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Ok(granted) = self.try_up(0, 0, needed, wanted) {
                return granted;
            }
            notified.await;
        }
    }

    fn down(&self, extra_held: usize, base: usize, target: usize) -> io::Result<usize> {
        let cost = base.checked_add(target).and_then(charge).ok_or(ErrorKind::InvalidData)?;
        let held = extra_held.saturating_add(self.held());
        let release = held.checked_sub(cost).ok_or(ErrorKind::InvalidData)?;
        if release > self.held() {
            return Err(Error::from(ErrorKind::InvalidData));
        }
        self.release(release);
        Ok(target)
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.memory.release(*self.charged.get_mut());
    }
}

#[clippy::has_significant_drop]
struct RequestTracker {
    memory: Arc<Memory>,
    #[expect(dead_code, reason = "closes after the last request owner returns the slot charge")]
    released: oneshot::Sender<()>,
}

impl RequestTracker {
    fn new(memory: Arc<Memory>, released: oneshot::Sender<()>) -> Self {
        // reason: tracks live SQL request guards so serving priority waits only while one exists.
        let _ = memory.active_requests.fetch_add(1, Ordering::AcqRel);
        Self { memory, released }
    }
}

impl Drop for RequestTracker {
    fn drop(&mut self) {
        // reason: runs after `Request::slot` drops so every released byte is already visible.
        let _ = self.memory.active_requests.fetch_sub(1, Ordering::AcqRel);
        self.memory.freed.notify_waiters();
    }
}

/// One call's socket, pool charge and worker place, held until both sides finish.
pub struct Request {
    socket: UnixStream,
    slot: Reservation,
    #[expect(dead_code, reason = "keeps the worker place held until both sides finish")]
    permit: Arc<OwnedSemaphorePermit>,
    #[expect(
        dead_code,
        reason = "dropped last so slot bytes return before active_requests decrements"
    )]
    tracker: RequestTracker,
}

impl Request {
    /// The blocking socket for the call's store requests and replies.
    /// Keep it blocking for the duration of the call.
    pub const fn socket(&self) -> &UnixStream {
        &self.socket
    }

    fn release_worker(&self) {
        self.slot.release(self.slot.held().saturating_sub(self.slot.memory.call_cost));
    }
}

/// Dropping `status` terminates the worker. Keep `request` while serving a read; `released`
/// resolves once both sides have dropped `request` and returned every pool byte.
pub struct Call {
    /// The node's share of the slot.
    pub request: Arc<Request>,
    /// The worker's raw exit or signal. Closed if cancelled or if the zygote died.
    pub status: oneshot::Receiver<Ending>,
    /// Resolves after the last [`Request`] drops and its reservation bytes return to the pool.
    pub released: oneshot::Receiver<()>,
}

/// Requests from the node's Flight service and finalized head observer.
pub struct Pool<K> {
    requests: mpsc::Sender<oneshot::Sender<Call>>,
    key: watch::Sender<K>,
    memory: Arc<Memory>,
}

impl<K> Clone for Pool<K> {
    fn clone(&self) -> Self {
        Self {
            requests: self.requests.clone(),
            key: self.key.clone(),
            memory: Arc::clone(&self.memory),
        }
    }
}

impl<K> Pool<K> {
    /// Main stack limit applied to each worker process.
    #[must_use]
    pub fn stack_bytes(&self) -> usize {
        self.memory.stack
    }

    /// Bytes currently free in the shared query memory pool.
    #[must_use]
    pub fn free_bytes(&self) -> usize {
        self.memory.free()
    }

    /// Returns a serving-process handle sharing this pool's `query_memory` with strict priority.
    #[must_use]
    pub fn serving(&self) -> ServingPool {
        ServingPool { memory: Arc::clone(&self.memory) }
    }
}

/// Handle sharing the `query_memory` pool with the serving-child supervisor.
#[derive(Clone)]
pub struct ServingPool {
    memory: Arc<Memory>,
}

impl ServingPool {
    /// Creates a standalone serving memory pool when no SQL worker pool is running.
    pub fn try_standalone(limits: &Limits) -> io::Result<Self> {
        Ok(Self { memory: Memory::try_new(limits, None)? })
    }

    /// Initial writable data floor passed to the serving child (`RLIMIT_DATA` soft limit).
    #[must_use]
    pub fn query_bytes(&self) -> usize {
        self.memory.query
    }

    /// Stack limit passed to the serving child (`RLIMIT_STACK`).
    #[must_use]
    pub fn stack_bytes(&self) -> usize {
        self.memory.stack
    }

    /// Total `query_memory` budget (`RLIMIT_DATA` hard limit).
    #[must_use]
    pub fn budget_bytes(&self) -> usize {
        self.memory.budget
    }

    /// Reserves the serving child's initial floor, preempting active SQL workers if needed.
    pub async fn reserve_initial(&self) -> io::Result<ServingReservation> {
        if self.memory.budget == 0 {
            return Ok(ServingReservation {
                reservation: Reservation::new(Arc::clone(&self.memory), 0),
            });
        }
        let Some(initial) = charge(self.memory.query) else {
            return Err(Error::other("serving memory charge overflow"));
        };
        if initial > self.memory.budget {
            return Err(Error::other(format!(
                "query memory {} bytes is below the {initial} bytes required to start serving",
                self.memory.budget
            )));
        }
        let reservation =
            ServingReservation { reservation: Reservation::new(Arc::clone(&self.memory), 0) };
        if reservation.up(self.memory.query, self.memory.query).await == 0 {
            return Err(Error::other("query memory exhausted before serving child could start"));
        }
        Ok(reservation)
    }
}

#[clippy::has_significant_drop]
struct ServingWaiter {
    memory: Arc<Memory>,
}

impl ServingWaiter {
    fn enter(memory: Arc<Memory>) -> Self {
        // reason: blocks new SQL admissions and grants while the serving process waits for room.
        let _ = memory.serving_waiters.fetch_add(1, Ordering::AcqRel);
        Self { memory }
    }
}

impl Drop for ServingWaiter {
    fn drop(&mut self) {
        // reason: resumes queued SQL admissions once the serving process finishes its ask.
        let _ = self.memory.serving_waiters.fetch_sub(1, Ordering::AcqRel);
        self.memory.freed.notify_waiters();
    }
}

/// Dynamic `query_memory` reservation held by one live serving child with strict SQL preemption.
pub struct ServingReservation {
    reservation: Reservation,
}

impl ServingReservation {
    /// Grows the serving child's grant to `wanted` (falling back to `needed`), preempting the
    /// youngest active SQL statement workers whenever the pool lacks room.
    ///
    /// Returns `0` only when `needed` cannot fit even after every SQL statement worker is gone.
    pub async fn up(&self, needed: usize, wanted: usize) -> usize {
        let Some(needed_cost) = charge(needed) else { return 0 };
        if needed_cost > self.reservation.memory.budget {
            return 0;
        }
        if let Ok(granted) = self.reservation.try_up(0, 0, needed, wanted) {
            return granted;
        }
        let _waiter_guard = ServingWaiter::enter(Arc::clone(&self.reservation.memory));
        // Bound: each pass either satisfies the grant, preempts one SQL worker, waits for a
        // draining SQL worker/request to release its bytes, or refuses once none remain.
        loop {
            let notified = self.reservation.memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Ok(granted) = self.reservation.try_up(0, 0, needed, wanted) {
                return granted;
            }
            let Some(delta) = needed_cost.checked_sub(self.reservation.held()) else { return 0 };
            if delta == 0 {
                return 0;
            }
            let deficit = delta.saturating_sub(self.reservation.memory.free());
            if deficit == 0 {
                notified.await;
                continue;
            }
            match self.reservation.memory.preempt_one(needed, deficit).await {
                PreemptOutcome::Preempted | PreemptOutcome::Draining => {
                    notified.await;
                }
                PreemptOutcome::Empty => {
                    if let Ok(granted) = self.reservation.try_up(0, 0, needed, wanted) {
                        return granted;
                    }
                    let remaining_requests = self.reservation.memory.active_requests();
                    if remaining_requests == 0 {
                        return 0;
                    }
                    let max_possible = self
                        .reservation
                        .held()
                        .saturating_add(self.reservation.memory.free())
                        .saturating_add(
                            remaining_requests.saturating_mul(self.reservation.memory.call_cost),
                        );
                    if needed_cost > max_possible {
                        return 0;
                    }
                    notified.await;
                }
            }
        }
    }

    /// Lowers the serving child's grant to `target`, releasing freed bytes back to the pool.
    pub fn down(&self, target: usize) -> io::Result<usize> {
        self.reservation.down(0, 0, target)
    }
}

impl<K: PartialEq> Pool<K> {
    /// Await an admitted worker. Dropping the future withdraws the request.
    pub async fn acquire(&self) -> Option<Call> {
        let (send, receive) = oneshot::channel();
        self.requests.send(send).await.ok()?;
        receive.await.ok()
    }

    /// Publish a new finalized declaration only when its key changes.
    pub fn finalized(&self, key: K) {
        let _ = self.key.send_if_modified(|current| {
            if *current == key {
                return false;
            }
            *current = key;
            true
        });
    }
}

/// Drive until the last pool handle is dropped or `stop` becomes `true`.
pub struct Supervisor<K> {
    requests: mpsc::Receiver<oneshot::Sender<Call>>,
    pending: Option<oneshot::Sender<Call>>,
    key: watch::Receiver<K>,
    max_workers: usize,
    pre_fork: usize,
    memory: Arc<Memory>,
    binary: Option<PathBuf>,
    preempt: mpsc::Receiver<PreemptRequest>,
    stop: Option<watch::Receiver<bool>>,
}

/// Initial pool state once the first zygote has loaded and frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Started {
    /// Total query budget in bytes.
    pub budget: usize,
    /// Frozen zygote image in bytes.
    pub image: usize,
    /// Pool bytes free after reserving the initial zygote.
    pub pool: usize,
    /// Maximum workers alive at once.
    pub max_workers: usize,
    /// Applied main stack limit in bytes per worker.
    pub stack_bytes: usize,
}

/// A supervisor whose initial zygote has already started and passed its platform checks.
pub struct Running<K> {
    supervisor: Supervisor<K>,
    parent: Parent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreemptOutcome {
    Preempted,
    Draining,
    Empty,
}

struct PreemptRequest {
    needed: usize,
    deficit: usize,
    reply: oneshot::Sender<PreemptOutcome>,
}

struct Memory {
    budget: usize,
    query: usize,
    stack: usize,
    call: usize,
    call_cost: usize,
    #[expect(
        clippy::disallowed_types,
        reason = "one pool counter shared by the current and retiring zygotes, serving process, and slot drops"
    )]
    remaining: AtomicUsize,
    #[expect(
        clippy::disallowed_types,
        reason = "counts serving-process grant waiters so SQL admissions and grow asks yield"
    )]
    serving_waiters: AtomicUsize,
    #[expect(
        clippy::disallowed_types,
        reason = "counts live SQL Request guards holding call_bytes until dropped by callers"
    )]
    active_requests: AtomicUsize,
    #[expect(
        clippy::disallowed_types,
        reason = "monotonic admission order for selecting the youngest active SQL statement"
    )]
    admissions: AtomicU64,
    preempt: Option<mpsc::Sender<PreemptRequest>>,
    freed: Notify,
}

enum Reserve {
    Taken(Reservation),
    Refused(usize),
}

impl Memory {
    fn try_new(
        limits: &Limits,
        preempt: Option<mpsc::Sender<PreemptRequest>>,
    ) -> io::Result<Arc<Self>> {
        let Some(call_cost) = charge(limits.call_bytes) else {
            return Err(Error::other("call memory charge overflow"));
        };
        #[expect(
            clippy::disallowed_types,
            reason = "one shared pool counter for zygotes and serving"
        )]
        Ok(Arc::new(Self {
            budget: limits.query_memory,
            query: limits.query_bytes,
            stack: limits.stack_bytes,
            call: limits.call_bytes,
            call_cost,
            remaining: AtomicUsize::new(limits.query_memory),
            serving_waiters: AtomicUsize::new(0),
            active_requests: AtomicUsize::new(0),
            admissions: AtomicU64::new(0),
            preempt,
            freed: Notify::new(),
        }))
    }

    fn free(&self) -> usize {
        // reason: reads the current pool balance.
        self.remaining.load(Ordering::Acquire)
    }

    fn serving_waiters(&self) -> usize {
        // reason: synchronizes with ServingWaiter enter/drop.
        self.serving_waiters.load(Ordering::Acquire)
    }

    fn active_requests(&self) -> usize {
        // reason: synchronizes with RequestTracker creation and drop.
        self.active_requests.load(Ordering::Acquire)
    }

    fn next_admission(&self) -> u64 {
        // reason: strictly monotonic sequence identifying the youngest admitted statement.
        self.admissions.fetch_add(1, Ordering::Relaxed) + 1
    }

    async fn preempt_one(&self, needed: usize, deficit: usize) -> PreemptOutcome {
        let Some(preempt) = &self.preempt else { return PreemptOutcome::Empty };
        let (reply, outcome) = oneshot::channel();
        if preempt.send(PreemptRequest { needed, deficit, reply }).await.is_err() {
            return PreemptOutcome::Empty;
        }
        outcome.await.unwrap_or(PreemptOutcome::Empty)
    }

    fn try_reserve(self: &Arc<Self>, bytes: usize) -> Reserve {
        // reason: synchronizes with release before admitting or granting memory.
        let outcome = self
            .remaining
            .try_update(Ordering::Acquire, Ordering::Relaxed, |free| free.checked_sub(bytes));
        match outcome {
            Ok(_) => Reserve::Taken(Reservation::new(Arc::clone(self), bytes)),
            Err(available) => Reserve::Refused(available),
        }
    }

    async fn reserve(self: &Arc<Self>, bytes: usize) -> Reservation {
        // Bound: loops until sufficient pool bytes return and succeed atomically.
        loop {
            let notified = self.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Reserve::Taken(guard) = self.try_reserve(bytes) {
                return guard;
            }
            notified.await;
        }
    }

    fn release(&self, bytes: usize) {
        if bytes > 0 {
            // reason: publishes returned bytes before waking waiters.
            let _ = self.remaining.fetch_add(bytes, Ordering::Release);
            self.freed.notify_waiters();
        }
    }
}

/// Tracks distinct abnormal worker endings across a run so each writes one line once.
#[derive(Default)]
struct Abnormal {
    seen: BTreeMap<i32, usize>,
}

impl Abnormal {
    fn is_abnormal(status: ExitStatus) -> bool {
        !status.success()
            && status.code() != Some(shukuzo_allocator::EXIT_ALLOCATION)
            && status.code() != Some(zygote::EXIT_STACK)
    }

    fn record<W: Write>(&mut self, status: ExitStatus, output: &mut W) -> io::Result<()> {
        if !Self::is_abnormal(status) {
            return Ok(());
        }
        let count = self.seen.entry(status.into_raw()).or_insert(0);
        *count += 1;
        if *count == 1 {
            writeln!(output, "query worker abnormal ending ({status})")?;
        }
        Ok(())
    }

    fn record_all<W: Write>(&mut self, statuses: &[ExitStatus], output: &mut W) -> io::Result<()> {
        for &status in statuses {
            self.record(status, output)?;
        }
        Ok(())
    }
}

/// Size the worker population once, before launching the zygote.
pub fn channel<K>(limits: &Limits, initial: K) -> io::Result<(Pool<K>, Supervisor<K>)> {
    let max_workers = max_workers(limits.cpus);
    let pre_fork = limits.pre_fork.min(max_workers);
    let (preempt_tx, preempt_rx) = mpsc::channel(4);
    let memory = Memory::try_new(limits, Some(preempt_tx))?;
    let (requests, receiver) = mpsc::channel(max_workers);
    let (key, changes) = watch::channel(initial);
    let supervisor = Supervisor {
        requests: receiver,
        pending: None,
        key: changes,
        max_workers,
        pre_fork,
        memory: Arc::clone(&memory),
        binary: None,
        preempt: preempt_rx,
        stop: None,
    };
    Ok((Pool { requests, key, memory }, supervisor))
}

pub(crate) const MALLOC_CONF: &str = "narenas:1,retain:false,background_thread:false,dirty_decay_ms:0,muzzy_decay_ms:0,oversize_threshold:0";

enum Phase {
    Warm,
    Serving { send: oneshot::Sender<Ending>, admitted: u64 },
    Preempting { send: oneshot::Sender<Ending>, refusal: Refusal },
    Stopping,
}

struct Worker {
    grants: net::UnixStream,
    request: Option<Arc<Request>>,
    started: bool,
    warm_hold: Reservation,
    permit: Arc<OwnedSemaphorePermit>,
    state: Phase,
    refusal: Option<Refusal>,
    pending_up: Option<(usize, usize)>,
    grant_buf: [u8; shukuzo_allocator::MESSAGE_BYTES],
    grant_len: usize,
    grants_open: bool,
}

impl Worker {
    const fn is_waiting(&self) -> bool {
        self.started && self.is_warm()
    }

    const fn is_warm(&self) -> bool {
        matches!(self.state, Phase::Warm)
    }

    const fn is_live(&self) -> bool {
        matches!(self.state, Phase::Warm | Phase::Serving { send: _, admitted: _ })
    }

    fn transition_to_stopping(&mut self) {
        self.pending_up = None;
        self.grants_open = false;
        self.state = Phase::Stopping;
    }
}

struct Parent {
    child: Child,
    pipe: net::UnixStream,
    workers: Vec<Option<Worker>>,
    cursor: usize,
    report_slot: [u8; size_of::<u32>()],
    report_len: usize,
    image: usize,
    warm_cost: usize,
    admit_cost: usize,
    warm_cap: usize,
    zygote_hold: Reservation,
    memory: Arc<Memory>,
}

async fn pass(pipe: &net::UnixStream, value: u32, rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    pipe.async_io(Interest::WRITABLE, || control::send(pipe, value, rights)).await
}

async fn write_bytes(stream: &net::UnixStream, bytes: &[u8]) -> io::Result<()> {
    let mut written = 0;
    // Bound: each successful write advances the offset until every byte is sent.
    while written < bytes.len() {
        let Some(rest) = bytes.get(written..) else {
            return Err(Error::from(ErrorKind::InvalidData));
        };
        match stream.try_write(rest) {
            Ok(0) => return Err(Error::from(ErrorKind::WriteZero)),
            Ok(count) => written += count,
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                stream.writable().await?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub(crate) async fn write_reply(stream: &net::UnixStream, value: usize) -> io::Result<()> {
    let encoded = u64::try_from(value).map_err(Error::other)?.to_le_bytes();
    write_bytes(stream, &encoded).await
}

async fn read_slot(
    pipe: &mut net::UnixStream,
    bytes: &mut [u8; size_of::<u32>()],
    len: &mut usize,
) -> io::Result<u32> {
    // Bound: read the slot number across cancelled select turns.
    while *len < bytes.len() {
        let rest = bytes.get_mut(*len..).ok_or(ErrorKind::InvalidData)?;
        let read = pipe.read(rest).await?;
        if read == 0 {
            return Err(Error::from(ErrorKind::UnexpectedEof));
        }
        *len += read;
    }
    *len = 0;
    Ok(u32::from_le_bytes(*bytes))
}

enum Action {
    Kill(usize),
    Settle { index: usize, op: u8, first: usize, second: usize },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reuse {
    Allowed,
    Forbidden,
}

fn poll_grants(worker: &mut Worker, index: usize, context: &mut Context<'_>) -> Poll<Action> {
    // Bound: reads at most one 17-byte settlement message per ready turn.
    loop {
        match worker.grants.poll_read_ready(context) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(_)) => return Poll::Ready(Action::Kill(index)),
            Poll::Ready(Ok(())) => {}
        }
        let Some(rest) = worker.grant_buf.get_mut(worker.grant_len..) else {
            return Poll::Ready(Action::Kill(index));
        };
        match worker.grants.try_read(rest) {
            Ok(0) => {
                worker.grants_open = false;
                return Poll::Pending;
            }
            Ok(read) => {
                worker.grant_len += read;
                if worker.grant_len == shukuzo_allocator::MESSAGE_BYTES {
                    worker.grant_len = 0;
                    let shukuzo_allocator::GrantMessage { op, first, second } =
                        shukuzo_allocator::decode_message(&worker.grant_buf);
                    return Poll::Ready(Action::Settle { index, op, first, second });
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(_) => return Poll::Ready(Action::Kill(index)),
        }
    }
}

fn poll_worker(worker: &mut Worker, index: usize, context: &mut Context<'_>) -> Poll<Action> {
    let Phase::Serving { send, admitted: _ } = &mut worker.state else { return Poll::Pending };
    if send.poll_closed(context).is_ready() {
        return Poll::Ready(Action::Kill(index));
    }
    if !worker.grants_open || worker.pending_up.is_some() {
        return Poll::Pending;
    }
    poll_grants(worker, index, context)
}

async fn action(workers: &mut [Option<Worker>], cursor: &mut usize) -> Action {
    future::poll_fn(|context| {
        for index in (*cursor..workers.len()).chain(0..*cursor) {
            let Some(Some(worker)) = workers.get_mut(index) else { continue };
            if let Poll::Ready(event) = poll_worker(worker, index, context) {
                *cursor = index + 1;
                return Poll::Ready(event);
            }
        }
        Poll::Pending
    })
    .await
}

async fn closed(socket: &UnixStream) -> io::Result<()> {
    // SAFETY: the borrowed descriptor stays open and unchanged until deregistration.
    let pipe = unsafe { AsyncFd::register_with_interest(socket.as_fd(), Interest::READABLE) }?;
    // Bound: wait for the worker's end even if data became readable first.
    loop {
        let mut ready = pipe.readable().await?;
        if ready.ready().is_read_closed() {
            return Ok(());
        }
        ready.clear_ready();
    }
}

async fn closed_sender(pending: &mut Option<oneshot::Sender<Call>>) {
    match pending {
        Some(sender) => sender.closed().await,
        None => future::pending().await,
    }
}

async fn handle_zygote_message(
    pipe: &mut net::UnixStream,
    zygote_hold: &Reservation,
    message: &[u8; shukuzo_allocator::MESSAGE_BYTES],
) -> io::Result<usize> {
    let shukuzo_allocator::GrantMessage { op, first, second } =
        shukuzo_allocator::decode_message(message);
    match op {
        shukuzo_allocator::OP_UP => {
            let mut probe = [0_u8; 1];
            tokio::select! {
                granted = zygote_hold.wait_up(first, second) => Ok(granted),
                read = pipe.read(&mut probe) => {
                    let count = read?;
                    if count == 0 {
                        Err(Error::from(ErrorKind::UnexpectedEof))
                    } else {
                        Err(Error::from(ErrorKind::InvalidData))
                    }
                }
            }
        }
        shukuzo_allocator::OP_DOWN => zygote_hold.down(0, 0, first),
        _ => Err(Error::from(ErrorKind::InvalidData)),
    }
}

async fn handshake(
    pipe: &mut net::UnixStream,
    grants: &mut net::UnixStream,
    zygote_hold: &Reservation,
) -> io::Result<usize> {
    let mut ready = [0_u8; size_of::<u64>()];
    let mut ready_len = 0;
    let mut grant_buf = [0_u8; shukuzo_allocator::MESSAGE_BYTES];
    let mut grant_len = 0;
    let mut grants_open = true;
    // Bound: read the image size or reach EOF.
    while ready_len < size_of::<u64>() {
        let Some(ready_rest) = ready.get_mut(ready_len..) else {
            return Err(Error::from(ErrorKind::InvalidData));
        };
        let Some(grant_rest) = grant_buf.get_mut(grant_len..) else {
            return Err(Error::from(ErrorKind::InvalidData));
        };
        tokio::select! {
            read = pipe.read(ready_rest) => {
                let count = read?;
                if count == 0 {
                    return Err(Error::from(ErrorKind::UnexpectedEof));
                }
                ready_len += count;
            }
            read = grants.read(grant_rest), if grants_open => {
                let count = read?;
                if count == 0 {
                    grants_open = false;
                    continue;
                }
                grant_len += count;
                if grant_len == shukuzo_allocator::MESSAGE_BYTES {
                    grant_len = 0;
                    let answer = handle_zygote_message(
                        pipe,
                        zygote_hold,
                        &grant_buf,
                    )
                    .await?;
                    write_reply(grants, answer).await?;
                }
            }
        }
    }
    usize::try_from(u64::from_le_bytes(ready)).map_err(Error::other)
}

async fn reconcile_image(
    image: usize,
    memory: &Arc<Memory>,
    zygote_hold: &Reservation,
    pre_fork: usize,
    max_workers: usize,
) -> io::Result<(usize, usize, usize)> {
    let Some((slot_cost, minimum)) =
        slot_and_minimum(memory.query, memory.stack, memory.call, image)
    else {
        return Err(Error::other("slot budget overflow"));
    };
    if memory.budget < minimum {
        return Err(Error::other(format!(
            "query memory {} bytes is below the {minimum} bytes required for one worker; \
             increase host or cgroup memory, or pass a larger --query-memory within available memory",
            memory.budget
        )));
    }
    let Some(image_cost) = charge(image) else {
        return Err(Error::other("image charge overflow"));
    };
    let held = zygote_hold.held();
    if image_cost <= held {
        zygote_hold.release(held - image_cost);
    } else {
        let guard = memory.reserve(image_cost - held).await;
        zygote_hold.absorb(guard);
    }
    let admit_cost = slot_cost.checked_sub(image_cost).ok_or(ErrorKind::InvalidData)?;
    let warm_cap = if pre_fork == 0 {
        0
    } else {
        let extra = memory.budget.saturating_sub(minimum) / image_cost.max(1);
        extra.saturating_add(1).min(pre_fork).min(max_workers)
    };
    Ok((image_cost, admit_cost, warm_cap))
}

fn try_worker_up(
    memory: &Memory,
    worker: &Worker,
    needed: usize,
    wanted: usize,
) -> Option<Result<usize, Refusal>> {
    let request = worker.request.as_ref()?;
    let base = memory.stack + memory.call;
    Some(request.slot.try_up(worker.warm_hold.held(), base, needed, wanted))
}

fn handle_worker_down(memory: &Memory, worker: &Worker, target: usize) -> Option<usize> {
    let request = worker.request.as_ref()?;
    let base = memory.stack + memory.call;
    request.slot.down(worker.warm_hold.held(), base, target).ok()
}

fn spawn_zygote(
    binary: Option<&Path>,
    memory: &Memory,
    inherited: UnixStream,
) -> io::Result<Child> {
    let executable = match binary {
        Some(path) => path.to_path_buf(),
        None =>
        {
            #[expect(
                clippy::disallowed_methods,
                reason = "the zygote is the running executable, never an operator path"
            )]
            std::env::current_exe()?
        }
    };
    let mut command = Command::new(executable);
    let _ = command
        .env(zygote::QUERY, format!("{}", memory.query))
        .env(zygote::STACK, format!("{}", memory.stack))
        .env(zygote::BUDGET, format!("{}", memory.budget))
        .env("MALLOC_CONF", MALLOC_CONF);
    command.env(zygote::SOCKET, "0").stdin(Stdio::from(OwnedFd::from(inherited))).spawn()
}

impl Parent {
    async fn start(
        max_workers: usize,
        pre_fork: usize,
        declaration: UnixStream,
        memory: Arc<Memory>,
        binary: Option<&Path>,
    ) -> io::Result<Self> {
        let Some((slot_floor, _)) = slot_and_minimum(memory.query, memory.stack, memory.call, 0)
        else {
            return Err(Error::other("slot budget overflow"));
        };
        if memory.budget < slot_floor {
            return Err(Error::other(format!(
                "query memory {} bytes is below the {slot_floor} bytes required to start a worker; \
                 increase host or cgroup memory, or pass a larger --query-memory within available memory",
                memory.budget
            )));
        }
        let Some(initial) = charge(memory.query) else {
            return Err(Error::other("zygote memory charge overflow"));
        };
        let zygote_hold = memory.reserve(initial).await;
        let (socket, inherited) = UnixStream::pair()?;
        socket.set_nonblocking(true)?;
        let mut pipe = net::UnixStream::from_std(socket)?;
        let (grants_node, grants_zygote) = UnixStream::pair()?;
        grants_node.set_nonblocking(true)?;
        let mut grants_node = net::UnixStream::from_std(grants_node)?;
        let mut child = spawn_zygote(binary, &memory, inherited)?;
        let count = u32::try_from(max_workers).map_err(Error::other)?;
        let outcome = async {
            pass(&pipe, count, &[declaration.as_fd(), grants_zygote.as_fd()]).await?;
            let image = handshake(&mut pipe, &mut grants_node, &zygote_hold).await?;
            drop((declaration, grants_zygote, grants_node));
            let charges =
                reconcile_image(image, &memory, &zygote_hold, pre_fork, max_workers).await?;
            Ok::<_, Error>((image, charges))
        }
        .await;
        let (image, (warm_cost, admit_cost, warm_cap)) = match outcome {
            Ok(started) => started,
            Err(error) => {
                drop(pipe);
                let status = child.wait().await?;
                drop(zygote_hold);
                return Err(Error::other(format!(
                    "query zygote failed at startup ({status}): {error}"
                )));
            }
        };
        let workers = core::iter::repeat_with(|| None).take(max_workers).collect();
        Ok(Self {
            child,
            pipe,
            workers,
            cursor: 0,
            report_slot: [0; size_of::<u32>()],
            report_len: 0,
            image,
            warm_cost,
            admit_cost,
            warm_cap,
            zygote_hold,
            memory,
        })
    }

    fn has_pending_up(&self) -> bool {
        self.workers
            .iter()
            .any(|entry| entry.as_ref().is_some_and(|worker| worker.pending_up.is_some()))
    }

    async fn reclaim_warm(&mut self, skip: Option<usize>, deficit: usize) -> io::Result<bool> {
        let mut stopping: usize = 0;
        let mut killable: usize = 0;
        for (index, entry) in self.workers.iter().enumerate() {
            let Some(worker) = entry.as_ref() else { continue };
            if matches!(worker.state, Phase::Stopping) && worker.request.is_none() {
                stopping = stopping.saturating_add(worker.warm_hold.held());
            } else if skip != Some(index) && worker.is_warm() {
                killable = killable.saturating_add(worker.warm_hold.held());
            }
        }
        let available = stopping.saturating_add(killable);
        // Serving can reclaim a partial deficit before preempting an active worker.
        if available == 0 || (available < deficit && self.memory.serving_waiters() == 0) {
            return Ok(false);
        }
        let mut remaining = deficit.saturating_sub(stopping);
        for index in 0..self.workers.len() {
            if remaining == 0 {
                break;
            }
            if skip == Some(index) {
                continue;
            }
            let Some(Some(worker)) = self.workers.get_mut(index) else { continue };
            if !worker.is_warm() {
                continue;
            }
            remaining = remaining.saturating_sub(worker.warm_hold.held());
            worker.transition_to_stopping();
            self.kill(index).await?;
        }
        Ok(true)
    }

    async fn fork(
        &mut self,
        permit: OwnedSemaphorePermit,
        warm_hold: Reservation,
    ) -> io::Result<()> {
        let (index, entry) = self
            .workers
            .iter_mut()
            .enumerate()
            .find(|(_, worker)| worker.is_none())
            .ok_or(ErrorKind::InvalidData)?;
        let (grants_node, worker_grants) = UnixStream::pair()?;
        grants_node.set_nonblocking(true)?;
        let grants_node = net::UnixStream::from_std(grants_node)?;
        let slot = u32::try_from(index).map_err(Error::other)?;
        pass(&self.pipe, slot, &[worker_grants.as_fd()]).await?;
        *entry = Some(Worker {
            grants: grants_node,
            request: None,
            started: false,
            warm_hold,
            permit: Arc::new(permit),
            state: Phase::Warm,
            refusal: None,
            pending_up: None,
            grant_buf: [0_u8; shukuzo_allocator::MESSAGE_BYTES],
            grant_len: 0,
            grants_open: true,
        });
        Ok(())
    }

    async fn kill(&mut self, index: usize) -> io::Result<()> {
        self.pipe.write_u32_le(u32::try_from(index).map_err(Error::other)?).await
    }

    async fn admit(
        &mut self,
        index: usize,
        caller: oneshot::Sender<Call>,
        guard: Reservation,
    ) -> io::Result<Option<oneshot::Sender<Call>>> {
        let worker =
            self.workers.get_mut(index).and_then(Option::as_mut).ok_or(ErrorKind::InvalidData)?;
        let (node_calls, worker_calls) = UnixStream::pair()?;
        let grants = &worker.grants;
        let sent = grants
            .async_io(Interest::WRITABLE, || control::send_fd(grants, 1, worker_calls.as_fd()))
            .await;
        drop(worker_calls);
        if sent.is_err() {
            drop(guard);
            worker.transition_to_stopping();
            self.kill(index).await?;
            return Ok(Some(caller));
        }
        let (released_tx, released_rx) = oneshot::channel();
        let request = Arc::new(Request {
            socket: node_calls,
            slot: guard,
            permit: Arc::clone(&worker.permit),
            tracker: RequestTracker::new(Arc::clone(&self.memory), released_tx),
        });
        let (send, status) = oneshot::channel();
        worker.request = Some(Arc::clone(&request));
        worker.state = Phase::Serving { send, admitted: self.memory.next_admission() };
        let call = Call { request, status, released: released_rx };
        // reason: losing the caller drops its receiver and cancels the slot.
        caller.send(call).unwrap_or(());
        Ok(None)
    }

    async fn report(&mut self, slot: u32) -> io::Result<Option<ExitStatus>> {
        let index = usize::try_from(slot).map_err(Error::other)?;
        let entry = self.workers.get_mut(index).ok_or(ErrorKind::InvalidData)?;
        let worker = entry.as_mut().ok_or(ErrorKind::InvalidData)?;
        if !worker.started {
            worker.started = true;
            return Ok(None);
        }
        let status = ExitStatus::from_raw(self.pipe.read_i32_le().await?);
        let exited = entry.take().ok_or(ErrorKind::InvalidData)?;
        drop((exited.warm_hold, exited.permit));
        let Some(request) = exited.request else { return Ok(None) };
        request.release_worker();
        drop(request);
        let (send, preempted, refusal) = match exited.state {
            Phase::Serving { send, admitted: _ } => (send, false, exited.refusal),
            Phase::Preempting { send, refusal } => {
                let preempted = status.signal() == Some(libc::SIGKILL);
                let refusal = if preempted {
                    Some(exited.refusal.unwrap_or(refusal))
                } else {
                    exited.refusal
                };
                (send, preempted, refusal)
            }
            Phase::Stopping | Phase::Warm => return Ok(None),
        };
        // reason: a cancelled call has no receiver.
        send.send(Ending { status, refusal, preempted }).unwrap_or(());
        Ok(if !preempted && Abnormal::is_abnormal(status) { Some(status) } else { None })
    }

    async fn preempt_youngest(
        &mut self,
        needed: usize,
        deficit: usize,
    ) -> io::Result<PreemptOutcome> {
        if self.reclaim_warm(None, deficit).await? {
            return Ok(PreemptOutcome::Preempted);
        }
        let draining = self.workers.iter().flatten().any(|worker| !worker.is_live());
        if draining {
            return Ok(PreemptOutcome::Draining);
        }
        let mut youngest: Option<(usize, u64)> = None;
        for (index, entry) in self.workers.iter().enumerate() {
            let Some(worker) = entry.as_ref() else { continue };
            if let Phase::Serving { send: _, admitted } = worker.state
                && youngest.is_none_or(|(_, best)| admitted > best)
            {
                youngest = Some((index, admitted));
            }
        }
        let Some((index, _)) = youngest else { return Ok(PreemptOutcome::Empty) };
        let worker =
            self.workers.get_mut(index).and_then(Option::as_mut).ok_or(ErrorKind::InvalidData)?;
        let base = self.memory.stack + self.memory.call;
        let request = worker.request.as_ref().ok_or(ErrorKind::InvalidData)?;
        let Phase::Serving { send, admitted: _ } =
            core::mem::replace(&mut worker.state, Phase::Stopping)
        else {
            return Err(Error::from(ErrorKind::InvalidData));
        };
        let refusal = Refusal {
            held: request.slot.current_limit(worker.warm_hold.held(), base),
            needed,
            free: self.memory.free(),
            budget: self.memory.budget,
        };
        worker.state = Phase::Preempting { send, refusal };
        worker.pending_up = None;
        worker.grants_open = false;
        self.kill(index).await?;
        Ok(PreemptOutcome::Preempted)
    }

    async fn resolve_up(&mut self, index: usize, first: usize, second: usize) -> io::Result<()> {
        let attempt = {
            let worker =
                self.workers.get(index).and_then(Option::as_ref).ok_or(ErrorKind::InvalidData)?;
            try_worker_up(&self.memory, worker, first, second)
        };
        let Some(outcome) = attempt else { return Ok(()) };
        let answer = match outcome {
            Ok(granted) => granted,
            Err(refusal) => {
                let deficit = self.up_deficit(index, first);
                if let Some(deficit) = deficit
                    && self.reclaim_warm(None, deficit).await?
                {
                    if let Some(Some(worker)) = self.workers.get_mut(index) {
                        worker.pending_up = Some((first, second));
                    }
                    return Ok(());
                }
                if let Some(Some(worker)) = self.workers.get_mut(index) {
                    let _ = worker.refusal.get_or_insert(refusal);
                }
                0
            }
        };
        let worker =
            self.workers.get_mut(index).and_then(Option::as_mut).ok_or(ErrorKind::InvalidData)?;
        if write_reply(&worker.grants, answer).await.is_err() {
            worker.transition_to_stopping();
            self.kill(index).await?;
        }
        Ok(())
    }

    fn up_deficit(&self, index: usize, needed: usize) -> Option<usize> {
        let worker = self.workers.get(index)?.as_ref()?;
        let base = self.memory.stack + self.memory.call;
        let needed_cost = base.checked_add(needed).and_then(charge)?;
        if needed_cost > self.memory.budget {
            return None;
        }
        let held = worker.warm_hold.held() + worker.request.as_ref()?.slot.held();
        let delta = needed_cost.checked_sub(held)?;
        let deficit = delta.saturating_sub(self.memory.free());
        if deficit > 0 { Some(deficit) } else { None }
    }

    async fn flush_pending_ups(&mut self) -> io::Result<()> {
        for index in 0..self.workers.len() {
            if self.memory.serving_waiters() > 0 {
                break;
            }
            let pending = self
                .workers
                .get_mut(index)
                .and_then(Option::as_mut)
                .and_then(|worker| worker.pending_up.take());
            let Some((first, second)) = pending else { continue };
            self.resolve_up(index, first, second).await?;
        }
        Ok(())
    }

    async fn handle_idle(&mut self, index: usize, reuse: Reuse) -> io::Result<()> {
        let warm = count_warm(&self.workers);
        let worker =
            self.workers.get_mut(index).and_then(Option::as_mut).ok_or(ErrorKind::InvalidData)?;
        let room = reuse == Reuse::Allowed && warm < self.warm_cap && worker.refusal.is_none();
        if room
            && let Phase::Serving { send: sender, admitted: _ } = &worker.state
            && !sender.is_closed()
        {
            let Phase::Serving { send, admitted: _ } =
                core::mem::replace(&mut worker.state, Phase::Warm)
            else {
                return Err(Error::from(ErrorKind::InvalidData));
            };
            let request = worker.request.take().ok_or(ErrorKind::InvalidData)?;
            request.release_worker();
            drop(request);
            let ending =
                Ending { status: ExitStatus::from_raw(0), refusal: None, preempted: false };
            // reason: the caller may have cancelled after the idle report.
            send.send(ending).unwrap_or(());
            return Ok(());
        }
        worker.grants_open = false;
        if write_bytes(&worker.grants, &[0]).await.is_err() {
            worker.transition_to_stopping();
            self.kill(index).await?;
        }
        Ok(())
    }

    async fn handle(&mut self, command: Action, reuse: Reuse) -> io::Result<()> {
        let index = match command {
            Action::Settle { index, op: shukuzo_allocator::OP_IDLE, first: _, second: _ } => {
                return self.handle_idle(index, reuse).await;
            }
            Action::Settle { index, op: shukuzo_allocator::OP_UP, first, second } => {
                if self.memory.serving_waiters() > 0 {
                    if let Some(Some(worker)) = self.workers.get_mut(index) {
                        worker.pending_up = Some((first, second));
                    }
                    return Ok(());
                }
                return self.resolve_up(index, first, second).await;
            }
            Action::Settle { index, op: shukuzo_allocator::OP_DOWN, first, second: _ } => {
                let worker = self
                    .workers
                    .get_mut(index)
                    .and_then(Option::as_mut)
                    .ok_or(ErrorKind::InvalidData)?;
                if let Some(answer) = handle_worker_down(&self.memory, worker, first)
                    && write_reply(&worker.grants, answer).await.is_ok()
                {
                    return Ok(());
                }
                index
            }
            Action::Kill(index) | Action::Settle { index, op: _, first: _, second: _ } => index,
        };
        if let Some(Some(worker)) = self.workers.get_mut(index) {
            worker.transition_to_stopping();
        }
        self.kill(index).await?;
        Ok(())
    }

    async fn finish(mut self) -> io::Result<ExitStatus> {
        drop(self.pipe);
        let status = self.child.wait().await?;
        drop(self.zygote_hold);
        for worker in self.workers.into_iter().flatten() {
            if let Some(active) = &worker.request {
                drop(active.socket.shutdown(Shutdown::Write));
            }
            // Only the grant socket stays open across calls until the orphan exits.
            closed(&worker.grants.into_std()?).await?;
            if let Some(active) = worker.request {
                active.release_worker();
            }
        }
        Ok(status)
    }

    async fn retire(
        mut self,
        mut preempt: Option<mpsc::Receiver<PreemptRequest>>,
    ) -> io::Result<Vec<ExitStatus>> {
        let drained = self.drain(&mut preempt).await;
        let status = self.finish().await?;
        if !status.success() {
            return Err(Error::other(format!("query zygote ended with {status}")));
        }
        drained
    }

    async fn drain(
        &mut self,
        preempt: &mut Option<mpsc::Receiver<PreemptRequest>>,
    ) -> io::Result<Vec<ExitStatus>> {
        let mut abnormal = Vec::new();
        for index in 0..self.workers.len() {
            let Some(Some(worker)) = self.workers.get_mut(index) else { continue };
            if worker.is_warm() {
                worker.transition_to_stopping();
                self.kill(index).await?;
            }
        }
        let memory = Arc::clone(&self.memory);
        // Bound: each exit removes one slot and no slot is refilled here.
        while self.workers.iter().any(Option::is_some) {
            let notified = memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if memory.serving_waiters() == 0 {
                self.flush_pending_ups().await?;
            }
            tokio::select! {
                Some(request) = next_preempt(preempt) => {
                    let outcome = self.preempt_youngest(request.needed, request.deficit).await?;
                    // reason: caller may have cancelled while waiting for preemption.
                    request.reply.send(outcome).unwrap_or(());
                }
                command = action(&mut self.workers, &mut self.cursor) => {
                    self.handle(command, Reuse::Forbidden).await?;
                }
                slot = read_slot(&mut self.pipe, &mut self.report_slot, &mut self.report_len) => {
                    if let Some(status) = self.report(slot?).await? {
                        abnormal.push(status);
                    }
                }
                () = &mut notified => {}
            }
        }
        Ok(abnormal)
    }
}

async fn next_preempt(
    preempt: &mut Option<mpsc::Receiver<PreemptRequest>>,
) -> Option<PreemptRequest> {
    match preempt {
        Some(receiver) => receiver.recv().await,
        None => future::pending().await,
    }
}

async fn forward_preempt(
    retiring_preempt: &mut Option<mpsc::Sender<PreemptRequest>>,
    request: PreemptRequest,
) {
    if let Some(sender) = retiring_preempt {
        match sender.send(request).await {
            Ok(()) => return,
            Err(failed) => {
                *retiring_preempt = None;
                // reason: retiring parent ended; caller receives Empty below.
                failed.0.reply.send(PreemptOutcome::Empty).unwrap_or(());
                return;
            }
        }
    }
    // reason: no active or retiring SQL parent exists to preempt.
    request.reply.send(PreemptOutcome::Empty).unwrap_or(());
}

fn count_warm(workers: &[Option<Worker>]) -> usize {
    workers.iter().filter(|worker| worker.as_ref().is_some_and(Worker::is_warm)).count()
}

fn count_live(workers: &[Option<Worker>]) -> usize {
    workers.iter().filter(|worker| worker.as_ref().is_some_and(Worker::is_live)).count()
}

fn record_retiring<W: Write>(
    outcome: Result<io::Result<Vec<ExitStatus>>, tokio::task::JoinError>,
    abnormal: &mut Abnormal,
    output: &mut W,
) -> io::Result<()> {
    match outcome.map_err(Error::other).and_then(core::convert::identity) {
        Ok(statuses) => abnormal.record_all(&statuses, output),
        Err(error) => writeln!(output, "retiring query workers stopped: {error}"),
    }
}

impl Started {
    fn new(memory: &Memory, parent: &Parent, max_workers: usize) -> Self {
        Self {
            budget: memory.budget,
            image: parent.image,
            pool: memory.free(),
            max_workers,
            stack_bytes: memory.stack,
        }
    }
}

async fn wait_stopped(stop: &mut Option<watch::Receiver<bool>>) {
    match stop {
        Some(stop) => match stop.wait_for(|stopped| *stopped).await {
            Ok(_) | Err(_) => {}
        },
        None => future::pending().await,
    }
}

impl<K> Supervisor<K> {
    /// Launch zygotes from `binary` instead of the current executable.
    #[must_use]
    pub fn with_binary(mut self, binary: PathBuf) -> Self {
        self.binary = Some(binary);
        self
    }

    /// Stop supervising cleanly when `stop` becomes `true` without respawning or logging exits.
    #[must_use]
    pub fn with_stop(mut self, stop: watch::Receiver<bool>) -> Self {
        self.stop = Some(stop);
        self
    }

    /// Start the initial zygote, validating the budget and platform limits before serving.
    pub async fn start<F: FnMut(&K) -> io::Result<UnixStream>>(
        mut self,
        mut load: F,
    ) -> io::Result<(Started, Running<K>)> {
        let declaration = load(&self.key.borrow_and_update())?;
        let parent = Parent::start(
            self.max_workers,
            self.pre_fork,
            declaration,
            Arc::clone(&self.memory),
            self.binary.as_deref(),
        )
        .await?;
        let started = Started::new(&self.memory, &parent, self.max_workers);
        Ok((started, Running { supervisor: self, parent }))
    }

    fn is_stopped(&self) -> bool {
        self.stop.as_ref().is_some_and(|stop| *stop.borrow())
    }

    async fn handle_preempt(
        parent: &mut Parent,
        retiring_preempt: &mut Option<mpsc::Sender<PreemptRequest>>,
        request: PreemptRequest,
    ) -> io::Result<()> {
        let outcome = parent.preempt_youngest(request.needed, request.deficit).await?;
        if outcome == PreemptOutcome::Empty && retiring_preempt.is_some() {
            forward_preempt(retiring_preempt, request).await;
        } else {
            // reason: caller may have cancelled while waiting for preemption.
            request.reply.send(outcome).unwrap_or(());
        }
        Ok(())
    }

    fn can_fork(&self, parent: &Parent) -> bool {
        if parent.has_pending_up() {
            return false;
        }
        let warm = count_warm(&parent.workers);
        let live = count_live(&parent.workers);
        if self.pending.is_some() && warm == 0 {
            return self.memory.free() >= parent.warm_cost + parent.admit_cost;
        }
        if live >= parent.warm_cap {
            return false;
        }
        let min_free = if live == warm {
            parent.warm_cost + parent.admit_cost
        } else {
            parent.warm_cost.saturating_mul(2)
        };
        self.memory.free() >= min_free
    }

    async fn try_admit_pending(
        pending: &mut Option<oneshot::Sender<Call>>,
        memory: &Arc<Memory>,
        parent: &mut Parent,
    ) -> io::Result<bool> {
        if pending.is_none() || parent.has_pending_up() {
            return Ok(false);
        }
        let Some(index) = parent
            .workers
            .iter()
            .position(|worker| worker.as_ref().is_some_and(Worker::is_waiting))
        else {
            return Ok(false);
        };
        match memory.try_reserve(parent.admit_cost) {
            Reserve::Taken(guard) => {
                let caller = pending.take().ok_or(ErrorKind::InvalidData)?;
                *pending = parent.admit(index, caller, guard).await?;
                Ok(true)
            }
            Reserve::Refused(free) => {
                let deficit = parent.admit_cost.saturating_sub(free);
                let _ = parent.reclaim_warm(Some(index), deficit).await?;
                Ok(false)
            }
        }
    }

    async fn serve<W: Write + Send>(
        &mut self,
        permits: &Arc<Semaphore>,
        parent: &mut Parent,
        retiring: &mut JoinSet<io::Result<Vec<ExitStatus>>>,
        retiring_preempt: &mut Option<mpsc::Sender<PreemptRequest>>,
        abnormal: &mut Abnormal,
        output: &mut W,
    ) -> io::Result<bool> {
        // Bound: consume one event per pass until shutdown, replacement or a new declaration.
        loop {
            if self.is_stopped() {
                return Ok(false);
            }
            // A request after publication belongs to the new generation.
            let changed = matches!(self.key.has_changed(), Ok(true));
            if changed && retiring.is_empty() {
                return Ok(true);
            }
            if self.pending.as_ref().is_some_and(oneshot::Sender::is_closed) {
                self.pending = None;
            }
            let notified = self.memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.memory.serving_waiters() == 0 {
                parent.flush_pending_ups().await?;
            }
            let open = !changed && self.memory.serving_waiters() == 0;
            if open && Self::try_admit_pending(&mut self.pending, &self.memory, parent).await? {
                continue;
            }
            let reuse =
                if open && !parent.has_pending_up() { Reuse::Allowed } else { Reuse::Forbidden };
            let can_fork = open && self.can_fork(parent);
            tokio::select! {
                biased;
                () = wait_stopped(&mut self.stop) => return Ok(false),
                Some(request) = self.preempt.recv() => {
                    Self::handle_preempt(parent, retiring_preempt, request).await?;
                }
                Some(previous) = retiring.join_next(), if !retiring.is_empty() => {
                    *retiring_preempt = None;
                    record_retiring(previous, abnormal, output)?;
                }
                update = self.key.changed(), if retiring.is_empty() => return Ok(update.is_ok()),
                command = action(&mut parent.workers, &mut parent.cursor) => {
                    parent.handle(command, reuse).await?;
                }
                slot = read_slot(&mut parent.pipe, &mut parent.report_slot, &mut parent.report_len) => {
                    if let Some(status) = parent.report(slot?).await? {
                        abnormal.record(status, output)?;
                    }
                }
                permit = Arc::clone(permits).acquire_owned(), if can_fork => {
                    if let Reserve::Taken(guard) = self.memory.try_reserve(parent.warm_cost) {
                        parent.fork(permit.map_err(Error::other)?, guard).await?;
                    }
                }
                request = self.requests.recv(), if self.pending.is_none() => {
                    let Some(request) = request else { return Ok(false) };
                    if !request.is_closed() {
                        self.pending = Some(request);
                    }
                }
                () = closed_sender(&mut self.pending), if self.pending.is_some() => {
                    self.pending = None;
                }
                () = &mut notified => {}
            }
        }
    }
}

impl<K> Running<K> {
    /// Drive the started zygote and every subsequent declaration generation until shutdown.
    /// Calls `on_started` whenever a replacement zygote generation finishes starting.
    pub async fn run<
        F: FnMut(&K) -> io::Result<UnixStream>,
        G: FnMut(&Started),
        W: Write + Send,
    >(
        mut self,
        mut load: F,
        mut on_started: G,
        output: &mut W,
    ) -> io::Result<()> {
        let permits = Arc::new(Semaphore::new(self.supervisor.max_workers));
        let mut retiring = JoinSet::new();
        let mut retiring_preempt: Option<mpsc::Sender<PreemptRequest>> = None;
        let mut abnormal = Abnormal::default();
        let mut parent = self.parent;
        // Bound: each generation ends on shutdown, a key change or loss of the control connection.
        loop {
            match self
                .supervisor
                .serve(
                    &permits,
                    &mut parent,
                    &mut retiring,
                    &mut retiring_preempt,
                    &mut abnormal,
                    output,
                )
                .await
            {
                Ok(true) => {
                    let (tx, rx) = mpsc::channel(4);
                    retiring_preempt = Some(tx);
                    let _ = retiring.spawn(parent.retire(Some(rx)));
                }
                Ok(false) => {
                    let stopped = parent.retire(None).await;
                    if let Some(previous) = retiring.join_next().await {
                        abnormal.record_all(&previous??, output)?;
                    }
                    abnormal.record_all(&stopped?, output)?;
                    return Ok(());
                }
                Err(error) => {
                    let status = parent.finish().await?;
                    if self.supervisor.is_stopped() {
                        return Ok(());
                    }
                    writeln!(output, "query zygote stopped ({status}): {error}")?;
                }
            }
            if self.supervisor.is_stopped() {
                return Ok(());
            }
            let declaration = load(&self.supervisor.key.borrow_and_update())?;
            let start = Parent::start(
                self.supervisor.max_workers,
                self.supervisor.pre_fork,
                declaration,
                Arc::clone(&self.supervisor.memory),
                self.supervisor.binary.as_deref(),
            );
            tokio::pin!(start);
            // Bound: handles preemption messages until the single `Parent::start` future finishes.
            loop {
                tokio::select! {
                    biased;
                    () = wait_stopped(&mut self.supervisor.stop) => return Ok(()),
                    started = &mut start => {
                        parent = started?;
                        break;
                    }
                    Some(request) = self.supervisor.preempt.recv() => {
                        forward_preempt(&mut retiring_preempt, request).await;
                    }
                }
            }
            let started =
                Started::new(&self.supervisor.memory, &parent, self.supervisor.max_workers);
            on_started(&started);
        }
    }
}
