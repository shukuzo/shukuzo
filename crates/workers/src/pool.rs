//! One query memory pool shared across workers, with CPU-bounded concurrency and pre-fork burst.

use core::future;
use core::num::NonZero;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::task::{Context, Poll, ready};
use core::time::Duration;
use std::collections::BTreeMap;
use std::io::{self, Error, ErrorKind, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;

use rustix::process::{self, Pid, Resource, Rlimit, Signal};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, Interest};
use tokio::net;
use tokio::process::{Child, Command};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::socket::{CallSocket, DontWaitSocket};
use crate::zygote;

/// Maximum workers alive at once per available CPU.
pub const PER_CORE: usize = 32;

/// Upper bound on how long the serving process waits for a grant exchange before refusing.
const SERVING_UP_TIMEOUT: Duration = Duration::from_secs(10);

/// Minimum retry delay after a zygote reload or serving-child respawn failure.
pub(crate) const MIN_BACKOFF: Duration = Duration::from_millis(100);

/// Maximum retry delay after repeated reload or respawn failures.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Doubles a retry backoff delay up to [`MAX_BACKOFF`].
pub(crate) fn next_backoff(delay: Duration) -> Duration {
    delay.saturating_mul(2).min(MAX_BACKOFF)
}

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

pub(crate) const PAGE_ENTRIES: usize = 512;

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

    /// Grows a loading zygote's part to `needed`, or returns `0` if the pool refuses it.
    async fn grow(&self, asks: &mpsc::Sender<LoadAsk>, needed: usize) -> io::Result<usize> {
        let cost = charge(needed).ok_or(ErrorKind::InvalidData)?;
        let bytes = cost.checked_sub(self.held()).ok_or(ErrorKind::InvalidData)?;
        if cost > self.memory.budget {
            return Ok(0);
        }
        Ok(match LoadAsk::granted(asks, bytes).await {
            Some(guard) => {
                self.absorb(guard);
                needed
            }
            None => 0,
        })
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
    #[expect(
        clippy::disallowed_types,
        reason = "ensures active_requests decrements once across reap release and final Request drop"
    )]
    active: AtomicBool,
    #[expect(dead_code, reason = "closes after the last request owner returns the slot charge")]
    released: oneshot::Sender<()>,
}

impl RequestTracker {
    fn new(memory: Arc<Memory>, released: oneshot::Sender<()>) -> Self {
        // reason: tracks live SQL request guards so serving priority waits only while one exists.
        let _ = memory.active_requests.fetch_add(1, Ordering::AcqRel);
        #[expect(
            clippy::disallowed_types,
            reason = "tracks whether this request still holds pool bytes"
        )]
        let active = AtomicBool::new(true);
        Self { memory, active, released }
    }

    fn deactivate(&self) {
        // reason: runs after slot bytes return so every released byte is already visible.
        if self.active.swap(false, Ordering::AcqRel) {
            // reason: pairs with RequestTracker::new and synchronizes with ServingReservation::up.
            let _ = self.memory.active_requests.fetch_sub(1, Ordering::AcqRel);
            self.memory.freed.notify_waiters();
        }
    }
}

impl Drop for RequestTracker {
    fn drop(&mut self) {
        self.deactivate();
    }
}

/// One call's worker, pool charge and worker place, held until both sides finish.
pub struct Request {
    calls: Arc<DontWaitSocket>,
    slot: Reservation,
    #[expect(dead_code, reason = "keeps the worker place held until both sides finish")]
    permit: Arc<OwnedSemaphorePermit>,
    /// Dropped last so slot bytes return before `active_requests` decrements.
    tracker: RequestTracker,
}

impl CallSocket for Request {
    fn calls(&self) -> &DontWaitSocket {
        &self.calls
    }
}

impl Request {
    /// The blocking socket for the call's store requests and replies.
    pub fn socket(&self) -> &UnixStream {
        self.calls.blocking()
    }

    fn release_worker(&self) {
        self.slot.release(self.slot.held().saturating_sub(self.slot.memory.call_cost));
    }

    fn release_all(&self) {
        self.slot.release(self.slot.held());
        self.tracker.deactivate();
    }
}

/// Dropping `status` terminates the worker. Keep `request` while serving a read; `released`
/// resolves once both sides have dropped `request` and returned every pool byte.
pub struct Call {
    /// Monotonic admission order assigned by the pool, preserved across preemption retries.
    pub admitted: u64,
    /// The node's share of the slot.
    pub request: Arc<Request>,
    /// Gives the worker's socket back once its last word on the call is read. Dropped before that,
    /// it ends the socket and with it the worker.
    pub returned: oneshot::Sender<()>,
    /// The worker's raw exit or signal. Closed if cancelled or if the zygote died.
    pub status: oneshot::Receiver<Ending>,
    /// Resolves after the last [`Request`] drops and its reservation bytes return to the pool.
    pub released: oneshot::Receiver<()>,
}

struct Acquire {
    admitted: Option<u64>,
    reply: oneshot::Sender<Call>,
}

/// Requests from the node's Flight service and finalized head observer.
pub struct Pool<K> {
    requests: mpsc::Sender<Acquire>,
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

    /// The program that the serving child runs.
    #[must_use]
    pub fn image(&self) -> &Path {
        &self.memory.image
    }

    /// Initial writable data floor passed to the serving child (`RLIMIT_DATA` soft limit).
    #[must_use]
    pub fn query_bytes(&self) -> usize {
        self.memory.query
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
    /// Returns the writable memory grant currently held by the serving child.
    #[must_use]
    pub fn granted_bytes(&self) -> usize {
        self.reservation.current_limit(0, 0)
    }

    /// Grows the serving child's grant to `wanted` (falling back to `needed`), preempting the
    /// youngest active SQL statement workers whenever the pool lacks room.
    ///
    /// Returns `0` when `needed` exceeds the non-zygote budget, cannot fit after every SQL
    /// statement worker is gone, or cannot be satisfied within [`SERVING_UP_TIMEOUT`].
    pub async fn up(&self, needed: usize, wanted: usize) -> usize {
        self.up_within(needed, wanted, SERVING_UP_TIMEOUT).await
    }

    /// Grows the serving child's grant to `wanted` (falling back to `needed`) using only
    /// immediately free pool bytes, never waiting or preempting SQL workers.
    #[must_use]
    pub fn try_up(&self, needed: usize, wanted: usize) -> usize {
        let Some(needed_cost) = charge(needed) else { return 0 };
        if needed_cost > self.reservation.memory.budget {
            return 0;
        }
        self.reservation.try_up(0, 0, needed, wanted).unwrap_or(0)
    }

    /// Lowers the serving child's grant to `target`, releasing freed bytes back to the pool.
    pub fn down(&self, target: usize) -> io::Result<usize> {
        self.reservation.down(0, 0, target)
    }

    async fn up_within(&self, needed: usize, wanted: usize, timeout: Duration) -> usize {
        let Some(needed_cost) = charge(needed) else { return 0 };
        if let Ok(granted) = self.reservation.try_up(0, 0, needed, wanted) {
            return granted;
        }
        let active_zygote = self.reservation.memory.active_zygote_bytes();
        if needed_cost > self.reservation.memory.budget.saturating_sub(active_zygote) {
            return 0;
        }
        let _waiter_guard = ServingWaiter::enter(Arc::clone(&self.reservation.memory));
        tokio::select! {
            biased;
            granted = self.wait_up_loop(needed, wanted, needed_cost) => granted,
            () = tokio::time::sleep(timeout) => 0,
        }
    }

    async fn wait_up_loop(&self, needed: usize, wanted: usize, needed_cost: usize) -> usize {
        // Bound: each pass either satisfies the grant, preempts one SQL worker, waits for a
        // draining SQL worker/request/zygote to release its bytes, or refuses once none remain.
        loop {
            let notified = self.reservation.memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Ok(granted) = self.reservation.try_up(0, 0, needed, wanted) {
                return granted;
            }
            let active_zygote = self.reservation.memory.active_zygote_bytes();
            if needed_cost > self.reservation.memory.budget.saturating_sub(active_zygote) {
                return 0;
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
            let missing = needed.saturating_sub(self.granted_bytes());
            match self.reservation.memory.preempt_one(missing, deficit).await {
                PreemptOutcome::Preempted | PreemptOutcome::Draining => {
                    notified.await;
                }
                PreemptOutcome::Empty => {
                    let remaining_requests = self.reservation.memory.active_requests();
                    if let Ok(granted) = self.reservation.try_up(0, 0, needed, wanted) {
                        return granted;
                    }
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
}

impl<K: PartialEq> Pool<K> {
    /// Await an admitted worker. Passing a prior admission number preserves admission order across
    /// preemption retries when it is in `1..=latest`; dropping the future withdraws the request.
    pub async fn acquire(&self, admitted: Option<u64>) -> Option<Call> {
        let (reply, receive) = oneshot::channel();
        self.requests.send(Acquire { admitted, reply }).await.ok()?;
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
    requests: mpsc::Receiver<Acquire>,
    pending: Option<Acquire>,
    key: watch::Receiver<K>,
    max_workers: usize,
    permits: Arc<Semaphore>,
    pre_fork: usize,
    memory: Arc<Memory>,
    binary: Option<PathBuf>,
    preempt: mpsc::Receiver<PreemptRequest>,
    load_asks: (mpsc::Sender<LoadAsk>, mpsc::Receiver<LoadAsk>),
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

/// Bytes the next generation asks for, which it gets once nobody else waits for any.
struct LoadAsk {
    bytes: usize,
    grant: oneshot::Sender<Reservation>,
}

impl LoadAsk {
    /// Waits for `bytes`, or returns `None` if they are refused.
    async fn granted(asks: &mpsc::Sender<Self>, bytes: usize) -> Option<Reservation> {
        let (grant, granted) = oneshot::channel();
        asks.send(Self { bytes, grant }).await.ok()?;
        granted.await.ok()
    }
}

struct Memory {
    /// The running program, which every child runs too.
    image: PathBuf,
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
        reason = "tracks the serving zygote's bytes so impossible asks are refused before preemption"
    )]
    active_zygote_bytes: AtomicUsize,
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
            image: shukuzo_platform::process::own_image()?,
            budget: limits.query_memory,
            query: limits.query_bytes,
            stack: limits.stack_bytes,
            call: limits.call_bytes,
            call_cost,
            remaining: AtomicUsize::new(limits.query_memory),
            serving_waiters: AtomicUsize::new(0),
            active_requests: AtomicUsize::new(0),
            active_zygote_bytes: AtomicUsize::new(0),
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
        // reason: synchronizes with RequestTracker creation and deactivation.
        self.active_requests.load(Ordering::Acquire)
    }

    fn active_zygote_bytes(&self) -> usize {
        // reason: synchronizes with the change of the serving generation.
        self.active_zygote_bytes.load(Ordering::Acquire)
    }

    fn publish_zygote(&self, bytes: usize) {
        // reason: only the supervisor changes the generation that serves.
        self.active_zygote_bytes.store(bytes, Ordering::Release);
    }

    fn admitted(&self) -> u64 {
        // reason: only the supervisor that admits statements compares these numbers.
        self.admissions.load(Ordering::Relaxed)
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

    /// What a zygote starts with.
    fn zygote_cost(&self) -> io::Result<usize> {
        let Some((slot_floor, _)) = slot_and_minimum(self.query, self.stack, self.call, 0) else {
            return Err(Error::other("slot budget overflow"));
        };
        if self.budget < slot_floor {
            return Err(Error::other(format!(
                "query memory {} bytes is below the {slot_floor} bytes required to start a worker; \
                 increase host or cgroup memory, or pass a larger --query-memory within available memory",
                self.budget
            )));
        }
        let Some(cost) = charge(self.query) else {
            return Err(Error::other("zygote memory charge overflow"));
        };
        Ok(cost)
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
}

/// Size the worker population once, before launching the zygote.
pub fn channel<K>(limits: &Limits, initial: K) -> io::Result<(Pool<K>, Supervisor<K>)> {
    let max_workers = max_workers(limits.cpus);
    let pre_fork = limits.pre_fork.min(max_workers);
    let (preempt_tx, preempt_rx) = mpsc::channel(4);
    let memory = Memory::try_new(limits, Some(preempt_tx))?;
    // A child's main stack grows as far as this process allowed when it started the child.
    let stack = Some(u64::try_from(limits.stack_bytes).map_err(Error::other)?);
    let inherited = process::getrlimit(Resource::Stack);
    process::setrlimit(Resource::Stack, Rlimit { current: stack, maximum: inherited.maximum })?;
    let (requests, receiver) = mpsc::channel(max_workers);
    let (key, changes) = watch::channel(initial);
    let supervisor = Supervisor {
        requests: receiver,
        pending: None,
        key: changes,
        max_workers,
        permits: Arc::new(Semaphore::new(max_workers)),
        pre_fork,
        memory: Arc::clone(&memory),
        binary: None,
        preempt: preempt_rx,
        load_asks: mpsc::channel(1),
        stop: None,
    };
    Ok((Pool { requests, key, memory }, supervisor))
}

enum Phase {
    Warm,
    Serving {
        send: oneshot::Sender<Ending>,
        admitted: u64,
        /// The caller's word that it reads the worker's socket no more, until it came.
        returned: Option<oneshot::Receiver<()>>,
    },
    Preempting {
        send: oneshot::Sender<Ending>,
        refusal: Refusal,
    },
    Stopping,
}

/// A statement's ask for more memory, kept until it is answered.
#[derive(Clone, Copy)]
struct Ask {
    needed: usize,
    wanted: usize,
    /// The youngest statement admitted when it was made.
    admitted: u64,
}

struct Worker {
    /// What forked it.
    zygote: Pid,
    calls: Arc<DontWaitSocket>,
    grants: net::UnixStream,
    request: Option<Arc<Request>>,
    /// The worker's ends of both sockets, kept until the zygote reports the fork: Darwin drops a
    /// socket whose last open descriptor closes before the peer has received it.
    passed: Option<[UnixStream; 2]>,
    warm_hold: Reservation,
    permit: Arc<OwnedSemaphorePermit>,
    state: Phase,
    refusal: Option<Refusal>,
    ask: Option<Ask>,
    grant_buf: [u8; shukuzo_allocator::MESSAGE_BYTES],
    grant_len: usize,
    /// Whether its asks are read. Not once it is killed, and then its bytes are about to return.
    grants_open: bool,
}

impl Worker {
    fn end_calls(&self, how: Shutdown) {
        // reason: the worker may have closed its end already.
        self.calls.blocking().shutdown(how).unwrap_or(());
    }

    const fn is_waiting(&self) -> bool {
        self.passed.is_none() && self.is_warm()
    }

    const fn is_warm(&self) -> bool {
        matches!(self.state, Phase::Warm)
    }

    fn transition_to_stopping(&mut self) {
        self.ask = None;
        self.state = Phase::Stopping;
    }
}

/// A started child, which leads its own process group.
#[clippy::has_significant_drop]
struct Leader {
    child: Child,
    group: Pid,
}

impl Drop for Leader {
    /// Ends what the leader forked, which can outlive it.
    fn drop(&mut self) {
        match process::kill_process_group(self.group, Signal::KILL) {
            // reason: the group is gone, or only its ended leader is left.
            Ok(()) | Err(_) => {}
        }
    }
}

/// A zygote, which forks the workers that know its declarations.
struct Parent {
    zygote: Leader,
    pipe: net::UnixStream,
    report_slot: [u8; size_of::<u32>()],
    report_len: usize,
    image: usize,
    warm_cost: usize,
    admit_cost: usize,
    warm_cap: usize,
    hold: Arc<Reservation>,
}

const _: () = assert!(size_of::<Parent>() <= 512, "a generation moves when it retires");

async fn pass(pipe: &net::UnixStream, value: u32, rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    pipe.async_io(Interest::WRITABLE, || {
        shukuzo_platform::socket::send(pipe, &value.to_le_bytes(), rights)
    })
    .await
}

pub(crate) async fn write_reply(stream: &mut net::UnixStream, value: usize) -> io::Result<()> {
    stream.write_u64_le(u64::try_from(value).map_err(Error::other)?).await
}

fn poll_slot(parent: &mut Parent, context: &mut Context<'_>) -> Poll<io::Result<u32>> {
    // Bound: reads at most the bytes of one slot number per ready turn.
    while let Some(rest) = parent.report_slot.get_mut(parent.report_len..)
        && !rest.is_empty()
    {
        ready!(parent.pipe.poll_read_ready(context))?;
        match parent.pipe.try_read(rest) {
            Ok(0) => return Poll::Ready(Err(Error::from(ErrorKind::UnexpectedEof))),
            Ok(read) => parent.report_len += read,
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => return Poll::Ready(Err(error)),
        }
    }
    parent.report_len = 0;
    Poll::Ready(Ok(u32::from_le_bytes(parent.report_slot)))
}

enum Action {
    Kill(usize),
    /// The worker closed its grants, as a dying one does. Its exit report ends the call.
    Ended(usize),
    Returned(usize),
    Settle {
        index: usize,
        op: u8,
        first: usize,
        second: usize,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reuse {
    Allowed,
    Forbidden,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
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
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            // Dying with a call unread resets the socket.
            Ok(0) | Err(_) => return Poll::Ready(Action::Ended(index)),
            Ok(read) => {
                worker.grant_len += read;
                if worker.grant_len == shukuzo_allocator::MESSAGE_BYTES {
                    worker.grant_len = 0;
                    let shukuzo_allocator::GrantMessage { op, first, second } =
                        shukuzo_allocator::decode_message(&worker.grant_buf);
                    return Poll::Ready(Action::Settle { index, op, first, second });
                }
            }
        }
    }
}

fn poll_worker(worker: &mut Worker, index: usize, context: &mut Context<'_>) -> Poll<Action> {
    let Phase::Serving { send, admitted: _, returned } = &mut worker.state else {
        return Poll::Pending;
    };
    if send.poll_closed(context).is_ready() {
        return Poll::Ready(Action::Kill(index));
    }
    if let Some(receiver) = returned
        && let Poll::Ready(word) = Pin::new(receiver).poll(context)
    {
        *returned = None;
        if word.is_ok() {
            return Poll::Ready(Action::Returned(index));
        }
        worker.end_calls(Shutdown::Both);
    }
    if !worker.grants_open || worker.ask.is_some() {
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

/// The next slot one of the zygotes reports on.
async fn reported(retiring: &mut [Parent], serving: &mut Option<Parent>) -> (Pid, io::Result<u32>) {
    future::poll_fn(|context| {
        for parent in retiring.iter_mut().chain(&mut *serving) {
            if let Poll::Ready(slot) = poll_slot(parent, context) {
                return Poll::Ready((parent.zygote.group, slot));
            }
        }
        Poll::Pending
    })
    .await
}

async fn closed_sender(pending: &mut Option<Acquire>) {
    match pending {
        Some(pending) => pending.reply.closed().await,
        None => future::pending().await,
    }
}

async fn handle_zygote_message(
    pipe: &mut net::UnixStream,
    hold: &Reservation,
    asks: &mpsc::Sender<LoadAsk>,
    message: &[u8; shukuzo_allocator::MESSAGE_BYTES],
) -> io::Result<usize> {
    let shukuzo_allocator::GrantMessage { op, first, second: _ } =
        shukuzo_allocator::decode_message(message);
    match op {
        shukuzo_allocator::OP_UP => {
            let mut probe = [0_u8; 1];
            tokio::select! {
                granted = hold.grow(asks, first) => granted,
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
        shukuzo_allocator::OP_DOWN => hold.down(0, 0, first),
        _ => Err(Error::from(ErrorKind::InvalidData)),
    }
}

async fn handshake(
    pipe: &mut net::UnixStream,
    grants: &mut net::UnixStream,
    hold: &Reservation,
    asks: &mpsc::Sender<LoadAsk>,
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
                    let answer = handle_zygote_message(pipe, hold, asks, &grant_buf).await?;
                    write_reply(grants, answer).await?;
                }
            }
        }
    }
    usize::try_from(u64::from_le_bytes(ready)).map_err(Error::other)
}

async fn reconcile_image(
    image: usize,
    hold: &Reservation,
    asks: &mpsc::Sender<LoadAsk>,
    pre_fork: usize,
    max_workers: usize,
) -> io::Result<(usize, usize, usize)> {
    let memory = &hold.memory;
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
    if image_cost > hold.held() && hold.grow(asks, image).await? == 0 {
        return Err(Error::other("its image does not fit the query memory"));
    }
    hold.release(hold.held() - image_cost);
    let admit_cost = slot_cost.checked_sub(image_cost).ok_or(ErrorKind::InvalidData)?;
    let extra = memory.budget.saturating_sub(minimum) / image_cost.max(1);
    let warm_cap = extra.saturating_add(1).min(pre_fork).min(max_workers);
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

pub(crate) fn child_command(
    executable: &Path,
    query: usize,
    role_env: &str,
    inherited: UnixStream,
) -> Command {
    let mut command = Command::new(executable);
    let _ = command
        .env(zygote::QUERY, format!("{query}"))
        .env(shukuzo_platform::memory::JEMALLOC_OPTIONS, shukuzo_platform::memory::BOUNDED_JEMALLOC)
        .env(role_env, "0");
    let _ = command.kill_on_drop(true).stdin(Stdio::from(OwnedFd::from(inherited)));
    command
}

fn spawn_zygote(
    binary: Option<&Path>,
    memory: &Memory,
    inherited: UnixStream,
) -> io::Result<Leader> {
    let image = binary.unwrap_or(&memory.image);
    let child =
        child_command(image, memory.query, zygote::SOCKET, inherited).process_group(0).spawn()?;
    let id = child.id().ok_or(ErrorKind::UnexpectedEof)?;
    let group = Pid::from_raw(id.cast_signed()).ok_or(ErrorKind::InvalidData)?;
    Ok(Leader { child, group })
}

impl Parent {
    /// Starts a zygote in the memory of `hold`, returning `None` when `stop` ends it. Returns only
    /// once the process has exited if it fails or stops.
    async fn start(
        max_workers: usize,
        pre_fork: usize,
        declaration: UnixStream,
        hold: Arc<Reservation>,
        asks: &mpsc::Sender<LoadAsk>,
        binary: Option<&Path>,
        mut stop: oneshot::Receiver<()>,
    ) -> io::Result<Option<Self>> {
        if !matches!(stop.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
            hold.release(hold.held());
            return Ok(None);
        }
        let (socket, inherited) = UnixStream::pair()?;
        socket.set_nonblocking(true)?;
        let mut pipe = net::UnixStream::from_std(socket)?;
        let (grants_node, grants_zygote) = UnixStream::pair()?;
        grants_node.set_nonblocking(true)?;
        let mut grants_node = net::UnixStream::from_std(grants_node)?;
        let mut zygote = spawn_zygote(binary, &hold.memory, inherited)?;
        let count = u32::try_from(max_workers).map_err(Error::other)?;
        let loaded = async {
            pass(&pipe, count, &[declaration.as_fd(), grants_zygote.as_fd()]).await?;
            let image = handshake(&mut pipe, &mut grants_node, &hold, asks).await?;
            drop((declaration, grants_zygote, grants_node));
            let costs = reconcile_image(image, &hold, asks, pre_fork, max_workers).await?;
            Ok::<_, Error>((image, costs))
        };
        let outcome = tokio::select! {
            biased;
            _ = stop => {
                zygote.child.start_kill()?;
                Ok(None)
            }
            started = loaded => started.map(Some),
        };
        let (image, (warm_cost, admit_cost, warm_cap)) = match outcome {
            Ok(Some(started)) => started,
            Ok(None) => {
                drop(pipe);
                let _ = zygote.child.wait().await?;
                hold.release(hold.held());
                return Ok(None);
            }
            Err(error) => {
                drop(pipe);
                let status = zygote.child.wait().await?;
                hold.release(hold.held());
                return Err(Error::other(format!(
                    "query zygote failed at startup ({status}): {error}"
                )));
            }
        };
        Ok(Some(Self {
            zygote,
            pipe,
            report_slot: [0; size_of::<u32>()],
            report_len: 0,
            image,
            warm_cost,
            admit_cost,
            warm_cap,
            hold,
        }))
    }

    /// Ends the zygote, and waits for the `workers` it left behind.
    async fn finish(mut self, workers: Vec<Worker>) -> io::Result<ExitStatus> {
        drop(self.pipe);
        let status = self.zygote.child.wait().await?;
        drop(self.zygote);
        for mut worker in workers {
            worker.end_calls(Shutdown::Write);
            worker.passed = None;
            // A caller may still read the calls, so the grants tell when the orphan exits.
            match tokio::io::copy(&mut worker.grants, &mut tokio::io::sink()).await {
                Ok(_) => {}
                // reason: the worker exited with a grant answer unread.
                Err(error) if error.kind() == ErrorKind::ConnectionReset => {}
                Err(error) => return Err(error),
            }
            if let Some(active) = worker.request {
                active.release_all();
            }
        }
        drop(self.hold);
        Ok(status)
    }
}

/// What the generations report.
enum Change {
    Worker(Action),
    /// The slot a zygote reports on, or why it reports no more.
    Report {
        zygote: Pid,
        slot: io::Result<u32>,
    },
    Ended(Result<Ended, tokio::task::JoinError>),
}

/// The end of a zygote, and the error that lost it before its statements had ended.
struct Ended {
    lost: Option<Error>,
    status: io::Result<ExitStatus>,
}

/// The start of the next generation, which gives its memory to an ask that lacks it.
enum Load {
    /// Holds no memory: it waits for some, or to be tried again.
    Waiting,
    /// Loads in the memory of `hold`.
    Running {
        hold: Arc<Reservation>,
        #[expect(dead_code, reason = "ends the start when dropped")]
        stop: oneshot::Sender<()>,
    },
    /// Its memory returns once the process has exited.
    Ending(Arc<Reservation>),
}

/// Every generation of workers. The asks of all their statements meet one query memory.
struct Generations<'output, W> {
    /// The one that takes new statements.
    serving: Option<Parent>,
    /// Each lives as long as the statements it has.
    retiring: Vec<Parent>,
    load: Option<Load>,
    /// What the start still asks for.
    load_ask: Option<LoadAsk>,
    /// The workers of all, each in the slot its zygote reports on.
    workers: Vec<Option<Worker>>,
    cursor: usize,
    /// False from the abnormal end of a worker until one ends a call well.
    forks_ahead: bool,
    ending: JoinSet<Ended>,
    abnormal: Abnormal,
    output: &'output mut W,
    memory: Arc<Memory>,
}

impl<W: Write> Generations<'_, W> {
    /// Waits for the next report. Handling none, it can be dropped at any point.
    async fn change(&mut self) -> Change {
        tokio::select! {
            biased;
            Some(ended) = self.ending.join_next() => Change::Ended(ended),
            command = action(&mut self.workers, &mut self.cursor) => Change::Worker(command),
            (zygote, slot) = reported(&mut self.retiring, &mut self.serving) => {
                Change::Report { zygote, slot }
            }
        }
    }

    async fn settle(&mut self, change: Change, reuse: Reuse) -> io::Result<()> {
        match change {
            Change::Worker(command) => self.handle(command, reuse).await,
            Change::Report { zygote, slot } => {
                let status = match slot {
                    Ok(slot) => self.report(zygote, slot).await,
                    Err(error) => Err(error),
                };
                match status {
                    Ok(None) => {}
                    Ok(Some(status)) => {
                        // reason: a closed log stream must not abort zygote supervision.
                        self.abnormal.record(status, self.output).unwrap_or(());
                    }
                    Err(error) => self.lose(zygote, error),
                }
            }
            Change::Ended(ended) => {
                // reason: a closed log stream must not abort zygote supervision.
                log_ended(&ended.map_err(Error::other)?, self.output).unwrap_or(());
                // An ask that found it ending looks again.
                self.memory.freed.notify_waiters();
            }
        }
        Ok(())
    }

    /// Lets `next` serve in the place of the generation that does.
    async fn replace(&mut self, next: Option<Parent>) {
        self.stop_warm().await;
        let held = match &next {
            Some(parent) => parent.hold.held(),
            None => 0,
        };
        self.memory.publish_zygote(held);
        self.retiring.extend(core::mem::replace(&mut self.serving, next));
        self.load = None;
        self.forks_ahead = true;
    }

    /// Ends the retiring generations that have no statement left.
    fn end_retired(&mut self) {
        let workers = &self.workers;
        for parent in self.retiring.extract_if(.., |parent| {
            workers.iter().flatten().all(|worker| worker.zygote != parent.zygote.group)
        }) {
            let _ = self.ending.spawn(async move {
                Ended { lost: None, status: parent.finish(Vec::new()).await }
            });
        }
    }

    /// Gives up the generation of `zygote`, which `error` ended before its statements.
    fn lose(&mut self, zygote: Pid, error: Error) {
        let serves = self.serving.as_ref().is_some_and(|parent| parent.zygote.group == zygote);
        let lost = if serves {
            self.memory.publish_zygote(0);
            self.serving.take()
        } else {
            self.retiring.extract_if(.., |parent| parent.zygote.group == zygote).next()
        };
        let Some(parent) = lost else { return };
        let mut left = Vec::new();
        for entry in &mut self.workers {
            if entry.as_ref().is_some_and(|worker| worker.zygote == zygote) {
                left.extend(entry.take());
            }
        }
        let _ = self
            .ending
            .spawn(async move { Ended { lost: Some(error), status: parent.finish(left).await } });
    }

    /// Waits for every generation to end with its statements.
    async fn finish(mut self, mut preempt: mpsc::Receiver<PreemptRequest>) -> io::Result<()> {
        self.replace(None).await;
        let memory = Arc::clone(&self.memory);
        // Bound: each exit removes one worker or zygote and none is started here.
        loop {
            let notified = memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            self.end_retired();
            if self.retiring.is_empty() && self.ending.is_empty() {
                return Ok(());
            }
            self.answer_asks().await;
            tokio::select! {
                Some(request) = preempt.recv() => self.preempt(request).await,
                change = self.change() => self.settle(change, Reuse::Forbidden).await?,
                () = &mut notified => {}
            }
        }
    }

    fn has_ask(&self) -> bool {
        self.workers.iter().flatten().any(|worker| worker.ask.is_some())
    }

    /// Whether the bytes of an ending process are about to return.
    fn is_draining(&self) -> bool {
        self.workers.iter().flatten().any(|worker| !worker.grants_open)
            || !self.ending.is_empty()
            || matches!(self.load, Some(Load::Ending(_)))
    }

    /// Takes `deficit` bytes from those that go last: the start of the next generation, which is
    /// tried again, then the workers without a statement. False if it takes nothing, as when they
    /// have less, which only the serving process has use for.
    async fn reclaim(&mut self, skip: Option<usize>, deficit: usize) -> bool {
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
        match &self.load {
            Some(Load::Ending(hold)) => stopping = stopping.saturating_add(hold.held()),
            Some(Load::Running { hold, stop: _ }) => {
                killable = killable.saturating_add(hold.held());
            }
            Some(Load::Waiting) | None => {}
        }
        let available = stopping.saturating_add(killable);
        if available == 0 || (available < deficit && self.memory.serving_waiters() == 0) {
            return false;
        }
        let mut remaining = deficit.saturating_sub(stopping);
        if remaining > 0
            && let Some(Load::Running { hold, stop: _ }) = &self.load
        {
            let hold = Arc::clone(hold);
            remaining = remaining.saturating_sub(hold.held());
            self.load = Some(Load::Ending(hold));
        }
        for index in 0..self.workers.len() {
            if remaining == 0 {
                return true;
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
            self.kill(index).await;
        }
        true
    }

    /// Grants the next generation what it asks for. When nothing runs that could return the bytes,
    /// the last generation ends if it has them.
    fn answer_load(&mut self) {
        let ask = self.load_ask.take().filter(|ask| !ask.grant.is_closed());
        let Some(ask) = ask else { return };
        let free = match self.memory.try_reserve(ask.bytes) {
            Reserve::Taken(guard) => {
                // reason: a start that ended has no use for the bytes.
                drop(ask.grant.send(guard));
                return;
            }
            Reserve::Refused(free) => free,
        };
        let runs = self.memory.active_requests() > 0 || self.workers.iter().any(Option::is_some);
        let ends = !self.retiring.is_empty() || !self.ending.is_empty();
        let last = self.serving.as_ref();
        let suffices = last.is_some_and(|parent| ask.bytes <= free + parent.hold.held());
        if !runs && !ends && suffices {
            self.memory.publish_zygote(0);
            self.retiring.extend(self.serving.take());
            self.end_retired();
        }
        self.load_ask = Some(ask);
    }

    async fn fork(&mut self, permit: OwnedSemaphorePermit) {
        let Some(parent) = &self.serving else { return };
        let zygote = parent.zygote.group;
        let Reserve::Taken(warm_hold) = self.memory.try_reserve(parent.warm_cost) else { return };
        if let Err(error) = self.try_fork(permit, warm_hold).await {
            self.lose(zygote, error);
        }
    }

    async fn try_fork(
        &mut self,
        permit: OwnedSemaphorePermit,
        warm_hold: Reservation,
    ) -> io::Result<()> {
        let parent = self.serving.as_ref().ok_or(ErrorKind::InvalidData)?;
        let (index, entry) = self
            .workers
            .iter_mut()
            .enumerate()
            .find(|(_, worker)| worker.is_none())
            .ok_or(ErrorKind::InvalidData)?;
        let (calls, worker_calls) = shukuzo_platform::socket::pair()?;
        let calls = Arc::new(DontWaitSocket::try_new(calls)?);
        let (grants, worker_grants) = UnixStream::pair()?;
        grants.set_nonblocking(true)?;
        let grants = net::UnixStream::from_std(grants)?;
        let slot = u32::try_from(index).map_err(Error::other)?;
        pass(&parent.pipe, slot, &[worker_calls.as_fd(), worker_grants.as_fd()]).await?;
        *entry = Some(Worker {
            zygote: parent.zygote.group,
            calls,
            grants,
            request: None,
            passed: Some([worker_calls, worker_grants]),
            warm_hold,
            permit: Arc::new(permit),
            state: Phase::Warm,
            refusal: None,
            ask: None,
            grant_buf: [0_u8; shukuzo_allocator::MESSAGE_BYTES],
            grant_len: 0,
            grants_open: true,
        });
        Ok(())
    }

    /// The generation of `zygote`.
    fn parent(&mut self, zygote: Pid) -> Option<&mut Parent> {
        let mut parents = self.retiring.iter_mut().chain(&mut self.serving);
        parents.find(|parent| parent.zygote.group == zygote)
    }

    async fn kill(&mut self, index: usize) {
        let Some(Some(worker)) = self.workers.get_mut(index) else { return };
        worker.grants_open = false;
        let zygote = worker.zygote;
        let Some(parent) = self.parent(zygote) else { return };
        let slot = u32::try_from(index).expect("the zygote was told of each slot in 32 bits");
        // reason: a zygote that cannot be told has ended, and its next report loses it.
        parent.pipe.write_u32_le(slot).await.unwrap_or(());
    }

    fn admit(&mut self, index: usize, caller: Acquire, guard: Reservation) -> io::Result<()> {
        let worker =
            self.workers.get_mut(index).and_then(Option::as_mut).ok_or(ErrorKind::InvalidData)?;
        let (released_tx, released_rx) = oneshot::channel();
        let request = Arc::new(Request {
            calls: Arc::clone(&worker.calls),
            slot: guard,
            permit: Arc::clone(&worker.permit),
            tracker: RequestTracker::new(Arc::clone(&self.memory), released_tx),
        });
        let (send, status) = oneshot::channel();
        worker.request = Some(Arc::clone(&request));
        let (returned, word) = oneshot::channel();
        let latest = self.memory.admitted();
        let admitted = match caller.admitted {
            Some(prior) if (1..=latest).contains(&prior) => prior,
            _ => self.memory.next_admission(),
        };
        worker.state = Phase::Serving { send, admitted, returned: Some(word) };
        let call = Call { admitted, request, returned, status, released: released_rx };
        // reason: losing the caller drops its receiver and cancels the slot.
        caller.reply.send(call).unwrap_or(());
        Ok(())
    }

    async fn report(&mut self, zygote: Pid, slot: u32) -> io::Result<Option<ExitStatus>> {
        let index = usize::try_from(slot).map_err(Error::other)?;
        let worker = self.workers.get_mut(index).and_then(Option::as_mut);
        if worker.ok_or(ErrorKind::InvalidData)?.passed.take().is_some() {
            return Ok(None);
        }
        let parent = self.parent(zygote).ok_or(ErrorKind::InvalidData)?;
        let status = ExitStatus::from_raw(parent.pipe.read_i32_le().await?);
        let entry = self.workers.get_mut(index).ok_or(ErrorKind::InvalidData)?;
        let exited = entry.take().ok_or(ErrorKind::InvalidData)?;
        drop((exited.warm_hold, exited.permit));
        let Some(request) = exited.request else {
            if matches!(exited.state, Phase::Warm) {
                self.forks_ahead = false;
                return Ok(Some(status));
            }
            return Ok(None);
        };
        let (send, ending) = match exited.state {
            Phase::Serving { send, admitted: _, returned: _ } => {
                // One that died before it read its call looks like one that died of it.
                self.forks_ahead = !Abnormal::is_abnormal(status);
                if status.success() {
                    request.release_worker();
                } else {
                    request.release_all();
                }
                (send, Ending { status, refusal: exited.refusal, preempted: false })
            }
            Phase::Preempting { send, refusal } => {
                let preempted = status.signal() == Some(libc::SIGKILL);
                let refusal = if preempted { Some(refusal) } else { exited.refusal };
                request.release_all();
                (send, Ending { status, refusal, preempted })
            }
            Phase::Stopping | Phase::Warm => {
                request.release_worker();
                drop(request);
                return Ok(None);
            }
        };
        drop(request);
        let abnormal = !ending.preempted && Abnormal::is_abnormal(status);
        // reason: a cancelled call has no receiver.
        send.send(ending).unwrap_or(());
        Ok(if abnormal { Some(status) } else { None })
    }

    async fn preempt(&mut self, request: PreemptRequest) {
        let outcome = self.preempt_youngest(request.needed, request.deficit).await;
        // reason: caller may have cancelled while waiting for preemption.
        request.reply.send(outcome).unwrap_or(());
    }

    async fn preempt_youngest(&mut self, needed: usize, deficit: usize) -> PreemptOutcome {
        if self.reclaim(None, deficit).await {
            return PreemptOutcome::Preempted;
        }
        if self.is_draining() {
            return PreemptOutcome::Draining;
        }
        let mut youngest: Option<(usize, u64)> = None;
        for (index, entry) in self.workers.iter().enumerate() {
            let Some(worker) = entry.as_ref() else { continue };
            if let Phase::Serving { send: _, admitted, returned: _ } = worker.state
                && youngest.is_none_or(|(_, best)| admitted > best)
            {
                youngest = Some((index, admitted));
            }
        }
        let Some((index, _)) = youngest else { return PreemptOutcome::Empty };
        let base = self.memory.stack + self.memory.call;
        let Some(Some(worker)) = self.workers.get_mut(index) else { return PreemptOutcome::Empty };
        let Some(request) = &worker.request else { return PreemptOutcome::Empty };
        let Phase::Serving { send, admitted: _, returned: _ } =
            core::mem::replace(&mut worker.state, Phase::Stopping)
        else {
            return PreemptOutcome::Empty;
        };
        let refusal = Refusal {
            held: request.slot.current_limit(worker.warm_hold.held(), base),
            needed,
            free: self.memory.free(),
            budget: self.memory.budget,
        };
        worker.state = Phase::Preempting { send, refusal };
        worker.ask = None;
        self.kill(index).await;
        PreemptOutcome::Preempted
    }

    /// Answers the asks that fit. Another waits for the statements that ran when it was made, and
    /// once each of them has ended or waits as well, the youngest that waits is refused.
    async fn answer_asks(&mut self) {
        for index in 0..self.workers.len() {
            if self.memory.serving_waiters() > 0 {
                return;
            }
            self.answer(index, Wait::Allowed).await;
        }
        if let Some(index) = self.stuck() {
            self.answer(index, Wait::Forbidden).await;
        }
    }

    /// The youngest statement that waits for none any more.
    fn stuck(&self) -> Option<usize> {
        if self.is_draining() {
            return None;
        }
        let mut running = u64::MAX;
        for worker in self.workers.iter().flatten() {
            if let Phase::Serving { send: _, admitted, returned: _ } = worker.state
                && worker.ask.is_none()
            {
                // A refused statement ends, whenever it began.
                if worker.refusal.is_some() {
                    return None;
                }
                running = running.min(admitted);
            }
        }
        let mut youngest = None;
        for (index, entry) in self.workers.iter().enumerate() {
            let Some(worker) = entry.as_ref() else { continue };
            if let Phase::Serving { send: _, admitted, returned: _ } = worker.state
                && worker.ask.is_some_and(|ask| ask.admitted < running)
            {
                youngest = youngest.max(Some((admitted, index)));
            }
        }
        youngest.map(|(_, index)| index)
    }

    async fn answer(&mut self, index: usize, wait: Wait) {
        let Some(Some(worker)) = self.workers.get(index) else { return };
        let Some(ask) = worker.ask else { return };
        let Some(outcome) = try_worker_up(&self.memory, worker, ask.needed, ask.wanted) else {
            return;
        };
        // A refused statement ends, so none may wait for it to wait again.
        if outcome.is_err()
            && wait == Wait::Allowed
            && worker.refusal.is_none()
            && let Some(deficit) = self.deficit(index, ask.needed)
        {
            let _ = self.reclaim(None, deficit).await;
            return;
        }
        let Some(Some(asker)) = self.workers.get_mut(index) else { return };
        asker.ask = None;
        let answer = match outcome {
            Ok(granted) => granted,
            Err(refusal) => {
                let _ = asker.refusal.get_or_insert(refusal);
                0
            }
        };
        if write_reply(&mut asker.grants, answer).await.is_err() {
            self.kill(index).await;
        }
    }

    /// The bytes the pool lacks to grant `needed`, or `None` when its budget could never.
    fn deficit(&self, index: usize, needed: usize) -> Option<usize> {
        let worker = self.workers.get(index)?.as_ref()?;
        let base = self.memory.stack + self.memory.call;
        let needed_cost = base.checked_add(needed).and_then(charge)?;
        if needed_cost > self.memory.budget {
            return None;
        }
        let held = worker.warm_hold.held() + worker.request.as_ref()?.slot.held();
        Some(needed_cost.checked_sub(held)?.saturating_sub(self.memory.free()))
    }

    /// Ends the call of a worker that said its last word, and keeps the worker or stops it.
    async fn take_back(&mut self, index: usize, reuse: Reuse) {
        self.forks_ahead = true;
        let serving = self.serving.as_ref().map(|parent| parent.zygote.group);
        let Some(Some(worker)) = self.workers.get_mut(index) else { return };
        let refusal = worker.refusal.take();
        let settled = worker.ask.take().is_none() && refusal.is_none();
        let reused = reuse == Reuse::Allowed && serving == Some(worker.zygote);
        let kept = reused && settled && worker.grants_open;
        let next = if kept { Phase::Warm } else { Phase::Stopping };
        let Phase::Serving { send, admitted: _, returned: _ } =
            core::mem::replace(&mut worker.state, next)
        else {
            return;
        };
        if !kept {
            self.kill(index).await;
        } else if let Some(request) = worker.request.take() {
            // Its charge returns through `reclaim` when another call needs it.
            request.release_worker();
        }
        let ending = Ending { status: ExitStatus::from_raw(0), refusal, preempted: false };
        // reason: the caller may have cancelled after the worker's last word.
        send.send(ending).unwrap_or(());
    }

    async fn handle(&mut self, command: Action, reuse: Reuse) {
        let index = match command {
            Action::Returned(index) => return self.take_back(index, reuse).await,
            Action::Ended(index) => return self.kill(index).await,
            Action::Settle { index, op: shukuzo_allocator::OP_UP, first, second } => {
                let admitted = self.memory.admitted();
                let Some(Some(worker)) = self.workers.get_mut(index) else { return };
                worker.ask = Some(Ask { needed: first, wanted: second, admitted });
                return;
            }
            Action::Settle { index, op: shukuzo_allocator::OP_DOWN, first, second: _ } => {
                let Some(Some(worker)) = self.workers.get_mut(index) else { return };
                if let Some(answer) = handle_worker_down(&self.memory, worker, first) {
                    if write_reply(&mut worker.grants, answer).await.is_err() {
                        self.kill(index).await;
                    }
                    return;
                }
                index
            }
            Action::Kill(index) | Action::Settle { index, op: _, first: _, second: _ } => index,
        };
        if let Some(Some(worker)) = self.workers.get_mut(index) {
            worker.transition_to_stopping();
        }
        self.kill(index).await;
    }

    /// Ends the workers that no statement has.
    async fn stop_warm(&mut self) {
        for index in 0..self.workers.len() {
            let Some(Some(worker)) = self.workers.get_mut(index) else { continue };
            if worker.is_warm() {
                worker.transition_to_stopping();
                self.kill(index).await;
            }
        }
    }
}

fn count_warm(workers: &[Option<Worker>]) -> usize {
    workers.iter().filter(|worker| worker.as_ref().is_some_and(Worker::is_warm)).count()
}

fn count_live(workers: &[Option<Worker>]) -> usize {
    workers.iter().filter(|worker| worker.as_ref().is_some_and(|worker| worker.grants_open)).count()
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

pub(crate) async fn wait_stop_signal(stop: &mut watch::Receiver<bool>) {
    match stop.wait_for(|stopped| *stopped).await {
        Ok(_) | Err(_) => {}
    }
}

async fn wait_stopped(stop: &mut Option<watch::Receiver<bool>>) {
    match stop {
        Some(stop) => wait_stop_signal(stop).await,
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
        let Reserve::Taken(hold) = self.memory.try_reserve(self.memory.zygote_cost()?) else {
            return Err(Error::other("the query memory is taken"));
        };
        let (_running, stop) = oneshot::channel();
        let parent = {
            let (asks, asked) = &mut self.load_asks;
            let start = Parent::start(
                self.max_workers,
                self.pre_fork,
                declaration,
                Arc::new(hold),
                asks,
                self.binary.as_deref(),
                stop,
            );
            tokio::pin!(start);
            // Bound: each ask grows the first zygote, beside which nothing waits yet.
            loop {
                tokio::select! {
                    parent = &mut start => {
                        let parent = parent?;
                        let Some(parent) = parent else {
                            return Err(Error::other("the first zygote stopped"));
                        };
                        break parent;
                    }
                    Some(ask) = asked.recv() => match self.memory.try_reserve(ask.bytes) {
                        // reason: a start that ended has no use for the bytes.
                        Reserve::Taken(guard) => drop(ask.grant.send(guard)),
                        Reserve::Refused(_) => drop(ask),
                    },
                }
            }
        };
        let started = Started::new(&self.memory, &parent, self.max_workers);
        Ok((started, Running { supervisor: self, parent }))
    }

    fn is_stopped(&self) -> bool {
        self.stop.as_ref().is_some_and(|stop| *stop.borrow())
    }

    fn can_fork<W: Write>(&self, generations: &Generations<'_, W>) -> bool {
        let Some(parent) = &generations.serving else { return false };
        let warm = count_warm(&generations.workers);
        let live = count_live(&generations.workers);
        if let Some(cost) = self.pending_cost(generations)
            && warm == 0
        {
            return self.memory.free() >= cost;
        }
        let forks_ahead = generations.forks_ahead && generations.load.is_none();
        if !forks_ahead || live >= parent.warm_cap || generations.has_ask() {
            return false;
        }
        // A spare worker leaves a waiting call its bytes, or it would be stopped for them again.
        let min_free = if live == warm || self.pending.is_some() {
            parent.warm_cost + parent.admit_cost
        } else {
            parent.warm_cost.saturating_mul(2)
        };
        self.memory.free() >= min_free
    }

    /// What the pool still has to give before the statement that waits for a worker runs.
    fn pending_cost<W>(&self, generations: &Generations<'_, W>) -> Option<usize> {
        let (Some(_), Some(parent)) = (&self.pending, &generations.serving) else { return None };
        let fork = if count_warm(&generations.workers) == 0 { parent.warm_cost } else { 0 };
        Some(fork + parent.admit_cost)
    }

    async fn try_admit_pending<W: Write>(
        pending: &mut Option<Acquire>,
        generations: &mut Generations<'_, W>,
    ) -> io::Result<bool> {
        if pending.is_none() {
            return Ok(false);
        }
        let Some(parent) = &generations.serving else { return Ok(false) };
        let Some(index) = generations
            .workers
            .iter()
            .position(|worker| worker.as_ref().is_some_and(Worker::is_waiting))
        else {
            if count_warm(&generations.workers) == 0 {
                let cost = parent.warm_cost + parent.admit_cost;
                let deficit = cost.saturating_sub(generations.memory.free());
                let _ = generations.reclaim(None, deficit).await;
            }
            return Ok(false);
        };
        match generations.memory.try_reserve(parent.admit_cost) {
            Reserve::Taken(guard) => {
                let caller = pending.take().ok_or(ErrorKind::InvalidData)?;
                generations.admit(index, caller, guard)?;
                Ok(true)
            }
            Reserve::Refused(free) => {
                let deficit = parent.admit_cost.saturating_sub(free);
                let _ = generations.reclaim(Some(index), deficit).await;
                Ok(false)
            }
        }
    }

    /// Admits statements until `event` completes, or returns `None` on shutdown. While no
    /// generation serves, `lost` stands for the event if there is one.
    async fn serve<T, Fut: Future<Output = T>, W: Write + Send>(
        &mut self,
        event: Fut,
        mut lost: Option<T>,
        generations: &mut Generations<'_, W>,
    ) -> io::Result<Option<T>> {
        tokio::pin!(event);
        // Bound: consume one event per pass until shutdown or `event`.
        loop {
            if self.is_stopped() {
                return Ok(None);
            }
            if generations.serving.is_none()
                && let Some(lost) = lost.take()
            {
                return Ok(Some(lost));
            }
            if self.pending.as_ref().is_some_and(|pending| pending.reply.is_closed()) {
                self.pending = None;
            }
            let notified = self.memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            generations.end_retired();
            generations.answer_asks().await;
            // What is reclaimed for an ask goes to no new statement.
            let reclaiming = generations.has_ask() && generations.is_draining();
            let open = self.memory.serving_waiters() == 0 && !reclaiming;
            if open && Self::try_admit_pending(&mut self.pending, generations).await? {
                continue;
            }
            if self.pending.is_none() && generations.load.is_some() {
                generations.stop_warm().await;
            }
            // A statement that waits for more than is free takes this back once it is enough.
            let short = self.pending_cost(generations).is_none_or(|cost| cost > self.memory.free());
            if open && short && !generations.has_ask() {
                generations.answer_load();
            }
            let reuse =
                if open && !generations.has_ask() { Reuse::Allowed } else { Reuse::Forbidden };
            let can_fork = open && self.can_fork(generations);
            tokio::select! {
                biased;
                () = wait_stopped(&mut self.stop) => return Ok(None),
                result = &mut event => return Ok(Some(result)),
                Some(ask) = self.load_asks.1.recv() => generations.load_ask = Some(ask),
                Some(request) = self.preempt.recv() => generations.preempt(request).await,
                change = generations.change() => generations.settle(change, reuse).await?,
                permit = Arc::clone(&self.permits).acquire_owned(), if can_fork => {
                    generations.fork(permit.map_err(Error::other)?).await;
                }
                request = self.requests.recv(), if self.pending.is_none() => {
                    let Some(request) = request else { return Ok(None) };
                    if !request.reply.is_closed() {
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

    /// Starts the generation of the newest key while the last one serves.
    async fn reload<F: FnMut(&K) -> io::Result<UnixStream>, W: Write + Send>(
        &mut self,
        key: &mut watch::Receiver<K>,
        load: &mut F,
        generations: &mut Generations<'_, W>,
    ) -> io::Result<Option<Parent>> {
        let binary = self.binary.clone();
        let cost = self.memory.zygote_cost()?;
        let asks = self.load_asks.0.clone();
        let mut backoff = MIN_BACKOFF;
        // Bound: retries zygote reloads with capped backoff until one starts or stop is signaled.
        loop {
            generations.load = Some(Load::Waiting);
            let ask = LoadAsk::granted(&asks, cost);
            let Some(Some(hold)) = self.serve(ask, None, generations).await? else {
                return Ok(None);
            };
            if self.is_stopped() {
                return Ok(None);
            }
            let declared = load(&key.borrow_and_update());
            let started = match declared {
                Ok(declaration) => {
                    let hold = Arc::new(hold);
                    let (running, stop) = oneshot::channel();
                    generations.load =
                        Some(Load::Running { hold: Arc::clone(&hold), stop: running });
                    let start = Parent::start(
                        self.max_workers,
                        self.pre_fork,
                        declaration,
                        hold,
                        &asks,
                        binary.as_deref(),
                        stop,
                    );
                    tokio::pin!(start);
                    let Some(started) = self.serve(start.as_mut(), None, generations).await? else {
                        generations.load = None;
                        // reason: only its end matters, which the stop makes it wait for.
                        drop(start.await);
                        return Ok(None);
                    };
                    started
                }
                Err(error) => {
                    drop(hold);
                    Err(error)
                }
            };
            let pause = match started {
                Ok(Some(next)) => return Ok(Some(next)),
                Ok(None) => MIN_BACKOFF,
                Err(error) => {
                    // reason: a closed log stream must not abort zygote supervision.
                    writeln!(
                        generations.output,
                        "query zygote reload failed ({error}), retrying in {} ms",
                        backoff.as_millis()
                    )
                    .unwrap_or(());
                    let pause = backoff;
                    backoff = next_backoff(backoff);
                    pause
                }
            };
            generations.load = Some(Load::Waiting);
            if self.serve(tokio::time::sleep(pause), None, generations).await?.is_none() {
                return Ok(None);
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
        self,
        mut load: F,
        mut on_started: G,
        output: &mut W,
    ) -> io::Result<()> {
        let Self { mut supervisor, parent } = self;
        let mut key = supervisor.key.clone();
        let mut generations = Generations {
            serving: None,
            retiring: Vec::new(),
            load: None,
            load_ask: None,
            workers: core::iter::repeat_with(|| None).take(supervisor.max_workers).collect(),
            cursor: 0,
            forks_ahead: true,
            ending: JoinSet::new(),
            abnormal: Abnormal::default(),
            output,
            memory: Arc::clone(&supervisor.memory),
        };
        generations.replace(Some(parent)).await;
        // Bound: each generation serves until shutdown, a key change or its loss.
        while matches!(
            supervisor.serve(key.changed(), Some(Ok(())), &mut generations).await?,
            Some(Ok(()))
        ) {
            let next = supervisor.reload(&mut key, &mut load, &mut generations).await?;
            let Some(next) = next else { break };
            on_started(&Started::new(&supervisor.memory, &next, supervisor.max_workers));
            generations.replace(Some(next)).await;
        }
        drop((supervisor.requests, supervisor.pending));
        generations.finish(supervisor.preempt).await
    }
}

fn log_ended<W: Write>(ended: &Ended, output: &mut W) -> io::Result<()> {
    match (&ended.lost, &ended.status) {
        (Some(lost), Ok(status)) => writeln!(output, "query zygote stopped ({status}): {lost}"),
        (Some(lost), Err(error)) => writeln!(output, "query zygote stopped ({error}): {lost}"),
        (None, Ok(status)) if status.success() => Ok(()),
        (None, Ok(status)) => {
            writeln!(output, "retiring query workers stopped: query zygote ended with {status}")
        }
        (None, Err(error)) => writeln!(output, "retiring query workers stopped: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZero;
    use core::time::Duration;
    use std::sync::Arc;

    use tokio::sync::{mpsc, oneshot};

    use crate::pool::{Limits, Memory, PreemptOutcome, RequestTracker, ServingReservation, charge};

    fn test_limits(query_memory: usize) -> Limits {
        Limits {
            query_memory,
            query_bytes: 16 << 20,
            stack_bytes: 8 << 20,
            call_bytes: 32 << 20,
            cpus: NonZero::new(2).unwrap(),
            pre_fork: 1,
        }
    }

    fn setup_serving(
        query_memory: usize,
        preempt: Option<mpsc::Sender<crate::pool::PreemptRequest>>,
    ) -> (Arc<Memory>, ServingReservation) {
        let memory = Memory::try_new(&test_limits(query_memory), preempt).unwrap();
        let crate::pool::Reserve::Taken(serving_guard) =
            memory.try_reserve(charge(16 << 20).unwrap())
        else {
            panic!("initial fit");
        };
        (memory, ServingReservation { reservation: serving_guard })
    }

    #[tokio::test]
    async fn up_does_not_miss_last_request_drop() {
        let (memory, hold) = setup_serving(100 << 20, None);

        let call_cost = memory.call_cost;
        let crate::pool::Reserve::Taken(req_guard) = memory.try_reserve(call_cost) else {
            panic!("request fit");
        };
        let (released_tx, _released_rx) = oneshot::channel();
        let tracker = RequestTracker::new(Arc::clone(&memory), released_tx);

        let target = 80 << 20;
        let dropper = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(req_guard);
            drop(tracker);
        });
        let granted = hold.up_within(target, target, Duration::from_secs(2)).await;
        dropper.await.unwrap();
        assert_eq!(granted, target);
    }

    #[tokio::test]
    async fn up_waits_for_the_memory_of_an_ending_zygote() {
        let (preempt, mut asks) = mpsc::channel(4);
        let (memory, hold) = setup_serving(100 << 20, Some(preempt));

        let crate::pool::Reserve::Taken(zygote) = memory.try_reserve(40 << 20) else {
            panic!("zygote fit");
        };
        let target = 80 << 20;
        let ending = tokio::spawn(async move {
            let ask = asks.recv().await.unwrap();
            ask.reply.send(PreemptOutcome::Draining).unwrap();
            drop(zygote);
        });
        let granted = hold.up_within(target, target, Duration::from_secs(2)).await;
        ending.await.unwrap();
        assert_eq!(granted, target);
    }

    #[tokio::test]
    async fn up_refuses_above_non_zygote_budget_before_preempting_and_times_out() {
        let (preempt_tx, mut preempt_rx) = mpsc::channel(4);
        let (memory, hold) = setup_serving(100 << 20, Some(preempt_tx));

        // Active zygote holds 40 MiB -> asks above 60 MiB must refuse without touching preempt_rx.
        let crate::pool::Reserve::Taken(zygote_guard) = memory.try_reserve(40 << 20) else {
            panic!("zygote fit");
        };
        memory.publish_zygote(zygote_guard.held());
        let refused = hold.up_within(70 << 20, 70 << 20, Duration::from_secs(2)).await;
        assert_eq!(refused, 0);
        assert!(
            preempt_rx.try_recv().is_err(),
            "impossible ask above qm - Z must refuse before preempting SQL"
        );

        // Once another serves and the zygote never exits, bounded timeout must return 0 promptly.
        memory.publish_zygote(0);
        let responder = tokio::spawn(async move {
            while let Some(request) = preempt_rx.recv().await {
                let _ = request.reply.send(PreemptOutcome::Draining);
            }
        });
        let timed_out = tokio::time::timeout(
            Duration::from_secs(2),
            hold.up_within(70 << 20, 70 << 20, Duration::from_millis(50)),
        )
        .await
        .expect("bounded up timeout must not hang");
        assert_eq!(timed_out, 0);
        drop(zygote_guard);
        responder.abort();
    }

    #[test]
    fn try_up_grows_only_from_free_pool_without_preempting() {
        let (preempt_tx, mut preempt_rx) = mpsc::channel(4);
        let (memory, hold) = setup_serving(100 << 20, Some(preempt_tx));
        let crate::pool::Reserve::Taken(sql_guard) = memory.try_reserve(50 << 20) else {
            panic!("sql fit");
        };
        assert_eq!(hold.try_up(32 << 20, 40 << 20), 40 << 20);
        assert_eq!(hold.try_up(60 << 20, 60 << 20), 0);
        assert!(preempt_rx.try_recv().is_err(), "try_up must never send a preemption request");
        drop(sql_guard);
        assert_eq!(hold.try_up(60 << 20, 60 << 20), 60 << 20);
    }

    #[tokio::test]
    async fn limits_max_workers_and_serving_reserve_initial_bounds() {
        for (query_memory, workers) in
            [(0, 0), (1, 1), (128 << 20, 2), (1 << 40, 2 * crate::pool::PER_CORE)]
        {
            assert_eq!(test_limits(query_memory).max_workers().unwrap(), workers);
        }
        // Zero turns the pool off, and the serving process then starts without a reservation.
        let off = crate::pool::ServingPool::try_standalone(&test_limits(0)).unwrap();
        drop(off.reserve_initial().await.unwrap());
        let small = crate::pool::ServingPool::try_standalone(&test_limits(8 << 20)).unwrap();
        let Err(error) = small.reserve_initial().await else { panic!("no memory to reserve") };
        assert!(format!("{error}").contains("required to start serving"), "{error}");
    }

    #[tokio::test]
    async fn reclaim_stops_a_loading_generation_before_a_spare_worker() {
        let memory = Memory::try_new(&test_limits(256 << 20), None).unwrap();
        let (calls, _calls_peer) = shukuzo_platform::socket::pair().unwrap();
        let calls = Arc::new(crate::socket::DontWaitSocket::try_new(calls).unwrap());
        let (grants, _grants_peer) = std::os::unix::net::UnixStream::pair().unwrap();
        grants.set_nonblocking(true).unwrap();
        let grants = tokio::net::UnixStream::from_std(grants).unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(2));
        let permit = Arc::new(permits.try_acquire_owned().unwrap());
        let crate::pool::Reserve::Taken(warm_hold) = memory.try_reserve(32 << 20) else {
            panic!("warm fit");
        };
        let worker = crate::pool::Worker {
            zygote: rustix::process::getpid(),
            calls,
            grants,
            request: None,
            passed: None,
            warm_hold,
            permit,
            state: crate::pool::Phase::Warm,
            refusal: None,
            ask: None,
            grant_buf: [0; shukuzo_allocator::MESSAGE_BYTES],
            grant_len: 0,
            grants_open: true,
        };
        let crate::pool::Reserve::Taken(load_hold) = memory.try_reserve(64 << 20) else {
            panic!("load fit");
        };
        let (stop_tx, mut stop_rx) = oneshot::channel();
        let mut output = Vec::new();
        let mut generations = crate::pool::Generations {
            serving: None,
            retiring: Vec::new(),
            load: Some(crate::pool::Load::Running { hold: Arc::new(load_hold), stop: stop_tx }),
            load_ask: None,
            workers: vec![Some(worker)],
            cursor: 0,
            forks_ahead: true,
            ending: tokio::task::JoinSet::new(),
            abnormal: crate::pool::Abnormal::default(),
            output: &mut output,
            memory: Arc::clone(&memory),
        };

        assert!(generations.reclaim(None, 40 << 20).await);
        assert!(matches!(generations.load, Some(crate::pool::Load::Ending(_))));
        assert_eq!(stop_rx.try_recv(), Err(oneshot::error::TryRecvError::Closed));
        assert!(generations.workers.first().unwrap().as_ref().unwrap().is_warm());

        // An ending load covers a second ask of the same size without killing the spare worker.
        assert!(generations.reclaim(None, 40 << 20).await);
        assert!(generations.workers.first().unwrap().as_ref().unwrap().is_warm());

        // An ask larger than the ending load takes the spare worker too.
        assert!(generations.reclaim(None, 80 << 20).await);
        assert!(matches!(
            generations.workers.first().unwrap().as_ref().unwrap().state,
            crate::pool::Phase::Stopping
        ));
    }

    #[tokio::test]
    async fn preemption_reports_serving_delta_above_current_grant() {
        let (preempt_tx, mut preempt_rx) = mpsc::channel(4);
        let (memory, hold) = setup_serving(100 << 20, Some(preempt_tx));
        // Hold 50 MiB of the 100 MiB pool so serving (at 16 MiB) must preempt to reach 80 MiB.
        let crate::pool::Reserve::Taken(sql_guard) = memory.try_reserve(50 << 20) else {
            panic!("sql fit");
        };
        let target = 80 << 20;
        let expected_delta = target - hold.granted_bytes();
        let responder = tokio::spawn(async move {
            let ask = preempt_rx.recv().await.unwrap();
            assert_eq!(ask.needed, expected_delta);
            drop(sql_guard);
            ask.reply.send(PreemptOutcome::Preempted).unwrap();
        });
        let granted = hold.up_within(target, target, Duration::from_secs(2)).await;
        responder.await.unwrap();
        assert_eq!(granted, target);
    }

    #[tokio::test]
    async fn admit_preserves_valid_prior_admission_and_clamps_out_of_range() {
        let memory = Memory::try_new(&test_limits(512 << 20), None).unwrap();
        let make_worker = || {
            let (calls, _calls_peer) = shukuzo_platform::socket::pair().unwrap();
            let calls = Arc::new(crate::socket::DontWaitSocket::try_new(calls).unwrap());
            let (grants, _grants_peer) = std::os::unix::net::UnixStream::pair().unwrap();
            grants.set_nonblocking(true).unwrap();
            let grants = tokio::net::UnixStream::from_std(grants).unwrap();
            let permits = Arc::new(tokio::sync::Semaphore::new(4));
            let permit = Arc::new(permits.try_acquire_owned().unwrap());
            let crate::pool::Reserve::Taken(warm_hold) = memory.try_reserve(16 << 20) else {
                panic!("warm fit");
            };
            crate::pool::Worker {
                zygote: rustix::process::getpid(),
                calls,
                grants,
                request: None,
                passed: None,
                warm_hold,
                permit,
                state: crate::pool::Phase::Warm,
                refusal: None,
                ask: None,
                grant_buf: [0; shukuzo_allocator::MESSAGE_BYTES],
                grant_len: 0,
                grants_open: true,
            }
        };
        let mut output = Vec::new();
        let mut generations = crate::pool::Generations {
            serving: None,
            retiring: Vec::new(),
            load: None,
            load_ask: None,
            workers: (0..4).map(|_| Some(make_worker())).collect(),
            cursor: 0,
            forks_ahead: true,
            ending: tokio::task::JoinSet::new(),
            abnormal: crate::pool::Abnormal::default(),
            output: &mut output,
            memory: Arc::clone(&memory),
        };
        let mut admit = |slot: usize, prior: Option<u64>| {
            let crate::pool::Reserve::Taken(guard) = memory.try_reserve(8 << 20) else {
                panic!("admit fit");
            };
            let (reply, mut rx) = oneshot::channel();
            generations
                .admit(slot, crate::pool::Acquire { admitted: prior, reply }, guard)
                .unwrap();
            rx.try_recv().unwrap()
        };
        let first = admit(0, None);
        assert_eq!(first.admitted, 1);
        let zero = admit(1, Some(0));
        assert_eq!(zero.admitted, 2);
        let future = admit(2, Some(999));
        assert_eq!(future.admitted, 3);
        let retried = admit(3, Some(1));
        assert_eq!(retried.admitted, 1);
    }
}
