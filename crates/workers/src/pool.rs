//! One query memory pool shared across workers, with CPU-bounded concurrency and pre-fork burst.

use core::future;
use core::num::NonZero;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll};
use std::collections::BTreeMap;
use std::io::{self, Error, ErrorKind, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt as _;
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

/// Charge `bytes` with its kernel page tables (one part in 512).
#[must_use]
pub const fn charge(bytes: usize) -> Option<usize> {
    bytes.checked_add(bytes / 512)
}

/// The node's total allowance, per-statement charges, pre-fork burst and available CPU count.
pub struct Limits {
    /// Total bytes reserved for queries.
    pub query_memory: usize,
    /// Guaranteed writable memory per admitted statement.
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

/// The node's exact ledger at the statement's first refused ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refusal {
    /// Additional writable memory bytes the worker needed above its current limit.
    pub asked_bytes: usize,
    /// Writable memory limit the statement had reached.
    pub limit_bytes: usize,
    /// Highest writable memory limit the statement held in the node ledger.
    pub peak_bytes: usize,
    /// Query memory free in the pool at that moment.
    pub free_bytes: usize,
    /// Total query budget.
    pub query_memory: usize,
}

/// The kernel status and the node's exact charges when the worker ended.
#[derive(Debug)]
pub struct Ending {
    /// Unmodified wait status.
    pub status: ExitStatus,
    /// Writable memory limit the statement held at exit.
    pub limit_bytes: usize,
    /// Highest writable memory limit the statement held in the node ledger.
    pub peak_bytes: usize,
    /// Total query budget.
    pub query_memory: usize,
    /// Number of upward limit asks received from the worker.
    pub asks: usize,
    /// Number of downward limit reports received from the worker.
    pub releases: usize,
    /// The first refusal, preserved through later grants and releases.
    pub refusal: Option<Refusal>,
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
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let held = *self.charged.get_mut();
        self.memory.release(held);
    }
}

/// Standalone atomic counter wrapper so each counter holds one suppression.
struct Counter(
    #[expect(clippy::disallowed_types, reason = "standalone monotonic ledger or metric counter")]
    AtomicUsize,
);

impl Counter {
    const fn new(value: usize) -> Self {
        #[expect(
            clippy::disallowed_types,
            reason = "initializes standalone ledger or metric counter"
        )]
        Self(AtomicUsize::new(value))
    }

    fn get(&self) -> usize {
        // reason: standalone ledger or metric counter read.
        self.0.load(Ordering::Relaxed)
    }

    fn set(&self, value: usize) {
        // reason: single supervisor updates this slot's soft limit.
        self.0.store(value, Ordering::Relaxed);
    }

    fn increment(&self) {
        // reason: monotonic metric or settlement counter increment.
        let _ = self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// One slot's base, floor and peak limit, shared by both a zygote and each worker.
struct Ledger {
    base: usize,
    floor: usize,
    peak: usize,
}

impl Ledger {
    const fn new(base: usize, floor: usize) -> Self {
        Self { base, floor, peak: floor }
    }

    const fn cost(&self, limit: usize) -> Option<usize> {
        let Some(total) = self.base.checked_add(limit) else { return None };
        charge(total)
    }

    fn try_up(
        &mut self,
        limit: &Counter,
        slot: &Reservation,
        memory: &Arc<Memory>,
        needed: usize,
        wanted: usize,
    ) -> Result<usize, Refusal> {
        let current = limit.get();
        if needed > wanted || wanted <= current {
            return Err(Refusal {
                asked_bytes: needed.saturating_sub(current),
                limit_bytes: current,
                peak_bytes: self.peak,
                free_bytes: memory.free(),
                query_memory: memory.budget,
            });
        }
        if let Some(wanted_cost) = self.cost(wanted) {
            let delta = wanted_cost.saturating_sub(slot.held());
            if delta == 0 {
                limit.set(wanted);
                self.peak = self.peak.max(wanted);
                return Ok(wanted);
            }
            if let Reserve::Taken(guard) = memory.try_reserve(delta) {
                slot.absorb(guard);
                limit.set(wanted);
                self.peak = self.peak.max(wanted);
                return Ok(wanted);
            }
        }
        if needed <= current {
            return Ok(current);
        }
        let Some(needed_cost) = self.cost(needed) else {
            return Err(Refusal {
                asked_bytes: needed - current,
                limit_bytes: current,
                peak_bytes: self.peak,
                free_bytes: memory.free(),
                query_memory: memory.budget,
            });
        };
        let delta = needed_cost.saturating_sub(slot.held());
        match memory.try_reserve(delta) {
            Reserve::Taken(guard) => {
                slot.absorb(guard);
                limit.set(needed);
                self.peak = self.peak.max(needed);
                Ok(needed)
            }
            Reserve::Refused(free) => Err(Refusal {
                asked_bytes: needed - current,
                limit_bytes: current,
                peak_bytes: self.peak,
                free_bytes: free,
                query_memory: memory.budget,
            }),
        }
    }

    async fn wait_up(
        &mut self,
        limit: &Counter,
        slot: &Reservation,
        memory: &Arc<Memory>,
        needed: usize,
        wanted: usize,
    ) -> Option<usize> {
        let current = limit.get();
        if needed > wanted || wanted <= current {
            return None;
        }
        if needed > current && self.cost(needed).is_none_or(|cost| cost > memory.budget) {
            return None;
        }
        // Bound: waits until releases free enough pool for needed (which fits inside budget).
        loop {
            let notified = memory.freed.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Ok(granted) = self.try_up(limit, slot, memory, needed, wanted) {
                return Some(granted);
            }
            notified.await;
        }
    }

    fn down(&self, limit: &Counter, slot: &Reservation, target: usize) -> usize {
        let current = limit.get();
        let clamped = target.clamp(self.floor, current);
        let held = slot.held();
        let next_cost = self.cost(clamped).unwrap_or(held);
        if next_cost < held {
            slot.release(held - next_cost);
        }
        limit.set(clamped);
        clamped
    }
}

/// One call's socket, grant channel, pool charge and worker place, held until both sides finish.
pub struct Request {
    socket: UnixStream,
    grants: net::UnixStream,
    slot: Reservation,
    limit: Counter,
    asks: Counter,
    releases: Counter,
    #[expect(dead_code, reason = "keeps the worker place held until both sides finish")]
    permit: OwnedSemaphorePermit,
}

impl Request {
    /// The blocking socket for the call's store requests and replies.
    /// Keep it blocking and unregistered. The supervisor observes hangup on zygote loss.
    pub const fn socket(&self) -> &UnixStream {
        &self.socket
    }

    /// The worker's current soft writable memory limit according to the node's ledger.
    #[must_use]
    pub fn limit_bytes(&self) -> usize {
        self.limit.get()
    }

    /// Number of upward limit asks received from the worker so far.
    #[must_use]
    pub fn asks(&self) -> usize {
        self.asks.get()
    }

    /// Number of downward limit reports received from the worker so far.
    #[must_use]
    pub fn releases(&self) -> usize {
        self.releases.get()
    }
}

/// Dropping the status receiver cancels the worker. Keep the request while serving a read.
pub struct Call {
    /// The node's share of the slot.
    pub request: Arc<Request>,
    /// The worker's raw exit or signal. Closed if the zygote died.
    pub status: oneshot::Receiver<Ending>,
}

/// Requests from the node's Flight service and finalized head observer.
pub struct Pool<K> {
    requests: mpsc::Sender<oneshot::Sender<Call>>,
    key: watch::Sender<K>,
    abnormal_endings: Arc<Counter>,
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

    /// Total abnormal worker endings observed across this pool's lifetime.
    #[must_use]
    pub fn abnormal_endings(&self) -> usize {
        self.abnormal_endings.get()
    }
}

/// Drive until the last pool handle is dropped.
pub struct Supervisor<K> {
    requests: mpsc::Receiver<oneshot::Sender<Call>>,
    pending: Option<oneshot::Sender<Call>>,
    key: watch::Receiver<K>,
    max_workers: usize,
    pre_fork: usize,
    memory: Arc<Memory>,
    abnormal_endings: Arc<Counter>,
}

struct Memory {
    budget: usize,
    query: usize,
    stack: usize,
    call: usize,
    #[expect(
        clippy::disallowed_types,
        reason = "one pool counter shared by the current and retiring zygotes and slot drops"
    )]
    remaining: AtomicUsize,
    freed: Notify,
}

enum Reserve {
    Taken(Reservation),
    Refused(usize),
}

impl Memory {
    fn free(&self) -> usize {
        // reason: reads the current pool balance.
        self.remaining.load(Ordering::Acquire)
    }

    fn try_reserve(self: &Arc<Self>, bytes: usize) -> Reserve {
        let mut observed = 0;
        // reason: synchronizes with release before admitting or granting memory.
        let outcome = self.remaining.try_update(Ordering::Acquire, Ordering::Relaxed, |free| {
            observed = free;
            free.checked_sub(bytes)
        });
        match outcome {
            Ok(_) => Reserve::Taken(Reservation::new(Arc::clone(self), bytes)),
            Err(_) => Reserve::Refused(observed),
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
struct Abnormal {
    seen: BTreeMap<i32, usize>,
    total: Arc<Counter>,
}

impl Abnormal {
    fn new(total: Arc<Counter>) -> Self {
        Self { seen: BTreeMap::new(), total }
    }

    fn is_abnormal(status: ExitStatus) -> bool {
        !status.success() && status.code() != Some(shukuzo_allocator::EXIT_ALLOCATION)
    }

    fn record<W: Write>(&mut self, status: ExitStatus, output: &mut W) -> io::Result<()> {
        if !Self::is_abnormal(status) {
            return Ok(());
        }
        self.total.increment();
        let count = self.seen.entry(status.into_raw()).or_insert(0);
        *count += 1;
        if *count == 1 {
            writeln!(
                output,
                "query worker abnormal ending ({status}); metric: query_worker_abnormal_endings"
            )?;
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
    let Some(max_workers) = limits.cpus.get().checked_mul(PER_CORE) else {
        return Err(Error::other("worker limit overflow"));
    };
    let pre_fork = limits.pre_fork.min(max_workers);
    #[expect(clippy::disallowed_types, reason = "one shared pool counter for both zygotes")]
    let memory = Arc::new(Memory {
        budget: limits.query_memory,
        query: limits.query_bytes,
        stack: limits.stack_bytes,
        call: limits.call_bytes,
        remaining: AtomicUsize::new(limits.query_memory),
        freed: Notify::new(),
    });
    let abnormal_endings = Arc::new(Counter::new(0));
    let (requests, receiver) = mpsc::channel(max_workers);
    let (key, changes) = watch::channel(initial);
    let supervisor = Supervisor {
        requests: receiver,
        pending: None,
        key: changes,
        max_workers,
        pre_fork,
        memory,
        abnormal_endings: Arc::clone(&abnormal_endings),
    };
    Ok((Pool { requests, key, abnormal_endings }, supervisor))
}

const MALLOC_CONF: &str = "narenas:1,retain:false,background_thread:false,dirty_decay_ms:0,muzzy_decay_ms:0,oversize_threshold:0";

enum Phase {
    Starting(
        #[expect(dead_code, reason = "keeps both sockets alive in transit on Darwin")]
        (UnixStream, UnixStream),
    ),
    Waiting,
    Serving(oneshot::Sender<Ending>),
    Stopping,
}

struct Worker {
    request: Arc<Request>,
    state: Phase,
    ledger: Ledger,
    refusal: Option<Refusal>,
    grant_buf: [u8; shukuzo_allocator::MESSAGE_BYTES],
    grant_len: usize,
    grants_open: bool,
}

impl Worker {
    const fn is_waiting(&self) -> bool {
        matches!(self.state, Phase::Waiting)
    }

    const fn is_pre_forked(&self) -> bool {
        matches!(self.state, Phase::Starting(_) | Phase::Waiting)
    }
}

struct Parent {
    child: Child,
    pipe: net::UnixStream,
    workers: Vec<Option<Worker>>,
    image: Option<usize>,
    slot_cost: usize,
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

async fn write_reply(stream: &net::UnixStream, value: usize) -> io::Result<()> {
    let encoded = u64::try_from(value).map_err(Error::other)?.to_le_bytes();
    write_bytes(stream, &encoded).await
}

fn decode_message(buffer: &[u8; shukuzo_allocator::MESSAGE_BYTES]) -> (u8, usize, usize) {
    let &[op, a0, a1, a2, a3, a4, a5, a6, a7, b0, b1, b2, b3, b4, b5, b6, b7] = buffer;
    let first =
        usize::try_from(u64::from_le_bytes([a0, a1, a2, a3, a4, a5, a6, a7])).unwrap_or(usize::MAX);
    let second =
        usize::try_from(u64::from_le_bytes([b0, b1, b2, b3, b4, b5, b6, b7])).unwrap_or(usize::MAX);
    (op, first, second)
}

fn decode_ready(buffer: [u8; zygote::READY_BYTES]) -> (bool, Option<usize>) {
    let [enforced, known, b0, b1, b2, b3, b4, b5, b6, b7] = buffer;
    let image = if known != 0 {
        Some(usize::try_from(u64::from_le_bytes([b0, b1, b2, b3, b4, b5, b6, b7])).unwrap_or(0))
    } else {
        None
    };
    (enforced != 0, image)
}

enum Action {
    Kill(usize),
    Settle { index: usize, op: u8, first: usize, second: usize },
}

fn poll_grants(worker: &mut Worker, index: usize, context: &mut Context<'_>) -> Poll<Action> {
    // Bound: reads at most one 17-byte settlement message per ready turn.
    loop {
        match worker.request.grants.poll_read_ready(context) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(_)) => return Poll::Ready(Action::Kill(index)),
            Poll::Ready(Ok(())) => {}
        }
        let Some(rest) = worker.grant_buf.get_mut(worker.grant_len..) else {
            return Poll::Ready(Action::Kill(index));
        };
        match worker.request.grants.try_read(rest) {
            Ok(0) => {
                worker.grants_open = false;
                return Poll::Pending;
            }
            Ok(read) => {
                worker.grant_len += read;
                if worker.grant_len == shukuzo_allocator::MESSAGE_BYTES {
                    worker.grant_len = 0;
                    let (op, first, second) = decode_message(&worker.grant_buf);
                    return Poll::Ready(Action::Settle { index, op, first, second });
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(_) => return Poll::Ready(Action::Kill(index)),
        }
    }
}

async fn action(workers: &mut [Option<Worker>]) -> Action {
    future::poll_fn(|context| {
        for (index, worker) in workers.iter_mut().enumerate() {
            let Some(worker) = worker else { continue };
            let Phase::Serving(sender) = &mut worker.state else { continue };
            if sender.poll_closed(context).is_ready() {
                return Poll::Ready(Action::Kill(index));
            }
            if !worker.grants_open {
                continue;
            }
            if let Poll::Ready(event) = poll_grants(worker, index, context) {
                return Poll::Ready(event);
            }
        }
        Poll::Pending
    })
    .await
}

// Only a hangup proves an orphan released its memory. Leave buffered replies to the caller.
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
    ledger: &mut Ledger,
    limit: &Counter,
    zygote_hold: &Reservation,
    memory: &Arc<Memory>,
    message: &[u8; shukuzo_allocator::MESSAGE_BYTES],
) -> io::Result<usize> {
    let (op, first, second) = decode_message(message);
    match op {
        shukuzo_allocator::OP_UP => {
            let mut probe = [0_u8; 1];
            tokio::select! {
                granted = ledger.wait_up(limit, zygote_hold, memory, first, second) => Ok(granted.unwrap_or(0)),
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
        shukuzo_allocator::OP_DOWN => Ok(ledger.down(limit, zygote_hold, first)),
        _ => Err(Error::from(ErrorKind::InvalidData)),
    }
}

async fn handshake(
    pipe: &mut net::UnixStream,
    grants: &mut net::UnixStream,
    memory: &Arc<Memory>,
    zygote_hold: &Reservation,
) -> io::Result<(bool, Option<usize>)> {
    let mut ready = [0_u8; zygote::READY_BYTES];
    let mut ready_len = 0;
    let mut grant_buf = [0_u8; shukuzo_allocator::MESSAGE_BYTES];
    let mut grant_len = 0;
    let mut grants_open = true;
    let mut ledger = Ledger::new(0, memory.query);
    let limit = Counter::new(memory.query);
    // Bound: reads until the 10-byte ready report completes or pipe closes.
    while ready_len < zygote::READY_BYTES {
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
                        &mut ledger,
                        &limit,
                        zygote_hold,
                        memory,
                        &grant_buf,
                    )
                    .await?;
                    write_reply(grants, answer).await?;
                }
            }
        }
    }
    Ok(decode_ready(ready))
}

fn slot_cost_for(image: Option<usize>, memory: &Memory) -> io::Result<(usize, usize)> {
    let img = image.unwrap_or(0);
    let Some(base) = memory.stack.checked_add(memory.call) else {
        return Err(Error::other("slot base overflow"));
    };
    let Some(floor) = img.checked_add(memory.query) else {
        return Err(Error::other("slot floor overflow"));
    };
    let Some(slot_cost) = Ledger::new(base, floor).cost(floor) else {
        return Err(Error::other("slot page-table charge overflow"));
    };
    let Some(minimum) =
        img.checked_mul(2).and_then(charge).and_then(|parents| parents.checked_add(slot_cost))
    else {
        return Err(Error::other("minimum budget overflow"));
    };
    Ok((slot_cost, minimum))
}

async fn reconcile_image(
    image: Option<usize>,
    memory: &Arc<Memory>,
    zygote_hold: &Reservation,
) -> io::Result<usize> {
    let (slot_cost, minimum) = slot_cost_for(image, memory)?;
    if memory.budget < minimum {
        return Err(Error::other(format!(
            "query memory {} bytes is below the {minimum} bytes required",
            memory.budget
        )));
    }
    let Some(image_cost) = charge(image.unwrap_or(0)) else {
        return Err(Error::other("image charge overflow"));
    };
    let held = zygote_hold.held();
    if image_cost <= held {
        zygote_hold.release(held - image_cost);
    } else {
        let guard = memory.reserve(image_cost - held).await;
        zygote_hold.absorb(guard);
    }
    Ok(slot_cost)
}

fn handle_worker_settle(
    memory: &Arc<Memory>,
    worker: &mut Worker,
    op: u8,
    first: usize,
    second: usize,
) -> Option<usize> {
    match op {
        shukuzo_allocator::OP_UP => {
            worker.request.asks.increment();
            match worker.ledger.try_up(
                &worker.request.limit,
                &worker.request.slot,
                memory,
                first,
                second,
            ) {
                Ok(granted) => Some(granted),
                Err(refusal) => {
                    let _ = worker.refusal.get_or_insert(refusal);
                    Some(0)
                }
            }
        }
        shukuzo_allocator::OP_DOWN => {
            worker.request.releases.increment();
            Some(worker.ledger.down(&worker.request.limit, &worker.request.slot, first))
        }
        _ => None,
    }
}

impl Parent {
    async fn start(
        max_workers: usize,
        declaration: UnixStream,
        memory: Arc<Memory>,
    ) -> io::Result<(Self, bool)> {
        let Some(initial) = charge(memory.query) else {
            return Err(Error::other("zygote memory charge overflow"));
        };
        if initial > memory.budget {
            return Err(Error::other(format!(
                "query memory {} bytes is below the {initial} bytes required to start",
                memory.budget
            )));
        }
        let zygote_hold = memory.reserve(initial).await;
        let (socket, inherited) = UnixStream::pair()?;
        socket.set_nonblocking(true)?;
        let mut pipe = net::UnixStream::from_std(socket)?;
        let (grants_node, grants_zygote) = UnixStream::pair()?;
        grants_node.set_nonblocking(true)?;
        let mut grants_node = net::UnixStream::from_std(grants_node)?;
        #[expect(
            clippy::disallowed_methods,
            reason = "the zygote is the running executable, never an operator path"
        )]
        let binary = std::env::current_exe()?;
        let mut command = Command::new(binary);
        let _ = command
            .env(zygote::QUERY, format!("{}", memory.query))
            .env(zygote::STACK, format!("{}", memory.stack))
            .env(zygote::BUDGET, format!("{}", memory.budget));
        let mut child = command
            .env(zygote::SOCKET, "0")
            .env("MALLOC_CONF", MALLOC_CONF)
            .stdin(Stdio::from(OwnedFd::from(inherited)))
            .spawn()?;
        drop(command);
        let count = u32::try_from(max_workers).map_err(Error::other)?;
        let outcome: io::Result<_> = async {
            pass(&pipe, count, &[declaration.as_fd(), grants_zygote.as_fd()]).await?;
            let (enforced, image) =
                handshake(&mut pipe, &mut grants_node, &memory, &zygote_hold).await?;
            drop((declaration, grants_zygote, grants_node));
            let slot_cost = reconcile_image(image, &memory, &zygote_hold).await?;
            Ok((enforced, image, slot_cost))
        }
        .await;
        let (enforced, image, slot_cost) = match outcome {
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
        Ok((Self { child, pipe, workers, image, slot_cost, zygote_hold, memory }, enforced))
    }

    async fn fork(&mut self, permit: OwnedSemaphorePermit) -> io::Result<()> {
        let (index, entry) = self
            .workers
            .iter_mut()
            .enumerate()
            .find(|(_, worker)| worker.is_none())
            .ok_or(ErrorKind::InvalidData)?;
        let (socket, worker_calls) = UnixStream::pair()?;
        let (grants_node, worker_grants) = UnixStream::pair()?;
        grants_node.set_nonblocking(true)?;
        let grants_node = net::UnixStream::from_std(grants_node)?;
        let waiting_limit = self.image.unwrap_or(0);
        let request = Arc::new(Request {
            socket,
            grants: grants_node,
            slot: Reservation::new(Arc::clone(&self.memory), 0),
            limit: Counter::new(waiting_limit),
            asks: Counter::new(0),
            releases: Counter::new(0),
            permit,
        });
        let slot = u32::try_from(index).map_err(Error::other)?;
        pass(&self.pipe, slot, &[worker_calls.as_fd(), worker_grants.as_fd()]).await?;
        let base = self.memory.stack + self.memory.call;
        let floor = waiting_limit + self.memory.query;
        *entry = Some(Worker {
            request,
            state: Phase::Starting((worker_calls, worker_grants)),
            ledger: Ledger::new(base, floor),
            refusal: None,
            grant_buf: [0_u8; shukuzo_allocator::MESSAGE_BYTES],
            grant_len: 0,
            grants_open: true,
        });
        Ok(())
    }

    async fn admit(
        &mut self,
        index: usize,
        caller: oneshot::Sender<Call>,
        guard: Reservation,
    ) -> io::Result<Option<oneshot::Sender<Call>>> {
        let worker =
            self.workers.get_mut(index).and_then(Option::as_mut).ok_or(ErrorKind::InvalidData)?;
        let initial_limit = worker.ledger.floor;
        worker.request.slot.absorb(guard);
        worker.request.limit.set(initial_limit);
        if write_bytes(&worker.request.grants, &[1]).await.is_err() {
            worker.request.slot.release(self.slot_cost);
            worker.request.limit.set(self.image.unwrap_or(0));
            worker.grants_open = false;
            worker.state = Phase::Stopping;
            self.pipe.write_u32_le(u32::try_from(index).map_err(Error::other)?).await?;
            return Ok(Some(caller));
        }
        let (sender, status) = oneshot::channel();
        worker.state = Phase::Serving(sender);
        let call = Call { request: Arc::clone(&worker.request), status };
        // reason: losing the caller drops its receiver and cancels the slot.
        caller.send(call).unwrap_or(());
        Ok(None)
    }

    async fn report(&mut self, slot: u32) -> io::Result<Option<ExitStatus>> {
        let index = usize::try_from(slot).map_err(Error::other)?;
        let entry = self.workers.get_mut(index).ok_or(ErrorKind::InvalidData)?;
        let worker = entry.as_mut().ok_or(ErrorKind::InvalidData)?;
        if let Phase::Starting(_) = &worker.state {
            worker.state = Phase::Waiting;
            return Ok(None);
        }
        let status = ExitStatus::from_raw(self.pipe.read_i32_le().await?);
        let exited = entry.take().ok_or(ErrorKind::InvalidData)?;
        if let Phase::Serving(send) = exited.state {
            let ending = Ending {
                status,
                limit_bytes: exited.request.limit_bytes(),
                peak_bytes: exited.ledger.peak,
                query_memory: self.memory.budget,
                asks: exited.request.asks(),
                releases: exited.request.releases(),
                refusal: exited.refusal,
            };
            // reason: a cancelled call has no receiver.
            send.send(ending).unwrap_or(());
            return Ok(if Abnormal::is_abnormal(status) { Some(status) } else { None });
        }
        Ok(None)
    }

    async fn handle(&mut self, command: Action) -> io::Result<()> {
        let index = match command {
            Action::Kill(index) => index,
            Action::Settle { index, op, first, second } => {
                let worker = self
                    .workers
                    .get_mut(index)
                    .and_then(Option::as_mut)
                    .ok_or(ErrorKind::InvalidData)?;
                if let Some(answer) = handle_worker_settle(&self.memory, worker, op, first, second)
                {
                    if write_reply(&worker.request.grants, answer).await.is_ok() {
                        return Ok(());
                    }
                    worker.grants_open = false;
                }
                index
            }
        };
        self.pipe.write_u32_le(u32::try_from(index).map_err(Error::other)?).await?;
        if let Some(Some(worker)) = self.workers.get_mut(index) {
            worker.state = Phase::Stopping;
        }
        Ok(())
    }

    async fn finish(mut self) -> io::Result<ExitStatus> {
        drop(self.pipe);
        let status = self.child.wait().await?;
        drop(self.zygote_hold);
        for worker in self.workers.into_iter().flatten() {
            drop(worker.state);
            worker.request.socket.shutdown(Shutdown::Write)?;
            closed(&worker.request.socket).await?;
            drop(worker.request);
        }
        Ok(status)
    }

    async fn retire(mut self) -> io::Result<Vec<ExitStatus>> {
        let drained = self.drain().await;
        let status = self.finish().await?;
        if !status.success() {
            return Err(Error::other(format!("query zygote ended with {status}")));
        }
        drained
    }

    async fn drain(&mut self) -> io::Result<Vec<ExitStatus>> {
        let mut abnormal = Vec::new();
        for (index, worker) in self.workers.iter().enumerate() {
            if worker.as_ref().is_some_and(Worker::is_pre_forked) {
                self.pipe.write_u32_le(u32::try_from(index).map_err(Error::other)?).await?;
            }
        }
        // Bound: each exit removes one slot and no slot is refilled here.
        while self.workers.iter().any(Option::is_some) {
            tokio::select! {
                command = action(&mut self.workers) => self.handle(command).await?,
                slot = self.pipe.read_u32_le() => {
                    if let Some(status) = self.report(slot?).await? {
                        abnormal.push(status);
                    }
                }
            }
        }
        Ok(abnormal)
    }
}

#[derive(Clone, Copy)]
enum Enforcement {
    Enforced,
    NotEnforced,
}

fn write_start_line<W: Write>(
    memory: &Memory,
    image: Option<usize>,
    max_workers: usize,
    enforcement: Enforcement,
    output: &mut W,
) -> io::Result<()> {
    let state = match enforcement {
        Enforcement::Enforced => "enforced",
        Enforcement::NotEnforced => "not enforced",
    };
    match image {
        Some(bytes) => writeln!(
            output,
            "query memory {} bytes, image {bytes} bytes, {} pool bytes, {max_workers} max workers, limit {state}",
            memory.budget,
            memory.free(),
        ),
        None => writeln!(
            output,
            "query memory {} bytes, image unknown, {} pool bytes, {max_workers} max workers, limit {state}",
            memory.budget,
            memory.free(),
        ),
    }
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

impl<K> Supervisor<K> {
    /// Start a zygote for each distinct declaration, retaining at most one retiring parent.
    /// Each load supplies a fresh worker-side socket for the current declaration.
    pub async fn run<F: FnMut(&K) -> io::Result<UnixStream>, W: Write + Send>(
        mut self,
        mut load: F,
        output: &mut W,
    ) -> io::Result<()> {
        let permits = Arc::new(Semaphore::new(self.max_workers));
        let mut retiring = JoinSet::new();
        let mut abnormal = Abnormal::new(Arc::clone(&self.abnormal_endings));
        // Bound: each generation ends on shutdown, a key change or loss of the control connection.
        loop {
            let declaration = load(&self.key.borrow_and_update())?;
            let (mut parent, enforced) =
                Parent::start(self.max_workers, declaration, Arc::clone(&self.memory)).await?;
            let enforcement =
                if enforced { Enforcement::Enforced } else { Enforcement::NotEnforced };
            write_start_line(&self.memory, parent.image, self.max_workers, enforcement, output)?;
            match self.serve(&permits, &mut parent, &mut retiring, &mut abnormal, output).await {
                Ok(true) => {
                    let _ = retiring.spawn(parent.retire());
                }
                Ok(false) => {
                    let stopped = parent.retire().await;
                    if let Some(previous) = retiring.join_next().await {
                        abnormal.record_all(&previous??, output)?;
                    }
                    abnormal.record_all(&stopped?, output)?;
                    return Ok(());
                }
                Err(error) => {
                    let status = parent.finish().await?;
                    writeln!(output, "query zygote stopped ({status}): {error}")?;
                }
            }
        }
    }

    async fn serve<W: Write + Send>(
        &mut self,
        permits: &Arc<Semaphore>,
        parent: &mut Parent,
        retiring: &mut JoinSet<io::Result<Vec<ExitStatus>>>,
        abnormal: &mut Abnormal,
        output: &mut W,
    ) -> io::Result<bool> {
        // Bound: consume one event per pass until shutdown, replacement or a new declaration.
        loop {
            if self.pending.as_ref().is_some_and(oneshot::Sender::is_closed) {
                self.pending = None;
            }
            let free = parent
                .workers
                .iter()
                .position(|worker| worker.as_ref().is_some_and(Worker::is_waiting));
            let notified = self.memory.freed.notified();
            tokio::pin!(notified);
            if self.pending.is_some() && free.is_some() {
                let _ = notified.as_mut().enable();
                if let Reserve::Taken(guard) = self.memory.try_reserve(parent.slot_cost) {
                    let index = free.ok_or(ErrorKind::InvalidData)?;
                    let caller = self.pending.take().ok_or(ErrorKind::InvalidData)?;
                    self.pending = parent.admit(index, caller, guard).await?;
                    continue;
                }
            }
            let pre_forked = parent
                .workers
                .iter()
                .filter(|worker| worker.as_ref().is_some_and(Worker::is_pre_forked))
                .count();
            tokio::select! {
                biased;
                Some(previous) = retiring.join_next(), if !retiring.is_empty() => {
                    record_retiring(previous, abnormal, output)?;
                }
                changed = self.key.changed(), if retiring.is_empty() => return Ok(changed.is_ok()),
                command = action(&mut parent.workers) => parent.handle(command).await?,
                slot = parent.pipe.read_u32_le() => {
                    if let Some(status) = parent.report(slot?).await? {
                        abnormal.record(status, output)?;
                    }
                }
                permit = Arc::clone(permits).acquire_owned(), if pre_forked < self.pre_fork => {
                    parent.fork(permit.map_err(Error::other)?).await?;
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
                () = &mut notified, if self.pending.is_some() && free.is_some() => {}
            }
        }
    }
}
