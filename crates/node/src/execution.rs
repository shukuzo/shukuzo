#[expect(
    clippy::disallowed_macros,
    reason = "Yokeable's generated debug assertion compares type sizes; the derive proves lifetime covariance, and no product validation relies on the assertion"
)]
pub(crate) mod api;
pub mod executor;
pub(crate) mod scratch;
pub mod state;
pub mod worker;
pub(crate) use worker::worker;

use core::num::NonZeroUsize;
use core::time::Duration;
use core::{error, fmt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::Mutex;
use shukuzo_core::block::Header;
use shukuzo_store::chain::Chain;

/// An authenticated historical input disagrees with its verifier or execution.
#[derive(Debug)]
pub enum Mismatch {
    /// The runtime panicked or trapped executing the block.
    Execution(Box<sp_blockchain::Error>),
    /// The import request breaks a rule of historical import; the rule is attached.
    Import(&'static str),
    /// The block's state differs from its authenticated header, or its parent is not held.
    State(Box<sp_blockchain::Error>),
    /// The BABE verifier refused the block; its report is attached, the only form the
    /// verifier's string-erased error leaves.
    Verifier(String),
}

impl fmt::Display for Mismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Execution(_) => f.write_str("historical execution failed"),
            Self::Import(rule) => f.write_str(rule),
            Self::State(_) => f.write_str("historical state differs from its authenticated header"),
            Self::Verifier(report) => f.write_str(report),
        }
    }
}

impl error::Error for Mismatch {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Execution(source) | Self::State(source) => Some(&**source),
            Self::Import(_) | Self::Verifier(_) => None,
        }
    }
}

/// Reasons historical execution stops.
#[derive(Debug)]
pub enum ExecutionError {
    /// A runtime API call failed.
    Api(Arc<sp_api::ApiError>),
    /// BABE refused the import for a reason of its own.
    Babe(Box<sc_consensus_babe::Error<shukuzo_core::block::Block>>),
    /// A blockchain call of the SDK failed.
    Blockchain(Box<sp_blockchain::Error>),
    /// `--history-executions` plus the head's 2 runtimes exceeds the SDK's `u8` cache capacity.
    Cache,
    /// The SDK client was not built.
    Client(Box<sc_service::Error>),
    /// The SDK's consensus refused the import.
    Consensus(Box<sp_consensus::Error>),
    /// The runtime executor failed.
    Executor(Arc<shukuzo_executor::Failure>),
    /// `--history-executions` plus the head's 64 instances exceeds the executor's `u32` count.
    Instances,
    /// The execution `(parent, end]` conflicts with work at `at` through `through`.
    Overlap {
        /// The execution's starting state.
        parent: u32,
        /// The execution's last block.
        end: u32,
        /// The first block of the conflicting work.
        at: u32,
        /// The last block of the conflicting work.
        through: u32,
    },
    /// An authenticated historical input disagrees with its verifier or execution.
    Refused(Mismatch),
    /// The execution scratch saved at `block` cannot be resumed from.
    Scratch {
        /// The scratch's end block.
        block: u32,
        /// What its BABE metadata lacks.
        problem: &'static str,
        /// Why it was not read, where reading it failed.
        source: Option<Box<dyn error::Error + Send + Sync>>,
    },
    /// The span `(parent, end]` does not cover whole file ranges.
    Span {
        /// The span's starting state.
        parent: u32,
        /// The span's last block.
        end: u32,
    },
    /// The execution's starting state at `block` was not received.
    State {
        /// The starting state's block.
        block: u32,
        /// Why it was not received.
        source: Box<sp_blockchain::Error>,
    },
    /// The execution stopped.
    Stopped,
    /// The store failed; the inner error says why.
    Store(shukuzo_store::StoreError),
    /// The block runs code this binary cannot prepare.
    Unsupported(shukuzo_store::Unsupported),
    /// An execution task was cancelled or panicked.
    Task(tokio::task::JoinError),
}

/// The advice every unusable execution scratch's message ends with.
pub(crate) const RESEED: &str =
    "Remove this scratch directory; the execution will reseed through its normal start";

impl fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api(_) => f.write_str("historical runtime API failed"),
            Self::Babe(_) => f.write_str("historical BABE import failed"),
            Self::Blockchain(source) => fmt::Display::fmt(source, f),
            Self::Cache => f.write_str(
                "--history-executions plus the head's 2 runtimes exceeds the SDK u8 cache capacity",
            ),
            Self::Client(source) => fmt::Display::fmt(source, f),
            Self::Consensus(source) => fmt::Display::fmt(source, f),
            Self::Executor(_) => f.write_str("historical runtime executor failed"),
            Self::Instances => f.write_str(
                "--history-executions plus the head's 64 instances exceeds the executor's u32 instances",
            ),
            Self::Overlap { parent, end, at, through } => write!(
                f,
                "execution ({parent}, {end}] conflicts with work at #{at} through #{through}"
            ),
            Self::Refused(source) => fmt::Display::fmt(source, f),
            Self::Scratch { block, problem, source: _ } => {
                write!(f, "execution scratch saved at block {block} {problem}")
            }
            Self::Span { parent, end } => write!(
                f,
                "invalid history execution span ({parent}, {end}]: expected whole file ranges"
            ),
            Self::State { block, source: _ } => {
                write!(f, "receive execution starting state #{block}")
            }
            Self::Stopped => f.write_str("historical execution stopped"),
            Self::Store(source) => fmt::Display::fmt(source, f),
            Self::Task(_) => f.write_str("historical execution task failed"),
            Self::Unsupported(fact) => fmt::Display::fmt(fact, f),
        }
    }
}

impl error::Error for ExecutionError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Api(source) => Some(&**source),
            Self::Babe(source) => Some(&**source),
            Self::Blockchain(source) => error::Error::source(&**source),
            Self::Client(source) => error::Error::source(&**source),
            Self::Consensus(source) => error::Error::source(&**source),
            Self::Executor(source) => Some(&**source),
            Self::Scratch { block: _, problem: _, source: Some(source) } => Some(&**source),
            Self::State { block: _, source } => Some(&**source),
            Self::Refused(source) => error::Error::source(source),
            Self::Store(source) => error::Error::source(source),
            Self::Task(source) => Some(source),
            Self::Cache
            | Self::Instances
            | Self::Scratch { block: _, problem: _, source: None }
            | Self::Overlap { parent: _, end: _, at: _, through: _ }
            | Self::Span { parent: _, end: _ }
            | Self::Stopped
            | Self::Unsupported(_) => None,
        }
    }
}

impl ExecutionError {
    /// Whether the failure refuses its range, which no later attempt in this process runs.
    pub(crate) const fn refuses(&self) -> bool {
        matches!(self, Self::Refused(_) | Self::Unsupported(_))
    }

    pub(crate) fn lacking(block: u32, problem: &'static str) -> Self {
        Self::Scratch { block, problem, source: None }
    }

    pub(crate) fn unread(
        block: u32,
        problem: &'static str,
        source: impl error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Scratch { block, problem, source: Some(Box::new(source)) }
    }
}

impl From<Mismatch> for ExecutionError {
    fn from(source: Mismatch) -> Self {
        Self::Refused(source)
    }
}

impl From<Box<sp_blockchain::Error>> for ExecutionError {
    fn from(source: Box<sp_blockchain::Error>) -> Self {
        Self::Blockchain(source)
    }
}

impl From<Box<sp_consensus::Error>> for ExecutionError {
    fn from(source: Box<sp_consensus::Error>) -> Self {
        Self::Consensus(source)
    }
}

impl From<shukuzo_store::StoreError> for ExecutionError {
    fn from(source: shukuzo_store::StoreError) -> Self {
        Self::Store(source)
    }
}

impl From<Box<sc_service::Error>> for ExecutionError {
    fn from(source: Box<sc_service::Error>) -> Self {
        Self::Client(source)
    }
}

impl From<tokio::task::JoinError> for ExecutionError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self::Task(source)
    }
}

/// BABE string-erased failures stay operational; only surfaced typed block checks refuse.
fn consensus_error(error: sp_consensus::Error) -> ExecutionError {
    let sp_consensus::Error::Other(cause) = error else {
        return ExecutionError::Consensus(Box::new(error));
    };
    let cause = match cause.downcast::<sc_consensus_babe::Error<shukuzo_core::block::Block>>() {
        Ok(cause) => cause,
        Err(cause) => {
            return ExecutionError::Consensus(Box::new(sp_consensus::Error::Other(cause)));
        }
    };
    match *cause {
        sc_consensus_babe::Error::Client(inner)
        | sc_consensus_babe::Error::FetchParentHeader(inner) => {
            ExecutionError::Blockchain(Box::new(inner))
        }
        sc_consensus_babe::Error::RuntimeApi(inner) => ExecutionError::Api(Arc::new(inner)),
        sc_consensus_babe::Error::MultiplePreRuntimeDigests
        | sc_consensus_babe::Error::NoPreRuntimeDigest
        | sc_consensus_babe::Error::MultipleEpochChangeDigests
        | sc_consensus_babe::Error::MultipleConfigChangeDigests
        | sc_consensus_babe::Error::SlotMustIncrease(..)
        | sc_consensus_babe::Error::HeaderBadSeal(..)
        | sc_consensus_babe::Error::HeaderUnsealed(..)
        | sc_consensus_babe::Error::SlotAuthorNotFound
        | sc_consensus_babe::Error::SecondarySlotAssignmentsDisabled
        | sc_consensus_babe::Error::BadSignature(..)
        | sc_consensus_babe::Error::InvalidAuthor(..)
        | sc_consensus_babe::Error::NoSecondaryAuthorExpected
        | sc_consensus_babe::Error::VrfVerificationFailed
        | sc_consensus_babe::Error::VrfThresholdExceeded(..)
        | sc_consensus_babe::Error::ExpectedEpochChange(..)
        | sc_consensus_babe::Error::UnexpectedConfigChange
        | sc_consensus_babe::Error::UnexpectedEpochChange => {
            ExecutionError::from(Mismatch::Verifier(shukuzo_core::error::report(&*cause)))
        }
        sc_consensus_babe::Error::Extraction(..)
        | sc_consensus_babe::Error::FetchEpoch(..)
        | sc_consensus_babe::Error::TooFarInFuture(..)
        | sc_consensus_babe::Error::ParentUnavailable(..)
        | sc_consensus_babe::Error::ParentBlockNoAssociatedWeight(..)
        | sc_consensus_babe::Error::CheckInherents(..)
        | sc_consensus_babe::Error::CheckInherentsUnhandled(..)
        | sc_consensus_babe::Error::CreateInherents(..)
        | sc_consensus_babe::Error::BackgroundWorkerTerminated
        | sc_consensus_babe::Error::ForkTree(..) => ExecutionError::Babe(cause),
    }
}

/// Blocks after the starting state through a whole file range's last block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    parent: u32,
    end: u32,
}

impl Span {
    pub fn new(chain: &Chain, parent: u32, end: u32) -> Result<Self, ExecutionError> {
        let starts_range = parent == 0 || chain.is_file_range_end(parent);
        if parent >= end || !chain.is_file_range_end(end) || !starts_range {
            return Err(ExecutionError::Span { parent, end });
        }
        Ok(Self { parent, end })
    }

    pub fn parent(self) -> u32 {
        self.parent
    }
    pub fn end(self) -> u32 {
        self.end
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub span: Span,
    pub block: u32,
    pub cause: String,
}

impl Refusal {
    fn emit(&self) {
        crate::cli::logging::event::Execution::Refused {
            block: self.block,
            from: self.span.parent(),
            to: self.span.end(),
            cause: &self.cause,
        }
        .emit();
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    pub receiving: usize,
    pub running: usize,
    pub waiting: usize,
    pub refused: Vec<Arc<Refusal>>,
}

#[derive(Debug, Clone)]
enum Phase {
    Waiting,
    Stored,
    Receiving { retry: bool },
    Running,
    Stopped,
    Refused(Arc<Refusal>),
}

struct Work {
    cursor: u32,
    end: u32,
    in_flight: Option<u32>,
    phase: Phase,
    /// How long this work's last executed block took.
    last: Option<Duration>,
}

/// Whether a peer is connected to ask for a starting state.
#[derive(Debug, Clone, Copy)]
pub enum Connection {
    Connected,
    Disconnected,
}

struct Schedule {
    chain: Arc<Chain>,
    slots: NonZeroUsize,
    seed: Option<Duration>,
    work: BTreeMap<u32, Work>,
    boundaries: BTreeSet<u32>,
    unserved: BTreeSet<u32>,
    window: Option<u32>,
    floor: u32,
    failure: Option<ExecutionError>,
}

/// Handles own their scheduler and cannot start, advance or complete the same work twice.
/// One state reception runs at a time; running slots stay owned until their last range records.
///
/// The window is cut once into one span per slot, at file-range ends, and spans are never split
/// again: the window costs at most one starting state per slot. The lowest span starts at the
/// window's first block, so the validated prefix grows from there while the others execute
/// ahead; a span whose lower neighbour reaches it ends that neighbour's span there, where both
/// executions are root-checked against the same header.
pub struct Scheduler(Arc<Mutex<Schedule>>);

/// The state the executed ranges reach from `state` without executing a block: the last block of
/// the run the store joins from the block after it, or `state` when that block is unexecuted.
fn executed(ranges: &[(u32, u32)], state: u32) -> u32 {
    // reason: no block follows the last block number.
    let Some(next) = state.checked_add(1) else { return state };
    match shukuzo_store::execution::joined(ranges.iter().copied(), next) {
        Some(through) => through,
        None => state,
    }
}

#[clippy::has_significant_drop]
struct Lease {
    schedule: Arc<Mutex<Schedule>>,
    parent: u32,
}

pub struct Reservation {
    lease: Lease,
}

pub struct Run {
    lease: Lease,
}

pub enum Step {
    Block(Pending),
    Complete(Complete),
}

pub struct Pending {
    lease: Lease,
    number: u32,
}

pub struct Complete(Run);

/// The runtimes the executor keeps: the head's `cache`, and one beside it for each
/// execution slot, whose blocks may run a runtime the head no longer does.
pub fn runtimes(slots: usize, cache: u8) -> Result<u8, ExecutionError> {
    let runtimes = usize::from(cache).checked_add(slots).ok_or(ExecutionError::Cache)?;
    let Ok(runtimes) = u8::try_from(runtimes) else { return Err(ExecutionError::Cache) };
    Ok(runtimes)
}

/// The calls the SDK executor runs at once of one runtime before a further call waits
/// (`sc-executor-wasmtime` `runtime.rs:46,124`).
pub const HEAD_INSTANCES: usize = 64;

/// The calls the executor runs at once, of all runtimes.
///
/// The head's import, JSON-RPC, the pool and
/// the calls they make inside a call, such as an offchain submission's validation, run one runtime
/// at a time and keep the SDK's `HEAD_INSTANCES`, so they wait exactly where the SDK's node waits.
/// Each execution slot holds an instance for each whole block it executes, on a runtime the head
/// may no longer run, so it has one beside them: 4 slots give 68, where the SDK's node reserves 64
/// for each of its `runtimes` runtimes.
pub fn instances(slots: usize) -> Result<usize, ExecutionError> {
    HEAD_INSTANCES
        .checked_add(slots)
        .filter(|instances| u32::try_from(*instances).is_ok())
        .ok_or(ExecutionError::Instances)
}

impl Scheduler {
    pub fn new(slots: NonZeroUsize, span: Span, chain: Arc<Chain>) -> Self {
        let mut schedule = Schedule::empty(slots, span, chain);
        let cuts = schedule.cuts(span);
        schedule.cut(span, &BTreeSet::new(), &cuts);
        Self(Arc::new(Mutex::new(schedule)))
    }

    /// Receives authenticated boundary pairs, each a block and the block after it. A boundary is
    /// usable only once its pair links, and cannot start inside an existing BABE epoch tree; the
    /// genesis boundary is the pair of genesis and block 1.
    pub fn available(&self, pairs: &[[Header; 2]]) {
        let mut schedule = self.0.lock();
        let mut refused = Vec::new();
        for [parent, child] in pairs {
            let listed = schedule.work.contains_key(&parent.number)
                || schedule.window == Some(parent.number);
            if parent.number != 0 && !listed && !schedule.chain.is_file_range_end(parent.number) {
                continue;
            }
            if parent.number.checked_add(1) != Some(child.number)
                || child.parent_hash != parent.hash()
            {
                let _ = schedule.boundaries.remove(&parent.number);
                let _ = schedule.unserved.insert(parent.number);
                refused.extend(
                    schedule.unusable(parent.number, "starting-state boundary headers do not link"),
                );
                continue;
            }
            let babe = crate::service::engines::is_babe_digest;
            if babe(parent) && babe(child) && schedule.window != Some(parent.number) {
                refused.extend(
                    schedule.unusable(parent.number, "starting state lies inside a BABE era"),
                );
            } else {
                let _ = schedule.boundaries.insert(parent.number);
                let _ = schedule.unserved.remove(&parent.number);
                if let Some(Work {
                    phase: Phase::Receiving { retry },
                    cursor: _,
                    end: _,
                    in_flight: _,
                    last: _,
                }) = schedule.work.get_mut(&parent.number)
                {
                    *retry = true;
                }
            }
        }
        drop(schedule);
        for refusal in refused {
            refusal.emit();
        }
    }

    /// Reconstructs only unexecuted work: each gap in the executed blocks above the window's
    /// first block, from the state before it, cut at the saved states and the window's cuts inside
    /// it. The cuts are those of the window whose last block is the span's end, after `origin`, so
    /// every start of one execution cuts the same blocks: a restart resumes the spans it stopped,
    /// however far the window rose. A saved end may repeat the last recorded range.
    fn restart(
        slots: NonZeroUsize,
        span: Span,
        chain: Arc<Chain>,
        ranges: &[(u32, u32)],
        saved: &BTreeSet<u32>,
        origin: u32,
    ) -> Self {
        let mut schedule = Schedule::empty(slots, span, chain);
        schedule.window = if span.parent != 0 { Some(span.parent) } else { None };
        let cuts = schedule.cuts(Span { parent: origin, end: span.end });
        let mut parent = executed(ranges, span.parent);
        while parent < span.end {
            // reason: the block after `parent` is unexecuted, so the next range starts above it.
            let next = ranges.iter().map(|&(from, _)| from).find(|&from| from > parent + 1);
            let end = match next {
                Some(from) => (from - 1).min(span.end),
                None => span.end,
            };
            schedule.cut(Span { parent, end }, saved, &cuts);
            parent = executed(ranges, end);
        }
        Self(Arc::new(Mutex::new(schedule)))
    }

    fn restore(&self) -> Option<Run> {
        let mut schedule = self.0.lock();
        if schedule
            .work
            .values()
            .filter(|work| matches!(work.phase, Phase::Running | Phase::Receiving { retry: _ }))
            .count()
            >= schedule.slots.get()
        {
            return None;
        }
        let (&parent, work) =
            schedule.work.iter_mut().find(|(_, work)| matches!(work.phase, Phase::Stored))?;
        work.phase = Phase::Running;
        Some(Run { lease: Lease { schedule: Arc::clone(&self.0), parent } })
    }

    /// Waiting work moves up to the window's first block; received and running work keep their
    /// starting block, and its lease, until the window passes their end. Stopped work keeps its
    /// saved scratch separate until restart.
    fn floor(&self, floor: u32, target: u32, ranges: &[(u32, u32)]) {
        let mut schedule = self.0.lock();
        if schedule.floor == floor {
            return;
        }
        schedule.floor = floor;
        schedule.window = if floor != 0 { Some(floor) } else { None };
        schedule.boundaries.retain(|at| *at >= floor);
        schedule.unserved.retain(|at| *at >= floor);
        schedule.work.retain(|_, work| {
            work.end > floor
                || matches!(
                    work.phase,
                    Phase::Running | Phase::Receiving { retry: _ } | Phase::Stopped
                )
        });
        let mut refused = None;
        for (_, mut work) in schedule.work.extract_if(..floor, |_, work| {
            !matches!(work.phase, Phase::Running | Phase::Receiving { retry: _ } | Phase::Stopped)
        }) {
            if let Phase::Refused(ref mut refusal) = work.phase
                && refusal.block >= floor
            {
                work.cursor = floor;
                Arc::make_mut(refusal).span.parent = floor;
                refused = Some(work);
            }
        }
        if let Some(work) = refused {
            let _ = schedule.work.insert(floor, work);
        }
        if floor >= target {
            return;
        }
        let parent = executed(ranges, floor);
        if parent >= target
            || schedule.work.iter().any(|(&start, work)| start <= parent && work.end > parent)
        {
            return;
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "a range with no upper bound cannot have its bounds inverted"
        )]
        let following = schedule.work.range(parent..).next();
        let end = match following {
            Some((&next, _)) => next.min(target),
            None => target,
        };
        if parent < end {
            schedule.insert(parent, end, None);
        }
    }

    /// The block whose starting state is being received, which may lie below the risen window.
    fn receiving(&self) -> Option<u32> {
        let schedule = self.0.lock();
        schedule
            .work
            .iter()
            .find(|(_, work)| matches!(work.phase, Phase::Receiving { retry: _ }))
            .map(|(&parent, _)| parent)
    }

    fn check(&self) -> Result<(), ExecutionError> {
        let failure = self.0.lock().failure.take();
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn status(&self) -> Status {
        let schedule = self.0.lock();
        let mut status = Status::default();
        for work in schedule.work.values() {
            match &work.phase {
                Phase::Waiting | Phase::Stored | Phase::Stopped => status.waiting += 1,
                Phase::Receiving { retry: _ } => status.receiving += 1,
                Phase::Running => status.running += 1,
                Phase::Refused(refusal) => status.refused.push(Arc::clone(refusal)),
            }
        }
        status
    }

    /// Reserves the lowest waiting span whose starting state is authenticated, before reception.
    /// A span is asked for only while its lower neighbour would not reach it before its state
    /// arrives, at the last reception's time; one it would reach first joins it, and one whose
    /// neighbour has no measured block yet waits for it. Without a reception time, an
    /// authenticated span may use the free slot.
    pub fn reserve(&self, connection: Connection) -> Option<Reservation> {
        let mut guard = self.0.lock();
        let schedule = &mut *guard;
        if schedule.work.values().any(|work| matches!(work.phase, Phase::Receiving { retry: _ }))
            || schedule.work.values().filter(|work| matches!(work.phase, Phase::Running)).count()
                >= schedule.slots.get()
        {
            return None;
        }
        let mut from = 0;
        let parent = loop {
            #[expect(
                clippy::disallowed_methods,
                reason = "a range with no upper bound cannot have its bounds inverted"
            )]
            let parent = schedule
                .work
                .range(from..)
                .find(|(_, work)| matches!(work.phase, Phase::Waiting))
                .map(|(&parent, _)| parent)?;
            // reason: waiting work starts below its end, a u32.
            from = parent + 1;
            #[expect(
                clippy::disallowed_methods,
                reason = "a range with no lower bound cannot have its bounds inverted"
            )]
            let lower = schedule
                .work
                .range(..parent)
                .next_back()
                .filter(|(_, work)| work.end == parent && matches!(work.phase, Phase::Running))
                .map(|(_, work)| match work.in_flight {
                    Some(block) => (block, work.last),
                    None => (work.cursor, work.last),
                });
            if let Some((reached, last)) = lower
                && let Some(seed) = schedule.seed
            {
                let Some(last) = last else { continue };
                if last.checked_mul(parent - reached).is_some_and(|reaching| reaching <= seed) {
                    let _ = schedule.join(parent);
                    continue;
                }
            }
            let asked = matches!(connection, Connection::Connected) || parent == 0;
            if schedule.boundaries.contains(&parent)
                && !schedule.unserved.contains(&parent)
                && asked
            {
                break parent;
            }
        };
        // reason: the loop above found this waiting work while this guard excludes every writer.
        schedule.work.get_mut(&parent).expect("the loop found this waiting span").phase =
            Phase::Receiving { retry: false };
        Some(Reservation { lease: Lease { schedule: Arc::clone(&self.0), parent } })
    }
}

impl Schedule {
    /// The work a live lease holds: only the handle of a lease starts, advances or removes it.
    fn leased(&mut self, parent: u32) -> &mut Work {
        self.work.get_mut(&parent).expect("a lease's work stays scheduled while it is held")
    }

    fn empty(slots: NonZeroUsize, span: Span, chain: Arc<Chain>) -> Self {
        Self {
            chain,
            slots,
            seed: None,
            work: BTreeMap::new(),
            boundaries: BTreeSet::new(),
            unserved: BTreeSet::new(),
            window: None,
            floor: span.parent,
            failure: None,
        }
    }

    fn waiting(&mut self, parent: u32) {
        let at = parent.max(self.floor);
        if at != parent
            && let Some(work) = self.work.get(&parent)
            && at < work.end
            && let Some(other) = self.work.get(&at)
        {
            let _ = self.failure.get_or_insert(ExecutionError::Overlap {
                parent,
                end: work.end,
                at,
                through: other.end,
            });
            return;
        }
        let Some(mut work) = self.work.remove(&parent) else { return };
        let parent = parent.max(self.floor);
        if parent < work.end {
            work.cursor = parent;
            work.in_flight = None;
            work.phase = Phase::Waiting;
            work.last = None;
            let _ = self.work.insert(parent, work);
        }
    }

    /// The saved state a span starting at `parent` resumes from: one at most a file range below
    /// it inside the window.
    fn saved(&self, parent: u32, saved: &BTreeSet<u32>) -> Option<u32> {
        #[expect(
            clippy::disallowed_methods,
            reason = "every span is cut at or above the floor its schedule was built with"
        )]
        let nearest = saved.range(self.floor..=parent).next_back().copied();
        nearest.filter(|at| parent - at <= self.chain.blocks_per_file())
    }

    /// Inserts the work after `parent` through `end`, starting at the `candidate` saved state.
    fn insert(&mut self, parent: u32, end: u32, candidate: Option<u32>) {
        let parent = match candidate {
            Some(saved) => saved,
            None => parent,
        };
        let _ = self.work.insert(
            parent,
            Work {
                cursor: parent,
                end,
                in_flight: None,
                phase: if candidate.is_some() { Phase::Stored } else { Phase::Waiting },
                last: None,
            },
        );
    }

    /// The file-range ends inside `span` nearest each slot's equal share of its blocks.
    fn cuts(&self, span: Span) -> BTreeSet<u32> {
        let slots = u64::try_from(self.slots.get()).expect("the slot count fits in 64 bits");
        let blocks = u64::from(self.chain.blocks_per_file());
        let length = u64::from(span.end - span.parent);
        let mut cuts = BTreeSet::new();
        for share in 1..slots {
            let at = u64::from(span.parent) + length * share / slots;
            let file = (at + 1 + blocks / 2) / blocks;
            let Some(cut) = (file * blocks).checked_sub(1) else { continue };
            // reason: the check keeps a cut below the span's u32 end.
            if u64::from(span.parent) < cut && cut < u64::from(span.end) {
                let _ = cuts.insert(u32::try_from(cut).expect("cut below a u32 end"));
            }
        }
        cuts
    }

    /// Inserts the unexecuted `span` as spans starting at the saved states and the window's `cuts`
    /// inside it.
    fn cut(&mut self, span: Span, saved: &BTreeSet<u32>, cuts: &BTreeSet<u32>) {
        // reason: a span starts below its end, a u32.
        let inside = span.parent + 1..span.end;
        #[expect(
            clippy::disallowed_methods,
            reason = "a span starts below its end, so the bounds of `inside` are ordered"
        )]
        let starts: BTreeSet<u32> =
            saved.range(inside.clone()).chain(cuts.range(inside)).copied().collect();
        // reason: only the gap's first span may resume from a saved end below it; a span above
        // starts at a cut or a saved start, whose own saved state is that start or none.
        let mut candidate = self.saved(span.parent, saved);
        let mut parent = span.parent;
        for end in starts.into_iter().chain([span.end]) {
            self.insert(parent, end, candidate);
            candidate = if saved.contains(&end) { Some(end) } else { None };
            parent = end;
        }
    }

    /// The work ending at `parent` takes over the work starting there, which then needs no
    /// starting state: a refused span keeps its end.
    fn join(&mut self, parent: u32) -> bool {
        let Some(end) = self.work.get(&parent).map(|work| work.end) else { return false };
        #[expect(
            clippy::disallowed_methods,
            reason = "a range with no lower bound cannot have its bounds inverted"
        )]
        let Some((_, lower)) = self.work.range_mut(..parent).next_back().filter(|(_, work)| {
            work.end == parent && !matches!(work.phase, Phase::Refused(_) | Phase::Stopped)
        }) else {
            return false;
        };
        lower.end = end;
        let _ = self.work.remove(&parent);
        true
    }

    /// Waiting work whose starting state cannot be used joins the work below it, or is refused
    /// when none reaches it.
    fn unusable(&mut self, parent: u32, cause: &str) -> Option<Arc<Refusal>> {
        if !self.work.get(&parent).is_some_and(|work| matches!(work.phase, Phase::Waiting))
            || self.join(parent)
        {
            return None;
        }
        Some(self.refuse(parent, parent, String::from(cause)))
    }

    fn refuse(&mut self, parent: u32, block: u32, cause: String) -> Arc<Refusal> {
        // reason: only a span's live handle or a checked waiting span refuses it.
        let work = self.work.get_mut(&parent).expect("the refused span is in the schedule");
        let refused = Arc::new(Refusal { span: Span { parent, end: work.end }, block, cause });
        work.phase = Phase::Refused(Arc::clone(&refused));
        refused
    }
}

impl Lease {
    fn span(&self) -> Span {
        let end = self.schedule.lock().leased(self.parent).end;
        Span { parent: self.parent, end }
    }

    /// The requested block stays fixed while the window rises: the block lease taken with the
    /// request keeps its execution inputs, and a held state below the window keeps executing
    /// toward it, so only a span wholly below the window is obsolete.
    fn obsolete(&self) -> bool {
        let mut schedule = self.schedule.lock();
        let floor = schedule.floor;
        schedule.leased(self.parent).end <= floor
    }

    fn retire(self) {
        self.schedule.lock().waiting(self.parent);
    }
}

impl Reservation {
    pub fn span(&self) -> Span {
        self.lease.span()
    }

    pub fn start(self, elapsed: Duration) -> Run {
        let mut schedule = self.lease.schedule.lock();
        schedule.leased(self.lease.parent).phase = Phase::Running;
        schedule.seed = Some(elapsed);
        drop(schedule);
        Run { lease: self.lease }
    }

    /// Joins active lower work; a refused lower span keeps its end and the upper work stays separate.
    pub fn unserved(self) {
        let mut schedule = self.lease.schedule.lock();
        if self.lease.parent < schedule.floor {
            schedule.waiting(self.lease.parent);
            return;
        }
        if matches!(schedule.leased(self.lease.parent).phase, Phase::Receiving { retry: true }) {
            schedule.waiting(self.lease.parent);
            return;
        }
        // reason: this reservation is the sole handle for the receiving work.
        let _ = schedule.unserved.insert(self.lease.parent);
        if !schedule.join(self.lease.parent) {
            schedule.leased(self.lease.parent).phase = Phase::Waiting;
        }
    }

    pub fn refuse(self, cause: String) {
        let refused =
            self.lease.schedule.lock().refuse(self.lease.parent, self.lease.parent, cause);
        refused.emit();
    }
}

impl Run {
    pub fn span(&self) -> Span {
        self.lease.span()
    }

    pub fn next(self) -> Step {
        let mut schedule = self.lease.schedule.lock();
        let work = schedule.leased(self.lease.parent);
        if work.cursor == work.end {
            drop(schedule);
            return Step::Complete(Complete(self));
        }
        // reason: cursor is below the u32 end, and progress is the only cursor writer.
        let number = work.cursor.checked_add(1).expect("block before span end");
        work.in_flight = Some(number);
        drop(schedule);
        Step::Block(Pending { lease: self.lease, number })
    }
}

impl Pending {
    pub fn number(&self) -> u32 {
        self.number
    }

    pub fn progress(self, elapsed: Duration) -> Run {
        let mut schedule = self.lease.schedule.lock();
        let work = schedule.leased(self.lease.parent);
        work.cursor = self.number;
        work.in_flight = None;
        work.last = Some(elapsed);
        drop(schedule);
        Run { lease: self.lease }
    }

    pub fn refuse(self, cause: String) {
        let mut schedule = self.lease.schedule.lock();
        schedule.leased(self.lease.parent).in_flight = None;
        let refused = schedule.refuse(self.lease.parent, self.number, cause);
        drop(schedule);
        refused.emit();
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut schedule = self.schedule.lock();
        let floor = schedule.floor;
        let Some(work) = schedule.work.get_mut(&self.parent) else { return };
        match work.phase {
            Phase::Receiving { retry: _ } => {
                if work.end <= floor {
                    let _ = schedule.work.remove(&self.parent);
                } else {
                    schedule.waiting(self.parent);
                }
            }
            Phase::Running => {
                work.in_flight = None;
                work.phase = Phase::Stopped;
            }
            Phase::Waiting | Phase::Stored | Phase::Stopped | Phase::Refused(_) => {}
        }
    }
}

impl Complete {
    /// The last range has recorded before its execution slot is released; waiting work starting
    /// at its end continues it without a starting state.
    pub fn recorded(self) -> Option<Run> {
        let mut schedule = self.0.lease.schedule.lock();
        let end = schedule.leased(self.0.lease.parent).end;
        if schedule.work.get(&end).is_some_and(|above| matches!(above.phase, Phase::Waiting)) {
            let _ = schedule.join(end);
        }
        let held = schedule.leased(self.0.lease.parent);
        if held.cursor == held.end {
            let _ = schedule.work.remove(&self.0.lease.parent);
            drop(schedule);
            None
        } else {
            drop(schedule);
            Some(self.0)
        }
    }
}

/// Carries the typed importer failure across the SDK's string error boundary.
pub type Failure = Arc<Mutex<Option<ExecutionError>>>;

/// Block `block`'s failure: storage failures precede host traps; only the native runtime
/// panic/trap refuses a block, and code this binary cannot prepare refuses it for that, whether
/// a call of the store or of the executor met it.
pub(crate) fn error(
    errors: &Mutex<shukuzo_store::execution::Errors>,
    block: u32,
    source: sp_blockchain::Error,
) -> ExecutionError {
    let shukuzo_store::execution::Errors { storage, executor } =
        core::mem::take(&mut *errors.lock());
    match storage {
        Some(shukuzo_store::StoreError::Unpreparable(code)) => {
            return ExecutionError::Unsupported(shukuzo_store::Unsupported { block, code });
        }
        Some(storage) => return ExecutionError::Store(storage),
        None => {}
    }
    let Some(executor) = executor else { return ExecutionError::Blockchain(Box::new(source)) };
    match executor.as_ref() {
        shukuzo_executor::Failure::Unpreparable(code) => {
            ExecutionError::Unsupported(shukuzo_store::Unsupported {
                block,
                code: Arc::clone(code),
            })
        }
        shukuzo_executor::Failure::Sdk(failure) => {
            if matches!(
                failure.as_ref(),
                sc_executor::error::Error::RuntimePanicked(_)
                    | sc_executor::error::Error::AbortedDueToPanic(_)
                    | sc_executor::error::Error::AbortedDueToTrap(_)
            ) {
                return ExecutionError::from(Mismatch::Execution(Box::new(source)));
            }
            ExecutionError::Executor(executor)
        }
    }
}

/// Executes using the SDK client's code substitutions and applies its root-checked trie transaction.
fn prepare(
    client: &crate::service::ClientOf<shukuzo_store::execution::Backend, executor::Executor>,
    backend: &shukuzo_store::execution::Backend,
    block: &mut sc_consensus::BlockImportParams<shukuzo_core::block::Block>,
) -> Result<
    (
        sp_state_machine::StorageChanges<sp_runtime::traits::BlakeTwo256>,
        sp_storage::StateVersion,
        shukuzo_store::prepare::Prepared,
    ),
    ExecutionError,
> {
    *backend.errors().lock() = shukuzo_store::execution::Errors { storage: None, executor: None };
    let body =
        block.body.take().ok_or(Mismatch::Import("historical execution requires a block body"))?;
    crate::prepared::execute(
        client,
        shukuzo_core::block::Block { header: block.header.clone(), extrinsics: body },
        backend.scope(),
    )
    .map_err(|cause| {
        error(
            &backend.errors(),
            block.header.number,
            sp_blockchain::Error::from(crate::prepared::api_error(cause)),
        )
    })
}

/// The live queue's verifier feeds this importer; the client itself never imports historical blocks.
#[derive(Clone)]
pub struct Import {
    client: Arc<crate::service::ClientOf<shukuzo_store::execution::Backend, executor::Executor>>,
    backend: Arc<shukuzo_store::execution::Backend>,
    range: Arc<Progress>,
    chain: Arc<Chain>,
    failure: Failure,
}

/// Only records blocks already checked by the SDK verifier and the private execution importer.
#[clippy::has_significant_drop]
pub struct Progress {
    range: Mutex<Option<Recording>>,
}

/// The range being recorded and the block its span ends at; zero, which is never an executed
/// block, checkpoints every file range.
struct Recording {
    run: shukuzo_store::execution::Run,
    end: u32,
}

impl Progress {
    pub fn record(&self) -> Result<(), shukuzo_store::StoreError> {
        let mut range = self.range.lock();
        // Assembly initializes the range before exposing this recording handle.
        let Recording { run, end } =
            range.as_mut().expect("the range is initialized before recording");
        if run.number() > run.parent() {
            if run.number() == *end {
                run.record_history()?;
            } else {
                run.record()?;
            }
        }
        Ok(())
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        if let Some(Recording { run, end: _ }) = self.range.get_mut()
            && run.number() > run.parent()
        {
            crate::cli::logging::event::Execution::Unsaved { at: run.parent(), to: run.number() }
                .emit();
        }
    }
}

impl Import {
    pub(crate) fn backend(&self) -> &Arc<shukuzo_store::execution::Backend> {
        &self.backend
    }

    pub(crate) fn failure(&self) -> &Failure {
        &self.failure
    }

    fn range(&self) -> parking_lot::MappedMutexGuard<'_, Recording> {
        parking_lot::MutexGuard::map(self.range.range.lock(), |range| {
            // reason: service assembly initializes the range before exposing the SDK importer.
            range.as_mut().expect("the range is initialized before importing")
        })
    }

    /// A split cannot move the end onto the in-flight block. An unserved extension may
    /// continue a terminal range, so checkpoint it before executing the next block.
    fn end(&self, end: u32) -> Result<(), shukuzo_store::StoreError> {
        let mut range = self.range();
        let previous = range.end;
        if previous != 0 && previous == range.run.number() && end > previous {
            range.run.checkpoint()?;
        }
        range.end = end;
        Ok(())
    }

    pub(crate) fn initialize(&self, cache: usize) -> Result<(), shukuzo_store::StoreError> {
        let run = shukuzo_store::execution::Run::new(Arc::clone(&self.backend), cache)?;
        *self.range.range.lock() = Some(Recording { run, end: 0 });
        Ok(())
    }

    fn retire(&self) {
        let _ = self.range.range.lock().take();
    }

    pub(crate) fn finish(&self) -> Result<(), shukuzo_store::StoreError> {
        self.range.record()
    }

    pub(crate) fn progress(&self) -> Arc<Progress> {
        Arc::clone(&self.range)
    }

    pub(crate) fn new(
        client: Arc<
            crate::service::ClientOf<shukuzo_store::execution::Backend, executor::Executor>,
        >,
        backend: Arc<shukuzo_store::execution::Backend>,
        chain: Arc<Chain>,
    ) -> Self {
        let range = Arc::new(Progress { range: Mutex::new(None) });
        Self { client, backend, range, chain, failure: Arc::new(Mutex::new(None)) }
    }
}

#[jsonrpsee::core::async_trait]
impl sc_consensus::BlockImport<shukuzo_core::block::Block> for Import {
    type Error = sp_consensus::Error;

    async fn check_block(
        &self,
        block: sc_consensus::BlockCheckParams<shukuzo_core::block::Block>,
    ) -> Result<sc_consensus::ImportResult, Self::Error> {
        self.client.check_block(block).await
    }

    async fn import_block(
        &self,
        mut block: sc_consensus::BlockImportParams<shukuzo_core::block::Block>,
    ) -> Result<sc_consensus::ImportResult, Self::Error> {
        let result = (|| -> Result<(), ExecutionError> {
            if block.finalized || !matches!(block.state_action, sc_consensus::StateAction::Execute)
            {
                return Err(ExecutionError::from(Mismatch::Import(
                    "historical import requires execution without head or finality changes",
                )));
            }
            // reason: BABE computes fork choice against this execution's own parent. Historical
            // import never offers its block to the live client's head selection.
            block.fork_choice = Some(sc_consensus::ForkChoiceStrategy::Custom(false));
            let hash = block.post_header().hash();
            if block.post_hash.is_some_and(|cached| cached != hash) {
                return Err(ExecutionError::from(Mismatch::Import(
                    "historical post-header differs from post_hash",
                )));
            }
            let babe = crate::service::engines::is_babe_digest(&block.header);
            let epoch = if babe {
                sc_consensus_babe::find_next_epoch_digest::<shukuzo_core::block::Block>(
                    &block.header,
                )
                .map_err(|error| sp_consensus::Error::Other(Box::new(error)))
                .map_err(Box::new)?
                .is_some()
            } else {
                false
            };
            if babe {
                // BABE has consumed the parent weight before calling this inner importer.
                block.auxiliary.push((
                    sc_consensus_babe::aux_schema::block_weight_key(block.header.parent_hash),
                    None,
                ));
            }
            let (changes, version, prepared) = prepare(&self.client, &self.backend, &mut block)?;
            let mut range = self.range();
            let Recording { run, end } = &mut *range;
            let number = block.header.number;
            run.apply(&hash, changes, prepared, block.auxiliary, version)
                .map_err(|error| apply_error(number, error))?;
            if epoch {
                self.backend.clear_initial_epochs();
            }
            // reason: the run recorded the range it ended; the span's upper neighbour owns its
            // end's scratch, so only a range end inside the span saves it.
            if self.chain.is_file_range_end(run.number()) && run.number() != *end {
                run.checkpoint()?;
            }
            Ok(())
        })();
        match result {
            Ok(()) => Ok(sc_consensus::ImportResult::imported(false)),
            Err(error) => {
                let reported = shukuzo_core::error::report(&error);
                *self.failure.lock() = Some(error);
                Err(sp_consensus::Error::ClientImport(reported))
            }
        }
    }
}

/// A state-root or missing-block failure of applied block `block` is the history's fault, and
/// code its state holds that this binary cannot prepare refuses it; any other is the store's.
fn apply_error(block: u32, error: shukuzo_store::StoreError) -> ExecutionError {
    if let shukuzo_store::StoreError::Unpreparable(code) = error {
        let block = block.saturating_add(1);
        return ExecutionError::Unsupported(shukuzo_store::Unsupported { block, code });
    }
    let shukuzo_store::StoreError::CallClient(source) = error else {
        return ExecutionError::Store(error);
    };
    if matches!(
        *source,
        sp_blockchain::Error::InvalidStateRoot | sp_blockchain::Error::UnknownBlock(_)
    ) {
        return ExecutionError::Refused(Mismatch::State(source));
    }
    ExecutionError::Store(shukuzo_store::StoreError::CallClient(source))
}

#[cfg(test)]
mod tests;
