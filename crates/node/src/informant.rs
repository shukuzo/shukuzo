//! One immutable status from completed store, sync and worker outputs.
//! The same capture supplies the informant's periodic status and backfill lines; import
//! notifications produce their own events.

pub(crate) mod metrics;
pub(crate) mod rpc;

use core::fmt::Write as _;
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use chrono::{DateTime, SecondsFormat, Utc};
use futures::StreamExt as _;
use sc_client_api::BlockchainEvents as _;
use sc_client_api::client::BlockImportNotification;
use sc_network::Multiaddr;
use sc_network::service::traits::NetworkService;
use sc_network_sync::types::BadPeer;
use sc_network_sync::{SyncStatus, SyncingService, WarpSyncPhase};
use sc_transaction_pool_api::TransactionPool as _;
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use sp_consensus::SyncOracle as _;

use crate::cli::logging::{self, event};
use crate::service::Client;
use crate::warp::{Climb, Warping};

/// How often the informant reads the sync status.
const TICK: Duration = Duration::from_secs(1);

/// How often the status line is written outside live operation, as sc-informant writes its own
/// (`informant/src/lib.rs:55`).
pub(crate) const STATUS: Duration = Duration::from_secs(5);

/// The peer progress deadline during sync and while waiting for announcements.
const STALL: Duration = Duration::from_secs(60);

/// The interval between live and backfill reports and the history kept for sync rates.
const PROGRESS: Duration = Duration::from_secs(60);

const RATE_SAMPLES: usize = 61;

const _: () = assert!(
    PROGRESS.as_secs() / TICK.as_secs() + 1 == 61,
    "the inclusive sample count over PROGRESS at TICK spacing is 61",
);

/// A sync's sampled progress, with a separate summary for imports during major sync.
struct Catchup {
    summary: (Instant, u32),
    samples: VecDeque<(Instant, u32)>,
}

/// What the node is doing, for the stall warning: a warp, whose steps are its progress, or
/// following the chain, which progresses when its best block advances or executes.
enum Phase {
    Warping,
    /// Following since `progress`, the phase's start, last best-block advance or last tick with an
    /// executing block; `stalled` once the stall was named.
    Following {
        progress: Instant,
        stalled: bool,
    },
}

/// The status phase with the active warp or wait witness that selected it.
enum Stage {
    Warp(WarpStep),
    /// Recording block hashes down to `to`, at block `next`.
    Headers {
        to: u32,
        next: u32,
    },
    /// Committing history up to the target.
    History(Climb),
    Sync,
    Waiting(String),
    Live,
}

impl Stage {
    fn phase(&self) -> rpc::Phase {
        match self {
            Self::Warp(_) => rpc::Phase::Warp,
            Self::Headers { to: _, next: _ } => rpc::Phase::Headers,
            Self::History(_) => rpc::Phase::History,
            Self::Sync => rpc::Phase::Sync,
            Self::Waiting(_) => rpc::Phase::Waiting,
            Self::Live => rpc::Phase::Live,
        }
    }

    /// Whether a warp is under way, the history it receives included.
    fn warps(&self) -> bool {
        !matches!(self, Self::Sync | Self::Waiting(_) | Self::Live)
    }
}

/// The warp state download under way: when it started and its bytes so far.
struct Download {
    block: u32,
    started: Instant,
    bytes: u64,
}

/// An instant and the wall clock read at the same moment.
#[derive(Debug, Clone, Copy)]
pub struct Moment {
    /// The monotonic clock, which rates and ages read.
    pub instant: Instant,
    /// The wall clock, which the times in lines and metrics name.
    pub wall: SystemTime,
}

impl Moment {
    /// The informant's clock, monotonic for rates and wall for the times its lines name.
    #[must_use]
    pub fn now() -> Self {
        #[expect(
            clippy::disallowed_methods,
            reason = "the informant owns the clock its rates and stall times read, as sc-informant's display reads it (`display.rs:79`)"
        )]
        let now = Self { instant: Instant::now(), wall: SystemTime::now() };
        now
    }
}

/// Completed owner outputs, containing no store reader or resource lease.
pub(crate) struct Status {
    trigger: Trigger,
    at: Moment,
    started: Moment,
    store: shukuzo_store::metrics::Status,
    ready_transactions: usize,
    sync: SyncStatus<Block>,
    warp: Option<Warping>,
    waiting: Option<u32>,
    counts: crate::backfill::Counts,
    /// The head block currently executing and when execution started, absent when idle.
    executing: Option<(u32, Instant)>,
    /// The highest block a peer announced, whether or not the store holds it.
    announced: Option<u32>,
    disconnects: (u64, Option<BadPeer>),
    /// Sync rate in blocks per second over the sampled window, absent outside sync.
    rate: Option<f64>,
}

impl Status {
    /// The announced block the store's best block has not reached.
    fn target(&self) -> Option<u32> {
        self.announced.filter(|target| *target > self.store.info.best_number)
    }

    /// Why import or backfill is waiting, ordered from store hold to peer wait.
    fn reason(&self) -> Option<String> {
        if let Some(hold) = &self.store.held {
            Some(format!("{hold}"))
        } else if self.sync.num_peers == 0 && matches!(self.trigger, Trigger::Peers) {
            Some(String::from("no connected sync peers"))
        } else {
            self.waiting.map(|block| format!("waiting for a peer serving block #{block}"))
        }
    }

    /// The phase and its witness, shared by the status log, `shukuzo_status` and `shukuzo status`.
    fn stage(&self) -> Stage {
        if let Some(Warping::Headers { to, next }) = self.warp {
            Stage::Headers { to, next }
        } else if let Some(Warping::History(climb)) = self.warp {
            Stage::History(climb)
        } else if let Some(step) = self.warp.as_ref().and_then(warping) {
            Stage::Warp(step)
        } else if self.sync.state.is_major_syncing() {
            Stage::Sync
        } else if let Some(reason) = self.reason() {
            Stage::Waiting(reason)
        } else {
            Stage::Live
        }
    }
}

/// Reasons the informant ends with a failure.
#[derive(Debug)]
pub(crate) enum InformantError {
    /// The network backend terminated.
    NetworkClosed,
}

/// The node ends with an informant failure as an I/O error.
impl From<InformantError> for Box<dyn core::error::Error + Send + Sync> {
    fn from(failure: InformantError) -> Self {
        match failure {
            InformantError::NetworkClosed => {
                Box::new(std::io::Error::other("network backend terminated"))
            }
        }
    }
}

/// Whether a head needs peers, a clock tick or an explicit request.
#[derive(Clone, Copy)]
pub(crate) enum Trigger {
    Peers,
    Timed(Duration),
    OnDemand,
}

impl Trigger {
    fn deadline(self) -> Option<Duration> {
        match self {
            Self::Peers => Some(STALL),
            Self::Timed(period) => Some(period.saturating_mul(5).max(STALL)),
            Self::OnDemand => None,
        }
    }
}

/// The services and channels the informant reads, and the channel it publishes its status on.
pub(crate) struct Params {
    pub trigger: Trigger,
    /// The process start moment, which uptime and process start metrics count from.
    pub started: Moment,
    /// The client whose import notifications the informant follows.
    pub client: Arc<Client>,
    /// The network whose status and addresses each tick reads.
    pub network: Arc<dyn NetworkService>,
    /// The pool whose ready transactions each status counts.
    pub transaction_pool: Arc<crate::service::TransactionPool>,
    /// The sync engine whose status each tick reads.
    pub sync: Arc<SyncingService<Block>>,
    /// The highest best a peer announced, with that peer.
    pub announced: tokio::sync::watch::Receiver<Option<(sc_network::PeerId, u32)>>,
    /// The disconnects reported so far and the last of them.
    pub disconnects: tokio::sync::watch::Receiver<(u64, Option<BadPeer>)>,
    /// The store each status captures.
    pub store: Arc<Store>,
    /// Where each status is published.
    pub published: tokio::sync::watch::Sender<Option<Arc<Status>>>,
    /// The lowest authenticated block before the backfill task starts.
    pub backfill_start: Option<u32>,
    /// The block backfill waits for a peer to serve.
    pub waiting: tokio::sync::watch::Receiver<Option<u32>>,
    /// The backfill's counts.
    pub counts: tokio::sync::watch::Receiver<crate::backfill::Counts>,
    /// The warp under way.
    pub warped: tokio::sync::watch::Receiver<Option<Warping>>,
    /// The head block currently executing and when execution started.
    pub head_executing: crate::prepared::HeadExecuting,
}

/// Emits the node's events until the client's import notifications or the sync engine end, with
/// `waiting` naming the block backfill waits for a peer to serve. A terminated network backend
/// ends it with that error and closes the status publication.
pub(crate) async fn run(params: Params) -> Result<(), InformantError> {
    let Params {
        trigger,
        started,
        client,
        network,
        transaction_pool,
        sync,
        announced,
        disconnects,
        store,
        published,
        backfill_start,
        waiting,
        counts,
        warped,
        head_executing,
    } = params;
    let mut imports = client.import_notification_stream().fuse();
    let mut tick = tokio::time::interval(TICK);
    let mut informant = Informant::new(Moment::now().instant);
    informant.backfill = backfill_start.map(|lowest| (lowest, None));
    informant.checkpoint = store.chain().warp_start().1.map(|fork| fork.block.1);
    // Bound: each pass takes one import notification or tick until import EOF, network failure or
    // sync closure.
    loop {
        tokio::select! {
            notification = imports.next() => {
                let Some(notification) = notification else {
                    return Ok(());
                };
                if !sync.is_major_syncing() {
                    informant.imported(Moment::now().instant, &notification);
                }
            }
            _ = tick.tick() => {
                if network.status().await.is_err() {
                    return Err(InformantError::NetworkClosed);
                }
                let Ok(sync_status) = sync.status().await else {
                    return Ok(());
                };
                let mut status = Status {
                    trigger,
                    at: Moment::now(),
                    started,
                    store: shukuzo_store::metrics::Status::capture(&store),
                    ready_transactions: transaction_pool.status().ready,
                    sync: sync_status,
                    warp: warped.borrow().clone(),
                    waiting: *waiting.borrow(),
                    counts: *counts.borrow(),
                    executing: *head_executing.borrow(),
                    announced: announced.borrow().map(|(_, height)| height),
                    disconnects: disconnects.borrow().clone(),
                    rate: None,
                };
                informant.observed(
                    &mut status,
                    || (network.external_addresses(), network.listen_addresses()),
                );
                let _ = published.send_replace(Some(Arc::new(status)));
            }
        }
    }
}

fn rfc3339(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn addresses(addresses: &[Multiaddr]) -> String {
    if addresses.is_empty() {
        return String::from("none");
    }
    addresses.iter().map(|address| format!("{address}")).collect::<Vec<_>>().join(",")
}

/// `numerator` blocks per second of `elapsed`, where any time has passed.
fn blocks_per_second(numerator: u64, elapsed: Duration) -> Option<f64> {
    if elapsed.is_zero() {
        return None;
    }
    Some(crate::cast::round_u64_to_f64(numerator) / elapsed.as_secs_f64())
}

/// Milliseconds from `earlier` to `later`, zero when `earlier` is not before it.
fn millis(later: Instant, earlier: Instant) -> u64 {
    u64::try_from(later.saturating_duration_since(earlier).as_millis())
        .expect("a span in milliseconds fits in 64 bits")
}

struct Informant {
    started: Instant,
    peers: usize,
    connected: bool,
    last_peer_left: Option<SystemTime>,
    last_block_at: Option<SystemTime>,
    phase: Phase,
    was_live: bool,
    catchup: Option<Catchup>,
    download: Option<Download>,
    previous: Option<u32>,
    /// The history step the last status line named and when, which the next line's rates
    /// count from.
    climbed: Option<(Instant, Warping)>,
    /// When status was last due and the last progress reported.
    stated: Instant,
    progress: String,
    /// The lowest block at start or at the last progress line, and when that line was written.
    backfill: Option<(u32, Option<Instant>)>,
    counts: Option<(Instant, crate::backfill::Counts)>,
    disconnects: u64,
    /// The block backfill waits for a peer to serve, and since when.
    waiting: Option<(u32, Instant)>,
    /// The warp target whose state waits for a serving peer.
    warp_waiting: Option<(u32, sp_core::H256)>,
    /// Whether the warp waits for a peer that proves finality from where it starts.
    warp_unproven: bool,
    /// The checkpoint the chain input declares, where a warp starts; otherwise it starts at
    /// genesis.
    checkpoint: Option<u32>,
}

impl Informant {
    fn new(started: Instant) -> Self {
        Self {
            started,
            peers: 0,
            connected: false,
            last_peer_left: None,
            last_block_at: None,
            phase: Phase::Following { progress: started, stalled: false },
            was_live: false,
            catchup: None,
            download: None,
            previous: None,
            climbed: None,
            stated: started,
            progress: String::new(),
            backfill: None,
            counts: None,
            disconnects: 0,
            waiting: None,
            warp_waiting: None,
            warp_unproven: false,
            checkpoint: None,
        }
    }

    fn observed<F: FnOnce() -> (Vec<Multiaddr>, Vec<Multiaddr>)>(
        &mut self,
        status: &mut Status,
        addresses: F,
    ) {
        self.disconnected(status);
        let Moment { instant: at, wall } = status.at;
        let stage = status.stage();
        let phase = stage.phase();
        let best = status.store.info.best_number;
        let finalized = status.store.info.finalized_number;
        let peers =
            usize::try_from(status.sync.num_peers).expect("a peer count fits in the address space");
        self.connection(at, wall, peers);
        self.waited_for_warp(status.warp.as_ref());
        self.downloading(at, status.warp.as_ref(), &stage);
        if phase == rpc::Phase::Sync {
            status.rate = self.sampled(at, best);
        } else {
            self.caught_up(at, best);
        }
        let live = phase == rpc::Phase::Live;
        if live && !self.was_live {
            event::Network::Live { best, finalized }.emit();
            self.stated = at;
            self.progress.clear();
        }
        self.was_live = live;
        let deadline = if live { status.trigger.deadline() } else { Some(STALL) };
        if let Some(limit) = deadline
            && self.watch_stall(&status.at, best, &stage, status.executing.as_ref(), limit)
            && status.store.held.is_none()
        {
            let (external, listen) = addresses();
            let (last_peer_left, last_block_at) = (self.last_peer_left, self.last_block_at);
            stalled(peers, last_peer_left, best, last_block_at, &external, &listen, limit);
        }
        self.waited(at, status.waiting, peers);
        self.counts(at, &status.counts);
        self.backfill(at, &status.store);
        let interval = if live { PROGRESS } else { STATUS };
        if at.saturating_duration_since(self.stated) >= interval {
            let line = self.status(status, stage);
            if live || line != self.progress {
                tracing::info!(target: "shukuzo::status", "{line}");
                self.progress = line;
                self.climbed = status.warp.clone().map(|warp| (at, warp));
            }
            self.stated = at;
        }
        self.previous = Some(best);
    }

    /// The line for the disconnects reported since the last status.
    fn disconnected(&mut self, status: &Status) {
        if status.disconnects.0 > self.disconnects {
            if let Some(BadPeer(peer, reputation)) = &status.disconnects.1 {
                event::Network::Disconnecting {
                    reports: status.disconnects.0 - self.disconnects,
                    peer: &format!("{peer}"),
                    reason: reputation.reason,
                }
                .emit();
            }
            self.disconnects = status.disconnects.0;
        }
    }

    /// The line for a peer count that leaves or reaches zero, and when the last peer left.
    fn connection(&mut self, at: Instant, wall: SystemTime, peers: usize) {
        match (self.peers, peers) {
            (0, 1..) => {
                let first = !self.connected;
                self.connected = true;
                event::Network::Connected {
                    peers,
                    ms: if first { Some(millis(at, self.started)) } else { None },
                }
                .emit();
            }
            (1.., 0) => self.last_peer_left = Some(wall),
            _ => {}
        }
        self.peers = peers;
    }

    /// The warp state download's start, its bytes so far and its line at its end.
    fn downloading(&mut self, at: Instant, warp: Option<&Warping>, stage: &Stage) {
        if let Some(Warping::Receiving { number, bytes, hash: _ }) = warp {
            let download =
                self.download.get_or_insert(Download { block: *number, started: at, bytes: 0 });
            download.bytes = *bytes;
        } else if !matches!(stage, Stage::Warp(_))
            && let Some(download) = self.download.take()
        {
            event::Warp::State {
                block: download.block,
                bytes: download.bytes,
                ms: millis(at, download.started),
            }
            .emit();
        }
    }

    /// Notes the advance of the `best` block or an in-flight block execution. Whether the node
    /// has now gone `limit` without either, once; a warp, history included, does not stall.
    fn watch_stall(
        &mut self,
        clock: &Moment,
        best: u32,
        stage: &Stage,
        executing: Option<&(u32, Instant)>,
        limit: Duration,
    ) -> bool {
        let Moment { instant: at, wall } = *clock;
        let advanced = self.previous.is_some_and(|previous| best > previous);
        if advanced {
            self.last_block_at = Some(wall);
        }
        if (advanced || executing.is_some())
            && let Phase::Following { progress: _, stalled: _ } = self.phase
        {
            self.phase = Phase::Following { progress: at, stalled: false };
        }
        if stage.warps() {
            self.phase = Phase::Warping;
            false
        } else {
            self.follows(at, limit)
        }
    }

    /// Keeps the catch-up's rate samples within `PROGRESS` and one per `TICK`.
    fn sampled(&mut self, at: Instant, best: u32) -> Option<f64> {
        let catchup = self.catchup.get_or_insert_with(|| Catchup {
            summary: (at, best),
            samples: VecDeque::with_capacity(RATE_SAMPLES),
        });
        // Bound: each pass pops the oldest sample while a second sample is at least PROGRESS
        // old, bounded by the samples already queued.
        while catchup
            .samples
            .get(1)
            .is_some_and(|(sampled, _)| at.saturating_duration_since(*sampled) >= PROGRESS)
        {
            let _ = catchup.samples.pop_front();
        }
        // Missed timer ticks can arrive together, so elapsed time bounds the sample count.
        if catchup
            .samples
            .back()
            .is_none_or(|(sampled, _)| at.saturating_duration_since(*sampled) >= TICK)
        {
            catchup.samples.push_back((at, best));
        }
        let (first_at, first_best) = catchup.samples.front()?;
        let advanced = u64::from(best.saturating_sub(*first_best));
        blocks_per_second(advanced, at.saturating_duration_since(*first_at))
    }

    /// One block's line at its import, as sc-informant prints it (`informant/src/lib.rs:110-158`),
    /// and a reorg's where the import retracted the best chain. A major sync omits the block in
    /// favour of the sampled catch-up progress, so its caller does not report it.
    fn imported(&mut self, at: Instant, notification: &BlockImportNotification<Block>) {
        if notification.is_new_best {
            self.caught_up(at, notification.header.number.saturating_sub(1));
        }
        if let Some(route) = &notification.tree_route
            && let Some(old) = route.retracted().first()
        {
            event::Blocks::Reorg {
                block: notification.header.number,
                hash: &format!("{:#x}", notification.hash),
                replaces: &format!("{:#x}", old.hash),
                ancestor: route.common_block().number,
            }
            .emit();
        }
        let block = notification.header.number;
        if notification.is_new_best {
            event::Blocks::Imported { block }.emit();
        } else {
            event::Blocks::Side { block, hash: &format!("{:#x}", notification.hash) }.emit();
        }
    }

    fn caught_up(&mut self, at: Instant, best: u32) {
        if let Some(Catchup { summary: (started, first), samples: _ }) = self.catchup.take()
            && best > first
        {
            event::Blocks::Catchup { blocks: best - first, block: best, ms: millis(at, started) }
                .emit();
        }
    }

    /// Moves to the following phase, a new phase starting with its own progress, and whether it
    /// has gone `limit` without progress, the first time it has.
    fn follows(&mut self, at: Instant, limit: Duration) -> bool {
        match &mut self.phase {
            Phase::Warping => {
                self.phase = Phase::Following { progress: at, stalled: false };
                false
            }
            Phase::Following { progress, stalled } => {
                let stalls = !*stalled && at.saturating_duration_since(*progress) >= limit;
                *stalled |= stalls;
                stalls
            }
        }
    }

    /// One line at each wait for a peer: for one that proves finality from where the warp
    /// starts, and naming the warp target whose state waits for a serving peer.
    fn waited_for_warp(&mut self, warp: Option<&Warping>) {
        let unproven = matches!(warp, Some(Warping::Unproven));
        if unproven && !self.warp_unproven {
            event::Warp::Unproven { checkpoint: self.checkpoint }.emit();
        }
        self.warp_unproven = unproven;
        let waiting = match warp {
            Some(Warping::Waiting { number, hash }) => Some((*number, *hash)),
            Some(
                Warping::Proving(_)
                | Warping::Unproven
                | Warping::Receiving { number: _, hash: _, bytes: _ }
                | Warping::Importing { number: _, hash: _ }
                | Warping::Headers { to: _, next: _ }
                | Warping::History(_),
            )
            | None => None,
        };
        if let Some((block, hash)) = waiting
            && self.warp_waiting != waiting
        {
            event::Warp::Waiting { block, hash: &format!("{hash:#x}") }.emit();
        }
        self.warp_waiting = waiting;
    }

    /// The backfill's line when no connected peer serves the block it needs next, `waiting`, and
    /// when a peer has served it.
    fn waited(&mut self, at: Instant, waiting: Option<u32>, peers: usize) {
        if self.waiting.map(|(block, _)| block) == waiting {
            return;
        }
        if let Some((block, since)) = self.waiting.take() {
            event::Backfill::Received { block, ms: millis(at, since) }.emit();
        }
        if let Some(block) = waiting {
            event::Backfill::Waiting { block, peers }.emit();
            self.waiting = Some((block, at));
        }
    }

    fn counts(&mut self, at: Instant, counts: &crate::backfill::Counts) {
        let changed = self.counts.is_none_or(|(_, previous)| previous != *counts);
        let due =
            self.counts.is_none_or(|(last, _)| at.saturating_duration_since(last) >= PROGRESS);
        if *counts != crate::backfill::Counts::default() && changed && due {
            event::Backfill::Counts {
                bytes: counts.bytes,
                refused: counts.refused,
                requested: counts.requested,
                held: counts.held,
            }
            .emit();
            self.counts = Some((at, *counts));
        }
    }

    /// Authenticated block progress behind the warp target, independent of head growth.
    fn backfill(&mut self, at: Instant, store: &shukuzo_store::metrics::Status) {
        let (Some(target), Some(lowest)) = (store.first_complete_block, store.lowest_block) else {
            return;
        };
        let wanted = store.window.floor();
        if target <= wanted {
            return;
        }
        let lowest = lowest.clamp(wanted, target);
        let finished = lowest == wanted;
        let (previous, last) = self.backfill.unwrap_or((target, None));
        let elapsed = last.map(|last| at.saturating_duration_since(last));
        if lowest < previous && (finished || elapsed.is_none_or(|time| time >= PROGRESS)) {
            event::Backfill::Progress {
                percent: u64::from(target - lowest) * 100 / u64::from(target - wanted),
                from: lowest,
                to: wanted,
                rate: elapsed
                    .and_then(|time| blocks_per_second(u64::from(previous - lowest), time)),
            }
            .emit();
            self.backfill = Some((lowest, Some(at)));
        }
    }

    /// The status line of the hash files' descent to block `to`, at block `next`, with its rate
    /// since the last line at `at`.
    fn headers(&self, to: u32, next: u32, at: Instant, peers: usize) -> String {
        let rate = if let Some((then, Warping::Headers { to: down_to, next: was })) = &self.climbed
            && *down_to == to
        {
            blocks_per_second(u64::from(was - next), at.saturating_duration_since(*then))
        } else {
            None
        };
        format!(
            "Recording hashes to #{to}, {} left, {}{}",
            shukuzo_executor::counted(u64::from(next - to + 1), "block"),
            event::peers(peers),
            event::speed(rate)
        )
    }

    /// The status line of the history cursor's `climb`, with its rates since the last line at
    /// `at`.
    fn history(&self, climb: &Climb, at: Instant) -> String {
        let Climb { from, block, to, received, executed, sending } = *climb;
        let [rate, received_rate, executed_rate] = match &self.climbed {
            Some((then, Warping::History(was))) => {
                let elapsed = at.saturating_duration_since(*then);
                [u64::from(block - was.block), received - was.received, executed - was.executed]
                    .map(|advanced| blocks_per_second(advanced, elapsed))
            }
            Some(_) | None => [None, None, None],
        };
        let percent = u64::from(block - from) * 100 / u64::from(to - from);
        let mut line = format!(
            "Building history #{block} of #{to}, {percent}%, {} sending",
            event::peers(sending)
        );
        if let (Some(total), Some(receiving), Some(executing)) =
            (rate, received_rate, executed_rate)
        {
            write!(
                line,
                ", {} blocks/s ({} received, {} executed)",
                event::rate(total),
                event::rate(receiving),
                event::rate(executing)
            )
            .expect("a String accepts every write");
        }
        line
    }

    fn status(&self, status: &Status, stage: Stage) -> String {
        let best = status.store.info.best_number;
        let finalized = status.store.info.finalized_number;
        let peers =
            usize::try_from(status.sync.num_peers).expect("a peer count fits in the address space");
        let at = status.at.instant;
        match stage {
            Stage::Warp(step) => match status.warp {
                Some(Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers })) => format!(
                    "Waiting for {} to warp, {peers} connected",
                    event::peers(required_peers)
                ),
                Some(Warping::Receiving { number, bytes, hash: _ }) => format!(
                    "Downloading state of #{number}, {} from {}",
                    logging::size(bytes),
                    event::peers(peers)
                ),
                Some(Warping::Importing { number, hash: _ }) => {
                    format!("Importing state of #{number}")
                }
                _ => {
                    let mut line = format!("{}, {}", step.as_str(), event::peers(peers));
                    line.get_mut(..1)
                        .expect("warp steps start with an ASCII letter")
                        .make_ascii_uppercase();
                    line
                }
            },
            Stage::Headers { to, next } => self.headers(to, next, at, peers),
            Stage::History(climb) => self.history(&climb, at),
            Stage::Sync => {
                let mut line = format!("Syncing #{best}");
                if let Some(target) = status.target() {
                    write!(line, " of #{target}").expect("a String accepts every write");
                }
                write!(
                    line,
                    ", finalized #{finalized}, {}{}",
                    event::peers(peers),
                    event::speed(status.rate)
                )
                .expect("a String accepts every write");
                if let Some((block, since)) = status.executing {
                    write!(
                        line,
                        ", executing #{block} for {}",
                        logging::duration(millis(at, since))
                    )
                    .expect("a String accepts every write");
                }
                if let Some(reason) = status.reason() {
                    write!(line, ", {reason}").expect("a String accepts every write");
                }
                line
            }
            Stage::Waiting(reason) => format!(
                "Waiting at #{best}, finalized #{finalized}, {}: {reason}",
                event::peers(peers)
            ),
            Stage::Live => format!("Live #{best}, finalized #{finalized}, {}", event::peers(peers)),
        }
    }
}

#[derive(Debug, Clone, Copy, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum WarpStep {
    AwaitingPeers,
    DownloadingWarpProofs,
    DownloadingTargetBlock,
    Unproven,
    Receiving,
    Waiting,
    Importing,
}

impl WarpStep {
    fn as_str(self) -> &'static str {
        match self {
            Self::AwaitingPeers => "waiting for peers",
            Self::DownloadingWarpProofs => "downloading finality proofs",
            Self::DownloadingTargetBlock => "downloading the target block",
            Self::Unproven => "waiting for a peer that proves finality",
            Self::Receiving => "downloading state",
            Self::Waiting => "waiting for peers serving state",
            Self::Importing => "importing state",
        }
    }
}

/// The warp step before the target state is imported.
fn warping(warp: &Warping) -> Option<WarpStep> {
    match warp {
        Warping::Proving(phase) => match phase {
            WarpSyncPhase::AwaitingPeers { required_peers: _ } => Some(WarpStep::AwaitingPeers),
            WarpSyncPhase::DownloadingWarpProofs => Some(WarpStep::DownloadingWarpProofs),
            WarpSyncPhase::DownloadingTargetBlock => Some(WarpStep::DownloadingTargetBlock),
            WarpSyncPhase::DownloadingState
            | WarpSyncPhase::ImportingState
            | WarpSyncPhase::DownloadingBlocks(_)
            | WarpSyncPhase::Complete => None,
        },
        Warping::Unproven => Some(WarpStep::Unproven),
        Warping::Receiving { number: _, hash: _, bytes: _ } => Some(WarpStep::Receiving),
        Warping::Waiting { number: _, hash: _ } => Some(WarpStep::Waiting),
        Warping::Importing { number: _, hash: _ } => Some(WarpStep::Importing),
        Warping::Headers { to: _, next: _ } | Warping::History(_) => None,
    }
}

/// The warning that the best block has not advanced for `STALL`, naming the node's peers,
/// when the last one left, its best block and when it last advanced, and the external
/// addresses its peers discovered for it, or the listen addresses none was discovered for.
fn stalled(
    peers: usize,
    last_peer_left: Option<SystemTime>,
    last_block: u32,
    last_block_at: Option<SystemTime>,
    external: &[Multiaddr],
    listen: &[Multiaddr],
    limit: Duration,
) {
    event::Diagnostic::Stalled {
        seconds: limit.as_secs(),
        peers,
        last_peer_left: (last_peer_left.map(rfc3339)).as_deref(),
        last_block,
        last_block_at: (last_block_at.map(rfc3339)).as_deref(),
        external: &addresses(external),
        listen: &addresses(listen),
    }
    .emit();
}

#[cfg(test)]
mod tests;
