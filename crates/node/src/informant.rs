//! One immutable status from completed store, sync, network and worker outputs.
//! The same capture supplies the informant's periodic status and backfill lines; import
//! notifications produce their own events. Status is pinned on a terminal and a heartbeat elsewhere.

pub(crate) mod metrics;
pub(crate) mod rpc;

use crate::cli::logging::event;
use crate::execution::state::Progress;
use crate::service::Client;
use crate::warp::Warping;
use chrono::{DateTime, SecondsFormat, Utc};
use core::time::Duration;
use futures::StreamExt as _;
use sc_client_api::client::BlockImportNotification;
use sc_client_api::{BlockchainEvents as _, HeaderBackend as _};
use sc_network::Multiaddr;
use sc_network::service::traits::{NetworkService, NetworkStatus};
use sc_network_sync::types::BadPeer;
use sc_network_sync::{SyncStatus, SyncingService, WarpSyncPhase};
use sc_transaction_pool_api::TransactionPool as _;
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use sp_blockchain::Info;
use sp_consensus::SyncOracle as _;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

/// How often the informant reads the sync status, as sc-informant reads it every five seconds
/// (`informant/src/lib.rs:55`); the status line it redraws moves at this rate.
const TICK: Duration = Duration::from_secs(1);

/// How long without best-block progress before the node warns that it has stalled: five of
/// Subtensor's twelve-second slots.
const STALL: Duration = Duration::from_secs(60);

/// The interval between backfill lines and the history kept for sync rates.
const PROGRESS: Duration = Duration::from_secs(60);

const RATE_SAMPLES: usize = 61;

const _: () = assert!(PROGRESS.as_secs() / TICK.as_secs() + 1 == 61);

/// What the informant reads from the network on each tick.
#[derive(Clone, Copy)]
struct Sample {
    at: Instant,
    best: u32,
    inbound: u64,
    outbound: u64,
}

/// A sync's sampled progress, with a separate summary for imports during major sync.
struct Catchup {
    summary: Option<(Instant, u32)>,
    warp: bool,
    samples: VecDeque<(Instant, u32)>,
}

/// What the node is doing, for the stall warning: a warp, whose steps are its progress, or
/// following the chain, which progresses when its best block advances.
enum Phase {
    Warping,
    /// Following since `progress`, the phase's start or its last best-block advance;
    /// `stalled` once the stall was named.
    Following {
        progress: Instant,
        stalled: bool,
    },
}

/// The warp state download under way: when it started and its bytes so far.
struct Download {
    started: Instant,
    bytes: u64,
}

/// An instant and the wall clock read at the same moment.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Moment {
    /// The monotonic clock, which rates and ages read.
    pub instant: Instant,
    /// The wall clock, which the times in lines and metrics name.
    pub wall: SystemTime,
}

/// Completed owner outputs, containing no store reader or resource lease.
pub(crate) struct Status {
    at: Moment,
    started: Moment,
    store: shukuzo_store::metrics::Status,
    ready_transactions: usize,
    sync: SyncStatus<Block>,
    network: NetworkStatus,
    warp: Option<Warping>,
    waiting: Option<u32>,
    counts: crate::backfill::Counts,
    execution: Option<Arc<crate::execution::worker::Status>>,
    /// The highest block a peer announced, whether or not the store holds it.
    announced: Option<u32>,
    disconnects: (u64, Option<BadPeer>),
}

impl Status {
    /// The announced block the store's best block has not reached.
    fn target(&self) -> Option<u32> {
        self.announced.filter(|target| *target > self.store.info.best_number)
    }
}

/// Reasons the informant ends with a failure.
#[derive(Debug)]
pub(crate) enum InformantError {
    /// The network backend terminated.
    NetworkClosed,
}

/// The node ends with an informant failure as the SDK's I/O error.
impl From<InformantError> for Box<dyn core::error::Error + Send + Sync> {
    fn from(failure: InformantError) -> Self {
        match failure {
            InformantError::NetworkClosed => {
                Box::new(sc_cli::Error::Io(std::io::Error::other("network backend terminated")))
            }
        }
    }
}

/// The services and channels the informant reads, and the channel it publishes its status on.
pub(crate) struct Params {
    /// The client whose import notifications the informant follows.
    pub client: Arc<Client>,
    /// The network whose status and addresses each tick reads.
    pub network: Arc<dyn NetworkService>,
    /// The pool whose ready transactions each status counts.
    pub transaction_pool: Arc<crate::service::TransactionPool>,
    /// The sync engine whose status each tick reads.
    pub sync: Arc<SyncingService<Block>>,
    /// The highest block a peer announced.
    pub announced: tokio::sync::watch::Receiver<Option<u32>>,
    /// The disconnects reported so far and the last of them.
    pub disconnects: tokio::sync::watch::Receiver<(u64, Option<BadPeer>)>,
    /// The store each status captures.
    pub store: Arc<Store>,
    /// Where each status is published.
    pub published: tokio::sync::watch::Sender<Option<Arc<Status>>>,
    /// The block backfill waits for a peer to serve.
    pub waiting: tokio::sync::watch::Receiver<Option<u32>>,
    /// The backfill's counts.
    pub counts: tokio::sync::watch::Receiver<crate::backfill::Counts>,
    /// The warp under way.
    pub warped: tokio::sync::watch::Receiver<Option<Warping>>,
    /// The execution worker's status.
    pub execution: tokio::sync::watch::Receiver<Option<Arc<crate::execution::worker::Status>>>,
}

/// Emits the node's events until the client's import notifications or the sync engine end, with
/// `waiting` naming the block backfill waits for a peer to serve. A terminated network backend
/// ends it with that error and closes the status publication.
pub(crate) async fn run(params: Params) -> Result<(), InformantError> {
    let Params {
        client,
        network,
        transaction_pool,
        sync,
        announced,
        disconnects,
        store,
        published,
        waiting,
        counts,
        warped,
        execution,
    } = params;
    let mut imports = client.import_notification_stream().fuse();
    let mut tick = tokio::time::interval(TICK);
    let started = now();
    let mut informant = Informant::new(started.instant);
    loop {
        tokio::select! {
            notification = imports.next() => {
                let Some(notification) = notification else {
                    return Ok(());
                };
                if !sync.is_major_syncing() {
                    informant.imported(now().instant, &notification, &client);
                }
            }
            _ = tick.tick() => {
                let Ok(network_status) = network.status().await else {
                    return Err(InformantError::NetworkClosed);
                };
                let Ok(sync_status) = sync.status().await else {
                    return Ok(());
                };
                let status = Arc::new(Status {
                    at: now(),
                    started,
                    store: shukuzo_store::metrics::Status::capture(&store),
                    ready_transactions: transaction_pool.status().ready,
                    sync: sync_status,
                    network: network_status,
                    warp: warped.borrow().clone(),
                    waiting: *waiting.borrow(),
                    counts: *counts.borrow(),
                    execution: execution.borrow().clone(),
                    announced: *announced.borrow(),
                    disconnects: disconnects.borrow().clone(),
                });
                let _ = published.send_replace(Some(Arc::clone(&status)));
                informant.observed(
                    &status,
                    || (network.external_addresses(), network.listen_addresses()),
                );
            }
        }
    }
}

/// The informant's clock, monotonic for rates and wall for the times its lines name.
fn now() -> Moment {
    #[expect(
        clippy::disallowed_methods,
        reason = "the informant owns the clock its rates and stall times read, as sc-informant's display reads it (`display.rs:79`)"
    )]
    let now = Moment { instant: Instant::now(), wall: SystemTime::now() };
    now
}

fn rfc3339(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn addresses(addresses: &[Multiaddr]) -> String {
    addresses.iter().map(|address| format!("{address}")).collect::<Vec<_>>().join(",")
}

/// `numerator` per second of `elapsed`, where any time has passed.
fn per_second(numerator: u64, elapsed: Duration) -> Option<u64> {
    let millis =
        u64::try_from(elapsed.as_millis()).expect("an interval in milliseconds fits in 64 bits");
    numerator.saturating_mul(1000).checked_div(millis)
}

/// Milliseconds from `earlier` to `later`, zero when `earlier` is not before it.
fn millis(later: Instant, earlier: Instant) -> u64 {
    u64::try_from(later.saturating_duration_since(earlier).as_millis())
        .expect("a span in milliseconds fits in 64 bits")
}

/// The time `remaining` takes at `rate` per second, where the rate is known and positive.
fn eta(remaining: u64, rate: Option<u64>) -> Option<u64> {
    let rate = rate.filter(|rate| *rate > 0)?;
    Some(remaining.saturating_mul(1000) / rate)
}

/// What the status line shows the node doing.
#[derive(Clone, Copy)]
struct View<'warp> {
    /// The block a sync heads for, when a peer announced one above the best block.
    target: Option<u32>,
    /// The warp under way.
    warp: Option<&'warp Warping>,
    /// Whether the node syncs towards `target` or in a major sync.
    syncing: bool,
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
    previous: Option<Sample>,
    backfill: Option<(Instant, u32)>,
    counts: Option<(Instant, crate::backfill::Counts)>,
    execution: Option<Arc<crate::execution::worker::Status>>,
    disconnects: u64,
    /// The block backfill waits for a peer to serve, and since when.
    waiting: Option<(u32, Instant)>,
    /// The warp target whose state waits for a serving peer.
    warp_waiting: Option<(u32, sp_core::H256)>,
    /// Whether the warp waits for a peer that proves finality from the declared checkpoint.
    warp_unproven: bool,
    /// The held blocks at the store's bound that the last line named.
    held: Option<shukuzo_store::Unproven>,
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
            backfill: None,
            counts: None,
            execution: None,
            disconnects: 0,
            waiting: None,
            warp_waiting: None,
            warp_unproven: false,
            held: None,
        }
    }

    fn observed(
        &mut self,
        status: &Status,
        addresses: impl FnOnce() -> (Vec<Multiaddr>, Vec<Multiaddr>),
    ) {
        self.disconnected(status);
        self.execution(status.execution.as_ref());
        let Moment { instant: at, wall } = status.at;
        let (target, warp) = (status.target(), status.warp.as_ref());
        let info = &status.store.info;
        let peers =
            usize::try_from(status.sync.num_peers).expect("a peer count fits in the address space");
        let sample = Sample {
            at,
            best: info.best_number,
            inbound: status.network.total_bytes_inbound,
            outbound: status.network.total_bytes_outbound,
        };
        let major = status.sync.state.is_major_syncing();
        let (store, waiting) = (&status.store, status.waiting);
        let counts = status.counts;
        self.connection(at, wall, peers);
        let warping = warping(warp);
        self.waited_for_warp(warp);
        self.downloading(at, warping.as_ref());
        let syncing = major || target.is_some_and(|target| info.best_number < target);
        if !syncing {
            self.caught_up(at, info.best_number);
        }
        match (&mut self.catchup, syncing) {
            (None, true) => {
                let mut samples = VecDeque::with_capacity(RATE_SAMPLES);
                samples.push_back((at, info.best_number));
                self.catchup = Some(Catchup {
                    summary: if major { Some((at, info.best_number)) } else { None },
                    warp: warping.is_some(),
                    samples,
                });
            }
            (Some(catchup), true) => {
                catchup.warp |= warping.is_some();
                if major && catchup.summary.is_none() {
                    catchup.summary = Some((at, info.best_number));
                }
            }
            (Some(_), false) => self.catchup = None,
            (None, false) => {}
        }
        let connected = !syncing && peers > 0;
        let live = connected && warping.is_none() && waiting.is_none();
        if live && !self.was_live {
            event::Network::Live { best: info.best_number, finalized: info.finalized_number }
                .emit();
        }
        self.was_live = live;
        self.watch_stall(&status.at, info.best_number, peers, warping.as_ref(), addresses);
        self.waited(at, waiting, peers);
        self.held(store.unproven.as_ref());
        self.counts(at, &counts);
        let backfill = self.backfill(at, store);
        self.sampled(at, info.best_number);
        self.status(&View { target, warp, syncing }, info, peers, &sample, backfill);
        self.previous = Some(sample);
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
    fn downloading(&mut self, at: Instant, warping: Option<&(WarpStep, Option<Progress>)>) {
        match (&mut self.download, warping) {
            (None, Some((_, Some(progress)))) => {
                self.download = Some(Download { started: at, bytes: progress.bytes });
            }
            (Some(download), Some((_, Some(progress)))) => download.bytes = progress.bytes,
            (Some(download), None) => {
                event::Warp::State { bytes: download.bytes, ms: millis(at, download.started) }
                    .emit();
                self.download = None;
            }
            _ => {}
        }
    }

    /// Notes the advance of the `best` block, and warns once that it has not advanced for
    /// `STALL`, naming the `peers` connected.
    fn watch_stall(
        &mut self,
        clock: &Moment,
        best: u32,
        peers: usize,
        warping: Option<&(WarpStep, Option<Progress>)>,
        addresses: impl FnOnce() -> (Vec<Multiaddr>, Vec<Multiaddr>),
    ) {
        let Moment { instant: at, wall } = *clock;
        if self.previous.is_some_and(|previous| best > previous.best) {
            self.last_block_at = Some(wall);
            if let Phase::Following { progress: _, stalled: _ } = self.phase {
                self.phase = Phase::Following { progress: at, stalled: false };
            }
        }
        let stalls = if warping.is_some() {
            self.phase = Phase::Warping;
            false
        } else {
            self.follows(at)
        };
        if stalls {
            let (external, listen) = addresses();
            stalled(peers, self.last_peer_left, best, self.last_block_at, &external, &listen);
        }
    }

    /// Keeps the catch-up's rate samples within `PROGRESS` and one per `TICK`.
    fn sampled(&mut self, at: Instant, best: u32) {
        if let Some(catchup) = &mut self.catchup {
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
                .is_some_and(|(sampled, _)| at.saturating_duration_since(*sampled) >= TICK)
            {
                catchup.samples.push_back((at, best));
            }
        }
    }

    /// One block's line at its import, as sc-informant prints it (`informant/src/lib.rs:110-158`),
    /// and a reorg's where the import retracted the best chain. A major sync omits the block in
    /// favour of the sampled catch-up progress, so its caller does not report it.
    fn imported(
        &mut self,
        at: Instant,
        notification: &BlockImportNotification<Block>,
        client: &Client,
    ) {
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
        event::Blocks::Imported {
            block: notification.header.number,
            hash: &format!("{:#x}", notification.hash),
            extrinsics: None,
            finalized: client.info().finalized_number,
        }
        .emit();
    }

    fn caught_up(&mut self, at: Instant, best: u32) {
        if let Some(catchup) = &mut self.catchup
            && let Some((started, first)) = catchup.summary.take()
            && !catchup.warp
            && best > first
        {
            event::Blocks::Catchup { blocks: best - first, block: best, ms: millis(at, started) }
                .emit();
        }
    }

    /// Moves to the following phase, a new phase starting with its own progress, and whether it
    /// has gone `STALL` without progress, the first time it has.
    fn follows(&mut self, at: Instant) -> bool {
        match &mut self.phase {
            Phase::Warping => {
                self.phase = Phase::Following { progress: at, stalled: false };
                false
            }
            Phase::Following { progress, stalled } => {
                let stalls = !*stalled && at.saturating_duration_since(*progress) >= STALL;
                *stalled |= stalls;
                stalls
            }
        }
    }

    /// One line at each wait for a peer: for one that proves finality from the declared
    /// checkpoint, and naming the warp target whose state waits for a serving peer.
    fn waited_for_warp(&mut self, warp: Option<&Warping>) {
        let unproven = matches!(warp, Some(Warping::Unproven));
        if unproven && !self.warp_unproven {
            event::Warp::Unproven.emit();
        }
        self.warp_unproven = unproven;
        let waiting = match warp {
            Some(Warping::Waiting { number, hash }) => Some((*number, *hash)),
            Some(
                Warping::Proving(_)
                | Warping::Unproven
                | Warping::Receiving { number: _, hash: _, progress: _ }
                | Warping::Importing { number: _, hash: _ },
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

    /// The line naming the held blocks at the store's bound and what lets them be finalized,
    /// once each time either changes.
    fn held(&mut self, held: Option<&shukuzo_store::Unproven>) {
        if self.held.as_ref() == held {
            return;
        }
        self.held = held.copied();
        let Some(held) = held else { return };
        match held.awaiting {
            shukuzo_store::Awaiting::Proof => event::Finality::Held {
                first: held.finalized.1 + 1,
                best: held.best,
                limit: held.limit,
            }
            .emit(),
            shukuzo_store::Awaiting::Declaration { block } => {
                event::Finality::Undeclared { block }.emit();
            }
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

    fn execution(&mut self, status: Option<&Arc<crate::execution::worker::Status>>) {
        let Some(status) = status else {
            self.execution = None;
            return;
        };
        let previous = self.execution.as_deref();
        if previous == Some(status.as_ref()) {
            return;
        }
        event::Execution::Status {
            validated: status.validated,
            trust: status.trust,
            paused: status.paused,
            receiving: status.slots.receiving,
            running: status.slots.running,
            waiting: status.slots.waiting,
            progress: previous.is_none_or(|previous| {
                (previous.validated, previous.trust, previous.paused)
                    != (status.validated, status.trust, status.paused)
            }),
        }
        .emit();
        self.execution = Some(Arc::clone(status));
    }

    /// Authenticated block progress behind the warp target, independent of head growth.
    fn backfill(&mut self, at: Instant, store: &shukuzo_store::metrics::Status) -> Option<u64> {
        let (Some(target), Some(lowest)) = (store.first_complete_block, store.lowest_block) else {
            return None;
        };
        let wanted = store.window.floor();
        if target <= wanted {
            return None;
        }
        let lowest = lowest.clamp(wanted, target);
        let percent = u64::from(target - lowest) * 100 / u64::from(target - wanted);
        let finished = lowest == wanted;
        let due = match self.backfill {
            None => at.saturating_duration_since(self.started) >= PROGRESS,
            Some((last, previous)) => {
                previous != lowest && (finished || at.saturating_duration_since(last) >= PROGRESS)
            }
        };
        if due {
            let rate = self.backfill.and_then(|(last, previous)| {
                per_second(
                    u64::from(previous.saturating_sub(lowest)),
                    at.saturating_duration_since(last),
                )
            });
            event::Backfill::Progress {
                percent,
                from: lowest,
                to: target,
                rate,
                eta_ms: eta(u64::from(lowest - wanted), rate),
            }
            .emit();
            self.backfill = Some((at, lowest));
        }
        if !finished { Some(percent) } else { None }
    }

    /// The status line from what the node reads: a warp names no block, because the client holds
    /// none above genesis until the target's state is imported, and states its download by the
    /// percent of the key space received and the bytes so far, because the state's size is not
    /// known.
    fn status(
        &self,
        view: &View<'_>,
        info: &Info<Block>,
        peers: usize,
        sample: &Sample,
        backfill: Option<u64>,
    ) {
        let View { target, warp, syncing } = *view;
        let reason = match (peers, self.waiting) {
            (0, _) => Some(String::from("no connected sync peers")),
            (_, Some((block, _))) => Some(format!("waiting for a peer serving block #{block}")),
            (_, None) => None,
        };
        if let Some((step, progress)) = warping(warp) {
            event::Status::Warp {
                step: step.as_str(),
                percent: progress.map(|progress| progress.percent),
                done: progress.map(|progress| progress.bytes),
                peers,
            }
            .emit();
        } else if syncing {
            let rate = self.catchup.as_ref().and_then(|catchup| {
                catchup.samples.front().and_then(|(at, best)| {
                    per_second(
                        u64::from(sample.best.saturating_sub(*best)),
                        sample.at.saturating_duration_since(*at),
                    )
                })
            });
            event::Status::Sync {
                best: info.best_number,
                target,
                remaining: target.map(|target| target.saturating_sub(info.best_number)),
                reason: reason.as_deref(),
                percent: target
                    .filter(|target| *target > 0)
                    .map(|target| u64::from(info.best_number) * 100 / u64::from(target)),
                rate,
                eta_ms: target.and_then(|target| {
                    eta(u64::from(target.saturating_sub(info.best_number)), rate)
                }),
                peers,
            }
            .emit();
        } else if let Some(reason) = reason {
            event::Status::Waiting {
                best: info.best_number,
                finalized: info.finalized_number,
                peers,
                waiting: self.waiting.map(|(block, _)| block),
                reason: &reason,
            }
            .emit();
        } else {
            event::Status::Live {
                best: info.best_number,
                finalized: info.finalized_number,
                peers,
                backfill,
                inbound: rate(self.previous.as_ref(), sample, sample.inbound, |taken| {
                    taken.inbound
                }),
                outbound: rate(self.previous.as_ref(), sample, sample.outbound, |taken| {
                    taken.outbound
                }),
            }
            .emit();
        }
    }
}

/// Bytes per second from the `previous` sample to `sample`, where `then` reads the counter that
/// `now` is the current value of.
fn rate(
    previous: Option<&Sample>,
    sample: &Sample,
    now: u64,
    then: fn(&Sample) -> u64,
) -> Option<u64> {
    let previous = previous?;
    per_second(now.saturating_sub(then(previous)), sample.at.saturating_duration_since(previous.at))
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

/// The warp step under way and its state progress, where the warp has not yet imported its
/// target's state.
fn warping(warp: Option<&Warping>) -> Option<(WarpStep, Option<Progress>)> {
    match warp? {
        Warping::Proving(phase) => match phase {
            WarpSyncPhase::AwaitingPeers { required_peers: _ } => {
                Some((WarpStep::AwaitingPeers, None))
            }
            WarpSyncPhase::DownloadingWarpProofs => Some((WarpStep::DownloadingWarpProofs, None)),
            WarpSyncPhase::DownloadingTargetBlock => Some((WarpStep::DownloadingTargetBlock, None)),
            WarpSyncPhase::DownloadingState
            | WarpSyncPhase::ImportingState
            | WarpSyncPhase::DownloadingBlocks(_)
            | WarpSyncPhase::Complete => None,
        },
        Warping::Unproven => Some((WarpStep::Unproven, None)),
        Warping::Receiving { progress, number: _, hash: _ } => {
            Some((WarpStep::Receiving, Some(*progress)))
        }
        Warping::Waiting { number: _, hash: _ } => Some((WarpStep::Waiting, None)),
        Warping::Importing { number: _, hash: _ } => Some((WarpStep::Importing, None)),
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
) {
    let external = match external {
        [] => String::from("none"),
        discovered => addresses(discovered),
    };
    event::Warning::Stalled {
        seconds: STALL.as_secs(),
        peers,
        last_peer_left: (last_peer_left.map(rfc3339)).as_deref(),
        last_block,
        last_block_at: (last_block_at.map(rfc3339)).as_deref(),
        external: &external,
        listen: &(addresses(listen)),
    }
    .emit();
}

#[cfg(test)]
mod tests;
