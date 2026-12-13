use core::fmt;
use core::ops::RangeInclusive;
use shukuzo_store::execution::Trust;
use std::time::Instant;

/// A block rate formatted to two decimal places for tracing fields.
struct Rate(f64);

impl fmt::Display for Rate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.2}", self.0)
    }
}

/// What the start states before it serves.
#[derive(Debug)]
pub enum Opening<'text> {
    Shukuzo {
        version: &'text str,
        chain: &'text str,
    },
    Genesis {
        hash: &'text str,
    },
    NewData {
        path: &'text str,
    },
    Data {
        path: &'text str,
        bytes: u64,
        best: u32,
        finalized: u32,
    },
    Resumed {
        from: u32,
        to: u32,
    },
    WarpSync,
    FullSync {
        best: u32,
    },
    /// The Substrate node options given whose answer the node decides itself, each named once.
    Decided {
        options: &'text str,
    },
    /// `archive` was given for a pruning flag; the store keeps what `archive-canonical` keeps.
    Archive,
}

impl Opening<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Shukuzo { version, chain } => {
                tracing::info!(
                    target: "shukuzo::node",
                    version = *version,
                    chain = *chain,
                    "Shukuzo"
                )
            }
            Self::Genesis { hash } => {
                tracing::info!(target: "shukuzo::node", hash = *hash, "Genesis")
            }
            Self::NewData { path } => {
                tracing::info!(target: "shukuzo::store", path = *path, new = true, "Data")
            }
            Self::Data { path, bytes, best, finalized } => {
                tracing::info!(
                    target: "shukuzo::store",
                    path = *path,
                    bytes = *bytes,
                    best = *best,
                    finalized = *finalized,
                    "Data"
                )
            }
            Self::Resumed { from, to } => {
                tracing::info!(target: "shukuzo::store", from = *from, to = *to, "Resumed")
            }
            Self::WarpSync => {
                tracing::info!(target: "shukuzo::sync", mode = "warp", "Sync")
            }
            Self::FullSync { best } => {
                tracing::info!(target: "shukuzo::sync", mode = "full", best = *best, "Sync")
            }
            Self::Decided { options } => {
                tracing::info!(target: "shukuzo::node", no_effect = *options, "Options")
            }
            Self::Archive => {
                tracing::info!(target: "shukuzo::store", archive = "archive-canonical", "Pruning")
            }
        }
    }
}

/// The long steps of the store's open, each stated as it begins.
#[derive(Debug)]
pub enum Settling {
    Recovering,
    Finishing { from: u32, to: u32 },
    Validating,
}

impl Settling {
    /// Announces a step of the store's open as it begins.
    pub fn announce(settling: shukuzo_store::Settling) {
        match settling {
            shukuzo_store::Settling::Recovering => Self::Recovering,
            shukuzo_store::Settling::Closing(range) => {
                Self::Finishing { from: *range.start(), to: *range.end() }
            }
            shukuzo_store::Settling::Validating => Self::Validating,
        }
        .emit();
    }

    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Recovering => {
                tracing::info!(target: "shukuzo::store", "Recovering")
            }
            Self::Finishing { from, to } => {
                tracing::info!(target: "shukuzo::store", from = *from, to = *to, "Finishing")
            }
            Self::Validating => {
                tracing::info!(target: "shukuzo::store", "Validating")
            }
        }
    }
}

/// The closing worker's derivation of the index files an earlier version left to a lookup or the
/// upgrade forgot, as stated so far: when it last stated its progress.
#[derive(Debug, Default)]
pub struct Deriving {
    stated: Option<Instant>,
}

impl Deriving {
    /// States at `now` the closed blocks `remaining` the derivation has yet to reach: first as it
    /// begins, then at most every 5 seconds, as the status line is written.
    pub fn announce(&mut self, remaining: &RangeInclusive<u32>, now: Instant) {
        if self
            .stated
            .is_some_and(|stated| now.saturating_duration_since(stated) < crate::informant::STATUS)
        {
            return;
        }
        self.stated = Some(now);
        let (block, to) = (*remaining.start(), *remaining.end());
        tracing::info!(target: "shukuzo::store", block, to, "Deriving");
    }
}

/// The addresses the node serves.
#[derive(Debug)]
pub enum Serving<'text> {
    P2P {
        addresses: &'text str,
        peer_id: &'text str,
    },
    Rpc {
        addresses: &'text str,
    },
    FlightSql {
        addresses: &'text str,
    },
    Prometheus {
        addresses: &'text str,
    },
    /// The listeners on every interface, `--rpc-external`'s JSON-RPC and Flight SQL and
    /// `--prometheus-external`'s metrics, each named with its addresses: none authenticates or
    /// encrypts, so a proxy in front provides both.
    Public {
        addresses: &'text str,
    },
    /// The blocks whose changes the node serves to peers that ask, from the first block of its
    /// first whole file range to the last block of its last.
    History {
        from: u32,
        to: u32,
    },
    /// The first changes file a peer asks for whose length, 4 GiB or more, does not fit the
    /// answer's `u32`: the node answers that range as not held.
    Unserved {
        range: u32,
        bytes: u64,
    },
}

impl Serving<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::P2P { addresses, peer_id } => {
                tracing::info!(
                    target: "shukuzo::network",
                    addresses = *addresses,
                    peer_id = *peer_id,
                    "P2P"
                )
            }
            Self::Rpc { addresses } => {
                tracing::info!(target: "shukuzo::serve", addresses = *addresses, "RPC")
            }
            Self::FlightSql { addresses } => {
                tracing::info!(target: "shukuzo::serve", addresses = *addresses, "Flight SQL")
            }
            Self::Prometheus { addresses } => {
                tracing::info!(target: "shukuzo::serve", addresses = *addresses, "Prometheus")
            }
            Self::Public { addresses } => {
                tracing::warn!(
                    target: "shukuzo::serve",
                    addresses = *addresses,
                    authentication = "none",
                    encryption = "none",
                    proxy = "required",
                    "Public"
                );
            }
            Self::History { from, to } => {
                tracing::info!(target: "shukuzo::serve", from = *from, to = *to, "History")
            }
            Self::Unserved { range, bytes } => {
                tracing::warn!(target: "shukuzo::serve", range = *range, bytes = *bytes, "Unserved")
            }
        }
    }
}

/// History received from peers below the warp target.
#[derive(Debug)]
pub enum Receiving<'text> {
    /// History is received from block `from`, the first whose state the store keeps, to the warp
    /// target `to`.
    Started { from: u32, to: u32 },
    /// A file or a block from `peer` in file range `range` refused for `reason`; the peer is not
    /// asked for it again.
    Refused { peer: &'text str, range: u32, reason: &'text (dyn core::error::Error + 'static) },
    /// History from block `from` to `to` is received.
    Complete { from: u32, to: u32 },
}

impl Receiving<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Started { from, to } => {
                tracing::info!(target: "shukuzo::sync", from = *from, to = *to, "Receiving")
            }
            Self::Refused { peer, range, reason } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    refused = *peer,
                    range = *range,
                    reason = *reason,
                    "Receiving"
                )
            }
            Self::Complete { from, to } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    from = *from,
                    to = *to,
                    complete = true,
                    "Receiving"
                )
            }
        }
    }
}

/// Peers and the head the node follows.
#[derive(Debug)]
pub enum Network<'text> {
    Connected { peers: usize, ms: Option<u64> },
    Disconnecting { reports: u64, peer: &'text str, reason: &'text str },
    Live { best: u32, finalized: u32 },
}

impl Network<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Connected { peers, ms } => {
                tracing::info!(target: "shukuzo::network", peers = *peers, ms = *ms, "Connected")
            }
            Self::Disconnecting { reports, peer, reason } => {
                tracing::debug!(
                    target: "shukuzo::network",
                    reports = *reports,
                    peer = *peer,
                    reason = *reason,
                    "Disconnecting"
                )
            }
            Self::Live { best, finalized } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    best = *best,
                    finalized = *finalized,
                    "Live"
                )
            }
        }
    }
}

/// The warp to the head.
#[derive(Debug)]
pub enum Warp<'text> {
    Proof {
        block: u32,
        ms: u64,
    },
    State {
        bytes: u64,
        ms: u64,
    },
    /// A peer left the warp: its proof does not verify, or it refused to answer, for `reason`.
    Refused {
        peer: &'text str,
        reason: &'text (dyn core::error::Error + 'static),
    },
    /// Every listed peer has left the warp without a proof that verifies from where it starts:
    /// the declared `checkpoint`, or genesis where the chain input declares none.
    Unproven {
        checkpoint: Option<u32>,
    },
    /// No connected peer serves the state of the warp target `block`.
    Waiting {
        block: u32,
        hash: &'text str,
    },
}

impl Warp<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Proof { block, ms } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    phase = "finality proofs verified",
                    block = *block,
                    ms = *ms,
                    "Warp"
                )
            }
            Self::State { bytes, ms } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    phase = "state imported",
                    bytes = *bytes,
                    ms = *ms,
                    "Warp"
                )
            }
            Self::Refused { peer, reason } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    phase = "finality proof refused",
                    peer = *peer,
                    reason = *reason,
                    "Warp"
                )
            }
            Self::Unproven { checkpoint } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    phase = if checkpoint.is_some() {
                        "waiting for a peer that proves finality from the checkpoint"
                    } else {
                        "waiting for a peer that proves finality from genesis"
                    },
                    checkpoint = *checkpoint,
                    "Warp"
                )
            }
            Self::Waiting { block, hash } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    phase = "waiting for peers serving the target state",
                    block = *block,
                    hash = *hash,
                    "Warp"
                )
            }
        }
    }
}

/// Blocks the head imported.
#[derive(Debug)]
pub enum Blocks<'text> {
    Imported { block: u32, hash: &'text str, finalized: u32 },
    Catchup { blocks: u32, block: u32, ms: u64 },
    Reorg { block: u32, hash: &'text str, replaces: &'text str, ancestor: u32 },
}

impl Blocks<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Imported { block, hash, finalized } => {
                tracing::info!(
                    target: "shukuzo::import",
                    block = *block,
                    hash = *hash,
                    finalized = *finalized,
                    "Imported"
                )
            }
            Self::Catchup { blocks, block, ms } => {
                tracing::info!(
                    target: "shukuzo::import",
                    blocks = *blocks,
                    block = *block,
                    ms = *ms,
                    "Imported"
                )
            }
            Self::Reorg { block, hash, replaces, ancestor } => {
                tracing::info!(
                    target: "shukuzo::import",
                    block = *block,
                    hash = *hash,
                    replaces = *replaces,
                    ancestor = *ancestor,
                    "Reorg"
                )
            }
        }
    }
}

/// Block backfill below the warp target.
#[derive(Debug)]
pub enum Backfill {
    Progress {
        percent: u64,
        from: u32,
        to: u32,
        rate: Option<f64>,
    },
    /// No connected peer serves `block`, the block backfill needs next.
    Waiting {
        block: u32,
        peers: usize,
    },
    /// A peer served `block` after backfill waited `ms` for one.
    Received {
        block: u32,
        ms: u64,
    },
    Counts {
        bytes: u64,
        refused: u64,
        requested: u64,
        held: u64,
    },
}

impl Backfill {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Progress { percent, from, to, rate } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    percent = *percent,
                    from = *from,
                    to = *to,
                    rate = rate.map(Rate).map(tracing::field::display),
                    "Backfill"
                )
            }
            Self::Waiting { block, peers } => {
                tracing::info!(
                    target: "shukuzo::sync",
                    waiting = *block,
                    peers = *peers,
                    "Backfill"
                )
            }
            Self::Received { block, ms } => {
                tracing::info!(target: "shukuzo::sync", received = *block, ms = *ms, "Backfill")
            }
            Self::Counts { bytes, refused, requested, held } => {
                tracing::debug!(
                    target: "shukuzo::sync",
                    bytes = *bytes,
                    refused = *refused,
                    requested = *requested,
                    held = *held,
                    "Backfill"
                )
            }
        }
    }
}

/// Historical execution.
#[derive(Debug)]
pub enum Execution<'text> {
    /// The history executions' validated block, the finality it rests on, the slots' counts and
    /// whether they pause while the head syncs.
    Status {
        validated: Option<u32>,
        trust: Trust,
        paused: bool,
        receiving: usize,
        running: usize,
        waiting: usize,
    },
    Retired {
        at: u32,
    },
    Restart {
        from: u32,
        to: u32,
    },
    /// At a stop, a slot's blocks after its saved state at `at` through `to` were executed but not
    /// saved; the next start re-executes them from that state.
    Unsaved {
        at: u32,
        to: u32,
    },
    Refused {
        block: u32,
        from: u32,
        to: u32,
        cause: &'text str,
    },
}

impl Execution<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Status { validated, trust, paused, receiving, running, waiting } => {
                let (finality, through) = match trust {
                    Trust::Warp => ("warp", None),
                    Trust::Fold { through } => ("checked", Some(*through)),
                };
                tracing::debug!(
                    target: "shukuzo::sync",
                    validated = *validated,
                    finality = finality,
                    through = through,
                    receiving = *receiving,
                    running = *running,
                    waiting = *waiting,
                    paused = *paused,
                    "Execution"
                )
            }
            Self::Retired { at } => {
                tracing::debug!(target: "shukuzo::sync", discarded = *at, "Execution")
            }
            Self::Restart { from, to } => {
                tracing::debug!(target: "shukuzo::sync", resumed = *from, to = *to, "Execution")
            }
            Self::Unsaved { at, to } => {
                tracing::debug!(target: "shukuzo::sync", saved = *at, to = *to, "Execution")
            }
            Self::Refused { block, from, to, cause } => {
                tracing::warn!(
                    target: "shukuzo::sync",
                    refused = *block,
                    from = *from,
                    to = *to,
                    cause = *cause,
                    "Execution"
                )
            }
        }
    }
}

/// The status line.
#[derive(Debug)]
pub enum Status<'text> {
    Warp {
        step: &'text str,
        percent: Option<u32>,
        bytes: Option<u64>,
        peers: usize,
    },
    Headers {
        to: u32,
        left: u32,
        rate: Option<f64>,
        peers: usize,
    },
    History {
        block: u32,
        left: u32,
        percent: u64,
        rate: Option<f64>,
        received: Option<f64>,
        executed: Option<f64>,
        sending: usize,
    },
    Sync {
        best: u32,
        finalized: u32,
        target: Option<u32>,
        remaining: Option<u32>,
        reason: Option<&'text str>,
        percent: Option<u64>,
        rate: Option<f64>,
        executing: Option<u32>,
        executing_ms: Option<u64>,
        peers: usize,
    },
    Live {
        best: u32,
        finalized: u32,
        peers: usize,
        backfill: Option<u64>,
        inbound: Option<u64>,
        outbound: Option<u64>,
    },
    Waiting {
        best: u32,
        finalized: u32,
        peers: usize,
        waiting: Option<u32>,
        reason: &'text str,
    },
}

impl Status<'_> {
    /// Sends the event through tracing.
    #[expect(clippy::too_many_lines, reason = "one tracing call for each variant of `Status`")]
    pub fn emit(&self) {
        match self {
            Self::Warp { step, percent, bytes, peers } => {
                tracing::info!(
                    target: "shukuzo::status",
                    phase = "warp",
                    step = *step,
                    percent = *percent,
                    bytes = *bytes,
                    peers = *peers,
                    "Status"
                )
            }
            Self::Headers { to, left, rate, peers } => {
                tracing::info!(
                    target: "shukuzo::status",
                    phase = "headers",
                    to = *to,
                    left = *left,
                    rate = rate.map(Rate).map(tracing::field::display),
                    peers = *peers,
                    "Status"
                )
            }
            Self::History { block, left, percent, rate, received, executed, sending } => {
                tracing::info!(
                    target: "shukuzo::status",
                    phase = "history",
                    block = *block,
                    left = *left,
                    percent = *percent,
                    rate = rate.map(Rate).map(tracing::field::display),
                    received = received.map(Rate).map(tracing::field::display),
                    executed = executed.map(Rate).map(tracing::field::display),
                    sending = *sending,
                    "Status"
                )
            }
            Self::Sync {
                best,
                finalized,
                target,
                remaining,
                reason,
                percent,
                rate,
                executing,
                executing_ms,
                peers,
            } => {
                tracing::info!(
                    target: "shukuzo::status",
                    phase = "sync",
                    best = *best,
                    finalized = *finalized,
                    target = *target,
                    remaining = *remaining,
                    reason = *reason,
                    percent = *percent,
                    rate = rate.map(Rate).map(tracing::field::display),
                    executing = *executing,
                    executing_ms = *executing_ms,
                    peers = *peers,
                    "Status"
                )
            }
            Self::Live { best, finalized, peers, backfill, inbound, outbound } => {
                tracing::info!(
                    target: "shukuzo::status",
                    phase = "live",
                    best = *best,
                    finalized = *finalized,
                    peers = *peers,
                    backfill = *backfill,
                    inbound = *inbound,
                    outbound = *outbound,
                    "Status"
                )
            }
            Self::Waiting { best, finalized, peers, waiting, reason } => {
                tracing::info!(
                    target: "shukuzo::status",
                    phase = "waiting",
                    best = *best,
                    finalized = *finalized,
                    peers = *peers,
                    waiting = *waiting,
                    reason = *reason,
                    "Status"
                )
            }
        }
    }
}

/// Conditions an operator may act on.
#[derive(Debug)]
pub enum Warning<'text> {
    Stalled {
        seconds: u64,
        peers: usize,
        last_peer_left: Option<&'text str>,
        last_block: u32,
        last_block_at: Option<&'text str>,
        external: &'text str,
        listen: &'text str,
    },
    Descriptors {
        error: &'text (dyn core::error::Error + 'static),
    },
    /// An execution checkpoint failed a check, was discarded and is recomputed.
    Discarded {
        path: &'text str,
        cause: &'text str,
    },
    /// `check-store` found an execution checkpoint damaged, which the next start discards.
    Damaged {
        error: &'text str,
    },
    /// A peer spent its duplicate block-request budget.
    Spent {
        peer: &'text str,
        from: &'text str,
        max: u32,
    },
}

impl Warning<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Stalled {
                seconds,
                peers,
                last_peer_left,
                last_block,
                last_block_at,
                external,
                listen,
            } => {
                tracing::warn!(
                    target: "shukuzo::sync",
                    seconds = *seconds,
                    peers = *peers,
                    last_peer_left = *last_peer_left,
                    last_block = *last_block,
                    last_block_at = *last_block_at,
                    external = *external,
                    listen = *listen,
                    "Stalled"
                )
            }
            Self::Descriptors { error } => {
                tracing::warn!(target: "shukuzo::node", error = *error, "Descriptors")
            }
            Self::Discarded { path, cause } => {
                tracing::warn!(
                    target: "shukuzo::sync",
                    discarded = *path,
                    cause = *cause,
                    recomputing = true,
                    "Checkpoint"
                )
            }
            Self::Damaged { error } => {
                tracing::warn!(target: "shukuzo::store", error = *error, "Checkpoint")
            }
            Self::Spent { peer, from, max } => {
                tracing::warn!(
                    target: "shukuzo::sync",
                    peer = *peer,
                    from = *from,
                    max = *max,
                    "Spent"
                )
            }
        }
    }
}

/// The end of a run.
#[derive(Debug)]
pub enum Ending<'text> {
    Failed {
        error: &'text str,
        status: u64,
    },
    Stopping {
        signal: &'text str,
    },
    /// Import reached the configured hard fork at `block`, which declares set `set`; the run ends
    /// and the next start crosses it, so the line names the restart that continues it.
    Crossed {
        set: u64,
        block: u32,
    },
    Waiting {
        tasks: &'text str,
        closing: Option<(u32, u32)>,
        seconds: u64,
    },
    /// Past the stop's bound, the store's database is still open: a store capture or one of the
    /// tasks still running may hold it, and the stop waits for its close.
    Held {
        holders: &'text str,
    },
    Stopped {
        block: Option<u32>,
        uptime_ms: u64,
        running: Option<&'text str>,
    },
    Query {
        status: &'text str,
    },
}

impl Ending<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Failed { error, status: exit } => {
                tracing::error!(target: "shukuzo::node", error = *error, status = *exit, "Failed")
            }
            Self::Stopping { signal } => {
                tracing::info!(target: "shukuzo::node", signal = *signal, "Stopping")
            }
            Self::Crossed { set, block } => {
                tracing::info!(
                    target: "shukuzo::node",
                    set = *set,
                    block = *block,
                    action = "start again, as systemd Restart=always or docker --restart unless-stopped does",
                    "Crossed"
                )
            }
            Self::Waiting { tasks, closing, seconds } => {
                tracing::info!(
                    target: "shukuzo::node",
                    tasks = *tasks,
                    from = closing.map(|(from, _)| from),
                    to = closing.map(|(_, to)| to),
                    seconds = *seconds,
                    "Waiting"
                )
            }
            Self::Held { holders } => {
                tracing::warn!(target: "shukuzo::node", held = *holders, "Waiting")
            }
            Self::Stopped { block, uptime_ms, running } => {
                tracing::info!(
                    target: "shukuzo::node",
                    block = *block,
                    uptime_ms = *uptime_ms,
                    running = *running,
                    "Stopped"
                )
            }
            Self::Query { status: query } => {
                tracing::debug!(target: "shukuzo::query", status = *query, "Query")
            }
        }
    }
}
