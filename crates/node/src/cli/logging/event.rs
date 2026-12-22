use shukuzo_workers::budget::{MemoryPlan, Term};

use crate::cli::logging;

pub(crate) fn peers(count: usize) -> String {
    logging::counted(crate::cast::widen_usize_to_u64(count), "peer")
}

pub(crate) fn rate(blocks: f64) -> String {
    if blocks >= logging::WHOLE_FROM {
        logging::grouped(format_args!("{blocks:.0}"))
    } else {
        format!("{blocks:.2}")
    }
}

pub(crate) fn speed(value: Option<f64>) -> String {
    match value {
        Some(value) => format!(", {} blocks/s", rate(value)),
        None => String::new(),
    }
}

fn bytes(count: usize) -> String {
    logging::size(crate::cast::widen_usize_to_u64(count))
}

fn terms(terms: &[Term]) -> String {
    let mut text = String::new();
    for term in terms {
        if !text.is_empty() {
            text.push_str(", ");
        }
        text.push_str(term.name);
        text.push(' ');
        text.push_str(&bytes(term.bytes));
    }
    text
}

fn destination(block: u32) -> String {
    if block == 0 { String::from("genesis") } else { format!("#{block}") }
}

/// What the start states before it serves.
#[derive(Debug)]
pub enum Opening<'text> {
    Shukuzo {
        version: &'text str,
        chain: &'text str,
        role: &'text str,
        sealing: Option<&'text str>,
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
            Self::Shukuzo { version, chain, role, sealing } => {
                let sealing = match sealing {
                    Some(value) => format!(", sealing {value}"),
                    None => String::new(),
                };
                tracing::info!(target: "shukuzo::node", "Starting Shukuzo {version} on {chain} as {role}{sealing}")
            }
            Self::Genesis { hash } => tracing::info!(target: "shukuzo::node", "Genesis {hash}"),
            Self::NewData { path } => {
                tracing::info!(target: "shukuzo::store", "Created store at {path}")
            }
            Self::Data { path, bytes, best, finalized } => tracing::info!(
                target: "shukuzo::store",
                "Opened store at {path}, {}, best #{best}, finalized #{finalized}", logging::size(*bytes)
            ),
            Self::Resumed { from, to } => tracing::info!(
                target: "shukuzo::store", "Resumed closing blocks #{from} to #{to}"
            ),
            Self::WarpSync => tracing::info!(target: "shukuzo::sync", "Syncing in warp mode"),
            Self::FullSync { best } => {
                tracing::info!(target: "shukuzo::sync", "Syncing in full mode from #{best}")
            }
            Self::Decided { options } => {
                tracing::info!(target: "shukuzo::node", "Ignoring options with no effect: {options}")
            }
            Self::Archive => {
                tracing::info!(target: "shukuzo::store", "Keeping finalized history only (archive-canonical)")
            }
        }
    }
}

/// The long steps of the store's open, each stated as it begins.
#[derive(Debug)]
pub enum Settling {
    Loading,
    Finishing { from: u32, to: u32 },
}

impl Settling {
    /// Announces a step of the store's open as it begins.
    pub fn announce(settling: shukuzo_store::Settling) {
        match settling {
            shukuzo_store::Settling::Loading => Self::Loading,
            shukuzo_store::Settling::Closing(range) => {
                Self::Finishing { from: *range.start(), to: *range.end() }
            }
        }
        .emit();
    }

    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Loading => {
                tracing::info!(target: "shukuzo::store", "Loading the store")
            }
            Self::Finishing { from, to } => {
                tracing::info!(target: "shukuzo::store", "Finishing blocks #{from} to #{to}")
            }
        }
    }
}

/// The addresses the node serves.
#[derive(Debug)]
pub enum Serving<'text> {
    Disabled {
        error: &'text std::io::Error,
    },
    P2P {
        address: &'text str,
    },
    Rpc {
        addresses: &'text str,
    },
    FlightSql {
        addresses: &'text str,
    },
    /// The query worker budget, its source, the measured zygote image, the shared grant pool, and
    /// the maximum concurrent workers.
    QueryMemory {
        budget: u64,
        source: &'text str,
        image: u64,
        pool: u64,
        workers: usize,
    },
    /// The memory the host has and every owner's part of it.
    MemoryPlan(&'text MemoryPlan),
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
            Self::P2P { address } => {
                tracing::info!(target: "shukuzo::network", "Listening on {address}")
            }
            Self::Disabled { error } => {
                tracing::warn!(target: "shukuzo::serve", "Service disabled: {error}")
            }
            Self::Rpc { addresses } => {
                let suffix = if addresses.contains(',') { "" } else { "," };
                tracing::info!(target: "shukuzo::serve", "Running JSON-RPC server: addr={addresses}{suffix}")
            }
            Self::FlightSql { addresses } => {
                tracing::info!(target: "shukuzo::serve", "Running Flight SQL server: addr={addresses}")
            }
            Self::QueryMemory { budget, source, image, pool, workers } => tracing::info!(
                target: "shukuzo::serve",
                "Query memory: {} ({source}), image {}, pool {}, up to {workers} workers",
                logging::size(*budget),
                logging::size(*image),
                logging::size(*pool),
            ),
            Self::MemoryPlan(plan) => tracing::info!(
                target: "shukuzo::serve",
                "Memory plan: {} from {}, {}, {} {}, query memory {}, of which requests may hold {}, call results {} and store reads {}",
                bytes(plan.available),
                plan.source,
                terms(&plan.node),
                logging::counted(u64::from(plan.connections), "connection"),
                bytes(plan.socket_bytes()),
                bytes(plan.query_memory),
                bytes(plan.serving.working),
                bytes(plan.serving.call_memo),
                bytes(plan.serving.read_cache),
            ),
            Self::Prometheus { addresses } => {
                tracing::info!(target: "shukuzo::serve", "Running Prometheus server: addr={addresses}")
            }
            Self::Public { addresses } => tracing::warn!(
                target: "shukuzo::serve", "Public listeners without authentication or encryption: {addresses}. Use a proxy"
            ),
            Self::History { from, to } => {
                tracing::info!(target: "shukuzo::serve", "Serving history from #{from} to #{to}")
            }
            Self::Unserved { range, bytes } => tracing::warn!(
                target: "shukuzo::serve", "Cannot serve history range {range} ({} exceeds the protocol limit)", logging::size(*bytes)
            ),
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
                tracing::info!(target: "shukuzo::sync", "Receiving history from #{from} to #{to}")
            }
            Self::Refused { peer, range, reason } => tracing::debug!(
                target: "shukuzo::sync", peer = *peer, range = *range, reason = *reason, "Refused history"
            ),
            Self::Complete { from, to } => {
                tracing::info!(target: "shukuzo::sync", "Received history from #{from} to #{to}")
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
            Self::Connected { peers: count, ms } => {
                let connected = match ms {
                    Some(ms) => logging::timed(*count, "peer", *ms),
                    None => peers(*count),
                };
                tracing::info!(target: "shukuzo::network", "Connected to {connected}")
            }
            Self::Disconnecting { reports, peer, reason } => tracing::debug!(
                target: "shukuzo::network", reports = *reports, peer = *peer, reason = *reason, "Disconnecting peer"
            ),
            Self::Live { best, finalized } => tracing::info!(
                target: "shukuzo::sync", "Synced to #{best}, finalized #{finalized}"
            ),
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
        block: u32,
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
            Self::Proof { block, ms } => tracing::info!(
                target: "shukuzo::sync", "Verified finality to #{block} in {}", logging::duration(*ms)
            ),
            Self::State { block, bytes, ms } => tracing::info!(
                target: "shukuzo::sync", "Imported state of #{block}, {} in {}", logging::size(*bytes), logging::duration(*ms)
            ),
            Self::Refused { peer, reason } => tracing::debug!(
                target: "shukuzo::sync", peer = *peer, reason = *reason, "Refused finality proof"
            ),
            Self::Unproven { checkpoint } => tracing::info!(
                target: "shukuzo::sync", "Waiting for a peer that proves finality from {}", destination(checkpoint.unwrap_or(0))
            ),
            Self::Waiting { block, hash } => tracing::info!(
                target: "shukuzo::sync", "Waiting for a peer serving the state of #{block} {hash}"
            ),
        }
    }
}

/// Blocks the head imported.
#[derive(Debug)]
pub enum Blocks<'text> {
    Imported { block: u32 },
    Side { block: u32, hash: &'text str },
    Catchup { blocks: u32, block: u32, ms: u64 },
    Reorg { block: u32, hash: &'text str, replaces: &'text str, ancestor: u32 },
}

impl Blocks<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Imported { block } => {
                tracing::info!(target: "shukuzo::import", "Imported #{block}")
            }
            Self::Side { block, hash } => {
                tracing::info!(target: "shukuzo::import", "Imported #{block} {hash} on a fork")
            }
            Self::Catchup { blocks, block, ms } => tracing::info!(
                target: "shukuzo::import", "Imported {} through #{block} in {}", logging::counted(u64::from(*blocks), "block"), logging::duration(*ms)
            ),
            Self::Reorg { block, hash, replaces, ancestor } => tracing::info!(
                target: "shukuzo::import", "Reorg at #{ancestor}, #{block} {hash} replaces {replaces}"
            ),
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
            Self::Progress { percent: 100, from: _, to, rate: _ } => tracing::info!(
                target: "shukuzo::sync", "Backfilled history to {}", destination(*to)
            ),
            Self::Progress { percent, from, to, rate } => tracing::info!(
                target: "shukuzo::sync", "Backfilling #{from} to {}, {percent}%{}", destination(*to), speed(*rate)
            ),
            Self::Waiting { block, peers: count } => tracing::info!(
                target: "shukuzo::sync", "Waiting for a peer serving #{block}, {} connected", peers(*count)
            ),
            Self::Received { block, ms } => tracing::info!(
                target: "shukuzo::sync", "Received #{block} after waiting {}", logging::duration(*ms)
            ),
            Self::Counts { bytes, refused, requested, held } => tracing::debug!(
                target: "shukuzo::sync", bytes = *bytes, refused = *refused, requested = *requested, held = *held, "Backfill requests"
            ),
        }
    }
}

/// Diagnostics for stalled imports, resource limits and repeated requests.
#[derive(Debug)]
pub enum Diagnostic<'text> {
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
    /// A peer spent its duplicate block-request budget.
    Spent {
        peer: &'text str,
        from: &'text str,
        max: u32,
    },
}

impl Diagnostic<'_> {
    /// Sends the event through tracing.
    pub fn emit(&self) {
        match self {
            Self::Stalled {
                seconds,
                peers: count,
                last_peer_left,
                last_block,
                last_block_at,
                external,
                listen,
            } => {
                let imported = match last_block_at {
                    Some(time) => format!(", last import at {time}"),
                    None => String::new(),
                };
                let left = match last_peer_left {
                    Some(time) => format!(", last peer left at {time}"),
                    None => String::new(),
                };
                tracing::warn!(
                    target: "shukuzo::sync",
                    "Stalled at #{last_block} for {}{imported}, {}{left}, external addresses: {external}, listening on {listen}",
                    logging::duration(seconds * 1000), peers(*count)
                )
            }
            Self::Descriptors { error } => {
                tracing::warn!(target: "shukuzo::node", "Cannot raise the open file limit: {error}")
            }
            Self::Spent { peer, from, max } => tracing::debug!(
                target: "shukuzo::sync", peer = *peer, from = *from, max = *max, "Spent duplicate request budget"
            ),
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
        signal: shukuzo_store::Cause,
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
            Self::Failed { error, status: exit } => tracing::error!(
                target: "shukuzo::node", "{error} (exit status {exit})"
            ),
            Self::Stopping { signal } => {
                let name = match signal {
                    shukuzo_store::Cause::Interrupt => "SIGINT",
                    shukuzo_store::Cause::Terminate => "SIGTERM",
                };
                tracing::info!(target: "shukuzo::node", "Stopping on {name}")
            }
            Self::Crossed { set, block } => tracing::info!(
                target: "shukuzo::node", "Crossed into authority set {set} at #{block}. Restart the node to continue"
            ),
            Self::Waiting { tasks, closing, seconds } => {
                let range = match closing {
                    Some((from, to)) => format!(" blocks #{from} to #{to}"),
                    None => String::new(),
                };
                tracing::info!(target: "shukuzo::node", "Waiting for {tasks}{range}, {} left", logging::counted(*seconds, "second"))
            }
            Self::Held { holders } => {
                let held = if holders.is_empty() { String::new() } else { format!(" ({holders})") };
                tracing::warn!(target: "shukuzo::node", "Still waiting for the store to close{held}")
            }
            Self::Stopped { block, uptime_ms, running } => {
                let store = match block {
                    Some(number) => format!(", store at #{number}"),
                    None => String::new(),
                };
                let tasks = match running {
                    Some(names) => format!(", still running: {names}"),
                    None => String::new(),
                };
                tracing::info!(target: "shukuzo::node", "Stopped after {}{store}{tasks}", logging::duration(*uptime_ms))
            }
            Self::Query { status: query } => {
                tracing::debug!(target: "shukuzo::query", status = *query, "Query finished")
            }
        }
    }
}
