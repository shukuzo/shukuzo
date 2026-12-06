use crate::cli::logging::{
    DIM, counted, duration, grouped, joined, printable, short, size, spaced, styled,
};
use chrono::{DateTime, Local};
use shukuzo_store::execution::Trust;
use std::fmt;
use tracing::Level;

/// An operator event's callsite, whose name states how its line is drawn and whose private
/// operator field carries the event, displayed as its line.
macro_rules! emit {
    // claim(macro-fragment): a tracing callsite is a static of its own whose field names are written at it, so no function can stand in for it.
    ($name:literal, $event:expr, $level:expr, $target:literal, $word:literal $(, $field:ident = $value:expr)* $(,)?) => {{
        tracing::event!(name: $name, target: $target, $level,
            __operator = tracing::field::display($event),
            $($field = $value,)* $word)
    }};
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
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm per line the start states, each its fields: split, the lines would be two lists"
    )]
    pub fn emit(&self) {
        match self {
            Self::Shukuzo { version, chain } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::node",
                "Shukuzo",
                version = *version,
                chain = *chain
            ),
            Self::Genesis { hash } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::node",
                "Genesis",
                hash = *hash
            ),
            Self::NewData { path } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::store",
                "Data",
                path = *path,
                new = true
            ),
            Self::Data { path, bytes, best, finalized } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::store",
                "Data",
                path = *path,
                bytes = *bytes,
                best = *best,
                finalized = *finalized
            ),
            Self::Resumed { from, to } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::store",
                "Resumed",
                from = *from,
                to = *to
            ),
            Self::WarpSync => {
                emit!("shukuzo.operator", self, Level::INFO, "shukuzo::sync", "Sync", mode = "warp")
            }
            Self::FullSync { best } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Sync",
                mode = "full",
                best = *best
            ),
            Self::Decided { options } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::node",
                "Options",
                no_effect = *options
            ),
            Self::Archive => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::store",
                "Pruning",
                archive = "archive-canonical"
            ),
        }
    }

    fn line(&self, dim: Option<&str>) -> String {
        match self {
            Self::Shukuzo { version, chain } => {
                joined(vec![Some(text(version)), Some(text(chain))])
            }
            Self::Genesis { hash } => styled(&printable(hash), dim),
            Self::NewData { path } => {
                joined(vec![Some(text(path)), Some(String::from("new store"))])
            }
            Self::Data { path, bytes, best, finalized } => joined(vec![
                Some(text(path)),
                Some(size(*bytes)),
                Some(format!("best #{}", grouped(best))),
                Some(format!("finalized #{}", grouped(finalized))),
            ]),
            Self::Resumed { from, to } => range("closing range ", *from, *to),
            Self::WarpSync => String::from("warp to the head, then history backfill"),
            Self::FullSync { best } => {
                format!("full from #{}", grouped(best))
            }
            Self::Decided { options } => {
                format!("{} have no effect on Shukuzo and can be removed", printable(options))
            }
            Self::Archive => String::from(
                "archive keeps every finalized block, as archive-canonical does; displaced forks are not kept",
            ),
        }
    }
}

impl fmt::Display for Opening<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dim = if f.alternate() { Some(DIM) } else { None };
        f.write_str(&self.line(dim))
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

    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Recovering => {
                emit!("shukuzo.operator", self, Level::INFO, "shukuzo::store", "Recovering")
            }
            Self::Finishing { from, to } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::store",
                "Finishing",
                from = *from,
                to = *to
            ),
            Self::Validating => {
                emit!("shukuzo.operator", self, Level::INFO, "shukuzo::store", "Validating")
            }
        }
    }
}

impl fmt::Display for Settling {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Recovering => f.write_str("the store as the last run left it"),
            Self::Finishing { from, to } => f.write_str(&range("closing range ", *from, *to)),
            Self::Validating => f.write_str("executed ranges"),
        }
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
    /// The listeners on every interface, `--rpc-external`'s JSON-RPC and Flight SQL and
    /// `--prometheus-external`'s metrics, each named with its addresses: none authenticates or
    /// encrypts, so a proxy in front provides both.
    Public {
        addresses: &'text str,
    },
}

impl Serving<'_> {
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::P2P { addresses, peer_id } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::network",
                "P2P",
                addresses = *addresses,
                peer_id = *peer_id
            ),
            Self::Rpc { addresses } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::serve",
                "RPC",
                addresses = *addresses
            ),
            Self::FlightSql { addresses } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::serve",
                "Flight SQL",
                addresses = *addresses
            ),
            Self::Public { addresses } => {
                // reason: machine formats write only the public fields, so the fields carry the
                // warning the terminal writes in words.
                emit!(
                    "shukuzo.operator",
                    self,
                    Level::WARN,
                    "shukuzo::serve",
                    "Public",
                    addresses = *addresses,
                    authentication = "none",
                    encryption = "none",
                    proxy = "required"
                );
            }
        }
    }

    fn line(&self) -> String {
        match self {
            Self::P2P { addresses, peer_id } => {
                joined(vec![Some(text(addresses)), Some(short(&printable(peer_id), 10))])
            }
            Self::Rpc { addresses } | Self::FlightSql { addresses } => printable(addresses),
            Self::Public { addresses } => {
                format!(
                    "{}  every interface  no authentication or encryption  a proxy in front \
                 must provide both",
                    printable(addresses)
                )
            }
        }
    }
}

impl fmt::Display for Serving<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
    }
}

/// Peers, closings and the head the node follows.
#[derive(Debug)]
pub enum Network<'text> {
    Connected { peers: usize, ms: Option<u64> },
    Disconnecting { reports: u64, peer: &'text str, reason: &'text str },
    Closed { from: u32, to: u32, ms: u64 },
    Live { best: u32, finalized: u32 },
}

impl Network<'_> {
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Connected { peers, ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::network",
                "Connected",
                peers = *peers,
                ms = *ms
            ),
            Self::Disconnecting { reports, peer, reason } => emit!(
                "shukuzo.operator",
                self,
                Level::WARN,
                "shukuzo::network",
                "Disconnecting",
                reports = *reports,
                peer = *peer,
                reason = *reason
            ),
            Self::Closed { from, to, ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::store",
                "Closed",
                from = *from,
                to = *to,
                ms = *ms
            ),
            Self::Live { best, finalized } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Live",
                best = *best,
                finalized = *finalized
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Connected { peers: count, ms } => spaced(vec![Some(peers(*count)), ms.map(took)]),
            Self::Disconnecting { reports, peer, reason } => joined(vec![
                Some(format!("requesting disconnection of {}", printable(peer))),
                Some(text(reason)),
                Some(counted(*reports, "report")),
            ]),
            Self::Closed { from, to, ms } => joined(vec![
                if from == to {
                    Some(format!("snapshot at #{}", grouped(from)))
                } else {
                    Some(range("range ", *from, *to))
                },
                Some(took(*ms)),
            ]),
            Self::Live { best, finalized } => joined(vec![
                Some(format!("best #{}", grouped(best))),
                Some(format!("finalized #{}", grouped(finalized))),
            ]),
        }
    }
}

impl fmt::Display for Network<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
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
    /// Every listed peer has left the warp without a proof that verifies from the declared
    /// checkpoint.
    Unproven,
    /// No connected peer serves the state of the warp target `block`.
    Waiting {
        block: u32,
        hash: &'text str,
    },
}

impl Warp<'_> {
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Proof { block, ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Warp",
                phase = "finality proofs verified",
                block = *block,
                ms = *ms
            ),
            Self::State { bytes, ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Warp",
                phase = "state imported",
                bytes = *bytes,
                ms = *ms
            ),
            Self::Unproven => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Warp",
                phase = "waiting for a peer that proves finality from the checkpoint"
            ),
            Self::Waiting { block, hash } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Warp",
                phase = "waiting for peers serving the target state",
                block = *block,
                hash = *hash
            ),
        }
    }

    fn line(&self, dim: Option<&str>) -> String {
        match self {
            Self::Proof { block, ms } => joined(vec![
                Some(format!("finality proofs verified to #{}", grouped(block))),
                Some(took(*ms)),
            ]),
            Self::State { bytes, ms } => joined(vec![
                Some(String::from("state imported")),
                Some(size(*bytes)),
                Some(took(*ms)),
            ]),
            Self::Unproven => {
                String::from("waiting for a peer that proves finality from the checkpoint")
            }
            Self::Waiting { block, hash: value } => joined(vec![
                Some(format!("waiting for peers serving the state of #{}", grouped(block))),
                Some(hash(value, dim)),
            ]),
        }
    }
}

impl fmt::Display for Warp<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dim = if f.alternate() { Some(DIM) } else { None };
        f.write_str(&self.line(dim))
    }
}

/// Blocks the head imported.
#[derive(Debug)]
pub enum Blocks<'text> {
    Imported { block: u32, hash: &'text str, extrinsics: Option<u64>, finalized: u32 },
    Archive { block: u32 },
    Catchup { blocks: u32, block: u32, ms: u64 },
    Reorg { block: u32, hash: &'text str, replaces: &'text str, ancestor: u32 },
}

impl Blocks<'_> {
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Imported { block, hash, extrinsics, finalized } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::import",
                "Imported",
                block = *block,
                hash = *hash,
                extrinsics = *extrinsics,
                finalized = *finalized
            ),
            Self::Archive { block } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::import",
                "Importing",
                block = *block
            ),
            Self::Catchup { blocks, block, ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::import",
                "Imported",
                blocks = *blocks,
                block = *block,
                ms = *ms
            ),
            Self::Reorg { block, hash, replaces, ancestor } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::import",
                "Reorg",
                block = *block,
                hash = *hash,
                replaces = *replaces,
                ancestor = *ancestor
            ),
        }
    }

    fn line(&self, dim: Option<&str>) -> String {
        match self {
            Self::Imported { block: at, hash: value, extrinsics, finalized } => joined(vec![
                Some(block(*at)),
                Some(hash(value, dim)),
                extrinsics.map(|count| counted(count, "extrinsic")),
                Some(format!("finalized #{}", grouped(finalized))),
            ]),
            Self::Archive { block } => format!("committed through #{}", grouped(block)),
            Self::Catchup { blocks, block, ms } => {
                format!(
                    "{} to #{} in {}",
                    counted(u64::from(*blocks), "block"),
                    grouped(block),
                    duration(*ms)
                )
            }
            Self::Reorg { block: at, hash: value, replaces, ancestor } => joined(vec![
                Some(block(*at)),
                Some(spaced(vec![
                    Some(hash(value, dim)),
                    Some(format!("replaces {}", hash(replaces, dim))),
                ])),
                Some(format!("common ancestor #{}", grouped(ancestor))),
            ]),
        }
    }
}

impl fmt::Display for Blocks<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dim = if f.alternate() { Some(DIM) } else { None };
        f.write_str(&self.line(dim))
    }
}

/// Block backfill below the warp target.
#[derive(Debug)]
pub enum Backfill {
    Progress {
        percent: u64,
        from: u32,
        to: u32,
        rate: Option<u64>,
        eta_ms: Option<u64>,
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
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Progress { percent, from, to, rate, eta_ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Backfill",
                percent = *percent,
                from = *from,
                to = *to,
                rate = *rate,
                eta_ms = *eta_ms
            ),
            Self::Waiting { block, peers } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Backfill",
                waiting = *block,
                peers = *peers
            ),
            Self::Received { block, ms } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Backfill",
                received = *block,
                ms = *ms
            ),
            Self::Counts { bytes, refused, requested, held } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Backfill",
                bytes = *bytes,
                refused = *refused,
                requested = *requested,
                held = *held
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Progress { percent, from, to, rate, eta_ms } => joined(vec![
                Some(format!("{}%", grouped(percent))),
                Some(range("", *from, *to)),
                rate.map(|rate| format!("{} blocks/s", grouped(rate))),
                eta_ms.map(|ms| format!("eta {}", duration(ms))),
            ]),
            Self::Waiting { block: number, peers: count } => joined(vec![
                Some(format!("waiting for #{}", grouped(number))),
                Some(String::from(if *count == 0 { "no peers" } else { "no peer serves it" })),
                if *count == 0 { None } else { Some(peers(*count)) },
            ]),
            Self::Received { block: number, ms } => joined(vec![
                Some(format!("#{} received", grouped(number))),
                Some(format!("after {}", duration(*ms))),
            ]),
            Self::Counts { bytes, refused, requested, held } => joined(vec![
                Some(format!("{} requests", grouped(requested))),
                Some(format!("{} held", grouped(held))),
                Some(format!("{} refused", grouped(refused))),
                Some(size(*bytes)),
            ]),
        }
    }
}

impl fmt::Display for Backfill {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
    }
}

/// The finality of a held block.
#[derive(Debug)]
pub enum Finality {
    /// Held block `block` was finalized on the proof of its descendant `target`.
    Proven { block: u32, target: u32 },
}

impl Finality {
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Proven { block, target } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Finality",
                finalized = *block,
                proof = *target
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Proven { block: number, target } => {
                format!("{} finalized on the proof of {}", block(*number), block(*target))
            }
        }
    }
}

impl fmt::Display for Finality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
    }
}

/// Historical execution.
#[derive(Debug)]
pub enum Execution<'text> {
    /// The history executions' validated block, the finality it rests on, the slots' counts and
    /// whether they pause while the head syncs; `progress` where the block, the finality or the
    /// pause changed, an operator's line, and otherwise a debug line of the counts.
    Status {
        validated: Option<u32>,
        trust: Trust,
        paused: bool,
        receiving: usize,
        running: usize,
        waiting: usize,
        progress: bool,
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
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Status { validated, trust, paused, receiving, running, waiting, progress } => {
                let (finality, through) = match trust {
                    Trust::Warp => ("warp", None),
                    Trust::Fold { through } => ("checked", Some(*through)),
                };
                macro_rules! status {
                    // claim(macro-fragment): a tracing callsite's level is constant, so each level is written at its own callsite.
                    ($level:expr) => {
                        emit!(
                            "shukuzo.operator",
                            self,
                            $level,
                            "shukuzo::sync",
                            "Execution",
                            validated = *validated,
                            finality = finality,
                            through = through,
                            receiving = *receiving,
                            running = *running,
                            waiting = *waiting,
                            paused = *paused
                        )
                    };
                }
                if *progress { status!(Level::INFO) } else { status!(Level::DEBUG) }
            }
            Self::Retired { at } => emit!(
                "shukuzo.operator",
                self,
                Level::DEBUG,
                "shukuzo::sync",
                "Execution",
                discarded = *at
            ),
            Self::Restart { from, to } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Execution",
                resumed = *from,
                to = *to
            ),
            Self::Unsaved { at, to } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::sync",
                "Execution",
                saved = *at,
                to = *to
            ),
            Self::Refused { block, from, to, cause } => emit!(
                "shukuzo.operator",
                self,
                Level::WARN,
                "shukuzo::sync",
                "Execution",
                refused = *block,
                from = *from,
                to = *to,
                cause = *cause
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Status { validated, trust, paused, receiving, running, waiting, progress: _ } => {
                joined(vec![
                    validated.map(|number| format!("validated to #{}", grouped(number))),
                    Some(match trust {
                        Trust::Warp => String::from("finality from the warp proof"),
                        Trust::Fold { through } => {
                            format!("finality checked to #{}", grouped(through))
                        }
                    }),
                    Some(format!("{} receiving", grouped(receiving))),
                    Some(format!("{} running", grouped(running))),
                    Some(format!("{} waiting", grouped(waiting))),
                    if *paused { Some(String::from("paused while the head syncs")) } else { None },
                ])
            }
            Self::Retired { at } => {
                format!("saved state at #{} discarded", grouped(at))
            }
            Self::Restart { from, to } => joined(vec![
                Some(format!("resumed from the saved state at #{}", grouped(from))),
                Some(format!("through #{}", grouped(to))),
            ]),
            Self::Unsaved { at, to } => joined(vec![
                Some(format!("saved state at #{}", grouped(at))),
                Some(format!(
                    "#{} to #{} re-execute at the next start",
                    grouped(at + 1),
                    grouped(to)
                )),
            ]),
            Self::Refused { block: number, from, to, cause } => joined(vec![
                Some(format!("execution refused at #{}", grouped(number))),
                Some(range("range ", *from, *to)),
                Some(text(cause)),
            ]),
        }
    }
}

impl fmt::Display for Execution<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
    }
}

/// The status line.
#[derive(Debug)]
pub enum Status<'text> {
    Warp {
        step: &'text str,
        percent: Option<u32>,
        done: Option<u64>,
        peers: usize,
    },
    Sync {
        best: u32,
        target: Option<u32>,
        remaining: Option<u32>,
        reason: Option<&'text str>,
        percent: Option<u64>,
        rate: Option<u64>,
        eta_ms: Option<u64>,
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
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Warp { step, percent, done, peers } => emit!(
                "shukuzo.status",
                self,
                Level::INFO,
                "shukuzo::status",
                "Status",
                phase = "warp",
                step = *step,
                percent = *percent,
                done = *done,
                peers = *peers
            ),
            Self::Sync { best, target, remaining, reason, percent, rate, eta_ms, peers } => emit!(
                "shukuzo.status",
                self,
                Level::INFO,
                "shukuzo::status",
                "Status",
                phase = "sync",
                best = *best,
                target = *target,
                remaining = *remaining,
                reason = *reason,
                percent = *percent,
                rate = *rate,
                eta_ms = *eta_ms,
                peers = *peers
            ),
            Self::Live { best, finalized, peers, backfill, inbound, outbound } => emit!(
                "shukuzo.status",
                self,
                Level::INFO,
                "shukuzo::status",
                "Status",
                phase = "live",
                best = *best,
                finalized = *finalized,
                peers = *peers,
                backfill = *backfill,
                inbound = *inbound,
                outbound = *outbound
            ),
            Self::Waiting { best, finalized, peers, waiting, reason } => emit!(
                "shukuzo.status",
                self,
                Level::INFO,
                "shukuzo::status",
                "Status",
                phase = "waiting",
                best = *best,
                finalized = *finalized,
                peers = *peers,
                waiting = *waiting,
                reason = *reason
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Warp { step, percent, done, peers: count } => joined(vec![
                Some(String::from("Warp")),
                Some(text(step)),
                percent.map(|percent| format!("{}%", grouped(percent))),
                done.map(size),
                Some(peers(*count)),
            ]),
            Self::Sync { best, target, remaining, reason, percent, rate, eta_ms, peers: count } => {
                joined(vec![
                    Some(String::from("Sync")),
                    Some(match target {
                        Some(target) => format!("#{} of #{}", grouped(best), grouped(target)),
                        None => format!("#{}", grouped(best)),
                    }),
                    remaining.map(|remaining| format!("{} blocks remaining", grouped(remaining))),
                    percent.map(|percent| format!("{}%", grouped(percent))),
                    rate.map(|rate| format!("{} blocks/s", grouped(rate))),
                    eta_ms.map(|ms| format!("eta {}", duration(ms))),
                    Some(peers(*count)),
                    reason.map(String::from),
                ])
            }
            Self::Live { best, finalized, peers: count, backfill, inbound, outbound } => {
                joined(vec![
                    Some(String::from("Live")),
                    Some(format!("best #{}", grouped(best))),
                    Some(format!("finalized #{}", grouped(finalized))),
                    Some(peers(*count)),
                    backfill.map(|percent| format!("backfill {}%", grouped(percent))),
                    inbound.map(|rate| format!("in {}/s", size(rate))),
                    outbound.map(|rate| format!("out {}/s", size(rate))),
                ])
            }
            Self::Waiting { best, finalized, peers: count, waiting: _, reason } => joined(vec![
                Some(String::from("Waiting")),
                Some(format!("best #{}", grouped(best))),
                Some(format!("finalized #{}", grouped(finalized))),
                Some(peers(*count)),
                Some(text(reason)),
            ]),
        }
    }
}

impl fmt::Display for Status<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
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
    DescriptorLimit {
        limit: u64,
        recommended: u64,
    },
    DescriptorError {
        error: &'text (dyn core::error::Error + 'static),
        recommended: u64,
    },
    /// An execution checkpoint failed a check and was discarded; its blocks execute again.
    Discarded {
        path: &'text str,
        cause: &'text (dyn core::error::Error + 'static),
    },
}

impl Warning<'_> {
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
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
            } => emit!(
                "shukuzo.operator",
                self,
                Level::WARN,
                "shukuzo::sync",
                "Stalled",
                seconds = *seconds,
                peers = *peers,
                last_peer_left = *last_peer_left,
                last_block = *last_block,
                last_block_at = *last_block_at,
                external = *external,
                listen = *listen
            ),
            Self::DescriptorLimit { limit, recommended } => emit!(
                "shukuzo.operator",
                self,
                Level::WARN,
                "shukuzo::node",
                "Descriptors",
                limit = *limit,
                recommended = *recommended
            ),
            Self::DescriptorError { error, recommended } => emit!(
                "shukuzo.operator",
                self,
                Level::WARN,
                "shukuzo::node",
                "Descriptors",
                error = *error,
                recommended = *recommended
            ),
            Self::Discarded { path, cause } => emit!(
                "shukuzo.operator",
                self,
                Level::WARN,
                "shukuzo::sync",
                "Checkpoint",
                discarded = *path,
                cause = *cause
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Stalled {
                seconds,
                peers,
                last_peer_left,
                last_block,
                last_block_at,
                external,
                listen,
            } => vec![
                Some(format!("best block unchanged for {} s", grouped(seconds))),
                Some(match last_peer_left.and_then(at) {
                    Some(left) => {
                        format!("peers       {}, last peer left at {left}", grouped(peers))
                    }
                    None => format!("peers       {}", grouped(peers)),
                }),
                Some(spaced(vec![
                    Some(String::from("last block ")),
                    Some(block(*last_block)),
                    last_block_at.and_then(at).map(|at| format!("at {at}")),
                ])),
                Some(if *external == "none" {
                    format!("external    no address discovered for {}", printable(listen))
                } else {
                    format!("external    {}", printable(external))
                }),
            ]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n"),
            Self::DescriptorLimit { limit, recommended } => {
                format!(
                    "open-file limit {} below the recommended {}",
                    grouped(limit),
                    grouped(recommended)
                )
            }
            Self::DescriptorError { error, recommended } => joined(vec![
                Some(format!("open-file limit below the recommended {}", grouped(recommended))),
                Some(printable(&shukuzo_core::error::report(*error))),
            ]),
            Self::Discarded { path, cause } => joined(vec![
                Some(format!("execution checkpoint {} discarded", printable(path))),
                Some(printable(&shukuzo_core::error::report(*cause))),
                Some(String::from("its blocks execute again")),
            ]),
        }
    }
}

impl fmt::Display for Warning<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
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
    /// The store crossed the configured hard fork at `block` to set `set`; the run ends and the
    /// next start continues under that set.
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
    /// Sends the event's machine fields through tracing; the private operator field lets the
    /// terminal render the borrowed value without reconstructing it from field names.
    pub fn emit(&self) {
        match self {
            Self::Failed { error, status: exit } => emit!(
                "shukuzo.last",
                self,
                Level::ERROR,
                "shukuzo::node",
                "Failed",
                error = *error,
                status = *exit
            ),
            Self::Stopping { signal } => emit!(
                "shukuzo.last",
                self,
                Level::INFO,
                "shukuzo::node",
                "Stopping",
                signal = *signal
            ),
            Self::Crossed { set, block } => emit!(
                "shukuzo.last",
                self,
                Level::INFO,
                "shukuzo::node",
                "Crossed",
                set = *set,
                block = *block
            ),
            Self::Waiting { tasks, closing, seconds } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::node",
                "Waiting",
                tasks = *tasks,
                from = closing.map(|(from, _)| from),
                to = closing.map(|(_, to)| to),
                seconds = *seconds
            ),
            Self::Held { holders } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::node",
                "Waiting",
                held = *holders
            ),
            Self::Stopped { block, uptime_ms, running } => emit!(
                "shukuzo.last",
                self,
                Level::INFO,
                "shukuzo::node",
                "Stopped",
                block = *block,
                uptime_ms = *uptime_ms,
                running = *running
            ),
            Self::Query { status: query } => emit!(
                "shukuzo.operator",
                self,
                Level::INFO,
                "shukuzo::query",
                "Query",
                status = *query
            ),
        }
    }

    fn line(&self) -> String {
        match self {
            Self::Failed { error, status } => {
                format!("{}\nexit status {}", printable(error), grouped(status))
            }
            Self::Stopping { signal: "interrupt" } => String::from(
                "interrupt received, Ctrl-C again stops now and closing resumes at next start",
            ),
            Self::Stopping { signal } => {
                format!(
                    "{} received, a second signal stops now and closing resumes at next start",
                    printable(signal)
                )
            }
            Self::Crossed { set, block } => joined(vec![
                Some(format!("hard fork to set {} at #{}", grouped(set), grouped(block))),
                Some(String::from("the next start continues")),
            ]),
            Self::Waiting { tasks, closing, seconds } => joined(vec![
                match closing {
                    Some((from, to)) => Some(range("closing range ", *from, *to)),
                    None => Some(text(tasks)),
                },
                Some(format!("{} s left", grouped(seconds))),
            ]),
            Self::Held { holders } => {
                if holders.is_empty() {
                    String::from("store close, may be held by a store capture")
                } else {
                    format!("store close, may be held by {} or a store capture", printable(holders))
                }
            }
            Self::Stopped { block, uptime_ms, running } => joined(vec![
                Some(match block {
                    Some(block) => format!("store consistent at #{}", grouped(block)),
                    None => String::from("store consistent"),
                }),
                Some(format!("uptime {}", duration(*uptime_ms))),
                running.map(|running| format!("{} still running", printable(running))),
            ]),
            Self::Query { status } => printable(status),
        }
    }
}

impl fmt::Display for Ending<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.line())
    }
}

/// A free-text part of a line.
fn text(text: &str) -> String {
    printable(text)
}

fn block(number: u32) -> String {
    format!("#{}", grouped(number))
}

fn hash(hash: &str, dim: Option<&str>) -> String {
    styled(&short(&printable(hash), 6), dim)
}

fn at(text: &str) -> Option<String> {
    match DateTime::parse_from_rfc3339(text) {
        Ok(time) => Some(format!("{}", time.with_timezone(&Local).format("%H:%M:%S"))),
        Err(_) => None,
    }
}

fn took(ms: u64) -> String {
    format!("in {}", duration(ms))
}

fn peers(count: usize) -> String {
    counted(u64::try_from(count).expect("a peer count fits in u64"), "peer")
}

fn range(name: &str, from: u32, to: u32) -> String {
    format!("{name}#{} to #{}", grouped(from), grouped(to))
}

#[cfg(test)]
mod tests {
    use crate::cli::logging::event;
    use shukuzo_store::execution::Trust;

    #[test]
    fn execution_lines_use_operator_words_and_grouped_numbers() {
        let line = event::Execution::Status {
            validated: Some(1_234_567),
            trust: Trust::Warp,
            paused: true,
            receiving: 1,
            running: 4,
            waiting: 1234,
            progress: true,
        }
        .to_string();
        assert_eq!(
            line,
            "validated to #1,234,567  finality from the warp proof  1 receiving  4 running  1,234 waiting  paused while the head syncs"
        );
        let line = event::Execution::Status {
            validated: None,
            trust: Trust::Fold { through: 1 },
            paused: false,
            receiving: 0,
            running: 0,
            waiting: 0,
            progress: true,
        }
        .to_string();
        assert_eq!(line, "finality checked to #1  0 receiving  0 running  0 waiting");
        assert_eq!(
            event::Execution::Refused {
                block: 1234,
                from: 1023,
                to: 2047,
                cause: "invalid state root"
            }
            .to_string(),
            "execution refused at #1,234  range #1,023 to #2,047  invalid state root"
        );
        assert_eq!(
            event::Execution::Restart { from: 1023, to: 2047 }.to_string(),
            "resumed from the saved state at #1,023  through #2,047"
        );
        assert_eq!(
            event::Execution::Unsaved { at: 1023, to: 2047 }.to_string(),
            "saved state at #1,023  #1,024 to #2,047 re-execute at the next start"
        );
        assert_eq!(
            event::Execution::Retired { at: 1023 }.to_string(),
            "saved state at #1,023 discarded"
        );
    }

    #[test]
    fn public_listeners_name_the_proxy() {
        assert_eq!(
            event::Serving::Public { addresses: "Flight SQL 0.0.0.0:8815,[::]:8815" }.to_string(),
            "Flight SQL 0.0.0.0:8815,[::]:8815  every interface  no authentication or encryption  \
             a proxy in front must provide both"
        );
    }

    #[test]
    fn decided_options_are_named_as_removable() {
        assert_eq!(
            event::Opening::Decided { options: "--name, --sync" }.to_string(),
            "--name, --sync have no effect on Shukuzo and can be removed"
        );
    }
}
