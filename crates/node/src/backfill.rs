//! Block backfill of the blocks below the store's lowest authenticated block.
//!
//! It fetches them newest first to the store's history start, through the SDK's block request
//! protocol. A response is kept only once the store has authenticated it as the ancestry of the
//! block above it, so nothing waits unauthenticated but the responses held for the block above
//! them.

use core::time::Duration;
use core::{error, fmt};
use futures::stream::{BoxStream, FuturesUnordered};
use futures::{FutureExt as _, StreamExt as _};
use parity_scale_codec::DecodeAll as _;
use sc_network::{PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_common::sync::message::{BlockAttributes, BlockRequest, Direction, FromBlock};
use sc_network_sync::SyncEvent;
use sc_network_sync::block_relay_protocol::BlockResponseError;
use shukuzo_core::block::Block;
use shukuzo_store::{Ancestry, ErrorKind, Settlement, Store};
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::H256;
use sp_runtime::Justifications;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use tokio::sync::watch;

use crate::request::{Downloader, failed, rep, select_peer};

#[cfg(test)]
mod tests;

/// Reasons block backfill stops.
#[derive(Debug)]
pub enum BackfillError {
    /// The sync service's peer event stream ended.
    PeerEvents,
    /// The store failed; the inner error says why.
    Store(shukuzo_store::StoreError),
    /// The backfill task was cancelled or panicked.
    Task(tokio::task::JoinError),
}

impl fmt::Display for BackfillError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PeerEvents => f.write_str("sync peer event stream ended"),
            Self::Store(source) => fmt::Display::fmt(source, f),
            Self::Task(_) => f.write_str("block backfill task was cancelled"),
        }
    }
}

impl error::Error for BackfillError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::PeerEvents => None,
            Self::Store(source) => error::Error::source(source),
            Self::Task(source) => Some(source),
        }
    }
}

impl From<shukuzo_store::StoreError> for BackfillError {
    fn from(source: shukuzo_store::StoreError) -> Self {
        Self::Store(source)
    }
}

impl From<tokio::task::JoinError> for BackfillError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self::Task(source)
    }
}

/// Cumulative block-backfill network work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub bytes: u64,
    pub refused: u64,
    pub requested: u64,
    pub held: u64,
}

/// The unverified justifications backfill holds at once, across every holder.
///
/// The holders are the held map and the responses waiting for the block above them. Finney's six
/// authority sets below its checkpoint give 17,329 periodic and handoff proofs at the SDK's
/// 512-block period; this is twice that count. Proofs beyond the local count or byte budget are
/// discarded without discarding their blocks; settlement requests any missing proof it requires.
pub const MAX_HELD_JUSTIFICATIONS: usize = 2 * 17_329;

/// The byte budget the held proof payloads share.
///
/// It is one receive resource's budget, and the one settlement task can own a snapshot no larger
/// than that.
#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    reason = "const fn: TryFrom is not callable in a constant, and the 256 MiB budget fits every pointer width"
)]
pub const MAX_HELD_JUSTIFICATION_BYTES: usize = crate::service::CACHE_BYTES as usize;

type JustificationsHeld = BTreeMap<u32, (H256, Vec<u8>, PeerId)>;

struct Response {
    blocks: crate::request::Linked,
    justifications: JustificationsHeld,
    elapsed: Duration,
}

/// How much of a bound is already taken.
#[derive(Clone, Copy)]
struct Occupancy {
    /// The amount held.
    holding: usize,
    /// The most that may be held.
    limit: usize,
}

impl Response {
    /// Takes the GRANDPA justifications out of `blocks`, retaining those nearest the response's
    /// top that fit beside the proofs already held. Local occupancy never refuses block data.
    fn new(
        peer: &PeerId,
        mut blocks: Vec<sc_network_sync::BlockData>,
        budget: Occupancy,
        elapsed: Duration,
        byte_budget: Occupancy,
    ) -> Result<Self, ReputationChange> {
        let Occupancy { holding, limit } = budget;
        let Occupancy { holding: holding_bytes, limit: byte_limit } = byte_budget;
        let mut justifications = BTreeMap::new();
        for block in &mut blocks {
            let proof = {
                let proof = legacy(block)?;
                proof.and_then(|proofs| proofs.into_justification(GRANDPA_ENGINE_ID))
            };
            if let Some(proof) = proof {
                let header = header(block)?;
                let _ = justifications.insert(header.number, (header.hash(), proof, *peer));
            }
        }
        let received = justifications.len();
        let mut bytes = justification_bytes(&justifications);
        while holding + justifications.len() > limit || holding_bytes + bytes > byte_limit {
            let (_, (_, proof, _)) =
                justifications.pop_first().expect("held proofs fit before this response");
            bytes -= proof.len();
        }
        if received != justifications.len() {
            tracing::debug!(%peer, discarded = received - justifications.len(),
                "backfill discarded unverified justifications beyond its local cache budget");
        }
        Ok(Self { blocks: crate::request::Linked::new(peer, blocks)?, justifications, elapsed })
    }
}

/// Each connected peer's response time to its last authenticated response, kept while it stays
/// connected.
type Latencies = BTreeMap<PeerId, Option<Duration>>;

fn holders(connected: &Latencies) -> impl Iterator<Item = (PeerId, Option<Duration>)> {
    connected.iter().map(|(&peer, &elapsed)| (peer, elapsed))
}

/// The run of `blocks` blocks whose highest block is the window's key.
struct Window {
    blocks: u32,
    state: Delivery,
    /// The peers asked for this window since each last connected.
    asked: BTreeSet<PeerId>,
}

enum Delivery {
    Wanted,
    Requested(PeerId),
    /// The response of the peer, kept by the store once the block above it is.
    Held(Response),
}

impl Window {
    fn wanted(blocks: u32) -> Self {
        Self { blocks, state: Delivery::Wanted, asked: BTreeSet::new() }
    }
}

/// The ranges fetch plans across: the one it authenticates and the one below it.
const FETCHED: usize = 2;
/// The block positions backfill owns or reserves, in file ranges: the one it records and those
/// it fetches.
const RANGES: usize = 1 + FETCHED;

/// How much backfill asks for and holds.
pub struct Limits {
    /// Most blocks in one request.
    pub blocks_per_request: u32,
    /// Most unverified justifications held at once.
    pub justifications: usize,
    /// How long a request is held after a transient failure, counted from its send.
    pub timeout: Duration,
}

/// What backfill publishes while it runs.
pub struct Watches {
    /// The block backfill needs next while no connected peer is left to ask for it.
    pub waiting: watch::Sender<Option<u32>>,
    /// The counts of its requests and their answers.
    pub counts: watch::Sender<Counts>,
}

/// `Handlers` as the running backfill holds them, so its answering code has one instantiation.
type Reporting<'run> = Handlers<
    &'run (dyn Fn(PeerId, ReputationChange) + Send + Sync),
    &'run (dyn Fn(PeerId) + Send + Sync),
>;

/// What backfill tells sync about the peers it asks.
#[derive(Clone, Copy)]
pub struct Handlers<R, D> {
    /// Applies a reputation change to a peer.
    pub report: R,
    /// Disconnects a peer from sync's failure set.
    pub disconnect: D,
}

/// Backfills `store` below its lowest authenticated block to its history start through
/// `downloader`.
///
/// It starts once the store has a lowest authenticated block, and asks the peers the event stream
/// `subscribe` returns names, file range by file range, newest first, for
/// header, body and justification together, at most `blocks_per_request` blocks per request and
/// one request per connected peer. Fetch plans across two ranges: it authenticates
/// each response as the ancestry of the block above it, and a completed range is handed to the
/// one record task while fetch fills the range below it; at most `RANGES` ranges of block
/// positions are recorded, queued or fetched at once. After each range records, its held
/// justifications, at most `justifications` of them (`MAX_HELD_JUSTIFICATIONS` in the service),
/// settle newest first; proofs beyond the local count or byte budget are discarded while their
/// blocks continue. A proof settlement requires is asked by fetch of the next free peer,
/// and the next range records only once it settles. An empty response excludes its peer from
/// that window alone until sync reports it connected again. Transient transport failures hold
/// only their exact request until its configured protocol timeout since send, then its remaining send budget
/// is tried without a connection event. While no connected peer is left to ask for the block
/// backfill needs next, `waiting` names that block. A restart resumes
/// from the store's lowest kept and lowest settled blocks. A closed sync event stream is reported
/// as an error, once started store work ends. The stream is subscribed once the store has a head,
/// where it is polled from then on: sync replays its connected peers to a new subscriber, and an
/// earlier subscription would queue every connection event of the wait without bound.
pub async fn backfill<
    S: FnOnce() -> BoxStream<'static, SyncEvent>,
    R: Fn(PeerId, ReputationChange) + Send + Sync,
    D: Fn(PeerId) + Send + Sync,
>(
    store: Arc<Store>,
    downloader: Arc<Downloader>,
    subscribe: S,
    watches: Watches,
    limits: Limits,
    handlers: Handlers<R, D>,
) -> Result<(), BackfillError> {
    let Watches { waiting, counts } = watches;
    let Limits { blocks_per_request, justifications, timeout } = limits;
    let Handlers { report, disconnect } = handlers;
    loop {
        let committed = store.changed()?;
        if store.head().is_some() {
            break;
        }
        committed.await?;
    }
    let mut peers = subscribe();
    let mut connected = Latencies::new();
    loop {
        let committed = store.changed()?;
        let reading = Arc::clone(&store);
        if crate::blocking::run(move || reading.justified()).await??.is_some() {
            break;
        }
        tokio::select! {
            result = committed => result?,
            event = peers.next() => {
                let _ = track(event, &mut connected)?;
            }
        }
    }
    let mut backfill = Backfill {
        store,
        downloader,
        connected,
        held: JustificationsHeld::new(),
        windows: BTreeMap::new(),
        required: None,
        requests: FuturesUnordered::new(),
        fetching: None,
        queued: VecDeque::new(),
        body_through: None,
        recording: false,
        settling: true,
        job: None,
        blocks_per_request,
        justifications,
        timeout,
        holds: crate::request::Backoff::default(),
    };
    let result = backfill
        .run(
            &mut peers,
            &waiting,
            &counts,
            &Handlers {
                report: &|peer, change| refuse(&counts, &report, &peer, &change),
                disconnect: &disconnect,
            },
        )
        .await;
    // reason: started store work ends before its error or completion is reported.
    if let Some(job) = backfill.job.take() {
        let _ = job.await?;
    }
    result
}

/// Counts a refusal and reports the peer's reputation change.
fn refuse(
    counts: &watch::Sender<Counts>,
    report: &impl Fn(PeerId, ReputationChange),
    peer: &PeerId,
    change: &ReputationChange,
) {
    counts.send_modify(|counts| counts.refused += 1);
    report(*peer, *change);
}

/// The range fetch authenticates, from its lowest block down to `floor`.
struct Fetching {
    ancestry: Ancestry,
    /// The history start the range's floor was taken from.
    start: u32,
}

/// Pushes `blocks` onto the fetched range, pruning it to its start once they are kept, and gives
/// the range back with its lowest block or the reputation change of the peer that sent them.
fn push(
    mut fetching: Fetching,
    blocks: Vec<(shukuzo_core::block::Header, Vec<Vec<u8>>)>,
) -> Result<(Fetching, Result<u32, ReputationChange>), BackfillError> {
    let kept = refused(fetching.ancestry.push(blocks))?;
    if kept.is_ok() {
        fetching.ancestry.prune(fetching.start);
    }
    let lowest = fetching.ancestry.lowest().number;
    Ok((fetching, kept.map(|()| lowest)))
}

/// Whether the window at `top` stays after the history start moves to `start`; a wanted window
/// is shortened to it, and its exclusions no longer apply.
fn keeps(top: u32, window: &mut Window, start: u32) -> bool {
    if matches!(window.state, Delivery::Requested(_)) {
        return true;
    }
    if top < start {
        return false;
    }
    if matches!(window.state, Delivery::Wanted) {
        let blocks = window.blocks.min((top - start).saturating_add(1));
        if blocks != window.blocks {
            window.blocks = blocks;
            window.asked.clear();
        }
    }
    true
}

/// Settles the held proof of `hash` alone against the warp target.
fn settle_held(
    store: &Store,
    hash: &H256,
    proof: Vec<u8>,
) -> Result<Settlement, shukuzo_store::StoreError> {
    let top = store.justified()?.ok_or(shukuzo_store::StoreError::MissingWarpTarget)?;
    store.settle_justifications(
        top,
        &[(*hash, Some(Justifications::from((GRANDPA_ENGINE_ID, proof))))],
    )
}

/// A proof settlement requires, asked of one peer at a time.
struct Required {
    number: u32,
    state: Proof,
    /// The peers asked for it since each last connected.
    asked: BTreeSet<PeerId>,
}

enum Proof {
    Wanted,
    Requested(Box<PeerId>),
    Verifying,
}

/// A request's target: a data window by its top block, or a required proof by its block.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Window(u32),
    Proof(u32),
}

/// Whether a request's failure is one the peer may recover from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    Transient,
    Lasting,
}

/// A peer's answer to the request for `target`, after `elapsed`.
struct Answer {
    target: Target,
    peer: PeerId,
    response: Result<
        Result<(Vec<u8>, ProtocolName), RequestFailure>,
        futures::channel::oneshot::Canceled,
    >,
    elapsed: Duration,
}

/// What the one record task finished.
enum Done {
    Recorded,
    /// Settlement of the held proofs from `floor` below `above`.
    Settled {
        settlement: Settlement,
        floor: u32,
        above: u32,
    },
    /// A held proof required at a block, settled alone, from its peer.
    Held {
        number: u32,
        peer: PeerId,
        settlement: Settlement,
    },
    /// A required proof's response, from its peer.
    Proof {
        number: u32,
        peer: PeerId,
        elapsed: Duration,
        kept: Result<u32, ReputationChange>,
    },
}

type Job = core::pin::Pin<Box<dyn Future<Output = Result<Done, BackfillError>> + Send>>;

struct Backfill {
    store: Arc<Store>,
    downloader: Arc<Downloader>,
    connected: Latencies,
    /// Authenticated justifications awaiting settlement.
    held: JustificationsHeld,
    windows: BTreeMap<u32, Window>,
    required: Option<Required>,
    requests: FuturesUnordered<futures::future::BoxFuture<'static, Answer>>,
    fetching: Option<Fetching>,
    /// Completed ranges awaiting the record task, highest first.
    queued: VecDeque<Ancestry>,
    /// The highest authenticated block still to check for a missing body.
    body_through: Option<u32>,
    recording: bool,
    /// Whether recorded ranges may hold justifications settlement has not reached.
    settling: bool,
    job: Option<Job>,
    blocks_per_request: u32,
    justifications: usize,
    timeout: Duration,
    holds: crate::request::Backoff<(Target, PeerId, u32)>,
}

impl Backfill {
    async fn run(
        &mut self,
        peers: &mut BoxStream<'static, SyncEvent>,
        waiting: &watch::Sender<Option<u32>>,
        counts: &watch::Sender<Counts>,
        handlers: &Reporting<'_>,
    ) -> Result<(), BackfillError> {
        let Handlers { report, disconnect: _ } = *handlers;
        loop {
            let committed = self.store.changed()?;
            self.prune()?;
            self.authenticate(report).await?;
            if self.fetching.is_some() {
                let next = self.next_block();
                let _ = waiting.send_if_modified(|block| {
                    block.take_if(|block| next.is_none_or(|next| *block > next)).is_some()
                });
            }
            if self.job.is_none() && !self.start()? {
                let _ = waiting.send_if_modified(|block| block.take().is_some());
                return Ok(());
            }
            self.plan();
            self.request(counts).await?;
            // Drain queued connection facts before publishing the missing block. A transient
            // request hold also supplies its own wake-up, without another connection event.
            if self.requests.is_empty() {
                if let Some(event) = peers.next().now_or_never() {
                    self.connect(event)?;
                    continue;
                }
                if let Some(next) = self.unserved() {
                    let _ = waiting.send_if_modified(|block| block.replace(next) != Some(next));
                }
            }
            let turn = tokio::select! {
                Some(answer) = self.requests.next() => Turn::Answer(answer),
                event = peers.next() => Turn::Event(event),
                Some(done) = futures::future::OptionFuture::from(self.job.as_mut()) => {
                    Turn::Done(done)
                },
                changed = committed => Turn::Changed(changed),
                () = self.holds.lapsed() => Turn::Retry,
            };
            match turn {
                Turn::Answer(answer) => self.answered(answer, counts, handlers),
                Turn::Event(event) => self.connect(event)?,
                Turn::Done(done) => {
                    self.job = None;
                    self.done(done?, waiting, report);
                }
                Turn::Changed(changed) => changed?,
                Turn::Retry => {}
            }
        }
    }

    /// The next block fetch must authenticate, while it fetches.
    fn next_block(&self) -> Option<u32> {
        self.fetching.as_ref()?.ancestry.next_number()
    }

    /// The first block of the file range holding `top`, from `start`.
    fn floor(&self, top: u32, start: u32) -> u32 {
        let blocks_per_file = self.store.chain().blocks_per_file();
        start.max(top / blocks_per_file * blocks_per_file)
    }

    /// Follows the current history start without changing any request already sent.
    /// A shortened wanted window has a different request identity; its old exclusions no
    /// longer apply, while durable counts still bound each exact request.
    fn prune(&mut self) -> Result<(), BackfillError> {
        let retention = self.store.window();
        let start = retention.floor();
        for ancestry in &mut self.queued {
            ancestry.prune(if ancestry.repairs_bodies() { retention.bodies } else { start });
        }
        if let Some(fetching) = &mut self.fetching {
            let floor = if fetching.ancestry.repairs_bodies() {
                retention.bodies.max(fetching.ancestry.floor())
            } else {
                start
            };
            fetching.start = floor;
            fetching.ancestry.prune(floor);
        }
        let first = self.fetching.as_ref().map(|fetching| fetching.start).unwrap_or(start);
        self.windows.retain(|top, window| keeps(*top, window, first));
        self.completed()
    }

    /// Authenticates the held responses directly below the fetched range's lowest block, handing
    /// each completed range to the record queue and fetching the range below it.
    async fn authenticate(
        &mut self,
        report: &(dyn Fn(PeerId, ReputationChange) + Send + Sync),
    ) -> Result<(), BackfillError> {
        while let Some(next) = self.next_block() {
            let Some(mut entry) = self.windows.last_entry() else { break };
            if *entry.key() != next || !matches!(entry.get().state, Delivery::Held(..)) {
                break;
            }
            let Delivery::Held(response) =
                core::mem::replace(&mut entry.get_mut().state, Delivery::Wanted)
            else {
                unreachable!("matched a held window")
            };
            // reason: `below` is the fetched range's lowest block, so the loop holds a range.
            let fetching = self.fetching.take().expect("the loop holds a fetched range");
            let (peer, blocks) = response.blocks.into_blocks();
            let (fetching, kept) = crate::blocking::run(move || push(fetching, blocks)).await??;
            let start = fetching.start;
            let repairing = fetching.ancestry.repairs_bodies();
            self.fetching = Some(fetching);
            match kept {
                Ok(kept) => {
                    if entry.get().asked.contains(&peer)
                        && let Some(elapsed) = self.connected.get_mut(&peer)
                    {
                        *elapsed = Some(response.elapsed);
                    }
                    if !repairing {
                        self.held.extend(response.justifications);
                    }
                    // reason: a short response keeps its planned slot until authenticated;
                    // its unreceived tail replaces that slot, never enlarging the held bound.
                    let (top, window) = entry.remove_entry();
                    let floor = (top - (window.blocks - 1)).max(start);
                    if kept > floor {
                        let _ = self.windows.insert(kept - 1, Window::wanted(kept - floor));
                    }
                    self.completed()?;
                }
                Err(change) => report(peer, change),
            }
        }
        Ok(())
    }

    /// Queues the fetched range once complete and fetches the range below it, down to the history
    /// start.
    fn completed(&mut self) -> Result<(), BackfillError> {
        let Some(fetching) = self.fetching.take_if(|fetching| {
            fetching.ancestry.next_number().is_none_or(|next| next < fetching.ancestry.floor())
        }) else {
            return Ok(());
        };
        let lowest = fetching.ancestry.lowest().number;
        let start = self.store.window().floor();
        if fetching.ancestry.repairs_bodies() {
            self.body_through = Some(fetching.ancestry.floor().saturating_sub(1));
        } else if lowest > start && lowest != 0 {
            self.fetching = Some(Fetching {
                ancestry: fetching.ancestry.next(self.floor(lowest - 1, start))?,
                start,
            });
        }
        self.queued.push_back(fetching.ancestry);
        Ok(())
    }

    /// Starts the record task's next work: settlement of the recorded ranges, then the next queued
    /// range. False once nothing remains, the history start reached.
    fn start(&mut self) -> Result<bool, BackfillError> {
        if self.required.is_some() {
            return Ok(true);
        }
        if self.settling {
            let store = &self.store;
            let lowest = store.lowest_number().ok_or(shukuzo_store::StoreError::MissingHead)?;
            let above = store.justified()?.ok_or(shukuzo_store::StoreError::MissingWarpTarget)?;
            let settled = store.justification_floor()?.map(|settled| settled.max(lowest));
            let state_start = store.window().start;
            Self::release_proofs(&mut self.held, above, lowest, state_start, settled);
            if let Some(settled) = settled
                && above > settled
            {
                let floor = settled.max(
                    (above - 1) / store.chain().blocks_per_file() * store.chain().blocks_per_file(),
                );
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the floor is at most one below `above`, which settled is below"
                )]
                let blocks: Vec<_> = self
                    .held
                    .range(floor..above)
                    .rev()
                    .map(|(_, (hash, proof, _))| {
                        (*hash, Some(Justifications::from((GRANDPA_ENGINE_ID, proof.clone()))))
                    })
                    .collect();
                let settling = Arc::clone(store);
                self.job = Some(Box::pin(settle(settling, floor, above, blocks)));
                return Ok(true);
            }
            self.settling = false;
        }
        if let Some(ancestry) = self.queued.pop_front() {
            self.recording = true;
            self.job = Some(Box::pin(async move {
                let _ = crate::blocking::run(move || ancestry.record()).await??;
                Ok(Done::Recorded)
            }));
            return Ok(true);
        }
        if self.fetching.is_some() {
            return Ok(true);
        }
        let start = self.store.window().floor();
        let lowest = self.store.lowest_number().ok_or(shukuzo_store::StoreError::MissingHead)?;
        if lowest > start && lowest != 0 {
            let floor = self.floor(lowest - 1, start);
            self.fetching = Some(Fetching { ancestry: self.store.ancestry(floor)?, start });
            return Ok(true);
        }
        let hole = self.store.body_hole(self.body_through)?;
        if let Some(ancestry) = hole {
            self.windows.retain(|_, window| matches!(window.state, Delivery::Requested(_)));
            if self.requests.is_empty() {
                let body_floor = ancestry.floor();
                self.fetching = Some(Fetching { ancestry, start: body_floor });
            }
            return Ok(true);
        }
        // reason: no authority set derives for the pruning window's remaining proofs.
        self.held.clear();
        Ok(false)
    }

    /// Drops proofs beyond the remaining authority work.
    fn release_proofs(
        held: &mut JustificationsHeld,
        above: u32,
        lowest: u32,
        state_start: u32,
        settled: Option<u32>,
    ) {
        // Durable settlement has passed every proof at or above `above`.
        if held.last_key_value().is_some_and(|(number, _)| *number >= above) {
            drop(held.split_off(&above));
        }
        // Further body ranges cannot move authority derivation below the state horizon.
        if lowest > state_start {
            return;
        }
        if settled.is_none() {
            held.clear();
        } else if held.first_key_value().is_some_and(|(number, _)| *number < state_start) {
            *held = held.split_off(&state_start);
        }
    }

    /// Applies the record task's finished work.
    fn done(
        &mut self,
        done: Done,
        waiting: &watch::Sender<Option<u32>>,
        report: &(dyn Fn(PeerId, ReputationChange) + Send + Sync),
    ) {
        match done {
            Done::Recorded => {
                self.recording = false;
                self.settling = true;
            }
            Done::Settled { settlement: Settlement::Settled(_), floor, above } => {
                self.held.retain(|number, _| *number < floor || *number >= above);
            }
            Done::Settled {
                settlement: Settlement::InvalidJustification(number),
                floor: _,
                above: _,
            } => {
                if let Some((_, _, peer)) = self.held.remove(&number) {
                    report(peer, rep::VERIFICATION_FAIL);
                }
            }
            Done::Settled {
                settlement: Settlement::JustificationRequired(number),
                floor: _,
                above: _,
            } => match self.held.remove(&number) {
                Some((hash, proof, peer)) => {
                    let settling = Arc::clone(&self.store);
                    self.job = Some(Box::pin(async move {
                        let settlement =
                            crate::blocking::run(move || settle_held(&settling, &hash, proof))
                                .await??;
                        Ok(Done::Held { number, peer, settlement })
                    }));
                }
                None => self.require(number),
            },
            Done::Held { number, peer, settlement } => match settlement {
                Settlement::JustificationRequired(at) | Settlement::InvalidJustification(at)
                    if at == number =>
                {
                    report(peer, rep::VERIFICATION_FAIL);
                    self.require(number);
                }
                Settlement::Settled(_)
                | Settlement::JustificationRequired(_)
                | Settlement::InvalidJustification(_) => {}
            },
            Done::Proof { number, peer, elapsed, kept } => match kept {
                Ok(_) => {
                    if self.required.as_ref().is_some_and(|required| required.asked.contains(&peer))
                        && let Some(latency) = self.connected.get_mut(&peer)
                    {
                        *latency = Some(elapsed);
                    }
                    let _ = self.held.remove(&number);
                    self.required = None;
                    let _ = waiting.send_if_modified(|block| {
                        block.take_if(|block| *block == number).is_some()
                    });
                }
                Err(change) => {
                    report(peer, change);
                    if let Some(required) = &mut self.required {
                        required.state = Proof::Wanted;
                    }
                }
            },
        }
    }

    fn require(&mut self, number: u32) {
        self.required = Some(Required { number, state: Proof::Wanted, asked: BTreeSet::new() });
    }

    /// Plans the windows of at most `blocks_per_request` blocks, each within one file range,
    /// contiguously below the fetched range's lowest block, through as many ranges as fetch may
    /// own beside those recorded and queued.
    fn plan(&mut self) {
        let Some(fetching) = &self.fetching else { return };
        let ranges = FETCHED.min(RANGES - usize::from(self.recording) - self.queued.len());
        if ranges == 0 {
            return;
        }
        let mut horizon = fetching.ancestry.floor();
        for _ in 1..ranges {
            if horizon <= fetching.start || horizon == 0 {
                break;
            }
            horizon = self.floor(horizon - 1, fetching.start);
        }
        let next_block = fetching.ancestry.next_number();
        loop {
            // reason: the windows run contiguously down from the block below `below`; planning
            // stops at the horizon, whose last window may end at genesis.
            let next = match self.windows.first_key_value() {
                Some((top, window)) => top.checked_sub(window.blocks),
                None => next_block,
            };
            let Some(top) = next.filter(|top| *top >= horizon) else { break };
            let floor = self.floor(top, fetching.start);
            let _ = self
                .windows
                .insert(top, Window::wanted(self.blocks_per_request.min(top - floor + 1)));
        }
    }

    /// Releases the exclusions of the holds that expired, after dropping those of peers that
    /// are no longer connected.
    fn release_expired(&mut self) {
        self.holds.retain(|(_, peer, _)| self.connected.contains_key(peer));
        // Expiry releases this peer's exclusion even while another peer owns the request.
        // Its durable send count remains independent of both the hold and the downloader.
        for (target, peer, blocks) in self.holds.expired() {
            match target {
                Target::Window(top) => {
                    if let Some(window) = self.windows.get_mut(&top)
                        && window.blocks == blocks
                    {
                        let _ = window.asked.remove(&peer);
                    }
                }
                Target::Proof(number) => {
                    if let Some(required) = &mut self.required
                        && required.number == number
                    {
                        let _ = required.asked.remove(&peer);
                    }
                }
            }
        }
    }

    /// Asks each idle connected peer for the required proof, then for the nearest wanted window
    /// it has not failed, one request per peer.
    async fn request(&mut self, counts: &watch::Sender<Counts>) -> Result<(), BackfillError> {
        self.release_expired();
        let mut busy: BTreeSet<_> = self
            .windows
            .values()
            .filter_map(|window| match window.state {
                Delivery::Requested(peer) => Some(peer),
                Delivery::Wanted | Delivery::Held(..) => None,
            })
            .chain(self.required.as_ref().and_then(|required| match &required.state {
                Proof::Requested(peer) => Some(**peer),
                Proof::Wanted | Proof::Verifying => None,
            }))
            .collect();
        let mut asks = Vec::new();
        if let Some(required) = &mut self.required
            && matches!(required.state, Proof::Wanted)
        {
            while let Some(peer) = select_peer(holders(&self.connected), &busy, &required.asked) {
                let _ = required.asked.insert(peer);
                let request = block_request(required.number, 1, BlockAttributes::JUSTIFICATION);
                let Some(reserved) = self.downloader.reserve(&peer, request).await? else {
                    continue;
                };
                let _ = busy.insert(peer);
                required.state = Proof::Requested(Box::new(peer));
                asks.push((Target::Proof(required.number), peer, reserved));
                break;
            }
        }
        let mut fields = BlockAttributes::HEADER | BlockAttributes::BODY;
        if self.fetching.as_ref().is_none_or(|fetching| !fetching.ancestry.repairs_bodies()) {
            fields |= BlockAttributes::JUSTIFICATION;
        }
        for (top, window) in self.windows.iter_mut().rev() {
            if !matches!(window.state, Delivery::Wanted) {
                continue;
            }
            while let Some(peer) = select_peer(holders(&self.connected), &busy, &window.asked) {
                let _ = window.asked.insert(peer);
                let request = block_request(*top, window.blocks, fields);
                let Some(reserved) = self.downloader.reserve(&peer, request).await? else {
                    continue;
                };
                let _ = busy.insert(peer);
                window.state = Delivery::Requested(peer);
                asks.push((Target::Window(*top), peer, reserved));
                break;
            }
        }
        for (target, peer, reserved) in asks {
            counts.send_modify(|counts| counts.requested += 1);
            self.requests.push(Box::pin(async move {
                let started = tokio::time::Instant::now();
                let response = reserved.send().await;
                Answer { target, peer, response, elapsed: started.elapsed() }
            }));
        }
        Ok(())
    }

    /// The block backfill waits for when no request is in flight: the required proof's, or the
    /// block below the fetched range's lowest, while no peer is left to ask for it.
    fn unserved(&self) -> Option<u32> {
        if let Some(required) = &self.required
            && matches!(required.state, Proof::Wanted)
        {
            return Some(required.number);
        }
        let next = self.next_block()?;
        if self.windows.get(&next).is_some_and(|window| matches!(window.state, Delivery::Wanted)) {
            Some(next)
        } else {
            None
        }
    }

    /// Applies sync's event to the peers, windows and required proof: a newly connected peer
    /// starts with nothing known of it and may be asked for each of them again, and a disconnected
    /// peer leaves with what was learned of it. Durable send counts still bound identical
    /// requests after reconnecting. A closed subscription is an error rather than an end of backfill.
    fn connect(&mut self, event: Option<SyncEvent>) -> Result<(), BackfillError> {
        let disconnected = match &event {
            Some(SyncEvent::PeerDisconnected(peer)) => Some(*peer),
            Some(SyncEvent::PeerConnected(_)) | None => None,
        };
        let Some(peer) = track(event, &mut self.connected)?.or(disconnected) else { return Ok(()) };
        for window in self.windows.values_mut() {
            let _ = window.asked.remove(&peer);
        }
        if let Some(required) = &mut self.required {
            let _ = required.asked.remove(&peer);
        }
        Ok(())
    }

    /// Applies a request's answer: a window's response is held for the block above it, and a
    /// required proof's is verified by the record task.
    fn answered(
        &mut self,
        answer: Answer,
        counts: &watch::Sender<Counts>,
        handlers: &Reporting<'_>,
    ) {
        let failure = match &answer.response {
            Ok(Err(failure)) if crate::request::transient(failure) => Failure::Transient,
            Err(_) => Failure::Transient,
            Ok(Err(_) | Ok(_)) => Failure::Lasting,
        };
        match answer.target {
            Target::Window(top) => self.answered_window(top, answer, failure, counts, handlers),
            Target::Proof(number) => {
                self.answered_proof(number, answer, failure, counts, handlers);
            }
        }
    }

    /// Applies the answer to the request for the window at `top`: its response is held for the
    /// block above it.
    fn answered_window(
        &mut self,
        top: u32,
        answer: Answer,
        failure: Failure,
        counts: &watch::Sender<Counts>,
        handlers: &Reporting<'_>,
    ) {
        let Answer { target, peer, response, elapsed } = answer;
        let Handlers { report, disconnect: _ } = *handlers;
        let mut window = match self.windows.entry(top) {
            std::collections::btree_map::Entry::Occupied(entry) if matches!(entry.get().state, Delivery::Requested(asked) if asked == peer) => {
                entry.remove()
            }
            std::collections::btree_map::Entry::Occupied(_)
            | std::collections::btree_map::Entry::Vacant(_) => return,
        };
        window.state = Delivery::Wanted;
        self.holds.remove(&(target, peer, window.blocks));
        if failure == Failure::Transient {
            self.holds.hold((target, peer, window.blocks), self.timeout.saturating_sub(elapsed));
        }
        let (waiting, waiting_bytes) = waiting_proofs(&self.windows);
        let holding = self.held.len() + waiting;
        let holding_bytes = justification_bytes(&self.held) + waiting_bytes;
        match served(response, &peer, window.blocks, counts, handlers) {
            Served::Blocks(blocks) => match Response::new(
                &peer,
                blocks,
                Occupancy { holding, limit: self.justifications },
                elapsed,
                Occupancy { holding: holding_bytes, limit: MAX_HELD_JUSTIFICATION_BYTES },
            ) {
                Ok(held) => {
                    counts.send_modify(|counts| counts.held += 1);
                    window.state = Delivery::Held(held);
                }
                Err(change) => report(peer, change),
            },
            Served::Empty | Served::Failed(None) => {}
            Served::Failed(Some(change)) => report(peer, change),
        }
        let _ = self.windows.insert(top, window);
    }

    /// Applies the answer to the request for the required proof of block `number`: it is
    /// verified by the record task.
    fn answered_proof(
        &mut self,
        number: u32,
        answer: Answer,
        failure: Failure,
        counts: &watch::Sender<Counts>,
        handlers: &Reporting<'_>,
    ) {
        let Answer { target, peer, response, elapsed } = answer;
        let Handlers { report, disconnect: _ } = *handlers;
        let Some(required) = self.required.as_mut().filter(|required| {
            required.number == number
                && matches!(&required.state, Proof::Requested(asked) if **asked == peer)
        }) else {
            return;
        };
        self.holds.remove(&(target, peer, 1));
        if failure == Failure::Transient {
            self.holds.hold((target, peer, 1), self.timeout.saturating_sub(elapsed));
        }
        match served(response, &peer, 1, counts, handlers) {
            Served::Blocks(blocks) => {
                counts.send_modify(|counts| counts.held += 1);
                required.state = Proof::Verifying;
                self.job =
                    Some(Box::pin(verify(Arc::clone(&self.store), number, &peer, blocks, elapsed)));
            }
            Served::Empty => {
                required.state = Proof::Wanted;
            }
            Served::Failed(change) => {
                required.state = Proof::Wanted;
                if let Some(change) = change {
                    report(peer, change);
                }
            }
        }
    }
}

enum Turn {
    Answer(Answer),
    Event(Option<SyncEvent>),
    Done(Result<Done, BackfillError>),
    Changed(Result<(), shukuzo_store::StoreError>),
    Retry,
}

fn block_request(number: u32, blocks: u32, fields: BlockAttributes) -> BlockRequest<Block> {
    BlockRequest::<Block> {
        id: 0,
        fields,
        from: FromBlock::Number(number),
        direction: Direction::Descending,
        max: Some(blocks),
    }
}

/// What a peer's answer to a request gave.
enum Served {
    Blocks(Vec<sc_network_sync::BlockData>),
    /// No block: the SDK's block request handler answers so for a block it holds no header or
    /// requested body of (`block_request_handler.rs:368-407`).
    Empty,
    /// Nothing to keep, and the reputation change of the peer that answered, if it was at fault.
    Failed(Option<ReputationChange>),
}

/// What a response to a request for at most `blocks` blocks gave: request failures report sync's
/// penalties and disconnect sync's failure set through `disconnect`.
fn served(
    response: Result<
        Result<(Vec<u8>, ProtocolName), RequestFailure>,
        futures::channel::oneshot::Canceled,
    >,
    peer: &PeerId,
    blocks: u32,
    counts: &watch::Sender<Counts>,
    handlers: &Reporting<'_>,
) -> Served {
    let Handlers { report, disconnect } = *handlers;
    match response {
        Ok(Ok((bytes, _))) => {
            counts.send_modify(|counts| {
                counts.bytes += u64::try_from(bytes.len()).expect("a length fits in u64")
            });
            match crate::request::block_response(&bytes, blocks) {
                Ok(decoded) if decoded.blocks.is_empty() => Served::Empty,
                Err(BlockResponseError::ExtractionFailed(_)) => {
                    Served::Failed(Some(rep::NOT_REQUESTED))
                }
                Ok(decoded) => Served::Blocks(decoded.blocks),
                Err(BlockResponseError::DecodeFailed(_)) => Served::Failed(Some(rep::BAD_MESSAGE)),
            }
        }
        Ok(Err(failure)) => {
            let (change, disconnecting) = failed(&failure);
            if let Some(change) = change {
                report(*peer, change);
            }
            if disconnecting {
                disconnect(*peer);
            }
            Served::Failed(None)
        }
        Err(_) => Served::Failed(None),
    }
}

/// Settles the held proofs of `blocks` from `floor` on the blocking pool.
async fn settle(
    store: Arc<Store>,
    floor: u32,
    above: u32,
    blocks: Vec<(H256, Option<Justifications>)>,
) -> Result<Done, BackfillError> {
    let settlement =
        crate::blocking::run(move || store.settle_justifications(floor, &blocks)).await??;
    Ok(Done::Settled { settlement, floor, above })
}

/// Verifies a required proof's response for block `number` from `peer` and settles it: the
/// block's kept hash must be the one served, and the proof must satisfy the requirement.
fn verify(
    store: Arc<Store>,
    number: u32,
    sender: &PeerId,
    blocks: Vec<sc_network_sync::BlockData>,
    elapsed: Duration,
) -> impl Future<Output = Result<Done, BackfillError>> + 'static {
    let peer = *sender;
    async move {
        let blocks = match with_proofs(blocks) {
            Ok(blocks) => blocks,
            Err(change) => return Ok(Done::Proof { number, peer, elapsed, kept: Err(change) }),
        };
        let kept = crate::blocking::run(move || {
            let [(hash, proofs)] = blocks.as_slice() else { return Ok(Err(rep::BAD_MESSAGE)) };
            if sp_blockchain::HeaderBackend::hash(&*store, number)
                .map_err(shukuzo_store::StoreError::from)?
                != Some(*hash)
            {
                return Ok(Err(rep::BAD_MESSAGE));
            }
            let has_proof =
                proofs.as_ref().is_some_and(|proofs| proofs.get(GRANDPA_ENGINE_ID).is_some());
            let refused = if has_proof { rep::VERIFICATION_FAIL } else { rep::BAD_RESPONSE };
            let top = store.justified()?.ok_or(shukuzo_store::StoreError::MissingWarpTarget)?;
            // A checkpoint mismatch is a terminal store error, never a peer refusal.
            Ok::<_, shukuzo_store::StoreError>(match store.settle_justifications(top, &blocks)? {
                Settlement::InvalidJustification(_) => Err(rep::VERIFICATION_FAIL),
                Settlement::JustificationRequired(at) if at == number => Err(refused),
                Settlement::JustificationRequired(_) | Settlement::Settled(_) => Ok(number),
            })
        })
        .await??;
        Ok(Done::Proof { number, peer, elapsed, kept })
    }
}

/// The hash and the justifications of each of `blocks`, or the reputation change of the peer
/// that sent one that does not decode.
fn with_proofs(
    blocks: Vec<sc_network_sync::BlockData>,
) -> Result<Vec<(H256, Option<Justifications>)>, ReputationChange> {
    let mut proven = Vec::with_capacity(blocks.len());
    for mut block in blocks {
        let Ok(hash) = H256::decode_all(&mut block.hash.as_slice()) else {
            return Err(rep::BAD_MESSAGE);
        };
        let proofs = legacy(&mut block)?;
        proven.push((hash, proofs));
    }
    Ok(proven)
}

/// Applies sync's `event` to the `connected` peers, returning a peer that connected.
fn track(
    event: Option<SyncEvent>,
    connected: &mut Latencies,
) -> Result<Option<PeerId>, BackfillError> {
    let event = event.ok_or(BackfillError::PeerEvents)?;
    Ok(match event {
        SyncEvent::PeerConnected(peer) => match connected.entry(peer) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                let _ = entry.insert(None);
                Some(peer)
            }
            std::collections::btree_map::Entry::Occupied(_) => None,
        },
        SyncEvent::PeerDisconnected(peer) => {
            let _ = connected.remove(&peer);
            None
        }
    })
}

/// A store result, with an input the store refuses as its source's fault handed back as the
/// reputation change of the peer that served it.
fn refused<T>(
    result: Result<T, shukuzo_store::StoreError>,
) -> Result<Result<T, ReputationChange>, BackfillError> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(error) if error.kind() == ErrorKind::Source => {
            let refusal: &dyn error::Error = &error;
            tracing::debug!(
                target: "shukuzo::sync",
                error = refusal,
                "backfill refused"
            );
            Ok(Err(rep::VERIFICATION_FAIL))
        }
        Err(error) => Err(BackfillError::from(error)),
    }
}

/// The count and bytes of justifications waiting for the block above their response.
fn waiting_proofs(windows: &BTreeMap<u32, Window>) -> (usize, usize) {
    windows.values().fold((0, 0), |(count, bytes), window| match &window.state {
        Delivery::Held(response) => (
            count + response.justifications.len(),
            bytes + justification_bytes(&response.justifications),
        ),
        Delivery::Wanted | Delivery::Requested(_) => (count, bytes),
    })
}

fn justification_bytes(proofs: &JustificationsHeld) -> usize {
    proofs.values().map(|(_, proof, _)| proof.len()).sum()
}

fn header(
    block: &sc_network_sync::BlockData,
) -> Result<shukuzo_core::block::Header, ReputationChange> {
    if block.header.is_empty() {
        return Err(rep::BAD_RESPONSE);
    }
    let Ok(header) = crate::request::decode_all(&block.header) else {
        return Err(rep::BAD_MESSAGE);
    };
    Ok(header)
}

/// A served block's justifications, taken out of `block`; a peer that does not support multiple
/// justifications sends GRANDPA's alone, as sync maps it (`chain_sync.rs`
/// `legacy_justification_mapping`).
fn legacy(
    block: &mut sc_network_sync::BlockData,
) -> Result<Option<Justifications>, ReputationChange> {
    let justifications = core::mem::take(&mut block.justifications);
    let justification = core::mem::take(&mut block.justification);
    let multiple = if justifications.is_empty() {
        None
    } else {
        let Ok(multiple) = crate::request::decode_all::<Justifications>(&justifications) else {
            return Err(rep::BAD_MESSAGE);
        };
        Some(multiple)
    };
    let single = if !justification.is_empty() || block.is_empty_justification {
        Some(justification)
    } else {
        None
    };
    Ok(multiple.or_else(|| single.map(|proof| Justifications::from((GRANDPA_ENGINE_ID, proof)))))
}
