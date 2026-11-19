//! Starting-state reception: each verified `/state/2` proof is written to the store's reception
//! database as it arrives, with the key space split across the serving peers.
use core::cmp::Reverse;
use core::time::Duration;
use core::{error, fmt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::stream::{FuturesUnordered, StreamExt as _};
use parity_scale_codec::Decode as _;
use parking_lot::Mutex;
use prost_sdk::Message as _;
use sc_client_api::CompactProof;
use sc_network::service::traits::{NetworkService, RequestResponseConfig as _};
use sc_network::{PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_sync::{StateRequest, StateResponse};
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use shukuzo_store::execution::{Backend, Completed, Pool, Requests, Response};
use smallvec::SmallVec;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::TrieBackendBuilder;
use sp_trie::{LayoutV0, MemoryDB};

use crate::execution::{ExecutionError, Reservation, Run};
use crate::request::rep::{BAD_RESPONSE, REFUSED};
use crate::request::{Answered, Outgoing, Request};

// reason: the pinned SDK owns this state-response reputation change.
const BAD_STATE: ReputationChange = ReputationChange::new(-(1 << 29), "Bad state");

/// The page cache of one reception's database, separate from the head's.
pub const RECEPTION_CACHE_BYTES: usize = 4 << 20;

/// The SDK `StateSync` cursor: the last main key, then the last key of an unfinished child.
type Cursor = SmallVec<[Vec<u8>; 2]>;

/// A place in the SDK traversal: a cursor, or past the last key. For one main key, the
/// cursors of its unfinished child come first, in child key order, then the main key alone,
/// which the SDK leaves once the child is finished (`state-machine/src/lib.rs:513-528`).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reached {
    At(Cursor),
    End,
}

/// A place's sort key: past the end, then its main key, whether the child is finished and the
/// child key.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Place<'cursor> {
    past_end: bool,
    main: Option<&'cursor [u8]>,
    child_finished: bool,
    child: &'cursor [u8],
}

impl Reached {
    fn place(&self) -> Place<'_> {
        match self {
            Self::End => Place { past_end: true, main: None, child_finished: false, child: &[] },
            Self::At(cursor) => match cursor.as_slice() {
                [] => Place { past_end: false, main: None, child_finished: false, child: &[] },
                [main] => Place {
                    past_end: false,
                    main: Some(main.as_slice()),
                    child_finished: true,
                    child: &[],
                },
                [main, child, ..] => Place {
                    past_end: false,
                    main: Some(main.as_slice()),
                    child_finished: false,
                    child: child.as_slice(),
                },
            },
        }
    }

    /// The main key below which every main row of this place is written.
    fn main(&self) -> Option<&[u8]> {
        match self {
            Self::At(cursor) => cursor.first().map(Vec::as_slice),
            Self::End => None,
        }
    }
}

impl Ord for Reached {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.place().cmp(&other.place())
    }
}

impl PartialOrd for Reached {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Why decoding or proof verification refuses a state response.
#[derive(Debug)]
enum ResponseFault {
    /// The response carries no proof.
    Empty,
    /// The response does not decode.
    Message(prost_sdk::DecodeError),
    /// The proof's nodes do not decode to the state root.
    Nodes(Box<sp_trie::CompactProofError<H256, sp_trie::Error<H256>>>),
    /// The proof does not decode.
    Proof(parity_scale_codec::Error),
    /// The range check refused the proof; the SDK's error is attached.
    Range(Box<dyn sp_state_machine::Error>),
    /// An incomplete proof leaves its cursor where it was.
    Stalled,
}

impl fmt::Display for ResponseFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("the response carries no proof"),
            Self::Message(_) => f.write_str("the response does not decode"),
            Self::Nodes(_) => f.write_str("the proof's nodes do not decode to the state root"),
            Self::Proof(_) => f.write_str("the proof does not decode"),
            Self::Range(source) => write!(f, "the range check failed: {source}"),
            Self::Stalled => f.write_str("an incomplete proof leaves its cursor where it was"),
        }
    }
}

impl error::Error for ResponseFault {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Message(source) => Some(source),
            Self::Nodes(source) => Some(&**source),
            Self::Proof(source) => Some(source),
            Self::Empty | Self::Range(_) | Self::Stalled => None,
        }
    }
}

/// Checks one response from `cursor` against `root` as SDK `StateSync::import` and
/// `Client::verify_range_proof` do, and returns the proof's nodes. An incomplete proof that
/// leaves the cursor where it was is refused, so every accepted response advances its interval.
fn verify(
    root: &H256,
    response: &StateResponse,
    cursor: &Cursor,
) -> Result<Result<(Reached, Response), shukuzo_store::StoreError>, ResponseFault> {
    if response.proof.is_empty() {
        return Err(ResponseFault::Empty);
    }
    let mut encoded = response.proof.as_slice();
    let limit = usize::try_from(sc_network::MAX_RESPONSE_SIZE)
        .expect("the response size limit fits the address space");
    let mut input = parity_scale_codec::MemTrackingInput::new(&mut encoded, limit);
    let proof = CompactProof::decode(&mut input).map_err(ResponseFault::Proof)?;
    let mut nodes = MemoryDB::<BlakeTwo256>::new(&[]);
    let _ = sp_trie::decode_compact::<LayoutV0<BlakeTwo256>, _, _>(
        &mut nodes,
        proof.iter_compact_encoded_nodes(),
        Some(root),
    )
    .map_err(Box::new)
    .map_err(ResponseFault::Nodes)?;
    let backend = TrieBackendBuilder::new(nodes, *root).build();
    let (values, completed) =
        sp_state_machine::read_range_proof_check_with_child_on_proving_backend(&backend, cursor)
            .map_err(ResponseFault::Range)?;
    let verified = if completed == 0 {
        Reached::End
    } else {
        let mut next = cursor.clone();
        let _ = values.update_last_key(completed, &mut next);
        if next == *cursor {
            return Err(ResponseFault::Stalled);
        }
        Reached::At(next)
    };
    // reason: the SDK accepted the proof, so reading its rows fails only locally, never the peer.
    Ok(Response::proved(backend.backend_storage(), root, &values, cursor)
        .map(|rows| (verified, rows)))
}

/// The answer a checked response makes: a refusal costs the peer, a local failure is the
/// reception's own error and costs no peer.
fn reply(
    checked: Result<Result<(Reached, Response), shukuzo_store::StoreError>, ResponseFault>,
    size: u64,
) -> Result<Reply, ExecutionError> {
    match checked {
        Ok(Ok((verified, rows))) => Ok(Reply::Verified((verified, rows, size))),
        Ok(Err(error)) => Err(ExecutionError::from(error)),
        Err(refusal) => Ok(Reply::Fault(refusal)),
    }
}

/// The size of the key space among its first three bytes.
const KEY_SPACE: u64 = 1 << 24;

/// A remaining part `(cursor, end]` of the key space; the empty cursor includes the empty key.
struct Interval {
    cursor: Cursor,
    /// The furthest place an earlier interval's verified response proved inside this one.
    proven: Option<Reached>,
    end: Option<Vec<u8>>,
    peer: Option<PeerId>,
    /// Peers whose identical-request counts for this cursor are spent.
    exhausted: BTreeSet<PeerId>,
}

impl Interval {
    fn new(cursor: Cursor, end: Option<Vec<u8>>) -> Self {
        Self { cursor, proven: None, end, peer: None, exhausted: BTreeSet::new() }
    }

    /// Where the interval's next request starts: its own cursor or a proven place past it.
    fn frontier(&self) -> Reached {
        let own = Reached::At(self.cursor.clone());
        match &self.proven {
            Some(proven) if *proven > own => proven.clone(),
            Some(_) | None => own,
        }
    }

    /// Moves the cursor to a proven place ahead of it; spent counts were for the old cursor.
    fn settle(&mut self) {
        match self.proven.take() {
            Some(Reached::At(cursor))
                if Reached::At(cursor.clone()) > Reached::At(self.cursor.clone()) =>
            {
                self.cursor = cursor;
                self.exhausted.clear();
            }
            Some(Reached::End) => self.proven = Some(Reached::End),
            Some(Reached::At(_)) | None => {}
        }
    }

    /// A child cursor finishes its child first; a main cursor at or past `end` covers it.
    fn finished(&self) -> bool {
        match (self.frontier(), &self.end) {
            (Reached::End, _) => true,
            (Reached::At(cursor), Some(end)) => match cursor.as_slice() {
                [main] => main >= end,
                [main, _] => main > end,
                _ => false,
            },
            (Reached::At(_), None) => false,
        }
    }

    /// The interval's width among the first three bytes of the key space, whose end is `KEY_SPACE`.
    fn width(&self) -> u64 {
        if self.finished() {
            return 0;
        }
        let end = match &self.end {
            Some(end) => point(end),
            None => KEY_SPACE,
        };
        match self.frontier().main() {
            Some(main) => end - point(main),
            None => end,
        }
    }

    /// The common-prefix length and differing-byte gap of `(cursor, end]`, an unbounded end read
    /// as the byte 256, with the synthetic key splitting it into `(cursor, key]` and `(key, end]`.
    /// `None` while a child is unfinished or when no key lies strictly inside.
    fn split(&self) -> Option<((usize, u16), Vec<u8>)> {
        let frontier = match self.frontier() {
            Reached::At(cursor) if !self.finished() => cursor,
            Reached::At(_) | Reached::End => return None,
        };
        let lower: &[u8] = match frontier.as_slice() {
            [] => &[],
            [main] => main,
            _ => return None,
        };
        let (prefix, next) = match &self.end {
            Some(end) => {
                // reason: the prefix ends at the shorter of the lower bound and the end.
                let prefix = lower
                    .iter()
                    .zip(end)
                    .take_while(|(lower_byte, end_byte)| lower_byte == end_byte)
                    .count();
                (prefix, u16::from(*end.get(prefix)?))
            }
            None => (0, 256),
        };
        match lower.get(prefix) {
            None if next > 0 => Some(((prefix, next + 1), [lower, &[byte(next / 2)]].concat())),
            None => match &self.end {
                Some(end) if end.len() > prefix + 1 => Some(((prefix, 1), [lower, &[0]].concat())),
                _ => None,
            },
            Some(&low) if next > u16::from(low) + 1 => {
                let middle = byte(u16::midpoint(u16::from(low), next));
                Some((
                    (prefix, next - u16::from(low)),
                    [lower.get(..prefix).expect("the byte at prefix lies inside lower"), &[middle]]
                        .concat(),
                ))
            }
            Some(&low) => Some(((prefix, next - u16::from(low)), [lower, &[0x80]].concat())),
        }
    }
}

/// A midpoint below `next`, which is at most 256, as a byte.
fn byte(value: u16) -> u8 {
    u8::try_from(value).expect("a midpoint below next fits one byte")
}

/// One answered request: its interval and start, peer, response time and outcome.
struct Answer {
    interval: u64,
    start: Cursor,
    peer: PeerId,
    elapsed: Duration,
    reply: Result<Reply, ExecutionError>,
}

type Reply = Answered<(Reached, Response, u64), ResponseFault>;

/// The immutable state root and cursor travel with the wire request through verification.
struct StateRequesting {
    network: Arc<dyn NetworkService>,
    protocol: ProtocolName,
    peer: PeerId,
    block: Vec<u8>,
    root: H256,
    start: Cursor,
}

impl Request for StateRequesting {
    type Context = (H256, Cursor);
    type Value = (Reached, Response, u64);
    type Fault = ResponseFault;
    type Error = ExecutionError;

    fn prepare(self) -> (Outgoing, Self::Context) {
        let payload = StateRequest {
            block: self.block,
            start: Vec::from(self.start.as_slice()),
            no_proof: false,
        }
        .encode_to_vec();
        (Outgoing::new(&self.peer, self.network, self.protocol, payload), (self.root, self.start))
    }

    async fn verify(context: Self::Context, bytes: Vec<u8>) -> Result<Reply, ExecutionError> {
        let (root, cursor) = context;
        let response = match crate::request::state_response(&bytes) {
            Ok(response) => response,
            Err(error) => return Ok(Reply::Fault(ResponseFault::Message(error))),
        };
        let size = u64::try_from(bytes.len()).expect("a length fits in 64 bits");
        drop(bytes);
        crate::blocking::run(move || reply(verify(&root, &response, &cursor), size)).await?
    }
}

/// How a run ended with no request in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ran {
    /// Every interval is covered.
    Complete,
    /// No connected peer is eligible and no identical-request count is spent.
    Unserved,
    /// Every eligible peer's identical-request count for its interval's cursor is spent.
    Exhausted,
}

/// The peers a reception may ask and what it has learned of them.
pub struct Peers<'peers> {
    pub network: &'peers Arc<dyn NetworkService>,
    /// The protocol name and its configured request timeout.
    pub protocol: (ProtocolName, Duration),
    pub connected: &'peers Mutex<BTreeMap<PeerId, Option<Duration>>>,
    pub served: &'peers mut BTreeSet<PeerId>,
    /// `NetworkConfiguration::max_parallel_downloads`: requests in flight or being written.
    pub parallel: usize,
}

/// One reception of the state at its pool's header: the verified nodes so far, the remaining
/// intervals and the peers excluded for a failed or bad answer.
pub struct Reception {
    pool: Arc<Pool>,
    block: Vec<u8>,
    intervals: BTreeMap<u64, Interval>,
    next: u64,
    excluded: BTreeSet<PeerId>,
    holds: crate::request::Backoff<PeerId>,
    progress: tokio::sync::watch::Sender<Progress>,
}

/// How far a reception is: the percent of the key space covered, by its first three bytes, and
/// the verified response bytes so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Progress {
    pub percent: u32,
    pub bytes: u64,
}

/// Number of leading key bytes that place a key in the key space.
const POINT_BYTES: usize = 3;

/// A key's place among the first three bytes of the key space.
fn point(key: &[u8]) -> u64 {
    key.iter()
        .chain(core::iter::repeat(&0))
        .take(POINT_BYTES)
        .fold(0_u64, |point, byte| (point << 8_u32) | u64::from(*byte))
}

impl Reception {
    pub fn new(pool: Pool) -> Self {
        let header = pool.header();
        let block = parity_scale_codec::Encode::encode(&header.hash());
        Self {
            pool: Arc::new(pool),
            block,
            intervals: BTreeMap::from([(0, Interval::new(Cursor::new(), None))]),
            next: 1,
            excluded: BTreeSet::new(),
            holds: crate::request::Backoff::default(),
            progress: tokio::sync::watch::Sender::new(Progress::default()),
        }
    }

    /// Follows this reception's progress while it runs.
    pub fn progress(&self) -> tokio::sync::watch::Receiver<Progress> {
        self.progress.subscribe()
    }

    /// Commits the received nodes once every interval is covered.
    pub fn complete(self) -> Result<Completed, shukuzo_store::StoreError> {
        // reason: `run` returns completion only after every request holding a clone answered.
        Arc::into_inner(self.pool).expect("one reception owns its pool").complete()
    }

    /// Requests every interval until the state is covered or no request can be sent with none in
    /// flight; the reception keeps its nodes and cursors for the next run. `wake` changing
    /// assigns newly eligible peers; `obsolete` or a closed `wake` stops it; dropping it cancels
    /// its requests.
    pub async fn run(
        &mut self,
        requests: &Arc<Requests>,
        peers: &mut Peers<'_>,
        wake: &mut tokio::sync::watch::Receiver<bool>,
        obsolete: &(dyn Fn() -> bool + Sync),
    ) -> Result<Ran, ExecutionError> {
        let mut answers = FuturesUnordered::new();
        loop {
            if obsolete() {
                return Err(ExecutionError::Stopped);
            }
            if self.intervals.is_empty() {
                return Ok(Ran::Complete);
            }
            while answers.len() < peers.parallel {
                let assigned = self.assign(&peers.connected.lock());
                let Some((interval, peer)) = assigned else { break };
                let counts = Arc::clone(requests);
                let key = (self.pool.header().number, self.block.clone());
                // reason: `assign` returned an interval it holds.
                let chosen = self
                    .intervals
                    .get_mut(&interval)
                    .expect("assign returned an interval the map holds");
                chosen.settle();
                let cursor = Vec::from(chosen.cursor.as_slice());
                let sent = cursor.clone();
                let reserved = crate::blocking::run(move || {
                    counts.reserve(&peer.to_bytes(), key.0, &key.1, &sent)
                })
                .await??;
                // reason: `assign` returned an interval it holds.
                let held = self
                    .intervals
                    .get_mut(&interval)
                    .expect("assign returned an interval the map holds");
                if reserved {
                    held.peer = Some(peer);
                    answers.push(self.request(interval, &peer, cursor, peers));
                } else {
                    let _ = held.exhausted.insert(peer);
                }
            }
            if answers.is_empty() && !self.holds.pending() {
                let unserved =
                    self.intervals.values().all(|interval| interval.exhausted.is_empty());
                return Ok(if unserved { Ran::Unserved } else { Ran::Exhausted });
            }
            let answer = tokio::select! {
                answer = answers.next(), if !answers.is_empty() => answer,
                () = self.holds.lapsed() => continue,
                changed = wake.changed() => {
                    if changed.is_err() || obsolete() {
                        return Err(ExecutionError::Stopped);
                    }
                    continue;
                }
            };
            // reason: the stream is polled only while it holds a request.
            self.answered(answer.expect("a request in flight"), peers).await?;
        }
    }

    /// An idle interval and its fastest free peer, else a free peer and the upper part of the
    /// widest running main interval: shortest common prefix, then largest gap, then lowest.
    fn assign(&mut self, connected: &BTreeMap<PeerId, Option<Duration>>) -> Option<(u64, PeerId)> {
        // Bad responses stay excluded for this reception. Transport failures expire separately;
        // their durable send counts remain even after a disconnect or restart.
        self.excluded.retain(|peer| connected.contains_key(peer));
        self.holds.retain(|peer| connected.contains_key(peer));
        drop(self.holds.expired());
        let mut busy: BTreeSet<PeerId> =
            self.intervals.values().filter_map(|interval| interval.peer).collect();
        busy.extend(&self.excluded);
        busy.extend(self.holds.held());
        for (id, interval) in &self.intervals {
            if interval.peer.is_none()
                && let Some(peer) = crate::request::select_peer(
                    connected.iter().map(|(peer, elapsed)| (*peer, *elapsed)),
                    &busy,
                    &interval.exhausted,
                )
            {
                return Some((*id, peer));
            }
        }
        let peer = crate::request::select_peer(
            connected.iter().map(|(peer, elapsed)| (*peer, *elapsed)),
            &busy,
            &BTreeSet::new(),
        )?;
        let mut widest = None;
        for (id, interval) in &self.intervals {
            if interval.peer.is_none() {
                continue;
            }
            let Some(((prefix, gap), key)) = interval.split() else { continue };
            let order = (prefix, Reverse(gap), interval.frontier().main().map(Vec::from));
            if widest.as_ref().is_none_or(|(best, _, _)| order < *best) {
                widest = Some((order, *id, key));
            }
        }
        let (_, id, key) = widest?;
        // reason: the widest interval was chosen from those held.
        let lower = self.intervals.get_mut(&id).expect("the widest interval is one the map holds");
        let end = lower.end.replace(key.clone());
        let upper = self.next;
        self.next += 1;
        let _ = self.intervals.insert(upper, Interval::new(Cursor::from_vec(vec![key]), end));
        Some((upper, peer))
    }

    fn request(
        &self,
        interval: u64,
        peer: &PeerId,
        cursor: Vec<Vec<u8>>,
        peers: &Peers<'_>,
    ) -> futures::future::BoxFuture<'static, Answer> {
        let start = Cursor::from_vec(cursor);
        let request = StateRequesting {
            network: Arc::clone(peers.network),
            protocol: peers.protocol.0.clone(),
            peer: *peer,
            block: self.block.clone(),
            root: self.pool.header().state_root,
            start: start.clone(),
        };
        Box::pin(async move {
            let (answering, elapsed, reply) = crate::request::ask(request).await.into_parts();
            Answer { interval, start, peer: answering, elapsed, reply }
        })
    }

    /// Whether a main row at `key` is still unwritten: it lies past the frontier of the
    /// unfinished interval holding it. Every row below a frontier was written by the verified
    /// response that proved it.
    fn unwritten(&self, key: &[u8]) -> bool {
        for interval in self.intervals.values() {
            let inside = match &interval.end {
                Some(end) => key <= end.as_slice(),
                None => true,
            };
            if inside && !interval.finished() && interval.frontier().main() < Some(key) {
                return true;
            }
        }
        false
    }

    /// Writes a verified response's unwritten rows, then records its end on every interval
    /// whose frontier lies in the proved range from the request's `start`, busy or idle. An idle
    /// interval moves there now, a busy one when its own answer settles; a finished idle one
    /// leaves.
    async fn verified(
        &mut self,
        start: Cursor,
        reached: Reached,
        mut rows: Response,
    ) -> Result<(), ExecutionError> {
        rows.main.retain(|row| self.unwritten(&row.key));
        let pool = Arc::clone(&self.pool);
        crate::blocking::run(move || pool.insert(&rows)).await??;
        let from = Reached::At(start);
        for interval in self.intervals.values_mut() {
            let frontier = interval.frontier();
            if frontier >= from && frontier < reached {
                interval.proven = Some(reached.clone());
                if interval.peer.is_none() {
                    interval.settle();
                }
            }
        }
        Ok(())
    }

    async fn answered(
        &mut self,
        answer: Answer,
        peers: &mut Peers<'_>,
    ) -> Result<(), ExecutionError> {
        let Answer { interval, start, peer, elapsed, reply } = answer;
        self.release(interval);
        self.holds.remove(&peer);
        match reply? {
            Reply::Silent(RequestFailure::Refused) => {
                peers.network.report_peer(peer, REFUSED);
                // Preserve SDK state reception's known-server retry policy. The independent
                // durable count still refuses a third identical cursor.
                if !peers.served.contains(&peer) {
                    self.holds.hold(peer, peers.protocol.1.saturating_sub(elapsed));
                }
            }
            Reply::Silent(failure) if crate::request::transient(&failure) => {
                self.holds.hold(peer, peers.protocol.1.saturating_sub(elapsed));
            }
            Reply::Silent(_) => {
                let _ = self.excluded.insert(peer);
            }
            Reply::Fault(ResponseFault::Message(_)) => {
                peers.network.report_peer(peer, BAD_RESPONSE);
                let _ = self.excluded.insert(peer);
            }
            Reply::Fault(refusal) => {
                tracing::debug!(%peer, error = %refusal, "state response refused");
                peers.network.report_peer(peer, BAD_STATE);
                let _ = self.excluded.insert(peer);
            }
            Reply::Verified((verified, rows, size)) => {
                if let Some(time) = peers.connected.lock().get_mut(&peer) {
                    *time = Some(elapsed);
                }
                let _ = peers.served.insert(peer);
                self.verified(start, verified, rows).await?;
                let remaining = self.intervals.values().map(Interval::width).sum::<u64>();
                self.progress.send_modify(|progress| {
                    progress.percent = u32::try_from(100 - remaining * 100 / KEY_SPACE)
                        .expect("a percent of the key space fits 32 bits");
                    progress.bytes += size;
                });
            }
        }
        self.prune();
        Ok(())
    }

    /// Frees `interval` from its answered request and moves it to any place proven meanwhile.
    fn release(&mut self, interval: u64) {
        // reason: an interval leaves the map only while no request holds it.
        let held =
            self.intervals.get_mut(&interval).expect("a requested interval stays in the map");
        held.peer = None;
        held.settle();
    }

    /// A covered idle interval leaves, whatever its own answer was.
    fn prune(&mut self) {
        self.intervals.retain(|_, interval| interval.peer.is_some() || !interval.finished());
    }
}

/// Owns reception until it starts a run, marks the boundary unserved or refuses it.
/// Cancellation returns the reservation to Waiting. Blocking positioning runs to its end.
pub async fn receive(
    store: Arc<Store>,
    reservation: Reservation,
    requests: Arc<Requests>,
    mut stop: tokio::sync::watch::Receiver<bool>,
    mut peers: Peers<'_>,
) -> Result<Option<(Run, Arc<Backend>)>, ExecutionError> {
    let number = reservation.span().parent();
    let started = tokio::time::Instant::now();
    let result = async {
        let leased = crate::blocking::run(move || {
            let Some(boundary) = Backend::received(store, number)? else { return Ok(None) };
            let pool = boundary.pool(RECEPTION_CACHE_BYTES)?;
            Ok::<_, shukuzo_store::StoreError>(Some((boundary, pool)))
        })
        .await?
        .map_err(|source| error(number, source))?;
        // The window rose above the block before its request: the span reseeds at the window.
        let Some((boundary, pool)) = leased else { return Err(ExecutionError::Stopped) };
        let mut reception = Reception::new(pool);
        loop {
            let ran = reception
                .run(&requests, &mut peers, &mut stop, &|| reservation.lease.obsolete())
                .await?;
            match ran {
                Ran::Complete => break,
                Ran::Unserved => return Ok(None),
                // Keep the verified nodes and cursors until an eligible peer arrives.
                Ran::Exhausted if stop.changed().await.is_err() || reservation.lease.obsolete() => {
                    return Err(ExecutionError::Stopped);
                }
                Ran::Exhausted => {}
            }
        }
        crate::blocking::run(move || {
            let completed = reception.complete()?;
            boundary.position(completed, crate::service::EXECUTION_CACHE_BYTES)
        })
        .await?
        .map(Some)
        .map_err(|source| error(number, source))
    }
    .await;
    received(reservation, result, started.elapsed())
}

/// The starting state at `block` was not received, for the SDK's reason the store reports.
fn error(block: u32, source: shukuzo_store::StoreError) -> ExecutionError {
    ExecutionError::State { block, source: Box::new(sp_blockchain::Error::from(source)) }
}

fn received(
    reservation: Reservation,
    result: Result<Option<Arc<Backend>>, ExecutionError>,
    elapsed: Duration,
) -> Result<Option<(Run, Arc<Backend>)>, ExecutionError> {
    match result {
        Ok(Some(backend)) => Ok(Some((reservation.start(elapsed), backend))),
        Ok(None) => {
            reservation.unserved();
            Ok(None)
        }
        Err(ExecutionError::Stopped) => Ok(None),
        Err(error) => {
            if let ExecutionError::State { source, block: _ } = &error
                && matches!(**source, sp_blockchain::Error::InvalidStateRoot)
            {
                reservation.refuse(shukuzo_core::error::report(&error));
            }
            Err(error)
        }
    }
}

/// Obtains the SDK protocol name and timeout together through its public configuration.
pub fn protocol(
    id: &sc_network::config::ProtocolId,
    genesis: &H256,
    fork: Option<&str>,
) -> (ProtocolName, Duration) {
    let (sender, _requests) = async_channel::bounded(1);
    let config = sc_network_sync::state_request_handler::generate_protocol_config::<
        _,
        Block,
        sc_network::Litep2pNetworkBackend,
    >(id, *genesis, fork, sender);
    (config.protocol_name().clone(), config.request_timeout)
}

#[cfg(test)]
pub(crate) mod tests;
