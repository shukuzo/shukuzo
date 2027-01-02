//! Starting-state reception: each verified `/state/2` proof is written to the store's reception
//! database as it arrives, with the key space split across the requests in flight.
use core::cmp::Reverse;
use core::fmt;
use core::ops::Bound;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::stream::{FuturesUnordered, StreamExt as _};
use parity_scale_codec::Decode as _;
use parking_lot::Mutex;
use prost_sdk::Message as _;
use sc_client_api::CompactProof;
use sc_network::service::traits::{NetworkService, RequestResponseConfig as _};
use sc_network::{IfDisconnected, PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_sync::{StateRequest, StateResponse};
use shukuzo_core::block::Block;
use shukuzo_store::execution::{Completed, Pool, Requests, Response};
use smallvec::SmallVec;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::TrieBackendBuilder;
use sp_trie::{LayoutV0, MemoryDB};

use crate::fetch::Connected;
use crate::request::Peer;
use crate::warp::WarpError;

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
    /// The proof's nodes do not decode to the state root.
    Nodes,
    /// The proof does not decode.
    Proof,
    /// The range check refused the proof; the SDK's error is attached.
    Range(Box<dyn sp_state_machine::Error>),
    /// An incomplete proof leaves its cursor where it was.
    Stalled,
}

impl fmt::Display for ResponseFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("the response carries no proof"),
            Self::Nodes => f.write_str("the proof's nodes do not decode to the state root"),
            Self::Proof => f.write_str("the proof does not decode"),
            Self::Range(source) => write!(f, "the range check failed: {source}"),
            Self::Stalled => f.write_str("an incomplete proof leaves its cursor where it was"),
        }
    }
}

/// Checks one response from `cursor` against `root` as SDK `StateSync::import` and
/// `Client::verify_range_proof` do, and returns its reply. An incomplete proof that leaves the
/// cursor where it was is refused, so every accepted response advances its interval. A local store
/// failure is returned as an error and costs no peer.
fn verify(
    root: &H256,
    response: &StateResponse,
    cursor: &Cursor,
    size: u64,
) -> Result<Reply, WarpError> {
    if response.proof.is_empty() {
        return Ok(Reply::Fault(ResponseFault::Empty));
    }
    let mut encoded = response.proof.as_slice();
    let mut input =
        parity_scale_codec::MemTrackingInput::new(&mut encoded, crate::request::RESPONSE_MEMORY);
    let Ok(proof) = CompactProof::decode(&mut input) else {
        return Ok(Reply::Fault(ResponseFault::Proof));
    };
    let mut nodes = MemoryDB::<BlakeTwo256>::new(&[]);
    if sp_trie::decode_compact::<LayoutV0<BlakeTwo256>, _, _>(
        &mut nodes,
        proof.iter_compact_encoded_nodes(),
        Some(root),
    )
    .is_err()
    {
        return Ok(Reply::Fault(ResponseFault::Nodes));
    }
    let backend = TrieBackendBuilder::new(nodes, *root).build();
    let (values, completed) =
        match sp_state_machine::read_range_proof_check_with_child_on_proving_backend(
            &backend, cursor,
        ) {
            Ok(checked) => checked,
            Err(error) => return Ok(Reply::Fault(ResponseFault::Range(error))),
        };
    let verified = if completed == 0 {
        Reached::End
    } else {
        let mut next = cursor.clone();
        let _ = values.update_last_key(completed, &mut next);
        if next == *cursor {
            return Ok(Reply::Fault(ResponseFault::Stalled));
        }
        Reached::At(next)
    };
    // reason: the SDK accepted the proof, so reading its rows fails only locally, never the peer.
    let rows = Response::proved(backend.backend_storage(), root, &values, cursor)
        .map_err(|error| WarpError::Store(Box::new(error)))?;
    Ok(Reply::Verified(Box::new((verified, rows, size))))
}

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

    /// The key splitting `(cursor, end]` into `(cursor, key]` and `(key, end]`: the middle one of
    /// the shortest `subtrees` inside, the largest parts of the key space left, with their length
    /// and number. `None` while a child is unfinished or when no subtree starts inside.
    fn split(&self, subtrees: &BTreeSet<Vec<u8>>) -> Option<(usize, Reverse<usize>, Vec<u8>)> {
        let frontier = match self.frontier() {
            Reached::At(cursor) if !self.finished() => cursor,
            Reached::At(_) | Reached::End => return None,
        };
        let lower: &[u8] = match frontier.as_slice() {
            [] => &[],
            [main] => main,
            _ => return None,
        };
        let end = match &self.end {
            Some(end) => Bound::Excluded(end.as_slice()),
            None => Bound::Unbounded,
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the main key of an unfinished interval's cursor lies below its end"
        )]
        let inside = subtrees.range::<[u8], _>((Bound::Excluded(lower), end));
        let length = inside.clone().map(Vec::len).min()?;
        let mut largest = inside.filter(|subtree| subtree.len() == length);
        let count = largest.clone().count();
        let key = largest.nth(count / 2).expect("the middle is below the count").clone();
        Some((length, Reverse(count), key))
    }
}

/// One answered request: its interval and start, peer, response time and outcome.
struct Answer {
    interval: u64,
    start: Cursor,
    peer: PeerId,
    elapsed: Duration,
    reply: Result<Reply, WarpError>,
}

/// A peer outcome contains a checked domain value, the request's failure, or a verification
/// fault. A local failure is the outer result and never becomes a peer outcome.
enum Reply {
    Verified(Box<(Reached, Response, u64)>),
    Silent(RequestFailure),
    BadMessage,
    Fault(ResponseFault),
}

async fn verify_bytes(root: &H256, cursor: Cursor, bytes: Vec<u8>) -> Result<Reply, WarpError> {
    let Ok(response) = crate::request::state_response(&bytes) else {
        return Ok(Reply::BadMessage);
    };
    let size = crate::cast::widen_usize_to_u64(bytes.len());
    drop(bytes);
    let state_root = *root;
    crate::blocking::run(move || verify(&state_root, &response, &cursor, size)).await?
}

/// The starts before `start`, the nearest first. Each is a byte shorter than the one before it. The
/// nearest is filled to 32 bytes, the two hashes a storage key begins with, so it skips next to none.
fn earlier(mut start: Vec<Vec<u8>>) -> impl Iterator<Item = Vec<Vec<u8>>> {
    if let Some(key) = start.last_mut()
        && let Some(last @ 1..) = key.last_mut()
    {
        *last -= 1;
        key.resize(key.len().max(H256::len_bytes()), u8::MAX);
    }
    core::iter::successors(Some(start), |start| {
        let mut start = start.clone();
        // Bound: each pass ends or takes an empty key from the start.
        while let Some(key) = start.last_mut() {
            if key.pop().is_some() {
                return Some(start);
            }
            let _ = start.pop();
            // The start of a child trie lies after the main keys below the child's own.
            if start.is_empty() {
                return Some(start);
            }
        }
        None
    })
}

/// The peers a reception may ask, dialled where they are not connected, and what is known of them.
pub struct Peers<'peers> {
    pub network: &'peers Arc<dyn NetworkService>,
    /// The protocol name and its configured request timeout.
    pub protocol: (ProtocolName, Duration),
    pub known: &'peers Mutex<Connected>,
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
    /// Where subtrees with keys still to receive start: at first those of the root's branch, as
    /// storage keys begin with a hash, then those each response's proof names past its last key.
    subtrees: BTreeSet<Vec<u8>>,
    excluded: BTreeSet<PeerId>,
    /// The peers that sent a part of this state.
    served: BTreeSet<PeerId>,
    holds: crate::request::Backoff<PeerId>,
    progress: tokio::sync::watch::Sender<u64>,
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
            subtrees: (1..16).map(|nibble| vec![nibble << 4_u8]).collect(),
            excluded: BTreeSet::new(),
            served: BTreeSet::new(),
            holds: crate::request::Backoff::default(),
            progress: tokio::sync::watch::Sender::new(0),
        }
    }

    /// Follows the number of verified response bytes received.
    pub fn progress(&self) -> tokio::sync::watch::Receiver<u64> {
        self.progress.subscribe()
    }

    /// Requests every interval until the state is covered or no request can be sent with none in
    /// flight; returns whether every interval is covered. The reception keeps its nodes and
    /// cursors for the next run. `wake` changing assigns newly eligible peers. A closed wake stops
    /// reception and dropping it cancels its requests.
    pub async fn run(
        &mut self,
        requests: &Arc<Requests>,
        peers: &Peers<'_>,
        wake: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<bool, WarpError> {
        let mut answers = FuturesUnordered::new();
        // Bound: each pass waits for an answer or wake, until complete, stopped or exhausted.
        loop {
            if self.intervals.is_empty() {
                return Ok(true);
            }
            // Bound: each pass queues a request or marks that peer exhausted for the interval,
            // stopping at parallel capacity or when no assignment remains.
            while answers.len() < peers.parallel {
                let Some((interval, peer, cursor)) = self.assign(&peers.known.lock()) else {
                    break;
                };
                let start = self.start(requests, &peer, cursor).await?;
                let held = self
                    .intervals
                    .get_mut(&interval)
                    .expect("assign returned an interval the map holds");
                if let Some(start) = start {
                    held.peer = Some(peer);
                    answers.push(self.request(interval, &peer, start, peers));
                } else {
                    let _ = held.exhausted.insert(peer);
                }
            }
            if answers.is_empty() && !self.holds.pending() {
                return Ok(false);
            }
            let answer = tokio::select! {
                answer = answers.next(), if !answers.is_empty() => answer,
                () = self.holds.lapsed(), if answers.len() < peers.parallel => continue,
                changed = wake.changed() => {
                    if changed.is_err() {
                        return Err(WarpError::Stopped);
                    }
                    continue;
                }
            };
            // reason: the stream is polled only while it holds a request.
            self.answered(answer.expect("a request in flight"), peers).await?;
        }
    }

    /// Commits the received nodes once every interval is covered.
    pub fn complete(self) -> Result<Completed, shukuzo_store::StoreError> {
        // reason: `run` returns completion only after every request holding a clone answered.
        Arc::into_inner(self.pool).expect("one reception owns its pool").complete()
    }

    /// Counts a request to `peer` for the state after `cursor` and returns its start. An SDK server
    /// bans a peer for a third request from one start, so one that served this state is asked from an
    /// earlier start and others not at all.
    async fn start(
        &self,
        requests: &Arc<Requests>,
        peer: &PeerId,
        cursor: Vec<Vec<u8>>,
    ) -> Result<Option<Vec<Vec<u8>>>, WarpError> {
        let counts = Arc::clone(requests);
        let (number, block) = (self.pool.header().number, self.block.clone());
        let served = self.served.contains(peer);
        let peer = peer.to_bytes();
        let start = crate::blocking::run(move || {
            let before = if served { Some(earlier(cursor.clone())) } else { None };
            for start in core::iter::once(cursor).chain(before.into_iter().flatten()) {
                if counts.reserve(&peer, number, &block, &start)? {
                    return Ok(Some(start));
                }
            }
            Ok::<_, shukuzo_store::StoreError>(None)
        })
        .await?
        .map_err(Box::new)?;
        Ok(start)
    }

    /// An idle interval and the first peer to ask with room, else that peer and the upper part of the
    /// running main interval whose split leaves the largest parts, or the first of several.
    fn assign(&mut self, known: &Connected) -> Option<(u64, PeerId, Vec<Vec<u8>>)> {
        // Bad responses stay excluded for this reception. Transport failures expire separately;
        // their durable send counts remain even after a disconnect or restart.
        self.excluded.retain(|peer| known.contains_key(peer));
        self.holds.retain(|peer| known.contains_key(peer));
        drop(self.holds.expired());
        let mut room = self.flying();
        for (&id, peer) in known {
            let flying = room.entry(id).or_insert(0);
            if *flying >= peer.allowed()
                || self.excluded.contains(&id)
                || self.holds.held().any(|&held| held == id)
            {
                let _ = room.remove(&id);
            }
        }
        for (&id, interval) in &mut self.intervals {
            if interval.peer.is_none()
                && let Some(peer) = crate::request::select_peer(known, |peer, _| {
                    if interval.exhausted.contains(peer) { None } else { room.get(peer).copied() }
                })
            {
                interval.settle();
                return Some((id, peer, Vec::from(interval.cursor.as_slice())));
            }
        }
        let peer = crate::request::select_peer(known, |peer, _| room.get(peer).copied())?;
        let (_, lower, key) = (self.intervals.values_mut())
            .filter(|interval| interval.peer.is_some())
            .filter_map(|interval| {
                (interval.split(&self.subtrees))
                    .map(|(length, count, key)| ((length, count), interval, key))
            })
            .min_by_key(|(size, _, _)| *size)?;
        let end = lower.end.replace(key.clone());
        let upper = self.next;
        self.next += 1;
        let cursor = vec![key];
        let _ = self.intervals.insert(upper, Interval::new(Cursor::from_vec(cursor.clone()), end));
        Some((upper, peer, cursor))
    }

    /// The number of requests in flight to each peer that has any.
    fn flying(&self) -> BTreeMap<PeerId, usize> {
        let mut flying = BTreeMap::new();
        for peer in self.intervals.values().filter_map(|interval| interval.peer) {
            *flying.entry(peer).or_insert(0) += 1;
        }
        flying
    }

    fn request(
        &self,
        interval: u64,
        peer: &PeerId,
        start: Vec<Vec<u8>>,
        peers: &Peers<'_>,
    ) -> futures::future::BoxFuture<'static, Answer> {
        let start = Cursor::from_vec(start);
        let network = Arc::clone(peers.network);
        let protocol = peers.protocol.0.clone();
        let target = *peer;
        let root = self.pool.header().state_root;
        let payload = StateRequest {
            block: self.block.clone(),
            start: Vec::from(start.as_slice()),
            no_proof: false,
        }
        .encode_to_vec();
        Box::pin(async move {
            let started = tokio::time::Instant::now();
            // reason: a provider the DHT named may not be connected yet.
            let response =
                network.request(target, protocol, payload, None, IfDisconnected::TryConnect).await;
            let elapsed = started.elapsed();
            let reply = match response {
                Ok((bytes, _)) => verify_bytes(&root, start.clone(), bytes).await,
                Err(failure) => Ok(Reply::Silent(failure)),
            };
            Answer { interval, start, peer: target, elapsed, reply }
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
    ) -> Result<(), WarpError> {
        self.subtrees.extend(rows.beyond());
        rows.retain_main(|key| self.unwritten(key));
        let pool = Arc::clone(&self.pool);
        crate::blocking::run(move || pool.insert(&rows)).await?.map_err(Box::new)?;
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
        let mut subtrees = core::mem::take(&mut self.subtrees);
        subtrees.retain(|subtree| self.unwritten(subtree));
        self.subtrees = subtrees;
        Ok(())
    }

    async fn answered(&mut self, answer: Answer, peers: &Peers<'_>) -> Result<(), WarpError> {
        let Answer { interval, start, peer, elapsed, reply } = answer;
        // An answer from an earlier start can end before the interval's cursor. The next one would
        // too.
        if let Ok(Reply::Verified(verified)) = &reply
            && let Some(held) = self.intervals.get_mut(&interval)
            && verified.0 <= Reached::At(held.cursor.clone())
        {
            let _ = held.exhausted.insert(peer);
        }
        self.release(interval);
        self.holds.remove(&peer);
        match reply? {
            Reply::Silent(failure) => self.silent(&peer, elapsed, &failure, peers),
            Reply::BadMessage => {
                peers.network.report_peer(peer, crate::request::rep::BAD_RESPONSE);
                let _ = self.excluded.insert(peer);
            }
            Reply::Fault(refusal) => {
                tracing::debug!(%peer, error = %refusal, "state response refused");
                peers.network.report_peer(peer, BAD_STATE);
                let _ = self.excluded.insert(peer);
            }
            Reply::Verified(verified) => {
                let (reached, rows, size) = *verified;
                let _ = self.served.insert(peer);
                if let Some(known) = peers.known.lock().get_mut(&peer) {
                    known.accepted(elapsed, peers.protocol.1);
                }
                self.verified(start, reached, rows).await?;
                self.progress.send_modify(|bytes| *bytes += size);
            }
        }
        self.prune();
        Ok(())
    }

    /// Applies `failure`, a request's to `peer` after `elapsed`. A refusal beside others in flight to
    /// it only says that its queue is full. A peer that has served may be asked again at once after
    /// one alone, as SDK state sync asks it, but rests after the next.
    fn silent(
        &mut self,
        peer: &PeerId,
        elapsed: Duration,
        failure: &RequestFailure,
        peers: &Peers<'_>,
    ) {
        let flying = self.flying().remove(peer).unwrap_or(0);
        let refused = matches!(failure, RequestFailure::Refused);
        if refused && flying == 0 {
            peers.network.report_peer(*peer, crate::request::rep::REFUSED);
        }
        let mut known = peers.known.lock();
        let Some(known) = known.get_mut(peer) else { return };
        if refused && flying > 0 {
            known.full(flying);
            return;
        }
        let last = core::mem::replace(known, Peer::Failed);
        if matches!(
            (failure, last),
            (RequestFailure::Refused, Peer::Served { latency: _, allowed: _, full: _ })
        ) {
            return;
        }
        if crate::request::failed(failure).transient {
            self.holds.hold(*peer, peers.protocol.1.saturating_sub(elapsed));
        } else {
            let _ = self.excluded.insert(*peer);
        }
    }

    /// Frees `interval` from its answered request and moves it to any place proven meanwhile.
    fn release(&mut self, interval: u64) {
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
