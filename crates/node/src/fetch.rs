//! The windowed block fetcher of backfill and history sync.
//!
//! It plans contiguous windows of the SDK's block requests, each within one file range, in one
//! direction from the next block its consumer needs, and asks each idle connected peer for one
//! window, nearest first, the fastest peer that has not failed it first. A transient failure holds
//! only its exact request until the protocol timeout since its send. What an answer becomes is the
//! consumer's: it holds a window's checked response until it can use it.

use core::time::Duration;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use either::Either;
use futures::stream::FuturesUnordered;
use sc_network::{PeerId, ProtocolName, RequestFailure};
use sc_network_common::sync::message::{BlockAttributes, BlockRequest, Direction, FromBlock};
use sc_network_sync::SyncEvent;
use sc_network_sync::block_relay_protocol::BlockResponseError;
use shukuzo_core::block::Block;

use crate::backfill::{BackfillError, Handlers, Reporting};
use crate::request::{Downloader, Reserved, rep};

/// Each connected peer's response time to its last accepted response, kept while it stays
/// connected.
pub(crate) type Latencies = BTreeMap<PeerId, Option<Duration>>;

pub(crate) fn holders(connected: &Latencies) -> impl Iterator<Item = (PeerId, Option<Duration>)> {
    connected.iter().map(|(&peer, &elapsed)| (peer, elapsed))
}

/// The run of `blocks` blocks a request names from the window's key, its first block in the
/// fetch's direction.
pub(crate) struct Window<T> {
    pub blocks: u32,
    pub state: Delivery<T>,
    /// The peers asked for this window since each last connected.
    pub asked: BTreeSet<PeerId>,
}

pub(crate) enum Delivery<T> {
    Wanted,
    Requested(Box<PeerId>),
    /// The checked response of the peer, held until its consumer reaches it.
    Held(T),
}

impl<T> Window<T> {
    pub(crate) fn wanted(blocks: u32) -> Self {
        Self { blocks, state: Delivery::Wanted, asked: BTreeSet::new() }
    }
}

/// A request's target: a data window by its key, or one block's proof.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Target {
    Window(u32),
    Proof(u32),
}

/// A request held after a transient failure: its target, the peer it went to and the blocks it
/// asked for.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Hold {
    pub target: Target,
    pub peer: PeerId,
    pub blocks: u32,
}

/// Whether a request's failure is one the peer may recover from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Transient,
    Lasting,
}

pub(crate) type Reply =
    Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, futures::channel::oneshot::Canceled>;

/// A peer's answer to the request for `target`, after `elapsed`.
pub(crate) struct Answer {
    pub target: Target,
    pub peer: PeerId,
    pub response: Reply,
    pub elapsed: Duration,
}

impl Answer {
    pub(crate) fn failure(&self) -> Failure {
        match &self.response {
            Ok(Err(failure)) if crate::request::transient(failure) => Failure::Transient,
            Err(_) => Failure::Transient,
            Ok(Err(_) | Ok(_)) => Failure::Lasting,
        }
    }
}

/// One consumer's planned windows, the connected peers it asks, its requests in flight and the
/// holds of their transient failures.
pub(crate) struct Fetch<T> {
    pub direction: Direction,
    pub blocks_per_request: u32,
    /// How long a request is held after a transient failure, counted from its send.
    pub timeout: Duration,
    pub connected: Latencies,
    pub windows: BTreeMap<u32, Window<T>>,
    pub requests: FuturesUnordered<futures::future::BoxFuture<'static, Answer>>,
    pub holds: crate::request::Backoff<Hold>,
}

impl<T> Fetch<T> {
    pub(crate) fn new(
        direction: Direction,
        blocks_per_request: u32,
        timeout: Duration,
        connected: Latencies,
    ) -> Self {
        Self {
            direction,
            blocks_per_request,
            timeout,
            connected,
            windows: BTreeMap::new(),
            requests: FuturesUnordered::new(),
            holds: crate::request::Backoff::default(),
        }
    }

    /// The peers whose window request is in flight.
    pub(crate) fn busy(&self) -> BTreeSet<PeerId> {
        self.windows
            .values()
            .filter_map(|window| match &window.state {
                Delivery::Requested(peer) => Some(**peer),
                Delivery::Wanted | Delivery::Held(_) => None,
            })
            .collect()
    }

    /// Sends the `reserved` request for `target` to `peer`.
    pub(crate) fn send(&self, target: Target, peer: &PeerId, reserved: Reserved) {
        let asked = *peer;
        self.requests.push(Box::pin(async move {
            let started = tokio::time::Instant::now();
            let response = reserved.send().await;
            Answer { target, peer: asked, response, elapsed: started.elapsed() }
        }));
    }

    /// Plans windows of at most `blocks_per_request` blocks contiguously past the farthest
    /// planned window, or from `next` while none is, through `horizon`; the window from each key
    /// ends at `end(key)`, the far end of its file range in the fetch's direction.
    pub(crate) fn plan<E: Fn(u32) -> u32>(&mut self, next: Option<u32>, horizon: u32, end: E) {
        // Bound: each pass plans the window past the farthest one, and the first key past
        // `horizon` ends the plan.
        loop {
            let key = match self.direction {
                Direction::Descending => match self.windows.first_key_value() {
                    Some((top, window)) => top.checked_sub(window.blocks),
                    None => next,
                }
                .filter(|top| *top >= horizon),
                Direction::Ascending => match self.windows.last_key_value() {
                    Some((first, window)) => first.checked_add(window.blocks),
                    None => next,
                }
                .filter(|first| *first <= horizon),
            };
            let Some(key) = key else { break };
            let blocks = self.blocks_per_request.min(key.abs_diff(end(key)) + 1);
            let _ = self.windows.insert(key, Window::wanted(blocks));
        }
    }

    /// Releases the exclusions of the holds that expired, after dropping those of peers that are
    /// no longer connected, and hands each expired proof hold to `proof`.
    pub(crate) fn release_expired<P: FnMut(u32, PeerId)>(&mut self, mut proof: P) {
        self.holds.retain(|hold| self.connected.contains_key(&hold.peer));
        // Expiry releases this peer's exclusion even while another peer owns the request.
        // Its durable send count remains independent of both the hold and the downloader.
        for Hold { target, peer, blocks } in self.holds.expired() {
            match target {
                Target::Window(key) => {
                    if let Some(window) = self.windows.get_mut(&key)
                        && window.blocks == blocks
                    {
                        let _ = window.asked.remove(&peer);
                    }
                }
                Target::Proof(number) => proof(number, peer),
            }
        }
    }

    /// Asks each idle connected peer, none of `busy`, for the nearest wanted window it has not
    /// failed, one request per peer, for `fields`. Gives the number of requests sent.
    pub(crate) async fn request(
        &mut self,
        downloader: &Downloader,
        busy: &mut BTreeSet<PeerId>,
        fields: BlockAttributes,
    ) -> Result<usize, BackfillError> {
        let direction = self.direction;
        let nearest = match direction {
            Direction::Descending => Either::Left(self.windows.iter_mut().rev()),
            Direction::Ascending => Either::Right(self.windows.iter_mut()),
        };
        let mut asks = Vec::new();
        for (&key, window) in nearest {
            if !matches!(window.state, Delivery::Wanted) {
                continue;
            }
            // Bound: each pass adds the selected peer to `asked`, which the next selection
            // excludes, so the connected peers bound the passes.
            while let Some(peer) =
                crate::request::select_peer(holders(&self.connected), busy, &window.asked)
            {
                let _ = window.asked.insert(peer);
                let request = block_request(key, window.blocks, fields, direction);
                let Some(reserved) = downloader.reserve(&peer, request).await? else { continue };
                let _ = busy.insert(peer);
                window.state = Delivery::Requested(Box::new(peer));
                asks.push((Target::Window(key), peer, reserved));
                break;
            }
        }
        let sent = asks.len();
        for (target, peer, reserved) in asks {
            self.send(target, &peer, reserved);
        }
        Ok(sent)
    }

    /// Applies sync's event to the peers and windows: a newly connected peer starts with nothing
    /// known of it and may be asked for each window again, and a disconnected peer leaves with
    /// what was learned of it. Gives the peer the event concerns. Durable send counts still bound
    /// identical requests after reconnecting. A closed subscription is an error rather than an
    /// end of fetching.
    pub(crate) fn connect(
        &mut self,
        event: Option<SyncEvent>,
    ) -> Result<Option<PeerId>, BackfillError> {
        let disconnected = match &event {
            Some(SyncEvent::PeerDisconnected(peer)) => Some(*peer),
            Some(SyncEvent::PeerConnected(_)) | None => None,
        };
        let ((Some(peer), _) | (None, Some(peer))) =
            (track(event, &mut self.connected)?, disconnected)
        else {
            return Ok(None);
        };
        for window in self.windows.values_mut() {
            let _ = window.asked.remove(&peer);
        }
        Ok(Some(peer))
    }

    /// Takes the window at `key` out of the plan, wanted again, when it waits for `answer`, and
    /// holds its request after a transient failure.
    pub(crate) fn answered(&mut self, key: u32, answer: &Answer) -> Option<Window<T>> {
        let mut window = match self.windows.entry(key) {
            Entry::Occupied(entry) if matches!(&entry.get().state, Delivery::Requested(asked) if **asked == answer.peer) => {
                entry.remove()
            }
            Entry::Occupied(_) | Entry::Vacant(_) => return None,
        };
        window.state = Delivery::Wanted;
        self.hold(
            &Hold { target: answer.target, peer: answer.peer, blocks: window.blocks },
            answer,
        );
        Some(window)
    }

    /// Replaces the hold of the request `hold` names with one after `answer`'s transient failure.
    pub(crate) fn hold(&mut self, hold: &Hold, answer: &Answer) {
        self.holds.remove(hold);
        if answer.failure() == Failure::Transient {
            self.holds.hold(*hold, self.timeout.saturating_sub(answer.elapsed));
        }
    }
}

pub(crate) fn block_request(
    number: u32,
    blocks: u32,
    fields: BlockAttributes,
    direction: Direction,
) -> BlockRequest<Block> {
    BlockRequest::<Block> {
        id: 0,
        fields,
        from: FromBlock::Number(number),
        direction,
        max: Some(blocks),
    }
}

/// What a peer's answer to a request gave.
pub(crate) enum Served {
    Blocks(Vec<sc_network_sync::BlockData>),
    /// No block: the SDK's block request handler answers so for a block it holds no header or
    /// requested body of (`block_request_handler.rs:368-407`).
    Empty,
    /// Nothing to keep, and the reputation change of the peer that answered, if it was at fault.
    Failed(Option<sc_network::ReputationChange>),
}

/// What a response to a request for at most `blocks` blocks gave: request failures report sync's
/// penalties and disconnect sync's failure set through `disconnect`.
pub(crate) fn served(
    response: Reply,
    peer: &PeerId,
    blocks: u32,
    handlers: &Reporting<'_>,
) -> Served {
    let Handlers { report, disconnect } = *handlers;
    match response {
        Ok(Ok((bytes, _))) => match crate::request::block_response(&bytes, blocks) {
            Ok(decoded) if decoded.blocks.is_empty() => Served::Empty,
            Err(BlockResponseError::ExtractionFailed(_)) => {
                Served::Failed(Some(rep::NOT_REQUESTED))
            }
            Ok(decoded) => Served::Blocks(decoded.blocks),
            Err(BlockResponseError::DecodeFailed(_)) => Served::Failed(Some(rep::BAD_MESSAGE)),
        },
        Ok(Err(failure)) => {
            let (change, disconnecting) = crate::request::failed(&failure);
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

/// Applies sync's `event` to the `connected` peers, giving a peer that connected.
pub(crate) fn track(
    event: Option<SyncEvent>,
    connected: &mut Latencies,
) -> Result<Option<PeerId>, BackfillError> {
    let event = event.ok_or(BackfillError::PeerEvents)?;
    Ok(match event {
        SyncEvent::PeerConnected(peer) => match connected.entry(peer) {
            Entry::Vacant(entry) => {
                let _ = entry.insert(None);
                Some(peer)
            }
            Entry::Occupied(_) => None,
        },
        SyncEvent::PeerDisconnected(peer) => {
            let _ = connected.remove(&peer);
            None
        }
    })
}
