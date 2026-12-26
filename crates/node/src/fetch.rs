//! The windowed block fetcher of backfill and history sync.
//!
//! It plans contiguous windows of the SDK's block requests, each within one file range, in one
//! direction from the next block its consumer needs, and asks the connected peers for them, nearest
//! first, each window of the peer that would answer it soonest and has not failed it. A peer has
//! one request in flight, or for headers alone as many as its answers have allowed. A transient
//! failure holds only its exact request until the protocol timeout since its send. What an answer
//! becomes is the consumer's: it holds a window's checked response until it can use it, and says
//! whether the peer's answer was accepted.

use core::time::Duration;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use either::Either;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use sc_network::{PeerId, ProtocolName, ReputationChange, RequestFailure};
use sc_network_common::sync::message::{BlockAttributes, BlockRequest, Direction, FromBlock};
use sc_network_sync::SyncEvent;
use shukuzo_core::block::Block;
use sp_core::H256;

use crate::backfill::{BackfillError, Handlers, Reporting};
use crate::request::{Decoded, Downloader, Peer, Reserved};

/// The connected peers, each with what is known of it while it stays connected.
pub(crate) type Connected = BTreeMap<PeerId, Peer>;

/// The run of `blocks` blocks a request names from the window's key, its first block in the
/// fetch's direction.
pub(crate) struct Window<T> {
    pub blocks: u32,
    pub state: Delivery<T>,
    /// The peers asked for this window since each last connected.
    pub asked: BTreeSet<PeerId>,
}

pub(crate) enum Delivery<T> {
    /// The peers whose answer is due, none while the window is wanted.
    Requested(BTreeSet<PeerId>),
    /// The checked response of the peer, held until its consumer reaches it.
    Held(T),
}

impl<T> Window<T> {
    pub(crate) fn wanted(blocks: u32) -> Self {
        Self { blocks, state: Delivery::Requested(BTreeSet::new()), asked: BTreeSet::new() }
    }

    pub(crate) fn is_wanted(&self) -> bool {
        matches!(&self.state, Delivery::Requested(peers) if peers.is_empty())
    }

    pub(crate) fn is_requested(&self) -> bool {
        matches!(&self.state, Delivery::Requested(peers) if !peers.is_empty())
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

pub(crate) type Reply =
    Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, futures::channel::oneshot::Canceled>;

/// A peer's answer to the request for `target`, after `elapsed`.
pub(crate) struct Answer {
    pub target: Target,
    pub peer: PeerId,
    pub response: Reply,
    pub elapsed: Duration,
}

/// One consumer's planned windows, the connected peers it asks, its requests in flight and the
/// holds of their transient failures.
pub(crate) struct Fetch<T> {
    pub direction: Direction,
    pub blocks_per_request: u32,
    /// How long a request is held after a transient failure, counted from its send.
    pub timeout: Duration,
    pub connected: Connected,
    pub windows: BTreeMap<u32, Window<T>>,
    pub requests: FuturesUnordered<BoxFuture<'static, Answer>>,
    pub holds: crate::request::Backoff<Hold>,
}

impl<T> Fetch<T> {
    pub(crate) fn new(
        direction: Direction,
        blocks_per_request: u32,
        timeout: Duration,
        connected: Connected,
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

    /// The number of window requests in flight to each peer that has any.
    pub(crate) fn flying(&self) -> BTreeMap<PeerId, usize> {
        let mut flying = BTreeMap::new();
        for window in self.windows.values() {
            if let Delivery::Requested(peers) = &window.state {
                for peer in peers {
                    *flying.entry(*peer).or_insert(0) += 1;
                }
            }
        }
        flying
    }

    /// `peer`'s answer after `elapsed` was accepted.
    pub(crate) fn accepted(&mut self, peer: &PeerId, elapsed: Duration) {
        if let Some(known) = self.connected.get_mut(peer) {
            known.accepted(elapsed, self.timeout);
        }
    }

    /// `peer`'s answer was empty, failed or was refused.
    pub(crate) fn failed(&mut self, peer: &PeerId) {
        if let Some(known) = self.connected.get_mut(peer) {
            *known = Peer::Failed;
        }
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

    /// Asks for `fields` of the wanted windows, nearest first, each starting at the block `from`
    /// names by its key, of a peer with room beside its requests already `flying`. Gives the
    /// number of requests sent.
    ///
    /// Once half the planned windows are held behind the nearest one it is late, and a second peer
    /// is asked for its headers: the first good answer is held and the other dropped. A window's
    /// bodies are asked of one peer at a time, as they are large and spend its durable counts.
    pub(crate) async fn request<F: Fn(u32) -> FromBlock<H256, u32>>(
        &mut self,
        downloader: &Downloader,
        flying: &mut BTreeMap<PeerId, usize>,
        fields: BlockAttributes,
        from: F,
    ) -> Result<usize, BackfillError> {
        let direction = self.direction;
        let headers = fields == BlockAttributes::HEADER;
        let held = self.windows.values().filter(|window| matches!(window.state, Delivery::Held(_)));
        let mut askers = if headers && 2 * held.count() >= self.windows.len() { 2 } else { 1 };
        let nearest = match direction {
            Direction::Descending => Either::Left(self.windows.iter_mut().rev()),
            Direction::Ascending => Either::Right(self.windows.iter_mut()),
        };
        let before = self.requests.len();
        for (&key, window) in nearest {
            let limit = core::mem::replace(&mut askers, 1);
            let Delivery::Requested(peers) = &mut window.state else { continue };
            if peers.len() >= limit {
                continue;
            }
            // Bound: each pass adds the selected peer to `asked`, which the next selection
            // excludes, so the connected peers bound the passes.
            while let Some(peer) = crate::request::select_peer(&self.connected, |id, peer| {
                let flying = flying.get(id).copied().unwrap_or(0);
                let allowed = if headers { peer.allowed() } else { 1 };
                if flying < allowed && !window.asked.contains(id) { Some(flying) } else { None }
            }) {
                let _ = window.asked.insert(peer);
                let request = block_request(from(key), window.blocks, fields, direction);
                let Some(reserved) = downloader.reserve(&peer, request).await? else { continue };
                *flying.entry(peer).or_insert(0) += 1;
                self.requests.push(sent(Target::Window(key), &peer, reserved));
                let _ = peers.insert(peer);
                break;
            }
        }
        Ok(self.requests.len() - before)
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

    /// Removes and returns the window at `key` as `(blocks, asked, held)` when its state is held.
    pub(crate) fn take_held(&mut self, key: u32) -> Option<(u32, BTreeSet<PeerId>, T)> {
        match self.windows.entry(key) {
            Entry::Occupied(entry) if matches!(entry.get().state, Delivery::Held(_)) => {
                let Window { blocks, state, asked } = entry.remove();
                let Delivery::Held(value) = state else { unreachable!("matched a held window") };
                Some((blocks, asked, value))
            }
            Entry::Occupied(_) | Entry::Vacant(_) => None,
        }
    }

    /// Plans the window of `blocks` blocks taken from `key` again, as `peer`'s answer for it was
    /// refused.
    pub(crate) fn refused(
        &mut self,
        key: u32,
        blocks: u32,
        asked: BTreeSet<PeerId>,
        peer: &PeerId,
    ) {
        let mut window = Window::wanted(blocks);
        window.asked = asked;
        let _ = self.windows.insert(key, window);
        self.failed(peer);
    }

    /// Releases expired holds, plans windows through `horizon`, and requests `fields` from the
    /// connected peers with room.
    pub(crate) async fn step<E: Fn(u32) -> u32>(
        &mut self,
        next: Option<u32>,
        horizon: u32,
        end: E,
        downloader: &Downloader,
        fields: BlockAttributes,
    ) -> Result<(), BackfillError> {
        self.release_expired(|_, _| {});
        self.plan(next, horizon, end);
        let mut flying = self.flying();
        let _ = self.request(downloader, &mut flying, fields, FromBlock::Number).await?;
        Ok(())
    }

    /// Applies a window's answer: decodes `fields`, checks the blocks with `check`, holds a
    /// checked value and reports a rejected peer. Returns whether a value was held.
    pub(crate) fn accept<
        E,
        F: FnOnce(&PeerId, Vec<Decoded>, Duration) -> Result<Result<T, ReputationChange>, E>,
    >(
        &mut self,
        key: u32,
        answer: Answer,
        fields: BlockAttributes,
        handlers: &Reporting<'_>,
        check: F,
    ) -> Result<bool, E> {
        let Some(mut window) = self.answered(key, &answer) else { return Ok(false) };
        let Answer { target: _, peer, response, elapsed } = answer;
        let mut held = false;
        let mut rejected = None;
        match served(response, &peer, window.blocks, fields, handlers) {
            Served::Blocks(blocks) => match check(&peer, blocks, elapsed)? {
                Ok(value) => {
                    let state = core::mem::replace(&mut window.state, Delivery::Held(value));
                    if let Delivery::Requested(due) = state {
                        // reason: their answers are dropped, so each may be asked again if
                        // this one is refused.
                        window.asked.retain(|asked| !due.contains(asked));
                    }
                    held = true;
                }
                Err(change) => rejected = Some(change),
            },
            Served::Empty => {}
            Served::Failed(change) => rejected = change,
        }
        if !held {
            self.failed(&peer);
        }
        if let Some(change) = rejected {
            (handlers.report)(peer, change);
        }
        let _ = self.windows.insert(key, window);
        Ok(held)
    }

    /// Takes the window at `key` out of the plan when it waits for `answer`, and holds its
    /// request after a transient failure. A refusal while others are in flight to the peer only
    /// says that its queue is full: the window stays planned and the peer may be asked for it
    /// again.
    pub(crate) fn answered(&mut self, key: u32, answer: &Answer) -> Option<Window<T>> {
        let flying = self.flying().remove(&answer.peer).unwrap_or(0);
        let Entry::Occupied(mut entry) = self.windows.entry(key) else { return None };
        let Delivery::Requested(peers) = &mut entry.get_mut().state else { return None };
        if !peers.remove(&answer.peer) {
            return None;
        }
        if flying > 1 && matches!(answer.response, Ok(Err(RequestFailure::Refused))) {
            let _ = entry.get_mut().asked.remove(&answer.peer);
            if let Some(known) = self.connected.get_mut(&answer.peer) {
                known.full(flying - 1);
            }
            return None;
        }
        let window = entry.remove();
        self.hold(
            &Hold { target: answer.target, peer: answer.peer, blocks: window.blocks },
            answer,
        );
        Some(window)
    }

    /// Replaces the hold of the request `hold` names with one after `answer`'s transient failure.
    pub(crate) fn hold(&mut self, hold: &Hold, answer: &Answer) {
        self.holds.remove(hold);
        let transient = match &answer.response {
            Ok(Err(failure)) => crate::request::failed(failure).transient,
            Err(_) => true,
            Ok(Ok(_)) => false,
        };
        if transient {
            self.holds.hold(*hold, self.timeout.saturating_sub(answer.elapsed));
        }
    }
}

/// The `reserved` request for `target` sent to `peer`.
pub(crate) fn sent(
    target: Target,
    peer: &PeerId,
    reserved: Reserved,
) -> BoxFuture<'static, Answer> {
    let asked = *peer;
    Box::pin(async move {
        let started = tokio::time::Instant::now();
        let response = reserved.send().await;
        Answer { target, peer: asked, response, elapsed: started.elapsed() }
    })
}

pub(crate) fn block_request(
    from: FromBlock<H256, u32>,
    blocks: u32,
    fields: BlockAttributes,
    direction: Direction,
) -> BlockRequest<Block> {
    BlockRequest::<Block> { id: 0, fields, from, direction, max: Some(blocks) }
}

/// What a peer's answer to a request gave.
pub(crate) enum Served {
    Blocks(Vec<Decoded>),
    /// No block: the SDK's block request handler answers so for a block it holds no header or
    /// requested body of (`block_request_handler.rs:368-407`).
    Empty,
    /// Nothing to keep, and the reputation change of the peer that answered, if it was at fault.
    Failed(Option<ReputationChange>),
}

/// What a response to a request for at most `blocks` blocks with `fields` gave: request failures
/// report sync's penalties and disconnect sync's failure set through `disconnect`.
pub(crate) fn served(
    response: Reply,
    peer: &PeerId,
    blocks: u32,
    fields: BlockAttributes,
    handlers: &Reporting<'_>,
) -> Served {
    let Handlers { report, disconnect } = *handlers;
    match response {
        Ok(Ok((bytes, _))) => match crate::request::decode_blocks(&bytes, blocks, fields) {
            Ok(decoded) if decoded.is_empty() => Served::Empty,
            Ok(decoded) => Served::Blocks(decoded),
            Err(change) => Served::Failed(Some(change)),
        },
        Ok(Err(failure)) => {
            crate::request::punish(report, disconnect, peer, &crate::request::failed(&failure));
            Served::Failed(None)
        }
        Err(_) => Served::Failed(None),
    }
}

/// Applies sync's `event` to the `connected` peers, giving a peer that connected.
pub(crate) fn track(
    event: Option<SyncEvent>,
    connected: &mut Connected,
) -> Result<Option<PeerId>, BackfillError> {
    let event = event.ok_or(BackfillError::PeerEvents)?;
    Ok(match event {
        SyncEvent::PeerConnected(peer) => match connected.entry(peer) {
            Entry::Vacant(entry) => {
                let _ = entry.insert(Peer::Unasked);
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
