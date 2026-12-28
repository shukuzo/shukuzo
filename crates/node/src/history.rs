//! History served to peers and received from them.
//!
//! Served: the protocol that answers a file range's changes file in parts, its name, the DHT key
//! complete archives provide it under and the one task that answers it. Received: the start that
//! decides whether this node receives history, and its receiving.
//!
//! A request is SCALE `(range: u32, offset: u32)`. Its answer is the file's length as a
//! little-endian `u32`, 0 when this node does not hold the range whole, then the file's bytes from
//! `offset`, at most [`FILE_BYTES`] of them.

use core::num::NonZeroU32;
use core::time::Duration;
use core::{error, fmt};
use std::collections::VecDeque;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::StreamExt as _;
use futures::channel::oneshot;
use futures::stream::{BoxStream, FuturesUnordered};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use sc_network::config::SyncMode;
use sc_network::request_responses::{IncomingRequest, OutgoingResponse};
use sc_network::service::traits::NetworkService;
use sc_network::{KademliaKey, Litep2pNetworkBackend, NetworkBackend, PeerId, ProtocolName};
use sc_network_sync::SyncEvent;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::chain::Chain;
use shukuzo_store::{Store, StoreError, prepare};
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use tokio::sync::watch;

use crate::backfill::Reporting;
use crate::cli::logging::event::Receiving;
use crate::fetch::Connected;
use crate::history::cursor::Fetched;
use crate::prepared::RuntimeCalls;
use crate::request::Downloader;
use crate::warp::{Network, WarpError, Warping};

pub(crate) mod cursor;
mod files;
mod hashes;

/// The most file bytes one answer carries.
const FILE_BYTES: u32 = 2 * 1024 * 1024;
/// The longest answer: the file's `u32` length, then the most file bytes.
const ANSWER_BYTES: u64 =
    4 + crate::cast::widen_usize_to_u64(crate::cast::widen_u32_to_usize(FILE_BYTES));
/// The parts of files one node asks for at once. Over a line of 100 Mbit/s with a round trip of
/// 250 ms one provider sends 15 Mbit/s with one part in flight, 63 with eight and 66 with sixteen.
const PARTS: usize = 8;
/// A request's two `u32`s.
const REQUEST_BYTES: u64 = 8;
/// How long a requester waits for one answer, as long as for one of the SDK's state requests, whose
/// answers are as large: a line of 0.5 Mbit/s receives one in time.
const TIMEOUT: Duration = Duration::from_secs(40);

/// Which history a warping start receives before handing off to SDK full sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceivedHistory {
    /// Warp to the finalized block W, then history from genesis, whose state the client commits.
    Archive,
    /// Warp to W, then the history of the newest blocks the state count keeps.
    Window(NonZeroU32),
}

/// How the node receives the chain, decided once before its client exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// SDK sync from the store's head, or from genesis, whose state the client commits.
    Full,
    /// Warp to the finalized block W, then receive history below it.
    History(ReceivedHistory),
    /// Warp to W, then backfill.
    Warp,
}

impl Start {
    /// Whether the client commits the genesis state.
    pub(crate) fn genesis(self) -> bool {
        matches!(self, Self::Full | Self::History(ReceivedHistory::Archive))
    }

    /// Whether the node warps to the finalized block before it follows the chain.
    pub fn warping(self) -> bool {
        self != Self::Full
    }
}

/// History the node's options cannot receive into its store.
#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    /// An archive over a store whose history starts at block `first`, after genesis.
    Archive {
        /// The store's first history point.
        first: u32,
    },
    /// A window of `blocks` blocks below the finalized block `top` starts at block `start`,
    /// below the block `checkpoint` this chain's warp proofs begin at.
    Window {
        /// The state count.
        blocks: u32,
        /// The window's first block.
        start: u32,
        /// The block the chain's warp proofs begin at.
        checkpoint: u32,
        /// The finalized block the warp proved.
        top: u32,
    },
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Archive { first } => write!(
                f,
                "this store keeps history from block {first}; history from block 0 needs a new \
                 store: start with an empty --base-path"
            ),
            Self::Window { blocks, start, checkpoint, top } => write!(
                f,
                "a window of {blocks} blocks starts at block {start}, below block {checkpoint} \
                 where this chain's finality proofs begin; keep at most {} blocks, or start with \
                 an empty --base-path and --state-pruning archive-canonical",
                top - checkpoint + 1
            ),
        }
    }
}

impl error::Error for Refusal {}

/// The directory under the data path `data` whose existence means history is still to receive:
/// it holds the hash files and the received changes files.
pub(crate) fn directory(data: &Path) -> PathBuf {
    data.join("history")
}

/// The lowest block the warp's target may be for the history under `data` to go on to it: above
/// `store`'s head and no lower than a hash file records.
pub(crate) fn least(store: &Store, data: &Path) -> Result<u32, WarpError> {
    let directory = directory(data);
    let recorded =
        if directory.try_exists()? { hashes::Hashes::open(&directory)?.top() } else { None };
    Ok(recorded.max(store.head().map(|(head, _)| head + 1)).unwrap_or(0))
}

/// The directory in history's that holds the received changes files.
const RECEIVED: &str = "received";

/// What the warp's fetches of blocks ask peers through: SDK sync's block downloader and the peers
/// its events name, its reputation handlers, the request bounds and the warp's status the fetches
/// publish.
pub(crate) struct Peers<'run> {
    pub downloader: &'run Arc<Downloader>,
    pub events: BoxStream<'static, SyncEvent>,
    pub connected: Connected,
    pub blocks_per_request: u32,
    pub timeout: Duration,
    /// How far past its next block a fetch plans: two file ranges.
    pub ahead: u32,
    pub handlers: Reporting<'run>,
    pub status: &'run watch::Sender<Option<Warping>>,
}

/// Receives the history `start` names below the warp's proven target `top` into `store`,
/// recording its progress in the history directory under `data`, and gives the first block history
/// starts at with the target materialized over the committed head, for the warp's import to
/// commit, and the body and justification the cursor fetched for it.
///
/// History starts at the first block whose state the store keeps: block 0 for an archive, whose
/// genesis the client committed, or the first block of a window received before. A new window
/// starts `blocks - 1` below the target, is recorded in history's directory once that start is
/// checked, and its first block's state is received and bootstrapped with the block the hash file
/// records. The hash files record every block from the first to the
/// target before the cursor commits the blocks above the head.
pub(crate) async fn receive(
    store: &Arc<Store>,
    top: &Header,
    history: ReceivedHistory,
    data: &Path,
    calls: Arc<RuntimeCalls>,
    network: &Network,
    mut peers: Peers<'_>,
) -> Result<(u32, prepare::Target, Fetched), WarpError> {
    let complete = store.first_complete_block();
    let from = match (complete, history) {
        (Some(from), _) => from,
        (None, ReceivedHistory::Window(blocks)) => {
            let from = window(blocks, top.number, store.chain())?;
            record(data)?;
            from
        }
        // reason: the client commits genesis before an archive start warps.
        (None, ReceivedHistory::Archive) => {
            return Err(WarpError::Store(Box::new(StoreError::MissingHead)));
        }
    };
    Receiving::Started { from, to: top.number }.emit();
    let directory = directory(data);
    let mut hashes = hashes::Hashes::open(&directory)?;
    match hashes.top() {
        None => hashes.descend(&mut peers, top, from, None).await?,
        Some(recorded) if recorded < top.number => {
            let below = hashes.record(recorded)?;
            hashes.descend(&mut peers, top, recorded + 1, Some(&below)).await?;
        }
        Some(_) if hashes.record(top.number)? == top.hash() => {}
        Some(_) => return Err(WarpError::Records { number: top.number }),
    }
    if let (_, Some(checkpoint)) = store.chain().warp_start()
        && from <= checkpoint.block.1
    {
        if hashes.record(checkpoint.block.1)? != checkpoint.block.0 {
            return Err(WarpError::Records { number: checkpoint.block.1 });
        }
        store.recovery_history(hashes.take_forced());
    }
    let mut files = files::Files::open(
        Arc::clone(&network.service),
        &network.history,
        Arc::clone(store.chain()),
        directory.join(RECEIVED),
    )
    .await?;
    if complete.is_none() {
        bootstrap(store, &mut peers, &hashes, from, network, &mut files).await?;
    }
    let cursor::Top { block, body, justification } =
        cursor::climb(store, calls, from, &hashes, &mut peers, &mut files, top).await?;
    let target = prepare::Target::Committed { block: Arc::new(block), body: body.encode() };
    Ok((from, target, Fetched { header: top.clone(), body, justification }))
}

/// The first block of a window of `blocks` blocks ending at the warp target `top`, or block 0 for
/// a window longer than the chain.
///
/// # Errors
///
/// [`Refusal::Window`] where it starts below the block `chain`'s warp proofs begin at.
fn window(blocks: NonZeroU32, top: u32, chain: &Chain) -> Result<u32, Refusal> {
    let start = shukuzo_kernel::blocks::floor(top, blocks.get(), 0);
    match chain.warp_start().1 {
        Some(fork) if start < fork.block.1 => {
            Err(Refusal::Window { blocks: blocks.get(), start, checkpoint: fork.block.1, top })
        }
        Some(_) | None => Ok(start),
    }
}

/// Bootstraps `store` at a window's first block `number`: the block the hash file records, fetched
/// from `peers` with its body, and its state received, from the providers of `files` too. The record
/// authenticates the block, and the warp's fragments keep the justification of a set change at it.
async fn bootstrap(
    store: &Arc<Store>,
    peers: &mut Peers<'_>,
    hashes: &hashes::Hashes,
    number: u32,
    network: &Network,
    files: &mut files::Files,
) -> Result<(), WarpError> {
    let hash = hashes.record(number)?;
    let Fetched { header, body, justification: _ } =
        cursor::fetch_block(peers, number, &hash).await?;
    let completed =
        crate::warp::receive(store, header, network, files.found(), peers.status).await?;
    let store = Arc::clone(store);
    let _ = crate::blocking::run(move || {
        let _import_guard = store.import_lock().write();
        store.bootstrap_received(&completed, &body.encode())
    })
    .await?
    .map_err(Box::new)?;
    Ok(())
}

/// Ends the history sync from block `from` whose target `to` the warp imported into `store`: its
/// directory under `data` is deleted, durably, it is stated complete, and the store provides
/// `protocol` to `network` where it is a complete archive.
pub(crate) fn complete(
    store: &Store,
    data: &Path,
    from: u32,
    to: u32,
    network: &dyn NetworkService,
    protocol: &ProtocolName,
) -> Result<(), WarpError> {
    std::fs::remove_dir_all(directory(data))?;
    shukuzo_store::sync::directory(shukuzo_store::sync::issue, data);
    Receiving::Complete { from, to }.emit();
    provide(store, network, protocol).map_err(Box::new)?;
    Ok(())
}

/// The start `--sync` mode `sync` and the state count of `store`, under the data path `data`,
/// select.
///
/// A store holding finalized state follows in full unless history is still to receive. Otherwise
/// a chain whose first hard fork follows genesis warps, as it has no genesis state to start from;
/// `--sync full` syncs from genesis; and under `--sync warp` a store keeping every state receives
/// history from genesis, one keeping more than a file range's states receives that window, and
/// any other warps and backfills. A new archive is recorded in history's directory here, before
/// any state is committed, so a restart resumes it; a new window is recorded once [`receive`]
/// checks its start.
pub(crate) fn start(sync: SyncMode, store: &Store, data: &Path) -> Result<Start, WarpError> {
    let directory = directory(data);
    let pending = directory.try_exists()?;
    let chain = store.chain();
    let states = store.pruning().states;
    let stated = store.info().finalized_state.is_some();
    let start = if chain.first_hard_fork().1 != 0 {
        if stated { Start::Full } else { Start::Warp }
    } else if pending {
        Start::History(match states {
            None => ReceivedHistory::Archive,
            Some(blocks) => ReceivedHistory::Window(blocks),
        })
    } else if stated {
        if sync.is_warp() && states.is_none() {
            let first = store.first_history_point().map_err(Box::new)?;
            if first != 0 {
                return Err(WarpError::Refused(Refusal::Archive { first }));
            }
        }
        Start::Full
    } else if !sync.is_warp() {
        Start::Full
    } else {
        match states {
            None => Start::History(ReceivedHistory::Archive),
            Some(blocks) if blocks.get() > chain.blocks_per_file() => {
                Start::History(ReceivedHistory::Window(blocks))
            }
            Some(_) => Start::Warp,
        }
    };
    if !pending && start == Start::History(ReceivedHistory::Archive) {
        record(data)?;
    }
    Ok(start)
}

/// Makes history's directory under `data`, which records that history is received, and its name
/// durable.
fn record(data: &Path) -> io::Result<()> {
    std::fs::create_dir_all(directory(data))?;
    shukuzo_store::sync::directory(shukuzo_store::sync::issue, data);
    Ok(())
}

/// The protocol's name on the chain whose genesis is `genesis`, in the SDK's form.
pub(crate) fn protocol(genesis: &H256, fork: Option<&str>) -> ProtocolName {
    let genesis = hex::encode(genesis);
    ProtocolName::from(match fork {
        Some(fork) => format!("/{genesis}/{fork}/shukuzo/history/1"),
        None => format!("/{genesis}/shukuzo/history/1"),
    })
}

/// The DHT key under which complete archives provide `protocol`.
pub(crate) fn key(protocol: &ProtocolName) -> KademliaKey {
    KademliaKey::new(&sp_core::hashing::blake2_256(protocol.as_bytes()))
}

/// Starts providing `protocol` when `store` is a complete archive, one that keeps every state
/// and holds history from genesis on: the node peers look up to fetch history.
pub(crate) fn provide(
    store: &Store,
    network: &dyn NetworkService,
    protocol: &ProtocolName,
) -> Result<(), StoreError> {
    if store.pruning().states.is_none() && store.first_history_point()? == 0 {
        network.start_providing(key(protocol));
    }
    Ok(())
}

/// Maximum concurrent history answers held in flight across all peers (`16 * 2 MiB = 32 MiB`).
pub(crate) const MAX_IN_FLIGHT: usize = 16;

/// The protocol's configuration and the queue its requests arrive on, bounded to [`MAX_IN_FLIGHT`].
pub(crate) fn config(
    protocol: ProtocolName,
    peer_places: usize,
) -> (
    <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::RequestResponseProtocolConfig,
    async_channel::Receiver<IncomingRequest>,
) {
    let (queue, requests) = async_channel::bounded(peer_places.clamp(1, MAX_IN_FLIGHT));
    let config = <Litep2pNetworkBackend as NetworkBackend<Block, H256>>::request_response_config(
        protocol,
        Vec::new(),
        REQUEST_BYTES,
        ANSWER_BYTES,
        TIMEOUT,
        Some(queue),
    );
    (config, requests)
}

/// A peer's request for the part of `range`'s file from `offset`.
struct Asked {
    peer: PeerId,
    range: u32,
    offset: u32,
    response: oneshot::Sender<OutgoingResponse>,
}

/// Answers requests until the network ends, each read off the runtime, as many at once as the queue
/// has places. An answer is in flight until the network reports it written or dropped. While fewer
/// than half the places are taken a peer has as many in flight as a node asks for at once, and one
/// otherwise; a further request of it is refused. While all are taken one request a peer waits, as
/// many as there are places, and the next place goes to the one that waits longest.
pub(crate) async fn serve(store: Arc<Store>, requests: async_channel::Receiver<IncomingRequest>) {
    // The peer of each answer in flight.
    let mut busy = Vec::new();
    // The requests waiting for a place, in the order they came.
    let mut waiting: VecDeque<Asked> = VecDeque::new();
    let mut answering = FuturesUnordered::new();
    let places = requests.capacity().expect("the queue is bounded");
    // Bound: take a completion first or one request until the request channel closes and drains.
    loop {
        let asked = tokio::select! {
            biased;
            Some(peer) = answering.next() => {
                if let Some(place) = busy.iter().position(|busy| *busy == peer) {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the place is an index found in the list"
                    )]
                    let _ = busy.swap_remove(place);
                }
                let Some(asked) = waiting.pop_front() else { continue };
                asked
            }
            request = requests.recv() => {
                let Ok(IncomingRequest { peer, payload, pending_response }) = request else {
                    return;
                };
                // reason: a dropped response refuses the request (sc-network
                // request_responses.rs:226-232).
                let Ok((range, offset)) = <(u32, u32)>::decode_all(&mut payload.as_slice()) else {
                    continue;
                };
                let share = if 2 * busy.len() < places { PARTS } else { 1 };
                if busy.iter().filter(|busy| **busy == peer).count() >= share
                    || waiting.iter().any(|asked| asked.peer == peer)
                    || waiting.len() == places
                {
                    continue;
                }
                let asked = Asked { peer, range, offset, response: pending_response };
                if busy.len() == places {
                    waiting.push_back(asked);
                    continue;
                }
                asked
            }
        };
        busy.push(asked.peer);
        answering.push(respond(Arc::clone(&store), asked));
    }
}

/// Answers `asked` from `store`, and gives its peer once the network reports the answer written or
/// dropped.
async fn respond(store: Arc<Store>, asked: Asked) -> PeerId {
    let Asked { peer, range, offset, response } = asked;
    let read = crate::blocking::run(move || answer(&store, range, offset)).await;
    let (result, sent_feedback, written) = match read {
        Ok(Ok(answer)) => {
            let (sent, written) = oneshot::channel();
            (Ok(answer), Some(sent), Some(written))
        }
        Ok(Err(error)) => {
            tracing::debug!(
                target: "shukuzo::serve", %peer, range, offset, %error, "History refused"
            );
            (Err(()), None, None)
        }
        // reason: the runtime is shutting down, and a dropped response refuses.
        Err(_) => return peer,
    };
    let answer = OutgoingResponse { result, reputation_changes: Vec::new(), sent_feedback };
    // reason: a requester that left no longer waits, and its dropped feedback ends the wait below.
    response.send(answer).unwrap_or(());
    if let Some(written) = written {
        // reason: an answer the network dropped is in flight no more.
        written.await.unwrap_or(());
    }
    peer
}

/// The answer to `(range, offset)`: the length of the range's changes file, then its bytes from
/// `offset`, as many as [`count`] gives. A file this store does not hold whole, or whose length
/// passes the answer's `u32`, has the length 0.
fn answer(store: &Store, range: u32, offset: u32) -> Result<Vec<u8>, StoreError> {
    let held = store.history_file(range);
    let length = held.as_ref().and_then(|file| u32::try_from(file.file().bytes()).ok());
    let (Some(file), Some(length)) = (held, length) else {
        return Ok(Vec::from(0_u32.to_le_bytes()));
    };
    let part = crate::cast::widen_u32_to_usize(count(length, offset));
    let mut answer = vec![0_u8; size_of::<u32>() + part];
    let Some((head, body)) = answer.split_first_chunk_mut::<{ size_of::<u32>() }>() else {
        unreachable!("answer was allocated with at least four length bytes");
    };
    *head = length.to_le_bytes();
    file.read_at(u64::from(offset), body)?;
    Ok(answer)
}

/// The file bytes an answer from `offset` carries of a file of `length` bytes.
fn count(length: u32, offset: u32) -> u32 {
    length.saturating_sub(offset).min(FILE_BYTES)
}

#[cfg(test)]
mod tests;
