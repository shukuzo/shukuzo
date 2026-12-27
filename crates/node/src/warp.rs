//! Startup warp sync.
//!
//! The warp asks for finality proofs from the declared checkpoint's parent and
//! verifies them, the proven target block is fetched by its hash, the target's state arrives as
//! verified `/state/2` proofs written to disk as each response arrives, and the SDK's
//! `import_single_block` imports it through the node's verifier and block import. SDK chain
//! sync knows no peer until then, so it requests nothing while the warp runs: its peers join at
//! the target, as SDK sync starts chain sync once its own warp completes.

use core::convert::Infallible;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::StreamExt as _;
use futures::channel::oneshot;
use futures::stream::{FusedStream as _, Stream};
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_consensus::{BlockImportError, BlockImportStatus, ImportedState, IncomingBlock};
use sc_network::request_responses::RequestFailure;
use sc_network::service::traits::NetworkService;
use sc_network::{IfDisconnected, PeerId, ProtocolName};
use sc_network_common::sync::message::{BlockAnnounce, BlockData, BlockRequest, FromBlock};
use sc_network_sync::block_relay_protocol::BlockResponseError;
use sc_network_sync::service::network::NetworkServiceHandle;
use sc_network_sync::strategy::warp::{
    EncodedProof, VerificationResult, WarpProofRequest, WarpSyncPhase, WarpSyncProvider,
};
use sc_network_sync::strategy::{StrategyKey, SyncingAction, SyncingStrategy};
use sc_network_sync::types::{BadPeer, SyncState, SyncStatus};
use sc_network_sync::{SyncEvent, SyncEventStream as _, SyncingService};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::execution::{Completed, Pool, Requests};
use shukuzo_store::prepare::Target;
use shukuzo_store::{Store, finality};
use sp_consensus::BlockOrigin;
use sp_consensus_grandpa::{AuthorityList, SetId};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::{Justifications, SaturatedConversion as _};
use sp_trie::{LayoutV0, LayoutV1, TrieConfiguration as _};

use crate::backfill::Handlers;
use crate::execution::state::{Peers, Reception};
use crate::history::Start;
use crate::history::cursor::{self, Fetched};

/// How often the warp reads the sync service's peers and their best blocks.
const PEERS: Duration = Duration::from_secs(1);

/// The least time between two requests to one peer for a warp proof from the same start.
const AGAIN: Duration = Duration::from_secs(10);

/// Reasons the startup warp stops.
#[derive(Debug)]
pub enum WarpError {
    /// Executing block `number`, which its header's record and its body authenticate, failed.
    Execution {
        /// The block's number.
        number: u32,
        /// Why the runtime failed.
        source: Box<sp_api::ApiError>,
    },
    /// Fetching blocks from peers failed; the inner error says why.
    Fetch(Box<crate::backfill::BackfillError>),
    /// `path` in history's directory is not a history file.
    Foreign {
        /// The entry's path.
        path: std::path::PathBuf,
    },
    /// History's files failed; the inner error says why.
    History(std::io::Error),
    /// The SDK's block import refused the warp target `number` with hash `hash`.
    Import {
        /// The target's number.
        number: u32,
        /// The target's hash.
        hash: H256,
        /// Why the import refused it.
        source: Box<BlockImportError>,
    },
    /// The warp target `number` has no `:code` in its state.
    MissingCode {
        /// The target's number.
        number: u32,
    },
    /// The store's head `head` is at or above the warp target `target`, which peers proved
    /// finalized below the history it holds.
    Passed {
        /// The store's head.
        head: u32,
        /// The warp target.
        target: u32,
    },
    /// The received state refused to read an entry of the target's; its message is attached, the
    /// only form the state's backend gives it in.
    ReadState(String),
    /// The hash files do not record block `number` as the block above it names it.
    Records {
        /// The block's number.
        number: u32,
    },
    /// The node's options cannot receive this history; the refusal says why.
    Refused(crate::history::Refusal),
    /// The sync service stopped during the warp.
    Stopped,
    /// The store failed; the inner error says why.
    Store(Box<shukuzo_store::StoreError>),
    /// A warp task was cancelled or panicked.
    Task(tokio::task::JoinError),
    /// No hash file records block `number`: a descent left it out.
    Unrecorded {
        /// The block's number.
        number: u32,
    },
}

impl core::fmt::Display for WarpError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Execution { number, source: _ } => write!(f, "execute block #{number}"),
            Self::Fetch(source) => core::fmt::Display::fmt(source, f),
            Self::Foreign { path } => write!(f, "{} is not a history file", path.display()),
            Self::History(_) => f.write_str("history files failed"),
            Self::Import { number, hash, source: _ } => {
                write!(f, "import warp target #{number} {hash:#x}")
            }
            Self::MissingCode { number } => {
                write!(f, "warp target #{number} has no :code in its state")
            }
            Self::Passed { head, target } => write!(
                f,
                "the store's head #{head} is at or above #{target}, the finalized block peers \
                 proved; start again once they follow the chain past it"
            ),
            Self::ReadState(message) => write!(f, "state read failed: {message}"),
            Self::Records { number } => {
                write!(f, "the hash files do not record block #{number} as its child names it")
            }
            Self::Refused(refusal) => core::fmt::Display::fmt(refusal, f),
            Self::Stopped => f.write_str("the sync service stopped during warp sync"),
            Self::Store(source) => core::fmt::Display::fmt(source, f),
            Self::Task(_) => f.write_str("warp task failed"),
            Self::Unrecorded { number } => write!(f, "no hash file records block #{number}"),
        }
    }
}

impl core::error::Error for WarpError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Execution { number: _, source } => Some(&**source),
            Self::Fetch(source) => core::error::Error::source(source),
            Self::History(source) => Some(source),
            Self::Import { number: _, hash: _, source } => Some(&**source),
            Self::Store(source) => core::error::Error::source(&**source),
            Self::Task(source) => Some(source),
            Self::Foreign { path: _ }
            | Self::MissingCode { number: _ }
            | Self::Passed { head: _, target: _ }
            | Self::ReadState(_)
            | Self::Records { number: _ }
            | Self::Refused(_)
            | Self::Stopped
            | Self::Unrecorded { number: _ } => None,
        }
    }
}

impl From<crate::backfill::BackfillError> for WarpError {
    fn from(source: crate::backfill::BackfillError) -> Self {
        Self::Fetch(Box::new(source))
    }
}

impl From<std::io::Error> for WarpError {
    fn from(source: std::io::Error) -> Self {
        Self::History(source)
    }
}

impl From<crate::history::Refusal> for WarpError {
    fn from(source: crate::history::Refusal) -> Self {
        Self::Refused(source)
    }
}

impl From<Box<shukuzo_store::StoreError>> for WarpError {
    fn from(source: Box<shukuzo_store::StoreError>) -> Self {
        Self::Store(source)
    }
}

impl From<tokio::task::JoinError> for WarpError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self::Task(source)
    }
}

/// What the startup warp is doing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Warping {
    /// Proving the target and fetching its block, in SDK warp sync's phases.
    Proving(WarpSyncPhase<Block>),
    /// No listed peer remains to ask: each has left this warp without a proof that verifies from
    /// the declared checkpoint, or failed in transport and waits for the next read of the sync
    /// peers. The warp asks the next peer the sync peers list.
    Unproven,
    /// Receiving the target's state.
    Receiving { number: u32, hash: H256, bytes: u64 },
    /// The fixed target's state waits for a connected peer that serves it.
    Waiting { number: u32, hash: H256 },
    /// The SDK verifier and block import import the target with its received state.
    Importing { number: u32, hash: H256 },
    /// Recording the hashes of the blocks from `to` up to the target, at block `next` going
    /// down.
    Headers { to: u32, next: u32 },
    /// Committing history up to the target.
    History(Climb),
}

/// The history cursor's progress from block `from` up to the target `to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Climb {
    /// The block history starts from, the first whose state the store keeps.
    pub from: u32,
    /// The committed head.
    pub block: u32,
    /// The warp target.
    pub to: u32,
    /// The blocks committed with a received file's rows so far.
    pub received: u64,
    /// The blocks committed by executing them so far.
    pub executed: u64,
    /// The peers sending a part of a file.
    pub sending: usize,
}

/// Whether peer membership starts now or at the warp target.
#[derive(Clone, Copy)]
pub(crate) enum Mode {
    Full,
    Warp,
}

/// The best block of a connected peer, in its handshake and now.
struct Peer {
    greeted: (H256, u32),
    best: (H256, u32),
}

/// SDK sync's strategy.
///
/// During a warping start, chain sync's peers join at the first best block the
/// node imports, the warp target, each with its latest best block, as SDK sync starts chain sync
/// once its warp completes, with every connected peer's best (`strategy/polkadot.rs:398-470`).
/// Until then chain sync knows no peer and requests nothing, and the strategy keeps the connected
/// peers and their announced best blocks as SDK sync's strategy does during its warp
/// (`strategy/polkadot.rs:106-152`, `strategy/warp.rs:305-320`); the warp asks the engine's peers
/// itself.
pub struct Strategy {
    transitions: tokio::sync::watch::Sender<bool>,
    sdk: Box<dyn SyncingStrategy<Block>>,
    store: Arc<Store>,
    blocks: Arc<crate::request::Downloader>,
    budgeted: BTreeSet<PeerId>,
    peers: BTreeMap<PeerId, Peer>,
    warping: bool,
    committed: Option<u32>,
    /// The highest best any connected full peer announced, with that peer.
    announcements: tokio::sync::watch::Sender<Option<(PeerId, u32)>>,
    disconnects: tokio::sync::watch::Sender<(u64, Option<BadPeer>)>,
}

impl Strategy {
    /// Wraps the SDK's full strategy, starting with no peers when the node warps.
    pub(crate) fn new(
        sdk: Box<dyn SyncingStrategy<Block>>,
        store: Arc<Store>,
        blocks: Arc<crate::request::Downloader>,
        mode: Mode,
    ) -> Self {
        let major = matches!(mode, Mode::Warp) || sdk.is_major_syncing();
        Self {
            transitions: tokio::sync::watch::channel(major).0,
            sdk,
            store,
            blocks,
            budgeted: BTreeSet::new(),
            peers: BTreeMap::new(),
            warping: matches!(mode, Mode::Warp),
            committed: None,
            announcements: tokio::sync::watch::channel(None).0,
            disconnects: tokio::sync::watch::channel((0, None)).0,
        }
    }

    /// Changes to the major-sync state reported by the network engine.
    pub(crate) fn sync_transitions(&self) -> tokio::sync::watch::Receiver<bool> {
        self.transitions.subscribe()
    }

    /// Counts forwarded SDK requests for local reputation disconnection, never physical
    /// disconnections. One count and latest SDK reason need no event queue.
    pub fn reputation_disconnects(&self) -> tokio::sync::watch::Receiver<(u64, Option<BadPeer>)> {
        self.disconnects.subscribe()
    }

    /// The highest best any connected full peer announced, with the peer that announced it.
    /// It survives the peer's departure; a sync's target is the height where it is above the best
    /// block.
    pub fn announcements(&self) -> tokio::sync::watch::Receiver<Option<(PeerId, u32)>> {
        self.announcements.subscribe()
    }

    /// Records `number`, the best `peer` announced, where no peer announced a higher one.
    fn announcement(&self, peer: &PeerId, number: u32) {
        let _ = self.announcements.send_if_modified(|newest| {
            if newest.is_some_and(|(_, previous)| previous >= number) {
                return false;
            }
            *newest = Some((*peer, number));
            true
        });
    }
}

impl SyncingStrategy<Block> for Strategy {
    fn add_peer(&mut self, peer_id: PeerId, best_hash: H256, best_number: u32) {
        let _ = self.budgeted.remove(&peer_id);
        let best = (best_hash, best_number);
        let _ = self.peers.insert(peer_id, Peer { greeted: best, best });
        self.announcement(&peer_id, best_number);
        if !self.warping {
            self.sdk.add_peer(peer_id, best_hash, best_number);
        }
    }

    fn remove_peer(&mut self, peer_id: &PeerId) {
        let _ = self.budgeted.remove(peer_id);
        let _ = self.blocks.take_denied_peer(peer_id);
        let _ = self.peers.remove(peer_id);
        if !self.warping {
            self.sdk.remove_peer(peer_id);
        }
    }

    fn on_validated_block_announce(
        &mut self,
        is_best: bool,
        peer_id: PeerId,
        announce: &BlockAnnounce<Header>,
    ) -> Option<(H256, u32)> {
        if announce.header.number > crate::request::HIGHEST {
            return None;
        }
        if !self.warping && self.blocks.take_denied_peer(&peer_id) {
            // The announcement may arrive before actions consumes the completed cancellation.
            self.sdk.remove_peer(&peer_id);
            let _ = self.budgeted.insert(peer_id);
        }
        let best =
            if is_best { Some((announce.header.hash(), announce.header.number)) } else { None };
        if let Some(best) = best
            && let Some(Peer { best: known, greeted: _ }) = self.peers.get_mut(&peer_id)
        {
            let changed = *known != best;
            *known = best;
            if changed && !self.warping && self.budgeted.remove(&peer_id) {
                // Exhaustion belongs to a wire request, not this connection. A changed best
                // can make a new range available; admission still protects the spent identity.
                self.sdk.add_peer(peer_id, best.0, best.1);
            }
            self.announcement(&peer_id, best.1);
        }
        if self.warping {
            best
        } else {
            self.sdk.on_validated_block_announce(is_best, peer_id, announce)
        }
    }

    /// Leave the range download to fetch blocks during major sync. GRANDPA repeats
    /// its request while the target stays unknown.
    // plainstyle-allow(accessor-prefix): the SDK's `SyncingStrategy` trait fixes this method name
    fn set_sync_fork_request(&mut self, peers: Vec<PeerId>, hash: &H256, number: u32) {
        if !*self.transitions.borrow() {
            self.sdk.set_sync_fork_request(peers, hash, number);
        }
    }

    fn request_justification(&mut self, hash: &H256, number: u32) {
        self.sdk.request_justification(hash, number);
    }

    fn clear_justification_requests(&mut self) {
        self.sdk.clear_justification_requests();
    }

    fn on_justification_import(&mut self, hash: H256, number: u32, success: bool) {
        self.sdk.on_justification_import(hash, number, success);
    }

    #[expect(
        clippy::disallowed_types,
        reason = "the SDK's `ChainSync` trait fixes this parameter as `Box<dyn Any + Send>`"
    )]
    fn on_generic_response(
        &mut self,
        peer_id: &PeerId,
        key: StrategyKey,
        protocol_name: ProtocolName,
        mut response: Box<dyn core::any::Any + Send>,
    ) {
        let failed = if let Some((request, blocks)) = response.downcast_mut::<(
            BlockRequest<Block>,
            Result<Vec<BlockData<Block>>, BlockResponseError>,
        )>() {
            // A handshake gives a hash and a number without the header that has both, and chain
            // sync planned the request with that number.
            if let FromBlock::Hash(hash) = &request.from
                && let Ok(answer) = &*blocks
                && let Some(header) = answer.first().and_then(|block| block.header.as_ref())
                && let Some(Peer { greeted, best: _ }) = self.peers.get(peer_id)
                && greeted.0 == *hash
                && greeted.1 != header.number
            {
                *blocks = Err(BlockResponseError::ExtractionFailed(format!(
                    "block {} is number {} in the peer's handshake",
                    header.number, greeted.1
                )));
            }
            blocks.is_err()
        } else {
            false
        };
        self.sdk.on_generic_response(peer_id, key, protocol_name, response);
        if failed
            && !self.warping
            && !self.budgeted.contains(peer_id)
            && let Some(&Peer { best: (hash, number), greeted: _ }) = self.peers.get(peer_id)
        {
            // A conversion error returns before SDK chain sync clears its download. A reserved
            // connection can survive its DropPeer action, so release the download through peer
            // removal and restore the connected peer with its latest announced best block.
            self.sdk.remove_peer(peer_id);
            self.sdk.add_peer(*peer_id, hash, number);
        }
    }

    fn on_blocks_processed(
        &mut self,
        imported: usize,
        count: usize,
        results: Vec<(Result<BlockImportStatus<u32>, BlockImportError>, H256)>,
    ) {
        if self.store.finish_import_batch(count).is_err() {
            // The store published its failure and woke the node's stop owner. Do not acknowledge
            // imported progress to sync when the completed batch could not be kept.
            return;
        }
        self.sdk.on_blocks_processed(imported, count, results);
    }

    fn on_block_finalized(&mut self, hash: &H256, number: u32) {
        if let Err(error) = self.blocks.retire_finalized() {
            let _ = self.store.end(shukuzo_store::End::Failed(Arc::new(error)));
            return;
        }
        self.sdk.on_block_finalized(hash, number);
        // The warp's hand-off is the only sender of a finalized block. Store-direct commits below
        // the target move the best block too, so the hold ends here and not on a best block.
        if core::mem::take(&mut self.warping) {
            self.sdk.update_chain_info(hash, number);
            for (peer, Peer { best: (best_hash, best_number), greeted: _ }) in &self.peers {
                self.sdk.add_peer(*peer, *best_hash, *best_number);
            }
        }
    }

    fn update_chain_info(&mut self, best_hash: &H256, best_number: u32) {
        let advanced = self.committed != Some(best_number);
        self.sdk.update_chain_info(best_hash, best_number);
        self.committed = Some(best_number);
        if advanced && !self.warping {
            for peer in core::mem::take(&mut self.budgeted) {
                if let Some(&Peer { best: (hash, number), greeted: _ }) = self.peers.get(&peer) {
                    self.sdk.add_peer(peer, hash, number);
                }
            }
        }
    }

    fn is_major_syncing(&self) -> bool {
        let major = self.warping || self.sdk.is_major_syncing();
        let _ = self
            .transitions
            .send_if_modified(|current| core::mem::replace(current, major) != major);
        major
    }

    fn num_peers(&self) -> usize {
        if self.warping { self.peers.len() } else { self.sdk.num_peers() }
    }

    fn status(&self) -> SyncStatus<Block> {
        if self.warping {
            // reason: as SDK warp sync reports itself before it knows its target
            // (`strategy/warp.rs:645-662`); the warp's own status carries its progress.
            SyncStatus {
                state: SyncState::Downloading { target: 0 },
                best_seen_block: None,
                num_peers: self.peers.len().saturated_into(),
                queued_blocks: 0,
                state_sync: None,
                warp_sync: None,
            }
        } else {
            self.sdk.status()
        }
    }

    fn num_downloaded_blocks(&self) -> usize {
        self.sdk.num_downloaded_blocks()
    }

    fn num_sync_requests(&self) -> usize {
        self.sdk.num_sync_requests()
    }

    fn actions(
        &mut self,
        network_service: &NetworkServiceHandle,
    ) -> Result<Vec<SyncingAction<Block>>, sp_blockchain::Error> {
        if !self.warping {
            for peer in self.blocks.take_denied() {
                self.sdk.remove_peer(&peer);
                let _ = self.budgeted.insert(peer);
            }
        }
        let actions = self.sdk.actions(network_service)?;
        for action in &actions {
            if let SyncingAction::DropPeer(peer) = action {
                self.disconnects.send_modify(|(count, last)| {
                    *count += 1;
                    *last = Some(peer.clone());
                });
            }
        }
        Ok(actions)
    }
}

/// The network the warp drives: SDK sync's peers and service, its network handle and
/// block-announce protocol, and the state protocol, request bound and request counts reception
/// uses.
pub struct Network {
    pub sync: Arc<SyncingService<Block>>,
    pub handle: NetworkServiceHandle,
    pub announce: ProtocolName,
    pub service: Arc<dyn NetworkService>,
    pub state: (ProtocolName, Duration),
    pub parallel: usize,
    pub requests: Arc<Requests>,
    pub blocks: Arc<crate::request::Downloader>,
    /// History's protocol.
    pub history: ProtocolName,
    /// The blocks one request asks for and the block protocol's timeout.
    pub fetch: (u32, Duration),
}

/// Warps the store to the target that `proving` proves.
///
/// A history start, given with the data path, receives the history below the target
/// (`history::receive`), whose cursor fetches the target block and gives it materialized over the
/// committed head; any other fetches the target block and receives its state. Either is imported
/// through `engines`, whose import restores the target's consensus mode and makes it the best block
/// SDK sync announces, and SDK sync is told the target is finalized; chain sync's peers join at it
/// (`Strategy`). History then ends (`history::complete`).
pub async fn warp(
    store: Arc<Store>,
    proving: Proving,
    engines: crate::service::consensus::Consensus,
    network: Network,
    history: (Start, std::path::PathBuf),
    status: tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<(), WarpError> {
    let (start, data) = &history;
    let least = crate::history::least(&store, data)?;
    let target = proofs(proving, least, &network, &status).await?;
    let (number, hash) = (target.number, target.hash());
    let (blocks_per_request, timeout) = network.fetch;
    let mut peers = crate::history::Peers {
        downloader: &network.blocks,
        events: network.sync.event_stream("warp-download"),
        connected: crate::fetch::Connected::new(),
        blocks_per_request,
        timeout,
        ahead: 2 * store.chain().blocks_per_file(),
        handlers: Handlers {
            report: &|peer, change| network.service.report_peer(peer, change),
            disconnect: &|peer| network.service.disconnect_peer(peer, network.announce.clone()),
        },
        status: &status,
    };
    let (from, received, block) = match *start {
        Start::History(received) => {
            let calls = engines.calls();
            let (from, received, block) =
                crate::history::receive(&store, &target, received, data, calls, &network, peers)
                    .await?;
            (Some(from), received, block)
        }
        // reason: a full start does not warp.
        Start::Full | Start::Warp => {
            let fetching = Warping::Proving(WarpSyncPhase::DownloadingTargetBlock);
            let _ = status.send_replace(Some(fetching));
            let block = cursor::fetch_block(&mut peers, number, &hash).await?;
            // reason: nothing reads its events from here on.
            drop(peers);
            let completed =
                receive(&store, target, &network, futures::stream::pending(), &status).await?;
            (None, Target::Received(Arc::new(completed)), block)
        }
    };
    let _ = status.send_replace(Some(Warping::Importing { number, hash }));
    let engines = engines.receiving(received.clone());
    let runtime = tokio::runtime::Handle::current();
    let header = block.header.clone();
    let state = Arc::clone(&store);
    let imported = crate::blocking::run(move || {
        let entries = imported(&state, &received, number)?;
        drop(received);
        let block = target_block(&hash, block, entries);
        let mut importing = engines.clone();
        Ok::<_, WarpError>(runtime.block_on(sc_consensus::import_single_block(
            &mut importing,
            BlockOrigin::NetworkInitialSync,
            block,
            &engines,
        )))
    })
    .await??;
    match imported {
        Ok(BlockImportStatus::ImportedUnknown(..) | BlockImportStatus::ImportedKnown(..)) => {}
        Err(source) => return Err(WarpError::Import { number, hash, source: Box::new(source) }),
    }
    network.sync.on_block_finalized(hash, header);
    if let Some(from) = from {
        crate::history::complete(&store, data, from, number, &*network.service, &network.history)?;
    }
    let _ = status.send_replace(None);
    Ok(())
}

/// Keys and values of a state.
type Entries = Vec<(Vec<u8>, Vec<u8>)>;

/// Builds the incoming warp target block with the `entries` of its state that its import reads, as
/// SDK state sync imports its target (`strategy/state.rs:222-233`).
fn target_block(hash: &H256, target: Fetched, entries: Entries) -> IncomingBlock<Block> {
    let Fetched { header, body, justification } = target;
    IncomingBlock {
        hash: *hash,
        header: Some(header),
        body: Some(body),
        indexed_body: None,
        justifications: justification
            .map(|proof| Justifications::from((sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof))),
        origin: None,
        allow_missing_state: true,
        import_existing: true,
        skip_execution: true,
        state: Some(ImportedState {
            block: *hash,
            state: sp_state_machine::KeyValueStates(vec![sp_state_machine::KeyValueStorageLevel {
                state_root: Vec::new(),
                parent_storage_keys: Vec::new(),
                key_values: entries,
            }]),
        }),
    }
}

/// The entries that the import of the warp target reads, from the received state or the
/// materialized target's over the committed head: the runtime's code and a scheduled authority
/// change, with which GRANDPA starts from no state (`import.rs:698-715`).
fn imported(store: &Store, target: &Target, number: u32) -> Result<Entries, WarpError> {
    let code = Vec::from(sp_storage::well_known_keys::CODE);
    let runtime = stored(store, target, &code)?.ok_or(WarpError::MissingCode { number })?;
    let change =
        [sp_core::hashing::twox_128(b"Grandpa"), sp_core::hashing::twox_128(b"PendingChange")]
            .concat();
    let scheduled = stored(store, target, &change)?.map(|value| (change, value));
    Ok(core::iter::once((code, runtime)).chain(scheduled).collect())
}

fn stored(store: &Store, target: &Target, key: &[u8]) -> Result<Option<Vec<u8>>, WarpError> {
    match target {
        Target::Received(completed) => {
            sp_state_machine::Backend::storage(&**completed, key).map_err(WarpError::ReadState)
        }
        Target::Committed { block, body: _ } => {
            Ok(block.storage(&store.state().map_err(Box::new)?, key).map_err(Box::new)?)
        }
    }
}

/// The start of the warp's proof requests and the trusted set their proof is verified from, the
/// verifier, the warp protocol and the number of sync peers the first request waits for.
pub struct Proving {
    pub provider: Arc<dyn WarpSyncProvider<Block>>,
    pub begin: H256,
    pub set_id: SetId,
    pub authorities: AuthorityList,
    pub protocol: ProtocolName,
    pub required: usize,
}

/// A warp proof request's answer, or its cancellation by the network.
type ProofAnswer = Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled>;

/// The warp proof `peer` answered, as `proving` verifies it; `None` where the proof does not verify,
/// with which the peer has `left` the warp.
fn verify_proof(
    proving: &Proving,
    left: &mut BTreeSet<PeerId>,
    peer: &PeerId,
    bytes: Vec<u8>,
) -> Result<Option<VerificationResult<Block>>, WarpError> {
    let authorities = proving.authorities.clone();
    match proving.provider.verify(&EncodedProof(bytes), proving.set_id, authorities) {
        Ok(verified) => return Ok(Some(verified)),
        Err(error) => match error.downcast::<shukuzo_store::StoreError>() {
            Ok(local) if local.kind() != shukuzo_store::ErrorKind::Source => {
                return Err(WarpError::Store(local));
            }
            Ok(local) => refused(left, peer, &*local),
            Err(error) => refused(left, peer, &*error),
        },
    }
    Ok(None)
}

/// Names `peer`, which has `left` the warp for `reason`: its answer proves nothing.
fn refused(
    left: &mut BTreeSet<PeerId>,
    peer: &PeerId,
    reason: &(dyn core::error::Error + 'static),
) {
    crate::cli::logging::event::Warp::Refused { peer: &format!("{peer}"), reason }.emit();
    let _ = left.insert(*peer);
}

/// Asks every sync peer at once for a warp proof from `proving`'s start and verifies the answer that
/// ends highest, or the next highest where one does not verify; SDK warp sync takes the first
/// answer (`warp.rs:323-336`). A partial proof moves the start to its last block, as in SDK warp
/// sync. A complete one that ends at block `least` or above proves the target, for no peer showed a
/// later one; its last block is no start for the others, since a peer that holds the declared start
/// and the set changes may not hold that block.
///
/// A peer that refuses, lacks the protocol or answers a proof that does not verify leaves this warp
/// and nothing else: it keeps its reputation and its connection, so it still serves the target
/// block and state, which their own proofs check. It is not asked again in this warp: an honest one
/// answers from the blocks it holds, which a new request does not change. A peer whose request
/// failed in transport is reported and disconnected as SDK sync does. While it stays listed it is
/// asked again after `AGAIN`, as is one that has not finalized `least`. Where no listed peer is due,
/// the warp says so once and waits.
async fn proofs(
    mut proving: Proving,
    least: u32,
    network: &Network,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<Header, WarpError> {
    let mut listed = Vec::new();
    let mut left = BTreeSet::new();
    let mut asked = BTreeMap::<PeerId, tokio::time::Instant>::new();
    let mut started = false;
    // The lowest block a proof from the start may begin with.
    let mut from = 0;
    let mut pending = futures::stream::FuturesUnordered::new();
    // The proofs of this round, each under the number after its last block and its peer.
    let mut answers = BTreeMap::<(u32, PeerId), Vec<u8>>::new();
    let mut events = network.sync.event_stream("warp-proofs").fuse();
    let mut clock = tokio::time::interval(PEERS);
    // Bound: each pass handles one proof answer, peer event or peer-list refresh, stopping on
    // verified completion, failure or cancellation.
    loop {
        let idle = started && pending.is_empty();
        for peer in listed.iter().filter(|peer| idle && !left.contains(*peer)) {
            if asked.get(peer).is_none_or(|at| at.elapsed() >= AGAIN) {
                let _ = asked.insert(*peer, tokio::time::Instant::now());
                pending.push(ask_proof(&network.handle, peer, &proving));
            }
        }
        let _ = status.send_replace(Some(match (started, pending.is_empty()) {
            (false, _) => {
                Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: proving.required })
            }
            (true, false) => Warping::Proving(WarpSyncPhase::DownloadingWarpProofs),
            (true, true) => Warping::Unproven,
        }));
        tokio::select! {
            Some((peer, answer)) = pending.next() => {
                match answer {
                    Ok(Ok((bytes, _))) => match finality::well_formed_warp(&bytes, from) {
                        Ok((next, finished)) if !finished || next > least => {
                            let _ = answers.insert((next, peer), bytes);
                        }
                        Ok(_) => {}
                        Err(error) => refused(&mut left, &peer, &error),
                    },
                    // reason: the network backend answers a request to a peer without the
                    // protocol as refused (`litep2p/shim/request_response/mod.rs:431-471`).
                    Ok(Err(failure @ RequestFailure::Refused)) => {
                        refused(&mut left, &peer, &failure);
                    }
                    Ok(Err(failure)) => punish(network, &peer, &failure),
                    Err(oneshot::Canceled) => {
                        network.handle.disconnect_peer(peer, network.announce.clone());
                    }
                }
                while pending.is_empty() && let Some(((next, highest), bytes)) = answers.pop_last() {
                    match verify_proof(&proving, &mut left, &highest, bytes)? {
                        Some(VerificationResult::Complete(_, _, header)) => return Ok(header),
                        Some(VerificationResult::Partial(set_id, authorities, last)) => {
                            proving = Proving { begin: last, set_id, authorities, ..proving };
                            from = next;
                            asked.clear();
                            answers.clear();
                        }
                        None => {}
                    }
                }
            }
            event = events.next(), if !events.is_terminated() => {
                if matches!(event, Some(SyncEvent::PeerConnected(_))) {
                    listed = listed_peers(network).await?;
                    // reason: the SDK's waiting phase ends once and for all (`warp.rs:313-327`).
                    started |= listed.len() >= proving.required;
                }
            }
            _ = clock.tick() => {
                listed = listed_peers(network).await?;
                // reason: the SDK's waiting phase ends once and for all (`warp.rs:313-327`).
                started |= listed.len() >= proving.required;
            }
        }
    }
}

/// Asks `peer` for a warp proof from `proving`'s start, once the returned future is polled.
fn ask_proof(
    handle: &NetworkServiceHandle,
    peer: &PeerId,
    proving: &Proving,
) -> futures::future::BoxFuture<'static, (PeerId, ProofAnswer)> {
    let (handle, peer, protocol) = (handle.clone(), *peer, proving.protocol.clone());
    let payload = WarpProofRequest::<Block> { begin: proving.begin }.encode();
    Box::pin(async move {
        let (sender, receiver) = oneshot::channel();
        handle.start_request(peer, protocol, payload, sender, IfDisconnected::ImmediateError);
        (peer, receiver.await)
    })
}

async fn listed_peers(network: &Network) -> Result<Vec<PeerId>, WarpError> {
    let Ok(infos) = network.sync.peers_info().await else { return Err(WarpError::Stopped) };
    Ok(infos.into_iter().map(|(peer, _)| peer).collect())
}

fn punish(network: &Network, peer: &PeerId, failure: &RequestFailure) {
    crate::request::punish(
        |peer, change| network.handle.report_peer(peer, change),
        |peer| network.handle.disconnect_peer(peer, network.announce.clone()),
        peer,
        &crate::request::failed(failure),
    );
}

/// Whether `encoded`, a block's extrinsics each in its SCALE encoding, is the body whose root, in
/// either trie layout, `header` names.
pub(crate) fn commits(header: &Header, encoded: &[Vec<u8>]) -> bool {
    LayoutV0::<BlakeTwo256>::ordered_trie_root(encoded) == header.extrinsics_root
        || LayoutV1::<BlakeTwo256>::ordered_trie_root(encoded) == header.extrinsics_root
}

/// Receives the state of `target` from sync's peers and the peers `found` last gave, waiting with
/// the same target and verified nodes while none serves it.
pub(crate) async fn receive<F: Stream<Item = BTreeSet<PeerId>>>(
    store: &Arc<Store>,
    target: Header,
    network: &Network,
    found: F,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<Completed, WarpError> {
    let (number, hash) = (target.number, target.hash());
    let captured = Arc::clone(store);
    let pool = crate::blocking::run(move || {
        Pool::try_new(&captured, target, crate::execution::state::RECEPTION_CACHE_BYTES)
    })
    .await?
    .map_err(Box::new)?;
    let mut reception = Reception::new(pool);
    let shown = reception.progress();
    let known = Mutex::new(crate::fetch::Connected::new());
    let (wake, mut woken) = tokio::sync::watch::channel(false);
    let receiving = async {
        let peers = Peers {
            network: &network.service,
            protocol: network.state.clone(),
            known: &known,
            parallel: network.parallel,
        };
        // Bound: each pass runs state reception until complete, failed or `woken` closes.
        loop {
            let _ = status.send_replace(Some(Warping::Receiving {
                number,
                hash,
                bytes: *shown.borrow(),
            }));
            if reception.run(&network.requests, &peers, &mut woken).await? {
                return Ok::<_, WarpError>(());
            }
            let _ = status.send_replace(Some(Warping::Waiting { number, hash }));
            let Ok(()) = woken.changed().await else { return Err(WarpError::Stopped) };
        }
    };
    tokio::select! {
        received = receiving => received?,
        stopped = follow(network, number, found, &known, &wake, &shown, status) => match stopped? {},
    }
    drop(shown);
    Ok(crate::blocking::run(move || reception.complete()).await?.map_err(Box::new)?)
}

/// Keeps `known` to sync's peers whose best block reaches the target `number` and the peers `found`
/// last gave, waking the reception through `wake` when they change, and shows the `shown` progress
/// on `status` while it receives.
async fn follow<F: Stream<Item = BTreeSet<PeerId>>>(
    network: &Network,
    number: u32,
    found: F,
    known: &Mutex<crate::fetch::Connected>,
    wake: &tokio::sync::watch::Sender<bool>,
    shown: &tokio::sync::watch::Receiver<u64>,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<Infallible, WarpError> {
    let mut events = network.sync.event_stream("warp-follow").fuse();
    let mut clock = tokio::time::interval(PEERS);
    let mut found = core::pin::pin!(found.fuse());
    let mut providers = BTreeSet::new();
    // Bound: each pass refreshes serving peers on one sync event, tick or lookup's result, stopping
    // when refresh fails or the caller's `select!` drops this future.
    loop {
        tokio::select! {
            event = events.next(), if !events.is_terminated() => {
                if matches!(
                    event,
                    Some(SyncEvent::PeerConnected(_) | SyncEvent::PeerDisconnected(_))
                ) {
                    refresh_serving(network, number, &providers, known, wake).await?;
                }
            }
            Some(named) = found.next() => {
                providers = named;
                refresh_serving(network, number, &providers, known, wake).await?;
            }
            _ = clock.tick() => {
                refresh_serving(network, number, &providers, known, wake).await?;
                let _ = status.send_if_modified(|current| match current {
                    Some(Warping::Receiving { bytes, number: _, hash: _ }) => {
                        let now = *shown.borrow();
                        let moved = *bytes != now;
                        *bytes = now;
                        moved
                    }
                    Some(
                        Warping::Proving(_)
                        | Warping::Unproven
                        | Warping::Waiting { number: _, hash: _ }
                        | Warping::Importing { number: _, hash: _ }
                        | Warping::Headers { to: _, next: _ }
                        | Warping::History(_),
                    )
                    | None => false,
                });
            }
        }
    }
}

async fn refresh_serving(
    network: &Network,
    number: u32,
    providers: &BTreeSet<PeerId>,
    known: &Mutex<crate::fetch::Connected>,
    wake: &tokio::sync::watch::Sender<bool>,
) -> Result<(), WarpError> {
    let Ok(peers) = network.sync.peers_info().await else { return Err(WarpError::Stopped) };
    let serving: BTreeSet<PeerId> = peers
        .iter()
        .filter(|(_, info)| info.best_number >= number)
        .map(|(peer, _)| *peer)
        .chain(providers.iter().copied())
        .collect();
    let changed = {
        let mut known = known.lock();
        let before = known.len();
        known.retain(|peer, _| serving.contains(peer));
        let removed = known.len() != before;
        let kept = known.len();
        for peer in serving {
            let _ = known.entry(peer).or_insert(crate::request::Peer::Unasked);
        }
        removed || known.len() != kept
    };
    if changed {
        let _ = wake.send_replace(true);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
