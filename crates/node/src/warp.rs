//! Startup warp sync.
//!
//! The warp asks for finality proofs from the declared checkpoint's parent and
//! verifies them, public SDK `WarpSync` downloads the proven target block, the target's state
//! arrives as verified `/state/2` proofs written to disk as each response arrives, and the SDK's
//! `import_single_block` imports it through the node's verifier and block import. SDK chain
//! sync knows no peer until then, so it requests nothing while the warp runs: its peers join at
//! the target, as SDK sync starts chain sync once its own warp completes.

pub(crate) mod syncing;

use core::convert::Infallible;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::StreamExt as _;
use futures::channel::oneshot;
use futures::stream::FusedStream as _;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sc_consensus::{BlockImportError, BlockImportStatus, ImportedState, IncomingBlock};
use sc_network::request_responses::{OutboundFailure, RequestFailure};
use sc_network::service::traits::NetworkService;
use sc_network::{IfDisconnected, PeerId, ProtocolName};
use sc_network_common::sync::message::{BlockAnnounce, BlockData, BlockRequest};
use sc_network_sync::block_relay_protocol::BlockResponseError;
use sc_network_sync::service::network::NetworkServiceHandle;
use sc_network_sync::strategy::warp::{
    EncodedProof, VerificationResult, WarpProofRequest, WarpSync, WarpSyncPhase, WarpSyncProvider,
    WarpSyncResult,
};
use sc_network_sync::strategy::{StrategyKey, SyncingAction, SyncingStrategy};
use sc_network_sync::types::{BadPeer, SyncState, SyncStatus};
use sc_network_sync::{SyncEvent, SyncEventStream as _, SyncingService};
use shukuzo_core::block::{Block, Header};
use shukuzo_store::Store;
use shukuzo_store::execution::{Completed, Pool, Requests};
use shukuzo_store::prepare::Target;
use sp_consensus::BlockOrigin;
use sp_consensus_grandpa::{AuthorityList, SetId};
use sp_core::H256;
use sp_runtime::SaturatedConversion as _;
use sp_runtime::traits::BlakeTwo256;
use sp_trie::{LayoutV0, LayoutV1, TrieConfiguration as _};

use crate::execution::state::{Peers, Progress, Ran, Reception};
use crate::history::Start;

/// How often the warp reads the sync service's peers and their best blocks.
const PEERS: Duration = Duration::from_secs(1);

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
    /// The received state refused to read the target's `:code`; its message is attached, the
    /// only form the state's backend gives it in.
    ReadCode(String),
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
    /// The SDK's warp sync finished without a target.
    Untargeted,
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
            Self::ReadCode(message) => write!(f, "state read failed: {message}"),
            Self::Records { number } => {
                write!(f, "the hash files do not record block #{number} as its child names it")
            }
            Self::Refused(refusal) => core::fmt::Display::fmt(refusal, f),
            Self::Stopped => f.write_str("the sync service stopped during warp sync"),
            Self::Store(source) => core::fmt::Display::fmt(source, f),
            Self::Task(_) => f.write_str("warp task failed"),
            Self::Unrecorded { number } => write!(f, "no hash file records block #{number}"),
            Self::Untargeted => f.write_str("SDK warp sync finished without a target"),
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
            | Self::ReadCode(_)
            | Self::Records { number: _ }
            | Self::Refused(_)
            | Self::Stopped
            | Self::Unrecorded { number: _ }
            | Self::Untargeted => None,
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
    /// SDK warp sync proving the target and downloading its block.
    Proving(WarpSyncPhase<Block>),
    /// No listed peer remains to ask: each has left this warp without a proof that verifies from
    /// the declared checkpoint, or failed in transport and waits for the next read of the sync
    /// peers. The warp asks the next peer the sync peers list.
    Unproven,
    /// Receiving the target's state.
    Receiving { number: u32, hash: H256, progress: Progress },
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
    #[expect(
        clippy::disallowed_types,
        reason = "one SDK strategy task updates this comparison flag through the trait's shared receiver"
    )]
    major: core::cell::Cell<bool>,
    transitions: Arc<syncing::Syncing>,
    sdk: Box<dyn SyncingStrategy<Block>>,
    store: Arc<Store>,
    blocks: Arc<crate::request::Downloader>,
    budgeted: BTreeSet<PeerId>,
    peers: BTreeMap<PeerId, (H256, u32)>,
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
        let activity = if major { syncing::Activity::Major } else { syncing::Activity::Idle };
        #[expect(
            clippy::disallowed_types,
            reason = "the comparison flag is used by one SDK strategy task"
        )]
        let major = core::cell::Cell::new(major);
        Self {
            major,
            transitions: Arc::new(syncing::Syncing::new(activity)),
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
    pub(crate) fn sync_transitions(&self) -> Arc<syncing::Syncing> {
        Arc::clone(&self.transitions)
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
        let _ = self.peers.insert(peer_id, (best_hash, best_number));
        self.announcement(&peer_id, best_number);
        if !self.warping {
            self.sdk.add_peer(peer_id, best_hash, best_number);
        }
    }

    fn remove_peer(&mut self, peer_id: &PeerId) {
        let _ = self.budgeted.remove(peer_id);
        let _ = self.blocks.denied(peer_id);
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
        if !self.warping && self.blocks.denied(&peer_id) {
            // The announcement may arrive before actions consumes the completed cancellation.
            self.sdk.remove_peer(&peer_id);
            let _ = self.budgeted.insert(peer_id);
        }
        let best =
            if is_best { Some((announce.header.hash(), announce.header.number)) } else { None };
        if let Some(best) = best
            && let Some(known) = self.peers.get_mut(&peer_id)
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
        if !self.major.get() {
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
        response: Box<dyn core::any::Any + Send>,
    ) {
        let failed = response
            .downcast_ref::<(
                BlockRequest<Block>,
                Result<Vec<BlockData<Block>>, BlockResponseError>,
            )>()
            .is_some_and(|(_, blocks)| blocks.is_err());
        self.sdk.on_generic_response(peer_id, key, protocol_name, response);
        if failed
            && !self.warping
            && let Some(&(hash, number)) = self.peers.get(peer_id)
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
            for (peer, (best_hash, best_number)) in &self.peers {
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
                if let Some(&(hash, number)) = self.peers.get(&peer) {
                    self.sdk.add_peer(peer, hash, number);
                }
            }
        }
    }

    fn is_major_syncing(&self) -> bool {
        let major = self.warping || self.sdk.is_major_syncing();
        if self.major.replace(major) != major {
            let activity = if major { syncing::Activity::Major } else { syncing::Activity::Idle };
            self.transitions.publish(activity);
        }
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
/// committed head; any other has SDK warp sync, `sdk` given the target, download the target block
/// and receives the target's state. SDK warp sync refuses a store holding state, as a history
/// start's does. Either is imported through `engines`, whose import restores the target's
/// consensus mode and makes it the best block SDK sync announces, and SDK sync is told the target
/// is finalized; chain sync's peers join at it (`Strategy`). History then ends
/// (`history::complete`).
pub async fn warp<F: FnOnce(Header) -> WarpSync<Block, crate::service::Client>>(
    store: Arc<Store>,
    proving: Proving,
    sdk: F,
    engines: crate::service::consensus::Consensus,
    network: Network,
    history: (Start, std::path::PathBuf),
    status: tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<(), WarpError> {
    let (start, data) = &history;
    let (from, received, warped) = match start {
        Start::Archive | Start::Window(_) => {
            let top = proofs(proving, &network, &status).await?;
            let calls = engines.calls();
            let (from, received, warped) =
                crate::history::receive(&store, &top, &history, calls, &network, &status).await?;
            (Some(from), received, warped)
        }
        // reason: a full start does not warp.
        Start::Full | Start::Warp => {
            let warped = prove(proving, sdk, &network, &status).await?;
            let top = warped.target_header.clone();
            let completed = receive(&store, top, &network, &status).await?;
            (None, Target::Received(Arc::new(completed)), warped)
        }
    };
    let WarpSyncResult { target_header: target, target_body: body, target_justifications } = warped;
    let (number, hash) = (target.number, target.hash());
    let _ = status.send_replace(Some(Warping::Importing { number, hash }));
    let engines = engines.receiving(received.clone());
    let runtime = tokio::runtime::Handle::current();
    let header = target.clone();
    let state = Arc::clone(&store);
    let imported = crate::blocking::run(move || {
        let Some(code) = code(&state, &received)? else {
            return Err(WarpError::MissingCode { number });
        };
        drop(received);
        let block = IncomingBlock {
            hash,
            header: Some(target),
            body,
            indexed_body: None,
            justifications: target_justifications,
            origin: None,
            // reason: as SDK state sync imports its target (`strategy/state.rs:222-233`).
            allow_missing_state: true,
            import_existing: true,
            skip_execution: true,
            state: Some(ImportedState {
                block: hash,
                state: sp_state_machine::KeyValueStates(vec![
                    sp_state_machine::KeyValueStorageLevel {
                        state_root: Vec::new(),
                        parent_storage_keys: Vec::new(),
                        key_values: vec![(Vec::from(sp_storage::well_known_keys::CODE), code)],
                    },
                ]),
            }),
        };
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

/// The `:code` of the warp target's state: the received state's, or the materialized target's
/// over the committed head.
fn code(store: &Store, target: &Target) -> Result<Option<Vec<u8>>, WarpError> {
    match target {
        Target::Received(completed) => {
            sp_state_machine::Backend::storage(&**completed, sp_storage::well_known_keys::CODE)
                .map_err(WarpError::ReadCode)
        }
        Target::Committed { block, body: _ } => {
            Ok(block.code(&store.state().map_err(Box::new)?).map_err(Box::new)?)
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
pub(crate) type ProofAnswer =
    Result<Result<(Vec<u8>, ProtocolName), RequestFailure>, oneshot::Canceled>;

/// The warp proof `peer` answered, as `provider` verifies it from set `set_id` of
/// `authorities`; `None` where the proof does not verify, which names the peer and the cause.
fn verify_proof(
    provider: &dyn WarpSyncProvider<Block>,
    peer: &PeerId,
    bytes: Vec<u8>,
    set_id: SetId,
    authorities: AuthorityList,
) -> Result<Option<VerificationResult<Block>>, WarpError> {
    match provider.verify(&EncodedProof(bytes), set_id, authorities) {
        Ok(verified) => Ok(Some(verified)),
        Err(error) => match error.downcast::<shukuzo_store::StoreError>() {
            Ok(local) if local.kind() != shukuzo_store::ErrorKind::Source => {
                Err(WarpError::Store(local))
            }
            Ok(local) => Ok(refused(peer, &*local)),
            Err(error) => Ok(refused(peer, &*error)),
        },
    }
}

/// Names `peer` leaving the warp for `reason`: its answer proves nothing.
fn refused(
    peer: &PeerId,
    reason: &(dyn core::error::Error + 'static),
) -> Option<VerificationResult<Block>> {
    crate::cli::logging::event::Warp::Refused { peer: &format!("{peer}"), reason }.emit();
    None
}

/// Proves a warp target, then drives SDK warp sync with it, `target`, until it has downloaded the
/// target block.
async fn prove<
    C: sp_blockchain::HeaderBackend<Block> + 'static,
    F: FnOnce(Header) -> WarpSync<Block, C>,
>(
    proving: Proving,
    target: F,
    network: &Network,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<WarpSyncResult<Block>, WarpError> {
    let header = proofs(proving, network, status).await?;
    download(&header, &mut target(header.clone()), network, status).await
}

/// Asks the sync peers, one at a time, for a warp proof from `proving`'s start, and continues a
/// partial proof from its last verified fragment, as SDK warp sync does, until a proof completes;
/// SDK warp sync always asks from genesis (`warp.rs:323-336`). A peer that refuses, lacks the
/// protocol or answers a proof that does not verify leaves this warp and nothing else: it keeps
/// its reputation and its connection, so it still serves the target block and state, which their
/// own proofs check. A peer whose request failed in transport is reported and disconnected as
/// SDK sync does, and is asked again only once the next read of the sync peers lists it. The
/// least recently asked peer at or above the peers' median best block is asked next. A peer that
/// has left is not asked again in this warp, for the declared start or a continuation: an honest
/// one answers from the blocks it holds, which a new request does not change. Where no listed
/// peer remains to ask, the warp says so once and waits for the next peer the sync peers list,
/// the only peer that can still prove the target.
async fn proofs(
    proving: Proving,
    network: &Network,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<Header, WarpError> {
    let Proving { provider, mut begin, mut set_id, mut authorities, protocol, required } = proving;
    let mut listed = Vec::<(PeerId, u32)>::new();
    let mut left = BTreeSet::new();
    let mut asked = BTreeMap::<PeerId, u64>::new();
    let mut asks = 0;
    let mut started = false;
    let mut pending = None::<futures::future::BoxFuture<'static, (PeerId, ProofAnswer)>>;
    let mut events = network.sync.event_stream("warp-proofs").fuse();
    let mut clock = tokio::time::interval(PEERS);
    // Bound: each pass handles one proof answer, peer event or peer-list refresh, stopping on
    // verified completion, failure or cancellation.
    loop {
        if started
            && pending.is_none()
            && let Some(peer) = next_peer(&listed, &left, &asked)
        {
            asks += 1;
            let _ = asked.insert(peer, asks);
            pending = Some(ask_proof(&network.handle, &peer, protocol.clone(), &begin));
        }
        let _ = status.send_replace(Some(match (started, &pending) {
            (false, _) => {
                Warping::Proving(WarpSyncPhase::AwaitingPeers { required_peers: required })
            }
            (true, Some(_)) => Warping::Proving(WarpSyncPhase::DownloadingWarpProofs),
            (true, None) => Warping::Unproven,
        }));
        tokio::select! {
            Some((peer, answer)) = futures::future::OptionFuture::from(pending.as_mut()) => {
                pending = None;
                let verified = match answer {
                    Ok(Ok((bytes, _))) => {
                        verify_proof(&*provider, &peer, bytes, set_id, authorities.clone())?
                    }
                    // reason: the network backend answers a request to a peer without the
                    // protocol as refused (`litep2p/shim/request_response/mod.rs:431-471`).
                    Ok(Err(failure @ RequestFailure::Refused)) => refused(&peer, &failure),
                    Ok(Err(failure)) => {
                        listed.retain(|(listed, _)| *listed != peer);
                        punish(network, &peer, &failure);
                        continue;
                    }
                    Err(oneshot::Canceled) => {
                        listed.retain(|(listed, _)| *listed != peer);
                        network.handle.disconnect_peer(peer, network.announce.clone());
                        continue;
                    }
                };
                match verified {
                    Some(VerificationResult::Partial(next, voters, last)) => {
                        (set_id, authorities, begin) = (next, voters, last);
                    }
                    Some(VerificationResult::Complete(_, _, header)) => return Ok(header),
                    None => {
                        let _ = left.insert(peer);
                    }
                }
            }
            event = events.next(), if !events.is_terminated() => {
                if matches!(event, Some(SyncEvent::PeerConnected(_))) {
                    listed = listed_peers(network).await?;
                    // reason: the SDK's waiting phase ends once and for all (`warp.rs:313-327`).
                    started |= listed.len() >= required;
                }
            }
            _ = clock.tick() => {
                listed = listed_peers(network).await?;
                // reason: the SDK's waiting phase ends once and for all (`warp.rs:313-327`).
                started |= listed.len() >= required;
            }
        }
    }
}

/// Asks `peer` for a warp proof from `begin` on `protocol`, once the returned future is polled.
pub(crate) fn ask_proof(
    handle: &NetworkServiceHandle,
    peer: &PeerId,
    protocol: ProtocolName,
    begin: &H256,
) -> futures::future::BoxFuture<'static, (PeerId, ProofAnswer)> {
    let (handle, peer) = (handle.clone(), *peer);
    let payload = WarpProofRequest::<Block> { begin: *begin }.encode();
    Box::pin(async move {
        let (sender, receiver) = oneshot::channel();
        handle.start_request(peer, protocol, payload, sender, IfDisconnected::ImmediateError);
        (peer, receiver.await)
    })
}

/// The peer that is asked next: the least recently asked of those at or above the median best.
fn next_peer(
    listed: &[(PeerId, u32)],
    left: &BTreeSet<PeerId>,
    asked: &BTreeMap<PeerId, u64>,
) -> Option<PeerId> {
    let candidates: Vec<&(PeerId, u32)> =
        listed.iter().filter(|(peer, _)| !left.contains(peer)).collect();
    let mut bests: Vec<u32> = candidates.iter().map(|(_, best)| *best).collect();
    bests.sort_unstable();
    let median = bests.get(bests.len() / 2)?;
    let (peer, _) = candidates
        .iter()
        .filter(|(_, best)| best >= median)
        .min_by_key(|(peer, _)| (asked.get(peer), *peer))
        .expect("the median is a candidate's");
    Some(*peer)
}

async fn listed_peers(network: &Network) -> Result<Vec<(PeerId, u32)>, WarpError> {
    let Ok(infos) = network.sync.peers_info().await else { return Err(WarpError::Stopped) };
    Ok(infos.into_iter().map(|(peer, info)| (peer, info.best_number)).collect())
}

fn punish(network: &Network, peer: &PeerId, failure: &RequestFailure) {
    let (change, disconnecting) = crate::request::failed(failure);
    if let Some(change) = change {
        network.handle.report_peer(*peer, change);
    }
    if disconnecting {
        network.handle.disconnect_peer(*peer, network.announce.clone());
    }
}

/// Drives SDK warp sync, given the proven target, until it has downloaded the target block,
/// checking each body against the proven root before the SDK retains it, sending its requests
/// and settling their responses and failures as SDK sync's engine does
/// (`engine.rs:579-652,988-1047`). A peer that refused or whose response did not advance the
/// warp leaves it at once, so the next request goes to another peer; it rejoins only after it has
/// left the connected peers, and a peer without the block protocol never rejoins this warp. A
/// peer whose request failed in transport is asked again once the next read of the sync peers
/// lists it and SDK warp sync's back-off for a peer removed during a request has passed
/// (`strategy/warp.rs:288-297`, `strategy/disconnected_peers.rs:41`), as in SDK sync.
async fn download<C: sp_blockchain::HeaderBackend<Block> + 'static>(
    target: &Header,
    warp: &mut WarpSync<Block, C>,
    network: &Network,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<WarpSyncResult<Block>, WarpError> {
    // A fixed warp target has one pending SDK request; dropping the slot cancels its future.
    let mut pending = None::<Pending>;
    let mut known = BTreeSet::new();
    let mut excluded = Excluded::default();
    let mut events = network.sync.event_stream("warp-download").fuse();
    let mut clock = tokio::time::interval(PEERS);
    // Bound: each pass applies warp actions, one response, peer event or refresh, stopping on
    // `Finished`, failure or cancellation.
    loop {
        if let Some(result) = apply_actions(warp, network, &mut pending) {
            return result;
        }
        let _ = status.send_replace(Some(Warping::Proving(warp.progress().phase)));
        tokio::select! {
            Some(response) = futures::future::OptionFuture::from(
                pending.as_mut().map(|pending| &mut pending.request),
            ) => {
                let Pending { peer, key: _, request: _ } =
                    pending.take().expect("the pending request answered");
                match response {
                    Ok(Ok((response, protocol))) => {
                        let failed = &mut excluded.failed;
                        settle(response, protocol, &peer, target, warp, network, failed).await?;
                    }
                    Ok(Err(failure)) => refuse(warp, network, &peer, &failure, &mut excluded),
                    Err(oneshot::Canceled) => cancel(warp, network, &peer, &mut excluded),
                }
            }
            event = events.next(), if !events.is_terminated() => {
                if matches!(
                    event,
                    Some(SyncEvent::PeerConnected(_) | SyncEvent::PeerDisconnected(_))
                ) {
                    refresh(warp, network, &mut pending, &mut known, &mut excluded).await?;
                }
            }
            _ = clock.tick() => {
                refresh(warp, network, &mut pending, &mut known, &mut excluded).await?;
            }
        }
    }
}

/// A request that SDK warp sync started, with its peer and strategy.
struct Pending {
    peer: PeerId,
    key: StrategyKey,
    request: Answer,
}

#[expect(
    clippy::disallowed_types,
    reason = "the SDK's request future yields its response as `Box<dyn Any + Send>`"
)]
type Answer = futures::future::BoxFuture<
    'static,
    Result<
        Result<(Box<dyn core::any::Any + Send>, ProtocolName), RequestFailure>,
        oneshot::Canceled,
    >,
>;

/// The peers that SDK warp sync is not given.
#[derive(Default)]
struct Excluded {
    /// SDK sync bans a peer that lacks the protocol (`engine.rs:1004-1008`).
    unsupported: BTreeSet<PeerId>,
    failed: BTreeSet<PeerId>,
    budgeted: BTreeSet<PeerId>,
}

/// Carries out the actions of SDK warp sync; returns the result once it has finished.
fn apply_actions<C: sp_blockchain::HeaderBackend<Block> + 'static>(
    warp: &mut WarpSync<Block, C>,
    network: &Network,
    pending: &mut Option<Pending>,
) -> Option<Result<WarpSyncResult<Block>, WarpError>> {
    let actions: Vec<SyncingAction<Block>> = warp.actions(&network.handle).collect();
    for action in actions {
        match action {
            SyncingAction::StartRequest { peer_id, key, request, remove_obsolete: _ } => {
                *pending = Some(Pending { peer: peer_id, key, request });
            }
            SyncingAction::CancelRequest { peer_id, key } => {
                if pending
                    .as_ref()
                    .is_some_and(|current| current.peer == peer_id && current.key == key)
                {
                    drop(pending.take());
                }
            }
            SyncingAction::DropPeer(BadPeer(peer, change)) => {
                if pending.as_ref().is_some_and(|current| current.peer == peer) {
                    drop(pending.take());
                }
                network.handle.disconnect_peer(peer, network.announce.clone());
                network.handle.report_peer(peer, change);
            }
            SyncingAction::Finished => {
                return Some(warp.take_result().ok_or(WarpError::Untargeted));
            }
            // reason: warp sync imports nothing itself (`warp.rs:668-733`).
            SyncingAction::ImportBlocks { origin: _, blocks: _ }
            | SyncingAction::ImportJustifications {
                peer_id: _,
                hash: _,
                number: _,
                justifications: _,
            } => {
                unreachable!("warp sync imports no blocks")
            }
        }
    }
    None
}

/// Checks the target block's response against the proven root and hands it to SDK warp sync.
#[expect(
    clippy::disallowed_types,
    reason = "the SDK's request future yields its response as `Box<dyn Any + Send>`"
)]
async fn settle<C: sp_blockchain::HeaderBackend<Block> + 'static>(
    response: Box<dyn core::any::Any + Send>,
    protocol: ProtocolName,
    peer: &PeerId,
    target: &Header,
    warp: &mut WarpSync<Block, C>,
    network: &Network,
    failed: &mut BTreeSet<PeerId>,
) -> Result<(), WarpError> {
    let header = target.clone();
    let response = crate::blocking::run(move || {
        let (_, blocks) = response
            .downcast_ref::<(BlockRequest<Block>, Result<Vec<BlockData<Block>>, BlockResponseError>)>()
            .expect("SDK target block response");
        if let Ok(blocks) = blocks {
            verify_body(&header, blocks)?;
        }
        Ok::<_, sc_network::ReputationChange>(response)
    })
    .await?;
    let response = match response {
        Ok(response) => response,
        Err(change) => {
            warp.remove_peer(peer);
            let _ = failed.insert(*peer);
            network.handle.report_peer(*peer, change);
            network.handle.disconnect_peer(*peer, network.announce.clone());
            return Ok(());
        }
    };
    let before = warp.progress();
    warp.on_generic_response(peer, protocol, response);
    // reason: SDK warp sync marks the peer available before it checks the
    // response (`warp.rs:393-395,451-453`) and schedules the next request
    // before it hands over the drop (`warp.rs:672-733`); a response that
    // advanced nothing would otherwise send that request to the same peer.
    if warp.progress() == before {
        warp.remove_peer(peer);
        let _ = failed.insert(*peer);
    }
    Ok(())
}

fn refuse<C: sp_blockchain::HeaderBackend<Block> + 'static>(
    warp: &mut WarpSync<Block, C>,
    network: &Network,
    peer: &PeerId,
    failure: &RequestFailure,
    excluded: &mut Excluded,
) {
    warp.remove_peer(peer);
    match failure {
        RequestFailure::Network(OutboundFailure::UnsupportedProtocols) => {
            let _ = excluded.unsupported.insert(*peer);
        }
        RequestFailure::Refused => {
            let _ = excluded.failed.insert(*peer);
        }
        RequestFailure::NotConnected
        | RequestFailure::UnknownProtocol
        | RequestFailure::Obsolete
        | RequestFailure::Network(_) => {}
    }
    punish(network, peer, failure);
}

fn cancel<C: sp_blockchain::HeaderBackend<Block> + 'static>(
    warp: &mut WarpSync<Block, C>,
    network: &Network,
    peer: &PeerId,
    excluded: &mut Excluded,
) {
    warp.remove_peer(peer);
    if network.blocks.denied(peer) {
        let _ = excluded.budgeted.insert(*peer);
        return;
    }
    network.handle.disconnect_peer(*peer, network.announce.clone());
}

async fn refresh<C: sp_blockchain::HeaderBackend<Block> + 'static>(
    warp: &mut WarpSync<Block, C>,
    network: &Network,
    pending: &mut Option<Pending>,
    known: &mut BTreeSet<PeerId>,
    excluded: &mut Excluded,
) -> Result<(), WarpError> {
    let Ok(peers) = network.sync.peers_info().await else { return Err(WarpError::Stopped) };
    let connected: BTreeSet<PeerId> = peers.iter().map(|(peer, _)| *peer).collect();
    // reason: SDK sync drops a removed peer's pending requests with it (`engine.rs:817-818`).
    if pending.as_ref().is_some_and(|current| !connected.contains(&current.peer)) {
        drop(pending.take());
    }
    for gone in known.difference(&connected) {
        warp.remove_peer(gone);
    }
    excluded.failed.retain(|peer| connected.contains(peer));
    excluded.budgeted.retain(|peer| connected.contains(peer));
    // A peer without a request is added again, which refreshes its best block.
    for (peer, info) in peers {
        let barred = excluded.failed.contains(&peer)
            || excluded.budgeted.contains(&peer)
            || excluded.unsupported.contains(&peer);
        if !barred && pending.as_ref().is_none_or(|pending| pending.peer != peer) {
            warp.add_peer(peer, info.best_hash, info.best_number);
        }
    }
    *known = connected;
    Ok(())
}

fn verify_body(
    target: &Header,
    blocks: &[BlockData<Block>],
) -> Result<(), sc_network::ReputationChange> {
    for body in blocks.iter().filter_map(|block| block.body.as_ref()) {
        let encoded: Vec<Vec<u8>> = body.iter().map(parity_scale_codec::Encode::encode).collect();
        if !commits(target, &encoded) {
            return Err(crate::request::rep::VERIFICATION_FAIL);
        }
    }
    Ok(())
}

/// Whether `encoded`, a block's extrinsics each in its SCALE encoding, is the body whose root, in
/// either trie layout, `header` names.
pub(crate) fn commits(header: &Header, encoded: &[Vec<u8>]) -> bool {
    LayoutV0::<BlakeTwo256>::ordered_trie_root(encoded) == header.extrinsics_root
        || LayoutV1::<BlakeTwo256>::ordered_trie_root(encoded) == header.extrinsics_root
}

/// Receives the state of `target`, waiting with the same target and verified nodes while no
/// connected peer serves it.
pub(crate) async fn receive(
    store: &Arc<Store>,
    target: Header,
    network: &Network,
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
    let connected = Mutex::new(BTreeMap::<PeerId, Option<Duration>>::new());
    let mut served = BTreeSet::new();
    let (wake, mut woken) = tokio::sync::watch::channel(false);
    let receiving = async {
        let mut peers = Peers {
            network: &network.service,
            protocol: network.state.clone(),
            connected: &connected,
            served: &mut served,
            parallel: network.parallel,
        };
        // Bound: each pass runs state reception until complete, failed or `woken` closes.
        loop {
            let _ = status.send_replace(Some(Warping::Receiving {
                number,
                hash,
                progress: *shown.borrow(),
            }));
            if reception.run(&network.requests, &mut peers, &mut woken).await? == Ran::Complete {
                return Ok::<_, WarpError>(());
            }
            let _ = status.send_replace(Some(Warping::Waiting { number, hash }));
            let Ok(()) = woken.changed().await else { return Err(WarpError::Stopped) };
        }
    };
    tokio::select! {
        received = receiving => received?,
        stopped = follow(network, number, &connected, &wake, &shown, status) => match stopped? {},
    }
    drop(shown);
    Ok(crate::blocking::run(move || reception.complete()).await?.map_err(Box::new)?)
}

/// Keeps `connected` to the peers whose best block reaches the target `number`, waking the
/// reception through `wake` when they change, and shows the `shown` progress on `status` while
/// it receives.
async fn follow(
    network: &Network,
    number: u32,
    connected: &Mutex<BTreeMap<PeerId, Option<Duration>>>,
    wake: &tokio::sync::watch::Sender<bool>,
    shown: &tokio::sync::watch::Receiver<Progress>,
    status: &tokio::sync::watch::Sender<Option<Warping>>,
) -> Result<Infallible, WarpError> {
    let mut events = network.sync.event_stream("warp-follow").fuse();
    let mut clock = tokio::time::interval(PEERS);
    // Bound: each pass refreshes serving peers on one sync event or tick, stopping when refresh
    // fails or the caller's `select!` drops this future.
    loop {
        tokio::select! {
            event = events.next(), if !events.is_terminated() => {
                if matches!(
                    event,
                    Some(SyncEvent::PeerConnected(_) | SyncEvent::PeerDisconnected(_))
                ) {
                    refresh_serving(network, number, connected, wake).await?;
                }
            }
            _ = clock.tick() => {
                refresh_serving(network, number, connected, wake).await?;
                let _ = status.send_if_modified(|current| match current {
                    Some(Warping::Receiving { progress, number: _, hash: _ }) => {
                        let now = *shown.borrow();
                        let moved = *progress != now;
                        *progress = now;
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
    connected: &Mutex<BTreeMap<PeerId, Option<Duration>>>,
    wake: &tokio::sync::watch::Sender<bool>,
) -> Result<(), WarpError> {
    let Ok(peers) = network.sync.peers_info().await else { return Err(WarpError::Stopped) };
    let serving: BTreeSet<PeerId> = peers
        .iter()
        .filter(|(_, info)| info.best_number >= number)
        .map(|(peer, _)| *peer)
        .collect();
    let changed = {
        let mut connected = connected.lock();
        let before = connected.len();
        connected.retain(|peer, _| serving.contains(peer));
        let removed = connected.len() != before;
        let kept = connected.len();
        for peer in serving {
            let _ = connected.entry(peer).or_insert(None);
        }
        removed || connected.len() != kept
    };
    if changed {
        let _ = wake.send_replace(true);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
