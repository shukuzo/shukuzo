//! Finality of the held blocks from the proof of a descendant. While the store holds its bound of
//! unfinalized blocks, a peer's warp proof from the finalized head names the block it proves
//! final: a set change's enacting block where one lies ahead, otherwise the newest block it
//! finalized. The block's headers, asked down from it, link it to the highest held block on its
//! chain, which is finalized on the proof.

use std::sync::Arc;

use sc_network::{PeerId, ProtocolName};
use sc_network_common::sync::message::{
    BlockAttributes, BlockData, BlockRequest, Direction, FromBlock,
};
use sc_network_sync::SyncingService;
use sc_network_sync::block_relay_protocol::BlockDownloader as _;
use sc_network_sync::service::network::NetworkServiceHandle;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::finality::{Finalized, WarpSyncProof};
use shukuzo_store::{Awaiting, ImportHold, Store, StoreError, Unproven};
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::H256;
use tokio::sync::watch::Receiver;

use crate::cli::logging::event;
use crate::request::Downloader;
use crate::service::Consensus;

/// What the task asks peers through, and what it finalizes with.
pub(crate) struct Peers {
    sync: Arc<SyncingService<Block>>,
    handle: NetworkServiceHandle,
    warp: ProtocolName,
    blocks: Arc<Downloader>,
    consensus: Consensus,
    /// The headers one request asks for, as block sync asks for blocks.
    headers: u32,
}

impl Peers {
    pub(crate) const fn new(
        sync: Arc<SyncingService<Block>>,
        handle: NetworkServiceHandle,
        warp: ProtocolName,
        blocks: Arc<Downloader>,
        consensus: Consensus,
        headers: u32,
    ) -> Self {
        Self { sync, handle, warp, blocks, consensus, headers }
    }
}

/// Why the held blocks' task asks no further peer.
enum Ended {
    /// The hold ended or changed.
    Settled,
    /// The store or the sync service stopped.
    Stopped,
}

/// Where the headers below a proven block lead.
enum Linked {
    /// The highest held block on the proven block's chain.
    Held {
        /// The held block's hash.
        hash: H256,
        /// The held block's number.
        number: u32,
    },
    /// A header forces an authority change.
    Forced {
        /// The block whose header forces it.
        block: u32,
    },
    /// The peer's headers end, break the chain or reach the finalized head without a held block.
    Apart,
}

/// How far one header range took the walk down.
enum Step {
    /// The walk goes on below the range.
    Below {
        /// The hash the next header must have.
        expected: H256,
    },
    /// The walk ended.
    Ended {
        /// Where it led.
        linked: Linked,
    },
}

/// While the store holds its bound, asks the peer with the highest best once, then the
/// announcing peer once for each newly announced height, until a held block is finalized.
pub(crate) async fn prove(
    store: Arc<Store>,
    peers: Peers,
    mut announced: Receiver<Option<u32>>,
) -> Result<(), StoreError> {
    let mut held = store.holding().watch();
    loop {
        let waited = held
            .wait_for(
                |held| matches!(held, Some(ImportHold::Limit(held)) if held.awaiting == Awaiting::Proof),
            )
            .await
            .map(|held| held.clone());
        let Ok(waiting) = waited else { return Ok(()) };
        let Some(ImportHold::Limit(hold)) = waiting else {
            unreachable!("the wait selects a hold at the bound")
        };
        let _ = announced.borrow_and_update();
        if !proves(&store, &peers, &hold, &mut held, &mut announced).await? {
            return Ok(());
        }
    }
}

/// Asks for proofs of `hold` until a held block is finalized or the hold changes; false once the
/// store or the sync service stopped.
async fn proves(
    store: &Store,
    peers: &Peers,
    hold: &Unproven,
    held: &mut Receiver<Option<ImportHold>>,
    announced: &mut Receiver<Option<u32>>,
) -> Result<bool, StoreError> {
    let mut next = highest(peers, hold, held, announced).await;
    loop {
        let (peer, height) = match next {
            Ok(asked) => asked,
            Err(Ended::Settled) => return Ok(true),
            Err(Ended::Stopped) => return Ok(false),
        };
        if settle(store, peers, hold, &peer).await? {
            return Ok(true);
        }
        next = following(peers, hold, held, announced, height).await;
    }
}

/// The full peer with the highest best above the held blocks, or the next announcing one.
async fn highest(
    peers: &Peers,
    hold: &Unproven,
    held: &mut Receiver<Option<ImportHold>>,
    announced: &mut Receiver<Option<u32>>,
) -> Result<(PeerId, u32), Ended> {
    let Ok(listed) = peers.sync.peers_info().await else { return Err(Ended::Stopped) };
    let best = listed
        .into_iter()
        .filter(|(_, info)| info.roles.is_full() && info.best_number > hold.best)
        .max_by_key(|(_, info)| info.best_number);
    match best {
        Some((peer, info)) => Ok((peer, info.best_number)),
        None => following(peers, hold, held, announced, hold.best).await,
    }
}

/// The full peer that announces a height above `asked` next, unless the hold changes first.
async fn following(
    peers: &Peers,
    hold: &Unproven,
    held: &mut Receiver<Option<ImportHold>>,
    announced: &mut Receiver<Option<u32>>,
    asked: u32,
) -> Result<(PeerId, u32), Ended> {
    loop {
        let heard = tokio::select! {
            changed = held.changed() => changed.map(|()| false),
            changed = announced.changed() => changed.map(|()| true),
        };
        let Ok(heard) = heard else { return Err(Ended::Stopped) };
        if *held.borrow_and_update() != Some(ImportHold::Limit(*hold)) {
            return Err(Ended::Settled);
        }
        let height = *announced.borrow_and_update();
        let Some(height) = height.filter(|height| heard && *height > asked) else { continue };
        let Ok(listed) = peers.sync.peers_info().await else { return Err(Ended::Stopped) };
        let announcer =
            listed.into_iter().find(|(_, info)| info.roles.is_full() && info.best_number == height);
        if let Some((peer, _)) = announcer {
            return Ok((peer, height));
        }
    }
}

/// Asks `peer` for a warp proof from the held blocks' finalized head, verifies its first
/// fragment, links it to the held blocks and finalizes the highest held block on its chain;
/// true where the hold is settled.
async fn settle(
    store: &Store,
    peers: &Peers,
    hold: &Unproven,
    peer: &PeerId,
) -> Result<bool, StoreError> {
    let (begin, finalized) = hold.finalized;
    let Ok(Ok((bytes, _))) =
        crate::warp::ask_proof(&peers.handle, peer, peers.warp.clone(), &begin).await.1
    else {
        tracing::debug!(target: "shukuzo::sync", %peer, "no warp proof for the held blocks");
        return Ok(false);
    };
    let target = match descendant(store, &bytes) {
        Ok(target) => target,
        Err(refused) => {
            tracing::debug!(target: "shukuzo::sync", %peer, error = %refused, "the held blocks' proof does not verify");
            return Ok(false);
        }
    };
    if target.header().number <= finalized {
        return Ok(false);
    }
    if sp_blockchain::HeaderBackend::header(store, target.hash())?.is_some() {
        return Ok(imported(peers, &target).await);
    }
    match link(store, peers, hold, &target, peer).await? {
        Linked::Held { hash, number } => Ok(finalized_on(peers, &hash, number, &target).await),
        Linked::Forced { block } => {
            store.holding().undeclared(block);
            Ok(true)
        }
        Linked::Apart => Ok(false),
    }
}

/// The first fragment of `proof`, a peer's warp proof from the finalized head, verified by the
/// authority set at that head: a justified header across the gap from the head, as a warp
/// proof's fragment folds.
fn descendant(store: &Store, proof: &[u8]) -> Result<Finalized, StoreError> {
    let mut fragments = WarpSyncProof::new(proof)?;
    let (header, justification) =
        fragments.next().expect("a warp proof walk starts with a fragment")?;
    let header: Header = shukuzo_core::scale::decode_all(header)?;
    let Some(target) =
        store.authority_set().advance(core::slice::from_ref(&header), Some(justification))?
    else {
        return Err(StoreError::InvalidHeaderPath);
    };
    Ok(target)
}

/// Imports the proof of `target`, a held block, as GRANDPA imports any justification.
async fn imported(peers: &Peers, target: &Finalized) -> bool {
    let Some(proof) = target.justification() else { return false };
    let number = target.header().number;
    let justification = (GRANDPA_ENGINE_ID, Vec::from(proof));
    let imported = sc_consensus::JustificationImport::import_justification(
        &mut peers.consensus.clone(),
        target.hash(),
        number,
        justification,
    )
    .await;
    if let Err(refused) = imported {
        tracing::debug!(target: "shukuzo::sync", block = number, error = %refused, "the held block's proof was not imported");
        return false;
    }
    event::Finality::Proven { block: number, target: number }.emit();
    true
}

/// Finalizes held block `number`, `hash`, on the proof of its descendant `target`.
async fn finalized_on(peers: &Peers, hash: &H256, number: u32, target: &Finalized) -> bool {
    if let Err(refused) = peers.consensus.finalize(hash).await {
        tracing::debug!(target: "shukuzo::sync", block = number, error = %refused, "the held block was not finalized");
        return false;
    }
    event::Finality::Proven { block: number, target: target.header().number }.emit();
    true
}

/// Walks the proven block's ancestry down from it, one header range at a time, keeping only the
/// hash the next header must have, until a header the store holds above its finalized head.
async fn link(
    store: &Store,
    peers: &Peers,
    hold: &Unproven,
    target: &Finalized,
    peer: &PeerId,
) -> Result<Linked, StoreError> {
    if let Some(block) = forced(target.header()) {
        return Ok(Linked::Forced { block });
    }
    let mut expected = target.header().parent_hash;
    loop {
        let Some(blocks) = headers(peers, peer, &expected).await else { return Ok(Linked::Apart) };
        match walk(store, hold, blocks, expected)? {
            Step::Below { expected: next } => expected = next,
            Step::Ended { linked } => return Ok(linked),
        }
    }
}

/// One descending range of headers from `from`, none where the peer answers none.
async fn headers(peers: &Peers, peer: &PeerId, from: &H256) -> Option<Vec<BlockData<Block>>> {
    let request = BlockRequest::<Block> {
        id: 0,
        fields: BlockAttributes::HEADER,
        from: FromBlock::Hash(*from),
        direction: Direction::Descending,
        max: Some(peers.headers),
    };
    let Ok(Ok((bytes, _))) = peers.blocks.download_blocks(*peer, request.clone()).await else {
        return None;
    };
    let Ok(blocks) = peers.blocks.block_response_into_blocks(&request, bytes) else {
        return None;
    };
    if blocks.is_empty() { None } else { Some(blocks) }
}

/// Follows `blocks`, a descending range whose first header must hash to `expected`.
fn walk(
    store: &Store,
    hold: &Unproven,
    blocks: Vec<BlockData<Block>>,
    mut expected: H256,
) -> Result<Step, StoreError> {
    for block in blocks {
        let Some(header) = block.header else { return Ok(Step::Ended { linked: Linked::Apart }) };
        let hash = header.hash();
        // reason: at the finalized head's height the proven chain has passed every held block,
        // so it holds none of them.
        if hash != expected || header.number <= hold.finalized.1 {
            return Ok(Step::Ended { linked: Linked::Apart });
        }
        if sp_blockchain::HeaderBackend::header(store, hash)?.is_some() {
            return Ok(Step::Ended { linked: Linked::Held { hash, number: header.number } });
        }
        if let Some(forcing) = forced(&header) {
            return Ok(Step::Ended { linked: Linked::Forced { block: forcing } });
        }
        expected = header.parent_hash;
    }
    Ok(Step::Below { expected })
}

/// The block whose header signals a forced GRANDPA authority change.
fn forced(header: &Header) -> Option<u32> {
    sc_consensus_grandpa::find_forced_change::<Block>(header).map(|_| header.number)
}
