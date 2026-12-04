//! Finality of the held blocks from the proof of a descendant. While the store holds its bound of
//! unfinalized blocks, a peer's warp proof from the finalized head names the block it proves
//! final: a set change's enacting block where one lies ahead, otherwise the newest block it
//! finalized. Every block on that block's chain is final by ancestry. The block's headers, asked
//! down from it, link it to the highest held block on its chain, which is finalized on the proof;
//! where the chain holds none, its block above the finalized head enters final, and finality
//! displaces the held blocks off it.

use std::sync::Arc;

use sc_consensus::{
    BlockCheckParams, BlockImport as _, BlockImportParams, ForkChoiceStrategy, ImportResult,
    Verifier as _,
};
use sc_network::{PeerId, ProtocolName};
use sc_network_common::sync::message::{
    BlockAttributes, BlockData, BlockRequest, Direction, FromBlock,
};
use sc_network_sync::block_relay_protocol::BlockDownloader as _;
use sc_network_sync::service::network::NetworkServiceHandle;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::finality::{Finalized, WarpSyncProof};
use shukuzo_store::{Awaiting, ImportHold, Store, StoreError, Unproven};
use sp_consensus::BlockOrigin;
use sp_consensus_grandpa::GRANDPA_ENGINE_ID;
use sp_core::H256;
use tokio::sync::watch::Receiver;

use crate::cli::logging::event;
use crate::request::Downloader;
use crate::service::Consensus;

/// Why the held blocks' task ends the node.
#[derive(Debug)]
pub(crate) enum ProvenError {
    /// The store failed; the inner error says why.
    Store(StoreError),
    /// This node refused block `block`, which the verified proof of block `proven` makes final:
    /// the node cannot follow the chain past it.
    Refused {
        /// The refused block.
        block: u32,
        /// The block whose proof makes it final.
        proven: u32,
        /// Why this node refused it.
        source: Box<dyn core::error::Error + Send + Sync>,
    },
}

impl core::fmt::Display for ProvenError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Store(source) => core::fmt::Display::fmt(source, f),
            Self::Refused { block, proven, source: _ } => write!(
                f,
                "this node refused block {block}, final by the verified proof of block {proven}"
            ),
        }
    }
}

impl core::error::Error for ProvenError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Store(source) => core::error::Error::source(source),
            Self::Refused { block: _, proven: _, source } => Some(&**source),
        }
    }
}

/// This node's refusal of block `block`, which the verified proof of block `proven` makes final.
fn refusal(
    block: u32,
    proven: u32,
    source: Box<dyn core::error::Error + Send + Sync>,
) -> ProvenError {
    ProvenError::Refused { block, proven, source }
}

impl From<StoreError> for ProvenError {
    fn from(source: StoreError) -> Self {
        Self::Store(source)
    }
}

/// What the task asks peers through, and what it finalizes with.
pub(crate) struct Peers {
    handle: NetworkServiceHandle,
    warp: ProtocolName,
    blocks: Arc<Downloader>,
    consensus: Consensus,
    /// The headers one request asks for, as block sync asks for blocks.
    headers: u32,
}

impl Peers {
    pub(crate) const fn new(
        handle: NetworkServiceHandle,
        warp: ProtocolName,
        blocks: Arc<Downloader>,
        consensus: Consensus,
        headers: u32,
    ) -> Self {
        Self { handle, warp, blocks, consensus, headers }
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
    /// The proven chain holds no held block: its block above the finalized head.
    Above {
        /// That block, final by ancestry of the proven block.
        ancestry: Ancestry,
    },
    /// The peer's headers end or break the chain.
    Apart,
}

/// The proven chain's block above the finalized head, which the walk down from the proven block
/// reached through parent hashes alone: final by ancestry of that block. The walk builds it and
/// [`final_import`] consumes it; no other block is imported final here.
struct Ancestry {
    hash: H256,
    number: u32,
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

/// While the store holds its bound, asks the peer that announced the highest best above the
/// held blocks, then the peer that announced each new highest best, until a held block is
/// finalized.
pub(crate) async fn prove(
    store: Arc<Store>,
    peers: Peers,
    mut announced: Receiver<Option<(PeerId, u32)>>,
) -> Result<(), ProvenError> {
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
    announced: &mut Receiver<Option<(PeerId, u32)>>,
) -> Result<bool, ProvenError> {
    let mut next = following(hold, held, announced, hold.best).await;
    loop {
        let (peer, height) = match next {
            Ok(asked) => asked,
            Err(Ended::Settled) => return Ok(true),
            Err(Ended::Stopped) => return Ok(false),
        };
        if settle(store, peers, hold, &peer).await? {
            return Ok(true);
        }
        next = following(hold, held, announced, height).await;
    }
}

/// The peer that announced the highest best, once that best is above `asked`, unless the hold
/// changes first; a best above `asked` is asked whenever it was announced.
async fn following(
    hold: &Unproven,
    held: &mut Receiver<Option<ImportHold>>,
    announced: &mut Receiver<Option<(PeerId, u32)>>,
    asked: u32,
) -> Result<(PeerId, u32), Ended> {
    loop {
        let newest = *announced.borrow_and_update();
        if let Some(newest) = newest.filter(|(_, height)| *height > asked) {
            return Ok(newest);
        }
        let changed = tokio::select! {
            changed = held.changed() => changed,
            changed = announced.changed() => changed,
        };
        if changed.is_err() {
            return Err(Ended::Stopped);
        }
        if *held.borrow_and_update() != Some(ImportHold::Limit(*hold)) {
            return Err(Ended::Settled);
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
) -> Result<bool, ProvenError> {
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
    if sp_blockchain::HeaderBackend::header(store, target.hash())
        .map_err(StoreError::from)?
        .is_some()
    {
        return imported(peers, &target).await;
    }
    match link(store, peers, hold, &target, peer).await? {
        Linked::Held { hash, number } => finalized_on(peers, &hash, number, &target).await,
        Linked::Forced { block } => {
            store.holding().undeclared(block);
            Ok(true)
        }
        Linked::Above { ancestry } => final_import(peers, peer, ancestry, &target).await,
        Linked::Apart => Ok(false),
    }
}

/// Imports `ancestry`'s block final, asked of `peer` alone, as the next block above the finalized
/// head: finality moves to it and displaces the held blocks off the proven chain. The block is
/// `target` itself where the proven block is the head's child, and keeps its proof.
async fn final_import(
    peers: &Peers,
    peer: &PeerId,
    ancestry: Ancestry,
    target: &Finalized,
) -> Result<bool, ProvenError> {
    let Ancestry { hash, number } = ancestry;
    let proven = target.header().number;
    // reason: a peer that answers no block, or another block, is asked no more for this one;
    // the next announced best asks again.
    let Some((received, body)) = block_of(peers, peer, &hash).await else { return Ok(false) };
    if received.hash() != hash {
        return Ok(false);
    }
    let checked = peers
        .consensus
        .check_block(BlockCheckParams {
            hash,
            number,
            parent_hash: received.parent_hash,
            allow_missing_state: false,
            allow_missing_parent: false,
            import_existing: false,
        })
        .await
        .map_err(|error| refusal(number, proven, Box::new(error)))?;
    if !matches!(checked, ImportResult::Imported(_)) {
        let answer = format!("its check answered {checked:?}");
        return Err(refusal(number, proven, Box::from(answer)));
    }
    let mut block = BlockImportParams::new(BlockOrigin::NetworkInitialSync, received);
    block.body = Some(body);
    block.fork_choice = Some(ForkChoiceStrategy::Custom(true));
    let mut block = peers
        .consensus
        .verify(block)
        .await
        .map_err(|error| refusal(number, proven, Box::from(error)))?;
    let justified = hash == target.hash() && target.justification().is_some();
    if justified {
        block.insert_intermediate(crate::prepared::PROVEN_SUCCESSOR, target.clone());
    } else {
        block.finalized = true;
    }
    let result = peers
        .consensus
        .import_block(block)
        .await
        .map_err(|error| refusal(number, proven, Box::new(error)))?;
    if !matches!(result, ImportResult::Imported(_) | ImportResult::AlreadyInChain) {
        return Err(refusal(number, proven, Box::from(format!("its import answered {result:?}"))));
    }
    if justified {
        return imported(peers, target).await;
    }
    event::Finality::Proven { block: number, target: proven }.emit();
    Ok(true)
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
async fn imported(peers: &Peers, target: &Finalized) -> Result<bool, ProvenError> {
    let Some(proof) = target.justification() else { return Ok(false) };
    let number = target.header().number;
    let justification = (GRANDPA_ENGINE_ID, Vec::from(proof));
    sc_consensus::JustificationImport::import_justification(
        &mut peers.consensus.clone(),
        target.hash(),
        number,
        justification,
    )
    .await
    .map_err(|error| refusal(number, number, Box::new(error)))?;
    event::Finality::Proven { block: number, target: number }.emit();
    Ok(true)
}

/// Finalizes held block `number`, `hash`, on the proof of its descendant `target`.
async fn finalized_on(
    peers: &Peers,
    hash: &H256,
    number: u32,
    target: &Finalized,
) -> Result<bool, ProvenError> {
    let proven = target.header().number;
    peers
        .consensus
        .finalize(hash)
        .await
        .map_err(|error| refusal(number, proven, Box::new(error)))?;
    event::Finality::Proven { block: number, target: proven }.emit();
    Ok(true)
}

/// The header and body of block `hash`, asked of `peer` alone, none where it answers neither.
async fn block_of(
    peers: &Peers,
    peer: &PeerId,
    hash: &H256,
) -> Option<(Header, Vec<sp_runtime::OpaqueExtrinsic>)> {
    // reason: an ascending send is not a forward body download, which the hold parks.
    let request = BlockRequest::<Block> {
        id: 0,
        fields: BlockAttributes::HEADER | BlockAttributes::BODY,
        from: FromBlock::Hash(*hash),
        direction: Direction::Ascending,
        max: Some(1),
    };
    let Ok(Ok((bytes, _))) = peers.blocks.download_blocks(*peer, request.clone()).await else {
        return None;
    };
    let Ok(blocks) = peers.blocks.block_response_into_blocks(&request, bytes) else {
        return None;
    };
    let Some(BlockData::<Block> {
        hash: _,
        header: Some(received),
        body: Some(body),
        indexed_body: _,
        receipt: _,
        message_queue: _,
        justification: _,
        justifications: _,
    }) = blocks.into_iter().next()
    else {
        return None;
    };
    Some((received, body))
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
    if target.header().parent_hash == hold.finalized.0 {
        let ancestry = Ancestry { hash: target.hash(), number: target.header().number };
        return Ok(Linked::Above { ancestry });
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
        if hash != expected || header.number <= hold.finalized.1 {
            return Ok(Step::Ended { linked: Linked::Apart });
        }
        if sp_blockchain::HeaderBackend::header(store, hash)?.is_some() {
            return Ok(Step::Ended { linked: Linked::Held { hash, number: header.number } });
        }
        if let Some(forcing) = forced(&header) {
            return Ok(Step::Ended { linked: Linked::Forced { block: forcing } });
        }
        if header.parent_hash == hold.finalized.0 {
            let ancestry = Ancestry { hash, number: header.number };
            return Ok(Step::Ended { linked: Linked::Above { ancestry } });
        }
        expected = header.parent_hash;
    }
    Ok(Step::Below { expected })
}

/// The block whose header signals a forced GRANDPA authority change.
fn forced(header: &Header) -> Option<u32> {
    sc_consensus_grandpa::find_forced_change::<Block>(header).map(|_| header.number)
}
