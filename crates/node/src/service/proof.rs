//! GRANDPA warp-proof generation from the store and verification with the SDK.

use std::sync::{Arc, OnceLock};

use parity_scale_codec::{Compact, Decode as _, Encode as _};
use sc_client_api::{AuxStore as _, HeaderBackend};
use sc_consensus_grandpa::AuthoritySetHardFork;
use sc_consensus_grandpa::warp_proof::{self, HardForks, NetworkProvider};
use sc_network_sync::strategy::warp::{EncodedProof, VerificationResult, WarpSyncProvider};
use shukuzo_core::block::Block;
use shukuzo_store::Store;
use shukuzo_store::finality::{self, AuthoritySet};
use sp_consensus_grandpa::{AuthorityList, SetId};
use sp_core::H256;

use crate::cli::logging::event;

/// GRANDPA's warp-sync provider, which also hands the store each warp proof it verifies. A peer
/// stores a justification only every `GRANDPA_JUSTIFICATION_PERIOD` blocks, while its proof's
/// last fragment is its warp target's, so the store's authority fold, folding the proof's
/// fragments again, finalizes the target from it and keeps the trusted checkpoint's own. The
/// store's recorded set changes are the only source its proofs use.
pub(crate) struct WarpProvider {
    grandpa: NetworkProvider<Block, Store>,
    store: Arc<Store>,
    #[expect(
        clippy::disallowed_types,
        reason = "each cell memoizes the successor set of one checkpoint, found on first use"
    )]
    checkpoints: Vec<OnceLock<SetId>>,
    started: std::time::Instant,
}

/// A configured hard fork's block and the set that finalizes it.
#[derive(Clone, Copy)]
struct Checkpoint {
    hash: H256,
    number: u32,
    set_id: SetId,
}

/// The boxed error of a warp proof, as the SDK's warp-sync provider returns it.
type BoxError = Box<dyn core::error::Error + Send + Sync>;

/// The latest canonical configured checkpoint's SDK successor set, memoized by its immutable
/// source block, independently of the moving finalized head.
#[expect(
    clippy::disallowed_types,
    reason = "each cell memoizes the successor set of one checkpoint, found on first use"
)]
fn checkpoint(
    store: &Store,
    headers: &dyn HeaderBackend<Block>,
    forks: &[shukuzo_store::chain::AuthoritySetHardFork],
    cached: &[OnceLock<SetId>],
    finalized: u32,
    begin: u32,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<Option<Checkpoint>, Box<dyn core::error::Error + Send + Sync>> {
    // reason: `cached` holds one cell for each hard fork of the chain input, as `WarpProvider::new` builds it.
    for (fork, memo) in forks.iter().zip(cached).rev() {
        let (hash, number) = fork.block;
        if number > finalized {
            continue;
        }
        match memo.get() {
            Some(set_id) => return Ok(Some(Checkpoint { hash, number, set_id: *set_id })),
            None if number <= begin => {
                return Ok(Some(Checkpoint { hash, number, set_id: fork.set_id }));
            }
            None => {}
        }
        if store.hash(number)? == Some(hash) {
            let header = headers.header(hash)?.ok_or("Missing checkpoint header")?;
            let set_id = if finality::schedules(&header) {
                fork.set_id.checked_add(1).ok_or(warp_proof::Error::MissingData)?
            } else {
                fork.set_id
            };
            return Ok(Some(Checkpoint { hash, number, set_id: *memo.get_or_init(|| set_id) }));
        }
    }
    Ok(None)
}

// reason: these are the default node's packing rule, including its conservative envelope
// margin (`sc-consensus-grandpa/warp_proof.rs:60,101`); fragment boundaries are wire-compatible.
const MAX_WARP_PROOF_BYTES: usize = 8 * 1024 * 1024;
const WARP_PROOF_MARGIN: usize = 50;
const WARP_PROOF_BYTES: usize = MAX_WARP_PROOF_BYTES - WARP_PROOF_MARGIN;

// reason: the SDK keeps its best-justification key private (`aux_schema.rs:48`).
const BEST_JUSTIFICATION: &[u8] = b"grandpa_best_justification";

impl WarpProvider {
    /// Hands the store the fragments of `proof`, whose verification by GRANDPA is `verified`.
    fn warped(
        &self,
        proof: &EncodedProof,
        set_id: SetId,
        verified: VerificationResult<Block>,
    ) -> Result<VerificationResult<Block>, BoxError> {
        let fragments = finality::WarpSyncProof::new(&proof.0)?;
        // reason: the warp asks from the declared checkpoint's parent, so its proof opens
        // at the checkpoint or above; a declared hard fork below it would otherwise start
        // a proof, and the store's fold, under the checkpoint.
        if let (_, Some(checkpoint)) = self.store.chain().warp_start()
            && fragments.first_number()? < checkpoint.block.1
        {
            return Err(BoxError::from("the warp proof opens below the declared checkpoint"));
        }
        self.store.warp_encoded(fragments, set_id)?;
        Ok(verified)
    }

    /// The provider over `store`, verifying with GRANDPA's shared `set` and the chain input's
    /// hard forks, timing verification from `started`.
    pub(crate) fn new(
        store: Arc<Store>,
        set: sc_consensus_grandpa::SharedAuthoritySet<H256, u32>,
        started: std::time::Instant,
    ) -> Self {
        let forks = store.chain().extension().hard_forks();
        #[expect(
            clippy::disallowed_types,
            reason = "the cells of the `checkpoints` field, one for each hard fork"
        )]
        let checkpoints = forks.iter().map(|_| OnceLock::new()).collect();
        Self {
            grandpa: NetworkProvider::new(
                Arc::clone(&store),
                set,
                HardForks::new_hard_forked_authorities(
                    forks
                        .iter()
                        .map(|fork| AuthoritySetHardFork {
                            set_id: fork.set_id,
                            block: fork.block,
                            authorities: fork.authorities.clone(),
                            last_finalized: fork.last_finalized,
                        })
                        .collect(),
                ),
            ),
            store,
            checkpoints,
            started,
        }
    }

    /// The SDK's fragments over one captured head and the store's recorded set changes.
    fn encoded_proof(
        &self,
        fold: &AuthoritySet,
        headers: &dyn HeaderBackend<Block>,
        start: &H256,
        bound: usize,
        // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
    ) -> Result<EncodedProof, Box<dyn core::error::Error + Send + Sync>> {
        let store = &*self.store;
        let head = fold.head().ok_or(warp_proof::Error::MissingData)?;
        let finalized = head.header().number;
        let begin = begin(store, start, finalized)?;
        let recorded = store.set_changes()?;
        // reason: filtering the sorted records preserves set order without assuming block order.
        let changes = recorded.iter().filter(|(_, number)| *number <= finalized);
        let checkpoint = checkpoint(
            store,
            headers,
            store.chain().extension().hard_forks(),
            &self.checkpoints,
            finalized,
            begin,
        )?;
        let mut fragments = Fragments { list: Vec::new(), bytes: 0, bound, finished: true };
        let proving = Proving { store, headers, fold, begin, finalized };
        let (mut expected, after) =
            opening(&proving, changes.clone(), checkpoint.as_ref(), &mut fragments)?;
        let mut contiguous = true;
        if fragments.finished {
            (expected, contiguous) =
                linked(&proving, changes.clone(), after, expected, &mut fragments)?;
        }
        if fragments.finished && contiguous && expected != fold.set_id() {
            return Err(BoxError::from(warp_proof::Error::MissingData));
        }
        if fragments.finished {
            add_best(&proving, Links { changes, contiguous }, &mut fragments)?;
        }
        encode(fragments.list, fragments.bytes, Ending::from(fragments.finished))
    }
}

/// The fragments of a warp proof under construction, within `bound` bytes.
struct Fragments {
    list: Vec<(shukuzo_core::block::Header, Vec<u8>)>,
    bytes: usize,
    bound: usize,
    /// Whether the last fragment pushed fit, so that the proof ends with its target's.
    finished: bool,
}

impl Fragments {
    /// Appends the fragment of `header` and its `justification` where it keeps the proof under
    /// its bound, and records whether it did.
    fn push(&mut self, header: shukuzo_core::block::Header, justification: Vec<u8>) {
        let size = header.encoded_size() + justification.len();
        self.finished = self.bytes + size < self.bound;
        if self.finished {
            self.bytes += size;
            self.list.push((header, justification));
        }
    }
}

/// What a warp proof is built from: the store, its headers and the authority set at the
/// finalized head, and the blocks the proof spans.
struct Proving<'proof> {
    /// The store whose set changes and justifications the proof reads.
    store: &'proof Store,
    /// The headers of the fragments.
    headers: &'proof dyn HeaderBackend<Block>,
    /// The authority set at the finalized head.
    fold: &'proof AuthoritySet,
    /// The block the proof starts from.
    begin: u32,
    /// The finalized block the proof ends at.
    finalized: u32,
}

/// The set changes after a proof's fragments, and whether they hand authority over unbroken.
struct Links<Changes> {
    /// The recorded set changes.
    changes: Changes,
    /// Whether every change handed authority over.
    contiguous: bool,
}

/// The block number where a proof from `start` begins, `start` being the declared checkpoint's
/// parent or a block of the finalized chain.
fn begin(
    store: &Store,
    start: &H256,
    finalized: u32,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<u32, Box<dyn core::error::Error + Send + Sync>> {
    // reason: the chain input declares the checkpoint's parent, which a store warp-synced to
    // the checkpoint or above holds only once backfill reaches it.
    let declared = match store.chain().warp_start() {
        (parent, Some(checkpoint)) if parent == *start => Some(checkpoint.block.1 - 1),
        _ => None,
    };
    let begin = match declared {
        Some(begin) => begin,
        None => store.number(*start)?.ok_or("Missing start block")?,
    };
    if begin > finalized {
        return Err(BoxError::from("Start block is not finalized"));
    }
    // reason: a store that holds a block at the declared parent's height holds the declared
    // parent there, as the SDK requires of every start (`warp_proof.rs:134-144`).
    let held = store.hash(begin)?;
    if held != Some(*start) && (declared.is_none() || held.is_some()) {
        return Err(BoxError::from("Start block is not in the finalized chain"));
    }
    Ok(begin)
}

/// The proof's first fragment, the configured checkpoint's where one lies above `begin`, and the
/// set and block number after which the set changes follow.
fn opening<'changes>(
    proving: &Proving<'_>,
    changes: impl DoubleEndedIterator<Item = &'changes (SetId, u32)>,
    checkpoint: Option<&Checkpoint>,
    fragments: &mut Fragments,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<(SetId, u32), Box<dyn core::error::Error + Send + Sync>> {
    let &Proving { store, headers, fold, begin, finalized } = proving;
    if let Some(&Checkpoint { hash, number, set_id }) =
        checkpoint.filter(|kept| kept.number > begin)
    {
        let header = headers.header(hash)?.ok_or("Missing checkpoint header")?;
        let kept = kept_justification(store, &hash)?;
        let Some(justification) = kept else { return Err(unkept(number, &hash)) };
        fragments.push(header, justification);
        return Ok((set_id, number));
    }
    let mut anchor = checkpoint.map(|kept| (kept.number, kept.set_id));
    if let Some((set_id, number)) = changes.rev().find(|(_, number)| *number <= begin) {
        let next = set_id.checked_add(1).ok_or(warp_proof::Error::MissingData)?;
        anchor = anchor.max(Some((*number, next)));
    }
    if begin == finalized {
        anchor = anchor.max(Some((finalized, fold.set_id())));
    }
    Ok((anchor.ok_or(warp_proof::Error::MissingData)?.1, begin))
}

/// The fragment of each set change after block `after`, from set `expected` on, that hands authority
/// over, while the proof fits;
/// the set that follows the last one, and whether the changes are unbroken.
fn linked<'changes>(
    proving: &Proving<'_>,
    changes: impl Iterator<Item = &'changes (SetId, u32)>,
    after: u32,
    mut expected: SetId,
    fragments: &mut Fragments,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<(SetId, bool), Box<dyn core::error::Error + Send + Sync>> {
    let &Proving { store, headers, fold: _, begin: _, finalized: _ } = proving;
    for (set_id, number) in changes {
        if *number <= after || *set_id < expected {
            continue;
        }
        if *set_id != expected {
            return Err(BoxError::from(warp_proof::Error::MissingData));
        }
        expected = set_id.checked_add(1).ok_or(warp_proof::Error::MissingData)?;
        let hash = store.hash(*number)?.ok_or("Missing set change block")?;
        let header = headers.header(hash)?.ok_or("Missing set change header")?;
        // reason: a forced change breaks the chain of handed-over authority, as in the SDK.
        if !finality::schedules(&header) {
            return Ok((expected, false));
        }
        let kept = kept_justification(store, &hash)?;
        let Some(justification) = kept else { return Err(unkept(*number, &hash)) };
        fragments.push(header, justification);
        if !fragments.finished {
            break;
        }
    }
    Ok((expected, true))
}

/// The newest justification the store holds as the proof's last fragment, where it lies within
/// the finalized chain and past the fragments.
fn add_best<'changes>(
    proving: &Proving<'_>,
    links: Links<impl Iterator<Item = &'changes (SetId, u32)>>,
    fragments: &mut Fragments,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<(), Box<dyn core::error::Error + Send + Sync>> {
    let &Proving { store, headers, fold, begin, finalized } = proving;
    let Links { changes, contiguous } = links;
    let limit = match fragments.list.last() {
        Some((header, _)) => header.number + 1,
        None => begin,
    };
    // reason: the writer that set the head decides which record holds its justification. The
    // store's own import, through its import head, keeps it with the block; SDK finality
    // records its newest as GRANDPA's best justification, written with each finality
    // (`environment.rs:1508`), with which the SDK's proofs end (`warp_proof.rs:229`).
    let imported = store.import_head()?.is_some_and(|number| finalized <= number);
    let best = if imported {
        if contiguous {
            let head = fold.head().ok_or(warp_proof::Error::MissingData)?;
            kept_justification(store, &head.hash())?
        } else {
            None
        }
    } else {
        // reason: the voter's best justification may lie past `fold`'s head.
        store.get_aux(BEST_JUSTIFICATION)?
    };
    let Some(best) = best else { return Ok(()) };
    let (number, hash) = justification_target(&best)?;
    if number > finalized || number < limit {
        return Ok(());
    }
    let header = headers.header(hash)?.ok_or("Missing best justification header")?;
    // reason: a start that hands over to the next set cannot be proven by its own
    // justification, which is still signed by the previous set.
    let starts_proof = fragments.list.is_empty() && number == begin;
    if starts_proof
        && (changes.into_iter().any(|(_, changed)| *changed == begin)
            || finality::schedules(&header))
    {
        return Err(BoxError::from(warp_proof::Error::MissingData));
    }
    fragments.push(header, best);
    Ok(())
}

/// The GRANDPA justification the store keeps with block `hash`.
fn kept_justification(
    store: &Store,
    hash: &H256,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<Option<Vec<u8>>, Box<dyn core::error::Error + Send + Sync>> {
    use sp_blockchain::Backend as _;
    Ok(store
        .justifications(*hash)?
        .and_then(|proofs| proofs.into_justification(sp_consensus_grandpa::GRANDPA_ENGINE_ID)))
}

fn unkept(number: u32, hash: &H256) -> Box<dyn core::error::Error + Send + Sync> {
    BoxError::from(format!("Missing data: block {number} {hash:?} has no kept justification"))
}

fn justification_target(bytes: &[u8]) -> Result<(u32, H256), parity_scale_codec::Error> {
    let (_, hash, number) = <(u64, H256, u32)>::decode(&mut &*bytes)?;
    Ok((number, hash))
}

/// Whether a warp proof ends with its target's fragment or stops where its bound did.
#[derive(Clone, Copy)]
enum Ending {
    /// The last fragment is the target's.
    Target,
    /// The bound stopped the proof short of the target.
    Bound,
}

impl From<bool> for Ending {
    fn from(finished: bool) -> Self {
        if finished { Self::Target } else { Self::Bound }
    }
}

fn encode(
    fragments: Vec<(shukuzo_core::block::Header, Vec<u8>)>,
    bytes: usize,
    ending: Ending,
    // plainstyle-allow(erased-error): the proof builder answers `WarpSyncProvider::generate`, whose error is boxed.
) -> Result<EncodedProof, Box<dyn core::error::Error + Send + Sync>> {
    if fragments.is_empty() {
        return Err(BoxError::from(warp_proof::Error::MissingData));
    }
    let finished = matches!(ending, Ending::Target);
    let count = Compact(u32::try_from(fragments.len())?);
    let length = count.encoded_size() + bytes + finished.encoded_size();
    let mut encoded = Vec::with_capacity(length);
    count.encode_to(&mut encoded);
    for (header, justification) in fragments {
        header.encode_to(&mut encoded);
        encoded.extend_from_slice(&justification);
    }
    finished.encode_to(&mut encoded);
    Ok(EncodedProof(encoded))
}

impl WarpSyncProvider<Block> for WarpProvider {
    fn generate(
        &self,
        start: H256,
        // plainstyle-allow(erased-error): the SDK's `WarpSyncProvider::generate` returns a boxed error.
    ) -> Result<EncodedProof, Box<dyn core::error::Error + Send + Sync>> {
        let fold = self.store.authority_set();
        self.encoded_proof(&fold, &*self.store, &start, WARP_PROOF_BYTES)
    }

    fn verify(
        &self,
        proof: &EncodedProof,
        set_id: SetId,
        authorities: AuthorityList,
        // plainstyle-allow(erased-error): the SDK's `WarpSyncProvider::verify` returns a boxed error.
    ) -> Result<VerificationResult<Block>, Box<dyn core::error::Error + Send + Sync>> {
        // reason: the SDK warp request-response configuration uses MAX_RESPONSE_SIZE
        // (`network/sync/src/warp_request_handler.rs:56`); its decoder cannot take an Input budget.
        let limit = usize::try_from(sc_network::MAX_RESPONSE_SIZE)
            .expect("the response size limit fits in usize");
        if proof.0.len() > limit {
            return Err(BoxError::from("warp response exceeds its configured wire limit"));
        }
        let refused = self
            .grandpa
            .verify(proof, set_id, authorities)
            .and_then(|verified| self.warped(proof, set_id, verified));
        let verified = match refused {
            Ok(verified) => verified,
            Err(error) => {
                let cause: &dyn core::error::Error = &*error;
                tracing::debug!(target: "shukuzo::sync", error = cause, "warp proof refused");
                return Err(error);
            }
        };
        if let VerificationResult::Complete(_, _, header) = &verified {
            #[expect(
                clippy::disallowed_methods,
                reason = "the node's clock times warp proof verification for its Warp line"
            )]
            let ms = u64::try_from(self.started.elapsed().as_millis())
                .expect("a verification time fits in 64 bits of milliseconds");
            event::Warp::Proof { block: header.number, ms }.emit();
        }
        Ok(verified)
    }

    fn current_authorities(&self) -> AuthorityList {
        self.grandpa.current_authorities()
    }
}

#[cfg(test)]
mod tests;
