//! The pinned SDK's own persisted encodings of consensus state.
//!
//! They are GRANDPA's authority set as
//! `sc-consensus-grandpa` keeps it (`aux_schema.rs:44-50`, `authorities.rs:186-211`,
//! `authorities.rs:674-713`), and BABE's epochs and chain weights as `sc-consensus-babe` keeps
//! them (`babe/src/aux_schema.rs:34-41`, `epochs/src/lib.rs:101-110`, `:230-278`, `:338-342`).
//! GRANDPA's and BABE's live state is the SDK's, which reads it at every start and writes it as
//! it imports and finalizes; the store writes it only where the store verified the step and
//! holds no block above the head. The store's finalized authority set uses the same encoding.
//! This module is the one place that names the SDK's private keys and layout; the node's
//! conformance tests hold them to the SDK's own reads and writes.

use parity_scale_codec::{Decode, DecodeAll as _, Encode, Input, Output};
use sp_consensus_grandpa::AuthorityList;
use sp_core::H256;

/// GRANDPA's authority set (`aux_schema.rs:47`).
pub const GRANDPA_AUTHORITY_SET: &[u8] = b"grandpa_voters";
/// GRANDPA's schema version (`aux_schema.rs:44`).
pub(crate) const GRANDPA_VERSION: &[u8] = b"grandpa_schema_version";
/// The schema version the record is encoded under (`aux_schema.rs:50`).
pub(crate) const GRANDPA_CURRENT_VERSION: u32 = 3;
/// GRANDPA's voter rounds (`aux_schema.rs:45`), which belong to one set: a record the store
/// writes for another set removes them, and the SDK starts that set's rounds as it does when it
/// finds none (`aux_schema.rs:369-378`).
pub(crate) const GRANDPA_VOTER_ROUNDS: &[u8] = b"grandpa_completed_round";
/// BABE's epoch changes (`babe/src/aux_schema.rs:35`).
pub(crate) const BABE_EPOCH_CHANGES: &[u8] = b"babe_epoch_changes";
/// The version of BABE's epoch changes (`babe/src/aux_schema.rs:34`).
pub(crate) const BABE_EPOCH_CHANGES_VERSION: &[u8] = b"babe_epoch_changes_version";
/// The version BABE's epoch changes are encoded under (`babe/src/aux_schema.rs:36`).
pub(crate) const BABE_EPOCH_CHANGES_CURRENT_VERSION: u32 = 3;

/// `authorities::DelayKind<u32>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DelayKind {
    /// Enacted when the signalling block's descendant at the delay is finalized.
    Finalized,
    /// Enacted when the signalling block's descendant at the delay is imported.
    Best {
        /// The block GRANDPA finalizes before the change is enacted.
        median_last_finalized: u32,
    },
}

impl Encode for DelayKind {
    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        match self {
            Self::Finalized => 0_u8.encode_to(dest),
            Self::Best { median_last_finalized } => {
                1_u8.encode_to(dest);
                median_last_finalized.encode_to(dest);
            }
        }
    }
}

impl Decode for DelayKind {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Finalized),
            1 => Ok(Self::Best { median_last_finalized: u32::decode(input)? }),
            _ => Err(parity_scale_codec::Error::from("unknown delay kind")),
        }
    }
}

/// `authorities::PendingChange<H256, u32>`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PendingChange {
    /// The set the change enacts.
    pub next_authorities: AuthorityList,
    /// Blocks after the signalling block at which the change is enacted.
    pub delay: u32,
    /// The signalling block's number.
    pub canon_height: u32,
    /// The signalling block's hash.
    pub canon_hash: H256,
    /// Whether the change is standard or forced.
    pub delay_kind: DelayKind,
}

const _: () = assert!(
    size_of::<PendingChange>()
        == (size_of::<AuthorityList>()
            + 2 * size_of::<u32>()
            + size_of::<H256>()
            + size_of::<DelayKind>())
        .next_multiple_of(align_of::<PendingChange>()),
    "a pending change holds its fields and no more than the padding of its alignment",
);

impl PendingChange {
    /// The block whose finality, or whose import for a forced change, enacts this change.
    pub(crate) fn effective(&self) -> Option<u32> {
        self.canon_height.checked_add(self.delay)
    }
}

/// `fork_tree::Node<H256, u32, PendingChange>`.
#[derive(Debug, Clone, PartialEq, Decode, Encode)]
pub struct Node {
    /// The signalling block's hash.
    pub hash: H256,
    /// The signalling block's number.
    pub number: u32,
    /// The change it signals.
    pub data: PendingChange,
    /// Changes signalled by its descendants.
    pub children: Vec<Self>,
}

const _: () = assert!(
    size_of::<Node>()
        == (size_of::<H256>()
            + size_of::<u32>()
            + size_of::<PendingChange>()
            + size_of::<Vec<Node>>())
        .next_multiple_of(align_of::<Node>()),
    "a node holds its fields and no more than the padding of its alignment",
);

/// `fork_tree::ForkTree<H256, u32, PendingChange>`.
#[derive(Debug, Clone, Default, PartialEq, Decode, Encode)]
pub struct ForkTree {
    /// Changes signalled on no pending change's descendant.
    pub roots: Vec<Node>,
    /// The last block the tree was finalized at.
    pub best_finalized_number: Option<u32>,
}

/// `authorities::AuthoritySet<H256, u32>`.
#[derive(Debug, Clone, PartialEq, Decode, Encode)]
pub struct Record {
    /// The set that finalizes now.
    pub current_authorities: AuthorityList,
    /// Its id.
    pub set_id: u64,
    /// Standard changes signalled and not yet enacted.
    pub pending_standard_changes: ForkTree,
    /// Forced changes signalled and not yet enacted.
    pub pending_forced_changes: Vec<PendingChange>,
    /// Each earlier set's id and the last block it finalized.
    pub authority_set_changes: Vec<(u64, u32)>,
}

impl Record {
    /// The record `bytes` encode, all of them.
    pub(crate) fn read(bytes: &[u8]) -> Result<Self, crate::StoreError> {
        Ok(shukuzo_core::scale::decode_all(bytes)?)
    }
}

/// The id and authorities of the GRANDPA set `bytes`, an encoded record, states.
pub fn grandpa_set(bytes: &[u8]) -> Result<(u64, AuthorityList), crate::StoreError> {
    let record = Record::read(bytes)?;
    Ok((record.set_id, record.current_authorities))
}

/// `bytes`, an encoded GRANDPA record, decoded and encoded again.
#[cfg(any(test, feature = "testing"))]
pub fn grandpa_reencoded(bytes: &[u8]) -> Result<Vec<u8>, crate::StoreError> {
    Ok(Record::read(bytes)?.encode())
}

/// The record of GRANDPA set `set_id` of `authorities` with no pending change and the earlier
/// sets' ends `history`, as the store writes it.
pub fn grandpa(set_id: u64, authorities: AuthorityList, history: Vec<(u64, u32)>) -> Vec<u8> {
    Record {
        current_authorities: authorities,
        set_id,
        pending_standard_changes: ForkTree::default(),
        pending_forced_changes: Vec::new(),
        authority_set_changes: history,
    }
    .encode()
}

/// BABE's pre-runtime digest engine, `sp_consensus_babe::BABE_ENGINE_ID`.
pub(crate) const BABE_ENGINE: [u8; 4] = *b"BABE";

/// The key of BABE's weight of the chain ending at `hash` (`babe/src/aux_schema.rs:39-41`).
pub fn babe_block_weight_key(hash: &H256) -> Vec<u8> {
    (b"block_weight", hash).encode()
}

/// An epoch as `BabeApi_current_epoch` and `BabeApi_next_epoch` encode it, the SDK's
/// `sp_consensus_babe::Epoch`, which `sc_consensus_babe::Epoch` encodes unchanged.
struct Epoch<'bytes>(&'bytes [u8]);

impl Encode for Epoch<'_> {
    fn size_hint(&self) -> usize {
        self.0.len()
    }

    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        dest.write(self.0);
    }
}

/// `sc_consensus_epochs::PersistedEpochHeader::Regular`, the slots an epoch spans.
enum EpochHeader {
    Regular { start_slot: u64, end_slot: u64 },
}

impl Encode for EpochHeader {
    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        let Self::Regular { start_slot, end_slot } = self;
        1_u8.encode_to(dest);
        start_slot.encode_to(dest);
        end_slot.encode_to(dest);
    }
}

/// `sc_consensus_epochs::PersistedEpoch::Regular`.
enum PersistedEpoch<'bytes> {
    Regular(Epoch<'bytes>),
}

impl Encode for PersistedEpoch<'_> {
    fn encode_to<T: Output + ?Sized>(&self, dest: &mut T) {
        let Self::Regular(epoch) = self;
        1_u8.encode_to(dest);
        epoch.encode_to(dest);
    }
}

/// `fork_tree::Node<H256, u32, PersistedEpochHeader>`.
#[derive(Encode)]
struct EpochNode {
    hash: H256,
    number: u32,
    data: EpochHeader,
    children: Vec<Self>,
}

const _: () = assert!(
    size_of::<EpochNode>()
        == (size_of::<H256>()
            + size_of::<u32>()
            + size_of::<EpochHeader>()
            + size_of::<Vec<EpochNode>>())
        .next_multiple_of(align_of::<EpochNode>()),
    "an epoch node holds its fields and no more than the padding of its alignment",
);

/// `sp_consensus_babe::Epoch` as the runtime's epoch API encodes it
/// (`primitives/consensus/babe/src/lib.rs:363-376`): its index, start slot, duration, sr25519
/// authorities with their weights, randomness and `BabeEpochConfiguration`.
#[derive(Decode)]
struct EpochFields {
    _index: u64,
    start_slot: u64,
    duration: u64,
    _authorities: Vec<(H256, u64)>,
    _randomness: H256,
    _config: ((u64, u64), AllowedSlots),
}

/// `sp_consensus_babe::AllowedSlots` (`primitives/consensus/babe/src/lib.rs:235-242`), its
/// `PrimarySlots`, `PrimaryAndSecondaryPlainSlots` and `PrimaryAndSecondaryVRFSlots` in order.
enum AllowedSlots {
    Primary,
    PlainSecondary,
    VrfSecondary,
}

impl Decode for AllowedSlots {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        match u8::decode(input)? {
            0 => Ok(Self::Primary),
            1 => Ok(Self::PlainSecondary),
            2 => Ok(Self::VrfSecondary),
            _ => Err(parity_scale_codec::Error::from("unknown allowed slots")),
        }
    }
}

/// The slots epoch `bytes` spans: its start slot and the slot after its last, as
/// `sc_consensus_babe::Epoch::end_slot` computes it, where `bytes` is one whole epoch.
fn slots(bytes: &[u8]) -> Result<EpochHeader, crate::StoreError> {
    let epoch = EpochFields::decode_all(&mut &*bytes)?;
    let Some(end_slot) = epoch.start_slot.checked_add(epoch.duration) else {
        return Err(crate::StoreError::SlotOverflow);
    };
    Ok(EpochHeader::Regular { start_slot: epoch.start_slot, end_slot })
}

/// BABE's epoch changes after its state import's reset at block `number` `hash`, child of
/// `parent`, with its runtime's `current` and `next` epochs (`epochs/src/lib.rs:638-654`): the
/// current epoch at the parent, the next at the block.
pub(crate) fn babe_epochs(
    parent: &H256,
    hash: &H256,
    number: u32,
    current: &[u8],
    next: &[u8],
) -> Result<Vec<u8>, crate::StoreError> {
    let Some(below) = number.checked_sub(1) else {
        return Err(crate::StoreError::MissingEpoch);
    };
    let tree = (
        vec![EpochNode {
            hash: *parent,
            number: below,
            data: slots(current)?,
            children: vec![EpochNode {
                hash: *hash,
                number,
                data: slots(next)?,
                children: Vec::new(),
            }],
        }],
        None::<u32>,
    );
    let mut persisted = std::collections::BTreeMap::new();
    let _ = persisted.insert((*parent, below), PersistedEpoch::Regular(Epoch(current)));
    let _ = persisted.insert((*hash, number), PersistedEpoch::Regular(Epoch(next)));
    Ok((tree, persisted).encode())
}
