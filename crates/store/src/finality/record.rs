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

use parity_scale_codec::{Compact, Decode, DecodeAll as _, Encode, Input, Output};
use sp_consensus_grandpa::{AuthorityId, AuthorityList, LegacyAuthorityList, SessionAuthorityId};
use sp_core::H256;

const TAGGED: u32 = 0;

/// The store's fork authorities and signal rows are nonempty. A zero count introduces
/// a tagged list, leaving every classical list in its original encoding.
pub(crate) fn write_list<T: Encode, Raw: Encode, O: Output + ?Sized, F: Fn(&T) -> Option<Raw>>(
    list: &[T],
    raw: F,
    output: &mut O,
) {
    if let Some(classical) = list.iter().map(raw).collect::<Option<Vec<_>>>() {
        classical.encode_to(output);
    } else {
        Compact(TAGGED).encode_to(output);
        list.encode_to(output);
    }
}

pub(crate) fn read_list<T: Decode, Raw: Decode, I: Input, F: Fn(Raw) -> T>(
    input: &mut I,
    lift: F,
) -> Result<Vec<T>, parity_scale_codec::Error> {
    let count = Compact::<u32>::decode(input)?.0;
    if count == TAGGED {
        return Vec::decode(input);
    }
    let Ok(len) = usize::try_from(count) else {
        return Err(parity_scale_codec::Error::from("authority list too long"));
    };
    Ok(parity_scale_codec::decode_vec_with_len(input, len)?.into_iter().map(lift).collect())
}

pub(crate) fn legacy(member: &(AuthorityId, u64)) -> Option<(SessionAuthorityId, u64)> {
    let (id, weight) = member;
    Some((
        SessionAuthorityId::from(sp_core::ed25519::Public::from_raw(*id.legacy_bytes()?)),
        *weight,
    ))
}

pub(crate) fn authority(member: (SessionAuthorityId, u64)) -> (AuthorityId, u64) {
    let (id, weight) = member;
    (AuthorityId::from(id), weight)
}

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
/// A scan can resume only along an unbroken finalized ancestry.
pub(crate) const GRANDPA_PQ_RECOVERY_FRONTIER: &[u8] = b"grandpa_pq_recovery_frontier_v1";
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

/// A change with decoded voters.
pub type PendingChange = PendingChangeOf<AuthorityList>;
/// A pending change and its descendants with decoded voters.
pub type Node = NodeOf<AuthorityList>;
/// The tree of pending changes with decoded voters.
pub type ForkTree = ForkTreeOf<AuthorityList>;
/// The authority set and its pending changes with decoded voters.
pub type Record = RecordOf<AuthorityList>;

/// `authorities::PendingChange<H256, u32>`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PendingChangeOf<List> {
    /// The set the change enacts.
    pub next_authorities: List,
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
    size_of::<PendingChangeOf<AuthorityList>>()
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
pub struct NodeOf<List> {
    /// The signalling block's hash.
    pub hash: H256,
    /// The signalling block's number.
    pub number: u32,
    /// The change it signals.
    pub data: PendingChangeOf<List>,
    /// Changes signalled by its descendants.
    pub children: Vec<Self>,
}

const _: () = assert!(
    size_of::<NodeOf<AuthorityList>>()
        == (size_of::<H256>()
            + size_of::<u32>()
            + size_of::<PendingChange>()
            + size_of::<Vec<Node>>())
        .next_multiple_of(align_of::<Node>()),
    "a node holds its fields and no more than the padding of its alignment",
);

/// `fork_tree::ForkTree<H256, u32, PendingChange>`.
#[derive(Debug, Clone, Default, PartialEq, Decode, Encode)]
pub struct ForkTreeOf<List> {
    /// Changes signalled on no pending change's descendant.
    pub roots: Vec<NodeOf<List>>,
    /// The last block the tree was finalized at.
    pub best_finalized_number: Option<u32>,
}

/// `authorities::AuthoritySet<H256, u32>`.
#[derive(Debug, Clone, PartialEq, Decode, Encode)]
pub struct RecordOf<List> {
    /// The set that finalizes now.
    pub current_authorities: List,
    /// Its id.
    pub set_id: u64,
    /// Standard changes signalled and not yet enacted.
    pub pending_standard_changes: ForkTreeOf<List>,
    /// Forced changes signalled and not yet enacted.
    pub pending_forced_changes: Vec<PendingChangeOf<List>>,
    /// Each earlier set's id and the last block it finalized.
    pub authority_set_changes: Vec<(u64, u32)>,
}

fn change<L, T>(value: PendingChangeOf<L>, list: fn(L) -> T) -> PendingChangeOf<T> {
    let PendingChangeOf { next_authorities, delay, canon_height, canon_hash, delay_kind } = value;
    PendingChangeOf {
        next_authorities: list(next_authorities),
        delay,
        canon_height,
        canon_hash,
        delay_kind,
    }
}

fn node<L, T>(value: NodeOf<L>, list: fn(L) -> T) -> NodeOf<T> {
    let NodeOf { hash, number, data, children } = value;
    NodeOf {
        hash,
        number,
        data: change(data, list),
        children: children.into_iter().map(|child| node(child, list)).collect(),
    }
}

fn classical(list: &[(AuthorityId, u64)]) -> bool {
    list.iter().all(|(id, _)| id.legacy_bytes().is_some())
}

fn standard(node: &Node) -> bool {
    classical(&node.data.next_authorities) && node.children.iter().all(standard)
}

impl<List> RecordOf<List> {
    fn map<T>(self, list: fn(List) -> T) -> RecordOf<T> {
        let ForkTreeOf { roots, best_finalized_number } = self.pending_standard_changes;
        RecordOf {
            current_authorities: list(self.current_authorities),
            set_id: self.set_id,
            pending_standard_changes: ForkTreeOf {
                roots: roots.into_iter().map(|root| node(root, list)).collect(),
                best_finalized_number,
            },
            pending_forced_changes: self
                .pending_forced_changes
                .into_iter()
                .map(|pending| change(pending, list))
                .collect(),
            authority_set_changes: self.authority_set_changes,
        }
    }
}

impl Record {
    /// `sc-consensus-grandpa/aux_schema.rs:333` selects the tagged record only on a whole decode.
    pub(crate) fn read(bytes: &[u8]) -> Result<Self, crate::StoreError> {
        if let Ok(record) = shukuzo_core::scale::decode_all(bytes) {
            return Ok(record);
        }
        let raw: RecordOf<LegacyAuthorityList> = shukuzo_core::scale::decode_all(bytes)?;
        Ok(raw.map(|list| list.into_iter().map(authority).collect()))
    }

    /// GRANDPA's `encode_for_aux` uses one form for the entire tree, including pending changes.
    pub(crate) fn stored(self) -> Vec<u8> {
        if classical(&self.current_authorities)
            && self.pending_standard_changes.roots.iter().all(standard)
            && self
                .pending_forced_changes
                .iter()
                .all(|pending| classical(&pending.next_authorities))
        {
            self.map(|list| sp_consensus_grandpa::legacy_authority_list(&list)).encode()
        } else {
            self.encode()
        }
    }
}

/// The id and authorities of the GRANDPA set `bytes`, an encoded record, states.
pub fn grandpa_set(bytes: &[u8]) -> Result<(u64, AuthorityList), crate::StoreError> {
    let record = Record::read(bytes)?;
    Ok((record.set_id, record.current_authorities))
}

/// The record as the SDK's in-memory authority set encodes it.
#[cfg(any(test, feature = "testing"))]
pub fn grandpa_canonical(bytes: &[u8]) -> Result<Vec<u8>, crate::StoreError> {
    Ok(Record::read(bytes)?.encode())
}

/// `bytes`, an encoded GRANDPA record, decoded and encoded again.
#[cfg(any(test, feature = "testing"))]
pub fn grandpa_reencoded(bytes: &[u8]) -> Result<Vec<u8>, crate::StoreError> {
    Ok(Record::read(bytes)?.stored())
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
    .stored()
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

/// The slots epoch `bytes` spans: its start slot and the slot after its last, as
/// `sc_consensus_babe::Epoch::end_slot` computes it, where `bytes` is one whole
/// `sp_consensus_babe::Epoch` (`primitives/consensus/babe/src/lib.rs:363-376`: index, start slot,
/// duration, sr25519 authorities with weights, randomness and `BabeEpochConfiguration`).
fn slots(bytes: &[u8]) -> Result<EpochHeader, crate::StoreError> {
    let epoch = sp_consensus_babe::Epoch::decode_all(&mut &*bytes)?;
    let start_slot = u64::from(epoch.start_slot);
    let Some(end_slot) = start_slot.checked_add(epoch.duration) else {
        return Err(crate::StoreError::SlotOverflow);
    };
    Ok(EpochHeader::Regular { start_slot, end_slot })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots_reject_unknown_policy_before_overflow() {
        let mut encoded = sp_consensus_babe::Epoch {
            epoch_index: 0,
            start_slot: sp_consensus_slots::Slot::from(u64::MAX),
            duration: 1,
            authorities: Vec::new(),
            randomness: [0; 32],
            config: sp_consensus_babe::BabeEpochConfiguration::default(),
        }
        .encode();
        assert!(matches!(slots(&encoded).err(), Some(crate::StoreError::SlotOverflow)));
        *encoded.last_mut().unwrap() = 3;
        assert!(matches!(slots(&encoded).err(), Some(crate::StoreError::Decode(_))));
    }
}
