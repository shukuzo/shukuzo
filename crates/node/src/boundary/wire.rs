//! Typed boundary request and reply schema between node and serving process.

use core::fmt;

use parity_scale_codec::{Decode, Encode};
use sc_consensus::{ImportResult, ImportedAux};
use sc_consensus_manual_seal::CreatedBlock;
use sc_rpc::system::{NodeRole, PeerInfo, SyncState};
use sc_transaction_pool_api::TransactionStatus;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::ethereum::{Lookup, Scope, Target};
use shukuzo_store::runtime::RecordedVersion;
use sp_consensus::BlockOrigin;
use sp_consensus_babe::AuthorityId;
use sp_core::H256;
use sp_core::crypto::Zeroize as _;
use sp_runtime::Justifications;
use sp_runtime::generic::BlockId;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionPriority, TransactionSource, TransactionTag, UnknownTransaction,
};
use subtensor_pq_consensus::ConsensusSchemeId;

use crate::boundary::CallLane;

/// Length in bytes of a runtime code hash.
pub const CODE_HASH_BYTES: usize = 32;

/// Length in bytes of a Substrate `KeyTypeId`.
pub const KEY_TYPE_BYTES: usize = 4;

/// Length in bytes of an account identifier bound into post-quantum key proofs.
pub const ACCOUNT_BYTES: usize = 32;

/// Child-trie storage mutations grouped by child storage key.
pub type ChildChanges = Vec<(Vec<u8>, Vec<(Vec<u8>, Option<Vec<u8>>)>)>;

#[derive(Debug)]
struct BoxedMessage(String);

impl fmt::Display for BoxedMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl core::error::Error for BoxedMessage {}

/// Pairs one non-descriptor boundary operation with its exact SCALE reply type and lane.
pub trait Operation: Sized {
    /// Reply payload encoded by the node on success.
    type Reply: Decode + Encode;

    /// Concurrency lane isolating this operation class.
    const LANE: CallLane = CallLane::Fast;

    /// Wraps this operation into the wire `Request` envelope.
    fn into_request(self) -> Request;
}

/// Operations (`StateForm`) whose `Ok` reply always carries one `SCM_RIGHTS` FD by construction.
///
/// Intentionally disjoint from `Operation` so calling `BoundaryClient::call` on a descriptor
/// operation is a compile-time error rather than a runtime framing desynchronization.
pub trait DescriptorOperation: Sized {
    /// Reply payload encoded by the node on success.
    type Reply: Decode + Encode;

    /// Concurrency lane isolating this operation class.
    const LANE: CallLane = CallLane::Control;

    /// Wraps this operation into the wire `Request` envelope.
    fn into_request(self) -> Request;
}

/// All operations the serving process may request from the node over the boundary socket.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Request {
    /// Fetch runtime code hash, state root, and recorded version for a block (no FD).
    StateCode(StateCodeRequest),
    /// Fetch the compiled `FormFile` descriptor for `code_hash`, or `WireError::FormPending` (never waits).
    StateForm(StateFormRequest),
    /// Point read of a top-level or child storage value.
    StateGet(StateGetRequest),
    /// Point hash lookup of a top-level or child storage value without transferring value bytes.
    StateHash(StateHashRequest),
    /// Bounded page of storage keys or key/value pairs.
    StatePage(StatePageRequest),
    /// Single trie node lookup forwarding raw SDK `(node_hash, prefix)` for keyspaced resolution.
    StateNode(StateNodeRequest),
    /// Check state availability at a block, distinguishing available, discarded, and missing.
    HaveState(HaveStateRequest),
    /// Paged top-level and child storage changes for one imported block.
    BlockChanges(BlockChangesRequest),
    /// Poll sequenced import and finality events (with `stale_heads`) since a `chain_seq` cursor.
    ChainEvents(ChainEventsRequest),
    /// Bounded page of historical changes for one storage key over a block range (unsafe-gated).
    StorageChanges(StorageChangesRequest),
    /// Bounded page of keys differing between two blocks sharing a common ancestor.
    TransitionKeys(TransitionKeysRequest),
    /// Read a block header by hash or canonical number.
    Header(HeaderRequest),
    /// Resolve up to `PAGE` block hashes to block numbers.
    BlockNumbers(BlockNumbersRequest),
    /// Resolve up to `PAGE` canonical block numbers to block hashes.
    BlockHashes(BlockHashesRequest),
    /// Read raw encoded extrinsics of a block body.
    BodyRaw(BodyRawRequest),
    /// Read finality justifications for a block.
    Justifications(JustificationsRequest),
    /// Read unfinalized leaves (`None`) or unfinalized children of `parent`.
    TreeLinks(TreeLinksRequest),
    /// Read one auxiliary store value.
    AuxGet(AuxGetRequest),
    /// Resolve an Ethereum block or transaction hash against the node's Ethereum index.
    EthLookup(EthLookupRequest),
    /// Submit a transaction to the node's transaction pool.
    PoolSubmit(PoolSubmitRequest),
    /// Poll per-transaction status records by `(tx_hash, next_index)`.
    PoolStatuses(PoolStatusesRequest),
    /// Poll newly-ready transaction promotions from the bounded ready feed.
    PoolReady(PoolReadyRequest),
    /// Stream the current published pool snapshot immediately (never waits).
    PoolSnapshot(PoolSnapshotRequest),
    /// Report invalid or cancelled transactions (`report_invalid`, preserving `at` and momentary vs permanent).
    PoolRemove(PoolRemoveRequest),
    /// Query `system_localPeerId`.
    SystemLocalPeerId(SystemLocalPeerIdRequest),
    /// Query `system_localListenAddresses`.
    SystemLocalListenAddresses(SystemLocalListenAddressesRequest),
    /// Query `system_peers` (unsafe-gated).
    SystemPeers(SystemPeersRequest),
    /// Query `system_networkState` JSON bytes (unsafe-gated).
    SystemNetworkState(SystemNetworkStateRequest),
    /// Add a reserved peer multiaddr (unsafe-gated).
    SystemAddReservedPeer(SystemAddReservedPeerRequest),
    /// Remove a reserved peer ID (unsafe-gated).
    SystemRemoveReservedPeer(SystemRemoveReservedPeerRequest),
    /// Query `system_nodeRoles`.
    SystemNodeRoles(SystemNodeRolesRequest),
    /// Query `system_syncState`.
    SystemSyncState(SystemSyncStateRequest),
    /// Add a tracing log filter directive (unsafe-gated).
    SystemAddLogFilter(SystemAddLogFilterRequest),
    /// Reset tracing log filter directives (unsafe-gated).
    SystemResetLogFilter(SystemResetLogFilterRequest),
    /// Query `system_reservedPeers`.
    SystemReservedPeers(SystemReservedPeersRequest),
    /// Read JSON-encoded `informant::rpc::Response` node status.
    NodeStatus(NodeStatusRequest),
    /// Stream Prometheus metrics exposition bytes from the node's registry.
    MetricsGather(MetricsGatherRequest),
    /// Open one leased Flight SQL statement on the Flight lane (Reply 1 = head + FD, Reply 2 = `FlightEnding`).
    FlightExec(FlightExecRequest),
    /// List public keys for one `(scheme, key_type)` (unsafe-gated).
    KeystorePublicKeys(KeystorePublicKeysRequest),
    /// List raw public keys for one `KeyTypeId` across schemes (unsafe-gated).
    KeystoreRawKeys(KeystoreRawKeysRequest),
    /// Generate a new keypair for `(scheme, key_type)` (unsafe-gated).
    KeystoreGenerateNew(KeystoreGenerateNewRequest),
    /// Sign a message or prehashed digest with a keystore key (unsafe-gated).
    KeystoreSign(KeystoreSignRequest),
    /// Insert one `(key_type, suri, public)` key into the node's keystore (unsafe-gated).
    KeystoreInsert(KeystoreInsertRequest),
    /// Check whether all `(public, key_type)` pairs exist in the keystore (unsafe-gated).
    KeystoreHasKeys(KeystoreHasKeysRequest),
    /// Generate post-quantum consensus keys and proofs (unsafe-gated).
    PqGenerateKeys(PqGenerateKeysRequest),
    /// Compute BABE epoch authorship claims using VRF keys held in the node (unsafe-gated).
    BabeEpochAuthorship(BabeEpochAuthorshipRequest),
    /// Seal a new block via manual seal (enabled solely by `--sealing`).
    ManualSealCreateBlock(ManualSealCreateBlockRequest),
    /// Finalize a block via manual seal (enabled solely by `--sealing`).
    ManualSealFinalizeBlock(ManualSealFinalizeBlockRequest),
}

impl Request {
    /// Returns `true` if the node must reject this request unless the operator ceiling is `UnsafeGate::Allow`.
    pub const fn requires_unsafe(&self) -> bool {
        match self {
            Self::StorageChanges(_)
            | Self::SystemPeers(_)
            | Self::SystemNetworkState(_)
            | Self::SystemAddReservedPeer(_)
            | Self::SystemRemoveReservedPeer(_)
            | Self::SystemAddLogFilter(_)
            | Self::SystemResetLogFilter(_)
            | Self::KeystorePublicKeys(_)
            | Self::KeystoreRawKeys(_)
            | Self::KeystoreGenerateNew(_)
            | Self::KeystoreSign(_)
            | Self::KeystoreInsert(_)
            | Self::KeystoreHasKeys(_)
            | Self::PqGenerateKeys(_)
            | Self::BabeEpochAuthorship(_) => true,
            Self::StateCode(_)
            | Self::StateForm(_)
            | Self::StateGet(_)
            | Self::StateHash(_)
            | Self::StatePage(_)
            | Self::StateNode(_)
            | Self::HaveState(_)
            | Self::BlockChanges(_)
            | Self::ChainEvents(_)
            | Self::TransitionKeys(_)
            | Self::Header(_)
            | Self::BlockNumbers(_)
            | Self::BlockHashes(_)
            | Self::BodyRaw(_)
            | Self::Justifications(_)
            | Self::TreeLinks(_)
            | Self::AuxGet(_)
            | Self::EthLookup(_)
            | Self::PoolSubmit(_)
            | Self::PoolStatuses(_)
            | Self::PoolReady(_)
            | Self::PoolSnapshot(_)
            | Self::PoolRemove(_)
            | Self::SystemLocalPeerId(_)
            | Self::SystemLocalListenAddresses(_)
            | Self::SystemNodeRoles(_)
            | Self::SystemSyncState(_)
            | Self::SystemReservedPeers(_)
            | Self::NodeStatus(_)
            | Self::MetricsGather(_)
            | Self::FlightExec(_)
            | Self::ManualSealCreateBlock(_)
            | Self::ManualSealFinalizeBlock(_) => false,
        }
    }

    /// Returns `true` when this request carries secret key material whose wire bytes must be zeroized.
    pub const fn contains_secret(&self) -> bool {
        matches!(
            self,
            Self::KeystoreGenerateNew(_) | Self::KeystoreInsert(_) | Self::PqGenerateKeys(_)
        )
    }
}

/// Request for `StateCode` (non-descriptor read on `CallLane::Fast`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct StateCodeRequest {
    /// Target block hash or canonical number.
    pub block: BlockId<Block>,
}

/// Reply payload for `StateCode`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateCodeReply {
    /// Block state root.
    pub root: H256,
    /// Content hash of the selected runtime code.
    pub code_hash: [u8; CODE_HASH_BYTES],
    /// Complete recorded runtime version.
    pub version: RecordedVersion,
}

impl Operation for StateCodeRequest {
    type Reply = StateCodeReply;

    fn into_request(self) -> Request {
        Request::StateCode(self)
    }
}

/// Non-waiting request for a compiled runtime `FormFile` descriptor by `code_hash`.
///
/// On `Ok(())`, the node unconditionally attaches the read-only `FormFile` FD via `SCM_RIGHTS`.
/// If the form is not yet compiled on disk, the node queues compilation once on its background
/// `nice +10` `"runtime-forms"` thread (bumping `SharedPage::forms_seq` on completion or failure)
/// and immediately replies `Err(WireError::FormPending)` with no FD. If background compilation
/// failed for `code_hash`, the next `StateForm` replies `Err(WireError::InvalidForm(..))`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct StateFormRequest {
    /// BLAKE2-256 content hash of the runtime code returned by `StateCode`.
    pub code_hash: [u8; CODE_HASH_BYTES],
}

impl DescriptorOperation for StateFormRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::StateForm(self)
    }
}

/// Request for `StateGet`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateGetRequest {
    /// Block hash to read state at.
    pub block: H256,
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Storage key bytes.
    pub key: Vec<u8>,
}

impl Operation for StateGetRequest {
    type Reply = Option<Vec<u8>>;

    fn into_request(self) -> Request {
        Request::StateGet(self)
    }
}

/// Request for `StateHash`, returning the BLAKE2-256 hash of a storage value without copying value bytes.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateHashRequest {
    /// Block hash to read state at.
    pub block: H256,
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Storage key bytes.
    pub key: Vec<u8>,
}

impl Operation for StateHashRequest {
    type Reply = Option<H256>;

    fn into_request(self) -> Request {
        Request::StateHash(self)
    }
}

/// Request for `StatePage`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StatePageRequest {
    /// Block hash to read state at.
    pub block: H256,
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Required key prefix.
    pub prefix: Vec<u8>,
    /// Optional starting key for the page.
    pub start: Option<Vec<u8>>,
    /// When `true`, `start` is excluded; when `false`, `start` is included if present.
    pub start_exclusive: bool,
    /// Whether to include storage values alongside keys. When `true`, every returned entry carries `Some(value)`.
    pub values: bool,
    /// Maximum encoded byte budget for this page (capped by `FRAME_BYTES`, except a single oversized value up to `CALL_BYTES`).
    pub max_bytes: u32,
    /// Optional entry-count cap (e.g. `Some(1)` for `next_storage_key` or `Some(count)` for `state_getKeysPaged`).
    pub max_entries: Option<u32>,
}

/// Reply for `StatePage`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StatePageReply {
    /// Ordered key or key/value entries in this page.
    pub entries: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// Whether more keys matching `prefix` follow the last entry.
    pub has_more: bool,
}

impl Operation for StatePageRequest {
    type Reply = StatePageReply;

    fn into_request(self) -> Request {
        Request::StatePage(self)
    }
}

/// Request for `StateNode`, forwarding raw SDK `(node_hash, prefix)` for keyspaced resolution on `N`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateNodeRequest {
    /// Block hash to read the trie node at.
    pub block: H256,
    /// Hash of the requested trie node.
    pub node_hash: H256,
    /// Raw SDK key-prefix nibbles (including any child keyspace prefix).
    pub prefix: (Vec<u8>, Option<u8>),
}

impl Operation for StateNodeRequest {
    type Reply = Option<Vec<u8>>;

    fn into_request(self) -> Request {
        Request::StateNode(self)
    }
}

/// State availability of a block on the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum StateAvailability {
    /// Block exists and its state is readable with this committed `state_root`.
    Available(H256),
    /// Block is known in the chain, but its state has been pruned or discarded.
    Discarded,
    /// Block hash is not present in the node's chain store.
    Missing,
}

/// Request for `HaveState`, distinguishing available state, pruned state, and unknown blocks in one round-trip.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct HaveStateRequest {
    /// Block hash to check.
    pub block: H256,
}

impl Operation for HaveStateRequest {
    type Reply = StateAvailability;

    fn into_request(self) -> Request {
        Request::HaveState(self)
    }
}

/// Continuation cursor resuming a paged `BlockChanges` scan across top-level and child tries.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum BlockChangesCursor {
    /// Resume top-level storage changes strictly after this key.
    Top(Vec<u8>),
    /// Resume child storage changes at `child` strictly after `after` (`None` starts at its first key).
    Child {
        /// Default child storage key.
        child: Vec<u8>,
        /// Exclusive continuation key within `child`.
        after: Option<Vec<u8>>,
    },
}

/// Request for `BlockChanges`, paged by key cursor so blocks larger than `CALL_BYTES` never fail with `Limit`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BlockChangesRequest {
    /// Imported block hash whose storage changes are requested.
    pub block: H256,
    /// Exclusive continuation cursor from the previous page (`None` starts at the beginning).
    pub cursor: Option<BlockChangesCursor>,
}

/// Reply for `BlockChanges`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BlockChangesReply {
    /// Top-level storage mutations in this page.
    pub top: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// Child-trie storage mutations grouped by child storage key in this page.
    pub children: ChildChanges,
    /// Continuation cursor when additional mutations remain in the block.
    pub next: Option<BlockChangesCursor>,
}

impl Operation for BlockChangesRequest {
    type Reply = BlockChangesReply;

    fn into_request(self) -> Request {
        Request::BlockChanges(self)
    }
}

/// Wire mirror of `sp_consensus::BlockOrigin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum WireBlockOrigin {
    /// Genesis block built into the client.
    Genesis,
    /// Block is part of the initial sync with the network.
    NetworkInitialSync,
    /// Block was broadcasted on the network.
    NetworkBroadcast,
    /// Block received and validated in consensus.
    ConsensusBroadcast,
    /// Block produced by this node.
    Own,
    /// Block imported from a file.
    File,
}

impl From<BlockOrigin> for WireBlockOrigin {
    fn from(origin: BlockOrigin) -> Self {
        match origin {
            BlockOrigin::Genesis => Self::Genesis,
            BlockOrigin::NetworkInitialSync => Self::NetworkInitialSync,
            BlockOrigin::NetworkBroadcast => Self::NetworkBroadcast,
            BlockOrigin::ConsensusBroadcast => Self::ConsensusBroadcast,
            BlockOrigin::Own => Self::Own,
            BlockOrigin::File => Self::File,
        }
    }
}

impl From<WireBlockOrigin> for BlockOrigin {
    fn from(origin: WireBlockOrigin) -> Self {
        match origin {
            WireBlockOrigin::Genesis => Self::Genesis,
            WireBlockOrigin::NetworkInitialSync => Self::NetworkInitialSync,
            WireBlockOrigin::NetworkBroadcast => Self::NetworkBroadcast,
            WireBlockOrigin::ConsensusBroadcast => Self::ConsensusBroadcast,
            WireBlockOrigin::Own => Self::Own,
            WireBlockOrigin::File => Self::File,
        }
    }
}

/// One imported block recorded inside `ChainEventKind::Imported`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BlockImportRecord {
    /// Imported block hash.
    pub hash: H256,
    /// Parent block hash.
    pub parent: H256,
    /// Block number.
    pub number: u32,
    /// How the block entered the node.
    pub origin: WireBlockOrigin,
    /// Whether this import became the new best chain head (`false` for side forks).
    pub is_new_best: bool,
    /// Whether the node was performing major synchronization at import time.
    pub is_major_syncing: bool,
}

/// One chain lifecycle event recorded in the node's bounded chain event log.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum ChainEventKind {
    /// A block was imported (new best or side fork).
    Imported(BlockImportRecord),
    /// A block was finalized, naming all displaced unfinalized fork heads (`FinalityNotification.stale_heads`).
    Finalized {
        /// Finalized block hash.
        hash: H256,
        /// Finalized block number.
        number: u32,
        /// Displaced unfinalized fork heads pruned by this finalization.
        stale_heads: Vec<H256>,
    },
}

/// One sequenced entry in the node's bounded chain event log (single owner of `chain_seq`).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct ChainEventRecord {
    /// Monotonic 1-based `chain_seq` matching `SharedPage::chain_seq`.
    pub seq: u64,
    /// Imported or finalized event payload.
    pub event: ChainEventKind,
}

const _: () = assert!(
    size_of::<ChainEventRecord>() <= 128,
    "ChainEventRecord stays compact inside chain event log vectors"
);

/// Request for `ChainEvents`, polling imported and finalized events since `since_chain_seq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct ChainEventsRequest {
    /// Exclusive `chain_seq` cursor (`record.seq > since_chain_seq`).
    pub since_chain_seq: u64,
}

/// Reply for `ChainEvents`.
///
/// `earliest_seq` is the lowest `chain_seq` still retained in the bounded chain log, or `seq + 1`
/// when empty. The serving process lagged past eviction iff `since_chain_seq + 1 < earliest_seq`,
/// in which case `S` closes affected active chain/storage subscriptions instead of silently
/// skipping missed blocks.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct ChainEventsReply {
    /// Latest `chain_seq` covered by this page (the log's latest sequence when `!has_more`).
    pub seq: u64,
    /// Lowest retained `chain_seq`, or `seq + 1` when empty.
    pub earliest_seq: u64,
    /// Ordered import and finality events with `record.seq > since_chain_seq`.
    pub entries: Vec<ChainEventRecord>,
    /// Whether additional entries remain after the last entry due to the page cap (`PAGE`).
    pub has_more: bool,
}

impl Operation for ChainEventsRequest {
    type Reply = ChainEventsReply;

    fn into_request(self) -> Request {
        Request::ChainEvents(self)
    }
}

/// Request for `StorageChanges` (unsafe-gated; scans `(after_number + 1)..=to_number` on `to`'s lineage).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StorageChangesRequest {
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Storage key to trace.
    pub key: Vec<u8>,
    /// Exclusive starting block number (`from_meta.number` in `state_queryStorage`).
    pub after_number: u32,
    /// Inclusive ending block hash identifying the queried fork lineage.
    pub to: H256,
    /// Exclusive starting block number for resuming a paged scan.
    pub cursor: Option<u32>,
}

/// Reply for `StorageChanges`. `None` signals incomplete transition coverage (`ControlFlow::Break`).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StorageChangesReply {
    /// `(block_number, value)` pairs for blocks where the key changed.
    pub entries: Vec<(u32, Option<Vec<u8>>)>,
    /// Whether additional changes remain after the last entry.
    pub has_more: bool,
}

impl Operation for StorageChangesRequest {
    type Reply = Option<StorageChangesReply>;

    fn into_request(self) -> Request {
        Request::StorageChanges(self)
    }
}

/// Request for `TransitionKeys`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct TransitionKeysRequest {
    /// Starting block hash.
    pub from: H256,
    /// Target block hash.
    pub to: H256,
    /// Common ancestor block number shared by `from` and `to` (excluded from both paths).
    pub ancestor: u32,
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Required storage key prefix to seek to.
    pub prefix: Vec<u8>,
    /// Exclusive continuation key from the prior page.
    pub cursor: Option<Vec<u8>>,
}

/// Reply for `TransitionKeys`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct TransitionKeysReply {
    /// Distinct keys changed along the route between `from` and `to`.
    pub keys: Vec<Vec<u8>>,
    /// Whether additional keys remain after the last entry.
    pub has_more: bool,
}

impl Operation for TransitionKeysRequest {
    type Reply = Option<TransitionKeysReply>;

    fn into_request(self) -> Request {
        Request::TransitionKeys(self)
    }
}

/// Request for `Header`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct HeaderRequest {
    /// Target block hash or canonical number.
    pub block: BlockId<Block>,
}

impl Operation for HeaderRequest {
    type Reply = Option<Header>;

    fn into_request(self) -> Request {
        Request::Header(self)
    }
}

/// Request for `BlockNumbers`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BlockNumbersRequest {
    /// Up to `PAGE` block hashes to resolve.
    pub hashes: Vec<H256>,
}

impl Operation for BlockNumbersRequest {
    type Reply = Vec<Option<u32>>;

    fn into_request(self) -> Request {
        Request::BlockNumbers(self)
    }
}

/// Request for `BlockHashes`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BlockHashesRequest {
    /// Up to `PAGE` canonical block numbers to resolve.
    pub numbers: Vec<u32>,
}

impl Operation for BlockHashesRequest {
    type Reply = Vec<Option<H256>>;

    fn into_request(self) -> Request {
        Request::BlockHashes(self)
    }
}

/// Request for `BodyRaw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BodyRawRequest {
    /// Block hash whose raw encoded extrinsics are requested.
    pub block: H256,
}

impl Operation for BodyRawRequest {
    type Reply = Option<Vec<Vec<u8>>>;

    fn into_request(self) -> Request {
        Request::BodyRaw(self)
    }
}

/// Request for `Justifications`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct JustificationsRequest {
    /// Block hash whose justifications are requested.
    pub block: H256,
}

impl Operation for JustificationsRequest {
    type Reply = Option<Justifications>;

    fn into_request(self) -> Request {
        Request::Justifications(self)
    }
}

/// Request for `TreeLinks`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct TreeLinksRequest {
    /// `None` queries all unfinalized leaves; `Some(parent)` queries unfinalized children.
    pub parent: Option<H256>,
}

impl Operation for TreeLinksRequest {
    type Reply = Vec<H256>;

    fn into_request(self) -> Request {
        Request::TreeLinks(self)
    }
}

/// Request for `AuxGet`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct AuxGetRequest {
    /// Auxiliary storage key.
    pub key: Vec<u8>,
}

impl Operation for AuxGetRequest {
    type Reply = Option<Vec<u8>>;

    fn into_request(self) -> Request {
        Request::AuxGet(self)
    }
}

/// Request for `EthLookup`, reusing `shukuzo_store::ethereum::{Target, Scope, Lookup}` directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct EthLookupRequest {
    /// Whether `hash` names an Ethereum block or transaction.
    pub target: Target,
    /// Ethereum hash to resolve.
    pub hash: H256,
    /// Whether to search canonical history only or include retained forks.
    pub scope: Scope,
}

impl Operation for EthLookupRequest {
    type Reply = Lookup;

    fn into_request(self) -> Request {
        Request::EthLookup(self)
    }
}

/// Wire subset of `sp_runtime::transaction_validity::TransactionSource` admissible over RPC.
///
/// `InBlock` is unrepresentable on the wire so the serving process cannot bypass external pool checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum WireTransactionSource {
    /// Produced by the local RPC endpoint (e.g. Frontier `eth_sendRawTransaction` parity).
    Local,
    /// Submitted from an external RPC client.
    External,
}

impl TryFrom<TransactionSource> for WireTransactionSource {
    type Error = WirePoolError;

    fn try_from(source: TransactionSource) -> Result<Self, Self::Error> {
        match source {
            TransactionSource::Local => Ok(Self::Local),
            TransactionSource::External => Ok(Self::External),
            TransactionSource::InBlock => Err(WirePoolError::Unactionable),
        }
    }
}

impl From<WireTransactionSource> for TransactionSource {
    fn from(source: WireTransactionSource) -> Self {
        match source {
            WireTransactionSource::Local => Self::Local,
            WireTransactionSource::External => Self::External,
        }
    }
}

/// Request for `PoolSubmit`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolSubmitRequest {
    /// Block hash context for validation.
    pub at: H256,
    /// Origin classification of the transaction.
    pub source: WireTransactionSource,
    /// SCALE-encoded opaque extrinsic bytes.
    pub extrinsic: Vec<u8>,
    /// When `true`, creates a per-transaction status record in the node bounded by pool count and stock's 512-block horizon.
    pub watch: bool,
}

/// Reply for `PoolSubmit` on successful admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct PoolSubmitReply {
    /// Transaction hash assigned by the pool.
    pub hash: H256,
    /// Continuous zero-based status index where this watch begins (`0` for unwatched or first watch).
    pub start_index: u64,
}

impl Operation for PoolSubmitRequest {
    type Reply = PoolSubmitReply;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::PoolSubmit(self)
    }
}

/// Wire mirror of `sc_transaction_pool_api::TransactionStatus<H256, H256>`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum TxStatus {
    /// Transaction is part of the future queue.
    Future,
    /// Transaction is part of the ready queue.
    Ready,
    /// Transaction has been broadcast to the listed peer IDs.
    Broadcast(Vec<String>),
    /// Transaction has been included in a block at `block_index`.
    InBlock((H256, u32)),
    /// The block containing this transaction was retracted.
    Retracted(H256),
    /// Finality did not arrive within the timeout window.
    FinalityTimeout(H256),
    /// Transaction was finalized in the block at `block_index`.
    Finalized((H256, u32)),
    /// Transaction was replaced by another transaction with the same tag.
    Usurped(H256),
    /// Transaction was dropped due to pool limits.
    Dropped,
    /// Transaction is no longer valid in the current state.
    Invalid,
}

impl TxStatus {
    /// Returns `true` when this status ends a transaction's watched lifecycle.
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Finalized(_)
                | Self::FinalityTimeout(_)
                | Self::Usurped(_)
                | Self::Dropped
                | Self::Invalid
        )
    }
}

impl From<TransactionStatus<H256, H256>> for TxStatus {
    fn from(status: TransactionStatus<H256, H256>) -> Self {
        match status {
            TransactionStatus::Future => Self::Future,
            TransactionStatus::Ready => Self::Ready,
            TransactionStatus::Broadcast(peers) => Self::Broadcast(peers),
            TransactionStatus::InBlock((hash, index)) => Self::InBlock((
                hash,
                u32::try_from(index).expect("block extrinsic index fits inside u32"),
            )),
            TransactionStatus::Retracted(hash) => Self::Retracted(hash),
            TransactionStatus::FinalityTimeout(hash) => Self::FinalityTimeout(hash),
            TransactionStatus::Finalized((hash, index)) => Self::Finalized((
                hash,
                u32::try_from(index).expect("finalized block extrinsic index fits inside u32"),
            )),
            TransactionStatus::Usurped(hash) => Self::Usurped(hash),
            TransactionStatus::Dropped => Self::Dropped,
            TransactionStatus::Invalid => Self::Invalid,
        }
    }
}

impl From<TxStatus> for TransactionStatus<H256, H256> {
    fn from(status: TxStatus) -> Self {
        match status {
            TxStatus::Future => Self::Future,
            TxStatus::Ready => Self::Ready,
            TxStatus::Broadcast(peers) => Self::Broadcast(peers),
            TxStatus::InBlock((hash, index)) => Self::InBlock((
                hash,
                usize::try_from(index).expect("block index u32 fits inside usize"),
            )),
            TxStatus::Retracted(hash) => Self::Retracted(hash),
            TxStatus::FinalityTimeout(hash) => Self::FinalityTimeout(hash),
            TxStatus::Finalized((hash, index)) => Self::Finalized((
                hash,
                usize::try_from(index).expect("finalized block index u32 fits inside usize"),
            )),
            TxStatus::Usurped(hash) => Self::Usurped(hash),
            TxStatus::Dropped => Self::Dropped,
            TxStatus::Invalid => Self::Invalid,
        }
    }
}

const _: () = assert!(
    size_of::<TxStatus>() <= 64,
    "TxStatus stays compact inside per-transaction status vectors"
);

/// Outcome for one watched transaction hash queried via `PoolStatuses`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum TxStatusOutcome {
    /// Contiguous status transitions starting at `start_index`.
    Entries {
        /// Monotonic index of the first entry in `statuses` (must not skip past a watcher's cursor).
        start_index: u64,
        /// Contiguous status transitions from `start_index` onward.
        statuses: Vec<TxStatus>,
    },
    /// The node holds no status record for this transaction hash or the requested index was already trimmed.
    Missing,
}

/// Ordered per-transaction status transitions or explicit absence for one watched transaction.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct TxStatusRecord {
    /// Watched transaction hash.
    pub hash: H256,
    /// New contiguous status entries or `Missing` when the node has no record for `hash`.
    pub outcome: TxStatusOutcome,
}

const _: () = assert!(
    size_of::<TxStatusRecord>() <= 80,
    "TxStatusRecord stays compact inside pool status reply vectors"
);

/// Request for `PoolStatuses`, reading per-transaction status records from each watcher's next index.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolStatusesRequest {
    /// Deduplicated `(tx_hash, next_index)` pairs; `next_index` acknowledges earlier statuses so the
    /// node may trim entries `< next_index` and return transitions at indices `>= next_index`.
    pub watches: Vec<(H256, u64)>,
}

/// Reply for `PoolStatuses`.
///
/// Record lifecycle contract:
/// - Created in `N` only by `PoolSubmitRequest { watch: true, .. }`, bounded while pooled by the
///   pool's count and once included by stock's 512-block horizon (`FinalityTimeout`).
/// - Removed in `N` when a `PoolStatuses` reply delivers the transaction's terminal status
///   (`TxStatus::is_terminal()`), and every record is dropped when `S`'s boundary sockets hang up.
/// - Queried hashes with no record in `N` are answered with `TxStatusOutcome::Missing` so `S`
///   closes the watcher cleanly rather than treating absence as "no new transitions yet".
/// - Omitting a hash (or returning empty `statuses`) means the record exists with no new entries.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolStatusesReply {
    /// Per-transaction status outcomes matching requested watches.
    pub records: Vec<TxStatusRecord>,
    /// Whether the node capped `records` before `CALL_BYTES` and additional transitions remain.
    pub has_more: bool,
}

impl Operation for PoolStatusesRequest {
    type Reply = PoolStatusesReply;

    fn into_request(self) -> Request {
        Request::PoolStatuses(self)
    }
}

/// One transaction promoted to the ready queue, carrying the native block context and raw extrinsic
/// needed by Ethereum pending subscriptions and filters without an extra snapshot round-trip.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct ReadyPromotion {
    /// Substrate transaction hash.
    pub hash: H256,
    /// Native block hash at which the transaction was validated as ready.
    pub at: H256,
    /// SCALE-encoded opaque extrinsic bytes.
    pub extrinsic: Vec<u8>,
}

const _: () = assert!(
    size_of::<ReadyPromotion>() <= 96,
    "ReadyPromotion stays compact inside ready promotion vectors"
);

/// Request for `PoolReady`, polling newly-ready transactions from the contiguous ready log.
///
/// `SharedPage::pool_seq` tracks strictly this log's latest 1-based sequence (while watched-tx
/// status appends bump `SharedPage::status_seq` separately).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct PoolReadyRequest {
    /// Exclusive ready-log sequence cursor (`entry.seq > since_seq`).
    pub since_seq: u64,
}

/// Reply for `PoolReady`.
///
/// `seq` is the exclusive resume cursor for the next poll (the sequence of the last returned entry
/// when `has_more` is `true`, or the log's latest sequence when `has_more` is `false`).
/// `earliest_seq` is the lowest retained log sequence, or `seq + 1` when the log is empty.
/// The poller lagged past eviction iff `since_seq + 1 < earliest_seq`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolReadyReply {
    /// Exclusive resume cursor covered by this page (`0` when no entry has ever been written).
    pub seq: u64,
    /// Lowest retained log sequence, or `seq + 1` when the log is empty.
    pub earliest_seq: u64,
    /// Transactions that transitioned to `Ready` with `entry.seq > since_seq`, in log order.
    pub entries: Vec<ReadyPromotion>,
    /// Whether additional ready promotions remain after the last entry due to the call byte cap.
    pub has_more: bool,
}

impl Operation for PoolReadyRequest {
    type Reply = PoolReadyReply;

    fn into_request(self) -> Request {
        Request::PoolReady(self)
    }
}

/// Non-waiting request for the node's current published pool snapshot (`CallLane::Fast`).
///
/// The serving process waits on the shared page's `pool_maintained` wakeup when it needs a
/// specific block before sending this non-waiting read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct PoolSnapshotRequest;

/// One transaction carried inside `PoolSnapshotReply` and `PoolRemove` replies.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PooledTransaction {
    /// Transaction hash.
    pub hash: H256,
    /// SCALE-encoded opaque extrinsic bytes.
    pub extrinsic: Vec<u8>,
    /// Transaction priority.
    pub priority: TransactionPriority,
    /// Remaining longevity in blocks.
    pub longevity: u64,
    /// Tags required before inclusion.
    pub requires: Vec<TransactionTag>,
    /// Tags provided upon inclusion.
    pub provides: Vec<TransactionTag>,
    /// Whether the transaction may be gossiped.
    pub propagate: bool,
    /// Origin classification of the transaction.
    pub source: WireTransactionSource,
}

const _: () = assert!(
    size_of::<PooledTransaction>() <= 160,
    "PooledTransaction stays compact inside pool snapshot vectors"
);

/// Reply for `PoolSnapshot`.
///
/// `ready_revision` matches the shared status page's `ready_revision` for this publication, and
/// `at` names the native block hash at which `ready` was validated (`None` when the pool is parked).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolSnapshotReply {
    /// Shared-page `ready_revision` corresponding to this snapshot.
    pub ready_revision: u64,
    /// Native block hash at which `ready` was validated, or `None` when the pool is parked.
    pub at: Option<H256>,
    /// Ready transactions in dependency/priority order.
    pub ready: Vec<PooledTransaction>,
    /// Future transactions awaiting unsatisfied requirements.
    pub future: Vec<PooledTransaction>,
}

impl Operation for PoolSnapshotRequest {
    type Reply = PoolSnapshotReply;

    fn into_request(self) -> Request {
        Request::PoolSnapshot(self)
    }
}

/// Classification of why a transaction is reported invalid (`TransactionPool::report_invalid`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum InvalidityKind {
    /// `InvalidTransaction::Future` or `InvalidTransaction::Stale`: remove only from fork `at`.
    Momentary,
    /// Permanent invalidity or stop/operator removal: remove from all forks and ban.
    Permanent,
}

/// Request for `PoolRemove` (`TransactionPool::report_invalid`, preserving `at` and momentary vs permanent).
///
/// Allowed under `--rpc-methods=safe` because stock `transaction_v1_stop` is a safe method whose
/// abort path removes and bans via `report_invalid`; `author_removeExtrinsic` enforces `check_if_safe` in `S`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolRemoveRequest {
    /// Optional fork block hash context.
    pub at: Option<H256>,
    /// `(tx_hash, invalidity_kind)` reports; at most `DEFAULT_POOL_COUNT`.
    pub reports: Vec<(H256, InvalidityKind)>,
}

impl Operation for PoolRemoveRequest {
    type Reply = Vec<PooledTransaction>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::PoolRemove(self)
    }
}

/// Lossless mirror of the `sp_blockchain::Error` variants exchanged over the boundary.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum WireBlockchainError {
    /// Runtime/application error message.
    Application(String),
    /// Generic backend error message.
    Backend(String),
    /// State was invalid or unavailable.
    InvalidState,
    /// Runtime `:code` entry is missing in the block's state.
    MissingCode,
    /// Block header was missing.
    MissingHeader(String),
    /// Requested block does not exist.
    UnknownBlock(String),
    /// Runtime version decoding or validation failed.
    VersionInvalid(String),
}

impl WireBlockchainError {
    /// Restores the corresponding `sp_blockchain::Error` variant without wrapping its message.
    pub fn into_sdk_error(self) -> sp_blockchain::Error {
        match self {
            Self::Application(message) => {
                sp_blockchain::Error::Application(Box::new(BoxedMessage(message)))
            }
            Self::Backend(message) => sp_blockchain::Error::Backend(message),
            Self::InvalidState => sp_blockchain::Error::InvalidState,
            Self::MissingCode => sp_blockchain::Error::RuntimeCode("`:code` hash not found"),
            Self::MissingHeader(message) => sp_blockchain::Error::MissingHeader(message),
            Self::UnknownBlock(message) => sp_blockchain::Error::UnknownBlock(message),
            Self::VersionInvalid(message) => sp_blockchain::Error::VersionInvalid(message),
        }
    }
}

impl fmt::Display for WireBlockchainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Application(message) | Self::Backend(message) => f.write_str(message),
            Self::InvalidState => f.write_str("invalid state"),
            Self::MissingCode => f.write_str("Runtime code error: `:code` hash not found"),
            Self::MissingHeader(message) => write!(f, "missing header: {message}"),
            Self::UnknownBlock(message) => write!(f, "unknown block: {message}"),
            Self::VersionInvalid(message) => write!(f, "invalid runtime version: {message}"),
        }
    }
}

impl core::error::Error for WireBlockchainError {}

/// Lossless 11-variant mirror of `sc_transaction_pool_api::error::Error`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum WirePoolError {
    /// Transaction has already been imported.
    AlreadyImported(H256),
    /// Transaction forms a dependency cycle.
    CycleDetected,
    /// Transaction was immediately dropped upon admission.
    ImmediatelyDropped,
    /// Extrinsic failed SCALE decoding or referenced an invalid block ID.
    InvalidBlockId(String),
    /// Transaction validity check returned `InvalidTransaction`.
    InvalidTransaction(InvalidTransaction),
    /// Transaction provided no tags.
    NoTagsProvided,
    /// Pool is not accepting future transactions.
    RejectedFutureTransaction,
    /// Transaction was temporarily banned after a prior failure.
    TemporarilyBanned,
    /// Transaction priority was too low to replace an existing entry.
    TooLowPriority {
        /// Priority of the existing transaction.
        old: TransactionPriority,
        /// Priority of the rejected transaction.
        new: TransactionPriority,
    },
    /// Transaction cannot be propagated while its source forbids local-only transactions.
    Unactionable,
    /// Transaction validity check returned `UnknownTransaction`.
    UnknownTransaction(UnknownTransaction),
}

impl WirePoolError {
    /// Converts this wire error into `sc_transaction_pool_api::error::Error`.
    pub fn into_sdk_error(self) -> sc_transaction_pool_api::error::Error {
        match self {
            Self::AlreadyImported(hash) => {
                sc_transaction_pool_api::error::Error::AlreadyImported(Box::new(hash))
            }
            Self::CycleDetected => sc_transaction_pool_api::error::Error::CycleDetected,
            Self::ImmediatelyDropped => sc_transaction_pool_api::error::Error::ImmediatelyDropped,
            Self::InvalidBlockId(message) => {
                sc_transaction_pool_api::error::Error::InvalidBlockId(message)
            }
            Self::InvalidTransaction(invalid) => {
                sc_transaction_pool_api::error::Error::InvalidTransaction(invalid)
            }
            Self::NoTagsProvided => sc_transaction_pool_api::error::Error::NoTagsProvided,
            Self::RejectedFutureTransaction => {
                sc_transaction_pool_api::error::Error::RejectedFutureTransaction
            }
            Self::TemporarilyBanned => sc_transaction_pool_api::error::Error::TemporarilyBanned,
            Self::TooLowPriority { old, new } => {
                sc_transaction_pool_api::error::Error::TooLowPriority { old, new }
            }
            Self::Unactionable => sc_transaction_pool_api::error::Error::Unactionable,
            Self::UnknownTransaction(unknown) => {
                sc_transaction_pool_api::error::Error::UnknownTransaction(unknown)
            }
        }
    }
}

impl fmt::Display for WirePoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyImported(hash) => write!(f, "transaction {hash:#x} already imported"),
            Self::CycleDetected => f.write_str("transaction dependency cycle detected"),
            Self::ImmediatelyDropped => f.write_str("transaction immediately dropped"),
            Self::InvalidBlockId(message) => write!(f, "invalid block id: {message}"),
            Self::InvalidTransaction(invalid) => {
                write!(f, "invalid transaction: {}", <&str>::from(*invalid))
            }
            Self::NoTagsProvided => f.write_str("transaction provided no tags"),
            Self::RejectedFutureTransaction => {
                f.write_str("pool is not accepting future transactions")
            }
            Self::TemporarilyBanned => f.write_str("transaction temporarily banned"),
            Self::TooLowPriority { old, new } => {
                write!(f, "transaction priority {new} too low to replace {old}")
            }
            Self::Unactionable => f.write_str("transaction is unactionable"),
            Self::UnknownTransaction(unknown) => {
                write!(f, "unknown transaction: {}", <&str>::from(*unknown))
            }
        }
    }
}

impl core::error::Error for WirePoolError {}

/// Wire mirror of `sc_rpc::system::NodeRole`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum WireNodeRole {
    /// Full node.
    Full,
    /// Authority node.
    Authority,
}

impl From<NodeRole> for WireNodeRole {
    fn from(role: NodeRole) -> Self {
        match role {
            NodeRole::Full => Self::Full,
            NodeRole::Authority => Self::Authority,
        }
    }
}

impl From<WireNodeRole> for NodeRole {
    fn from(role: WireNodeRole) -> Self {
        match role {
            WireNodeRole::Full => Self::Full,
            WireNodeRole::Authority => Self::Authority,
        }
    }
}

/// Wire mirror of `sc_rpc::system::PeerInfo<H256, u32>`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PeerRecord {
    /// Peer ID string.
    pub peer_id: String,
    /// Peer role description.
    pub roles: String,
    /// Peer best block hash.
    pub best_hash: H256,
    /// Peer best block number.
    pub best_number: u32,
}

impl From<PeerInfo<H256, u32>> for PeerRecord {
    fn from(info: PeerInfo<H256, u32>) -> Self {
        Self {
            peer_id: info.peer_id,
            roles: info.roles,
            best_hash: info.best_hash,
            best_number: info.best_number,
        }
    }
}

impl From<PeerRecord> for PeerInfo<H256, u32> {
    fn from(info: PeerRecord) -> Self {
        Self {
            peer_id: info.peer_id,
            roles: info.roles,
            best_hash: info.best_hash,
            best_number: info.best_number,
        }
    }
}

/// Request for `system_localPeerId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemLocalPeerIdRequest;

impl Operation for SystemLocalPeerIdRequest {
    type Reply = String;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemLocalPeerId(self)
    }
}

/// Request for `system_localListenAddresses`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemLocalListenAddressesRequest;

impl Operation for SystemLocalListenAddressesRequest {
    type Reply = Vec<String>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemLocalListenAddresses(self)
    }
}

/// Request for `system_peers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemPeersRequest;

impl Operation for SystemPeersRequest {
    type Reply = Vec<PeerRecord>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemPeers(self)
    }
}

/// Request for `system_networkState` JSON bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemNetworkStateRequest;

impl Operation for SystemNetworkStateRequest {
    type Reply = Vec<u8>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemNetworkState(self)
    }
}

/// Request for `system_addReservedPeer` (unsafe-gated).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct SystemAddReservedPeerRequest {
    /// Multiaddr of the reserved peer to add.
    pub peer: String,
}

impl Operation for SystemAddReservedPeerRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemAddReservedPeer(self)
    }
}

/// Request for `system_removeReservedPeer` (unsafe-gated).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct SystemRemoveReservedPeerRequest {
    /// Peer ID string of the reserved peer to remove.
    pub peer: String,
}

impl Operation for SystemRemoveReservedPeerRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemRemoveReservedPeer(self)
    }
}

/// Request for `system_nodeRoles`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemNodeRolesRequest;

impl Operation for SystemNodeRolesRequest {
    type Reply = Vec<WireNodeRole>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemNodeRoles(self)
    }
}

/// Request for `system_syncState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemSyncStateRequest;

/// Reply for `system_syncState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemSyncStateReply {
    /// Starting block height when sync began.
    pub starting_block: u32,
    /// Current best block height.
    pub current_block: u32,
    /// Highest block reported by peers.
    pub highest_block: u32,
}

impl From<&SyncState<u32>> for SystemSyncStateReply {
    fn from(state: &SyncState<u32>) -> Self {
        Self {
            starting_block: state.starting_block,
            current_block: state.current_block,
            highest_block: state.highest_block,
        }
    }
}

impl From<SystemSyncStateReply> for SyncState<u32> {
    fn from(reply: SystemSyncStateReply) -> Self {
        Self {
            starting_block: reply.starting_block,
            current_block: reply.current_block,
            highest_block: reply.highest_block,
        }
    }
}

impl Operation for SystemSyncStateRequest {
    type Reply = SystemSyncStateReply;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemSyncState(self)
    }
}

/// Request for `system_addLogFilter` (unsafe-gated).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct SystemAddLogFilterRequest {
    /// Tracing filter directives string.
    pub directives: String,
}

impl Operation for SystemAddLogFilterRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemAddLogFilter(self)
    }
}

/// Request for `system_resetLogFilter` (unsafe-gated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemResetLogFilterRequest;

impl Operation for SystemResetLogFilterRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemResetLogFilter(self)
    }
}

/// Request for `system_reservedPeers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct SystemReservedPeersRequest;

impl Operation for SystemReservedPeersRequest {
    type Reply = Vec<String>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::SystemReservedPeers(self)
    }
}

/// Errors returned by system peer/filter mutations.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum SystemError {
    /// Supplied multiaddr or peer ID was invalid.
    InvalidAddress(String),
    /// Node rejected the system operation.
    Rejected(String),
}

impl fmt::Display for SystemError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidAddress(message) => write!(f, "invalid peer address: {message}"),
            Self::Rejected(message) => f.write_str(message),
        }
    }
}

impl core::error::Error for SystemError {}

/// Request for `NodeStatus`, returning JSON-encoded `sc_informant::rpc::Response`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct NodeStatusRequest;

impl Operation for NodeStatusRequest {
    type Reply = Vec<u8>;

    fn into_request(self) -> Request {
        Request::NodeStatus(self)
    }
}

/// Request for `MetricsGather`, streaming Prometheus exposition text from the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct MetricsGatherRequest;

impl Operation for MetricsGatherRequest {
    type Reply = Vec<u8>;

    fn into_request(self) -> Request {
        Request::MetricsGather(self)
    }
}

/// Request for `FlightExec`, opened exclusively via `BoundaryClient::open_flight`.
///
/// The request holds its Flight-lane socket for the statement's entire life: Reply 1 carries
/// `FlightExecReply` plus the worker `UnixStream` FD (or `Err(WireError)` with no FD), and
/// Reply 2 carries `FlightEnding` when the worker exits or is cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct FlightExecRequest {
    /// Optional requested block; `None` selects the latest finalized head.
    pub head: Option<BlockId<Block>>,
}

/// Reply 1 payload for `FlightExec`, always followed by the worker `UnixStream` FD via `SCM_RIGHTS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct FlightExecReply {
    /// Selected finalized head `(number, hash)`.
    pub head: (u32, H256),
}

/// Wire mirror of `shukuzo_workers::pool::Refusal` carrying the four ledger figures at first refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct WireRefusal {
    /// Additional writable memory bytes the worker needed above its current limit.
    pub asked_bytes: u64,
    /// Writable memory limit the statement had reached.
    pub limit_bytes: u64,
    /// Query memory free in the pool at that moment.
    pub free_bytes: u64,
    /// Total query budget.
    pub query_memory: u64,
}

impl From<shukuzo_workers::pool::Refusal> for WireRefusal {
    fn from(refusal: shukuzo_workers::pool::Refusal) -> Self {
        Self {
            asked_bytes: u64::try_from(refusal.asked_bytes)
                .expect("refusal asked bytes fit in u64"),
            limit_bytes: u64::try_from(refusal.limit_bytes)
                .expect("refusal limit bytes fit in u64"),
            free_bytes: u64::try_from(refusal.free_bytes).expect("refusal free bytes fit in u64"),
            query_memory: u64::try_from(refusal.query_memory)
                .expect("refusal query memory fits in u64"),
        }
    }
}

/// How a SQL worker process terminated, preserving `EXIT_ALLOCATION` (`ResourceExhausted`),
/// stack-limit (`InvalidArgument`), and serving-priority preemption semantics across the boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum FlightExit {
    /// Worker exited with a POSIX status code (e.g. `0` or `shukuzo_allocator::EXIT_ALLOCATION`).
    Exited(i32),
    /// Worker was terminated by a POSIX signal (e.g. stack overflow `SIGSEGV`/`SIGBUS`).
    Signaled(i32),
    /// Worker was preempted as the youngest statement so the serving process could grow its limit.
    Preempted,
    /// Worker ended because the zygote stopped without a raw exit status.
    Stopped,
}

/// Reply 2 payload sent on a leased Flight socket after the worker terminates or is cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct FlightEnding {
    /// Raw worker termination classification.
    pub exit: FlightExit,
    /// Exact 4-figure query-memory refusal ledger when memory exhaustion occurred.
    pub refusal: Option<WireRefusal>,
}

/// Cryptographic key schemes supported for keystore generation and signing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum KeyScheme {
    /// Schnorrkel / Ristretto255 (`sr25519`).
    Sr25519,
    /// Edwards25519 (`ed25519`).
    Ed25519,
    /// Secp256k1 ECDSA (`ecdsa`).
    Ecdsa,
}

/// Request to list public keys for one `(scheme, key_type)` (unsafe-gated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct KeystorePublicKeysRequest {
    /// Cryptographic key scheme.
    pub scheme: KeyScheme,
    /// 4-byte Substrate `KeyTypeId`.
    pub key_type: [u8; KEY_TYPE_BYTES],
}

impl Operation for KeystorePublicKeysRequest {
    type Reply = Vec<Vec<u8>>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::KeystorePublicKeys(self)
    }
}

/// Request to list all raw public keys for one `KeyTypeId` across schemes (unsafe-gated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct KeystoreRawKeysRequest {
    /// 4-byte Substrate `KeyTypeId`.
    pub key_type: [u8; KEY_TYPE_BYTES],
}

impl Operation for KeystoreRawKeysRequest {
    type Reply = Vec<Vec<u8>>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::KeystoreRawKeys(self)
    }
}

/// Request to generate a new keypair for `(scheme, key_type)` (unsafe-gated).
#[clippy::has_significant_drop]
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct KeystoreGenerateNewRequest {
    /// Cryptographic key scheme.
    pub scheme: KeyScheme,
    /// 4-byte Substrate `KeyTypeId`.
    pub key_type: [u8; KEY_TYPE_BYTES],
    /// Optional secret URI seed.
    pub seed: Option<String>,
}

impl Operation for KeystoreGenerateNewRequest {
    type Reply = Vec<u8>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::KeystoreGenerateNew(self)
    }
}

impl Drop for KeystoreGenerateNewRequest {
    fn drop(&mut self) {
        self.seed.zeroize();
    }
}

/// Request to sign `message` with `(scheme, key_type, public)` (unsafe-gated).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct KeystoreSignRequest {
    /// Cryptographic key scheme.
    pub scheme: KeyScheme,
    /// 4-byte Substrate `KeyTypeId`.
    pub key_type: [u8; KEY_TYPE_BYTES],
    /// Public key bytes.
    pub public: Vec<u8>,
    /// Message bytes to sign.
    pub message: Vec<u8>,
    /// When `true` for ECDSA, signs the pre-hashed 32-byte digest directly.
    pub prehashed: bool,
}

impl Operation for KeystoreSignRequest {
    type Reply = Option<Vec<u8>>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::KeystoreSign(self)
    }
}

/// Request to insert one `(key_type, suri, public)` key into the node's keystore (unsafe-gated).
#[clippy::has_significant_drop]
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct KeystoreInsertRequest {
    /// 4-byte Substrate `KeyTypeId`.
    pub key_type: [u8; KEY_TYPE_BYTES],
    /// Secret URI.
    pub suri: String,
    /// Public key bytes.
    pub public: Vec<u8>,
}

impl Operation for KeystoreInsertRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::KeystoreInsert(self)
    }
}

impl Drop for KeystoreInsertRequest {
    fn drop(&mut self) {
        self.suri.zeroize();
    }
}

/// Request to check whether all `(public, key_type)` pairs exist in the keystore (unsafe-gated).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct KeystoreHasKeysRequest {
    /// `(public_key_bytes, key_type_id)` pairs.
    pub keys: Vec<(Vec<u8>, [u8; KEY_TYPE_BYTES])>,
}

impl Operation for KeystoreHasKeysRequest {
    type Reply = bool;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::KeystoreHasKeys(self)
    }
}

/// Lossless mirror of `sp_keystore::Error`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum KeystoreError {
    /// Internal keystore failure message.
    Internal(String),
    /// Input or key validation failed.
    InvalidInput(String),
    /// Key type is not supported.
    KeyNotSupported([u8; KEY_TYPE_BYTES]),
    /// Requested operation is unavailable.
    Unavailable,
}

impl KeystoreError {
    /// Converts this wire error into the SDK's `sp_keystore::Error`.
    pub fn into_keystore_error(self) -> sp_keystore::Error {
        match self {
            Self::Internal(message) => sp_keystore::Error::Other(message),
            Self::InvalidInput(message) => sp_keystore::Error::ValidationError(message),
            Self::KeyNotSupported(id) => {
                sp_keystore::Error::KeyNotSupported(sp_core::crypto::KeyTypeId(id))
            }
            Self::Unavailable => sp_keystore::Error::Unavailable,
        }
    }
}

impl fmt::Display for KeystoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Internal(message) | Self::InvalidInput(message) => f.write_str(message),
            Self::KeyNotSupported([first, second, third, fourth]) => {
                write!(f, "unsupported key type {first:02x}{second:02x}{third:02x}{fourth:02x}")
            }
            Self::Unavailable => f.write_str("keystore operation unavailable"),
        }
    }
}

impl core::error::Error for KeystoreError {}

/// Request for `PqGenerateKeys`.
#[clippy::has_significant_drop]
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PqGenerateKeysRequest {
    /// Optional secret URI.
    pub suri: Option<String>,
    /// Post-quantum consensus scheme (`ml-dsa-44`, `ml-dsa-65`, `ml-dsa-87`, or `slh-dsa-shake-128s`).
    pub scheme: ConsensusSchemeId,
    /// 32-byte account identifier bound into the post-quantum proof.
    pub account: [u8; ACCOUNT_BYTES],
}

impl Operation for PqGenerateKeysRequest {
    type Reply = Vec<u8>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::PqGenerateKeys(self)
    }
}

impl Drop for PqGenerateKeysRequest {
    fn drop(&mut self) {
        self.suri.zeroize();
    }
}

/// Request for `BabeEpochAuthorship`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BabeEpochAuthorshipRequest {
    /// Best block hash (identifies the chain head and its block number).
    pub best: H256,
    /// Starting slot of the current epoch computed by `BabeApi::current_epoch_start` in `S`.
    pub epoch_start: u64,
}

/// Per-authority claimed slot summary returned by `BabeEpochAuthorship`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BabeClaim {
    /// Claimed primary slots.
    pub primary: Vec<u64>,
    /// Claimed secondary plain slots.
    pub secondary: Vec<u64>,
    /// Claimed secondary VRF slots.
    pub secondary_vrf: Vec<u64>,
}

impl Operation for BabeEpochAuthorshipRequest {
    type Reply = Vec<(AuthorityId, BabeClaim)>;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::BabeEpochAuthorship(self)
    }
}

/// Structured error returned by `BabeEpochAuthorship`, preserving stock JSON-RPC error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum WireBabeError {
    /// Epoch data could not be read (JSON-RPC code 9002).
    MissingEpoch,
    /// Epoch slot range overflows `u64` (JSON-RPC code 9004).
    SlotOverflow,
    /// Active consensus engine is not BABE (JSON-RPC `MethodNotFound`).
    UnsupportedConsensus,
}

impl fmt::Display for WireBabeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingEpoch => f.write_str("Failed to fetch epoch data"),
            Self::SlotOverflow => {
                f.write_str("babe_epochAuthorship epoch slot range overflows u64")
            }
            Self::UnsupportedConsensus => f.write_str("BABE authorship unsupported on this chain"),
        }
    }
}

impl core::error::Error for WireBabeError {}

/// Request mirroring `EngineCommand::SealNewBlock` (gated by `--sealing`, not `UnsafeGate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct ManualSealCreateBlockRequest {
    /// Create an empty block when the transaction pool is empty.
    pub create_empty: bool,
    /// Immediately finalize the newly sealed block.
    pub finalize: bool,
    /// Optional explicit parent block hash.
    pub parent_hash: Option<H256>,
}

/// Request mirroring `EngineCommand::FinalizeBlock` (gated by `--sealing`, not `UnsafeGate`).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct ManualSealFinalizeBlockRequest {
    /// Target block hash to finalize.
    pub hash: H256,
    /// Optional encoded finality justification bytes.
    pub justification: Option<Vec<u8>>,
}

/// Bitmasks for `WireImportedAux::flags`.
const AUX_HEADER_ONLY: u8 = 0x01;
const AUX_CLEAR_JUSTIFICATION_REQUESTS: u8 = 0x02;
const AUX_NEEDS_JUSTIFICATION: u8 = 0x04;
const AUX_BAD_JUSTIFICATION: u8 = 0x08;
const AUX_IS_NEW_BEST: u8 = 0x10;

/// Wire mirror of `sc_consensus::ImportedAux`, bit-packed in one byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct WireImportedAux {
    /// Bit 0: `header_only`, bit 1: `clear_justification_requests`, bit 2: `needs_justification`,
    /// bit 3: `bad_justification`, bit 4: `is_new_best`.
    pub flags: u8,
}

impl From<ImportedAux> for WireImportedAux {
    fn from(aux: ImportedAux) -> Self {
        let mut flags: u8 = 0;
        if aux.header_only {
            flags |= AUX_HEADER_ONLY;
        }
        if aux.clear_justification_requests {
            flags |= AUX_CLEAR_JUSTIFICATION_REQUESTS;
        }
        if aux.needs_justification {
            flags |= AUX_NEEDS_JUSTIFICATION;
        }
        if aux.bad_justification {
            flags |= AUX_BAD_JUSTIFICATION;
        }
        if aux.is_new_best {
            flags |= AUX_IS_NEW_BEST;
        }
        Self { flags }
    }
}

impl From<WireImportedAux> for ImportedAux {
    fn from(aux: WireImportedAux) -> Self {
        Self {
            header_only: (aux.flags & AUX_HEADER_ONLY) != 0,
            clear_justification_requests: (aux.flags & AUX_CLEAR_JUSTIFICATION_REQUESTS) != 0,
            needs_justification: (aux.flags & AUX_NEEDS_JUSTIFICATION) != 0,
            bad_justification: (aux.flags & AUX_BAD_JUSTIFICATION) != 0,
            is_new_best: (aux.flags & AUX_IS_NEW_BEST) != 0,
        }
    }
}

/// Wire mirror of `sc_consensus::ImportResult`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum WireImportResult {
    /// Block imported with auxiliary flags.
    Imported(WireImportedAux),
    /// Block was already in the chain.
    AlreadyInChain,
    /// Block or parent is known bad.
    KnownBad,
    /// Parent block is unknown.
    UnknownParent,
    /// Parent state is missing.
    MissingState,
}

impl From<ImportResult> for WireImportResult {
    fn from(result: ImportResult) -> Self {
        match result {
            ImportResult::Imported(aux) => Self::Imported(WireImportedAux::from(aux)),
            ImportResult::AlreadyInChain => Self::AlreadyInChain,
            ImportResult::KnownBad => Self::KnownBad,
            ImportResult::UnknownParent => Self::UnknownParent,
            ImportResult::MissingState => Self::MissingState,
        }
    }
}

impl From<WireImportResult> for ImportResult {
    fn from(result: WireImportResult) -> Self {
        match result {
            WireImportResult::Imported(aux) => Self::Imported(ImportedAux::from(aux)),
            WireImportResult::AlreadyInChain => Self::AlreadyInChain,
            WireImportResult::KnownBad => Self::KnownBad,
            WireImportResult::UnknownParent => Self::UnknownParent,
            WireImportResult::MissingState => Self::MissingState,
        }
    }
}

impl fmt::Display for WireImportResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Imported(_) => f.write_str("imported"),
            Self::AlreadyInChain => f.write_str("already in chain"),
            Self::KnownBad => f.write_str("known bad"),
            Self::UnknownParent => f.write_str("unknown parent"),
            Self::MissingState => f.write_str("missing state"),
        }
    }
}

/// Wire mirror of `sc_consensus_manual_seal::CreatedBlock<H256>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct WireCreatedBlock {
    /// Hash of the newly created block.
    pub hash: H256,
    /// Auxiliary import flags.
    pub aux: WireImportedAux,
    /// Uncompacted storage proof size (`0` when no proof was built).
    pub proof_size: u64,
}

impl From<CreatedBlock<H256>> for WireCreatedBlock {
    fn from(created: CreatedBlock<H256>) -> Self {
        Self {
            hash: created.hash,
            aux: WireImportedAux::from(created.aux),
            proof_size: u64::try_from(created.proof_size)
                .expect("created block proof size fits inside u64"),
        }
    }
}

impl From<WireCreatedBlock> for CreatedBlock<H256> {
    fn from(created: WireCreatedBlock) -> Self {
        Self {
            hash: created.hash,
            aux: ImportedAux::from(created.aux),
            proof_size: usize::try_from(created.proof_size).unwrap_or(usize::MAX),
        }
    }
}

impl Operation for ManualSealCreateBlockRequest {
    type Reply = WireCreatedBlock;
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::ManualSealCreateBlock(self)
    }
}

impl Operation for ManualSealFinalizeBlockRequest {
    type Reply = ();
    const LANE: CallLane = CallLane::Control;

    fn into_request(self) -> Request {
        Request::ManualSealFinalizeBlock(self)
    }
}

/// Lossless mirror of `sc_consensus_manual_seal::Error` preserving stock JSON-RPC error codes.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum ManualSealError {
    /// Block import rejected the block (JSON-RPC code 11000).
    BlockImport(WireImportResult),
    /// Parent or target block was not found (JSON-RPC code 13000).
    BlockNotFound(String),
    /// Blockchain/finalization error (JSON-RPC code 16000).
    Blockchain(WireBlockchainError),
    /// Consensus engine error (JSON-RPC code 14000).
    Consensus(String),
    /// Pool is empty and `create_empty` was false (JSON-RPC code 12000).
    EmptyTransactionPool,
    /// Inherents creation error (JSON-RPC code 15000).
    Inherent(String),
    /// String error message (JSON-RPC code 1000).
    Message(String),
    /// Manual seal task is shutting down (JSON-RPC code 10000).
    ShuttingDown,
}

impl ManualSealError {
    /// Converts this wire error back into `sc_consensus_manual_seal::Error` preserving error codes.
    pub fn into_sdk_error(self) -> sc_consensus_manual_seal::Error {
        match self {
            Self::BlockImport(result) => {
                sc_consensus_manual_seal::Error::BlockImportError(ImportResult::from(result))
            }
            Self::BlockNotFound(message) => sc_consensus_manual_seal::Error::BlockNotFound(message),
            Self::Blockchain(error) => {
                sc_consensus_manual_seal::Error::BlockchainError(error.into_sdk_error())
            }
            Self::Consensus(message) => sc_consensus_manual_seal::Error::ConsensusError(
                sp_consensus::Error::Other(Box::new(BoxedMessage(message))),
            ),
            Self::EmptyTransactionPool => sc_consensus_manual_seal::Error::EmptyTransactionPool,
            Self::Inherent(message) => sc_consensus_manual_seal::Error::InherentError(
                sp_inherents::Error::Application(Box::new(BoxedMessage(message))),
            ),
            Self::Message(message) => sc_consensus_manual_seal::Error::StringError(message),
            Self::ShuttingDown => {
                sc_consensus_manual_seal::Error::Canceled(futures::channel::oneshot::Canceled)
            }
        }
    }
}

impl fmt::Display for ManualSealError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BlockImport(result) => write!(f, "block import rejected: {result}"),
            Self::BlockNotFound(message) => write!(f, "block not found: {message}"),
            Self::Blockchain(error) => write!(f, "blockchain error: {error}"),
            Self::Consensus(message) => write!(f, "consensus error: {message}"),
            Self::EmptyTransactionPool => f.write_str("transaction pool is empty"),
            Self::Inherent(message) => write!(f, "inherent error: {message}"),
            Self::Message(message) => f.write_str(message),
            Self::ShuttingDown => f.write_str("manual seal engine shutting down"),
        }
    }
}

impl core::error::Error for ManualSealError {}

/// Structured error sent by the node inside a wire `ERROR` frame.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum WireError {
    /// Structured BABE epoch authorship error preserving JSON-RPC codes.
    Babe(WireBabeError),
    /// Structured blockchain error preserving SDK error variant text.
    Blockchain(WireBlockchainError),
    /// Flight SQL publication has no finalized head yet (`FlightExec` attaches no FD).
    EmptyPublication,
    /// Queued `FlightExec` admission was withdrawn because `FLIGHT_CANCEL_PREFIX` arrived before Reply 1.
    FlightCancelled,
    /// Compiled runtime form is not yet on disk; the node queued compilation once on its
    /// `"runtime-forms"` thread and will bump `SharedPage::forms_seq` on completion or failure.
    FormPending,
    /// Uncategorized internal node failure.
    Internal(String),
    /// Background compilation of the requested runtime form failed on the node's `"runtime-forms"` thread.
    InvalidForm(String),
    /// Request violated a wire count or format bound.
    InvalidRequest(String),
    /// Structured keystore error.
    Keystore(KeystoreError),
    /// Serving the request exceeded the per-call `CALL_BYTES` node memory allowance.
    Limit,
    /// Structured manual-seal error preserving stock JSON-RPC error codes.
    ManualSeal(ManualSealError),
    /// Structured transaction-pool admission or validation error.
    Pool(WirePoolError),
    /// State for the requested block has already been pruned or discarded.
    StateDiscarded {
        /// Hash of the block whose state is unavailable.
        hash: H256,
    },
    /// Structured `system_*` mutation error.
    System(SystemError),
    /// Request required unsafe privileges while the listener gate disallowed them.
    UnsafeDenied,
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Babe(error) => write!(f, "{error}"),
            Self::Blockchain(error) => write!(f, "{error}"),
            Self::EmptyPublication => f.write_str("no finalized publication available yet"),
            Self::FlightCancelled => {
                f.write_str("queued Flight statement was cancelled before admission")
            }
            Self::FormPending => f.write_str("compiled runtime form is not yet ready"),
            Self::Internal(message) => write!(f, "node internal error: {message}"),
            Self::InvalidForm(message) => write!(f, "runtime form compilation failed: {message}"),
            Self::InvalidRequest(message) => write!(f, "invalid boundary request: {message}"),
            Self::Keystore(error) => write!(f, "{error}"),
            Self::Limit => f.write_str("node call memory limit exceeded"),
            Self::ManualSeal(error) => write!(f, "{error}"),
            Self::Pool(error) => write!(f, "{error}"),
            Self::StateDiscarded { hash } => write!(f, "State already discarded for {hash:#x}"),
            Self::System(error) => write!(f, "{error}"),
            Self::UnsafeDenied => f.write_str("RPC call is unsafe to be called externally"),
        }
    }
}

impl core::error::Error for WireError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Babe(error) => Some(error),
            Self::Blockchain(error) => Some(error),
            Self::Keystore(error) => Some(error),
            Self::ManualSeal(error) => Some(error),
            Self::Pool(error) => Some(error),
            Self::System(error) => Some(error),
            Self::EmptyPublication
            | Self::FlightCancelled
            | Self::FormPending
            | Self::Internal(_)
            | Self::InvalidForm(_)
            | Self::InvalidRequest(_)
            | Self::Limit
            | Self::StateDiscarded { hash: _ }
            | Self::UnsafeDenied => None,
        }
    }
}
