//! Typed boundary request and reply schema between node and serving process.

use core::fmt;

use parity_scale_codec::{Decode, Encode};
use sc_transaction_pool_api::TransactionStatus;
use shukuzo_core::block::{Block, Header};
use shukuzo_store::ethereum::{Lookup, Scope, Target};
use shukuzo_store::runtime::{Call, RecordedVersion};
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_core::crypto::Zeroize as _;
use sp_runtime::Justifications;
use sp_runtime::generic::BlockId;
use sp_runtime::transaction_validity::{
    InvalidTransaction, TransactionPriority, TransactionSource, TransactionTag,
    TransactionValidityError, UnknownTransaction,
};

use crate::boundary::CallLane;
use crate::rpc::eth::logs::filter::Bloom;

/// Length in bytes of a runtime code hash.
pub const CODE_HASH_BYTES: usize = 32;

/// Pairs one non-descriptor boundary operation with its exact SCALE reply type and lane.
pub trait Operation: Sized {
    /// Reply payload encoded by the node on success.
    type Reply: Decode + Encode;

    /// Concurrency lane isolating this operation class.
    const LANE: CallLane = CallLane::Fast;

    /// Wraps this operation into its [`Request`] variant.
    const REQUEST: fn(Self) -> Request;
}

/// All operations the serving process may request from the node over the boundary socket.
#[derive(Debug, PartialEq, Eq, Decode, Encode)]
pub enum Request {
    /// Fetch runtime code hash, state root, and recorded version for a block (no FD).
    StateCode(StateCodeRequest),
    /// Fetch the compiled `FormFile` descriptor for `code_hash`, or `WireError::FormPending` (never waits).
    StateForm(StateFormRequest),
    /// Read the recorded response of one runtime metadata call.
    RuntimeResponse(RuntimeResponseRequest),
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
    /// Bounded page of historical changes for one storage key over a block range.
    StorageChanges(StorageChangesRequest),
    /// Bounded page of keys differing between two blocks sharing a common ancestor.
    TransitionKeys(TransitionKeysRequest),
    /// Read a block header by hash.
    Header(HeaderRequest),
    /// Resolve one block hash to its block number.
    BlockNumber(BlockNumberRequest),
    /// Resolve one canonical block number to its block hash.
    BlockHash(BlockHashRequest),
    /// Name the blocks between a block and the finalized chain.
    Branch(BranchRequest),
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
    /// Execute one node-owned service method on N's `Methods` table.
    ServiceCall(ServiceCallRequest),
    /// Gather Prometheus exposition bytes from the node's registry.
    MetricsGather(MetricsGatherRequest),
    /// Open one leased Flight SQL statement on the Flight lane (Reply 1 = head + FD, Reply 2 = `FlightEnding`).
    FlightExec(FlightExecRequest),
    /// Batched point read of top-level or child storage values at one block.
    StateGetBatch(StateGetBatchRequest),
    /// The trie nodes that prove a batch of top-level or child storage values.
    StateProof(StateProofRequest),
    /// One step over the values under a prefix, answering their total length.
    StateSize(StateSizeRequest),
    /// One step over the finalized Ethereum blocks that may hold a log of a filter.
    EthLogs(EthLogsRequest),
}

/// What was read at one block, with the block's number where the block is finalized.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct ReadAt<T> {
    /// The number of the finalized block, or none for a block above the finalized head.
    pub finalized: Option<u32>,
    /// The value read.
    pub value: T,
}

/// Request for `StateCode` (non-descriptor read on `CallLane::Fast`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct StateCodeRequest {
    /// Target block hash.
    pub block: H256,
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
    type Reply = ReadAt<StateCodeReply>;
    const REQUEST: fn(Self) -> Request = Request::StateCode;
}

/// Non-waiting request for a compiled runtime `FormFile` descriptor by `code_hash`.
///
/// On `Ok(())`, the node unconditionally attaches the read-only `FormFile` FD via `SCM_RIGHTS`.
/// If the form is not yet compiled on disk, the node queues compilation once on its background
/// `nice +10` `"runtime-forms"` thread (bumping `SharedPage::forms_seq` on completion or failure)
/// and immediately replies `Err(WireError::FormPending)` with no FD. If background compilation
/// failed for `code_hash`, the next `StateForm` replies `Err(WireError::InvalidForm(..))`, or
/// `Err(WireError::Blockchain(WireBlockchainError::VersionInvalid(..)))` for code the workers cannot run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct StateFormRequest {
    /// BLAKE2-256 content hash of the runtime code returned by `StateCode`.
    pub code_hash: [u8; CODE_HASH_BYTES],
}

/// Request for `RuntimeResponse`, which executes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct RuntimeResponseRequest {
    /// Content hash of the runtime code returned by `StateCode`.
    pub code_hash: [u8; CODE_HASH_BYTES],
    /// The call whose response is read.
    pub call: Call,
}

impl Operation for RuntimeResponseRequest {
    type Reply = Option<Vec<u8>>;
    const REQUEST: fn(Self) -> Request = Request::RuntimeResponse;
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
    type Reply = ReadAt<Option<Vec<u8>>>;
    const REQUEST: fn(Self) -> Request = Request::StateGet;
}

/// Request for `StateGetBatch`, reading multiple top-level or child storage keys at one block.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateGetBatchRequest {
    /// Block hash to read state at.
    pub block: H256,
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Ordered storage keys to read.
    pub keys: Vec<Vec<u8>>,
}

impl Operation for StateGetBatchRequest {
    type Reply = ReadAt<Vec<Option<Vec<u8>>>>;
    const REQUEST: fn(Self) -> Request = Request::StateGetBatch;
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
    const REQUEST: fn(Self) -> Request = Request::StateHash;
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
    /// Maximum encoded byte budget for this page (capped by `FRAME_BYTES`, except a single oversized value up to `CALL_BYTES`; `0` returns one entry).
    pub max_bytes: u32,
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
    const REQUEST: fn(Self) -> Request = Request::StatePage;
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
    const REQUEST: fn(Self) -> Request = Request::StateNode;
}

/// Request for `StateProof`, returning the encoded trie nodes between the state root and `keys`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateProofRequest {
    /// Block hash to prove state at.
    pub block: H256,
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Storage keys to prove, held or absent.
    pub keys: Vec<Vec<u8>>,
}

impl Operation for StateProofRequest {
    type Reply = Vec<Vec<u8>>;
    const REQUEST: fn(Self) -> Request = Request::StateProof;
}

/// Request for `StateSize`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateSizeRequest {
    /// Block hash to read state at.
    pub block: H256,
    /// Prefix of the keys whose values are counted.
    pub prefix: Vec<u8>,
    /// First key of this step; keys before the prefix start at the prefix.
    pub start: Vec<u8>,
}

/// Reply for `StateSize`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StateSizeReply {
    /// Bytes of the values this step counted.
    pub bytes: u64,
    /// The key the next step starts at, or none after the last.
    pub next: Option<Vec<u8>>,
}

impl Operation for StateSizeRequest {
    type Reply = StateSizeReply;
    const REQUEST: fn(Self) -> Request = Request::StateSize;
}

/// One step over the finalized blocks `first..=last`, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct EthLogsRequest {
    /// First block of this step.
    pub first: u32,
    /// Last block of the range.
    pub last: u32,
    /// What a block's logs bloom has to admit.
    pub bloom: Bloom,
}

/// Reply for `EthLogs`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct EthLogsReply {
    /// The blocks whose logs bloom has a log and admits the filter's.
    pub blocks: Vec<H256>,
    /// The block the next step starts at, or none after the last.
    pub next: Option<u32>,
}

impl Operation for EthLogsRequest {
    /// None where the node's history does not cover the range.
    type Reply = Option<EthLogsReply>;
    const REQUEST: fn(Self) -> Request = Request::EthLogs;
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
    const REQUEST: fn(Self) -> Request = Request::HaveState;
}

/// Request for `BlockChanges`, paged by key cursor so blocks larger than `CALL_BYTES` never fail with `Limit`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BlockChangesRequest {
    /// Imported block hash whose storage changes are requested.
    pub block: H256,
    /// The last key of the previous page (`None` starts at the beginning).
    pub after: Option<Vec<u8>>,
}

/// Reply for `BlockChanges`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BlockChangesReply {
    /// Top-level storage mutations in this page.
    pub top: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// Whether the block has more of them after this page.
    pub has_more: bool,
}

impl Operation for BlockChangesRequest {
    type Reply = BlockChangesReply;
    const REQUEST: fn(Self) -> Request = Request::BlockChanges;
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
    /// The hash of the block's `:code`, unless its state was finalized or dropped by then.
    pub code_hash: Option<H256>,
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
    const REQUEST: fn(Self) -> Request = Request::ChainEvents;
}

/// Request for `StorageChanges`: the writes in the blocks `first..=last` on the lineage of `to`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StorageChangesRequest {
    /// Optional default child storage key.
    pub child: Option<Vec<u8>>,
    /// Storage key to trace.
    pub key: Vec<u8>,
    /// The first block of the scan.
    pub first: u32,
    /// The last block of the scan, at or below `to`.
    pub last: u32,
    /// The block whose lineage is scanned.
    pub to: H256,
}

/// A write of a storage key, and the value it left.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StorageWrite {
    /// The number of the block that wrote it.
    pub number: u32,
    /// The hash of that block.
    pub block: H256,
    /// The value after the block, or `None` where it deleted the key.
    pub value: Option<Vec<u8>>,
}

const _: () = assert!(
    size_of::<StorageWrite>() <= 64,
    "StorageWrite stays compact inside storage changes vectors"
);

/// Reply for `StorageChanges`. `None` signals incomplete transition coverage (`ControlFlow::Break`).
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct StorageChangesReply {
    /// The writes of the key, oldest first.
    pub entries: Vec<StorageWrite>,
    /// Whether additional changes remain after the last entry.
    pub has_more: bool,
}

impl Operation for StorageChangesRequest {
    type Reply = Option<StorageChangesReply>;
    const REQUEST: fn(Self) -> Request = Request::StorageChanges;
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
    const REQUEST: fn(Self) -> Request = Request::TransitionKeys;
}

/// Request for `Header`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct HeaderRequest {
    /// Target block hash.
    pub block: H256,
}

impl Operation for HeaderRequest {
    type Reply = ReadAt<Option<Header>>;
    const REQUEST: fn(Self) -> Request = Request::Header;
}

/// Request for `BlockNumber`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BlockNumberRequest {
    /// Block hash to resolve.
    pub hash: H256,
}

impl Operation for BlockNumberRequest {
    type Reply = Option<u32>;
    const REQUEST: fn(Self) -> Request = Request::BlockNumber;
}

/// Request for `BlockHash`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BlockHashRequest {
    /// Canonical block number to resolve.
    pub number: u32,
}

impl Operation for BlockHashRequest {
    type Reply = Option<H256>;
    const REQUEST: fn(Self) -> Request = Request::BlockHash;
}

/// Request for `Branch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BranchRequest {
    /// Number of the lowest block asked for.
    pub from: u32,
    /// Block hash identifying the lineage.
    pub to: H256,
}

/// Reply for `Branch`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct BranchReply {
    /// The blocks from `to` down to the finalized chain or `from`, newest first. `BlockHash` names
    /// those below.
    pub branch: Vec<H256>,
    /// The lowest block down to which the store holds the whole finalized chain.
    pub lowest: u32,
}

impl Operation for BranchRequest {
    type Reply = BranchReply;
    const REQUEST: fn(Self) -> Request = Request::Branch;
}

/// Request for `BodyRaw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct BodyRawRequest {
    /// Block hash whose raw encoded extrinsics are requested.
    pub block: H256,
}

impl Operation for BodyRawRequest {
    type Reply = Option<Vec<Vec<u8>>>;
    const REQUEST: fn(Self) -> Request = Request::BodyRaw;
}

/// Request for `Justifications`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct JustificationsRequest {
    /// Block hash whose justifications are requested.
    pub block: H256,
}

impl Operation for JustificationsRequest {
    type Reply = Option<Justifications>;
    const REQUEST: fn(Self) -> Request = Request::Justifications;
}

/// Request for `TreeLinks`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct TreeLinksRequest {
    /// `None` queries all unfinalized leaves; `Some(parent)` queries unfinalized children.
    pub parent: Option<H256>,
}

impl Operation for TreeLinksRequest {
    type Reply = Vec<H256>;
    const REQUEST: fn(Self) -> Request = Request::TreeLinks;
}

/// Request for `AuxGet`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct AuxGetRequest {
    /// Auxiliary storage key.
    pub key: Vec<u8>,
}

impl Operation for AuxGetRequest {
    type Reply = Option<Vec<u8>>;
    const REQUEST: fn(Self) -> Request = Request::AuxGet;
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
    const REQUEST: fn(Self) -> Request = Request::EthLookup;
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
    /// SCALE-encoded opaque extrinsic bytes, shared with a caller that submits them again.
    pub extrinsic: bytes::Bytes,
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
    const REQUEST: fn(Self) -> Request = Request::PoolSubmit;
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
            TxStatus::InBlock((hash, index)) => {
                Self::InBlock((hash, crate::cast::widen_u32_to_usize(index)))
            }
            TxStatus::Retracted(hash) => Self::Retracted(hash),
            TxStatus::FinalityTimeout(hash) => Self::FinalityTimeout(hash),
            TxStatus::Finalized((hash, index)) => {
                Self::Finalized((hash, crate::cast::widen_u32_to_usize(index)))
            }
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
    const REQUEST: fn(Self) -> Request = Request::PoolStatuses;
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
    const REQUEST: fn(Self) -> Request = Request::PoolReady;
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
    /// The first tag it provides: the sender and nonce of a signed one.
    pub first_provides: Option<TransactionTag>,
}

const _: () = assert!(
    size_of::<PooledTransaction>() <= 80,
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
    const REQUEST: fn(Self) -> Request = Request::PoolSnapshot;
}

/// Request for `PoolRemove` (`TransactionPool::report_invalid`, preserving `at` and momentary vs permanent).
///
/// Allowed under `--rpc-methods=safe` because stock `transaction_v1_stop` is a safe method whose
/// abort path removes and bans via `report_invalid`; `author_removeExtrinsic` enforces `check_if_safe` in `S`.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct PoolRemoveRequest {
    /// The block whose fork alone gives up the stale and future transactions.
    pub at: Option<H256>,
    /// Transactions reported stale or future.
    pub momentary: Vec<H256>,
    /// Permanently invalid or operator-removed transactions.
    pub invalid: Vec<H256>,
}

impl PoolRemoveRequest {
    /// Partitions SDK invalidity reports into momentary (`Future`/`Stale`) and permanent lists.
    pub fn from_invalidity<I: IntoIterator<Item = (H256, Option<TransactionValidityError>)>>(
        at: Option<&H256>,
        reports: I,
    ) -> Self {
        let mut momentary = Vec::new();
        let mut invalid = Vec::new();
        for (hash, error) in reports {
            if matches!(
                error,
                Some(TransactionValidityError::Invalid(
                    InvalidTransaction::Future | InvalidTransaction::Stale
                ))
            ) {
                momentary.push(hash);
            } else {
                invalid.push(hash);
            }
        }
        Self { at: at.copied(), momentary, invalid }
    }

    /// Returns `true` when this report would remove nothing from any fork or the pool.
    pub fn is_noop(&self) -> bool {
        self.invalid.is_empty() && (self.at.is_none() || self.momentary.is_empty())
    }
}

impl Operation for PoolRemoveRequest {
    type Reply = Vec<PooledTransaction>;
    const LANE: CallLane = CallLane::Control;
    const REQUEST: fn(Self) -> Request = Request::PoolRemove;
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
            Self::Application(message) => sp_blockchain::Error::Application(message.into()),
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

/// Request executing one node-owned service method on N's `Methods` table (`CallLane::Control`).
#[clippy::has_significant_drop]
#[derive(PartialEq, Eq, Decode, Encode)]
pub struct ServiceCallRequest {
    /// Method name registered on N's service table.
    pub method: String,
    /// Raw JSON parameters text, zeroized unconditionally on drop.
    pub params: Option<String>,
    /// S's per-connection unsafe fact (`true` means `DenyUnsafe::Yes`).
    pub deny_unsafe: bool,
    /// S's per-connection maximum response size in bytes.
    pub max_response: u32,
}

impl fmt::Debug for ServiceCallRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("ServiceCallRequest");
        let _ = debug.field("method", &self.method);
        let _ = debug.field("params", &self.params.as_ref().map(|_| "<redacted>"));
        let _ = debug.field("deny_unsafe", &self.deny_unsafe);
        let _ = debug.field("max_response", &self.max_response);
        debug.finish()
    }
}

impl Drop for ServiceCallRequest {
    fn drop(&mut self) {
        self.params.zeroize();
    }
}

/// Reply payload for `ServiceCall`: raw JSON result text or stock JSON-RPC error object.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum ServiceCallReply {
    /// Raw JSON result value.
    Result(String),
    /// Stock JSON-RPC error object preserving code, message, and optional raw JSON data.
    Error {
        /// JSON-RPC error code.
        code: i32,
        /// JSON-RPC error message.
        message: String,
        /// Optional raw JSON error data.
        data: Option<String>,
    },
}

impl Operation for ServiceCallRequest {
    type Reply = ServiceCallReply;
    const LANE: CallLane = CallLane::Control;
    const REQUEST: fn(Self) -> Request = Request::ServiceCall;
}

/// Request for `MetricsGather`, returning Prometheus exposition bytes from the node's registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct MetricsGatherRequest;

impl Operation for MetricsGatherRequest {
    type Reply = Vec<u8>;
    const REQUEST: fn(Self) -> Request = Request::MetricsGather;
}

/// Request for `FlightExec`, sent by [`crate::boundary::flight::FlightLanes`].
///
/// The request holds its Flight-lane socket for the statement's entire life: Reply 1 carries
/// `FlightExecReply` plus the worker `UnixStream` FD (or `Err(WireError)` with no FD), and
/// Reply 2 carries `FlightEnding` when the worker exits or is cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct FlightExecRequest {
    /// Optional requested block; `None` selects the latest finalized head.
    pub head: Option<BlockId<Block>>,
    /// Original admission number carried across a pre-first-frame preemption retry.
    pub admitted: Option<u64>,
}

/// Reply 1 payload for `FlightExec`, always followed by the worker `UnixStream` FD via `SCM_RIGHTS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct FlightExecReply {
    /// Selected finalized head `(number, hash)`.
    pub head: (u32, H256),
    /// Node-assigned admission number for this statement.
    pub admitted: u64,
}

/// Wire mirror of `shukuzo_workers::pool::Refusal` carrying the four ledger figures at first refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct WireRefusal {
    /// Writable memory bytes the statement had reached.
    pub held: u64,
    /// Additional writable memory bytes needed above the current grant.
    pub needed: u64,
    /// Query memory free in the pool at that moment.
    pub free: u64,
    /// Total query budget.
    pub budget: u64,
}

impl From<shukuzo_workers::pool::Refusal> for WireRefusal {
    fn from(refusal: shukuzo_workers::pool::Refusal) -> Self {
        Self {
            held: crate::cast::widen_usize_to_u64(refusal.held),
            needed: crate::cast::widen_usize_to_u64(refusal.needed),
            free: crate::cast::widen_usize_to_u64(refusal.free),
            budget: crate::cast::widen_usize_to_u64(refusal.budget),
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

/// Structured error sent by the node inside a wire `ERROR` frame.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum WireError {
    /// Structured blockchain error preserving SDK error variant text.
    Blockchain(WireBlockchainError),
    /// Flight SQL publication has no finalized head yet (`FlightExec` attaches no FD).
    EmptyPublication,
    /// `FlightExec` statement was cancelled because `FLIGHT_CANCEL_PREFIX` arrived before Reply 1 or Reply 2.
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
    /// Serving the request exceeded the per-call `CALL_BYTES` node memory allowance.
    Limit,
    /// Structured transaction-pool admission or validation error.
    Pool(WirePoolError),
    /// State for the requested block has already been pruned or discarded.
    StateDiscarded {
        /// Hash of the block whose state is unavailable.
        hash: H256,
    },
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Blockchain(error) => write!(f, "{error}"),
            Self::EmptyPublication => f.write_str("no finalized publication available yet"),
            Self::FlightCancelled => f.write_str("Flight statement was cancelled"),
            Self::FormPending => f.write_str("compiled runtime form is not yet ready"),
            Self::Internal(message) => write!(f, "node internal error: {message}"),
            Self::InvalidForm(message) => write!(f, "runtime form compilation failed: {message}"),
            Self::InvalidRequest(message) => write!(f, "invalid boundary request: {message}"),
            Self::Limit => f.write_str("node call memory limit exceeded"),
            Self::Pool(error) => write!(f, "{error}"),
            Self::StateDiscarded { hash } => write!(f, "State already discarded for {hash:#x}"),
        }
    }
}

impl core::error::Error for WireError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Blockchain(error) => Some(error),
            Self::Pool(error) => Some(error),
            Self::EmptyPublication
            | Self::FlightCancelled
            | Self::FormPending
            | Self::Internal(_)
            | Self::InvalidForm(_)
            | Self::InvalidRequest(_)
            | Self::Limit
            | Self::StateDiscarded { hash: _ } => None,
        }
    }
}
