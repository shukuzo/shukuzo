//! Serving-process `RemoteClient` implementing all nine `sc_service::gen_rpc_module` traits.

use core::fmt;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
#[cfg(target_os = "linux")]
use sc_client_api::backend::FinalizeSummary;
use sc_client_api::backend::{Backend as _, StorageProvider, TrieCacheContext};
use sc_client_api::execution_extensions::ExecutionExtensions;
use sc_client_api::notifications::StorageNotifications;
use sc_client_api::{
    BlockBackend, BlockImportNotification, BlockchainEvents, CallExecutor as _, ExecutorProvider,
    FinalityNotification, FinalityNotifications, HeaderBackend, ImportNotifications, KeysIter,
    PairsIter, ProofProvider, StorageEventStream, UnpinWorkerMessage,
};
use sc_utils::mpsc::{self, TracingUnboundedSender};
use serde_json::value::RawValue;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_store::frame::FrameError;
use shukuzo_workers::shared_page::SharedPageReader;
#[cfg(target_os = "linux")]
use shukuzo_workers::shared_page::Snapshot;
use sp_api::{
    ApiError, ApiRef, CallApiAt, CallApiAtParams, ConstructRuntimeApi, ProvideRuntimeApi,
};
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderMetadata, Info};
use sp_consensus::BlockOrigin;
use sp_core::H256;
use sp_externalities::Extensions;
use sp_runtime::generic::{BlockId, SignedBlock};
use sp_runtime::{Justifications, OpaqueExtrinsic};
use sp_state_machine::backend::AsTrieBackend as _;
use sp_state_machine::{Backend as _, KeyValueStates, KeyValueStorageLevel, StorageProof};
use sp_storage::{ChildInfo, StorageData, StorageKey};
use sp_trie::{CompactProof, MerkleValue};
use sp_version::RuntimeVersion;
use tokio::sync::broadcast;

use crate::boundary::BoundaryError;
#[cfg(target_os = "linux")]
use crate::boundary::OnFatal;
use crate::boundary::wire::{
    self, BlockChangesCursor, BlockChangesRequest, StateAvailability, StateCodeReply,
    StateGetRequest, StateHashRequest,
};
#[cfg(target_os = "linux")]
use crate::boundary::wire::{
    BlockImportRecord, ChainEventKind, ChainEventsRequest, HeaderRequest, WireBlockchainError,
    WireError,
};
use crate::rpc::answer::ResponseLimit;
use crate::rpc::remote::backend::{RemoteBackend, RemoteTrie};
use crate::rpc::remote::executor::RemoteCallExecutor;
#[cfg(target_os = "linux")]
use crate::rpc::remote::services::{RemotePool, RemoteSystem};
use crate::service::runtime_apis::RuntimeApi;

struct ChildMutations {
    entries: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

/// Warning threshold on unbounded notification channels before tracing logs backpressure.
const NOTIFICATION_WARNING_THRESHOLD: usize = 100_000;

/// Classification of an imported block for `import_notification_stream` vs `every_import_notification_stream`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportSync {
    /// Normal live import; delivered to both `import_notification_stream` and `every_import_notification_stream`.
    Live,
    /// Major sync import; delivered only to `every_import_notification_stream`.
    MajorSync,
}

/// Whether an imported block became the new best head or stayed on a side fork.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadRole {
    /// Imported on a non-best fork.
    Fork,
    /// Imported as the new best chain head.
    NewBest,
}

/// Capacity of the best-head broadcast channel driving Ethereum `newHeads` and `logs` subscriptions.
const BEST_HEAD_ANNOUNCEMENTS: usize = 64;

/// Capacity of shared Substrate head and runtime-version broadcast feeds.
pub(crate) const SHARED_FEED_CAPACITY: usize = 64;

/// Blocks of storage changes a subscriber may fall behind; one block's changes reach megabytes.
const STORAGE_FEED_CAPACITY: usize = 16;

/// Maximum storage keys batched in a single `StateGetBatchRequest` initial snapshot.
pub(crate) const STORAGE_BATCH_CHUNK: usize = 256;

/// Initial buffer capacity for encoding a Substrate block header into JSON.
const HEADER_JSON_CAPACITY: usize = 256;

/// Initial buffer capacity for encoding a `StorageChangeSet` JSON prefix.
const STORAGE_PREFIX_CAPACITY: usize = 96;

/// Which Substrate header feed a subscriber attaches to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadFeedKind {
    /// New best headers only (`chain_subscribeNewHeads`).
    New,
    /// All live imported headers, including side forks (`chain_subscribeAllHeads`).
    All,
    /// Finalized headers (`chain_subscribeFinalizedHeads`).
    Finalized,
}

/// A Substrate block header encoded once into JSON for shared broadcast fan-out.
#[derive(Debug, Clone)]
pub(crate) struct EncodedHeader {
    /// Native block hash of the encoded header.
    pub hash: H256,
    /// Pre-encoded JSON matching `serde_json::to_string(&header)`.
    pub json: Arc<RawValue>,
}

/// A runtime version encoded once into JSON for shared broadcast fan-out.
#[derive(Debug, Clone)]
pub(crate) struct RuntimeVersionUpdate {
    /// Content hash of the `:code` blob that produced `json`.
    pub code_hash: [u8; wire::CODE_HASH_BYTES],
    /// Pre-encoded JSON matching `serde_json::to_string(&version)`.
    pub json: Arc<RawValue>,
}

/// One top-level storage mutation pre-encoded as a JSON `[key, value]` pair.
#[derive(Debug, Clone)]
pub(crate) struct EncodedStorageEntry {
    /// Raw storage key bytes, kept sorted ascending inside [`BlockTopChanges`].
    pub key: Vec<u8>,
    /// Pre-encoded JSON pair `["0x...","0x..."]` or `["0x...",null]`.
    pub pair_json: Box<str>,
}

const _: () = assert!(
    size_of::<EncodedStorageEntry>() <= 64,
    "EncodedStorageEntry stays compact inside BlockTopChanges vectors",
);

/// The JSON punctuation around one pair, `["0x","0x"]`.
const PAIR_PUNCTUATION: usize = 11;

/// All top-level storage mutations of one imported block, pre-encoded once for fan-out.
#[derive(Debug)]
pub(crate) struct BlockTopChanges {
    /// Imported block hash.
    pub block: H256,
    /// Pre-encoded JSON prefix `{"block":"0x...","changes":[`.
    pub prefix_json: Box<str>,
    /// Top-level entries sorted ascending by `key`.
    pub entries: Vec<EncodedStorageEntry>,
    #[expect(dead_code, reason = "the last reader of the changes returns their bytes on drop")]
    pub held: Charge,
}

impl BlockTopChanges {
    /// Builds a JSON `StorageChangeSet` containing only keys present in sorted `watched`,
    /// or `None` when none of `watched` mutated in this block.
    pub(crate) fn encode_filtered(&self, watched: &[Vec<u8>]) -> Option<Box<RawValue>> {
        if self.entries.is_empty() || watched.is_empty() {
            return None;
        }
        let mut matched: Vec<&str> = Vec::new();
        if watched.len().saturating_mul(8) < self.entries.len() {
            for key in watched {
                if let Ok(index) =
                    self.entries.binary_search_by(|entry| entry.key.as_slice().cmp(key.as_slice()))
                    && let Some(entry) = self.entries.get(index)
                {
                    matched.push(entry.pair_json.as_ref());
                }
            }
        } else {
            let mut left = 0;
            let mut right = 0;
            // Bound: advances at least one index toward `self.entries.len()` or `watched.len()`.
            while let (Some(entry), Some(key)) = (self.entries.get(left), watched.get(right)) {
                match entry.key.as_slice().cmp(key.as_slice()) {
                    core::cmp::Ordering::Less => left += 1,
                    core::cmp::Ordering::Greater => right += 1,
                    core::cmp::Ordering::Equal => {
                        matched.push(entry.pair_json.as_ref());
                        left += 1;
                        right += 1;
                    }
                }
            }
        }
        if matched.is_empty() {
            return None;
        }
        Some(assemble_storage_change_set(&self.prefix_json, &matched))
    }

    /// The bytes `top` takes once encoded: both hex strings and their punctuation, beside the key.
    fn encoded_bytes(top: &[(Vec<u8>, Option<Vec<u8>>)]) -> usize {
        top.iter()
            .map(|(key, value)| {
                size_of::<EncodedStorageEntry>()
                    + PAIR_PUNCTUATION
                    + 3 * key.len()
                    + 2 * value.as_ref().map(Vec::len).unwrap_or(0)
            })
            .sum()
    }

    fn from_top(block: &H256, top: &[(Vec<u8>, Option<Vec<u8>>)], held: Charge) -> Self {
        let mut entries: Vec<EncodedStorageEntry> = top
            .iter()
            .map(|(key, value)| EncodedStorageEntry {
                key: key.clone(),
                pair_json: encode_storage_pair(key, value.as_deref()).into_boxed_str(),
            })
            .collect();
        entries.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        Self {
            block: *block,
            prefix_json: encode_storage_prefix(block).into_boxed_str(),
            entries,
            held,
        }
    }

    /// The bytes [`Self::encode_all`] writes: the prefix, the separated pairs and `]}`.
    fn json_bytes(&self) -> usize {
        let pairs: usize = self.entries.iter().map(|entry| entry.pair_json.len() + 1).sum();
        self.prefix_json.len() + pairs + 1
    }

    fn encode_all(&self) -> Box<RawValue> {
        let pairs: Vec<&str> = self.entries.iter().map(|entry| entry.pair_json.as_ref()).collect();
        assemble_storage_change_set(&self.prefix_json, &pairs)
    }
}

/// Raw initial snapshot values and exact encoded JSON byte length for `state_subscribeStorage`,
/// encoded only after notification budget admission succeeds; field order drops raw buffers before
/// releasing their budget charge.
pub(crate) struct StorageSnapshot {
    block: H256,
    unique: Vec<(Vec<u8>, Option<bytes::Bytes>)>,
    requested_order: Vec<usize>,
    encoded_len: usize,
    #[expect(dead_code, reason = "raw snapshot bytes stay charged until the buffers drop")]
    held: Charge,
}

impl StorageSnapshot {
    pub(crate) const fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    /// Encodes the snapshot directly into one exact-capacity `StorageChangeSet` JSON value.
    pub(crate) fn encode(&self) -> Box<RawValue> {
        let mut output = Vec::with_capacity(self.encoded_len);
        output.extend_from_slice(br#"{"block":"0x"#);
        crate::rpc::answer::hex(&mut output, self.block.as_bytes());
        output.extend_from_slice(br#"","changes":["#);
        for (position, &index) in self.requested_order.iter().enumerate() {
            if position > 0 {
                output.push(b',');
            }
            let (key, value) =
                self.unique.get(index).expect("deduplicated index points to a fetched entry");
            write_storage_pair(key, value.as_deref(), &mut output);
        }
        output.extend_from_slice(b"]}");
        let json = String::from_utf8(output).expect("storage snapshot is ASCII JSON");
        RawValue::from_string(json).expect("assembled storage snapshot is valid JSON")
    }
}

/// Failure while reading or encoding a `state_subscribeStorage` initial snapshot.
#[derive(Debug)]
pub(crate) enum StorageSnapshotError {
    /// Boundary IPC or backend read failed.
    Boundary(BoundaryError),
    /// Serving root budget refused raw snapshot bytes.
    Busy,
    /// Encoded snapshot would exceed the caller's configured response byte limit.
    Exceeded { maximum: usize },
}

impl From<BoundaryError> for StorageSnapshotError {
    fn from(error: BoundaryError) -> Self {
        Self::Boundary(error)
    }
}

struct CachedRuntimeVersion {
    block: H256,
    update: RuntimeVersionUpdate,
}

struct TrackedFeed<T, C> {
    tx: broadcast::Sender<T>,
    last_delivered: Option<H256>,
    cached: C,
}

impl<T: Clone, C: Default> TrackedFeed<T, C> {
    fn with_capacity(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self { tx, last_delivered: None, cached: C::default() }
    }

    fn has_subscribers(&self) -> bool {
        self.tx.receiver_count() > 0
    }

    fn subscribe(&self) -> broadcast::Receiver<T> {
        self.tx.subscribe()
    }

    fn head(&self, fallback: &H256) -> H256 {
        self.last_delivered.unwrap_or(*fallback)
    }

    fn send(&self, value: T) {
        broadcast_send(&self.tx, value);
    }

    #[cfg(target_os = "linux")]
    fn clear_delivered(&mut self) {
        self.last_delivered = None;
    }
}

/// Pre-encoded wildcard storage notification paired with its root budget charge; field order frees
/// the JSON before returning its bytes to the budget.
#[derive(Debug)]
pub(crate) struct ChargedRaw {
    json: Box<RawValue>,
    #[expect(dead_code, reason = "the last reader of the notification returns its bytes on drop")]
    held: Charge,
}

impl ChargedRaw {
    pub(crate) fn as_raw(&self) -> &RawValue {
        &self.json
    }
}

struct SharedFeeds {
    best_heads: broadcast::Sender<(u32, H256)>,
    new_heads: TrackedFeed<EncodedHeader, Option<EncodedHeader>>,
    all_heads: broadcast::Sender<EncodedHeader>,
    finalized_heads: TrackedFeed<EncodedHeader, Option<EncodedHeader>>,
    runtime_version: TrackedFeed<RuntimeVersionUpdate, Option<CachedRuntimeVersion>>,
    storage_wildcard: broadcast::Sender<Arc<ChargedRaw>>,
    storage_filtered: TrackedFeed<Arc<BlockTopChanges>, ()>,
}

impl SharedFeeds {
    fn with_capacity(capacity: usize) -> Self {
        let (best_heads, _) = broadcast::channel(BEST_HEAD_ANNOUNCEMENTS);
        let (all_heads, _) = broadcast::channel(capacity);
        let (storage_wildcard, _) = broadcast::channel(STORAGE_FEED_CAPACITY);
        Self {
            best_heads,
            new_heads: TrackedFeed::with_capacity(capacity),
            all_heads,
            finalized_heads: TrackedFeed::with_capacity(capacity),
            runtime_version: TrackedFeed::with_capacity(capacity),
            storage_wildcard,
            storage_filtered: TrackedFeed::with_capacity(STORAGE_FEED_CAPACITY),
        }
    }

    fn head_feed(&self, kind: HeadFeedKind) -> &TrackedFeed<EncodedHeader, Option<EncodedHeader>> {
        match kind {
            HeadFeedKind::New | HeadFeedKind::All => &self.new_heads,
            HeadFeedKind::Finalized => &self.finalized_heads,
        }
    }

    fn head_feed_mut(
        &mut self,
        kind: HeadFeedKind,
    ) -> &mut TrackedFeed<EncodedHeader, Option<EncodedHeader>> {
        match kind {
            HeadFeedKind::New | HeadFeedKind::All => &mut self.new_heads,
            HeadFeedKind::Finalized => &mut self.finalized_heads,
        }
    }

    fn cached_header(&self, kind: HeadFeedKind, hash: &H256) -> Option<EncodedHeader> {
        self.head_feed(kind).cached.as_ref().filter(|header| header.hash == *hash).cloned()
    }

    fn cached_runtime_version(&self, hash: &H256) -> Option<RuntimeVersionUpdate> {
        self.runtime_version
            .cached
            .as_ref()
            .filter(|entry| entry.block == *hash)
            .map(|entry| entry.update.clone())
    }

    fn has_storage_subscribers(&self) -> bool {
        self.storage_wildcard.receiver_count() > 0 || self.storage_filtered.has_subscribers()
    }

    /// Ends every storage subscription, as falling behind the feed does.
    fn close_storage(&mut self) {
        self.storage_wildcard = broadcast::channel(STORAGE_FEED_CAPACITY).0;
        self.storage_filtered.tx = broadcast::channel(STORAGE_FEED_CAPACITY).0;
    }

    fn advance_best_anchors(&mut self, hash: &H256) {
        self.new_heads.last_delivered = Some(*hash);
        self.runtime_version.last_delivered = Some(*hash);
        self.storage_filtered.last_delivered = Some(*hash);
    }

    #[cfg(target_os = "linux")]
    fn has_any_subscribers(&self) -> bool {
        let has_head = self.best_heads.receiver_count() > 0
            || self.new_heads.has_subscribers()
            || self.all_heads.receiver_count() > 0;
        let has_state = self.finalized_heads.has_subscribers()
            || self.runtime_version.has_subscribers()
            || self.has_storage_subscribers();
        has_head || has_state
    }

    #[cfg(target_os = "linux")]
    fn clear_delivered(&mut self) {
        self.new_heads.clear_delivered();
        self.finalized_heads.clear_delivered();
        self.runtime_version.clear_delivered();
        self.runtime_version.cached = None;
        self.storage_filtered.clear_delivered();
    }
}

fn broadcast_send<T>(tx: &broadcast::Sender<T>, value: T) {
    // reason: broadcast returns Err only when no receiver is currently attached.
    tx.send(value).map(|_| ()).unwrap_or(());
}

/// Encodes `header` once via `point::header_json` into a shared raw JSON value.
pub(crate) fn encode_header(header: &Header) -> Arc<RawValue> {
    let mut bytes = Vec::with_capacity(HEADER_JSON_CAPACITY);
    crate::rpc::point::header_json(header, &mut bytes);
    let json = String::from_utf8(bytes).expect("header_json writes valid ASCII JSON");
    let raw = RawValue::from_string(json).expect("header_json writes valid JSON");
    Arc::<RawValue>::from(raw)
}

/// Encodes an empty `StorageChangeSet<H256>` (`{"block":"0x...","changes":[]}`).
pub(crate) fn encode_empty_storage_change_set(block: &H256) -> Arc<RawValue> {
    let prefix = encode_storage_prefix(block);
    Arc::<RawValue>::from(assemble_storage_change_set(&prefix, &[]))
}

fn encode_storage_prefix(block: &H256) -> String {
    let mut output = Vec::with_capacity(STORAGE_PREFIX_CAPACITY);
    output.extend_from_slice(br#"{"block":"0x"#);
    crate::rpc::answer::hex(&mut output, block.as_bytes());
    output.extend_from_slice(br#"","changes":["#);
    String::from_utf8(output).expect("storage prefix is ASCII")
}

fn write_storage_pair(key: &[u8], value: Option<&[u8]>, output: &mut Vec<u8>) {
    output.extend_from_slice(br#"["0x"#);
    crate::rpc::answer::hex(output, key);
    output.extend_from_slice(br#"","#);
    match value {
        Some(bytes) => {
            output.extend_from_slice(br#""0x"#);
            crate::rpc::answer::hex(output, bytes);
            output.push(b'"');
        }
        None => output.extend_from_slice(b"null"),
    }
    output.push(b']');
}

fn encode_storage_pair(key: &[u8], value: Option<&[u8]>) -> String {
    let value_len = value.map(|bytes| bytes.len().saturating_mul(2).saturating_add(4)).unwrap_or(4);
    let mut output = Vec::with_capacity(key.len().saturating_mul(2).saturating_add(value_len) + 8);
    write_storage_pair(key, value, &mut output);
    String::from_utf8(output).expect("storage pair is ASCII")
}

fn assemble_storage_change_set(prefix: &str, pairs: &[&str]) -> Box<RawValue> {
    let pairs_bytes: usize = pairs.iter().map(|pair| pair.len()).sum();
    let commas = pairs.len().saturating_sub(1);
    let mut json = String::with_capacity(prefix.len() + pairs_bytes + commas + 2);
    json.push_str(prefix);
    for (index, pair) in pairs.iter().enumerate() {
        if index > 0 {
            json.push(',');
        }
        json.push_str(pair);
    }
    json.push_str("]}");
    RawValue::from_string(json).expect("assembled storage change set is valid JSON")
}

#[cfg(target_os = "linux")]
pub(crate) struct ChainTracker {
    chain_seq: u64,
    pool_seq: u64,
    status_seq: u64,
    sync_seq: u64,
    ready_revision: u64,
    pool_maintained: Option<(u32, H256)>,
    forms_seq: u64,
    best_hash: H256,
    finalized_hash: H256,
}

#[cfg(target_os = "linux")]
impl ChainTracker {
    pub(crate) fn from_snapshot(snapshot: &Snapshot) -> Self {
        Self {
            chain_seq: snapshot.chain_seq,
            pool_seq: snapshot.pool_seq,
            status_seq: snapshot.status_seq,
            sync_seq: snapshot.sync_seq,
            ready_revision: snapshot.ready_revision,
            pool_maintained: snapshot
                .pool_maintained()
                .map(|(number, hash)| (number, H256::from(hash))),
            forms_seq: snapshot.forms_seq,
            best_hash: H256::from(snapshot.best_hash),
            finalized_hash: H256::from(snapshot.finalized_hash),
        }
    }

    fn advance_chain_to(&mut self, seq: u64, snapshot: &Snapshot) {
        self.chain_seq = seq.max(snapshot.chain_seq);
        self.best_hash = H256::from(snapshot.best_hash);
        self.finalized_hash = H256::from(snapshot.finalized_hash);
    }
}

#[cfg(target_os = "linux")]
enum ChainOutcome {
    Delivered,
    Lagged,
}

#[cfg(target_os = "linux")]
enum RouteOutcome<T> {
    Found(T),
    Lagged,
}

/// Handle to the dedicated OS thread draining `SharedPageReader::wakeup_fd()` and `RemotePool::wait_for_watcher()`.
#[cfg(target_os = "linux")]
#[clippy::has_significant_drop]
pub struct WakeupThread {
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<Result<(), BoundaryError>>>,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatcherPoll {
    OnChange,
    Force,
}

#[cfg(target_os = "linux")]
impl WakeupThread {
    /// Signals the wakeup thread to exit and joins it, returning its completion status.
    pub fn stop(mut self) -> Result<(), BoundaryError> {
        match self.shutdown_and_take() {
            Some(handle) => handle.join().expect("remote wakeup thread panicked unexpectedly"),
            None => Ok(()),
        }
    }

    fn shutdown_and_take(&mut self) -> Option<std::thread::JoinHandle<Result<(), BoundaryError>>> {
        self.shutdown = None;
        self.handle.take()
    }
}

#[cfg(target_os = "linux")]
impl Drop for WakeupThread {
    fn drop(&mut self) {
        if let Some(handle) = self.shutdown_and_take() {
            let (Ok(_) | Err(_)) = handle.join();
        }
    }
}

#[cfg(target_os = "linux")]
impl fmt::Debug for WakeupThread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WakeupThread").field("running", &self.handle.is_some()).finish()
    }
}

/// Serving-process RPC client backed by `RemoteBackend`, `RemoteCallExecutor`, and `SharedPageReader`.
pub struct RemoteClient {
    backend: Arc<RemoteBackend>,
    executor: RemoteCallExecutor,
    shared_page: Arc<SharedPageReader>,
    storage_notifications: RwLock<StorageNotifications<Block>>,
    unpin_tx: TracingUnboundedSender<UnpinWorkerMessage<Block>>,
    import_sinks: Mutex<Vec<TracingUnboundedSender<BlockImportNotification<Block>>>>,
    every_import_sinks: Mutex<Vec<TracingUnboundedSender<BlockImportNotification<Block>>>>,
    finality_sinks: Mutex<Vec<TracingUnboundedSender<FinalityNotification<Block>>>>,
    feeds: Mutex<SharedFeeds>,
    header_init: tokio::sync::Mutex<()>,
    runtime_version_init: tokio::sync::Mutex<()>,
}

impl RemoteClient {
    /// Creates a serving-process client sharing `backend`, `executor`, and `shared_page`.
    pub fn new(
        backend: Arc<RemoteBackend>,
        executor: RemoteCallExecutor,
        shared_page: Arc<SharedPageReader>,
    ) -> Self {
        let (unpin_tx, _unpin_rx) =
            mpsc::tracing_unbounded("remote-import-unpin", NOTIFICATION_WARNING_THRESHOLD);
        Self {
            backend,
            executor,
            shared_page,
            storage_notifications: RwLock::new(StorageNotifications::new(None)),
            unpin_tx,
            import_sinks: Mutex::new(Vec::new()),
            every_import_sinks: Mutex::new(Vec::new()),
            finality_sinks: Mutex::new(Vec::new()),
            feeds: Mutex::new(SharedFeeds::with_capacity(SHARED_FEED_CAPACITY)),
            header_init: tokio::sync::Mutex::new(()),
            runtime_version_init: tokio::sync::Mutex::new(()),
        }
    }

    /// Subscribes to best-head `(number, hash)` updates and returns the current best head.
    pub fn subscribe_best_heads(&self) -> ((u32, H256), broadcast::Receiver<(u32, H256)>) {
        let receiver = self.feeds.lock().best_heads.subscribe();
        let snap = self.shared_page.snapshot();
        ((snap.best_number, H256(snap.best_hash)), receiver)
    }

    /// Subscribes to a shared pre-encoded Substrate header feed and returns the current head hash
    /// plus any cached pre-encoded header matching it.
    pub(crate) fn subscribe_head_feed(
        &self,
        kind: HeadFeedKind,
    ) -> (H256, Option<EncodedHeader>, broadcast::Receiver<EncodedHeader>) {
        let feeds = self.feeds.lock();
        let receiver = match kind {
            HeadFeedKind::New => feeds.new_heads.subscribe(),
            HeadFeedKind::All => feeds.all_heads.subscribe(),
            HeadFeedKind::Finalized => feeds.finalized_heads.subscribe(),
        };
        let snap = self.shared_page.snapshot();
        let fallback = match kind {
            HeadFeedKind::New | HeadFeedKind::All => H256(snap.best_hash),
            HeadFeedKind::Finalized => H256(snap.finalized_hash),
        };
        let target = feeds.head_feed(kind).head(&fallback);
        let initial = feeds.cached_header(kind, &target);
        (target, initial, receiver)
    }

    /// Loads and caches the pre-encoded header for `hash`, serializing concurrent cold fetches.
    pub(crate) async fn load_initial_header(
        self: &Arc<Self>,
        kind: HeadFeedKind,
        hash: &H256,
    ) -> Option<EncodedHeader> {
        let _init_guard = self.header_init.lock().await;
        let cached = self.feeds.lock().cached_header(kind, hash);
        if let Some(found) = cached {
            return Some(found);
        }
        let reader = Arc::clone(self);
        let target = *hash;
        match crate::blocking::run(move || reader.fetch_and_cache_header(kind, &target)).await {
            Ok(Ok(header)) => header,
            Ok(Err(_)) | Err(_) => None,
        }
    }

    /// Subscribes to shared runtime-version upgrade notifications and returns the monotonic best
    /// block hash plus any cached runtime version matching it.
    pub(crate) fn subscribe_runtime_version(
        &self,
    ) -> (H256, Option<RuntimeVersionUpdate>, broadcast::Receiver<RuntimeVersionUpdate>) {
        let feeds = self.feeds.lock();
        let receiver = feeds.runtime_version.subscribe();
        let best = feeds.runtime_version.head(&H256(self.shared_page.snapshot().best_hash));
        let initial = feeds.cached_runtime_version(&best);
        (best, initial, receiver)
    }

    /// Loads and caches the pre-encoded runtime version at `hash`, serializing concurrent cold fetches.
    pub(crate) async fn load_initial_runtime_version(
        self: &Arc<Self>,
        hash: &H256,
    ) -> Result<RuntimeVersionUpdate, Box<sp_blockchain::Error>> {
        let _init_guard = self.runtime_version_init.lock().await;
        let cached = self.feeds.lock().cached_runtime_version(hash);
        if let Some(found) = cached {
            return Ok(found);
        }
        let reader = Arc::clone(self);
        let target = *hash;
        let reply = crate::blocking::run(move || reader.fetch_and_cache_runtime_version(&target))
            .await
            .map_err(|error| Box::new(sp_blockchain::Error::Backend(format!("{error}"))))?;
        reply.map_err(|error| Box::new(error.into_blockchain_error()))
    }

    /// Returns the monotonic best block hash used to anchor storage snapshots.
    pub(crate) fn storage_snapshot_head(&self) -> H256 {
        self.feeds.lock().storage_filtered.head(&H256(self.shared_page.snapshot().best_hash))
    }

    /// Subscribes to pre-encoded wildcard top-level storage change notifications.
    pub(crate) fn subscribe_storage_wildcard(&self) -> broadcast::Receiver<Arc<ChargedRaw>> {
        self.feeds.lock().storage_wildcard.subscribe()
    }

    /// Subscribes to shared per-block top-level storage change batches for key-filtered streams
    /// and returns the monotonic snapshot head observed when registering the receiver.
    pub(crate) fn subscribe_storage_filtered(
        &self,
    ) -> (H256, broadcast::Receiver<Arc<BlockTopChanges>>) {
        let feeds = self.feeds.lock();
        let target = feeds.storage_filtered.head(&H256(self.shared_page.snapshot().best_hash));
        (target, feeds.storage_filtered.subscribe())
    }

    /// Reads an ordered initial snapshot of top-level storage keys at `block` through the shared
    /// serving cache and batched boundary reads, deduplicating repeated keys and checking the exact
    /// encoded byte length against `limit` without allocating the JSON string yet.
    pub(crate) fn read_storage_snapshot(
        &self,
        block: &H256,
        keys: &[StorageKey],
        limit: ResponseLimit,
        root: Option<&Arc<Budget>>,
    ) -> Result<StorageSnapshot, StorageSnapshotError> {
        let prefix_len = br#"{"block":"0x"#.len()
            + 2 * H256::len_bytes()
            + br#"","changes":["#.len()
            + b"]}".len();
        let dedup = deduplicate_storage_keys(keys, prefix_len, limit)?;
        let mut held = match root {
            Some(budget) => budget.try_charge(0).map_err(|_error| StorageSnapshotError::Busy)?,
            None => Charge::default(),
        };
        let table_bytes = dedup
            .unique_keys
            .len()
            .saturating_mul(size_of::<(Vec<u8>, Option<bytes::Bytes>)>())
            .saturating_add(dedup.requested_order.capacity().saturating_mul(size_of::<usize>()));
        held.grow(table_bytes).map_err(|_error| StorageSnapshotError::Busy)?;
        let mut collector = SnapshotCollector {
            limit,
            projected: dedup.min_bytes,
            unique: Vec::with_capacity(dedup.unique_keys.len()),
            held,
        };
        let (key_chunks, key_rem) = dedup.unique_keys.as_chunks::<STORAGE_BATCH_CHUNK>();
        let (count_chunks, count_rem) = dedup.occurrences.as_chunks::<STORAGE_BATCH_CHUNK>();
        let trailing = if key_rem.is_empty() { None } else { Some((key_rem, count_rem)) };
        // reason: `dedup.unique_keys` and `dedup.occurrences` have identical lengths by construction.
        for (chunk, counts) in key_chunks
            .iter()
            .map(<[&[u8]; STORAGE_BATCH_CHUNK]>::as_slice)
            .zip(count_chunks.iter().map(<[usize; STORAGE_BATCH_CHUNK]>::as_slice))
            .chain(trailing)
        {
            let batch_keys: Vec<StorageKey> =
                chunk.iter().map(|key| StorageKey(Vec::from(*key))).collect();
            let batch = self
                .backend
                .storage_batch_sync(block, None, &batch_keys, &|| false)?
                .expect("uncancellable storage batch always returns values");
            collector.append_chunk(chunk, counts, batch)?;
        }
        Ok(StorageSnapshot {
            block: *block,
            unique: collector.unique,
            requested_order: dedup.requested_order,
            encoded_len: collector.projected,
            held: collector.held,
        })
    }

    /// Returns a reference to the read-only remote backend.
    pub const fn backend(&self) -> &Arc<RemoteBackend> {
        &self.backend
    }

    /// Returns a reference to the shared status page reader.
    pub const fn shared_page(&self) -> &Arc<SharedPageReader> {
        &self.shared_page
    }

    /// Returns `true` iff at least one storage-change subscription is currently registered.
    ///
    /// Probes `StorageNotifications::trigger` with an empty iterator: when no listeners exist,
    /// `trigger` returns before polling the iterator; when listeners exist, it polls once and
    /// returns without emitting an empty notification.
    pub fn has_storage_subscribers(&self) -> bool {
        self.feeds.lock().has_storage_subscribers() || self.has_legacy_storage_subscribers()
    }

    /// Spawns a dedicated OS thread that owns `SharedPageReader::wakeup_fd()` and `RemotePool::wait_for_watcher()`.
    ///
    /// Running the drain loop on its own OS thread rather than on the serving Tokio runtime
    /// guarantees `notify_forms_ready` can never be starved if runtime calls park waiting for
    /// a newly upgraded form to compile. Any non-pruning dispatch error invokes `on_fatal` with
    /// the exact boundary error so the serving process exits cleanly for supervisor respawn
    /// instead of leaving form waiters parked indefinitely.
    #[cfg(target_os = "linux")]
    pub fn spawn_wakeup_thread(
        self: &Arc<Self>,
        pool: Arc<RemotePool>,
        system: Arc<RemoteSystem>,
        on_fatal: OnFatal,
    ) -> Result<WakeupThread, BoundaryError> {
        let initial = self.shared_page.snapshot();
        system.notify_sync_update(&initial);
        self.executor.notify_forms_ready(initial.forms_seq);
        let tracker = ChainTracker::from_snapshot(&initial);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;
        let (shutdown_sender, shutdown_receiver) = tokio::sync::oneshot::channel();
        let wakeup = WakeupLoop { client: Arc::clone(self), pool, system, on_fatal, tracker };
        #[expect(
            clippy::disallowed_methods,
            reason = "WakeupThread owns and joins its dedicated OS thread on stop and drop"
        )]
        let handle = std::thread::Builder::new()
            .name(String::from("remote-wakeup"))
            .stack_size(crate::rpc::server::RPC_THREAD_STACK_BYTES)
            .spawn(move || runtime.block_on(run_wakeup_loop(wakeup, shutdown_receiver)))
            .map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;
        Ok(WakeupThread { shutdown: Some(shutdown_sender), handle: Some(handle) })
    }

    /// Fetches all paged `BlockChanges` for live imported blocks (new-best and side forks,
    /// matching stock) when storage subscribers exist, triggers storage notifications first, and
    /// then broadcasts the imported block notification.
    pub fn notify_block_import(
        &self,
        header: Header,
        origin: BlockOrigin,
        head_role: HeadRole,
        tree_route: Option<Arc<sp_blockchain::TreeRoute<Block>>>,
        sync: ImportSync,
    ) -> Result<(), BoundaryError> {
        let hash = header.hash();
        let number = header.number;
        match sync {
            ImportSync::Live => {
                self.deliver_live_storage(&hash, head_role)?;
                self.broadcast_shared_head(&hash, &header, head_role);
                if head_role == HeadRole::NewBest {
                    self.check_runtime_version_update(&hash)?;
                }
            }
            ImportSync::MajorSync => {
                if head_role == HeadRole::NewBest {
                    self.feeds.lock().advance_best_anchors(&hash);
                }
            }
        }
        let need_every = !self.every_import_sinks.lock().is_empty();
        let need_live = sync == ImportSync::Live && !self.import_sinks.lock().is_empty();
        if need_every || need_live {
            let notification = BlockImportNotification::new(
                hash,
                origin,
                header,
                head_role == HeadRole::NewBest,
                tree_route,
                self.unpin_tx.clone(),
            );
            if need_every {
                broadcast_notification(&self.every_import_sinks, &notification);
            }
            if need_live {
                broadcast_notification(&self.import_sinks, &notification);
            }
        }
        if head_role == HeadRole::NewBest {
            broadcast_send(&self.feeds.lock().best_heads, (number, hash));
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn dispatch_snapshot(
        &self,
        tracker: &mut ChainTracker,
        snapshot: &Snapshot,
        pool: &RemotePool,
        system: &RemoteSystem,
        watchers: WatcherPoll,
    ) -> Result<(), BoundaryError> {
        let chain_changed = snapshot.chain_seq != tracker.chain_seq;
        let maintained =
            snapshot.pool_maintained().map(|(number, hash)| (number, H256::from(hash)));

        if snapshot.sync_seq != tracker.sync_seq {
            system.notify_sync_update(snapshot);
            tracker.sync_seq = snapshot.sync_seq;
        }
        if snapshot.forms_seq != tracker.forms_seq {
            self.executor.notify_forms_ready(snapshot.forms_seq);
            tracker.forms_seq = snapshot.forms_seq;
        }
        if chain_changed
            || snapshot.ready_revision != tracker.ready_revision
            || maintained != tracker.pool_maintained
        {
            pool.notify_pool_update();
            tracker.ready_revision = snapshot.ready_revision;
            tracker.pool_maintained = maintained;
        }
        if chain_changed {
            self.dispatch_chain_events(tracker, snapshot)?;
        }
        if snapshot.pool_seq != tracker.pool_seq {
            pool.poll_ready()?;
            tracker.pool_seq = snapshot.pool_seq;
        }
        if watchers == WatcherPoll::Force || snapshot.status_seq != tracker.status_seq {
            pool.poll_statuses()?;
            tracker.status_seq = snapshot.status_seq;
        }

        Ok(())
    }

    /// Broadcasts a finality notification to active finality subscribers.
    pub fn notify_finality(&self, notification: &FinalityNotification<Block>) {
        self.broadcast_shared_finalized(&notification.hash, &notification.header);
        broadcast_notification(&self.finality_sinks, notification);
    }

    /// Closes and rotates all open chain subscription channels after a chain-event lag.
    #[cfg(target_os = "linux")]
    pub(crate) fn close_chain_subscriptions(&self) {
        self.import_sinks.lock().clear();
        self.every_import_sinks.lock().clear();
        self.finality_sinks.lock().clear();
        *self.feeds.lock() = SharedFeeds::with_capacity(SHARED_FEED_CAPACITY);
        *self.storage_notifications.write() = StorageNotifications::new(None);
    }

    fn fetch_and_cache_header(
        &self,
        kind: HeadFeedKind,
        hash: &H256,
    ) -> Result<Option<EncodedHeader>, Box<sp_blockchain::Error>> {
        let Some(header) = self.header(*hash).map_err(Box::new)? else { return Ok(None) };
        let encoded = EncodedHeader { hash: *hash, json: encode_header(&header) };
        let snap = self.shared_page.snapshot();
        let fallback = match kind {
            HeadFeedKind::New | HeadFeedKind::All => H256(snap.best_hash),
            HeadFeedKind::Finalized => H256(snap.finalized_hash),
        };
        let mut feeds = self.feeds.lock();
        let tracked = feeds.head_feed_mut(kind);
        if tracked.head(&fallback) == *hash {
            tracked.cached = Some(encoded.clone());
        }
        Ok(Some(encoded))
    }

    fn fetch_state_code(&self, hash: &H256) -> Result<Arc<StateCodeReply>, BoundaryError> {
        self.backend.state_code_boundary(hash)
    }

    fn fetch_and_cache_runtime_version(
        &self,
        hash: &H256,
    ) -> Result<RuntimeVersionUpdate, BoundaryError> {
        let reply = self.fetch_state_code(hash)?;
        let mut feeds = self.feeds.lock();
        let json = match feeds.runtime_version.cached.as_ref() {
            Some(existing) if existing.update.code_hash == reply.code_hash => {
                Arc::clone(&existing.update.json)
            }
            _ => encode_runtime_version(&reply.version.0),
        };
        let update = RuntimeVersionUpdate { code_hash: reply.code_hash, json };
        let best = feeds.runtime_version.head(&H256(self.shared_page.snapshot().best_hash));
        let same_code = feeds
            .runtime_version
            .cached
            .as_ref()
            .is_some_and(|existing| existing.update.code_hash == update.code_hash);
        if feeds.runtime_version.cached.is_none() || (same_code && *hash == best) {
            feeds.runtime_version.cached =
                Some(CachedRuntimeVersion { block: *hash, update: update.clone() });
        }
        Ok(update)
    }

    fn broadcast_shared_finalized(&self, hash: &H256, header: &Header) {
        let mut feeds = self.feeds.lock();
        feeds.finalized_heads.last_delivered = Some(*hash);
        if feeds.finalized_heads.has_subscribers() {
            let encoded = EncodedHeader { hash: *hash, json: encode_header(header) };
            feeds.finalized_heads.cached = Some(encoded.clone());
            feeds.finalized_heads.send(encoded);
        }
    }

    fn broadcast_shared_head(&self, hash: &H256, header: &Header, head_role: HeadRole) {
        let mut feeds = self.feeds.lock();
        if head_role == HeadRole::NewBest {
            feeds.new_heads.last_delivered = Some(*hash);
        }
        let want_all = feeds.all_heads.receiver_count() > 0;
        let want_new = head_role == HeadRole::NewBest && feeds.new_heads.has_subscribers();
        if !want_all && !want_new {
            return;
        }
        let encoded = EncodedHeader { hash: *hash, json: encode_header(header) };
        if head_role == HeadRole::NewBest {
            feeds.new_heads.cached = Some(encoded.clone());
        }
        if want_all {
            broadcast_send(&feeds.all_heads, encoded.clone());
        }
        if want_new {
            feeds.new_heads.send(encoded);
        }
    }

    fn check_runtime_version_update(&self, hash: &H256) -> Result<(), BoundaryError> {
        {
            let mut feeds = self.feeds.lock();
            if !feeds.runtime_version.has_subscribers() {
                feeds.runtime_version.last_delivered = Some(*hash);
                feeds.runtime_version.cached = None;
                return Ok(());
            }
            if feeds.runtime_version.cached.as_ref().is_some_and(|entry| entry.block == *hash) {
                feeds.runtime_version.last_delivered = Some(*hash);
                return Ok(());
            }
        }
        let reply = match self.fetch_state_code(hash) {
            Ok(reply) => reply,
            Err(error @ BoundaryError::Frame(_)) => return Err(error),
            Err(_) => return Ok(()),
        };
        let mut feeds = self.feeds.lock();
        feeds.runtime_version.last_delivered = Some(*hash);
        if let Some(existing) = feeds.runtime_version.cached.as_mut()
            && existing.update.code_hash == reply.code_hash
        {
            existing.block = *hash;
            return Ok(());
        }
        let json = encode_runtime_version(&reply.version.0);
        if let Some(existing) = feeds.runtime_version.cached.as_mut()
            && existing.update.json.get() == json.get()
        {
            existing.block = *hash;
            existing.update.code_hash = reply.code_hash;
            return Ok(());
        }
        let update = RuntimeVersionUpdate { code_hash: reply.code_hash, json };
        feeds.runtime_version.cached =
            Some(CachedRuntimeVersion { block: *hash, update: update.clone() });
        feeds.runtime_version.send(update);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn has_chain_subscribers(&self) -> bool {
        let has_legacy = !self.import_sinks.lock().is_empty()
            || !self.every_import_sinks.lock().is_empty()
            || !self.finality_sinks.lock().is_empty();
        has_legacy
            || self.feeds.lock().has_any_subscribers()
            || self.has_legacy_storage_subscribers()
    }

    #[cfg(target_os = "linux")]
    fn lag_chain_subscriptions(&self, tracker: &mut ChainTracker, seq: u64, snapshot: &Snapshot) {
        self.close_chain_subscriptions();
        tracker.advance_chain_to(seq, snapshot);
    }

    #[cfg(target_os = "linux")]
    fn dispatch_chain_events(
        &self,
        tracker: &mut ChainTracker,
        snapshot: &Snapshot,
    ) -> Result<(), BoundaryError> {
        if !self.has_chain_subscribers() {
            self.feeds.lock().clear_delivered();
            tracker.advance_chain_to(snapshot.chain_seq, snapshot);
            return Ok(());
        }

        // Bound: each `has_more` page must strictly advance `since_chain_seq`.
        loop {
            let since_chain_seq = tracker.chain_seq;
            let reply = self.backend.boundary().call(ChainEventsRequest { since_chain_seq })?;
            if since_chain_seq.saturating_add(1) < reply.earliest_seq {
                self.lag_chain_subscriptions(tracker, reply.seq, snapshot);
                return Ok(());
            }

            for record in reply.entries {
                let status = match record.event {
                    ChainEventKind::Imported(import) => {
                        self.deliver_imported_event(tracker, &import)?
                    }
                    ChainEventKind::Finalized { hash, number: _, stale_heads } => {
                        self.deliver_finalized_event(tracker, &hash, stale_heads)?
                    }
                };
                if matches!(status, ChainOutcome::Lagged) {
                    self.lag_chain_subscriptions(tracker, reply.seq, snapshot);
                    return Ok(());
                }
                tracker.chain_seq = record.seq;
            }
            tracker.chain_seq = reply.seq;

            if !reply.has_more {
                return Ok(());
            }
            if reply.seq <= since_chain_seq {
                return Err(BoundaryError::Frame(FrameError::Malformed));
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn deliver_imported_event(
        &self,
        tracker: &mut ChainTracker,
        import: &BlockImportRecord,
    ) -> Result<ChainOutcome, BoundaryError> {
        let header = match self.backend.boundary().call(HeaderRequest { block: import.hash }) {
            Ok(Some(header)) => header,
            Ok(None) => return Ok(ChainOutcome::Lagged),
            Err(error) if is_block_gone(&error) => return Ok(ChainOutcome::Lagged),
            Err(error) => return Err(error),
        };
        let sync = if import.is_major_syncing { ImportSync::MajorSync } else { ImportSync::Live };
        let need_legacy = !self.every_import_sinks.lock().is_empty()
            || (sync == ImportSync::Live && !self.import_sinks.lock().is_empty());
        let tree_route = if need_legacy {
            let RouteOutcome::Found(route) =
                self.compute_import_tree_route(&tracker.best_hash, import)
            else {
                return Ok(ChainOutcome::Lagged);
            };
            route
        } else {
            None
        };
        let head_role = if import.is_new_best { HeadRole::NewBest } else { HeadRole::Fork };
        let origin = BlockOrigin::from(import.origin);
        match self.notify_block_import(header, origin, head_role, tree_route, sync) {
            Ok(()) => {}
            Err(error) if is_block_gone(&error) => return Ok(ChainOutcome::Lagged),
            Err(error) => return Err(error),
        }
        if import.is_new_best {
            tracker.best_hash = import.hash;
        }
        Ok(ChainOutcome::Delivered)
    }

    #[cfg(target_os = "linux")]
    fn compute_import_tree_route(
        &self,
        prev_best: &H256,
        import: &BlockImportRecord,
    ) -> RouteOutcome<Option<Arc<sp_blockchain::TreeRoute<Block>>>> {
        if !import.is_new_best {
            return RouteOutcome::Found(None);
        }
        if *prev_best == H256::zero() || *prev_best == import.parent || *prev_best == import.hash {
            return RouteOutcome::Found(None);
        }
        match sp_blockchain::tree_route(self.backend.blockchain(), *prev_best, import.parent) {
            Ok(route) => RouteOutcome::Found(Some(Arc::new(route))),
            Err(_) => RouteOutcome::Lagged,
        }
    }

    #[cfg(target_os = "linux")]
    fn deliver_finalized_event(
        &self,
        tracker: &mut ChainTracker,
        hash: &H256,
        stale_heads: Vec<H256>,
    ) -> Result<ChainOutcome, BoundaryError> {
        let has_legacy = !self.finality_sinks.lock().is_empty();
        if !has_legacy {
            let mut feeds = self.feeds.lock();
            if !feeds.finalized_heads.has_subscribers() {
                feeds.finalized_heads.last_delivered = Some(*hash);
                tracker.finalized_hash = *hash;
                return Ok(ChainOutcome::Delivered);
            }
        }
        let header = match self.backend.boundary().call(HeaderRequest { block: *hash }) {
            Ok(Some(header)) => header,
            Ok(None) => return Ok(ChainOutcome::Lagged),
            Err(error) if is_block_gone(&error) => return Ok(ChainOutcome::Lagged),
            Err(error) => return Err(error),
        };
        if has_legacy {
            let RouteOutcome::Found(finalized) =
                self.finalized_route(&tracker.finalized_hash, hash)
            else {
                return Ok(ChainOutcome::Lagged);
            };
            let summary = FinalizeSummary { header, finalized, stale_heads };
            let notification = FinalityNotification::from_summary(summary, self.unpin_tx.clone());
            self.notify_finality(&notification);
        } else {
            self.broadcast_shared_finalized(hash, &header);
        }
        tracker.finalized_hash = *hash;
        Ok(ChainOutcome::Delivered)
    }

    #[cfg(target_os = "linux")]
    fn finalized_route(&self, prev_finalized: &H256, hash: &H256) -> RouteOutcome<Vec<H256>> {
        if *prev_finalized == H256::zero() || *prev_finalized == *hash {
            return RouteOutcome::Found(vec![*hash]);
        }
        let Ok(route) =
            sp_blockchain::tree_route(self.backend.blockchain(), *prev_finalized, *hash)
        else {
            return RouteOutcome::Lagged;
        };
        if !route.retracted().is_empty() || route.enacted().is_empty() {
            return RouteOutcome::Lagged;
        }
        RouteOutcome::Found(route.enacted().iter().map(|entry| entry.hash).collect())
    }

    fn has_legacy_storage_subscribers(&self) -> bool {
        let mut active = false;
        self.storage_notifications.read().trigger(
            &H256::zero(),
            core::iter::from_fn(|| {
                active = true;
                None::<(Vec<u8>, Option<Vec<u8>>)>
            }),
            core::iter::empty::<(Vec<u8>, core::iter::Empty<(Vec<u8>, Option<Vec<u8>>)>)>(),
        );
        active
    }

    fn deliver_live_storage(&self, block: &H256, head_role: HeadRole) -> Result<(), BoundaryError> {
        let has_legacy = self.has_legacy_storage_subscribers();
        if !has_legacy {
            let mut feeds = self.feeds.lock();
            if !feeds.has_storage_subscribers() {
                if head_role == HeadRole::NewBest {
                    feeds.storage_filtered.last_delivered = Some(*block);
                }
                return Ok(());
            }
        }
        let mut top = Vec::new();
        let mut children: BTreeMap<Vec<u8>, ChildMutations> = BTreeMap::new();
        let mut cursor: Option<BlockChangesCursor> = None;
        // Bound: each page with `next.is_some()` must advance the cursor strictly.
        loop {
            let page = self
                .backend
                .boundary()
                .call(BlockChangesRequest { block: *block, cursor: cursor.clone() })?;
            top.extend(page.top);
            if has_legacy {
                for (child, entries) in page.children {
                    append_child_mutations(&mut children, child, entries);
                }
            }
            match page.next {
                None => break,
                Some(next) if cursor.as_ref() == Some(&next) => {
                    return Err(BoundaryError::Frame(FrameError::Malformed));
                }
                Some(next) => cursor = Some(next),
            }
        }
        self.broadcast_storage_changes(block, &top, head_role);
        if has_legacy {
            self.storage_notifications.read().trigger(
                block,
                top.into_iter(),
                children.into_iter().map(|(child, batch)| (child, batch.entries.into_iter())),
            );
        }
        Ok(())
    }

    fn broadcast_storage_changes(
        &self,
        block: &H256,
        top: &[(Vec<u8>, Option<Vec<u8>>)],
        head_role: HeadRole,
    ) {
        if top.is_empty() {
            if head_role == HeadRole::NewBest {
                self.feeds.lock().storage_filtered.last_delivered = Some(*block);
            }
            return;
        }
        let mut batch: Option<Arc<BlockTopChanges>> = None;
        let mut wildcard: Option<Arc<ChargedRaw>> = None;
        // Bound: runs at most three iterations, each miss building `batch` or `wildcard`.
        loop {
            let mut feeds = self.feeds.lock();
            let want_wildcard = feeds.storage_wildcard.receiver_count() > 0;
            let want_filtered = feeds.storage_filtered.has_subscribers();
            let need_batch = (want_wildcard || want_filtered) && batch.is_none();
            let need_wildcard = want_wildcard && wildcard.is_none();
            if !need_batch && !need_wildcard {
                if want_wildcard && let Some(charged) = wildcard {
                    broadcast_send(&feeds.storage_wildcard, charged);
                }
                if want_filtered && let Some(encoded) = batch {
                    feeds.storage_filtered.send(encoded);
                }
                if head_role == HeadRole::NewBest {
                    feeds.storage_filtered.last_delivered = Some(*block);
                }
                return;
            }
            drop(feeds);
            let bytes = match &batch {
                Some(encoded) => encoded.json_bytes(),
                None => BlockTopChanges::encoded_bytes(top),
            };
            let Ok(held) = self.backend.memory().charge(bytes) else {
                let mut closing = self.feeds.lock();
                closing.close_storage();
                if head_role == HeadRole::NewBest {
                    closing.storage_filtered.last_delivered = Some(*block);
                }
                return;
            };
            match &batch {
                Some(encoded) => {
                    wildcard = Some(Arc::new(ChargedRaw { json: encoded.encode_all(), held }));
                }
                None => batch = Some(Arc::new(BlockTopChanges::from_top(block, top, held))),
            }
        }
    }
}

fn append_child_mutations(
    children: &mut BTreeMap<Vec<u8>, ChildMutations>,
    child: Vec<u8>,
    entries: Vec<(Vec<u8>, Option<Vec<u8>>)>,
) {
    match children.entry(child) {
        Entry::Occupied(mut slot) => slot.get_mut().entries.extend(entries),
        Entry::Vacant(slot) => {
            let _ = slot.insert(ChildMutations { entries });
        }
    }
}

struct DeduplicatedKeys<'keys> {
    unique_keys: Vec<&'keys [u8]>,
    occurrences: Vec<usize>,
    requested_order: Vec<usize>,
    min_bytes: usize,
}

struct SnapshotCollector {
    limit: ResponseLimit,
    projected: usize,
    unique: Vec<(Vec<u8>, Option<bytes::Bytes>)>,
    held: Charge,
}

impl SnapshotCollector {
    fn append_chunk(
        &mut self,
        chunk: &[&[u8]],
        counts: &[usize],
        batch: Vec<Option<bytes::Bytes>>,
    ) -> Result<(), StorageSnapshotError> {
        if batch.len() != chunk.len() {
            return Err(StorageSnapshotError::Boundary(BoundaryError::Frame(
                FrameError::Malformed,
            )));
        }
        // reason: `chunk`, `counts`, and `batch` are all verified to have identical length above.
        for ((key, count), value) in chunk.iter().zip(counts.iter().copied()).zip(batch) {
            if let Some(bytes) = value.as_deref() {
                let extra = bytes.len().saturating_mul(2).saturating_mul(count);
                self.projected = self.projected.saturating_add(extra);
                if !self.limit.fits(self.projected) {
                    return Err(StorageSnapshotError::Exceeded { maximum: self.limit.maximum() });
                }
            }
            let raw_bytes =
                key.len().saturating_add(value.as_ref().map(bytes::Bytes::len).unwrap_or(0));
            self.held.grow(raw_bytes).map_err(|_error| StorageSnapshotError::Busy)?;
            self.unique.push((Vec::from(*key), value));
        }
        Ok(())
    }
}

fn deduplicate_storage_keys(
    keys: &[StorageKey],
    base_bytes: usize,
    limit: ResponseLimit,
) -> Result<DeduplicatedKeys<'_>, StorageSnapshotError> {
    let mut min_bytes = base_bytes;
    let mut unique_keys: Vec<&[u8]> = Vec::new();
    let mut occurrences: Vec<usize> = Vec::new();
    let mut unique_index: BTreeMap<&[u8], usize> = BTreeMap::new();
    let mut requested_order: Vec<usize> = Vec::with_capacity(keys.len());

    for (position, key) in keys.iter().enumerate() {
        let min_entry = key.0.len().saturating_mul(2).saturating_add(11);
        min_bytes = min_bytes.saturating_add(usize::from(position > 0)).saturating_add(min_entry);
        if !limit.fits(min_bytes) {
            return Err(StorageSnapshotError::Exceeded { maximum: limit.maximum() });
        }
        let slot = match unique_index.entry(key.0.as_slice()) {
            Entry::Occupied(existing) => {
                let index = *existing.get();
                if let Some(count) = occurrences.get_mut(index) {
                    *count = count.saturating_add(1);
                }
                index
            }
            Entry::Vacant(vacant) => {
                let index = unique_keys.len();
                unique_keys.push(key.0.as_slice());
                occurrences.push(1);
                let _ = vacant.insert(index);
                index
            }
        };
        requested_order.push(slot);
    }
    Ok(DeduplicatedKeys { unique_keys, occurrences, requested_order, min_bytes })
}

fn encode_runtime_version(version: &RuntimeVersion) -> Arc<RawValue> {
    let raw = serde_json::value::to_raw_value(version)
        .expect("RuntimeVersion JSON serialization is infallible");
    Arc::<RawValue>::from(raw)
}

#[cfg(target_os = "linux")]
const fn is_block_gone(error: &BoundaryError) -> bool {
    matches!(
        error,
        BoundaryError::Remote(
            WireError::StateDiscarded { hash: _ }
                | WireError::Blockchain(
                    WireBlockchainError::UnknownBlock(_) | WireBlockchainError::MissingHeader(_)
                )
        )
    )
}

#[cfg(target_os = "linux")]
struct WakeupLoop {
    client: Arc<RemoteClient>,
    pool: Arc<RemotePool>,
    system: Arc<RemoteSystem>,
    on_fatal: OnFatal,
    tracker: ChainTracker,
}

#[cfg(target_os = "linux")]
async fn run_wakeup_loop(
    mut wakeup: WakeupLoop,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), BoundaryError> {
    match run_wakeup_inner(&mut wakeup, &mut shutdown).await {
        Ok(()) => Ok(()),
        Err(error) => {
            (wakeup.on_fatal)(&error);
            if matches!(error, BoundaryError::Frame(FrameError::Closed)) {
                Ok(())
            } else {
                Err(error)
            }
        }
    }
}

#[cfg(target_os = "linux")]
async fn run_wakeup_inner(
    wakeup: &mut WakeupLoop,
    shutdown: &mut tokio::sync::oneshot::Receiver<()>,
) -> Result<(), BoundaryError> {
    #[expect(
        deprecated,
        reason = "tokio 1.53 deprecates AsyncFd::with_interest in favor of unsafe register_with_interest; shukuzo-node forbids unsafe_code and BorrowedFd keeps the wakeup fd open for the AsyncFd lifetime"
    )]
    let async_fd = tokio::io::unix::AsyncFd::with_interest(
        wakeup.client.shared_page.wakeup_fd(),
        tokio::io::Interest::READABLE,
    )
    .map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;

    let mut drain_eventfd = true;
    let mut watchers = WatcherPoll::OnChange;
    // Bound: exits when shutdown is signaled or a boundary error terminates the loop.
    loop {
        if drain_eventfd {
            wakeup.client.shared_page.drain_wakeup().map_err(errno_to_boundary)?;
        }
        wakeup.client.dispatch_snapshot(
            &mut wakeup.tracker,
            &wakeup.client.shared_page.snapshot(),
            &wakeup.pool,
            &wakeup.system,
            watchers,
        )?;
        tokio::select! {
            biased;
            Ok(()) | Err(_) = &mut *shutdown => return Ok(()),
            ready = async_fd.readable() => {
                let mut guard = ready.map_err(|error| BoundaryError::Frame(FrameError::Io(error)))?;
                guard.clear_ready();
                drain_eventfd = true;
                watchers = WatcherPoll::OnChange;
            }
            () = wakeup.pool.wait_for_watcher() => {
                drain_eventfd = false;
                watchers = WatcherPoll::Force;
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn errno_to_boundary(errno: rustix::io::Errno) -> BoundaryError {
    BoundaryError::Frame(FrameError::Io(std::io::Error::from_raw_os_error(errno.raw_os_error())))
}

fn broadcast_notification<T: Clone>(sinks: &Mutex<Vec<TracingUnboundedSender<T>>>, event: &T) {
    let mut guard = sinks.lock();
    guard.retain(|sink| sink.unbounded_send(event.clone()).is_ok());
}

impl fmt::Debug for RemoteClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteClient").finish_non_exhaustive()
    }
}

impl ProvideRuntimeApi<Block> for RemoteClient {
    type Api = <RuntimeApi as ConstructRuntimeApi<Block, Self>>::RuntimeApi;

    fn runtime_api(&self) -> ApiRef<'_, Self::Api> {
        <RuntimeApi as ConstructRuntimeApi<Block, Self>>::construct_runtime_api(self)
    }
}

fn map_api_error(error: sp_blockchain::Error) -> ApiError {
    if let sp_blockchain::Error::UnknownBlock(message) = error {
        ApiError::UnknownBlock(message)
    } else {
        ApiError::Application(Box::new(error))
    }
}

impl CallApiAt<Block> for RemoteClient {
    type StateBackend = RemoteTrie;

    fn call_api_at(&self, params: CallApiAtParams<'_, Block>) -> Result<Vec<u8>, ApiError> {
        self.executor
            .contextual_call(
                params.at,
                params.function,
                &params.arguments,
                params.overlayed_changes,
                params.recorder,
                params.call_context,
                params.extensions,
            )
            .map_err(map_api_error)
    }

    fn runtime_version_at(&self, at_hash: H256) -> Result<RuntimeVersion, ApiError> {
        self.executor.runtime_version(at_hash).map_err(map_api_error)
    }

    fn state_at(&self, at: H256) -> Result<Self::StateBackend, ApiError> {
        self.backend.state_at(at, TrieCacheContext::Untrusted).map_err(map_api_error)
    }

    fn initialize_extensions(&self, at: H256, extensions: &mut Extensions) -> Result<(), ApiError> {
        let Some(number) = self.number(at).map_err(map_api_error)? else {
            return Err(ApiError::UnknownBlock(format!(
                "Expect block number from id: {}",
                BlockId::<Block>::Hash(at)
            )));
        };
        extensions.merge(self.executor.execution_extensions().extensions(at, number));
        Ok(())
    }
}

impl ExecutorProvider<Block> for RemoteClient {
    type Executor = RemoteCallExecutor;

    fn executor(&self) -> &Self::Executor {
        &self.executor
    }

    fn execution_extensions(&self) -> &ExecutionExtensions<Block> {
        self.executor.execution_extensions()
    }
}

impl HeaderBackend<Block> for RemoteClient {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        self.backend.blockchain().header(hash)
    }

    fn info(&self) -> Info<Block> {
        self.backend.blockchain().info()
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        self.backend.blockchain().status(hash)
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.backend.blockchain().number(hash)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.backend.blockchain().hash(number)
    }
}

impl HeaderMetadata<Block> for RemoteClient {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> Result<CachedHeaderMetadata<Block>, Self::Error> {
        self.backend.blockchain().header_metadata(hash)
    }

    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.backend.blockchain().insert_header_metadata(hash, header_metadata);
    }

    fn remove_header_metadata(&self, hash: H256) {
        self.backend.blockchain().remove_header_metadata(hash);
    }
}

impl BlockBackend<Block> for RemoteClient {
    fn block_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        sp_blockchain::Backend::body(self.backend.blockchain(), hash)
    }

    fn block_indexed_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        sp_blockchain::Backend::block_indexed_body(self.backend.blockchain(), hash)
    }

    fn block(&self, hash: H256) -> sp_blockchain::Result<Option<SignedBlock<Block>>> {
        let Some(header) = self.header(hash)? else { return Ok(None) };
        let Some(extrinsics) = self.block_body(hash)? else { return Ok(None) };
        let justifications = self.justifications(hash)?;
        Ok(Some(SignedBlock { block: Block { header, extrinsics }, justifications }))
    }

    fn block_status(&self, hash: H256) -> sp_blockchain::Result<sp_consensus::BlockStatus> {
        match self
            .backend
            .try_state_availability(&hash)
            .map_err(BoundaryError::into_blockchain_error)?
        {
            StateAvailability::Available(_) => Ok(sp_consensus::BlockStatus::InChainWithState),
            StateAvailability::Discarded => Ok(sp_consensus::BlockStatus::InChainPruned),
            StateAvailability::Missing => Ok(sp_consensus::BlockStatus::Unknown),
        }
    }

    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        sp_blockchain::Backend::justifications(self.backend.blockchain(), hash)
    }

    fn block_hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.hash(number)
    }

    fn indexed_transaction(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        sp_blockchain::Backend::indexed_transaction(self.backend.blockchain(), hash)
    }

    fn requires_full_sync(&self) -> bool {
        false
    }
}

impl StorageProvider<Block, RemoteBackend> for RemoteClient {
    fn storage(&self, hash: H256, key: &StorageKey) -> sp_blockchain::Result<Option<StorageData>> {
        self.backend
            .boundary()
            .call(StateGetRequest { block: hash, child: None, key: key.0.clone() })
            .map(|value| value.map(StorageData))
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn storage_hash(&self, hash: H256, key: &StorageKey) -> sp_blockchain::Result<Option<H256>> {
        self.backend
            .boundary()
            .call(StateHashRequest { block: hash, child: None, key: key.0.clone() })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn storage_keys(
        &self,
        hash: H256,
        prefix: Option<&StorageKey>,
        start_key: Option<&StorageKey>,
    ) -> sp_blockchain::Result<KeysIter<RemoteTrie, Block>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        KeysIter::new(state, prefix, start_key)
    }

    fn storage_pairs(
        &self,
        hash: H256,
        prefix: Option<&StorageKey>,
        start_key: Option<&StorageKey>,
    ) -> sp_blockchain::Result<PairsIter<RemoteTrie, Block>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        PairsIter::new(state, prefix, start_key)
    }

    fn child_storage(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<StorageData>> {
        self.backend
            .boundary()
            .call(StateGetRequest {
                block: hash,
                child: Some(Vec::from(child_info.storage_key())),
                key: key.0.clone(),
            })
            .map(|value| value.map(StorageData))
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn child_storage_keys(
        &self,
        hash: H256,
        child_info: ChildInfo,
        prefix: Option<&StorageKey>,
        start_key: Option<&StorageKey>,
    ) -> sp_blockchain::Result<KeysIter<RemoteTrie, Block>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        KeysIter::new_child(state, child_info, prefix, start_key)
    }

    fn child_storage_hash(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<H256>> {
        self.backend
            .boundary()
            .call(StateHashRequest {
                block: hash,
                child: Some(Vec::from(child_info.storage_key())),
                key: key.0.clone(),
            })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn closest_merkle_value(
        &self,
        hash: H256,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<MerkleValue<H256>>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        state.closest_merkle_value(&key.0)
    }

    fn child_closest_merkle_value(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        key: &StorageKey,
    ) -> sp_blockchain::Result<Option<MerkleValue<H256>>> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        state.child_closest_merkle_value(child_info, &key.0)
    }
}

impl ProofProvider<Block> for RemoteClient {
    fn read_proof(
        &self,
        hash: H256,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        let db = state.as_trie_backend().backend_storage().clone();
        match sp_state_machine::prove_read(state, keys) {
            Ok(proof) => Ok(proof),
            Err(error) => match db.take_blockchain_error() {
                Some(blockchain_error) => Err(blockchain_error),
                None => Err(sp_blockchain::Error::Execution(Box::new(format!("{error}")))),
            },
        }
    }

    fn read_child_proof(
        &self,
        hash: H256,
        child_info: &ChildInfo,
        keys: &mut dyn Iterator<Item = &[u8]>,
    ) -> sp_blockchain::Result<StorageProof> {
        let state = self.backend.state_at(hash, TrieCacheContext::Untrusted)?;
        let db = state.as_trie_backend().backend_storage().clone();
        match sp_state_machine::prove_child_read(state, child_info, keys) {
            Ok(proof) => Ok(proof),
            Err(error) => match db.take_blockchain_error() {
                Some(blockchain_error) => Err(blockchain_error),
                None => Err(sp_blockchain::Error::Execution(Box::new(format!("{error}")))),
            },
        }
    }

    fn execution_proof(
        &self,
        hash: H256,
        method: &str,
        call_data: &[u8],
    ) -> sp_blockchain::Result<(Vec<u8>, StorageProof)> {
        self.executor.prove_execution(hash, method, call_data)
    }

    fn read_proof_collection(
        &self,
        _hash: H256,
        _start_keys: &[Vec<u8>],
        _size_limit: usize,
    ) -> sp_blockchain::Result<(CompactProof, u32)> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }

    fn storage_collection(
        &self,
        _hash: H256,
        _start_key: &[Vec<u8>],
        _size_limit: usize,
    ) -> sp_blockchain::Result<Vec<(KeyValueStorageLevel, bool)>> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }

    fn verify_range_proof(
        &self,
        _root: H256,
        _proof: CompactProof,
        _start_keys: &[Vec<u8>],
    ) -> sp_blockchain::Result<(KeyValueStates, usize)> {
        Err(BoundaryError::Unsupported.into_blockchain_error())
    }
}

impl BlockchainEvents<Block> for RemoteClient {
    fn import_notification_stream(&self) -> ImportNotifications<Block> {
        let (tx, rx) =
            mpsc::tracing_unbounded("remote-import-notifications", NOTIFICATION_WARNING_THRESHOLD);
        self.import_sinks.lock().push(tx);
        rx
    }

    fn every_import_notification_stream(&self) -> ImportNotifications<Block> {
        let (tx, rx) = mpsc::tracing_unbounded(
            "remote-every-import-notifications",
            NOTIFICATION_WARNING_THRESHOLD,
        );
        self.every_import_sinks.lock().push(tx);
        rx
    }

    fn finality_notification_stream(&self) -> FinalityNotifications<Block> {
        let (tx, rx) = mpsc::tracing_unbounded(
            "remote-finality-notifications",
            NOTIFICATION_WARNING_THRESHOLD,
        );
        self.finality_sinks.lock().push(tx);
        rx
    }

    fn storage_changes_notification_stream(
        &self,
        filter_keys: Option<&[StorageKey]>,
        child_filter_keys: Option<&[(StorageKey, Option<Vec<StorageKey>>)]>,
    ) -> sp_blockchain::Result<StorageEventStream<H256>> {
        Ok(self.storage_notifications.read().listen(filter_keys, child_filter_keys))
    }
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};

    use parity_scale_codec::Encode as _;
    use shukuzo_store::runtime::RecordedVersion;
    use sp_core::storage::StorageChangeSet;
    use sp_runtime::Digest;

    use super::*;
    use crate::boundary::BoundaryClient;
    use crate::boundary::wire::Request;
    use crate::rpc::remote::tests;

    fn test_header(number: u32) -> Header {
        Header {
            parent_hash: H256::repeat_byte(u8::try_from(number.saturating_sub(1)).unwrap_or(0)),
            number,
            state_root: H256::repeat_byte(0xAA),
            extrinsics_root: H256::repeat_byte(0xBB),
            digest: Digest::default(),
        }
    }

    fn encode_storage_change_set(
        block: &H256,
        changes: &[(StorageKey, Option<StorageData>)],
    ) -> Box<RawValue> {
        let prefix = encode_storage_prefix(block);
        let pairs: Vec<String> = changes
            .iter()
            .map(|(key, value)| {
                encode_storage_pair(&key.0, value.as_ref().map(|data| data.0.as_slice()))
            })
            .collect();
        let refs: Vec<&str> = pairs.iter().map(String::as_str).collect();
        assemble_storage_change_set(&prefix, &refs)
    }

    #[test]
    fn encoded_header_and_storage_change_sets_match_serde() {
        let header = test_header(42);
        assert_eq!(encode_header(&header).get(), serde_json::to_string(&header).unwrap());

        let block = header.hash();
        let top = vec![
            (b"zeta".to_vec(), None),
            (b"alpha".to_vec(), Some(vec![0x01, 0xAB, 0xFF])),
            (b"mid".to_vec(), Some(Vec::new())),
        ];
        let batch = BlockTopChanges::from_top(&block, &top, Charge::default());

        let expected_all = StorageChangeSet {
            block,
            changes: vec![
                (StorageKey(b"alpha".to_vec()), Some(StorageData(vec![0x01, 0xAB, 0xFF]))),
                (StorageKey(b"mid".to_vec()), Some(StorageData(Vec::new()))),
                (StorageKey(b"zeta".to_vec()), None),
            ],
        };
        assert_eq!(batch.encode_all().get(), serde_json::to_string(&expected_all).unwrap());
        assert_eq!(batch.encode_all().get().len(), batch.json_bytes());

        let filtered = batch.encode_filtered(&[b"alpha".to_vec(), b"zeta".to_vec()]).unwrap();
        let expected_filtered = StorageChangeSet {
            block,
            changes: vec![
                (StorageKey(b"alpha".to_vec()), Some(StorageData(vec![0x01, 0xAB, 0xFF]))),
                (StorageKey(b"zeta".to_vec()), None),
            ],
        };
        assert_eq!(filtered.get(), serde_json::to_string(&expected_filtered).unwrap());
        assert!(batch.encode_filtered(&[b"missing".to_vec()]).is_none());

        let snapshot = encode_storage_change_set(&block, &expected_filtered.changes);
        assert_eq!(snapshot.get(), serde_json::to_string(&expected_filtered).unwrap());
    }

    #[test]
    fn storage_subscriptions_end_when_no_room_is_spare() {
        let memory = Arc::new(Budget::try_new(1 << 20).unwrap());
        let (client, _pool) = RemoteClient::point_client_within(&memory);
        let mut wildcard = client.subscribe_storage_wildcard();
        let (_, mut filtered) = client.subscribe_storage_filtered();
        let block = H256::repeat_byte(1);
        let top = [(b"key".to_vec(), Some(vec![7; 1 << 10]))];
        client.broadcast_storage_changes(&block, &top, HeadRole::NewBest);
        let json = wildcard.try_recv().unwrap();
        let _ = filtered.try_recv().unwrap();
        let spare = memory.remaining();
        drop(json);
        assert_eq!(
            memory.remaining(),
            spare + BlockTopChanges::from_top(&block, &top, Charge::default()).json_bytes()
        );
        client.broadcast_storage_changes(&H256::repeat_byte(2), &top, HeadRole::NewBest);
        assert_eq!(memory.remaining(), spare - BlockTopChanges::encoded_bytes(&top));
        let _ = (wildcard.try_recv().unwrap(), filtered.try_recv().unwrap());

        // Room for the batch and none for the notification written from it.
        let batch = BlockTopChanges::encoded_bytes(&top);
        let _other = memory.charge(memory.remaining() - batch).unwrap();
        let last = H256::repeat_byte(3);
        client.broadcast_storage_changes(&last, &top, HeadRole::NewBest);
        assert_eq!(wildcard.try_recv().unwrap_err(), broadcast::error::TryRecvError::Closed);
        assert!(matches!(filtered.try_recv(), Err(broadcast::error::TryRecvError::Closed)));
        assert_eq!(client.storage_snapshot_head(), last);
        assert_eq!(memory.remaining(), batch);
    }

    #[tokio::test]
    async fn runtime_version_cache_refreshes_after_unsubscribed_upgrade() {
        let first = test_header(1);
        let first_hash = first.hash();
        let second = test_header(2);
        let second_hash = second.hash();
        let state_code_calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&state_code_calls);
        let transport = tests::scripted(move |request, _| match request {
            Request::StateCode(params) => {
                let _ = counted.fetch_add(1, Ordering::SeqCst);
                let (spec_version, code_hash) =
                    if params.block == first_hash { (1, [1; 32]) } else { (2, [2; 32]) };
                Ok(StateCodeReply {
                    root: H256::zero(),
                    code_hash,
                    version: RecordedVersion(RuntimeVersion { spec_version, ..Default::default() }),
                }
                .encode())
            }
            other => panic!("unexpected request: {other:?}"),
        });
        let mut snap = Snapshot::initial(&first_hash.0, 0);
        snap.best_hash = first_hash.0;
        snap.best_number = 1;
        let reader = tests::make_reader(&snap);
        let backend =
            Arc::new(RemoteBackend::new(BoundaryClient::new(transport), Arc::clone(&reader)));
        let executor =
            RemoteCallExecutor::try_new(Arc::clone(&backend), Arc::new(|_, _| panic!("unused")))
                .unwrap();
        let client = Arc::new(RemoteClient::new(backend, executor, reader));

        // First subscriber populates the cached runtime version at block 1, then drops.
        let (first_head, first_initial, sub1) = client.subscribe_runtime_version();
        assert_eq!(first_head, first_hash);
        assert!(first_initial.is_none());
        let v1 = client.load_initial_runtime_version(&first_head).await.unwrap();
        assert_eq!(v1.code_hash, [1; 32]);
        assert_eq!(state_code_calls.load(Ordering::SeqCst), 1);
        drop(sub1);

        // Block 2 imports with a runtime upgrade while no runtime-version subscriber is attached.
        client
            .notify_block_import(
                second,
                BlockOrigin::NetworkBroadcast,
                HeadRole::NewBest,
                None,
                ImportSync::Live,
            )
            .unwrap();

        // A new subscriber fetches block 2 and refreshes the cache so subsequent subscribers hit.
        let (second_head, second_initial, _sub2) = client.subscribe_runtime_version();
        assert_eq!(second_head, second_hash);
        assert!(second_initial.is_none());
        let v2 = client.load_initial_runtime_version(&second_head).await.unwrap();
        assert_eq!(v2.code_hash, [2; 32]);
        assert_eq!(state_code_calls.load(Ordering::SeqCst), 2);

        let (third_head, third_initial, _sub3) = client.subscribe_runtime_version();
        assert_eq!(third_head, second_hash);
        assert_eq!(third_initial.unwrap().code_hash, [2; 32]);
        assert_eq!(state_code_calls.load(Ordering::SeqCst), 2);
    }
}
