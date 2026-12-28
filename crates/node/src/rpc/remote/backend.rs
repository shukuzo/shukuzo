//! Read-only `RemoteBackend`, `RemoteBlockchain`, `RemoteTrie`, and `RemoteTrieDb` for the serving process.

use core::convert::Infallible;
use core::fmt;
use core::hash::{BuildHasherDefault, Hash};
use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, RwLock};
use sc_client_api::backend::{self, BlockImportOperation, NewBlockState, TrieCacheContext};
use sc_client_api::{AuxStore, UsageInfo};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::SeedableRandomState;
use shukuzo_store::cache::{self, SharedPool};
use shukuzo_store::frame::FrameError;
use shukuzo_store::ladder::{self, PageError, Seek, StateCache, StateFetch};
use shukuzo_workers::shared_page::{SharedPageReader, Snapshot};
use sp_blockchain::{
    BlockGap, BlockGapType, BlockStatus, CachedHeaderMetadata, HeaderBackend, HeaderMetadata, Info,
};
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justification, Justifications, OpaqueExtrinsic};
use sp_state_machine::backend::AsTrieBackend;
use sp_state_machine::{
    BackendTransaction, ChildStorageCollection, DefaultError, IndexOperation, IterArgs,
    StateMachineStats, StorageCollection, StorageIterator, StorageKey, StorageValue, TrieBackend,
    TrieBackendBuilder, TrieBackendStorage,
};
use sp_storage::{ChildInfo, StateVersion, Storage};
use sp_trie::{DBValue, MerkleValue};

use crate::boundary::wire::{
    AuxGetRequest, BlockHashRequest, BlockNumberRequest, BodyRawRequest, HaveStateRequest,
    HeaderRequest, JustificationsRequest, ReadAt, StateAvailability, StateCodeReply,
    StateCodeRequest, StateGetBatchRequest, StateGetRequest, StateHashRequest, StateNodeRequest,
    StatePageReply, StatePageRequest, TreeLinksRequest, WireBlockchainError, WireError,
};
use crate::boundary::{self, BoundaryClient, BoundaryError};
use crate::rpc::concurrency::Permits;
use crate::rpc::remote::cache::{FlightError, ReadCache, Reads, StorageBytes, StorageRead};

/// The values that all requests together keep of the state they read hold at most this part of the
/// process's budget.
const TRIE_SHARE: usize = 8;

/// Trie nodes take this part of the read cache's bytes.
const NODE_SHARE: usize = 8;

/// Runtime metadata takes this part of the read cache's bytes, up to `METADATA_BYTES`.
const METADATA_SHARE: usize = 2;
const METADATA_BYTES: usize = 64 << 20;

type NodeCache = SharedPool<H256, DBValue, BuildHasherDefault<DefaultHasher>>;

/// An account of at most `limit` bytes drawn from the room `parent` holds free.
fn share(parent: &Arc<Budget>, limit: usize) -> Arc<Budget> {
    let held = Arc::new(Mutex::new(parent.charge(0).expect("a budget admits an empty charge")));
    let budget = Budget::with_reservation(limit.max(1), move |bytes| {
        if resize(&mut held.lock(), bytes) { Ok(()) } else { Err(MemoryError::Exhausted) }
    });
    Arc::new(budget.expect("the share is positive"))
}

fn resize(held: &mut Charge, bytes: usize) -> bool {
    held.shrink(held.bytes().saturating_sub(bytes));
    cache::cover(held, bytes)
}

/// What every state backend of the process shares: decoded trie nodes, which their hash identifies
/// at any block, and the room for the values each backend has read, which it returns on drop.
#[derive(Clone)]
struct StateCaches {
    nodes: Arc<NodeCache>,
    values: Arc<Budget>,
}

impl StateCaches {
    fn new(memory: &Arc<Budget>, node_bytes: usize) -> Self {
        let nodes = u64::try_from(node_bytes).expect("usize fits inside u64");
        let nodes = SharedPool::within(memory, nodes, 1, None, BuildHasherDefault::new());
        Self { nodes: Arc::new(nodes), values: share(memory, memory.limit() / TRIE_SHARE) }
    }
}

fn copy_error(error: &BoundaryError) -> BoundaryError {
    match error {
        BoundaryError::Remote(wire) => BoundaryError::Remote(wire.clone()),
        BoundaryError::ReadOnly => BoundaryError::ReadOnly,
        BoundaryError::Unsupported => BoundaryError::Unsupported,
        &BoundaryError::Ended { ran, waited } => BoundaryError::Ended { ran, waited },
        BoundaryError::Frame(frame) => BoundaryError::Frame(match frame {
            FrameError::Closed => FrameError::Closed,
            FrameError::Limit => FrameError::Limit,
            FrameError::Malformed => FrameError::Malformed,
            FrameError::Oversized => FrameError::Oversized,
            FrameError::Io(cause) => match cause.raw_os_error() {
                Some(code) => FrameError::Io(std::io::Error::from_raw_os_error(code)),
                None => FrameError::Closed,
            },
        }),
    }
}

/// The failure of one shared read, as its own reader has it.
fn boundary_error(error: FlightError) -> BoundaryError {
    match error {
        FlightError::Boundary(inner) => match Arc::try_unwrap(inner) {
            Ok(original) => original,
            Err(shared) => copy_error(&shared),
        },
        FlightError::Aborted => BoundaryError::Frame(FrameError::Closed),
    }
}

/// Trie node reader backing `TrieBackend` proofs and child-trie operations in the serving process.
#[derive(Clone)]
pub struct RemoteTrieDb {
    client: BoundaryClient,
    block: H256,
    nodes: Arc<NodeCache>,
    error: Arc<Mutex<Option<sp_blockchain::Error>>>,
}

impl RemoteTrieDb {
    /// Takes the first boundary error observed during state or trie lookups, if any.
    pub(crate) fn take_blockchain_error(&self) -> Option<sp_blockchain::Error> {
        self.error.lock().take()
    }

    /// Creates a trie node reader targeting `block` over the shared node cache.
    fn new(client: BoundaryClient, block: &H256, nodes: Arc<NodeCache>) -> Self {
        Self { client, block: *block, nodes, error: Arc::new(Mutex::new(None)) }
    }

    fn capture_error(&self, error: &BoundaryError) {
        let mut slot = self.error.lock();
        if slot.is_none() {
            *slot = Some(error.to_blockchain_error());
        }
    }
}

impl fmt::Debug for RemoteTrieDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteTrieDb").field("block", &self.block).finish_non_exhaustive()
    }
}

impl TrieBackendStorage<BlakeTwo256> for RemoteTrieDb {
    fn get(
        &self,
        key: &H256,
        prefix: (&[u8], Option<u8>),
    ) -> Result<Option<DBValue>, DefaultError> {
        let cached = self.nodes.lookup(0, key);
        if let Some(node) = cached {
            return Ok(Some(node));
        }
        let request = StateNodeRequest {
            block: self.block,
            node_hash: *key,
            prefix: (Vec::from(prefix.0), prefix.1),
        };
        match self.client.call(request) {
            Ok(node) => {
                if let Some(bytes) = &node {
                    shukuzo_allocator::balance_exclude(|| self.nodes.replace(0, key, bytes));
                }
                Ok(node)
            }
            Err(error) => {
                let text = format!("{error}");
                self.capture_error(&error);
                Err(text)
            }
        }
    }
}

struct RemoteFetch<'trie> {
    source: &'trie ReadSource,
    block: H256,
}

impl StateFetch for RemoteFetch<'_> {
    type Error = BoundaryError;

    fn get(&self, child: Option<&ChildInfo>, key: &[u8]) -> Result<Option<Vec<u8>>, Self::Error> {
        let stored = shukuzo_allocator::balance_exclude(|| {
            self.source.storage(&self.block, child.map(ChildInfo::storage_key), key)
        })
        .map_err(boundary_error)?;
        let value = stored.as_deref().map(Vec::from);
        shukuzo_allocator::balance_exclude(|| drop(stored));
        Ok(value)
    }

    fn page(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        start: &[u8],
        bytes: u32,
    ) -> Result<ladder::Page, Self::Error> {
        let reply = self.source.client.call(StatePageRequest {
            block: self.block,
            child: child.map(|info| Vec::from(info.storage_key())),
            prefix: Vec::from(prefix),
            start: Some(Vec::from(start)),
            start_exclusive: false,
            values: true,
            max_bytes: bytes,
        })?;
        let mut rows = Vec::with_capacity(reply.entries.len());
        for (key, value) in reply.entries {
            let Some(value) = value else {
                return Err(BoundaryError::Frame(FrameError::Malformed));
            };
            rows.push((key, value));
        }
        Ok(ladder::Page { rows, complete: !reply.has_more })
    }
}

fn map_page_error(error: PageError<BoundaryError>) -> BoundaryError {
    match error {
        PageError::Fetch(boundary_error) => boundary_error,
        PageError::Malformed => BoundaryError::Frame(FrameError::Malformed),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageMode {
    Keys,
    Pairs,
}

/// Paginated lexicographic storage iterator reading bounded `StatePage` chunks from the node.
#[derive(Debug)]
pub struct RemoteStorageIter {
    child: Option<Vec<u8>>,
    prefix: Vec<u8>,
    cursor: Option<Vec<u8>>,
    start_exclusive: bool,
    buffered: std::vec::IntoIter<(StorageKey, Option<StorageValue>)>,
    exhausted: bool,
    errored: bool,
}

impl RemoteStorageIter {
    fn new(args: &IterArgs<'_>) -> Self {
        let prefix = match args.prefix {
            Some(bytes) => Vec::from(bytes),
            None => Vec::new(),
        };
        Self {
            child: args.child_info.as_ref().map(|info| Vec::from(info.storage_key())),
            prefix,
            cursor: args.start_at.map(Vec::from),
            start_exclusive: args.start_at_exclusive,
            buffered: Vec::new().into_iter(),
            exhausted: false,
            errored: false,
        }
    }

    fn refill(&mut self, backend: &RemoteTrie, mode: PageMode) -> Result<(), BoundaryError> {
        let max_bytes = u32::try_from(boundary::FRAME_BYTES).expect("boundary frame size fits u32");
        let request = StatePageRequest {
            block: backend.block,
            child: self.child.clone(),
            prefix: self.prefix.clone(),
            start: self.cursor.clone(),
            start_exclusive: self.start_exclusive,
            values: matches!(mode, PageMode::Pairs),
            max_bytes,
        };
        let page = backend.source.client.call(request)?;
        if let Some((last_key, _)) = page.entries.last() {
            self.cursor = Some(last_key.clone());
            self.start_exclusive = true;
        }
        self.buffered = page.entries.into_iter();
        if !page.has_more {
            self.exhausted = true;
        }
        Ok(())
    }

    fn next_entry(
        &mut self,
        backend: &RemoteTrie,
        mode: PageMode,
    ) -> Option<Result<(StorageKey, Option<StorageValue>), BoundaryError>> {
        if self.errored {
            return None;
        }
        if let Some(entry) = self.buffered.next() {
            return Some(Ok(entry));
        }
        if self.exhausted {
            return None;
        }
        if let Err(error) = self.refill(backend, mode) {
            self.errored = true;
            return Some(Err(error));
        }
        match self.buffered.next() {
            Some(entry) => Some(Ok(entry)),
            None if !self.exhausted => {
                self.errored = true;
                Some(Err(BoundaryError::Frame(FrameError::Malformed)))
            }
            None => None,
        }
    }
}

impl StorageIterator<BlakeTwo256> for RemoteStorageIter {
    type Backend = RemoteTrie;
    type Error = sp_blockchain::Error;

    fn next_key(&mut self, backend: &Self::Backend) -> Option<Result<StorageKey, Self::Error>> {
        match self.next_entry(backend, PageMode::Keys)? {
            Ok((key, _value)) => Some(Ok(key)),
            Err(error) => Some(Err(error.into_blockchain_error())),
        }
    }

    fn next_pair(
        &mut self,
        backend: &Self::Backend,
    ) -> Option<Result<(StorageKey, StorageValue), Self::Error>> {
        match self.next_entry(backend, PageMode::Pairs)? {
            Ok((key, Some(value))) => Some(Ok((key, value))),
            Ok((_, None)) => {
                self.errored = true;
                Some(Err(BoundaryError::Frame(FrameError::Malformed).into_blockchain_error()))
            }
            Err(error) => Some(Err(error.into_blockchain_error())),
        }
    }

    fn was_complete(&self) -> bool {
        self.exhausted && !self.errored && self.buffered.as_slice().is_empty()
    }
}

/// Read-only state backend for one block backed by `StateGet`, `StateHash`, `StatePage`, and `StateNode`.
pub struct RemoteTrie {
    source: ReadSource,
    block: H256,
    trie: TrieBackend<RemoteTrieDb, BlakeTwo256>,
    #[expect(
        clippy::disallowed_types,
        reason = "each trie initializes its ladder once on the first state read"
    )]
    cache: OnceLock<StateCache>,
    values: Arc<Budget>,
}

impl RemoteTrie {
    /// Reads one lexicographic page of keys under `prefix`, bounded to `max_bytes` wire bytes.
    pub(crate) fn key_page(
        &self,
        prefix: &[u8],
        start: Option<&[u8]>,
        max_bytes: u32,
    ) -> Result<StatePageReply, BoundaryError> {
        self.source.client.call(StatePageRequest {
            block: self.block,
            child: None,
            prefix: Vec::from(prefix),
            start: start.map(Vec::from),
            start_exclusive: start.is_some(),
            values: false,
            max_bytes,
        })
    }

    /// Takes the first boundary error observed during state or trie lookups, if any.
    pub(crate) fn take_blockchain_error(&self) -> Option<sp_blockchain::Error> {
        self.trie.backend_storage().take_blockchain_error()
    }

    fn trie_error(&self, error: String) -> sp_blockchain::Error {
        self.take_blockchain_error().unwrap_or(sp_blockchain::Error::Backend(error))
    }

    fn sharing(source: ReadSource, block: &H256, state_root: &H256, caches: StateCaches) -> Self {
        let StateCaches { nodes, values } = caches;
        let db = RemoteTrieDb::new(source.client.clone(), block, nodes);
        let trie = TrieBackendBuilder::new(db, *state_root).build();
        Self {
            source,
            block: *block,
            trie,
            #[expect(
                clippy::disallowed_types,
                reason = "the per-trie ladder declared by RemoteTrie"
            )]
            cache: OnceLock::new(),
            values,
        }
    }

    fn state_cache(&self) -> &StateCache {
        self.cache
            .get_or_init(|| StateCache::new(&share(&self.values, shukuzo_store::frame::CALL_BYTES)))
    }

    const fn fetch(&self) -> RemoteFetch<'_> {
        RemoteFetch { source: &self.source, block: self.block }
    }

    fn fail(&self, error: BoundaryError) -> sp_blockchain::Error {
        self.trie.backend_storage().capture_error(&error);
        error.into_blockchain_error()
    }

    fn read_hash(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<H256>, BoundaryError> {
        if let Some(cache) = self.cache.get()
            && let Some(hit) = shukuzo_allocator::balance_exclude(|| {
                cache.cached(child, key, |value| value.map(BlakeTwo256::hash))
            })
        {
            return Ok(hit);
        }
        self.source.client.call(StateHashRequest {
            block: self.block,
            child: child.map(|info| Vec::from(info.storage_key())),
            key: Vec::from(key),
        })
    }

    fn read<T, F: FnOnce(Option<&[u8]>) -> T>(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
        receive: F,
    ) -> Result<T, BoundaryError> {
        shukuzo_allocator::balance_exclude(|| {
            self.state_cache().read(&self.fetch(), child, key, |value| {
                shukuzo_allocator::balance_include(|| receive(value))
            })
        })
        .map_err(map_page_error)
    }

    fn next_key(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<StorageKey>, BoundaryError> {
        let found = shukuzo_allocator::balance_exclude(|| {
            self.state_cache().next(&self.fetch(), child, &[], key, Seek::After)
        })
        .map_err(map_page_error)?;
        let copied = found.as_deref().map(Vec::from);
        shukuzo_allocator::balance_exclude(|| drop(found));
        Ok(copied)
    }
}

impl fmt::Debug for RemoteTrie {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteTrie")
            .field("block", &self.block)
            .field("root", self.trie.root())
            .finish_non_exhaustive()
    }
}

impl sp_state_machine::Backend<BlakeTwo256> for RemoteTrie {
    type Error = sp_blockchain::Error;
    type TrieBackendStorage = RemoteTrieDb;
    type RawIter = RemoteStorageIter;

    fn storage(&self, key: &[u8]) -> Result<Option<StorageValue>, Self::Error> {
        self.read(None, key, |value| value.map(Vec::from)).map_err(|error| self.fail(error))
    }

    fn storage_hash(&self, key: &[u8]) -> Result<Option<H256>, Self::Error> {
        self.read_hash(None, key).map_err(|error| self.fail(error))
    }

    fn child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<StorageValue>, Self::Error> {
        self.read(Some(child_info), key, |value| value.map(Vec::from))
            .map_err(|error| self.fail(error))
    }

    fn child_storage_hash(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<H256>, Self::Error> {
        self.read_hash(Some(child_info), key).map_err(|error| self.fail(error))
    }

    fn exists_storage(&self, key: &[u8]) -> Result<bool, Self::Error> {
        self.read(None, key, |value| value.is_some()).map_err(|error| self.fail(error))
    }

    fn exists_child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<bool, Self::Error> {
        self.read(Some(child_info), key, |value| value.is_some()).map_err(|error| self.fail(error))
    }

    fn next_storage_key(&self, key: &[u8]) -> Result<Option<StorageKey>, Self::Error> {
        self.next_key(None, key).map_err(|error| self.fail(error))
    }

    fn next_child_storage_key(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<StorageKey>, Self::Error> {
        self.next_key(Some(child_info), key).map_err(|error| self.fail(error))
    }

    fn raw_iter(&self, args: IterArgs<'_>) -> Result<Self::RawIter, Self::Error> {
        Ok(RemoteStorageIter::new(&args))
    }

    fn storage_root<'entry>(
        &self,
        delta: impl Iterator<Item = (&'entry [u8], Option<&'entry [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, BackendTransaction<BlakeTwo256>) {
        self.trie.storage_root(delta, state_version)
    }

    fn child_storage_root<'entry>(
        &self,
        child_info: &ChildInfo,
        delta: impl Iterator<Item = (&'entry [u8], Option<&'entry [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, bool, BackendTransaction<BlakeTwo256>) {
        self.trie.child_storage_root(child_info, delta, state_version)
    }

    fn register_overlay_stats(&self, stats: &StateMachineStats) {
        self.trie.register_overlay_stats(stats);
    }

    fn usage_info(&self) -> sp_state_machine::UsageInfo {
        sp_state_machine::UsageInfo::empty()
    }

    fn closest_merkle_value(&self, key: &[u8]) -> Result<Option<MerkleValue<H256>>, Self::Error> {
        self.trie.closest_merkle_value(key).map_err(|error| self.trie_error(error))
    }

    fn child_closest_merkle_value(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<MerkleValue<H256>>, Self::Error> {
        self.trie
            .child_closest_merkle_value(child_info, key)
            .map_err(|error| self.trie_error(error))
    }
}

impl AsTrieBackend<BlakeTwo256> for RemoteTrie {
    type TrieBackendStorage = RemoteTrieDb;

    fn as_trie_backend(&self) -> &TrieBackend<Self::TrieBackendStorage, BlakeTwo256> {
        &self.trie
    }
}

/// Unconstructible `BlockImportOperation` proving write paths are unreachable on `RemoteBackend`.
pub struct ReadOnlyImportOperation(Infallible);

impl BlockImportOperation<Block> for ReadOnlyImportOperation {
    type State = RemoteTrie;

    fn state(&self) -> sp_blockchain::Result<Option<&Self::State>> {
        match self.0 {}
    }

    // plainstyle-allow(accessor-prefix): the SDK's `sc_client_api::backend::BlockImportOperation` trait fixes this method name.
    fn set_block_data(
        &mut self,
        _header: Header,
        _body: Option<Vec<OpaqueExtrinsic>>,
        _indexed_body: Option<Vec<Vec<u8>>>,
        _justifications: Option<Justifications>,
        _state: NewBlockState,
    ) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    fn update_db_storage(
        &mut self,
        _update: BackendTransaction<BlakeTwo256>,
    ) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    // plainstyle-allow(accessor-prefix): the SDK's `sc_client_api::backend::BlockImportOperation` trait fixes this method name.
    fn set_genesis_state(
        &mut self,
        _storage: Storage,
        _commit: bool,
        _state_version: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        match self.0 {}
    }

    fn reset_storage(
        &mut self,
        _storage: Storage,
        _state_version: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        match self.0 {}
    }

    fn update_storage(
        &mut self,
        _update: StorageCollection,
        _child_update: ChildStorageCollection,
    ) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    fn insert_aux<I: IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>>(
        &mut self,
        _ops: I,
    ) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    fn mark_finalized(
        &mut self,
        _hash: H256,
        _justification: Option<Justification>,
    ) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    fn mark_head(&mut self, _hash: H256) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    fn update_transaction_index(
        &mut self,
        _index: Vec<IndexOperation>,
    ) -> sp_blockchain::Result<()> {
        match self.0 {}
    }

    // plainstyle-allow(accessor-prefix): the SDK's `sc_client_api::backend::BlockImportOperation` trait fixes this method name.
    fn set_create_gap(&mut self, _create_gap: bool) {
        match self.0 {}
    }
}

#[derive(Clone)]
struct ReadSource {
    client: BoundaryClient,
    shared_page: Arc<SharedPageReader>,
    cache: Arc<ReadCache>,
}

type Fetch<K, V> = fn(&ReadSource, &K) -> Result<V, BoundaryError>;

impl ReadSource {
    fn resolve_sync<
        K: Clone + Eq + Hash + Send + 'static,
        V: Clone + Send + 'static,
        F: FnOnce() -> K,
    >(
        &self,
        hit: Option<V>,
        flights: &Reads<K, V>,
        key: F,
        fetch: Fetch<K, V>,
    ) -> Result<V, FlightError> {
        if let Some(hit) = hit {
            return Ok(hit);
        }
        flights.coalesce_sync(key(), |key| fetch(self, key))
    }

    // A previous flight may have filled the cache while this caller waited for admission.
    async fn resolve_async<
        K: Clone + Eq + Hash + Send + 'static,
        V: Clone + Send + 'static,
        F: FnOnce() -> K,
    >(
        &self,
        permits: Permits,
        hit: Option<V>,
        flights: &Reads<K, V>,
        key: F,
        fetch: Fetch<K, V>,
    ) -> Result<V, FlightError> {
        if let Some(hit) = hit {
            return Ok(hit);
        }
        let source = self.clone();
        flights.coalesce_async(key(), permits, move |key| fetch(&source, key)).await
    }

    fn fetch_hash(&self, number: u32) -> Result<Option<H256>, BoundaryError> {
        let finalized = number <= self.shared_page.snapshot().finalized_number;
        let hash = self.client.call(BlockHashRequest { number })?;
        if let Some(found) = hash
            && finalized
        {
            self.cache.put_finalized_block_hash(number, &found);
        }
        Ok(hash)
    }

    /// Whether the cache can answer a later read of the state at `block`, whose number `finalized`
    /// is where it is finalized.
    fn keeps(&self, block: &H256, finalized: Option<u32>) -> bool {
        if let Some(number) = finalized {
            self.cache.put_finalized_block_hash(number, block);
        }
        self.cache.is_state_live(block, &self.shared_page.snapshot())
    }

    fn storage(
        &self,
        block: &H256,
        child: Option<&[u8]>,
        key: &[u8],
    ) -> Result<StorageBytes, FlightError> {
        self.resolve_sync(
            self.cache.storage(block, child, key, &self.shared_page.snapshot()),
            &self.cache.pending().values,
            || StorageRead::new(block, child, key),
            Self::fetch_storage,
        )
    }

    fn fetch_header(&self, hash: &H256) -> Result<Option<Arc<Header>>, BoundaryError> {
        let ReadAt { finalized, value } = self.client.call(HeaderRequest { block: *hash })?;
        let header = value.map(Arc::new);
        if let Some(header) = &header {
            self.cache.put_header(hash, Arc::clone(header), finalized);
        }
        Ok(header)
    }

    fn fetch_storage(&self, read: &Arc<StorageRead>) -> Result<StorageBytes, BoundaryError> {
        let ReadAt { finalized, value } = self.client.call(StateGetRequest {
            block: read.block,
            child: read.child.clone(),
            key: read.key.clone(),
        })?;
        let kept = if self.keeps(&read.block, finalized) { Some(Arc::clone(read)) } else { None };
        self.held(kept, value)
    }

    /// A `value`, counted for as long as a reader holds it, and cached for the read it is `kept`
    /// under.
    fn held(
        &self,
        kept: Option<Arc<StorageRead>>,
        value: Option<Vec<u8>>,
    ) -> Result<StorageBytes, BoundaryError> {
        let value = value.map(bytes::Bytes::from);
        match kept {
            Some(read) => self.cache.put_storage(read, value),
            None => value.map(|bytes| self.cache.uncached(bytes)).transpose(),
        }
    }

    fn fetch_code(&self, block: &H256) -> Result<Arc<StateCodeReply>, BoundaryError> {
        let ReadAt { finalized, value } = self.client.call(StateCodeRequest { block: *block })?;
        let reply = Arc::new(value);
        if self.keeps(block, finalized) {
            self.cache.put_state_code(block, Arc::clone(&reply));
        }
        Ok(reply)
    }
}

/// Calls `read` with one batch of `items` after the other: at most a page, whose keys take at most
/// half a frame, and half as many after each batch whose answer is longer than a call may be. An
/// inner error ends the walk; without items, one empty batch is read.
pub(crate) fn batches<
    T,
    E,
    K: Fn(&T) -> &[u8],
    F: FnMut(&[T]) -> Result<Result<(), E>, BoundaryError>,
>(
    items: &[T],
    key: K,
    mut read: F,
) -> Result<Result<(), E>, BoundaryError> {
    let mut rest = items;
    let mut most = boundary::PAGE;
    // Bound: each step reads a batch or halves one of several items.
    loop {
        let mut bytes: usize = 0;
        let mut count = 0;
        for item in rest.iter().take(most) {
            bytes = bytes.saturating_add(key(item).len());
            if count > 0 && bytes > boundary::FRAME_BYTES / 2 {
                break;
            }
            count += 1;
        }
        let (batch, after) = rest.split_at_checked(count).expect("the batch was counted in rest");
        match read(batch) {
            Ok(Ok(())) if after.is_empty() => return Ok(Ok(())),
            Ok(Ok(())) => {
                rest = after;
                most = batch.len().saturating_mul(2).min(boundary::PAGE);
            }
            Err(BoundaryError::Remote(WireError::Limit)) if batch.len() > 1 => {
                most = batch.len() / 2;
            }
            ended => return ended,
        }
    }
}

/// Read-only blockchain view over the shared status page, serving read cache, and boundary socket.
pub struct RemoteBlockchain {
    source: ReadSource,
}

impl RemoteBlockchain {
    /// Reads the latest lock-free status snapshot from the shared page.
    pub fn snapshot(&self) -> Snapshot {
        self.source.shared_page.snapshot()
    }

    fn header_arc_sync(&self, hash: &H256) -> Result<Option<Arc<Header>>, FlightError> {
        let cache = &self.source.cache;
        self.source.resolve_sync(
            cache.header(hash).map(Some),
            &cache.pending().headers,
            || *hash,
            ReadSource::fetch_header,
        )
    }
}

impl fmt::Debug for RemoteBlockchain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteBlockchain").finish_non_exhaustive()
    }
}

impl HeaderBackend<Block> for RemoteBlockchain {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        let header = shukuzo_allocator::balance_exclude(|| self.header_arc_sync(&hash))
            .map_err(FlightError::into_blockchain_error)?;
        let cloned = header.as_deref().cloned();
        shukuzo_allocator::balance_exclude(|| drop(header));
        Ok(cloned)
    }

    fn info(&self) -> Info<Block> {
        let snap = self.snapshot();
        let finalized_hash = H256(snap.finalized_hash);
        let finalized_state = if snap.has_finalized_state() {
            Some((finalized_hash, snap.finalized_number))
        } else {
            None
        };
        Info {
            best_hash: H256(snap.best_hash),
            best_number: snap.best_number,
            genesis_hash: H256(snap.genesis_hash),
            finalized_hash,
            finalized_number: snap.finalized_number,
            finalized_state,
            number_leaves: usize::try_from(snap.number_leaves)
                .expect("block tree leaf count fits inside usize"),
            block_gap: snap.block_gap().map(|(start, end)| BlockGap {
                start,
                end,
                gap_type: BlockGapType::MissingHeaderAndBody,
            }),
        }
    }

    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        Ok(match self.number(hash)? {
            Some(_) => BlockStatus::InChain,
            None => BlockStatus::Unknown,
        })
    }

    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        let snap = self.snapshot();
        if !hash.is_zero() && hash == H256(snap.best_hash) {
            return Ok(Some(snap.best_number));
        }
        if let Some(number) = self.source.cache.known_finalized_canonical(&hash, &snap) {
            return Ok(Some(number));
        }
        if let Some(header) = self.source.cache.header(&hash) {
            return Ok(Some(header.number));
        }
        self.source
            .client
            .call(BlockNumberRequest { hash })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        let cache = &self.source.cache;
        self.source
            .resolve_sync(
                cache.block_hash(number, &self.snapshot()).map(Some),
                &cache.pending().hashes,
                || number,
                |source, height| source.fetch_hash(*height),
            )
            .map_err(FlightError::into_blockchain_error)
    }
}

impl HeaderMetadata<Block> for RemoteBlockchain {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> Result<CachedHeaderMetadata<Block>, Self::Error> {
        let header = shukuzo_allocator::balance_exclude(|| self.header_arc_sync(&hash))
            .map_err(FlightError::into_blockchain_error)?;
        let Some(header) = header else {
            return Err(sp_blockchain::Error::UnknownBlock(format!(
                "Header was not found in the database: {hash:?}"
            )));
        };
        let metadata = CachedHeaderMetadata::from(&*header);
        shukuzo_allocator::balance_exclude(|| drop(header));
        Ok(metadata)
    }

    fn insert_header_metadata(&self, _hash: H256, _header_metadata: CachedHeaderMetadata<Block>) {}

    fn remove_header_metadata(&self, _hash: H256) {}
}

impl sp_blockchain::Backend<Block> for RemoteBlockchain {
    fn body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        let Some(raw_extrinsics) = self
            .source
            .client
            .call(BodyRawRequest { block: hash })
            .map_err(BoundaryError::into_blockchain_error)?
        else {
            return Ok(None);
        };
        let mut decoded = Vec::with_capacity(raw_extrinsics.len());
        for raw in raw_extrinsics {
            let extrinsic = OpaqueExtrinsic::from_bytes(&raw)
                .map_err(|error| sp_blockchain::Error::Backend(format!("{error}")))?;
            decoded.push(extrinsic);
        }
        Ok(Some(decoded))
    }

    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        self.source
            .client
            .call(JustificationsRequest { block: hash })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn last_finalized(&self) -> sp_blockchain::Result<H256> {
        Ok(H256(self.snapshot().finalized_hash))
    }

    fn leaves(&self) -> sp_blockchain::Result<Vec<H256>> {
        self.source
            .client
            .call(TreeLinksRequest { parent: None })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn children(&self, parent_hash: H256) -> sp_blockchain::Result<Vec<H256>> {
        self.source
            .client
            .call(TreeLinksRequest { parent: Some(parent_hash) })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn indexed_transaction(&self, _hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn block_indexed_body(&self, _hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        Ok(None)
    }
}

/// Read-only `sc_client_api::Backend` implementation for the serving process.
pub struct RemoteBackend {
    blockchain: RemoteBlockchain,
    import_lock: RwLock<()>,
    memory: Arc<Budget>,
    caches: StateCaches,
    metadata_bytes: usize,
}

impl RemoteBackend {
    /// Creates a read-only backend bounded by `memory`. Runtime heaps charge `memory` as other
    /// requests do; store reads, trie nodes and runtime metadata share `read_cache_bytes` from
    /// the room `memory` holds free.
    pub fn within(
        memory: &Arc<Budget>,
        client: BoundaryClient,
        shared_page: Arc<SharedPageReader>,
        read_cache_bytes: usize,
        hasher: SeedableRandomState,
    ) -> Self {
        let metadata_bytes = (read_cache_bytes / METADATA_SHARE).min(METADATA_BYTES);
        let node_bytes = read_cache_bytes / NODE_SHARE;
        let cache = ReadCache::new(memory, read_cache_bytes - metadata_bytes - node_bytes, hasher);
        let blockchain = RemoteBlockchain { source: ReadSource { client, shared_page, cache } };
        Self {
            blockchain,
            import_lock: RwLock::new(()),
            memory: Arc::clone(memory),
            caches: StateCaches::new(memory, node_bytes),
            metadata_bytes,
        }
    }

    /// The budget that bounds what the process holds.
    pub const fn memory(&self) -> &Arc<Budget> {
        &self.memory
    }

    /// The part of the read cache's bytes that runtime metadata takes.
    pub(crate) const fn metadata_bytes(&self) -> usize {
        self.metadata_bytes
    }

    /// The state at `block` with committed `state_root`, read through the shared caches.
    pub fn trie(&self, block: &H256, state_root: &H256) -> RemoteTrie {
        RemoteTrie::sharing(self.blockchain.source.clone(), block, state_root, self.caches.clone())
    }

    /// The read cache, whose occupancy the metrics endpoint reports.
    pub(crate) const fn read_cache(&self) -> &Arc<ReadCache> {
        &self.blockchain.source.cache
    }

    /// Returns a handle to the boundary client.
    pub const fn boundary(&self) -> &BoundaryClient {
        &self.blockchain.source.client
    }

    /// Checks state availability at `hash`, distinguishing available state, pruned state, and unknown blocks.
    pub fn try_state_availability(&self, hash: &H256) -> Result<StateAvailability, BoundaryError> {
        self.boundary().call(HaveStateRequest { block: *hash })
    }

    /// Returns `true` iff `SharedPage` and the cached finalized numbers prove state at `block` is
    /// live and unpruned (used by `Memo` to skip per-hit `verify` IPCs).
    pub(crate) fn is_state_live(&self, block: &H256) -> bool {
        let snap = self.blockchain.snapshot();
        self.blockchain.source.cache.is_state_live(block, &snap)
    }

    /// Pure in-memory header lookup (0 IPC; never blocks).
    pub(crate) fn try_cached_header(&self, hash: &H256) -> Option<Arc<Header>> {
        self.blockchain.source.cache.header(hash)
    }

    /// Pure in-memory finalized/head block-hash lookup (0 IPC; never blocks).
    pub(crate) fn try_cached_block_hash(&self, number: u32) -> Option<H256> {
        let snap = self.blockchain.snapshot();
        self.blockchain.source.cache.block_hash(number, &snap)
    }

    /// Pure in-memory storage lookup validated against `SharedPage` (0 IPC; never blocks).
    pub(crate) fn try_cached_storage(
        &self,
        block: &H256,
        child: Option<&[u8]>,
        key: &[u8],
    ) -> Option<StorageBytes> {
        let snap = self.blockchain.snapshot();
        self.blockchain.source.cache.storage(block, child, key, &snap)
    }

    /// Pure in-memory `StateCode` lookup validated against `SharedPage` (0 IPC; never blocks).
    pub(crate) fn try_cached_state_code(&self, block: &H256) -> Option<Arc<StateCodeReply>> {
        let snap = self.blockchain.snapshot();
        self.blockchain.source.cache.state_code(block, &snap)
    }

    /// Pure in-memory pre-encoded `RuntimeVersion` JSON lookup validated against `SharedPage`.
    pub(crate) fn try_cached_runtime_version_json(&self, block: &H256) -> Option<Arc<[u8]>> {
        let snap = self.blockchain.snapshot();
        self.blockchain.source.cache.runtime_version_json(block, &snap)
    }

    pub(crate) async fn header_async(
        &self,
        permits: Permits,
        hash: &H256,
    ) -> Result<Option<Arc<Header>>, Box<sp_blockchain::Error>> {
        let source = &self.blockchain.source;
        source
            .resolve_async(
                permits,
                self.try_cached_header(hash).map(Some),
                &source.cache.pending().headers,
                || *hash,
                ReadSource::fetch_header,
            )
            .await
            .map_err(|error| Box::new(error.into_blockchain_error()))
    }

    pub(crate) async fn block_hash_async(
        &self,
        permits: Permits,
        number: u32,
    ) -> Result<Option<H256>, Box<sp_blockchain::Error>> {
        let source = &self.blockchain.source;
        source
            .resolve_async(
                permits,
                self.try_cached_block_hash(number).map(Some),
                &source.cache.pending().hashes,
                || number,
                |source, height| source.fetch_hash(*height),
            )
            .await
            .map_err(|error| Box::new(error.into_blockchain_error()))
    }

    pub(crate) async fn storage_async(
        &self,
        permits: Permits,
        block: &H256,
        child: Option<Vec<u8>>,
        key: Vec<u8>,
    ) -> Result<StorageBytes, FlightError> {
        let source = &self.blockchain.source;
        source
            .resolve_async(
                permits,
                self.try_cached_storage(block, child.as_deref(), &key),
                &source.cache.pending().values,
                || Arc::new(StorageRead { block: *block, child, key }),
                ReadSource::fetch_storage,
            )
            .await
    }

    pub(crate) async fn state_code_async(
        &self,
        permits: Permits,
        block: &H256,
    ) -> Result<Arc<StateCodeReply>, Box<sp_blockchain::Error>> {
        let source = &self.blockchain.source;
        source
            .resolve_async(
                permits,
                self.try_cached_state_code(block),
                &source.cache.pending().codes,
                || *block,
                ReadSource::fetch_code,
            )
            .await
            .map_err(|error| Box::new(error.into_blockchain_error()))
    }

    pub(crate) fn storage_sync(
        &self,
        block: &H256,
        child: Option<&[u8]>,
        key: &[u8],
    ) -> Result<StorageBytes, FlightError> {
        self.blockchain.source.storage(block, child, key)
    }

    /// The header of a block the node announced. A read another caller has under way may have
    /// left before the block was committed, so its answer is not waited for.
    pub(crate) fn announced_header(
        &self,
        hash: &H256,
    ) -> Result<Option<Arc<Header>>, BoundaryError> {
        match self.try_cached_header(hash) {
            Some(header) => Ok(Some(header)),
            None => self.blockchain.source.fetch_header(hash),
        }
    }

    pub(crate) fn state_code_boundary(
        &self,
        block: &H256,
    ) -> Result<Arc<StateCodeReply>, BoundaryError> {
        let source = &self.blockchain.source;
        source
            .resolve_sync(
                self.try_cached_state_code(block),
                &source.cache.pending().codes,
                || *block,
                ReadSource::fetch_code,
            )
            .map_err(boundary_error)
    }

    pub(crate) fn state_code_sync(
        &self,
        block: &H256,
    ) -> Result<Arc<StateCodeReply>, Box<sp_blockchain::Error>> {
        self.state_code_boundary(block).map_err(|error| Box::new(error.into_blockchain_error()))
    }

    pub(crate) fn storage_batch_sync(
        &self,
        block: &H256,
        child: Option<&[u8]>,
        keys: &[sp_core::storage::StorageKey],
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Vec<StorageBytes>>, BoundaryError> {
        if cancelled() {
            return Ok(None);
        }
        let source = &self.blockchain.source;
        let snap = self.blockchain.snapshot();
        let mut results = Vec::with_capacity(keys.len());
        let mut misses = Vec::new();
        for (index, key) in keys.iter().enumerate() {
            match source.cache.storage(block, child, &key.0, &snap) {
                Some(value) => results.push(value),
                None => {
                    misses.push((index, key.0.as_slice()));
                    results.push(None);
                }
            }
        }
        if misses.is_empty() {
            return Ok(Some(results));
        }
        let read = batches(
            &misses,
            |(_index, key)| key,
            |batch| {
                if cancelled() {
                    return Ok(Err(()));
                }
                let ReadAt { finalized, value: values } =
                    source.client.call(StateGetBatchRequest {
                        block: *block,
                        child: child.map(Vec::from),
                        keys: batch.iter().map(|(_index, key)| Vec::from(*key)).collect(),
                    })?;
                if values.len() != batch.len() {
                    return Err(BoundaryError::Frame(FrameError::Malformed));
                }
                let keeps = source.keeps(block, finalized);
                // reason: the reply length matches the batch.
                for ((index, key), value) in batch.iter().zip(values) {
                    let kept = if keeps { Some(StorageRead::new(block, child, key)) } else { None };
                    *results.get_mut(*index).expect("one result per key") =
                        source.held(kept, value)?;
                }
                Ok(Ok(()))
            },
        )?;
        Ok(read.ok().map(|()| results))
    }

    fn state_root(&self, hash: &H256) -> Result<H256, BoundaryError> {
        Err(BoundaryError::Remote(match self.try_state_availability(hash)? {
            StateAvailability::Available(state_root) => return Ok(state_root),
            StateAvailability::Discarded => WireError::StateDiscarded { hash: *hash },
            StateAvailability::Missing => WireError::Blockchain(WireBlockchainError::UnknownBlock(
                format!("Header was not found in the database: {hash:?}"),
            )),
        }))
    }
}

impl fmt::Debug for RemoteBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteBackend").finish_non_exhaustive()
    }
}

impl AuxStore for RemoteBackend {
    fn insert_aux<
        'entry,
        'delete: 'entry,
        'insert: 'entry,
        I: IntoIterator<Item = &'entry (&'insert [u8], &'insert [u8])>,
        D: IntoIterator<Item = &'entry &'delete [u8]>,
    >(
        &self,
        _insert: I,
        _delete: D,
    ) -> sp_blockchain::Result<()> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    // plainstyle-allow(accessor-prefix): the SDK's `sc_client_api::AuxStore` trait fixes this method name.
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        self.boundary()
            .call(AuxGetRequest { key: Vec::from(key) })
            .map_err(BoundaryError::into_blockchain_error)
    }
}

impl backend::Backend<Block> for RemoteBackend {
    type BlockImportOperation = ReadOnlyImportOperation;
    type Blockchain = RemoteBlockchain;
    type State = RemoteTrie;
    type OffchainStorage = InMemOffchainStorage;

    fn begin_operation(&self) -> sp_blockchain::Result<Self::BlockImportOperation> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    fn begin_state_operation(
        &self,
        _operation: &mut Self::BlockImportOperation,
        _block: H256,
    ) -> sp_blockchain::Result<()> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    fn commit_operation(
        &self,
        _transaction: Self::BlockImportOperation,
    ) -> sp_blockchain::Result<()> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    fn finalize_block(
        &self,
        _hash: H256,
        _justification: Option<Justification>,
    ) -> sp_blockchain::Result<()> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    fn append_justification(
        &self,
        _hash: H256,
        _justification: Justification,
    ) -> sp_blockchain::Result<()> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    fn blockchain(&self) -> &Self::Blockchain {
        &self.blockchain
    }

    fn usage_info(&self) -> Option<UsageInfo> {
        None
    }

    fn offchain_storage(&self) -> Option<Self::OffchainStorage> {
        None
    }

    fn pin_block(&self, hash: H256) -> sp_blockchain::Result<()> {
        match self.state_root(&hash) {
            Ok(_) => Ok(()),
            Err(error) => Err(error.into_blockchain_error()),
        }
    }

    fn unpin_block(&self, _hash: H256) {}

    fn have_state_at(&self, hash: H256, _number: u32) -> bool {
        self.is_state_live(&hash)
            || matches!(self.try_state_availability(&hash), Ok(StateAvailability::Available(_)))
    }

    fn state_at(
        &self,
        hash: H256,
        _trie_cache_context: TrieCacheContext,
    ) -> sp_blockchain::Result<Self::State> {
        let state_root = self.state_root(&hash).map_err(BoundaryError::into_blockchain_error)?;
        Ok(self.trie(&hash, &state_root))
    }

    fn revert(
        &self,
        _count: u32,
        _revert_finalized: bool,
    ) -> sp_blockchain::Result<(u32, HashSet<H256>)> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    fn remove_leaf_block(&self, _hash: H256) -> sp_blockchain::Result<()> {
        Err(BoundaryError::ReadOnly.into_blockchain_error())
    }

    // plainstyle-allow(accessor-prefix): the SDK's `sc_client_api::backend::Backend` trait fixes this method name.
    fn get_import_lock(&self) -> &RwLock<()> {
        &self.import_lock
    }

    fn requires_full_sync(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};

    use parity_scale_codec::Encode as _;
    use sc_client_api::backend::Backend as _;
    use sp_state_machine::Backend as _;

    use super::*;
    use crate::boundary::wire::Request;
    use crate::rpc::remote::tests;

    const STANDALONE_BYTES: usize = 1 << 30;

    fn standalone() -> Arc<Budget> {
        Arc::new(Budget::try_new(STANDALONE_BYTES).expect("the standalone budget is positive"))
    }

    impl RemoteTrie {
        pub(crate) fn new(client: BoundaryClient, block: &H256, state_root: &H256) -> Self {
            let reader = tests::make_reader(&Snapshot::initial(&[0; 32], 0));
            RemoteBackend::new(client, reader).trie(block, state_root)
        }
    }

    impl RemoteBackend {
        pub(crate) fn new(client: BoundaryClient, shared_page: Arc<SharedPageReader>) -> Self {
            Self::within(&standalone(), client, shared_page, 16 << 20, SeedableRandomState::fixed())
        }
    }

    impl RemoteTrieDb {
        pub(crate) fn within(client: BoundaryClient, block: &H256, limit: usize) -> Self {
            let memory = Arc::new(Budget::try_new(limit).unwrap());
            Self::new(client, block, StateCaches::new(&memory, limit).nodes)
        }

        pub(crate) fn cached_node_bytes(&self) -> usize {
            usize::try_from(self.nodes.budget().used()).unwrap()
        }
    }

    impl RemoteTrie {
        pub(crate) fn has_state_cache(&self) -> bool {
            self.cache.get().is_some()
        }
    }

    #[test]
    fn have_state_at_uses_live_state_and_returns_false_on_boundary_error() {
        let best = H256::repeat_byte(1);
        let other = H256::repeat_byte(2);
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let transport = tests::scripted(move |request, _| match request {
            Request::HaveState(_) => {
                let _ = counted.fetch_add(1, Ordering::Relaxed);
                Err(BoundaryError::Frame(FrameError::Closed))
            }
            unexpected => panic!("unexpected request: {unexpected:?}"),
        });
        let reader = tests::make_reader(&Snapshot::initial(&best.0, 1));
        let backend = RemoteBackend::new(BoundaryClient::new(transport), reader);

        assert!(backend.have_state_at(best, 1));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(!backend.have_state_at(other, 2));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn shared_cache_population_and_cross_thread_eviction_do_not_grow_balance() {
        let best = H256::repeat_byte(9);
        let root = H256::repeat_byte(3);
        let transport = tests::scripted(move |request, _| match request {
            Request::StateGet(_) => {
                Ok(ReadAt { finalized: Some(1), value: Some(vec![0x5A_u8; 64 << 10]) }.encode())
            }
            Request::StatePage(page) => Ok(StatePageReply {
                entries: vec![(page.start.unwrap_or_default(), Some(vec![0x5A_u8; 64 << 10]))],
                has_more: false,
            }
            .encode()),
            Request::StateNode(_) => Ok(Some(vec![0xC3_u8; 64 << 10]).encode()),
            unexpected => panic!("unexpected request: {unexpected:?}"),
        });
        let reader = tests::make_reader(&Snapshot::initial(&best.0, 1));
        let memory = Arc::new(Budget::try_new(8 << 20).unwrap());
        let backend = Arc::new(RemoteBackend::within(
            &memory,
            BoundaryClient::new(transport),
            reader,
            2 << 20,
            SeedableRandomState::fixed(),
        ));
        let trie = backend.trie(&best, &root);

        let balance = shukuzo_allocator::Balance::of_thread();
        for index in 0_u8..24 {
            let key = [index; 32];
            let value = trie.storage(&key).unwrap().unwrap();
            assert_eq!(value.len(), 64 << 10);
            drop(value);
            let node =
                trie.as_trie_backend().backend_storage().get(&H256(key), (&[], None)).unwrap();
            assert_eq!(node.unwrap().len(), 64 << 10);
        }
        // Evict entries populated by this thread from another thread.
        let other = Arc::clone(&backend);
        std::thread::Builder::new()
            .spawn(move || {
                let other_trie = other.trie(&best, &root);
                for index in 100_u8..164 {
                    let key = [index; 32];
                    let _ = other_trie.storage(&key).unwrap();
                    let _ = other_trie
                        .as_trie_backend()
                        .backend_storage()
                        .get(&H256(key), (&[], None))
                        .unwrap();
                }
            })
            .unwrap()
            .join()
            .unwrap();
        // Shared cache misses and cross-thread evictions leave the thread's call balance near zero.
        let drift = balance.bytes();
        assert!(drift <= 64 << 10, "unexpected balance drift after shared cache churn: {drift}");

        // Caller-retained allocations remain fully accounted.
        let kept = trie
            .as_trie_backend()
            .backend_storage()
            .get(&H256::repeat_byte(200), (&[], None))
            .unwrap()
            .unwrap();
        assert!(balance.bytes() >= drift + 64 * 1024);
        drop(kept);
    }
}
