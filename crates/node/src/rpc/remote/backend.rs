//! Read-only `RemoteBackend`, `RemoteBlockchain`, `RemoteTrie`, and `RemoteTrieDb` for the serving process.

use core::convert::Infallible;
use core::fmt;
use core::hash::BuildHasherDefault;
use std::collections::{HashMap, HashSet};
use std::hash::DefaultHasher;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use sc_client_api::backend::{self, BlockImportOperation, NewBlockState, TrieCacheContext};
use sc_client_api::{AuxStore, UsageInfo};
use schnellru::{ByLength, LruMap};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::memory::Budget;
use shukuzo_store::frame::FrameError;
use shukuzo_store::ladder::{self, PageError, Seek, StateCache, StateFetch};
use shukuzo_workers::shared_page::SharedPageReader;
use sp_blockchain::{
    BlockGap, BlockGapType, BlockStatus, CachedHeaderMetadata, HeaderBackend, HeaderMetadata, Info,
};
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::generic::BlockId;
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
    AuxGetRequest, BlockHashesRequest, BlockNumbersRequest, BodyRawRequest, HaveStateRequest,
    HeaderRequest, JustificationsRequest, StateAvailability, StateGetRequest, StateHashRequest,
    StateNodeRequest, StatePageRequest, TreeLinksRequest, WireBlockchainError, WireError,
};
use crate::boundary::{self, BoundaryClient, BoundaryError};

type NodeCache = HashMap<H256, DBValue, BuildHasherDefault<DefaultHasher>>;

enum CapturedError {
    BackendMessage(String),
    Boundary(BoundaryError),
}

impl CapturedError {
    fn into_blockchain_error(self) -> sp_blockchain::Error {
        match self {
            Self::BackendMessage(message) => sp_blockchain::Error::Backend(message),
            Self::Boundary(error) => error.into_blockchain_error(),
        }
    }
}

/// Trie node reader backing `TrieBackend` proofs and child-trie operations in the serving process.
#[derive(Clone)]
pub struct RemoteTrieDb {
    client: BoundaryClient,
    block: H256,
    nodes: Arc<Mutex<NodeCache>>,
    error: Arc<Mutex<Option<CapturedError>>>,
}

impl RemoteTrieDb {
    /// Creates a trie node reader targeting `block`.
    pub fn new(client: BoundaryClient, block: &H256) -> Self {
        Self {
            client,
            block: *block,
            nodes: Arc::new(Mutex::new(HashMap::with_hasher(BuildHasherDefault::new()))),
            error: Arc::new(Mutex::new(None)),
        }
    }

    /// Takes the first boundary error observed during state or trie lookups, if any.
    pub(crate) fn take_blockchain_error(&self) -> Option<sp_blockchain::Error> {
        self.error.lock().take().map(CapturedError::into_blockchain_error)
    }

    fn capture_error(&self, error: &BoundaryError) {
        let mut slot = self.error.lock();
        if slot.is_none() {
            let captured = match error {
                BoundaryError::Remote(wire_error) => {
                    CapturedError::Boundary(BoundaryError::Remote(wire_error.clone()))
                }
                BoundaryError::Frame(frame_error) => {
                    CapturedError::BackendMessage(format!("{frame_error}"))
                }
                BoundaryError::ReadOnly => CapturedError::Boundary(BoundaryError::ReadOnly),
                BoundaryError::Unsupported => CapturedError::Boundary(BoundaryError::Unsupported),
            };
            *slot = Some(captured);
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
        let cached = self.nodes.lock().get(key).cloned();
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
                    let _ = self.nodes.lock().insert(*key, bytes.clone());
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
    client: &'trie BoundaryClient,
    block: H256,
}

impl StateFetch for RemoteFetch<'_> {
    type Error = BoundaryError;

    fn get(&self, child: Option<&ChildInfo>, key: &[u8]) -> Result<Option<Vec<u8>>, Self::Error> {
        self.client.call(StateGetRequest {
            block: self.block,
            child: child.map(|info| Vec::from(info.storage_key())),
            key: Vec::from(key),
        })
    }

    fn page(
        &self,
        child: Option<&ChildInfo>,
        prefix: &[u8],
        start: &[u8],
        bytes: u32,
    ) -> Result<ladder::Page, Self::Error> {
        let (max_bytes, max_entries) = if bytes == 0 {
            let frame_limit =
                u32::try_from(boundary::FRAME_BYTES).expect("boundary frame size fits u32");
            (frame_limit, Some(1))
        } else {
            (bytes, None)
        };
        let reply = self.client.call(StatePageRequest {
            block: self.block,
            child: child.map(|info| Vec::from(info.storage_key())),
            prefix: Vec::from(prefix),
            start: Some(Vec::from(start)),
            start_exclusive: false,
            values: true,
            max_bytes,
            max_entries,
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
    max_entries: Option<u32>,
    buffered: Vec<(StorageKey, Option<StorageValue>)>,
    offset: usize,
    exhausted: bool,
    errored: bool,
}

impl RemoteStorageIter {
    /// Limits each `StatePage` request to at most `max_entries` entries.
    pub const fn with_max_entries(mut self, max_entries: u32) -> Self {
        self.max_entries = Some(max_entries);
        self
    }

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
            max_entries: None,
            buffered: Vec::new(),
            offset: 0,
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
            max_entries: self.max_entries,
        };
        let page = backend.client.call(request)?;
        if let Some((last_key, _)) = page.entries.last() {
            self.cursor = Some(last_key.clone());
            self.start_exclusive = true;
        }
        self.buffered = page.entries;
        self.offset = 0;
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
        if self.offset >= self.buffered.len() {
            if self.exhausted {
                return None;
            }
            if let Err(error) = self.refill(backend, mode) {
                self.errored = true;
                return Some(Err(error));
            }
            if self.buffered.is_empty() {
                if !self.exhausted {
                    self.errored = true;
                    return Some(Err(BoundaryError::Frame(FrameError::Malformed)));
                }
                return None;
            }
        }
        let entry = self.buffered.get(self.offset).cloned()?;
        self.offset += 1;
        Some(Ok(entry))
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
        self.exhausted && !self.errored && self.offset >= self.buffered.len()
    }
}

/// Read-only state backend for one block backed by `StateGet`, `StateHash`, `StatePage`, and `StateNode`.
pub struct RemoteTrie {
    client: BoundaryClient,
    block: H256,
    trie: TrieBackend<RemoteTrieDb, BlakeTwo256>,
    cache: StateCache,
}

impl RemoteTrie {
    /// Creates a state backend at `block` with committed `state_root`.
    pub fn new(client: BoundaryClient, block: &H256, state_root: &H256) -> Self {
        let db = RemoteTrieDb::new(client.clone(), block);
        let trie = TrieBackendBuilder::new(db, *state_root).build();
        Self {
            client,
            block: *block,
            trie,
            cache: StateCache::new(&Arc::new(
                Budget::try_new(shukuzo_store::frame::CALL_BYTES)
                    .expect("the call budget is positive"),
            )),
        }
    }

    /// Returns the block hash this state targets.
    pub const fn block(&self) -> H256 {
        self.block
    }

    /// Returns the committed state root for this block.
    pub fn root(&self) -> H256 {
        *self.trie.root()
    }

    /// Takes the first boundary error observed during state or trie lookups, if any.
    pub(crate) fn take_blockchain_error(&self) -> Option<sp_blockchain::Error> {
        self.trie.backend_storage().take_blockchain_error()
    }

    const fn fetch(&self) -> RemoteFetch<'_> {
        RemoteFetch { client: &self.client, block: self.block }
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
        if let Some(cached) = self.cache.cached(child, key, |value| value.map(BlakeTwo256::hash)) {
            return Ok(cached);
        }
        self.client.call(StateHashRequest {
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
        self.cache.read(&self.fetch(), child, key, receive).map_err(map_page_error)
    }

    fn next_key(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<StorageKey>, BoundaryError> {
        self.cache.next(&self.fetch(), child, &[], key, Seek::After).map_err(map_page_error)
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
        match self.trie.closest_merkle_value(key) {
            Ok(value) => Ok(value),
            Err(error) => match self.take_blockchain_error() {
                Some(blockchain_error) => Err(blockchain_error),
                None => Err(sp_blockchain::Error::Backend(error)),
            },
        }
    }

    fn child_closest_merkle_value(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<MerkleValue<H256>>, Self::Error> {
        match self.trie.child_closest_merkle_value(child_info, key) {
            Ok(value) => Ok(value),
            Err(error) => match self.take_blockchain_error() {
                Some(blockchain_error) => Err(blockchain_error),
                None => Err(sp_blockchain::Error::Backend(error)),
            },
        }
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

/// Read-only blockchain view over the shared status page, local header-metadata LRU, and boundary socket.
pub struct RemoteBlockchain {
    client: BoundaryClient,
    shared_page: Arc<SharedPageReader>,
    metadata: Mutex<LruMap<H256, CachedHeaderMetadata<Block>, ByLength>>,
}

impl RemoteBlockchain {
    /// Creates a blockchain view sharing `client` and `shared_page`.
    pub fn new(client: BoundaryClient, shared_page: Arc<SharedPageReader>) -> Self {
        let capacity = u32::try_from(boundary::PAGE).expect("boundary page bound fits u32");
        Self { client, shared_page, metadata: Mutex::new(LruMap::new(ByLength::new(capacity))) }
    }

    /// Reads the latest lock-free status snapshot from the shared page.
    pub fn snapshot(&self) -> shukuzo_workers::shared_page::Snapshot {
        self.shared_page.snapshot()
    }
}

impl fmt::Debug for RemoteBlockchain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteBlockchain").finish_non_exhaustive()
    }
}

impl HeaderBackend<Block> for RemoteBlockchain {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        self.client
            .call(HeaderRequest { block: BlockId::Hash(hash) })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn info(&self) -> Info<Block> {
        let snap = self.shared_page.snapshot();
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
        let cached = self.metadata.lock().get(&hash).map(|meta| meta.number);
        if let Some(number) = cached {
            return Ok(Some(number));
        }
        let numbers = self
            .client
            .call(BlockNumbersRequest { hashes: vec![hash] })
            .map_err(BoundaryError::into_blockchain_error)?;
        let [number] = numbers.as_slice() else {
            return Err(BoundaryError::Frame(FrameError::Malformed).into_blockchain_error());
        };
        Ok(*number)
    }

    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        if number == 0 {
            let genesis = H256(self.shared_page.snapshot().genesis_hash);
            if !genesis.is_zero() {
                return Ok(Some(genesis));
            }
        }
        let hashes = self
            .client
            .call(BlockHashesRequest { numbers: vec![number] })
            .map_err(BoundaryError::into_blockchain_error)?;
        let [hash] = hashes.as_slice() else {
            return Err(BoundaryError::Frame(FrameError::Malformed).into_blockchain_error());
        };
        Ok(*hash)
    }
}

impl HeaderMetadata<Block> for RemoteBlockchain {
    type Error = sp_blockchain::Error;

    fn header_metadata(&self, hash: H256) -> Result<CachedHeaderMetadata<Block>, Self::Error> {
        let cached = self.metadata.lock().get(&hash).cloned();
        if let Some(meta) = cached {
            return Ok(meta);
        }
        let Some(header) = self.header(hash)? else {
            return Err(sp_blockchain::Error::UnknownBlock(format!(
                "Header was not found in the database: {hash:?}"
            )));
        };
        let meta = CachedHeaderMetadata::from(&header);
        let _ = self.metadata.lock().insert(hash, meta.clone());
        Ok(meta)
    }

    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        let _ = self.metadata.lock().insert(hash, header_metadata);
    }

    fn remove_header_metadata(&self, hash: H256) {
        let _ = self.metadata.lock().remove(&hash);
    }
}

impl sp_blockchain::Backend<Block> for RemoteBlockchain {
    fn body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        let Some(raw_extrinsics) = self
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
        self.client
            .call(JustificationsRequest { block: hash })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn last_finalized(&self) -> sp_blockchain::Result<H256> {
        Ok(H256(self.shared_page.snapshot().finalized_hash))
    }

    fn leaves(&self) -> sp_blockchain::Result<Vec<H256>> {
        self.client
            .call(TreeLinksRequest { parent: None })
            .map_err(BoundaryError::into_blockchain_error)
    }

    fn children(&self, parent_hash: H256) -> sp_blockchain::Result<Vec<H256>> {
        self.client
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
    client: BoundaryClient,
    blockchain: RemoteBlockchain,
    import_lock: RwLock<()>,
}

impl RemoteBackend {
    /// Creates a read-only backend backed by `client` and `shared_page`.
    pub fn new(client: BoundaryClient, shared_page: Arc<SharedPageReader>) -> Self {
        let blockchain = RemoteBlockchain::new(client.clone(), shared_page);
        Self { client, blockchain, import_lock: RwLock::new(()) }
    }

    /// Returns a handle to the boundary client.
    pub const fn boundary(&self) -> &BoundaryClient {
        &self.client
    }

    /// Checks state availability at `hash`, distinguishing available state, pruned state, and unknown blocks.
    pub fn try_state_availability(&self, hash: &H256) -> Result<StateAvailability, BoundaryError> {
        self.client.call(HaveStateRequest { block: *hash })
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
        self.client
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
        match self.try_state_availability(&hash).map_err(BoundaryError::into_blockchain_error)? {
            StateAvailability::Available(_) => Ok(()),
            StateAvailability::Discarded => {
                Err(BoundaryError::Remote(WireError::StateDiscarded { hash })
                    .into_blockchain_error())
            }
            StateAvailability::Missing => Err(BoundaryError::Remote(WireError::Blockchain(
                WireBlockchainError::UnknownBlock(format!(
                    "Header was not found in the database: {hash:?}"
                )),
            ))
            .into_blockchain_error()),
        }
    }

    fn unpin_block(&self, _hash: H256) {}

    fn have_state_at(&self, hash: H256, _number: u32) -> bool {
        matches!(
            self.try_state_availability(&hash)
                .expect("Backend::have_state_at is infallible; boundary state query failed"),
            StateAvailability::Available(_)
        )
    }

    fn state_at(
        &self,
        hash: H256,
        _trie_cache_context: TrieCacheContext,
    ) -> sp_blockchain::Result<Self::State> {
        let availability =
            self.try_state_availability(&hash).map_err(BoundaryError::into_blockchain_error)?;
        match availability {
            StateAvailability::Available(state_root) => {
                Ok(RemoteTrie::new(self.client.clone(), &hash, &state_root))
            }
            StateAvailability::Discarded => {
                Err(BoundaryError::Remote(WireError::StateDiscarded { hash })
                    .into_blockchain_error())
            }
            StateAvailability::Missing => Err(BoundaryError::Remote(WireError::Blockchain(
                WireBlockchainError::UnknownBlock(format!(
                    "Header was not found in the database: {hash:?}"
                )),
            ))
            .into_blockchain_error()),
        }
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
