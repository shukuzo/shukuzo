//! An execution's trie and SDK view, independent of the live head.
#![expect(
    clippy::pub_use,
    reason = "the node and the tests name the reception, request, state, validation, scratch and spill types at `execution::`"
)]

/// Whole ranges whose blocks passed author, execution and post-state root checks.
pub(crate) const EXECUTED: redb::TableDefinition<'_, u32, u32> =
    redb::TableDefinition::new("executed");

mod pool;
mod requests;
mod scratch;
pub use crate::execution::pool::{Completed, Pool, PoolIter, Response};
pub use crate::execution::requests::{MAX_SAME_REQUESTS, Requests};
mod seed;
mod state;
pub use state::{ParentTrie, RawIter};
mod spill;
pub(crate) mod validation;
pub use validation::{Trust, joined};
pub(crate) mod trie;
pub use crate::execution::scratch::{Restored, Stored};
pub use crate::execution::spill::Run;
pub(crate) use crate::execution::spill::{Spill, SpillKeys};
pub use crate::nodes::stored::StoredRow;

use core::fmt;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use sc_client_api::UsageInfo;
use sc_client_api::backend::{self, AuxStore, LocalBackend, NewBlockState, TrieCacheContext};
use shukuzo_core::block::{Block, Header};
use sp_blockchain::{BlockStatus, CachedHeaderMetadata, HeaderBackend, HeaderMetadata, Info};
use sp_core::H256;
use sp_core::offchain::storage::InMemOffchainStorage;
use sp_runtime::traits::BlakeTwo256;
use sp_runtime::{Justification, Justifications, OpaqueExtrinsic};
use sp_state_machine::{
    BackendTransaction, ChildStorageCollection, IndexOperation, StorageCollection,
};
use sp_storage::{StateVersion, Storage};

use crate::store::Roots;
use crate::{Store, StoreError};

const DIRECTORY: &str = "executions";
const CHECKPOINT_DATABASE: &str = "state.redb";

/// Admit the kept execution databases without opening them for writing or removing scratch:
/// the request ledger, and each checkpoint unless it is damaged, which the execution discards
/// when it starts. A checkpoint in a format this binary does not read refuses the store.
pub(crate) fn admit_directory(directory: &Path, roots: Roots) -> Result<(), StoreError> {
    let mut ends = BTreeSet::new();
    for (path, admitted) in admitted(directory, roots)? {
        match admitted {
            Ok(block) => distinct(&mut ends, &path, block)?,
            Err(error) if refuses(&error) => return Err(error),
            Err(_) => {}
        }
    }
    Ok(())
}

/// Check every kept execution database as `check-store` reports it: a damaged checkpoint refuses
/// with its path and its failure.
pub(crate) fn check_directory(directory: &Path, roots: Roots) -> Result<(), StoreError> {
    let mut ends = BTreeSet::new();
    for (path, admitted) in admitted(directory, roots)? {
        distinct(&mut ends, &path, admitted?)?;
    }
    Ok(())
}

/// Each accepted checkpoint's directory with its end or the failure of its admission, once the
/// request ledger is admitted.
fn admitted(
    directory: &Path,
    roots: Roots,
) -> Result<impl Iterator<Item = (PathBuf, Result<u32, StoreError>)>, StoreError> {
    let root = directory.join(DIRECTORY);
    let directories = subdirectories(&root)?;
    let mut builder = redb::Builder::new();
    let _ = builder.set_cache_size(1 << 20);
    let ledger = root.join(requests::FILE);
    let _ = requests::check_existing(&builder, &ledger, roots)
        .map_err(|cause| entry_error(&ledger, cause))?;
    Ok(directories.accepted.into_iter().map(move |path| admission(path, roots)))
}

/// `path` with its checkpoint's end or the failure of its admission.
fn admission(path: PathBuf, roots: Roots) -> (PathBuf, Result<u32, StoreError>) {
    let end = scratch::Scratch::admit(&path, roots);
    (path, end)
}

/// Records the checkpoint at `path` ending at `block`, refusing a second one at the same end.
fn distinct(ends: &mut BTreeSet<u32>, path: &Path, block: u32) -> Result<(), StoreError> {
    if ends.insert(block) {
        Ok(())
    } else {
        Err(entry_error(path, StoreError::DuplicateScratch { block }))
    }
}

/// Whether `cause` refuses the store rather than its checkpoint: a format this binary does not
/// read, which a newer binary opens, or an entry the store never makes, such as a link, which
/// something outside the store placed. Any other failure of a checkpoint's checks is damage to
/// derived state, which the execution discards and computes again.
fn refuses(cause: &StoreError) -> bool {
    matches!(
        cause.innermost(),
        StoreError::UnsupportedArtifactVersion { artifact: _, found: _, expected: _ }
            | StoreError::Inspect(_)
    )
}

/// A checkpoint the execution discarded for failing a check: its directory, renamed under
/// `retired-` and removed, and the check's failure.
#[derive(Debug)]
pub struct Discarded {
    /// The checkpoint's directory.
    pub path: PathBuf,
    /// The failure of the check it failed.
    pub cause: Box<StoreError>,
}

const _: () = assert!(size_of::<Discarded>() == 32, "a discarded checkpoint is a path and a box");

/// The accepted checkpoints that passed their checks, and those discarded for damage.
#[derive(Debug, Default)]
pub struct Kept {
    /// The checked checkpoints.
    pub stored: Vec<Stored>,
    /// The discarded checkpoints.
    pub discarded: Vec<Discarded>,
}

/// The visible accepted and disposable names beneath the execution directory.
#[derive(Default)]
struct Subdirectories {
    accepted: Vec<PathBuf>,
    disposable: Vec<PathBuf>,
}

fn subdirectories(root: &Path) -> Result<Subdirectories, StoreError> {
    let mut directories = Subdirectories::default();
    if !real_directory(root)? {
        return Ok(directories);
    }
    let entries =
        fs::read_dir(root).map_err(|error| entry_error(root, StoreError::Inspect(error)))?;
    for entry in entries {
        let entry = entry.map_err(|error| entry_error(root, StoreError::Inspect(error)))?;
        let name = entry.file_name();
        let path = entry.path();
        // reason: DirEntry metadata does not traverse a symbolic link.
        let metadata =
            entry.metadata().map_err(|error| entry_error(&path, StoreError::Inspect(error)))?;
        match (metadata.is_dir(), metadata.is_file(), metadata.is_symlink()) {
            (false, true, false) if name == requests::FILE => continue,
            (true, false, false) if name != requests::FILE => {}
            _ => {
                let expected =
                    if name == requests::FILE { "a regular file" } else { "a directory" };
                return Err(wrong_type(&path, expected));
            }
        }
        if name
            .to_str()
            .is_some_and(|name| name.starts_with("seed-") || name.starts_with("retired-"))
        {
            // reason: an interrupted seed or retirement may lack either entry.
            let database = path.join(CHECKPOINT_DATABASE);
            let _ = regular_metadata(&database).map_err(|cause| entry_error(&database, cause))?;
            let _ = real_directory(&path.join("spill"))?;
            directories.disposable.push(path);
        } else {
            directories.accepted.push(path);
        }
    }
    directories.accepted.sort_unstable();
    directories.disposable.sort_unstable();
    Ok(directories)
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(StoreError::Inspect(error)),
    }
}

fn real_directory(path: &Path) -> Result<bool, StoreError> {
    match metadata(path).map_err(|cause| entry_error(path, cause))? {
        Some(metadata) if metadata.is_dir() => Ok(true),
        Some(_) => Err(wrong_type(path, "a directory")),
        None => Ok(false),
    }
}

fn regular_metadata(path: &Path) -> Result<Option<fs::Metadata>, StoreError> {
    match metadata(path)? {
        Some(metadata) if !metadata.is_file() => Err(wrong_type(path, "a regular file")),
        found => Ok(found),
    }
}

fn entry_error(path: &Path, cause: StoreError) -> StoreError {
    StoreError::ExecutionEntry { path: PathBuf::from(path), cause: Arc::new(cause) }
}

fn wrong_type(path: &Path, expected: &str) -> StoreError {
    StoreError::Inspect(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("{} must be {expected}", path.display()),
    ))
}

/// The first storage failure and native executor failure of one serial runtime call.
#[derive(Debug, Default)]
pub struct Errors {
    /// The first storage failure.
    pub storage: Option<StoreError>,
    /// The first native executor failure.
    pub executor: Option<Arc<shukuzo_executor::Failure>>,
}

/// One independent head; no nodes are read from the store's history tiers.
pub(crate) struct Execution {
    nodes: scratch::View,
    root: H256,
    number: u32,
    hash: H256,
    aux: BTreeMap<Vec<u8>, Vec<u8>>,
    errors: Arc<Mutex<Errors>>,
    metadata: (Option<Vec<u8>>, Option<Vec<u8>>),
    _store: Arc<Store>,
}

/// The canonical header captured before requesting an execution's starting state.
pub struct Boundary {
    store: Arc<Store>,
    header: Header,
    lease: crate::store::Lease,
}

impl fmt::Debug for Boundary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Boundary").field("number", &self.header.number).finish_non_exhaustive()
    }
}

impl Boundary {
    /// The captured canonical header.
    #[cfg(any(test, feature = "testing"))]
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// The empty reception of this boundary's state, with `cache` page-cache bytes.
    pub fn pool(&self, cache: usize) -> Result<Pool, StoreError> {
        Pool::new(&self.store, self.header.clone(), cache)
    }

    /// Positions the state whose nodes `nodes` holds, as a completed reception of it would.
    #[cfg(any(test, feature = "testing"))]
    pub fn position_nodes(
        self,
        nodes: &sp_trie::MemoryDB<BlakeTwo256>,
    ) -> Result<Arc<Backend>, StoreError> {
        let pool = self.pool(1 << 20)?;
        pool.insert(&Response::whole(nodes, &self.header.state_root)?)?;
        let completed = pool.complete()?;
        self.position(completed, 1 << 20)
    }

    /// One walk of the reception bound to this header positions its nodes, derives the
    /// execution's inventory and writes its scratch seed. Missing or unreachable nodes refuse
    /// the state as `InvalidStateRoot`; a local read or write failure is reported as itself.
    pub fn position(self, completed: Completed, cache: usize) -> Result<Arc<Backend>, StoreError> {
        let Self { store, header, lease } = self;
        if completed.header() != &header {
            return Err(StoreError::from(sp_blockchain::Error::Backend(format!(
                "reception for {:?} cannot seed boundary {:?}",
                completed.header().hash(),
                header.hash()
            ))));
        }
        let seeding = scratch::Seeding::new(&store, header.clone(), cache)?;
        let inventory = seed::position(&completed, &seeding)?;
        let nodes = seeding.view()?;
        drop(completed);
        let execution = Arc::new(RwLock::new(Execution {
            nodes,
            root: header.state_root,
            number: header.number,
            hash: header.hash(),
            aux: BTreeMap::new(),
            errors: Arc::default(),
            metadata: Default::default(),
            _store: Arc::clone(&store),
        }));
        Ok(Arc::new(Backend {
            scratch: Mutex::new(None),
            start: Mutex::new(Some(Start::Positioned { seeding, inventory })),
            blockchain: Blockchain { execution, store },
            import: RwLock::new(()),
            lease: Mutex::new(lease),
            active: Mutex::new(None),
        }))
    }
}

/// The guard keeps a parent's nodes unchanged until its runtime call has finished.
pub struct Nodes(parking_lot::lock_api::ArcRwLockReadGuard<parking_lot::RawRwLock, Execution>);

impl fmt::Debug for Nodes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Nodes").field("number", &self.0.number).finish_non_exhaustive()
    }
}

/// Counts one old value read by a runtime call, for the tests that prove how many it reads.
fn old_value_read() {
    cfg_select! {
        test => trie::tests::OLD_VALUE_READS.with(|reads| reads.set(reads.get() + 1)),
        _ => {}
    }
}

impl sp_state_machine::TrieBackendStorage<BlakeTwo256> for Nodes {
    fn get(
        &self,
        key: &H256,
        prefix: hash_db::Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, sp_state_machine::DefaultError> {
        old_value_read();
        match self.0.nodes.node(key, &prefix) {
            Ok(Some(bytes)) => Ok(Some(bytes)),
            result => {
                let error = match result {
                    Err(error) => error,
                    Ok(_) => StoreError::MissingNode { hash: *key },
                };
                let message = shukuzo_core::error::report(&error);
                let _ = self.0.errors.lock().storage.get_or_insert(error);
                Err(message)
            }
        }
    }
}

/// Authenticated ancestry comes from the store; execution progress determines SDK status.
pub struct Blockchain {
    execution: Arc<RwLock<Execution>>,
    store: Arc<Store>,
}

impl fmt::Debug for Blockchain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blockchain").finish_non_exhaustive()
    }
}

/// The client uses this backend for runtime calls; its importer cannot mutate the live head.
pub struct Backend {
    // Captured states keep their scratch database and store alive through Execution.
    scratch: Mutex<Option<scratch::Scratch>>,
    start: Mutex<Option<Start>>,
    blockchain: Blockchain,
    import: RwLock<()>,
    lease: Mutex<crate::store::Lease>,
    active: crate::prepare::Active,
}

impl fmt::Debug for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backend").finish_non_exhaustive()
    }
}

/// What the execution's first run begins from; the run takes it.
#[expect(
    clippy::large_enum_variant,
    reason = "one start per execution, taken once by its first run; boxing adds nothing but an allocation"
)]
pub(crate) enum Start {
    /// Positioning wrote the seed and derived the inventory in its walk; the run flushes the seed.
    Positioned { seeding: scratch::Seeding, inventory: trie::Inventory },
    /// Restore checked the scratch and derived the inventory.
    Restored(trie::Inventory),
}

fn unsupported() -> sp_blockchain::Error {
    sp_blockchain::Error::Backend(String::from(
        "execution clients do not import or finalize blocks",
    ))
}

impl Backend {
    /// The shared slot for the current runtime call's first storage and executor failures.
    pub fn errors(&self) -> Arc<Mutex<Errors>> {
        Arc::clone(&self.blockchain.execution.read().errors)
    }

    /// The encoded BABE configuration and initial `EpochChanges` the execution was seeded with.
    pub fn metadata(&self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        self.blockchain.execution.read().metadata.clone()
    }

    /// Records the encoded BABE configuration and, where seeded, its initial `EpochChanges`.
    pub fn record_metadata(&self, configuration: Vec<u8>, epochs: Option<Vec<u8>>) {
        self.blockchain.execution.write().metadata = (Some(configuration), epochs);
    }

    /// Drops the initial `EpochChanges` once a block's digest carries BABE `NextEpochData`.
    pub fn clear_initial_epochs(&self) {
        self.blockchain.execution.write().metadata.1 = None;
    }

    /// Only seed construction supplies auxiliary rows outside a checked block's transaction.
    pub fn seed_aux(&self, key: Vec<u8>, value: Vec<u8>) {
        assert!(
            self.scratch.lock().is_none(),
            "the node seeds auxiliary rows before it flushes the seed, on one thread"
        );
        let _ = self.blockchain.execution.write().aux.insert(key, value);
    }

    /// Checks every accepted scratch before scheduling or pruning any of them, and discards each
    /// that fails a check for damage.
    ///
    /// # Errors
    ///
    /// Returns a checkpoint's format this binary does not read, two checkpoints at one end, or
    /// the failure to remove a directory.
    pub fn stored(store: &Arc<Store>, cache: usize) -> Result<Kept, StoreError> {
        let directory = store.core().directory.join(DIRECTORY);
        let directories = subdirectories(&directory)?;
        let mut ends = BTreeSet::new();
        let mut kept = Kept::default();
        for path in directories.accepted {
            let state = match scratch::Scratch::inspect(Arc::clone(store), &path, cache) {
                Ok(state) => state,
                Err(cause) if refuses(&cause) => return Err(cause),
                Err(cause) => {
                    scratch::remove_directory(store.core().writes.sync, &path)?;
                    kept.discarded.push(Discarded { path, cause: Box::new(cause) });
                    continue;
                }
            };
            if !ends.insert(state.number()) {
                return Err(StoreError::DuplicateScratch { block: state.number() });
            }
            kept.stored.push(state);
        }
        for path in directories.disposable {
            fs::remove_dir_all(path).map_err(StoreError::Remove)?;
        }
        Ok(kept)
    }

    /// Called after the execution's clients and spill have dropped.
    pub fn retire(&self) -> Result<(), StoreError> {
        let taken = self.scratch.lock().take();
        if let Some(scratch) = taken {
            scratch.retire()?;
        }
        Ok(())
    }

    /// The directory of the flushed scratch, while one is held.
    pub fn scratch_directory(&self) -> Option<PathBuf> {
        self.scratch.lock().as_ref().map(|scratch| PathBuf::from(scratch.directory()))
    }

    /// Reads a captured execution's body even after its lease is below the logical window.
    pub fn body(&self, number: u32) -> Result<Option<Vec<OpaqueExtrinsic>>, StoreError> {
        if number < self.lease.lock().number() {
            return Err(StoreError::MissingHistory { block: number });
        }
        self.blockchain.store.leased_body(number)
    }

    /// Attaches one block's preparation to this backend until the scope drops.
    pub fn scope(&self) -> crate::prepare::Scope<'_> {
        crate::prepare::Scope::new(&self.active, self.blockchain.store.core())
    }

    pub(crate) fn state_at_current(&self) -> ParentTrie {
        let execution = self.blockchain.execution.read_arc();
        ParentTrie::new(Nodes(execution), self.active.lock().clone())
    }

    /// A backend at genesis built from `storage`, which must commit to the genesis header's root.
    pub fn genesis(store: Arc<Store>, storage: &Storage) -> Result<Arc<Self>, StoreError> {
        let lease = {
            let _files_guard = store.core().files.read();
            store.core().lease(0)
        };
        let header = store.chain().genesis();
        let seeding = scratch::Seeding::new(&store, header.clone(), 0)?;
        let root =
            seed::genesis(storage, store.chain().code().version().state_version(), &seeding)?;
        if root != header.state_root {
            return Err(StoreError::from(sp_blockchain::Error::InvalidStateRoot));
        }
        let inventory = seeding.inventory(&root)?;
        let nodes = seeding.view()?;
        let execution = Arc::new(RwLock::new(Execution {
            nodes,
            root,
            number: 0,
            hash: header.hash(),
            aux: BTreeMap::new(),
            errors: Arc::default(),
            metadata: Default::default(),
            _store: Arc::clone(&store),
        }));
        Ok(Arc::new(Self {
            scratch: Mutex::new(None),
            start: Mutex::new(Some(Start::Positioned { seeding, inventory })),
            blockchain: Blockchain { execution, store },
            import: RwLock::new(()),
            lease: Mutex::new(lease),
            active: Mutex::new(None),
        }))
    }

    /// Resolves the finalized boundary before any state request and leases it, so pruning keeps
    /// its execution inputs however far the window then rises. `None` when the window has already
    /// risen above `number`: nothing is requested.
    pub fn received(store: Arc<Store>, number: u32) -> Result<Option<Boundary>, StoreError> {
        let lease = {
            let _files_guard = store.core().files.read();
            if number < store.window().start {
                return Ok(None);
            }
            store.core().lease(number)
        };
        let Some(point) = store.finalized(Some(&sp_runtime::generic::BlockId::Number(number)))?
        else {
            return Err(StoreError::from(sp_blockchain::Error::UnknownBlock(format!(
                "execution starting-state boundary #{number}"
            ))));
        };
        let header = point.header().clone();
        Ok(Some(Boundary { store, header, lease }))
    }

    /// Compares the SDK transaction root with its authenticated header before changing nodes.
    /// All reads of the parent must have ended before this call.
    fn commit(
        &self,
        hash: &H256,
        root: &H256,
        transaction: BackendTransaction<BlakeTwo256>,
        aux: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        self.commit_with(hash, root, transaction, aux, |scratch, previous, transaction| {
            let Some(scratch) = scratch else { return Err(StoreError::MalformedScratch) };
            scratch.apply(previous, transaction)
        })
    }

    /// Advances the temporary trie of an isolated SDK client in an integration test.
    #[cfg(feature = "testing")]
    pub fn commit_seeded(
        &self,
        hash: &H256,
        root: &H256,
        transaction: BackendTransaction<BlakeTwo256>,
        aux: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(), StoreError> {
        self.commit_with(hash, root, transaction, aux, |_, previous, transaction| {
            let start = self.start.lock();
            let Some(Start::Positioned { seeding, inventory: _ }) = start.as_ref() else {
                return Err(StoreError::MalformedScratch);
            };
            seeding.apply(previous, transaction)
        })
    }

    fn commit_with(
        &self,
        hash: &H256,
        root: &H256,
        transaction: BackendTransaction<BlakeTwo256>,
        aux: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        apply: impl FnOnce(
            Option<&scratch::Scratch>,
            &scratch::View,
            BackendTransaction<BlakeTwo256>,
        ) -> Result<scratch::View, StoreError>,
    ) -> Result<(), StoreError> {
        let Some(number) = self.blockchain.execution.read().number.checked_add(1) else {
            return Err(StoreError::BlockNumberOverflow);
        };
        let Some(point) =
            self.blockchain.store.finalized(Some(&sp_runtime::generic::BlockId::Number(number)))?
        else {
            return Err(StoreError::MissingHistory { block: number });
        };
        let header = point.header();
        if header.hash() != *hash {
            return Err(StoreError::from(sp_blockchain::Error::UnknownBlock(format!(
                "historical block {hash:?} is not finalized at #{number}"
            ))));
        }
        if *root != header.state_root {
            return Err(StoreError::from(sp_blockchain::Error::InvalidStateRoot));
        }
        let scratch = self.scratch.lock();
        let mut execution = self.blockchain.execution.write();
        if execution.number.checked_add(1) != Some(header.number)
            || execution.hash != header.parent_hash
        {
            return Err(StoreError::from(sp_blockchain::Error::UnknownBlock(String::from(
                "execution parent differs",
            ))));
        }
        execution.nodes = apply(scratch.as_ref(), &execution.nodes, transaction)?;
        settle(&mut execution, aux);
        execution.root = *root;
        execution.number = header.number;
        execution.hash = header.hash();
        Ok(())
    }
}

/// Applies the block's auxiliary rows.
fn settle(execution: &mut Execution, aux: Vec<(Vec<u8>, Option<Vec<u8>>)>) {
    for (key, value) in aux {
        match value {
            Some(value) => {
                let _ = execution.aux.insert(key, value);
            }
            None => {
                let _ = execution.aux.remove(&key);
            }
        }
    }
}

impl AuxStore for Backend {
    fn insert_aux<
        'rows,
        'keys: 'rows,
        'bytes: 'rows,
        I: IntoIterator<Item = &'rows (&'bytes [u8], &'bytes [u8])>,
        D: IntoIterator<Item = &'rows &'keys [u8]>,
    >(
        &self,
        _insert: I,
        _delete: D,
    ) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    // claim(accessor-prefix): the SDK's `AuxStore` declares `get_aux`
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        Ok(self.blockchain.execution.read().aux.get(key).cloned())
    }
}

/// Uninhabited: the execution importer commits directly, never through `Client::import_block`.
#[derive(Debug)]
pub enum Operation {}

impl backend::BlockImportOperation<Block> for Operation {
    type State = ParentTrie;
    fn state(&self) -> sp_blockchain::Result<Option<&ParentTrie>> {
        match *self {}
    }
    // claim(accessor-prefix): the SDK's `BlockImportOperation` declares `set_block_data`
    fn set_block_data(
        &mut self,
        _: Header,
        _: Option<Vec<OpaqueExtrinsic>>,
        _: Option<Vec<Vec<u8>>>,
        _: Option<Justifications>,
        _: NewBlockState,
    ) -> sp_blockchain::Result<()> {
        match *self {}
    }
    fn update_db_storage(
        &mut self,
        _: BackendTransaction<BlakeTwo256>,
    ) -> sp_blockchain::Result<()> {
        match *self {}
    }
    // claim(accessor-prefix): the SDK's `BlockImportOperation` declares `set_genesis_state`
    fn set_genesis_state(
        &mut self,
        _: Storage,
        _: bool,
        _: StateVersion,
    ) -> sp_blockchain::Result<H256> {
        match *self {}
    }
    fn reset_storage(&mut self, _: Storage, _: StateVersion) -> sp_blockchain::Result<H256> {
        match *self {}
    }
    fn update_storage(
        &mut self,
        _: StorageCollection,
        _: ChildStorageCollection,
    ) -> sp_blockchain::Result<()> {
        match *self {}
    }
    fn insert_aux<I: IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>>(
        &mut self,
        _: I,
    ) -> sp_blockchain::Result<()> {
        match *self {}
    }
    fn mark_finalized(&mut self, _: H256, _: Option<Justification>) -> sp_blockchain::Result<()> {
        match *self {}
    }
    fn mark_head(&mut self, _: H256) -> sp_blockchain::Result<()> {
        match *self {}
    }
    fn update_transaction_index(&mut self, _: Vec<IndexOperation>) -> sp_blockchain::Result<()> {
        match *self {}
    }
    // claim(accessor-prefix): the SDK's `BlockImportOperation` declares `set_create_gap`
    fn set_create_gap(&mut self, _: bool) {
        match *self {}
    }
}

impl backend::Backend<Block> for Backend {
    type BlockImportOperation = Operation;
    type Blockchain = Blockchain;
    type State = ParentTrie;
    type OffchainStorage = InMemOffchainStorage;
    fn begin_operation(&self) -> sp_blockchain::Result<Operation> {
        Err(unsupported())
    }
    fn begin_state_operation(
        &self,
        operation: &mut Operation,
        _: H256,
    ) -> sp_blockchain::Result<()> {
        match *operation {}
    }
    fn commit_operation(&self, transaction: Operation) -> sp_blockchain::Result<()> {
        match transaction {}
    }
    fn finalize_block(&self, _: H256, _: Option<Justification>) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn append_justification(&self, _: H256, _: Justification) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn blockchain(&self) -> &Blockchain {
        &self.blockchain
    }
    fn usage_info(&self) -> Option<UsageInfo> {
        None
    }
    fn offchain_storage(&self) -> Option<InMemOffchainStorage> {
        None
    }
    fn pin_block(&self, _: H256) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    fn unpin_block(&self, _: H256) {
        // reason: the SDK's unit-returning mutation can report refusal only through logging.
        log::error!("{}", unsupported());
    }
    fn have_state_at(&self, hash: H256, number: u32) -> bool {
        let execution = self.blockchain.execution.read();
        execution.hash == hash && execution.number == number
    }
    fn state_at(
        &self,
        hash: H256,
        trie_cache_context: TrieCacheContext,
    ) -> sp_blockchain::Result<ParentTrie> {
        let execution = self.blockchain.execution.read_arc();
        if execution.hash != hash {
            return Err(sp_blockchain::Error::UnknownBlock(format!("{hash}")));
        }
        let state = ParentTrie::new(Nodes(execution), self.active.lock().clone());
        Ok(match trie_cache_context {
            TrieCacheContext::Trusted => {
                state.executing(self.blockchain.store.timer(|metrics| &metrics.execution))
            }
            TrieCacheContext::Untrusted => state,
        })
    }
    fn revert(&self, _: u32, _: bool) -> sp_blockchain::Result<(u32, HashSet<H256>)> {
        Err(unsupported())
    }
    fn remove_leaf_block(&self, _: H256) -> sp_blockchain::Result<()> {
        Err(unsupported())
    }
    // claim(accessor-prefix): the SDK's `Backend` declares `get_import_lock`
    fn get_import_lock(&self) -> &RwLock<()> {
        &self.import
    }
    fn requires_full_sync(&self) -> bool {
        false
    }
}
impl LocalBackend<Block> for Backend {}

impl HeaderBackend<Block> for Blockchain {
    fn header(&self, hash: H256) -> sp_blockchain::Result<Option<Header>> {
        HeaderBackend::header(&*self.store, hash)
    }
    fn info(&self) -> Info<Block> {
        let execution = self.execution.read();
        Info {
            best_hash: execution.hash,
            best_number: execution.number,
            finalized_hash: execution.hash,
            finalized_number: execution.number,
            finalized_state: Some((execution.hash, execution.number)),
            genesis_hash: self.store.chain().genesis_hash(),
            number_leaves: 1,
            block_gap: None,
        }
    }
    fn status(&self, hash: H256) -> sp_blockchain::Result<BlockStatus> {
        let number = self.store.number(hash)?;
        let at = self.execution.read().number;
        match number {
            Some(number) if number <= at && self.store.hash(number)? == Some(hash) => {
                Ok(BlockStatus::InChain)
            }
            _ => Ok(BlockStatus::Unknown),
        }
    }
    fn number(&self, hash: H256) -> sp_blockchain::Result<Option<u32>> {
        self.store.number(hash)
    }
    fn hash(&self, number: u32) -> sp_blockchain::Result<Option<H256>> {
        self.store.hash(number)
    }
}
impl HeaderMetadata<Block> for Blockchain {
    type Error = sp_blockchain::Error;
    fn header_metadata(&self, hash: H256) -> sp_blockchain::Result<CachedHeaderMetadata<Block>> {
        self.store.header_metadata(hash)
    }
    fn insert_header_metadata(&self, hash: H256, header_metadata: CachedHeaderMetadata<Block>) {
        self.store.insert_header_metadata(hash, header_metadata);
    }
    fn remove_header_metadata(&self, _: H256) {
        // reason: the SDK's unit-returning mutation can report refusal only through logging.
        log::error!("{}", unsupported());
    }
}
impl sp_blockchain::Backend<Block> for Blockchain {
    fn body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<OpaqueExtrinsic>>> {
        sp_blockchain::Backend::body(&*self.store, hash)
    }
    fn justifications(&self, hash: H256) -> sp_blockchain::Result<Option<Justifications>> {
        sp_blockchain::Backend::justifications(&*self.store, hash)
    }
    fn last_finalized(&self) -> sp_blockchain::Result<H256> {
        Ok(self.execution.read().hash)
    }
    fn leaves(&self) -> sp_blockchain::Result<Vec<H256>> {
        Ok(vec![self.execution.read().hash])
    }
    fn children(&self, parent_hash: H256) -> sp_blockchain::Result<Vec<H256>> {
        sp_blockchain::Backend::children(&*self.store, parent_hash)?
            .into_iter()
            .filter_map(|parent_hash| match self.status(parent_hash) {
                Ok(BlockStatus::InChain) => Some(Ok(parent_hash)),
                Ok(BlockStatus::Unknown) => None,
                Err(error) => Some(Err(error)),
            })
            .collect()
    }
    fn indexed_transaction(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<u8>>> {
        sp_blockchain::Backend::indexed_transaction(&*self.store, hash)
    }
    fn block_indexed_body(&self, hash: H256) -> sp_blockchain::Result<Option<Vec<Vec<u8>>>> {
        sp_blockchain::Backend::block_indexed_body(&*self.store, hash)
    }
}

#[cfg(test)]
pub(crate) mod tests;
