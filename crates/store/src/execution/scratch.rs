use core::fmt;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hash_db::Prefix;
use parity_scale_codec::{Decode, DecodeAll as _, Encode as _};
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable, TableDefinition};
use shukuzo_core::block::Header;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::BackendTransaction;

use crate::error::VersionedArtifact;
use crate::execution::{CHECKPOINT_DATABASE, Execution, spill, trie};
use crate::store::{FileBackend, Roots};
use crate::{Store, StoreError};

const NODES: TableDefinition<'_, &[u8], (&[u8], i32)> = TableDefinition::new("nodes");
const WORKING: TableDefinition<'_, &[u8], (&[u8], i32)> = TableDefinition::new("working");
const REFERENCES: TableDefinition<'_, &[u8], (&[u8], i32)> = TableDefinition::new("references");
type NodeTable = redb::ReadOnlyTable<&'static [u8], (&'static [u8], i32)>;
type WriteNodes<'write> = redb::Table<'write, &'static [u8], (&'static [u8], i32)>;

struct NodeChange {
    key: Vec<u8>,
    bytes: Vec<u8>,
    change: i32,
}

// The page cache includes redb's write buffer. The balance is for the bounded seed and
// validation batches, one block's SDK transaction and the range merge.
pub(crate) const WORKER_BYTES: usize = 64 << 20;
const BATCH_BYTES: usize = 4 << 20;
const PAGE_CACHE_BYTES: usize = WORKER_BYTES / 4;
const NODE_CACHE_BYTES: u64 = 32 << 20;

type NodeCache =
    schnellru::LruMap<Vec<u8>, Vec<u8>, crate::cache::Bytes, crate::SeedableRandomState>;

/// The checked checkpoint and one committed working view, replaced together after each block.
/// Readers hold the execution's read guard, so the writer can share the cache across views.
pub(crate) struct View {
    nodes: NodeTable,
    working: NodeTable,
    db: Arc<redb::Database>,
    cache: Arc<Mutex<NodeCache>>,
}

impl View {
    fn new(
        db: &Arc<redb::Database>,
        read: &redb::ReadTransaction,
        hasher: crate::SeedableRandomState,
    ) -> Result<Self, StoreError> {
        let cache = Arc::new(Mutex::new(schnellru::LruMap::with_hasher(
            crate::cache::Bytes::new(NODE_CACHE_BYTES),
            hasher,
        )));
        Self::from_read(db, read, cache)
    }

    fn from_read(
        db: &Arc<redb::Database>,
        read: &redb::ReadTransaction,
        cache: Arc<Mutex<NodeCache>>,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            nodes: read.open_table(NODES)?,
            working: read.open_table(WORKING)?,
            db: Arc::clone(db),
            cache,
        })
    }

    fn advance(&self) -> Result<Self, StoreError> {
        Self::from_read(&self.db, &self.db.begin_read()?, Arc::clone(&self.cache))
    }

    pub(crate) fn node(
        &self,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if *hash == shukuzo_core::merkle::EMPTY_TRIE_ROOT {
            return Ok(Some(vec![0]));
        }
        let key = sp_trie::prefixed_key::<BlakeTwo256>(hash, *prefix);
        if let Some(bytes) = self.cache.lock().get(&key) {
            return Ok(Some(bytes.clone()));
        }
        let stored = self.read(&key)?;
        if let Some(bytes) = &stored {
            let _ = self.cache.lock().insert(key, bytes.clone());
        }
        Ok(stored)
    }

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let row = match self.working.get(key)? {
            Some(row) => Some(row),
            None => self.nodes.get(key)?,
        };
        let Some(row) = row else { return Ok(None) };
        let (bytes, count) = row.value();
        if count <= 0_i32 {
            return Ok(None);
        }
        Ok(Some(Vec::from(bytes)))
    }

    fn uncached(&self, hash: &H256, prefix: &Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        if *hash == shukuzo_core::merkle::EMPTY_TRIE_ROOT {
            return Ok(Some(vec![0]));
        }
        self.read(&sp_trie::prefixed_key::<BlakeTwo256>(hash, *prefix))
    }

    pub(crate) fn inventory(&self, root: &H256) -> Result<trie::Inventory, StoreError> {
        trie::read(
            |hash, prefix| self.uncached(hash, &prefix),
            |db| trie::inventory_with(db, root, |_, _, _, _| Ok(())),
        )
    }
}

const AUX: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("aux");
const VERSION: u32 = 1;
const METADATA: TableDefinition<'_, (), &[u8]> = TableDefinition::new("metadata");

/// Owns the durable checkpoint and the execution's disposable working tables.
pub(crate) struct Scratch {
    writes: crate::metrics::Writes,
    db: Arc<redb::Database>,
    directory: PathBuf,
    start: Header,
    #[expect(
        clippy::disallowed_types,
        reason = "recorded commits add to the count that tests read"
    )]
    commits: core::sync::atomic::AtomicUsize,
}

/// A checkpoint checked without a writable handle to its database.
pub struct Stored {
    writes: crate::metrics::Writes,
    inventory: trie::Inventory,
    store: Arc<Store>,
    directory: PathBuf,
    start: Header,
    at: (u32, H256, H256),
    header: Option<Header>,
    auxiliary: BTreeMap<Vec<u8>, Vec<u8>>,
    metadata: (Option<Vec<u8>>, Option<Vec<u8>>),
}

/// What restoring a checkpoint left.
#[derive(Debug)]
pub enum Restored {
    /// The execution backend at the saved end.
    Backend(Arc<crate::execution::Backend>),
    /// The saved end is below the store's history start; the checkpoint is retired.
    Obsolete,
    /// The checkpoint's database failed its check; the checkpoint is discarded.
    Discarded(super::Discarded),
}

impl Restored {
    /// The restored backend, if the checkpoint restored.
    pub fn backend(self) -> Option<Arc<crate::execution::Backend>> {
        match self {
            Self::Backend(backend) => Some(backend),
            Self::Obsolete | Self::Discarded(_) => None,
        }
    }
}

impl fmt::Debug for Stored {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stored")
            .field("at", &self.at)
            .field("directory", &self.directory)
            .finish_non_exhaustive()
    }
}

impl Stored {
    /// The saved end block.
    pub fn number(&self) -> u32 {
        self.at.0
    }
    /// The saved end's canonical finalized header, unless the end is below the history start.
    pub fn header(&self) -> Option<&Header> {
        self.header.as_ref()
    }
    /// The scratch's directory.
    pub fn directory(&self) -> &Path {
        &self.directory
    }
    /// The encoded BABE configuration and initial `EpochChanges` saved with the scratch.
    pub fn metadata(&self) -> &(Option<Vec<u8>>, Option<Vec<u8>>) {
        &self.metadata
    }

    /// Reopens the scratch as an execution backend at its saved end; retires it when the end is
    /// below the store's history start, and discards it when its database fails its check.
    ///
    /// # Errors
    ///
    /// Returns the failure to read the spill directory or to remove a directory.
    pub fn restore(self) -> Result<Restored, StoreError> {
        let directory = self.directory.clone();
        let store = Arc::clone(&self.store);
        let lease = {
            let files = store.core().files.read();
            if self.number() < store.window().start {
                drop(files);
                self.retire()?;
                return Ok(Restored::Obsolete);
            }
            store.core().lease(self.number())
        };
        let spill = directory.join("spill");
        let clear_spill = super::real_directory(&spill)?;
        let (scratch, execution, inventory) = match self.state() {
            Ok(state) => state,
            Err(cause) => {
                drop(lease);
                remove_directory(store.core().writes.sync, &directory)?;
                let path = directory;
                return Ok(Restored::Discarded(super::Discarded { path, cause: Box::new(cause) }));
            }
        };
        if clear_spill {
            fs::remove_dir_all(&spill).map_err(StoreError::Remove)?;
        }
        if execution.number < store.window().start {
            drop((scratch, execution, lease));
            remove_directory(store.core().writes.sync, &directory)?;
            return Ok(Restored::Obsolete);
        }
        Ok(Restored::Backend(Arc::new(crate::execution::Backend {
            scratch: Mutex::new(Some(scratch)),
            start: Mutex::new(Some(crate::execution::Start::Restored(inventory))),
            blockchain: crate::execution::Blockchain {
                execution: Arc::new(parking_lot::RwLock::new(execution)),
                store,
            },
            import: parking_lot::RwLock::new(()),
            lease: Mutex::new(lease),
            active: Mutex::new(None),
        })))
    }

    /// Only checked, obsolete or joined work is retired, after all client owners have dropped.
    pub fn retire(self) -> Result<(), StoreError> {
        let (directory, sync) = (self.directory.clone(), self.writes.sync);
        drop(self);
        remove_directory(sync, &directory)
    }

    fn state(self) -> Result<(Scratch, Execution, trie::Inventory), StoreError> {
        let path = self.directory.join(CHECKPOINT_DATABASE);
        let mut db = open(&self.writes, &path, &path, &Opening::Existing)?;
        if !db.check_integrity()? {
            return Err(StoreError::MalformedScratch);
        }
        reset_working(&db, &self.writes)?;
        let db = Arc::new(db);
        let nodes = View::new(&db, &db.begin_read()?, *self.store.hasher())?;
        let (number, hash, root) = self.at;
        let execution = Execution {
            nodes,
            root,
            number,
            hash,
            aux: self.auxiliary,
            errors: Arc::default(),
            metadata: self.metadata,
            _store: Arc::clone(&self.store),
        };
        Ok((
            Scratch {
                writes: self.writes,
                db,
                directory: self.directory,
                start: self.start,
                #[expect(
                    clippy::disallowed_types,
                    reason = "the counter that the `commits` field declares"
                )]
                commits: core::sync::atomic::AtomicUsize::default(),
            },
            execution,
            self.inventory,
        ))
    }
}

impl sc_client_api::backend::AuxStore for Stored {
    fn insert_aux<
        'aux,
        'deleted: 'aux,
        'inserted: 'aux,
        I: IntoIterator<Item = &'aux (&'inserted [u8], &'inserted [u8])>,
        D: IntoIterator<Item = &'aux &'deleted [u8]>,
    >(
        &self,
        _: I,
        _: D,
    ) -> sp_blockchain::Result<()> {
        Err(crate::execution::unsupported())
    }
    // claim(accessor-prefix): `get_aux` is the name `AuxStore` declares for this method.
    fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
        Ok(self.auxiliary.get(key).cloned())
    }
}

/// Whether opening a scratch's database may create its file.
enum Opening {
    /// The file is created when missing.
    Create,
    /// The file exists and holds a database.
    Existing,
}

fn open(
    writes: &crate::metrics::Writes,
    file_path: &Path,
    sync_path: &Path,
    opening: &Opening,
) -> Result<redb::Database, StoreError> {
    let file = match opening {
        Opening::Create => fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(file_path)
            .map_err(StoreError::Open)?,
        Opening::Existing => {
            let Some((file, metadata)) =
                crate::store::regular(file_path, rustix::fs::OFlags::RDWR)?
            else {
                return Err(super::wrong_type(file_path, "a regular file"));
            };
            if metadata.len() == 0 {
                return Err(StoreError::DatabaseEmpty);
            }
            file
        }
    };
    let mut builder = redb::Database::builder();
    let _ = builder.set_cache_size(PAGE_CACHE_BYTES);
    Ok(builder.create_with_backend(FileBackend {
        file,
        path: PathBuf::from(sync_path),
        writes: writes.clone(),
    })?)
}

/// Rename first: a kill during recursive deletion leaves only an explicitly retired directory.
pub(crate) fn remove_directory(
    sync: crate::sync::Synchronize,
    directory: &Path,
) -> Result<(), StoreError> {
    let root = directory
        .parent()
        .expect("the scratch directory is a child of the store directory, built by the store");
    let file_name = directory
        .file_name()
        .expect("the scratch directory is a child of the store directory, built by the store");
    let mut name = std::ffi::OsString::from("retired-");
    name.push(file_name);
    let retired = root.join(name);
    fs::rename(directory, &retired).map_err(StoreError::Rename)?;
    crate::sync::directory(sync, root);
    fs::remove_dir_all(retired).map_err(StoreError::Remove)?;
    Ok(())
}

/// A new scratch under a `seed-` name. Its streamed trie becomes reusable after the seed's
/// auxiliary rows and metadata commit and the directory is renamed.
pub(crate) struct Seeding {
    hasher: crate::SeedableRandomState,
    writes: crate::metrics::Writes,
    db: Arc<redb::Database>,
    directory: PathBuf,
    temporary: tempfile::TempDir,
    start: Header,
}

impl Seeding {
    pub(crate) fn new(
        store: &Arc<Store>,
        start: Header,
        _cache: usize,
    ) -> Result<Self, StoreError> {
        let root = store.core().directory.join(super::DIRECTORY);
        if !super::real_directory(&root)? {
            fs::create_dir_all(&root).map_err(StoreError::Create)?;
        }
        let directory = root.join(hex::encode(start.hash()));
        let temporary = tempfile::Builder::new()
            .prefix("seed-")
            .tempdir_in(&root)
            .map_err(StoreError::Create)?;
        let path = directory.join(CHECKPOINT_DATABASE);
        let writes = store.core().writes.database("execution");
        let db =
            open(&writes, &temporary.path().join(CHECKPOINT_DATABASE), &path, &Opening::Create)?;
        let write = db.begin_write()?;
        drop(write.open_table(NODES)?);
        drop(write.open_table(WORKING)?);
        crate::sync::commit_unflushed(write, &writes)?;
        Ok(Self { hasher: *store.hasher(), writes, db: Arc::new(db), directory, temporary, start })
    }

    pub(crate) fn builder(&self) -> Batch<'_> {
        Batch::new(&self.db, &self.writes, NODES)
    }

    pub(crate) fn view(&self) -> Result<View, StoreError> {
        View::new(&self.db, &self.db.begin_read()?, self.hasher)
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn apply(
        &self,
        previous: &View,
        transaction: BackendTransaction<BlakeTwo256>,
    ) -> Result<View, StoreError> {
        apply_transaction(&self.db, &self.writes, previous, transaction)
    }

    pub(crate) fn inventory(&self, root: &H256) -> Result<trie::Inventory, StoreError> {
        self.view()?.inventory(root)
    }

    /// Flushes the walked nodes with `execution`'s auxiliary rows and metadata, then exposes the
    /// accepted name.
    pub(crate) fn accept(self, execution: &Execution) -> Result<Scratch, StoreError> {
        let Self { hasher: _, writes, db, directory, temporary, start } = self;
        if execution.hash != start.hash() || directory.exists() {
            return Err(StoreError::MalformedScratch);
        }
        let write = db.begin_write()?;
        {
            let mut aux = write.open_table(AUX)?;
            for (key, value) in &execution.aux {
                let _ = aux.insert(key.as_slice(), value.as_slice())?;
            }
            let bytes = recorded_bytes(&start, execution);
            let _ = write.open_table(METADATA)?.insert((), bytes.as_slice())?;
        }
        crate::sync::commit(write, &writes)?;
        let root = directory
            .parent()
            .expect("the scratch directory is a child of the store directory, built by the store");
        // The accepted name is exposed only after the seed's flushed commit.
        fs::rename(temporary.path(), &directory).map_err(StoreError::Rename)?;
        crate::sync::directory(writes.sync, root);
        Ok(Scratch {
            writes,
            db,
            directory,
            start,
            #[expect(
                clippy::disallowed_types,
                reason = "the counter that the `commits` field declares"
            )]
            commits: core::sync::atomic::AtomicUsize::new(1),
        })
    }
}

/// The metadata row: the scratch's start, then its end and the execution's metadata.
#[derive(Decode)]
struct Recorded {
    start: Header,
    number: u32,
    hash: H256,
    root: H256,
    metadata: (Option<Vec<u8>>, Option<Vec<u8>>),
}

/// The encoding of a [`Recorded`] row for `start` and `execution`.
fn recorded_bytes(start: &Header, execution: &Execution) -> Vec<u8> {
    let mut bytes = (VERSION, start).encode();
    execution.number.encode_to(&mut bytes);
    execution.hash.encode_to(&mut bytes);
    execution.root.encode_to(&mut bytes);
    execution.metadata.encode_to(&mut bytes);
    bytes
}

/// Writes one bounded batch of trie positions or reference counts between redb commits.
pub(crate) struct Batch<'db> {
    db: &'db redb::Database,
    writes: &'db crate::metrics::Writes,
    definition: TableDefinition<'static, &'static [u8], (&'static [u8], i32)>,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
    bytes: usize,
}

impl<'db> Batch<'db> {
    fn new(
        db: &'db redb::Database,
        writes: &'db crate::metrics::Writes,
        definition: TableDefinition<'static, &'static [u8], (&'static [u8], i32)>,
    ) -> Self {
        Self { db, writes, definition, rows: Vec::new(), bytes: 0 }
    }

    pub(crate) fn push(&mut self, key: Vec<u8>, value: &[u8]) -> Result<(), StoreError> {
        let bytes = key
            .capacity()
            .saturating_add(value.len())
            .saturating_add(2 * size_of::<(Vec<u8>, Vec<u8>)>());
        if self.bytes.saturating_add(bytes) > BATCH_BYTES {
            self.flush()?;
        }
        if bytes > BATCH_BYTES {
            let write = self.db.begin_write()?;
            insert(&mut write.open_table(self.definition)?, &key, value)?;
            return crate::sync::commit_unflushed(write, self.writes);
        }
        self.rows.push((key, Vec::from(value)));
        self.bytes += bytes;
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> Result<(), StoreError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        self.rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let write = self.db.begin_write()?;
        {
            let mut table = write.open_table(self.definition)?;
            for (key, value) in &self.rows {
                insert(&mut table, key, value)?;
            }
        }
        crate::sync::commit_unflushed(write, self.writes)?;
        self.rows.clear();
        self.bytes = 0;
        Ok(())
    }
}

fn insert(
    table: &mut redb::Table<'_, &'static [u8], (&'static [u8], i32)>,
    key: &[u8],
    bytes: &[u8],
) -> Result<(), StoreError> {
    let count = match table.get(key)? {
        Some(row) => row.value().1,
        None => 0_i32,
    };
    let Some(next) = count.checked_add(1) else { return Err(StoreError::CountOverflow) };
    let _ = table.insert(key, (bytes, next))?;
    Ok(())
}

fn reset_working(db: &redb::Database, writes: &crate::metrics::Writes) -> Result<(), StoreError> {
    let write = db.begin_write()?;
    let _ = write.delete_table(WORKING)?;
    drop(write.open_table(WORKING)?);
    let _ = write.delete_table(REFERENCES)?;
    let _ = write.delete_table(spill::POSITIONS)?;
    crate::sync::commit_unflushed(write, writes)
}

fn apply_transaction(
    db: &Arc<redb::Database>,
    writes: &crate::metrics::Writes,
    previous: &View,
    mut transaction: BackendTransaction<BlakeTwo256>,
) -> Result<View, StoreError> {
    let write = db.begin_write()?;
    let mut cache = previous.cache.lock();
    {
        let mut working = write.open_table(WORKING)?;
        let mut batch = Vec::new();
        let limit = BATCH_BYTES / (2 * size_of::<NodeChange>());
        #[expect(
            clippy::iter_over_hash_type,
            reason = "the SDK transaction holds one independent change per physical key and each batch writes in key order"
        )]
        for (key, (bytes, change)) in transaction.drain() {
            batch.push(NodeChange { key, bytes, change });
            if batch.len() == limit {
                apply_batch(previous, &mut working, &mut cache, &mut batch)?;
                batch.clear();
            }
        }
        apply_batch(previous, &mut working, &mut cache, &mut batch)?;
    }
    crate::sync::commit_unflushed(write, writes)?;
    previous.advance()
}

fn apply_batch(
    previous: &View,
    working: &mut WriteNodes<'_>,
    cache: &mut NodeCache,
    batch: &mut [NodeChange],
) -> Result<(), StoreError> {
    // Adjacent keys can share a leaf write before redb evicts the page.
    batch.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    for NodeChange { key, bytes, change } in batch {
        if *change == 0_i32 {
            continue;
        }
        let saved = previous.nodes.get(key.as_slice())?;
        let prior = previous.working.get(key.as_slice())?;
        let (saved_bytes, saved_count) = match &saved {
            Some(row) => row.value(),
            None => (&[][..], 0_i32),
        };
        let (old_bytes, old_count) = match &prior {
            Some(row) => row.value(),
            None => (saved_bytes, saved_count),
        };
        let Some(count) = old_count.checked_add(*change) else {
            return Err(StoreError::CountOverflow);
        };
        if count <= 0_i32 && old_count > 0_i32 {
            let _ = cache.remove(key);
        }
        let value = if count <= 0_i32 {
            &[][..]
        } else if old_count > 0_i32 {
            old_bytes
        } else {
            bytes.as_slice()
        };
        if count == saved_count && value == saved_bytes {
            let _ = working.remove(key.as_slice())?;
        } else {
            let _ = working.insert(key.as_slice(), (value, count))?;
        }
    }
    Ok(())
}

impl Scratch {
    pub(crate) fn retire(self) -> Result<(), StoreError> {
        let (directory, sync) = (self.directory.clone(), self.writes.sync);
        drop(self);
        remove_directory(sync, &directory)
    }

    pub(crate) fn starting(&self) -> u32 {
        self.start.number
    }

    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    /// Applies a root-checked SDK transaction without moving the durable checkpoint.
    pub(crate) fn apply(
        &self,
        previous: &View,
        transaction: BackendTransaction<BlakeTwo256>,
    ) -> Result<View, StoreError> {
        apply_transaction(&self.db, &self.writes, previous, transaction)
    }

    pub(crate) fn spill(
        &self,
        store: &Arc<Store>,
        spill: &Arc<spill::Spill>,
        records: &[(crate::file::Kind, crate::file::Record)],
    ) -> Result<spill::SpillKeys, StoreError> {
        let write = self.db.begin_write()?;
        {
            let mut table = write.open_table(spill::POSITIONS)?;
            let chain = store.chain().genesis_hash();
            for (kind, record) in records {
                if let crate::file::Kind::Storage(crate::file::Storage::Changes(entry)) = kind {
                    let pin = crate::pin::spilled(store.core(), spill, &chain, kind, record);
                    spill::index(&mut table, &pin, entry)?;
                }
            }
        }
        crate::sync::commit_unflushed(write, &self.writes)?;
        let table = self.db.begin_read()?.open_table(spill::POSITIONS)?;
        Ok(spill::SpillKeys::new(table, Arc::clone(&self.db), Arc::clone(store)))
    }

    pub(crate) fn clear_spill(&self) -> Result<(), StoreError> {
        let write = self.db.begin_write()?;
        if !write.delete_table(spill::POSITIONS)? {
            return Ok(());
        }
        crate::sync::commit_unflushed(write, &self.writes)
    }

    pub(crate) fn record(&self, execution: &Execution) -> Result<View, StoreError> {
        let write = self.db.begin_write()?;
        {
            let mut nodes = write.open_table(NODES)?;
            for row in execution.nodes.working.iter()? {
                let (key, row) = row?;
                let (bytes, count) = row.value();
                if count > 0_i32 {
                    let _ = nodes.insert(key.value(), (bytes, count))?;
                } else {
                    let _ = nodes.remove(key.value())?;
                }
            }
            let mut working = write.open_table(WORKING)?;
            // Negative counts still affect this execution. The checkpoint only holds live nodes.
            working.retain(|_, (_, count)| count < 0_i32)?;
            let mut aux = write.open_table(AUX)?;
            aux.retain(|_, _| false)?;
            for (key, value) in &execution.aux {
                let _ = aux.insert(key.as_slice(), value.as_slice())?;
            }
            let bytes = recorded_bytes(&self.start, execution);
            let _ = write.open_table(METADATA)?.insert((), bytes.as_slice())?;
        }
        let _ = write.delete_table(spill::POSITIONS)?;
        crate::sync::commit(write, &self.writes)?;
        // reason: the count is a statistic; no other memory is published through it.
        let _ = self.commits.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        execution.nodes.advance()
    }

    /// The end of the accepted checkpoint after its persisted format is admitted.
    pub(crate) fn admit(directory: &Path, roots: Roots) -> Result<u32, StoreError> {
        let _ = super::real_directory(&directory.join("spill"))?;
        let path = directory.join(CHECKPOINT_DATABASE);
        read_checkpoint(&path, roots)
            .and_then(|read| recorded(&read))
            .map(|recorded| recorded.number)
            .map_err(|cause| super::entry_error(&path, cause))
    }

    pub(crate) fn inspect(
        store: Arc<Store>,
        directory: &Path,
        _cache: usize,
    ) -> Result<Stored, StoreError> {
        let _ = super::real_directory(&directory.join("spill"))?;
        let read = read_checkpoint(&directory.join(CHECKPOINT_DATABASE), Roots::Opening)?;
        let Recorded { start, number, hash, root, metadata } = recorded(&read)?;
        let header = finalized_end(&store, &start, number, &hash, &root)?;
        let mut auxiliary = BTreeMap::new();
        let aux_table = read.open_table(AUX)?;
        let entries = aux_table.iter()?;
        for entry in entries {
            let (key, value) = entry?;
            let _ = auxiliary.insert(Vec::from(key.value()), Vec::from(value.value()));
        }
        let writes = store.core().writes.database("execution");
        let inventory = checked_inventory(&writes, &read, &root)?;
        Ok(Stored {
            writes,
            inventory,
            store,
            directory: PathBuf::from(directory),
            start,
            at: (number, hash, root),
            header,
            auxiliary,
            metadata,
        })
    }
}

fn read_checkpoint(path: &Path, roots: Roots) -> Result<redb::ReadTransaction, StoreError> {
    let Some(metadata) = super::regular_metadata(path)? else {
        return Err(StoreError::Open(std::io::Error::from(std::io::ErrorKind::NotFound)));
    };
    if metadata.len() == 0 {
        return Err(StoreError::DatabaseEmpty);
    }
    let (db, _) = redb::Builder::new()
        .set_cache_size(PAGE_CACHE_BYTES)
        .open_read_only_with_recovery(path, roots == Roots::Verified)?;
    Ok(db.begin_read()?)
}

fn recorded(read: &redb::ReadTransaction) -> Result<Recorded, StoreError> {
    let table = read.open_table(METADATA)?;
    let Some(row) = table.get(())? else { return Err(StoreError::MalformedScratch) };
    let mut bytes = row.value();
    let found = u32::decode(&mut bytes)?;
    if found != VERSION {
        return Err(StoreError::UnsupportedArtifactVersion {
            artifact: VersionedArtifact::ExecutionCheckpoint,
            found: Some(found),
            expected: VERSION,
        });
    }
    let Ok(recorded) = Recorded::decode_all(&mut bytes) else {
        return Err(StoreError::MalformedScratch);
    };
    if recorded.number < recorded.start.number {
        return Err(StoreError::MalformedScratch);
    }
    let _ = read.open_table(NODES)?;
    crate::finality::check_checkpoint_consensus_versions(read)?;
    Ok(recorded)
}

/// The canonical finalized header at the recorded end, `None` when the end is below the history
/// start; the start and the end must each match the canonical finalized chain.
fn finalized_end(
    store: &Arc<Store>,
    start: &Header,
    number: u32,
    hash: &H256,
    root: &H256,
) -> Result<Option<Header>, StoreError> {
    let floor = store.window().start;
    let mut header = None;
    for (at, expected, state) in
        [(start.number, start.hash(), start.state_root), (number, *hash, *root)]
    {
        if at < floor {
            continue;
        }
        let boundary = store.finalized(Some(&sp_runtime::generic::BlockId::Number(at)))?;
        let Some(point) = boundary else { return Err(StoreError::MalformedScratch) };
        if point.header().hash() != expected || point.header().state_root != state {
            return Err(StoreError::MalformedScratch);
        }
        if at == number {
            header = Some(point.header().clone());
        }
    }
    Ok(header)
}

/// The inventory of the trie at `root`, read from the saved nodes, whose reference counts must
/// match the references the walk finds and which must all be reached.
fn checked_inventory(
    writes: &crate::metrics::Writes,
    read: &redb::ReadTransaction,
    root: &H256,
) -> Result<trie::Inventory, StoreError> {
    let nodes = read.open_table(NODES)?;
    // reason: tallying references remains disk-bounded without writing to a checkpoint before admission.
    let db = redb::Builder::new()
        .set_cache_size(PAGE_CACHE_BYTES)
        .create_file(tempfile::tempfile().map_err(StoreError::Create)?)?;
    let mut tally = Batch::new(&db, writes, REFERENCES);
    let inventory = trie::read(
        |hash, prefix| {
            if *hash == shukuzo_core::merkle::EMPTY_TRIE_ROOT {
                return Ok(Some(vec![0]));
            }
            let key = sp_trie::prefixed_key::<BlakeTwo256>(hash, prefix);
            let Some(node) = nodes.get(key.as_slice())? else { return Ok(None) };
            let (bytes, count) = node.value();
            if count <= 0_i32 {
                return Err(StoreError::MalformedScratch);
            }
            Ok(Some(Vec::from(bytes)))
        },
        |source| {
            trie::inventory_with(source, root, |space, hash, (prefix, nibble), _| {
                let mut path = Vec::from(space);
                path.extend_from_slice(prefix);
                tally.push(sp_trie::prefixed_key::<BlakeTwo256>(&hash, (&path, nibble)), &[])
            })
        },
    )?;
    tally.flush()?;
    let counts = db.begin_read()?;
    let table = match counts.open_table(REFERENCES) {
        Ok(table) => Some(table),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(error) => return Err(StoreError::from(error)),
    };
    let mut found = table.as_ref().map(ReadableTable::iter).transpose()?;
    for row in nodes.iter()? {
        let (key, saved) = row?;
        let Some(next) = found.as_mut().and_then(Iterator::next) else {
            return Err(StoreError::MalformedScratch);
        };
        let (position, counted) = next?;
        if key.value() != position.value() || saved.value().1 != counted.value().1 {
            return Err(StoreError::MalformedScratch);
        }
    }
    if found.as_mut().and_then(Iterator::next).transpose()?.is_some() {
        return Err(StoreError::MalformedScratch);
    }
    Ok(inventory)
}

#[cfg(test)]
mod tests;
