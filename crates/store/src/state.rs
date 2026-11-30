pub(crate) mod backend;
pub(crate) mod diff;
pub(crate) mod flat;
pub(crate) mod index;
pub(crate) mod journal;
pub(crate) mod kept;
pub(crate) mod versions;

use core::cmp::Ordering;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use hash_db::{EMPTY_PREFIX, HashDB as _, Prefix};
use redb::TableDefinition;
use shukuzo_core::error::report;
use shukuzo_core::merkle;
use shukuzo_core::merkle::{
    Element, Entry, Key, MerkleValues, RawRow, StorageBytes, closest_descendant,
};
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{DefaultError, StorageKey, StorageValue, TrieBackend, TrieBackendBuilder};
use sp_storage::{ChildInfo, StateVersion};
use substrate_prometheus_endpoint::Histogram;
use substrate_prometheus_endpoint::prometheus::HistogramTimer;
use trie_db::DBValue;

use crate::chain::Chain;
use crate::changes::Changes;
use crate::code::Selection;
use crate::nodes::SharedCache;
use crate::nodes::delta::Delta;
use crate::nodes::stored::StoredRow;
use crate::state::diff::TransitionKeys;
use crate::store::{Core, Reconstructed, inverted, named, open_leaf};
use crate::unfinalized::{Materialized, MerkleDelta};
use crate::{StoreError, block, code, runtime};

/// The length of the digest of a spilled journal's bytes.
const DIGEST_LENGTH: usize = 32;

/// The redb tuple codec and type stamp of stored Merkle bytes.
#[derive(Debug)]
pub(crate) struct MerkleBytes;

impl redb::Value for MerkleBytes {
    type SelfType<'bytes>
        = StorageBytes<&'bytes [u8]>
    where
        Self: 'bytes;
    type AsBytes<'datum>
        = Vec<u8>
    where
        Self: 'datum;

    fn fixed_width() -> Option<usize> {
        <(bool, &'static [u8]) as redb::Value>::fixed_width()
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> StorageBytes<&'bytes [u8]>
    where
        Self: 'bytes,
    {
        let (hashed, bytes) = <(bool, &'static [u8]) as redb::Value>::from_bytes(data);
        StorageBytes { hashed, bytes }
    }

    fn as_bytes<'value, 'bytes: 'value>(value: &'value StorageBytes<&'bytes [u8]>) -> Vec<u8>
    where
        Self: 'bytes,
    {
        <(bool, &'static [u8]) as redb::Value>::as_bytes(&(value.hashed, value.bytes))
    }

    fn type_name() -> redb::TypeName {
        <(bool, &'static [u8]) as redb::Value>::type_name()
    }
}
/// The flat rows of the main trie by key.
pub(crate) const STATE: TableDefinition<'_, &'static [u8], flat::Row<'static>> =
    TableDefinition::new("state");
/// The flat rows of child tries by prefixed child storage key and key.
pub(crate) const CHILDREN: TableDefinition<'_, (&'static [u8], &'static [u8]), flat::Row<'static>> =
    TableDefinition::new("children");

/// A finalized block's captured facts: the store with the publication they were captured from and
/// the hold of whose read the state serves, the block, its header's state root and its held merkle
/// values. A bootstrap supplies the code identity it verified before committing its transaction.
pub(crate) struct FinalizedView {
    pub core: Arc<Core>,
    pub published: Arc<crate::store::Committed>,
    pub hold: Option<crate::store::Hold>,
    pub at: Option<block::Key>,
    pub root: H256,
    pub merkle: Option<MerkleValues>,
    #[expect(
        clippy::option_option,
        reason = "the outer option says whether the bootstrap resolved the identity, which the chain may hold as deleted; it seeds the `OnceLock<Option<H256>>` of the state"
    )]
    pub code: Option<Option<H256>>,
}
/// An owned row of a trie, with its value.
pub(crate) type StoragePair = Result<(StorageKey, StorageBytes<StorageValue>), StoreError>;
/// A held block's storage row in the store's index: its changes and its key's extent in their
/// encoding, 16 bytes, so ordering compares the key's bytes in place without decoding the row.
/// Rows order by key, then block number, then the changes' allocation, which the block's handle
/// keeps for as long as it lives.
struct IndexedVersion {
    changes: Arc<Changes>,
    start: u32,
    length: u32,
}

const _: () = assert!(size_of::<IndexedVersion>() == 16);

impl IndexedVersion {
    fn new(changes: &Arc<Changes>, index: u32) -> Self {
        let (start, length) = changes.storage_extent(index);
        Self { changes: Arc::clone(changes), start, length }
    }

    /// The row's item in its changes.
    fn item(&self) -> u32 {
        self.changes.item_of(self.start)
    }

    /// The row's changes and item, as readers return them.
    fn found(&self) -> (Arc<Changes>, u32) {
        (Arc::clone(&self.changes), self.item())
    }
}

/// The position of the storage row `index` of `changes`, which bounds a removal without taking
/// the changes.
fn position_of(changes: &Arc<Changes>, index: u32) -> Position<'_> {
    Position {
        key: crate::generation::key(changes, index),
        at: (changes.number(), Arc::as_ptr(changes).addr()),
    }
}

/// Anything ordered as a row: a stored row, or a bound a lookup borrows.
trait Ordered {
    fn position(&self) -> (crate::generation::KeyRef<'_>, (u32, usize));
}

impl Ordered for IndexedVersion {
    fn position(&self) -> (crate::generation::KeyRef<'_>, (u32, usize)) {
        let changes = &*self.changes;
        (
            crate::generation::KeyRef::Storage {
                child: changes.namespace_at(self.start),
                key: changes.span(self.start, self.length),
            },
            (changes.number(), Arc::as_ptr(&self.changes).addr()),
        )
    }
}

/// A lookup bound: a key at a block number and slot.
struct Position<'key> {
    key: crate::generation::KeyRef<'key>,
    at: (u32, usize),
}

impl Ordered for Position<'_> {
    fn position(&self) -> (crate::generation::KeyRef<'_>, (u32, usize)) {
        (self.key, self.at)
    }
}

// claim(banned-trait-impl): the ordered set finds a row by a borrowed bound only through `Borrow`
impl<'ordered> core::borrow::Borrow<dyn Ordered + 'ordered> for IndexedVersion {
    fn borrow(&self) -> &(dyn Ordered + 'ordered) {
        self
    }
}

impl PartialEq for dyn Ordered + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.position() == other.position()
    }
}
impl Eq for dyn Ordered + '_ {}
impl PartialOrd for dyn Ordered + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for dyn Ordered + '_ {
    fn cmp(&self, other: &Self) -> Ordering {
        self.position().cmp(&other.position())
    }
}

impl PartialEq for IndexedVersion {
    fn eq(&self, other: &Self) -> bool {
        self.position() == other.position()
    }
}
impl Eq for IndexedVersion {}
impl PartialOrd for IndexedVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for IndexedVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        self.position().cmp(&other.position())
    }
}

/// The rows of `key` within `bounds` of block number and slot.
#[expect(
    clippy::disallowed_methods,
    reason = "callers bound one key's rows by block numbers that start at or below where they end"
)]
fn rows_of<'rows, 'bounds>(
    rows: &'rows BTreeSet<IndexedVersion>,
    start: Bound<&'bounds Position<'bounds>>,
    end: Bound<&'bounds Position<'bounds>>,
) -> std::collections::btree_set::Range<'rows, IndexedVersion> {
    rows.range::<dyn Ordered + 'bounds, _>((ordered(start), ordered(end)))
}

/// A lookup bound as the ordered set compares it.
fn ordered<'bound>(
    bound: Bound<&'bound Position<'bound>>,
) -> Bound<&'bound (dyn Ordered + 'bound)> {
    bound.map(|position| -> &(dyn Ordered + 'bound) { position })
}

/// A slot as a position in the slot list.
fn widen(slot: u32) -> usize {
    usize::try_from(slot).expect("a slot fits in a pointer width")
}

/// A length in memory as a length in a file.
fn wide(length: usize) -> u64 {
    u64::try_from(length).expect("a length fits in 64 bits")
}

/// A journal node's index entry: the journal's slot, the node record's offset in it and its SDK
/// prefixed key's hash, which a resize or a miss reads instead of the journal.
#[derive(Debug, Clone, Copy)]
struct NodeEntry {
    slot: u32,
    offset: u32,
    hash: u64,
}

/// Where a held block's journal lies: in memory, or in a scratch file once the journals in memory
/// exceeded the store's share of trie nodes in memory. A journal in memory is a cache of the
/// scratch file it would spill to. A block keeps it in an `ArcSwap`, which a reader loads for one
/// read, so a journal that spills during the read frees its buffer when the read ends.
pub(crate) enum BlockJournal {
    Memory(crate::changes::Journal),
    File(Box<JournalFile>),
}

/// A journal written to a scratch file under `pending` and closed after the write. The journal
/// owns the file's name, which goes with the journal's last owner, so no read outlives it, and a
/// read opens the file for that read alone: held blocks keep no descriptor, however many spill,
/// and the page cache keeps the bytes a reopen reads. It is no trust input: its digest and length
/// are kept here and checked on every full read, a node read checks the node's hash against its
/// key, and open derives every journal again.
pub(crate) struct JournalFile {
    path: tempfile::TempPath,
    length: u64,
    digest: [u8; DIGEST_LENGTH],
    nodes: u32,
    references: u32,
    /// Each node record's offset and key hash, which un-indexing and merged maps read instead of
    /// the file.
    offsets: Box<[u32]>,
    hashes: Box<[u64]>,
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the journal file's reads and writes are in `state/journal.rs`, apart from the type"
)]
impl JournalFile {
    /// The bytes of the node record at `offset` when its key is `key`, checked against the
    /// node hash the key ends with.
    fn node(
        &self,
        offset: u32,
        hash: u64,
        key: &[u8],
        held: &NonCanonicalOverlay,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        use std::os::unix::fs::FileExt as _;
        // reason: entries name record offsets this journal's metadata lists.
        let Ok(at) = self.offsets.binary_search(&offset) else {
            return Err(StoreError::MalformedJournal);
        };
        if *self.hashes.get(at).expect("a journal lists a hash for each offset") != hash {
            return Ok(None);
        }
        let mut header = [0; crate::changes::NODE_HEADER];
        let start = u64::from(offset);
        if start + wide(header.len()) > self.length {
            return Err(StoreError::MalformedJournal);
        }
        let Some(file) = open_leaf(&self.path, rustix::fs::OFlags::RDONLY)? else {
            return Err(StoreError::MistypedEntry { name: named(&self.path) });
        };
        file.read_exact_at(&mut header, start).map_err(StoreError::Read)?;
        let (key_length, node_length) = crate::changes::node_lengths(header);
        let body = start + wide(header.len());
        if body + wide(key_length) + wide(node_length) > self.length {
            return Err(StoreError::MalformedJournal);
        }
        let mut record = vec![0; key_length + node_length];
        file.read_exact_at(&mut record, body).map_err(StoreError::Read)?;
        let Some((stored, node)) = record.split_at_checked(key_length) else {
            return Err(StoreError::MalformedJournal);
        };
        if held.hash(stored) != hash {
            return Err(StoreError::MalformedJournal);
        }
        if stored != key {
            return Ok(None);
        }
        let Some(suffix) =
            stored.len().checked_sub(H256::len_bytes()).and_then(|from| stored.get(from..))
        else {
            return Err(StoreError::MalformedJournal);
        };
        if <BlakeTwo256 as sp_runtime::traits::Hash>::hash(node).as_bytes() != suffix {
            return Err(StoreError::MalformedJournal);
        }
        Ok(Some(Vec::from(node)))
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the journal's reads and writes are in `state/journal.rs` and `pin.rs`, apart from the type"
)]
impl BlockJournal {
    /// Each node record's offset and key hash.
    fn entries(&self, held: &NonCanonicalOverlay) -> Vec<(u32, u64)> {
        match self {
            Self::Memory(journal) => {
                journal.nodes().map(|node| (node.offset(), held.hash(node.key()))).collect()
            }
            Self::File(spilled) => {
                // reason: a spilled journal keeps one hash for each offset.
                spilled.offsets.iter().copied().zip(spilled.hashes.iter().copied()).collect()
            }
        }
    }

    /// The bytes of the node record at `offset` when its key is `key`.
    fn node(
        &self,
        offset: u32,
        hash: u64,
        key: &[u8],
        held: &NonCanonicalOverlay,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        match self {
            Self::Memory(journal) => {
                let node = journal.node_at(offset);
                Ok(if node.key() == key { Some(Vec::from(node.node())) } else { None })
            }
            Self::File(spilled) => spilled.node(offset, hash, key, held),
        }
    }
}

/// The index's node entries and the journals they lie in, by slot.
#[derive(Default)]
struct NodeIndex {
    table: hashbrown::HashTable<NodeEntry>,
    /// Each slot's journal with its creation order, which tells a reused slot apart.
    slots: Vec<Option<(u64, Arc<arc_swap::ArcSwap<BlockJournal>>)>>,
    free: Vec<u32>,
}

/// The journals in memory by creation order, each with its bytes.
type MemoryJournals = std::collections::BTreeMap<u64, (Arc<arc_swap::ArcSwap<BlockJournal>>, u64)>;

/// The store's one index of every held block's storage versions and journal nodes, from its
/// import until its writer and every captured source relinquish it. The drain releases finalized
/// blocks; removal, revert and discard retire other blocks that leave the tree.
pub(crate) struct NonCanonicalOverlay {
    rows: parking_lot::RwLock<BTreeSet<IndexedVersion>>,
    /// One entry per node an indexed block's journal inserted; journals sharing a node each keep
    /// their own entry, as the SDK's noncanonical overlay keeps each block's insertions
    /// (`noncanonical.rs:39`).
    nodes: parking_lot::RwLock<NodeIndex>,
    /// The journals in memory by creation with their bytes, which the entry's remover returns
    /// to `cache` under this lock, so the bytes charged never exceed the entries'. The oldest
    /// spill while the charged bytes exceed `capacity`: following the chain holds a few dozen
    /// journals, and a stall or a catch-up across the justification cadence holds hundreds, the
    /// oldest of which spill.
    memory: parking_lot::Mutex<MemoryJournals>,
    #[expect(
        clippy::disallowed_types,
        reason = "every importing thread takes the next creation number"
    )]
    created: core::sync::atomic::AtomicU64,
    /// The bytes journals in memory may take: the trie nodes' share of the cache budget.
    #[expect(
        clippy::disallowed_types,
        reason = "the spilling thread reads the limit that a test or an import lowers"
    )]
    capacity: core::sync::atomic::AtomicU64,
    /// The store's trie nodes in memory, to which each journal in memory is charged.
    cache: Arc<SharedCache>,
    /// Held by the one spill writing journals, which leave `memory` once written.
    spilling: parking_lot::Mutex<()>,
    /// The store's `pending` scratch directory, which open empties under the store's exclusive
    /// lock, so a name a killed spill left goes with the next open.
    scratch: std::path::PathBuf,
    /// The journals spilled and their bytes, since open.
    #[expect(
        clippy::disallowed_types,
        reason = "the spilling thread counts what the metrics thread reads"
    )]
    spills: [core::sync::atomic::AtomicU64; 2],
}

/// The points of a retirement and of the reads that race it, at which a test pauses one side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OverlayEvent {
    /// The drain took the payload; the index still holds the block's entries.
    Taken,
    /// The writer retired the block; captured sources still keep its entries.
    Retired,
    /// A captured State is about to look up a key or node through its selected sources.
    Classified,
    /// A generation's point or version read loaded its root, before its lookup.
    Loaded,
    /// A node lookup took its candidates' slots, before taking any candidate's journal.
    Candidates,
    /// A node read loaded a journal's storage, before reading its record.
    Read,
    /// A spill took the oldest in-memory journal, before writing it.
    Spilling,
}

/// Calls the hook of the pause points, which only tests set.
fn reach(rows: &NonCanonicalOverlay, point: OverlayEvent) {
    cfg_select! {
        test => tests::reached(rows, point),
        _ => {
            let _ = rows;
            let _ = point;
        }
    }
}

impl NonCanonicalOverlay {
    /// The index of a store whose scratch directory is `scratch`, keeping journals in memory
    /// within `cache`'s share.
    pub(crate) fn new(scratch: std::path::PathBuf, cache: Arc<SharedCache>) -> Self {
        #[expect(
            clippy::disallowed_types,
            reason = "the counters that the `created` and `capacity` fields declare"
        )]
        let (created, capacity) = (
            core::sync::atomic::AtomicU64::new(0),
            core::sync::atomic::AtomicU64::new(cache.capacity()),
        );
        Self {
            rows: parking_lot::RwLock::default(),
            nodes: parking_lot::RwLock::default(),
            memory: parking_lot::Mutex::default(),
            created,
            capacity,
            cache,
            spilling: parking_lot::Mutex::default(),
            scratch,
            spills: Default::default(),
        }
    }

    /// The journals spilled since open and their bytes.
    pub(crate) fn spills(&self) -> (u64, u64) {
        let [journals, bytes] = &self.spills;
        // reason: the counts are statistics; no other memory is published through them.
        (
            journals.load(core::sync::atomic::Ordering::Relaxed),
            bytes.load(core::sync::atomic::Ordering::Relaxed),
        )
    }

    /// The journals in memory.
    pub(crate) fn in_memory(&self) -> usize {
        self.memory.lock().len()
    }

    fn hash(&self, key: &[u8]) -> u64 {
        core::hash::BuildHasher::hash_one(self.cache.hasher(), key)
    }

    /// Indexes the block whose payload is `changes` and whose journal lies in `journal`,
    /// returning the journal's slot.
    fn insert(
        &self,
        changes: &Arc<Changes>,
        created: u64,
        journal: &Arc<arc_swap::ArcSwap<BlockJournal>>,
    ) -> u32 {
        let entries = journal.load().entries(self);
        let mut nodes = self.nodes.write();
        let owner = Some((created, Arc::clone(journal)));
        let slot = match nodes.free.pop() {
            Some(slot) => {
                *nodes.slots.get_mut(widen(slot)).expect("a free slot is in the slot list") = owner;
                slot
            }
            None => {
                nodes.slots.push(owner);
                u32::try_from(nodes.slots.len() - 1).expect("the slot count fits in 32 bits")
            }
        };
        nodes.table.reserve(entries.len(), |entry| entry.hash);
        for (offset, hash) in entries {
            let _ = nodes
                .table
                .insert_unique(hash, NodeEntry { slot, offset, hash }, |entry| entry.hash);
        }
        drop(nodes);
        let mut rows = self.rows.write();
        for index in crate::generation::storage_indices(changes) {
            let _ = rows.insert(IndexedVersion::new(changes, index));
        }
        slot
    }

    /// The bytes an indexed journal holds at SDK prefixed `key`. A node is its hash's bytes, so
    /// any journal holding the key answers, whichever lineage wrote it. Each journal is taken for
    /// its one read only, outside the index's lock.
    pub(crate) fn node(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let hash = self.hash(key);
        reach(self, OverlayEvent::Candidates);
        let mut skipped = 0;
        loop {
            let (kept, offset) = {
                let nodes = self.nodes.read();
                let Some(entry) =
                    nodes.table.iter_hash(hash).filter(|entry| entry.hash == hash).nth(skipped)
                else {
                    return Ok(None);
                };
                // reason: an entry's slot holds its journal until un-indexing frees both.
                let (_, journal) = nodes
                    .slots
                    .get(widen(entry.slot))
                    .and_then(Option::as_ref)
                    .expect("an indexed entry's slot holds its journal");
                (journal.load_full(), entry.offset)
            };
            reach(self, OverlayEvent::Read);
            if let Some(node) = kept.node(offset, hash, key, self)? {
                return Ok(Some(node));
            }
            skipped += 1;
        }
    }

    /// Removes the entries of the journal in `slot`, then frees the slot. Called after the block
    /// stopped being indexed; it reads no scratch file.
    fn unindex(&self, slot: u32, journal: &arc_swap::ArcSwap<BlockJournal>) {
        let entries = journal.load().entries(self);
        let mut nodes = self.nodes.write();
        for (offset, hash) in entries {
            // reason: insert added one entry per node of this journal while it was indexed.
            let _ = nodes
                .table
                .find_entry(hash, |entry| entry.slot == slot && entry.offset == offset)
                .expect("an indexed journal lists each node")
                .remove();
        }
        *nodes.slots.get_mut(widen(slot)).expect("an indexed journal has a slot") = None;
        nodes.free.push(slot);
    }

    /// Relinquishes the writer's index ownership. A captured source prevents removal until
    /// its last owner drops, without a retirement counter or read-side retry.
    fn retire(&self, block: &OverlayEntry, changes: &Arc<Changes>) {
        // reason: the store publishes the retirement to the last source's drop, which loads it
        // with `Acquire` before it removes the block's entries.
        block.retired.store(true, core::sync::atomic::Ordering::Release);
        reach(self, OverlayEvent::Retired);
        self.remove_unowned(block, changes);
    }

    /// Removes the block's storage versions once no source reads them. Its journal's nodes stay
    /// indexed until its last handle drops.
    fn remove_unowned(&self, block: &OverlayEntry, changes: &Arc<Changes>) {
        let mut rows = self.rows.write();
        // reason: a zero count, read after the sources' decrements, and the one swap that clears
        // `indexed` make exactly one caller remove the entries.
        if block.readers.load(core::sync::atomic::Ordering::Acquire) != 0
            || !block.indexed.swap(false, core::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        for index in crate::generation::storage_indices(changes) {
            let bound: &dyn Ordered = &position_of(changes, index);
            let _ = rows.remove(bound);
        }
    }

    /// Writes the oldest in-memory journals to scratch while they and the derived sets alive
    /// exceed `capacity`; a journal larger than `capacity` spills at once. Derived sets never
    /// spill, so the walk ends once no journal is left in memory.
    /// A journal leaves the map only once written, so a failed write leaves it counted while its
    /// block lives, and a block that drops meanwhile takes its own entry.
    pub(crate) fn spill(&self) -> Result<(), StoreError> {
        let _spilling_guard = self.spilling.lock();
        loop {
            let (created, stored) = {
                let memory = self.memory.lock();
                // reason: the limit is a bound; no other memory depends on the value read.
                if self.cache.journals()
                    <= self.capacity.load(core::sync::atomic::Ordering::Relaxed)
                {
                    return Ok(());
                }
                let Some((created, (stored, _))) = memory.first_key_value() else { return Ok(()) };
                (*created, Arc::clone(stored))
            };
            reach(self, OverlayEvent::Spilling);
            let kept = stored.load_full();
            // reason: only in-memory journals are in the map, and only a spill, which holds
            // `spilling`, swaps one out.
            let BlockJournal::Memory(journal) = &*kept else {
                unreachable!("an in-memory journal")
            };
            let spilled = self.written(journal)?;
            let [journals, bytes] = &self.spills;
            // reason: the count is a statistic; no other memory is published through it.
            let _ = journals.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
            // reason: the count is a statistic; no other memory is published through it.
            let _ = bytes.fetch_add(spilled.length, core::sync::atomic::Ordering::Relaxed);
            stored.store(Arc::new(BlockJournal::File(spilled)));
            self.forget(created);
        }
    }

    /// Removes the in-memory entry created `created`, if still there, and returns its bytes to
    /// the share under the map's lock.
    fn forget(&self, created: u64) {
        let mut memory = self.memory.lock();
        if let Some((_, bytes)) = memory.remove(&created) {
            self.cache.release(bytes);
        }
    }

    /// `journal` in a scratch file, closed once written, with what reads of it check. A failed
    /// write removes the file with its name.
    fn written(&self, journal: &crate::changes::Journal) -> Result<Box<JournalFile>, StoreError> {
        use std::io::Write as _;
        // reason: open removes `pending` before it derives any journal, so a spill creates it as
        // file writers do.
        std::fs::create_dir_all(&self.scratch).map_err(StoreError::Create)?;
        let (mut file, path) = tempfile::NamedTempFile::new_in(&self.scratch)
            .map_err(StoreError::Create)?
            .into_parts();
        file.write_all(journal.bytes()).map_err(StoreError::Write)?;
        drop(file);
        let (offsets, hashes) = journal
            .nodes()
            .map(|node| (node.offset(), self.hash(node.key())))
            .unzip::<_, _, Vec<_>, Vec<_>>();
        Ok(Box::new(JournalFile {
            path,
            length: u64::try_from(journal.bytes().len())
                .expect("a journal's length fits in 64 bits"),
            digest: sp_core::hashing::blake2_256(journal.bytes()),
            nodes: journal.node_count(),
            references: journal.reference_count(),
            offsets: offsets.into_boxed_slice(),
            hashes: hashes.into_boxed_slice(),
        }))
    }
}

/// A held block's identity, its payload until the drain releases it, its journal for as long as
/// any handle holds it, and whether its storage versions and journal nodes are still in the
/// store's held index. Writers retire blocks; their last source removes the index entries.
#[clippy::has_significant_drop]
struct OverlayEntry {
    number: u32,
    /// The payload's allocation, kept so its address, which orders the block's rows, is never
    /// reused while the block lives.
    #[expect(
        clippy::disallowed_types,
        reason = "the block must not keep its payload alive, and an index into a `Vec` cannot tell whether the allocation is gone"
    )]
    slot: std::sync::Weak<Changes>,
    changes: arc_swap::ArcSwapOption<Changes>,
    journal: Arc<arc_swap::ArcSwap<BlockJournal>>,
    /// The journal's slot in the index and its creation order.
    index: u32,
    created: u64,
    #[expect(
        clippy::disallowed_types,
        reason = "writers and the drops of sources race to clear the flag"
    )]
    indexed: core::sync::atomic::AtomicBool,
    #[expect(
        clippy::disallowed_types,
        reason = "the writer sets the flag that the drop of the last source reads"
    )]
    retired: core::sync::atomic::AtomicBool,
    #[expect(
        clippy::disallowed_types,
        reason = "sources of any thread count themselves against the block"
    )]
    readers: core::sync::atomic::AtomicUsize,
    rows: Arc<NonCanonicalOverlay>,
}

impl Drop for OverlayEntry {
    fn drop(&mut self) {
        self.rows.forget(self.created);
        // reason: a writer retires every block that leaves the tree or a drained generation, so
        // only a block no writer retired reaches here with its versions indexed: one whose commit
        // never installed, or one in a generation a state import replaced undrained.
        if *self.indexed.get_mut() {
            let changes = self.changes.load_full().expect("an indexed block keeps its payload");
            let mut rows = self.rows.rows.write();
            for index in crate::generation::storage_indices(&changes) {
                let bound: &dyn Ordered = &position_of(&changes, index);
                let _ = rows.remove(bound);
            }
        }
        self.rows.unindex(self.index, &self.journal);
    }
}

#[derive(Clone)]
pub(crate) struct BlockOverlay(Arc<OverlayEntry>);

/// A fixed lineage's payloads, lookup visibility and journal owners. Its blocks remain in the
/// shared index until both the writer and every source owner have relinquished them.
#[clippy::has_significant_drop]
pub(crate) struct Lineage {
    blocks: Box<[BlockOverlay]>,
    payloads: Box<[Arc<Changes>]>,
    /// Blocks whose versions were already outside the shared index when captured, in chain
    /// order.
    retired: Box<[usize]>,
}

impl Lineage {
    pub(crate) fn overlays(&self) -> &[BlockOverlay] {
        &self.blocks
    }

    pub(crate) fn new(blocks: Box<[BlockOverlay]>) -> Self {
        let mut retired = Vec::new();
        let mut payloads = Vec::with_capacity(blocks.len());
        for (position, block) in blocks.iter().enumerate() {
            let _rows_guard = block.0.rows.rows.read();
            // reason: finality and materialization own the supplied payloads; a previous
            // source owns every block carried into its successor.
            let payload = block.0.slot.upgrade().expect("selected transitions own their payloads");
            // reason: the count keeps the block's entries in the index until the last source drops,
            // and orders with the decrements and the swap of `remove_unowned`.
            let _ = block.0.readers.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
            // reason: the flag is cleared under the rows lock held here, so the load sees whether
            // the entries were removed before this source counted itself.
            if !block.0.indexed.load(core::sync::atomic::Ordering::Acquire) {
                retired.push(position);
            }
            payloads.push(payload);
        }
        Self { blocks, payloads: payloads.into_boxed_slice(), retired: retired.into_boxed_slice() }
    }

    pub(crate) fn payloads(&self) -> Vec<Arc<Changes>> {
        Vec::from(&*self.payloads)
    }

    /// The captured payloads in block order.
    pub(crate) fn changes(&self) -> &[Arc<Changes>] {
        &self.payloads
    }

    pub(crate) fn get<T>(
        &self,
        child: Option<&[u8]>,
        key: &[u8],
        block: u32,
        receive: impl FnOnce(
            crate::generation::KeyRef<'_>,
            u32,
            Option<StorageBytes<&[u8]>>,
        ) -> Result<T, StoreError>,
    ) -> Result<Option<T>, StoreError> {
        let Some(last) = self.blocks.last() else { return Ok(None) };
        reach(&last.0.rows, OverlayEvent::Loaded);
        self.version(child, key, block.min(last.number()))
            .map(|(changes, item)| {
                receive(
                    crate::generation::key(&changes, item),
                    changes.number(),
                    crate::generation::value(&changes, item),
                )
            })
            .transpose()
    }

    /// The next key of the fixed lineage. Captures made before retirement keep their entries
    /// in the shared index; already retired blocks supply their own sorted rows.
    pub(crate) fn next_key(
        &self,
        child: Option<&[u8]>,
        from: &Bound<&[u8]>,
        block: u32,
        within: impl Fn(&[u8]) -> bool,
    ) -> Option<HeldNext> {
        if self.blocks.is_empty() {
            return None;
        }
        reach(held_rows(&self.blocks), OverlayEvent::Loaded);
        let mut found = held_next(&self.blocks, child, from, block, &within);
        if self.retired.is_empty() {
            return found;
        }
        for position in self.retired.iter().copied() {
            let changes = self.payloads.get(position).expect("a retired position names a payload");
            let Some(item) = crate::generation::storage_from(changes, child, from) else {
                continue;
            };
            let key = changes.storage_key(item);
            if within(key)
                && found
                    .as_ref()
                    .is_none_or(|next| key < next.version.0.storage_key(next.version.1))
            {
                found = Some(HeldNext { version: (Arc::clone(changes), item), visible: false });
            }
        }
        let candidate = found?.version;
        let key = candidate.0.storage_key(candidate.1);
        Some(match self.version(child, key, block) {
            Some(version) => HeldNext { version, visible: true },
            None => HeldNext { version: candidate, visible: false },
        })
    }

    fn version(&self, child: Option<&[u8]>, key: &[u8], at: u32) -> Option<(Arc<Changes>, u32)> {
        if self.blocks.is_empty() {
            return None;
        }
        reach(held_rows(&self.blocks), OverlayEvent::Classified);
        let indexed = held_version(&self.blocks, child, key, at);
        for position in self.retired.iter().rev().copied() {
            let changes = self.payloads.get(position).expect("a retired position names a payload");
            if changes.number() > at {
                continue;
            }
            if indexed.as_ref().is_some_and(|(newer, _)| newer.number() > changes.number()) {
                break;
            }
            if let Some(item) = crate::generation::written(changes, child, key) {
                return Some((Arc::clone(changes), item));
            }
        }
        indexed
    }
}

impl Drop for Lineage {
    fn drop(&mut self) {
        // reason: sources keep one payload for each block.
        for (block, changes) in self.blocks.iter().zip(self.payloads.iter()) {
            // reason: the decrement orders with the other sources' decrements, so the last one
            // sees every earlier source's reads of the block finished.
            let last = block.0.readers.fetch_sub(1, core::sync::atomic::Ordering::AcqRel) == 1;
            // reason: pairs with the `Release` store of the retirement.
            if last && block.0.retired.load(core::sync::atomic::Ordering::Acquire) {
                block.0.rows.remove_unowned(&block.0, changes);
            }
        }
    }
}

impl BlockOverlay {
    /// Captures the journal's current owner for streams that outlive a concurrent spill.
    pub(crate) fn journal_source(&self) -> Arc<BlockJournal> {
        self.0.journal.load_full()
    }

    pub(crate) fn number(&self) -> u32 {
        self.0.number
    }

    /// The block's payload until the drain releases it.
    pub(crate) fn payload(&self) -> Option<Arc<Changes>> {
        self.0.changes.load_full()
    }

    /// Relinquishes the writer's payload after installing the publication whose DRAINED covers
    /// it. Captured lineages retain their payloads and index entries independently.
    pub(crate) fn release(&self) {
        // reason: a block is drained once, while its generation still holds its payload.
        let changes =
            self.0.changes.swap(None).expect("a drained block keeps its payload until its release");
        reach(&self.0.rows, OverlayEvent::Taken);
        self.0.rows.retire(&self.0, &changes);
    }

    /// Retires a block that left the tree unfinalized. Its entries leave the index when no
    /// captured source needs them; every handle keeps its payload and journal.
    pub(crate) fn retire(&self) {
        // reason: only a finalized block's release takes a payload, and a block leaves the tree
        // once, either finalized or not.
        let changes = self.payload().expect("an unfinalized block keeps its payload");
        self.0.rows.retire(&self.0, &changes);
    }

    /// The block whose payload is `changes` and whose update built `journal`, indexed; then the
    /// oldest in-memory journals beyond the store's capacity spill.
    pub(crate) fn new(
        rows: Arc<NonCanonicalOverlay>,
        changes: Arc<Changes>,
        journal: crate::changes::Journal,
    ) -> Result<Self, StoreError> {
        let bytes =
            u64::try_from(journal.bytes().len()).expect("a journal's length fits in 64 bits");
        let journal = Arc::new(arc_swap::ArcSwap::from_pointee(BlockJournal::Memory(journal)));
        // reason: the number only orders journals; no other memory is published through it.
        let created = rows.created.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        let index = rows.insert(&changes, created, &journal);
        {
            let mut memory = rows.memory.lock();
            let _ = memory.insert(created, (Arc::clone(&journal), bytes));
            rows.cache.hold(bytes);
        }
        rows.cache.yield_to_journals();
        #[expect(
            clippy::disallowed_types,
            reason = "the flags and the count that the fields of `OverlayEntry` declare"
        )]
        let (indexed, retired, readers) = (
            core::sync::atomic::AtomicBool::new(true),
            core::sync::atomic::AtomicBool::new(false),
            core::sync::atomic::AtomicUsize::new(0),
        );
        let held = Arc::new(OverlayEntry {
            number: changes.number(),
            slot: Arc::downgrade(&changes),
            changes: arc_swap::ArcSwapOption::from(Some(changes)),
            journal,
            index,
            created,
            indexed,
            retired,
            readers,
            rows,
        });
        held.rows.spill()?;
        Ok(Self(held))
    }
}

fn held_rows(held: &[BlockOverlay]) -> &Arc<NonCanonicalOverlay> {
    // reason: above captures only a chain with a last block.
    &held.last().expect("held chain has a last block").0.rows
}

/// Whether the version at `number` written by `slot` is one of `held`'s blocks.
pub(crate) fn held_visible(held: &[BlockOverlay], number: u32, slot: usize) -> bool {
    held.binary_search_by_key(&number, BlockOverlay::number)
        .ok()
        .and_then(|index| held.get(index))
        .is_some_and(|block| block.0.slot.as_ptr().addr() == slot)
}

fn held_newest<'versions>(
    held: &[BlockOverlay],
    mut versions: impl Iterator<Item = &'versions IndexedVersion>,
) -> Option<&'versions IndexedVersion> {
    versions.find(|row| written_by_held(held, row))
}

/// Whether `row` was written by one of `held`'s blocks.
fn written_by_held(held: &[BlockOverlay], row: &IndexedVersion) -> bool {
    let (_, (number, slot)) = row.position();
    held_visible(held, number, slot)
}

/// Whether `candidate` is a version of `key` written at or above block `first`.
fn of_key_from(
    candidate: &IndexedVersion,
    key: &crate::generation::KeyRef<'_>,
    first: u32,
) -> bool {
    let (candidate, (number, _)) = candidate.position();
    candidate == *key && number >= first
}

/// The newest version of `key` at or below `at` that one of `held`'s indexed blocks wrote.
pub(crate) fn held_version(
    held: &[BlockOverlay],
    child: Option<&[u8]>,
    key: &[u8],
    at: u32,
) -> Option<(Arc<Changes>, u32)> {
    let key = crate::generation::KeyRef::Storage { child, key };
    // reason: every caller's chain has a first block.
    let first = held.first().expect("held chain has a first block").number();
    let rows = held_rows(held).rows.read();
    let end = Position { key, at: (at, usize::MAX) };
    held_newest(
        held,
        rows_of(&rows, Bound::Unbounded, Bound::Included(&end))
            .rev()
            .take_while(|candidate| of_key_from(candidate, &key, first)),
    )
    .map(IndexedVersion::found)
}

/// A held index key's version and whether a block of the walk's generation at or below its block
/// wrote it.
pub(crate) struct HeldNext {
    pub version: (Arc<Changes>, u32),
    pub visible: bool,
}

/// The least storage key of `child` from `from` in the held index, a key `within` refuses ending
/// the walk: with its newest version one of `held`'s blocks at or below `at` wrote, and `true`;
/// or, when none did, its first version and `false`, so the caller steps past it with the index
/// released between keys. The held index's key order, so no block is searched.
pub(crate) fn held_next(
    held: &[BlockOverlay],
    child: Option<&[u8]>,
    from: &Bound<&[u8]>,
    at: u32,
    within: impl Fn(&[u8]) -> bool,
) -> Option<HeldNext> {
    let (key, block) = match *from {
        Bound::Included(key) => (key, (0, 0)),
        Bound::Excluded(key) => (key, (u32::MAX, usize::MAX)),
        Bound::Unbounded => (&[][..], (0, 0)),
    };
    let start = Position { key: crate::generation::KeyRef::Storage { child, key }, at: block };
    let start = match from {
        Bound::Excluded(_) => Bound::Excluded(&start),
        Bound::Included(_) | Bound::Unbounded => Bound::Included(&start),
    };
    let rows = held_rows(held).rows.read();
    let mut first: Option<(&[u8], &IndexedVersion)> = None;
    let mut newest: Option<&IndexedVersion> = None;
    for row in rows_of(&rows, start, Bound::Unbounded) {
        let (crate::generation::KeyRef::Storage { child: written, key: row_key }, (number, slot)) =
            row.position()
        else {
            break;
        };
        if written != child {
            break;
        }
        match first {
            Some((found, _)) if found != row_key => break,
            Some(_) => {}
            None if !within(row_key) => break,
            None => first = Some((row_key, row)),
        }
        if number <= at && held_visible(held, number, slot) {
            newest = Some(row);
        }
    }
    let (_, first) = first?;
    let (row, visible) = match newest {
        Some(row) => (row, true),
        None => (first, false),
    };
    Some(HeldNext { version: row.found(), visible })
}

/// The oldest version of `key` within `blocks` that one of `held`'s blocks wrote. The range is
/// fenced to `held`'s first and last blocks, and the guard covers one selection.
pub(crate) fn held_version_from(
    held: &[BlockOverlay],
    child: Option<&[u8]>,
    key: &[u8],
    blocks: RangeInclusive<u32>,
) -> Option<(Arc<Changes>, u32)> {
    // reason: every caller's chain has a first and a last block.
    let (first, last) = (
        held.first().expect("held chain has a first block").number(),
        held.last().expect("held chain has a last block").number(),
    );
    let (start, end) = ((*blocks.start()).max(first), (*blocks.end()).min(last));
    if start > end {
        return None;
    }
    let key = crate::generation::KeyRef::Storage { child, key };
    let rows = held_rows(held).rows.read();
    let (start, end) = (Position { key, at: (start, 0) }, Position { key, at: (end, usize::MAX) });
    rows_of(&rows, Bound::Included(&start), Bound::Included(&end))
        .find(|candidate| written_by_held(held, candidate))
        .map(IndexedVersion::found)
}

/// The state at one block, served through the SDK trie backend over `S`.
pub struct BlockTrie<S: sp_state_machine::TrieBackendStorage<BlakeTwo256>> {
    trie: TrieBackend<S, BlakeTwo256>,
    /// Observes the state's lifetime as an imported block's execution, where the client asked
    /// for it to execute one.
    _executing: Option<HistogramTimer>,
    computed: Option<Arc<crate::prepare::Results>>,
}

/// A block's captured facts and held unfinalized runs.
///
/// Every read goes through the State's publication. Its transactions, tables and file identities
/// stay alive with this value and the iterators sharing it; the finalized block's merkle values
/// are reconstructed only when a call needs every entry.
pub struct FlatStorage {
    publication: Arc<kept::Publication>,
    at: Option<block::Key>,
    root: H256,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the merkle values of the base builds them for every reader"
    )]
    merkle: OnceLock<MerkleValues>,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the code identity resolves it for every reader"
    )]
    code: OnceLock<Option<H256>>,
    /// Concurrent first uses must read the code-identity row only once.
    resolving_code: parking_lot::Mutex<()>,
    unfinalized: Option<Arc<LineageHead>>,
    chain: Arc<Chain>,
    cache: Arc<SharedCache>,
    runtimes: Arc<runtime::Cache>,
    reads: Option<Histogram>,
    cursor: parking_lot::Mutex<Option<ReadCursor>>,
}

/// Reusable rows of one captured state. Each iterator owns its inputs independently of this
/// source and every other pass, including across finality, drain, closing and pruning.
#[derive(Debug)]
pub struct RowSource {
    state: FlatStorage,
}

impl RowSource {
    /// Main-trie or child rows within `bounds`, in key order, with the stored hashing fact.
    /// The returned iterator borrows neither the source nor the supplied bounds or child.
    pub fn rows(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Rows, StoreError> {
        self.state.owned_rows(child, bounds)
    }
}

impl core::fmt::Debug for FlatStorage {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FlatStorage")
            .field("at", &self.at)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

struct ReadCursor {
    child: Option<ChildInfo>,
    rows: Rows,
    /// The value of the key the cursor last returned, which the runtime reads next.
    value: Option<StorageBytes<StorageValue>>,
}

/// Whether `cursor` returned `key` last, in the trie of `child`.
fn resumes(cursor: &ReadCursor, child: Option<&ChildInfo>, key: &[u8]) -> bool {
    cursor.child.as_ref() == child && cursor.rows.last.as_deref() == Some(key)
}

/// The fixed lineage over the captured finalized base, shared by this State and its cursors.
struct LineageHead {
    source: Arc<Lineage>,
    at: block::Key,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the merkle values of the lineage builds them for every reader"
    )]
    merkle: OnceLock<MerkleValues>,
    header_root: H256,
    #[expect(
        clippy::disallowed_types,
        reason = "the first call that needs the code identity resolves it for every reader"
    )]
    code: OnceLock<Option<H256>>,
}

/// The entries a read of a base lists within `bounds`: `child`'s trie, the one main entry the
/// bounds lie in, or every main entry of the base's merkle values.
pub(crate) fn entries(
    child: Option<&ChildInfo>,
    bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    listed: impl FnOnce() -> Result<MerkleValues, StoreError>,
) -> Result<kept::Entries, StoreError> {
    Ok(match child {
        Some(child) => kept::Entries::Child(child.clone()),
        None => match kept::within_entry(bounds) {
            Some(entry) => kept::Entries::Single(match entry {
                Key::Prefix(prefix) => Key::Prefix(prefix),
                Key::Short(short) => Key::Short(Box::<[u8]>::from(short)),
                Key::ChildRoots => Key::ChildRoots,
            }),
            None => kept::Entries::Listed(listed()?),
        },
    })
}

// reason: the SDK client's backend state is Send (`sc_client_api::Backend::State`).
const _: fn() = || {
    fn send<T: Send>() {}
    send::<BlockTrie<FlatStorage>>();
};

/// The nibbles of an SDK node prefix.
fn nibbles(prefix: &Prefix<'_>) -> usize {
    prefix.0.len() * 2 + usize::from(prefix.1.is_some())
}

/// Where `key` lies against the keys below the node at `prefix`: before, below or after them.
fn below(key: &[u8], prefix: &Prefix<'_>) -> Ordering {
    let bytes = key.iter().take(prefix.0.len()).cmp(prefix.0.iter());
    if bytes != Ordering::Equal {
        return bytes;
    }
    match (prefix.1, key.get(prefix.0.len())) {
        _ if key.len() < prefix.0.len() => Ordering::Less,
        (None, _) => Ordering::Equal,
        (Some(_), None) => Ordering::Less,
        (Some(nibble), Some(byte)) => (byte & 0xF0).cmp(&nibble),
    }
}

/// `row` with the first `base` bytes of its key removed.
fn without_base(row: StoragePair, base: usize) -> Result<StoredRow, StoreError> {
    let (mut key, value) = row?;
    #[expect(
        clippy::disallowed_methods,
        reason = "every row of the element's range begins with the element's key, base bytes long"
    )]
    let _ = key.drain(..base);
    Ok(StoredRow { key, value })
}

/// The nodes of the subtrie `depth` nibbles below its trie's root, rebuilt from its rows keyed
/// below that trie's root: every node below it is the standalone trie's, and its own node is that
/// trie's root repositioned.
fn subtrie(
    rows: &[RawRow],
    depth: usize,
    hasher: &crate::SeedableRandomState,
) -> Result<crate::nodes::Table, StoreError> {
    let mut nodes = Delta::over(|_: &H256, _| Ok(None), *hasher);
    let result = merkle::rebuild(&mut nodes, rows).map_err(StoreError::from);
    let root = nodes.finish(result)?;
    if depth > 0 && !rows.is_empty() {
        // reason: rebuild stores the root it returns.
        let encoded = nodes.node(&root).expect("a rebuild stores the root it returns");
        let positioned = merkle::reposition(&encoded, depth)?;
        nodes.remove(&root, EMPTY_PREFIX);
        let _ = nodes.insert(EMPTY_PREFIX, &positioned);
    }
    nodes.finish(Ok(()))?;
    Ok(nodes.into_table())
}

pub(crate) fn node_bounds(prefix: &Prefix<'_>) -> (Vec<u8>, Bound<Vec<u8>>) {
    let start = [prefix.0, prefix.1.as_slice()].concat();
    let mut end = start.clone();
    if prefix.1.is_some() {
        // reason: the partial nibble appended its byte above.
        *end.last_mut().expect("a partial nibble appends its byte") |= 0x0F;
    }
    let end = match prefix_end(&end, Vec::from) {
        Some(end) => Bound::Excluded(end),
        None => Bound::Unbounded,
    };
    (start, end)
}

/// The least key above every key with `prefix`, copied into its caller's storage.
/// Empty and all-FF prefixes have no upper bound.
pub(crate) fn prefix_end<'bytes, B: AsMut<[u8]>>(
    prefix: &'bytes [u8],
    copy: impl FnOnce(&'bytes [u8]) -> B,
) -> Option<B> {
    let last = prefix.iter().rposition(|byte| *byte != u8::MAX)?;
    let mut end = copy(prefix.get(..=last)?);
    *end.as_mut().last_mut()? += 1;
    Some(end)
}

/// Where a walk toward a key stands after one node: at the node, past the key's subtrie, or at a
/// child the walk goes on to.
enum Descent<'node> {
    Here,
    Absent,
    Child(trie_db::node::NodeHandle<'node>),
}

/// The step of the walk toward the nibbles `partial` left from `node`, which moves `partial` and
/// the count of nibbles walked past the node's own.
fn descend<'node>(
    node: &trie_db::node::Node<'node>,
    partial: &mut trie_db::NibbleSlice<'_>,
    key_nibbles: &mut usize,
) -> Descent<'node> {
    match node {
        trie_db::node::Node::Leaf(slice, _) => {
            if slice.starts_with(partial) {
                Descent::Here
            } else {
                Descent::Absent
            }
        }
        trie_db::node::Node::Extension(slice, next) => {
            let shorter = partial.len() < slice.len();
            if shorter && slice.starts_with(partial) {
                return Descent::Here;
            }
            if shorter || !partial.starts_with(slice) {
                return Descent::Absent;
            }
            *partial = partial.mid(slice.len());
            *key_nibbles += slice.len();
            Descent::Child(*next)
        }
        trie_db::node::Node::Branch(children, _) => {
            if partial.is_empty() {
                return Descent::Here;
            }
            let Some(next) = children.get(usize::from(partial.at(0))).copied().flatten() else {
                return Descent::Absent;
            };
            *partial = partial.mid(1);
            *key_nibbles += 1;
            Descent::Child(next)
        }
        trie_db::node::Node::NibbledBranch(slice, children, _) => {
            let shorter = partial.len() < slice.len();
            if shorter && slice.starts_with(partial) {
                return Descent::Here;
            }
            if shorter || !partial.starts_with(slice) {
                return Descent::Absent;
            }
            if partial.len() == slice.len() {
                return Descent::Here;
            }
            let Some(next) = children.get(usize::from(partial.at(slice.len()))).copied().flatten()
            else {
                return Descent::Absent;
            };
            *partial = partial.mid(slice.len() + 1);
            *key_nibbles += slice.len() + 1;
            Descent::Child(next)
        }
        trie_db::node::Node::Empty => Descent::Absent,
    }
}

/// Counts one merkle view, for the tests that assert how many a call computes.
fn viewed() {
    cfg_select! {
        test => tests::MERKLE_VIEWS.with(|views| views.set(views.get() + 1)),
        _ => {}
    }
}

pub(crate) fn successor(
    previous: &MerkleValues,
    rows: MerkleDelta,
) -> Result<MerkleValues, StoreError> {
    viewed();
    Ok(previous.apply(rows, |key, _| key.len() * 2)?)
}

/// Whether `version` keeps a value of `length` bytes out of its trie node, hashed, as trie-db's
/// layout of that version stores it.
pub(crate) fn hashed(version: StateVersion, length: usize) -> bool {
    version.state_value_threshold().is_some_and(|threshold| {
        length >= usize::try_from(threshold).expect("a threshold fits in a pointer width")
    })
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backend's reads over the SDK's `Backend` are in `state/backend.rs`"
)]
impl<S: FlatBacking> BlockTrie<S> {
    pub(crate) fn flat(&self) -> &FlatStorage {
        self.trie.backend_storage().flat_storage()
    }

    /// The authenticated header root captured by this state.
    pub fn root(&self) -> &H256 {
        self.trie.root()
    }

    /// The merkle values of this state.
    pub fn merkle(&self) -> Result<&MerkleValues, StoreError> {
        self.flat().merkle()
    }

    pub(crate) fn over(flat: S) -> Self {
        let root = match &flat.flat_storage().unfinalized {
            Some(applied) => applied.header_root,
            None => flat.flat_storage().root,
        };
        Self { trie: TrieBackendBuilder::new(flat, root).build(), _executing: None, computed: None }
    }

    pub(crate) const fn computed_mut(&mut self) -> &mut Option<Arc<crate::prepare::Results>> {
        &mut self.computed
    }

    pub(crate) fn executing(self, executing: Option<HistogramTimer>) -> Self {
        Self { trie: self.trie, _executing: executing, computed: self.computed }
    }

    /// The state and extrinsics-root versions of the next block, with configured substitutes.
    pub fn execution_version(&self) -> Result<(StateVersion, StateVersion), StoreError> {
        let selected = self.code(CallContext::Onchain)?;
        let version = selected.code().version();
        Ok((version.state_version(), version.extrinsics_root_state_version()))
    }

    /// The selected runtime admitted by the SDK under this state's execution settings.
    pub fn execution_code(&self, context: CallContext) -> Result<Selection, StoreError> {
        let flat = self.flat();
        code::execution_code(&flat.chain, &flat.runtimes, flat, context)
    }

    /// The runtime code selected for this state and call context.
    pub fn code(&self, context: CallContext) -> Result<Selection, StoreError> {
        let flat = self.flat();
        code::select(&flat.chain, &flat.runtimes, flat, context)
    }
}
impl BlockTrie<FlatStorage> {
    /// Whether this parent state supplies a producing runtime proved to lack the Ethereum API.
    pub(crate) fn before_ethereum(&self) -> bool {
        let flat = self.flat();
        code::original(&flat.runtimes, flat).is_ok_and(|((number, _), code)| {
            code::before_ethereum(&flat.chain, &flat.runtimes, number, code)
        })
    }

    /// Consumes this State into a reusable row source without acquiring another publication.
    pub fn into_row_source(self) -> RowSource {
        let mut state = self.trie.into_storage();
        *state.cursor.get_mut() = None;
        RowSource { state }
    }

    /// Ascending value-change candidates on this State's held lineage.
    /// Construction checks semantic transition coverage before yielding; `Break(block)`
    /// identifies its first unknown incoming transition. `Continue(None)` is cancellation.
    /// One interval keeps its captured history sources and logical positions between calls.
    pub fn storage_changes<'read, F: FnMut() -> bool + 'read>(
        &'read self,
        child: Option<&'read ChildInfo>,
        key: &'read [u8],
        blocks: RangeInclusive<u32>,
        cancelled: F,
    ) -> Result<ControlFlow<u32, Option<versions::Versions<'read, F>>>, StoreError> {
        versions::read(self, child.map(ChildInfo::storage_key), key, blocks, cancelled)
    }

    /// Selects transition candidates before reading keys, or reports incomplete transitions.
    /// The caller supplies the actual common ancestor's number, excluded from both paths.
    pub fn transition_keys<'states>(
        &'states self,
        previous: &'states Self,
        ancestor: u32,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<TransitionKeys<'states>>>, StoreError> {
        TransitionKeys::new(self, previous, ancestor, cancelled)
    }

    /// The state after the finalized block `at`, whose header commits to `root`, under the hold
    /// the caller took before loading `published`, which each read answers to. Only a bootstrap
    /// supplies code before its transaction commits; served States resolve it on first use.
    /// A client's state exists only where `published` keeps its block.
    /// Held `merkle` values serve the head.
    pub(crate) fn new(
        captured: FinalizedView,
        chain: Arc<Chain>,
        cache: Arc<SharedCache>,
        runtimes: Arc<runtime::Cache>,
        reads: Option<Histogram>,
    ) -> Result<Self, StoreError> {
        let FinalizedView { core, published, hold, at, root, merkle, code } = captured;
        let serving = match at {
            Some(block::Key { number, hash: _ }) => number,
            None => 0,
        };
        #[expect(clippy::disallowed_types, reason = "the cell that the `merkle` field declares")]
        let merkle = match merkle {
            Some(merkle) => OnceLock::from(merkle),
            None => OnceLock::new(),
        };
        #[expect(clippy::disallowed_types, reason = "the cell that the `code` field declares")]
        let code = match code {
            Some(hash) => OnceLock::from(hash),
            None => OnceLock::new(),
        };
        Ok(Self::over(FlatStorage {
            publication: Arc::new(kept::Publication::held(
                &core,
                published,
                hold.map(crate::store::Hold::captured),
                serving,
            )?),
            at,
            root,
            merkle,
            code,
            resolving_code: parking_lot::Mutex::new(()),
            unfinalized: None,
            chain,
            cache,
            runtimes,
            reads,
            cursor: parking_lot::Mutex::new(None),
        }))
    }

    /// The state after `blocks` over this finalized head's state, each block extending the one
    /// before it and the first extending the head, each materialized once at its import over the
    /// block before it, so no root is computed again. Their handles own the journals of every
    /// held block this state reads.
    pub(crate) fn above(self, blocks: &[&Materialized]) -> Result<Self, StoreError> {
        let mut position = self.flat().position()?;
        for block in blocks {
            let header = &block.header;
            if position.number.checked_add(1) != Some(header.number)
                || header.parent_hash != H256::from(position.hash)
            {
                return Err(StoreError::ParentMismatch { block: header.number });
            }
            position = block::Key { number: header.number, hash: block.hash.0 };
        }
        let Some(top) = blocks.last() else { return Ok(self) };
        let mut flat = self.trie.into_storage();
        *flat.cursor.get_mut() = None;
        let prior = flat.unfinalized.take();
        let mut runs = match &prior {
            Some(applied) => Vec::from(&*applied.source.blocks),
            None => Vec::new(),
        };
        runs.extend(blocks.iter().map(|block| block.overlay.clone()));
        #[expect(
            clippy::disallowed_types,
            reason = "the cells that the `merkle` and `code` fields declare"
        )]
        let (merkle, unresolved) = (OnceLock::new(), OnceLock::new());
        let mut applied = LineageHead {
            source: Arc::new(Lineage::new(runs.into_boxed_slice())),
            at: block::Key { number: top.header.number, hash: top.hash.0 },
            merkle,
            header_root: top.header.state_root,
            code: unresolved,
        };
        let held_code = flat.held_code(&applied)?;
        if let Some(code) = held_code {
            #[expect(clippy::disallowed_types, reason = "the cell that the `code` field declares")]
            let resolved = OnceLock::from(code);
            applied.code = resolved;
        }
        flat.unfinalized = Some(Arc::new(applied));
        Ok(Self::over(flat))
    }
}

/// A trie storage that reads through the flat storage it carries.
pub trait FlatBacking: sp_state_machine::TrieBackendStorage<BlakeTwo256> {
    /// The flat storage behind the trie storage.
    fn flat_storage(&self) -> &FlatStorage;
}

impl FlatBacking for FlatStorage {
    fn flat_storage(&self) -> &FlatStorage {
        self
    }
}

impl sp_state_machine::TrieBackendStorage<BlakeTwo256> for FlatStorage {
    fn get(&self, key: &H256, prefix: Prefix<'_>) -> Result<Option<DBValue>, DefaultError> {
        self.node(None, key, &prefix).map_err(|error| report(&error))
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the backend's reads of the flat state are in `state/backend.rs`"
)]
impl FlatStorage {
    pub(crate) fn overlay(&self) -> &Arc<NonCanonicalOverlay> {
        &self.core().held
    }

    pub(crate) fn core(&self) -> &Arc<Core> {
        self.publication.core()
    }

    pub(crate) fn position(&self) -> Result<block::Key, StoreError> {
        match &self.unfinalized {
            Some(applied) => Ok(applied.at),
            None => {
                let Some(at) = self.at else { return Err(StoreError::MissingHead) };
                Ok(at)
            }
        }
    }

    pub(crate) fn merkle(&self) -> Result<&MerkleValues, StoreError> {
        match &self.unfinalized {
            Some(applied) => {
                if let Some(merkle) = applied.merkle.get() {
                    return Ok(merkle);
                }
                let mut merkle = self.held()?.clone();
                for changes in applied.source.payloads.iter() {
                    merkle = successor(&merkle, changes.merkle_delta())?;
                }
                Ok(applied.merkle.get_or_init(|| merkle))
            }
            None => self.held(),
        }
    }

    /// The captured finalized base and the selected transitions above it.
    pub(crate) fn resolved(&self) -> (Option<u32>, Vec<Arc<Changes>>) {
        let payloads = match &self.unfinalized {
            Some(applied) => applied.source.payloads(),
            None => Vec::new(),
        };
        (self.at.map(|at| at.number), payloads)
    }

    /// The newest selected `:code` write, otherwise the captured base's identity when resolved.
    #[expect(
        clippy::option_option,
        reason = "the outer option says whether the chain or the base tells the identity, which a write may delete; `code::history::changed` returns the same pair"
    )]
    fn held_code(&self, applied: &LineageHead) -> Result<Option<Option<H256>>, StoreError> {
        match applied.source.version(None, sp_storage::well_known_keys::CODE, applied.at.number) {
            Some((changes, _)) => Ok(code::history::changed(&changes)?),
            None => Ok(self.code.get().copied()),
        }
    }

    /// The finalized block's merkle values, reconstructed on first use.
    fn held(&self) -> Result<&MerkleValues, StoreError> {
        if let Some(held) = self.merkle.get() {
            return Ok(held);
        }
        // reason: these are the values of the finalized state at `at`; a held chain's top is not
        // its block.
        let Some(block::Key { number, hash: _ }) = self.at else {
            return Err(StoreError::MissingHead);
        };
        let slot = &self.core().reconstructed;
        let last = slot
            .lock()
            .as_ref()
            .filter(|held| held.number == number && held.root == self.root)
            .map(|held| held.values.clone());
        let values = match last {
            Some(values) => values,
            None => {
                let values = kept::reconstructed(
                    &self.publication,
                    &self.chain.genesis_hash(),
                    number,
                    &self.root,
                )?;
                *slot.lock() =
                    Some(Reconstructed { number, root: self.root, values: values.clone() });
                values
            }
        };
        // reason: a concurrent first use may have filled the slot; the losing values are
        // released here.
        Ok(self.merkle.get_or_init(|| values))
    }

    /// The merkle values held without reconstruction: an unfinalized block's or the head's.
    pub(crate) fn held_merkle(&self) -> Option<&MerkleValues> {
        match &self.unfinalized {
            Some(applied) => applied.merkle.get(),
            None => self.merkle.get(),
        }
    }

    /// The authenticated code identity, resolved once through this State's publication.
    pub(crate) fn code_hash(&self) -> Result<Option<H256>, StoreError> {
        let code = match &self.unfinalized {
            Some(held) => &held.code,
            None => &self.code,
        };
        if let Some(code) = code.get() {
            return Ok(*code);
        }
        let _resolving_guard = self.resolving_code.lock();
        if let Some(code) = code.get() {
            return Ok(*code);
        }
        let resolved = match &self.unfinalized {
            Some(held) => match self.held_code(held)? {
                Some(identity) => identity,
                None => self.finalized_code()?,
            },
            None => self.finalized_code()?,
        };
        Ok(*code.get_or_init(|| resolved))
    }

    fn finalized_code(&self) -> Result<Option<H256>, StoreError> {
        if let Some(code) = self.code.get() {
            return Ok(*code);
        }
        let Some(block::Key { number, hash: _ }) = self.at else {
            return Err(StoreError::MissingRecord);
        };
        let code = self.publication.code_hash(number)?;
        Ok(*self.code.get_or_init(|| code))
    }

    /// The node at `hash` and `prefix` in `child`, or in the main trie if absent.
    pub(crate) fn node(
        &self,
        child: Option<&ChildInfo>,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if let Some(value) = self.cache.get(hash) {
            return Ok(Some(value));
        }
        let position = match child {
            Some(child) => (
                // reason: KeySpacedDBMut prepends child.keyspace() to every child node prefix.
                prefix
                    .0
                    .strip_prefix(child.keyspace())
                    .expect("child node prefixes begin with their keyspace"),
                prefix.1,
            ),
            None => *prefix,
        };
        let key = sp_trie::prefixed_key::<BlakeTwo256>(hash, *prefix);
        let rows = &self.core().held;
        reach(rows, OverlayEvent::Classified);
        if let Some(node) = rows.node(&key)? {
            self.cache.insert_copy(hash, &node);
            return Ok(Some(node));
        }
        kept::node(
            &self.publication,
            self.at.map(|at| at.number),
            &key,
            hash,
            prefix,
            &self.cache,
            || match child {
                Some(child) => self.child_historical_node(child, hash, &position),
                None => self.historical_node(hash, prefix),
            },
        )
    }

    /// Rebuilds a node of the finalized state at `at` from its own authenticated inputs, beneath
    /// any held chain: a held chain's journals are the only source of the nodes it inserted, so
    /// one missing from them fails the read with the SDK's error, never a reconstruction.
    fn historical_node(
        &self,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let merkle = self.held()?;
        for element in merkle.elements() {
            if let Element::Short { key: _, hashed: true, value } = element
                && value.as_ref() == hash.as_bytes()
            {
                return self.base_storage(
                    self.at.map(|at| at.number),
                    Some(merkle),
                    None,
                    element.key(),
                    &mut |stored| Ok(stored.map(|stored| stored.bytes.into_owned())),
                );
            }
        }
        // reason: a complete FRAME prefix selects its subtree, whose ancestors end above it.
        let selected = prefix.0.first_chunk::<32>().and_then(|key| merkle.position(key));
        let entries = match selected {
            Some(index) => {
                merkle.elements().get(index..=index).expect("a merkle position names an element")
            }
            None => {
                let nodes = crate::nodes::materialize(merkle, self.cache.hasher())?;
                let value = crate::nodes::get(&nodes, hash);
                self.cache.consolidate(nodes);
                if value.is_some() {
                    return Ok(value);
                }
                merkle.elements()
            }
        };
        let entry = Entry::of(prefix.0);
        for element in entries {
            let matches_hash = match element {
                Element::Prefix { id: _, node: _ } | Element::ChildRoots { node: _ } => false,
                Element::Short { key: _, hashed, value } => {
                    *hashed && value.as_ref() == hash.as_bytes()
                }
            };
            if !matches_hash && entry != Entry::of(element.key()) {
                continue;
            }
            // reason: a miss names its node's position; only the rows below it rebuild that node.
            let short = matches!(Entry::of(element.key()), Key::Short(_));
            let (start, end) = if short {
                (Vec::from(element.key()), Bound::Included(Vec::from(element.key())))
            } else {
                node_bounds(prefix)
            };
            let base = if short { 0 } else { element.key().len() };
            let rows = self
                .rows_over(
                    None,
                    &(Bound::Included(start.as_slice()), end.as_ref().map(Vec::as_slice)),
                    None,
                )?
                .map(|row| without_base(row, base));
            let depth = if short { 0 } else { nibbles(prefix) - 2 * base };
            if let Some(value) =
                crate::nodes::read::rebuild(hash, depth, rows, Some(&self.cache))?.1
            {
                return Ok(Some(value));
            }
        }
        self.keyspaced_node(merkle, hash, prefix)
    }

    /// The node at `hash` and `prefix` in the child trie of whichever SDK keyspace begins
    /// `prefix`, among the children of the finalized state that `merkle` holds.
    fn keyspaced_node(
        &self,
        merkle: &MerkleValues,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        // reason: the historical reader is forward-only. Each possible SDK keyspace is
        // resolved at this captured block, including children since deleted from the head.
        for length in 0..=prefix.0.len() {
            let Some((keyspace, relative)) = prefix.0.split_at_checked(length) else { break };
            let child = ChildInfo::new_default(keyspace);
            // reason: a stored child root is the 32-byte root the store computed for it.
            let root = self.base_storage(
                self.at.map(|at| at.number),
                Some(merkle),
                None,
                &child.prefixed_storage_key(),
                &mut |value| Ok(value.is_some()),
            )?;
            if !root {
                continue;
            }
            if let Some(value) = self.child_historical_node(&child, hash, &(relative, prefix.1))? {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }

    fn child_historical_node(
        &self,
        child: &ChildInfo,
        hash: &H256,
        prefix: &Prefix<'_>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let mut rows = Vec::new();
        let listed =
            self.rows_over(Some(child), &(Bound::Included(prefix.0), Bound::Unbounded), None)?;
        for row in listed {
            let (key, StorageBytes { hashed, bytes: value }) = row?;
            match below(&key, prefix) {
                Ordering::Less => {}
                Ordering::Greater => break,
                Ordering::Equal => {
                    rows.push(RawRow { key, value: StorageBytes { hashed, bytes: value } })
                }
            }
        }
        let nodes = subtrie(&rows, nibbles(prefix), self.cache.hasher())?;
        let value = crate::nodes::get(&nodes, hash);
        self.cache.consolidate(nodes);
        Ok(value)
    }

    pub(crate) fn closest_merkle_value<
        L: sp_trie::TrieConfiguration<Hash = BlakeTwo256, Codec = sp_trie::NodeCodec<BlakeTwo256>>,
        F: Fn(&H256, Prefix<'_>) -> Result<Option<Vec<u8>>, StoreError> + Send + Sync + ?Sized,
    >(
        transaction: &sp_state_machine::BackendTransaction<BlakeTwo256>,
        read: &F,
        root: &H256,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let mut hash = *root;
        let mut key_nibbles = 0;
        let mut partial = trie_db::NibbleSlice::new(key);
        let mut inline = None;
        let (encoded, depth) = loop {
            let data = match inline {
                Some(data) => data,
                None => {
                    let nibbles = trie_db::NibbleSlice::new(key);
                    let suffix = nibbles.mid(key_nibbles);
                    let prefix = suffix.left();
                    match transaction.raw(&hash, prefix).filter(|(_, count)| *count > 0_i32) {
                        Some((node, _)) => node.clone(),
                        None => match read(&hash, prefix)? {
                            Some(data) => data,
                            None => {
                                return Err(StoreError::MissingNode { hash });
                            }
                        },
                    }
                }
            };
            let node = <L::Codec as trie_db::NodeCodec>::decode(&data)
                .map_err(|error| StoreError::InvalidMerkle(merkle::MerkleError::Decode(error)))?;
            let next = match descend(&node, &mut partial, &mut key_nibbles) {
                Descent::Here => break (data, key_nibbles),
                Descent::Absent => return Ok(None),
                Descent::Child(next) => next,
            };
            match next {
                trie_db::node::NodeHandle::Hash(next) => {
                    hash = H256::from_slice(next);
                    inline = None;
                }
                trie_db::node::NodeHandle::Inline(next) => inline = Some(Vec::from(next)),
            }
        };
        let (value, _) = closest_descendant(key, depth, key.len() * 2, &encoded)?;
        Ok(Some(value))
    }

    /// The value at `key`: the unfinalized blocks' or the overlay's entry where one holds it,
    /// otherwise the flat row.
    #[expect(
        clippy::same_name_method,
        reason = "readers across the store read a value by this name; the trait's `get` reads a trie node"
    )]
    pub(crate) fn get(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<StorageBytes<StorageValue>>, StoreError> {
        self.with_storage(child, key, &mut |value| {
            Ok(value.map(|value| StorageBytes {
                hashed: value.hashed,
                bytes: value.bytes.into_owned(),
            }))
        })
    }

    /// The root of `child`, `None` where the main trie holds none.
    pub(crate) fn child_root(&self, child: &ChildInfo) -> Result<Option<H256>, StoreError> {
        // reason: a stored child root is the 32-byte root the store computed for it.
        self.with_storage(None, &child.prefixed_storage_key(), &mut |value| {
            Ok(value.map(|value| H256::from_slice(value.bytes.as_ref())))
        })
    }

    /// The value of `key` when the key cursor last returned it, moved out for the one read that
    /// follows a step.
    pub(crate) fn stepped(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Option<StorageBytes<StorageValue>> {
        self.cursor
            .lock()
            .as_mut()
            .filter(|cursor| {
                cursor.child.as_ref() == child && cursor.rows.last.as_deref() == Some(key)
            })?
            .value
            .take()
    }

    /// Continues the state's key cursor within its entry before opening later entries. The
    /// runtime reads the value of the key it iterated to, so the step reads the pair and the
    /// cursor keeps the value for that read.
    fn next_key(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let resumed = {
            let mut slot = self.cursor.lock();
            if let Some(cursor) = slot.as_mut().filter(|cursor| resumes(cursor, child, key)) {
                if let Some(value) = cursor.value.take() {
                    cursor.rows.recycle(value.bytes);
                }
                match cursor.rows.next() {
                    Some(Ok((found, value))) => {
                        cursor.value = Some(value);
                        return Ok(Some(found));
                    }
                    Some(Err(error)) => {
                        *slot = None;
                        return Err(error);
                    }
                    None => {}
                }
            }
            slot.take().filter(|cursor| resumes(cursor, child, key))
        };
        let (mut cursor, mut end) = match resumed {
            Some(mut cursor) => {
                let end = core::mem::replace(&mut cursor.rows.end, Bound::Unbounded);
                (cursor, end)
            }
            None => {
                let end = match (
                    child,
                    kept::entry_from_bounds(&(Bound::Excluded(key), Bound::Unbounded)),
                ) {
                    (None, Some(entry)) => match kept::entry_end(&entry) {
                        Some(end) => Bound::Excluded(end),
                        None => Bound::Unbounded,
                    },
                    _ => Bound::Unbounded,
                };
                let rows = self
                    .owned_rows(child, &(Bound::Excluded(key), end.as_ref().map(Vec::as_slice)))?;
                (ReadCursor { child: child.cloned(), rows, value: None }, end)
            }
        };
        loop {
            if let Some((found, value)) = cursor.rows.next().transpose()? {
                cursor.value = Some(value);
                *self.cursor.lock() = Some(cursor);
                return Ok(Some(found));
            }
            let Bound::Excluded(next) = end else { return Ok(None) };
            cursor.rows = self.owned_rows(child, &(Bound::Included(&next), Bound::Unbounded))?;
            end = Bound::Unbounded;
        }
    }

    /// The rows of the main trie or of `child` within `bounds`, read through this State's
    /// publication.
    pub(crate) fn owned_rows(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Rows, StoreError> {
        self.rows_over(child, bounds, self.unfinalized.as_ref())
    }

    /// The rows within `bounds` of the captured finalized base, merged with the fixed lineage.
    fn rows_over(
        &self,
        child: Option<&ChildInfo>,
        bounds: &(Bound<&[u8]>, Bound<&[u8]>),
        applied: Option<&Arc<LineageHead>>,
    ) -> Result<Rows, StoreError> {
        let genesis = self.chain.genesis_hash();
        let block = self.at.map(|at| at.number);
        let held = applied.map(|applied| HeldRun {
            source: Arc::clone(&applied.source),
            child: child.cloned(),
            from: bounds.0.map(Vec::from),
            merge: None,
            next: None,
        });
        let entries = entries(child, bounds, || Ok(self.held()?.clone()))?;
        if matches!(entries, kept::Entries::Single(_)) && self.merkle.get().is_none() {
            let _ = self.position()?;
        }
        let current =
            kept::HistoryRows::new(&self.publication, &genesis, block, entries, None, bounds)?;
        let end = bounds.1.map(Vec::from);
        let ended = inverted(&bounds.0, &bounds.1);
        Ok(Rows {
            current: Some(Current::Pairs { rows: current, next: None }),
            held,
            end,
            last: None,
            ended,
        })
    }
}

/// The existing finalized/held merge, with one position shared by key and pair iteration.
pub struct Rows {
    current: Option<Current>,
    held: Option<HeldRun>,
    end: Bound<Vec<u8>>,
    /// Changing read mode also resumes after consumed held deletions.
    last: Option<Vec<u8>>,
    ended: bool,
}

impl core::fmt::Debug for Rows {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Rows")
            .field("last", &self.last)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

enum Current {
    Pairs { rows: kept::HistoryRows<crate::file::raw::Row>, next: Option<StoragePair> },
    Keys { rows: kept::HistoryRows<crate::file::raw::KeyRow>, next: Option<KeyOwned> },
}

type KeyOwned = Result<(Vec<u8>, ()), StoreError>;

/// A row of a merge, owned: the key, and its value with the threshold flag or `None` for a
/// deletion or a projection to keys.
struct ReadRow {
    key: Vec<u8>,
    value: Option<StorageBytes<Vec<u8>>>,
}

/// What a step of the merge hands out: keys alone, or keys with their values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Keys,
    Pairs,
}

impl Current {
    fn head(&mut self) -> Result<Option<&[u8]>, StoreError> {
        match self {
            Self::Pairs { rows, next } => peeked(rows, next),
            Self::Keys { rows, next } => peeked(rows, next),
        }
    }

    fn take(&mut self) -> Option<Result<ReadRow, StoreError>> {
        match self {
            Self::Pairs { rows: _, next } => {
                next.take().map(|row| row.map(|(key, value)| ReadRow { key, value: Some(value) }))
            }
            Self::Keys { rows: _, next } => {
                next.take().map(|row| row.map(|(key, ())| ReadRow { key, value: None }))
            }
        }
    }
}

/// The key of `rows`' next row, read into `next` where it holds none; a failed read is returned
/// and leaves `next` empty.
fn peeked<'next, V>(
    rows: &mut impl Iterator<Item = Result<(Vec<u8>, V), StoreError>>,
    next: &'next mut Option<Result<(Vec<u8>, V), StoreError>>,
) -> Result<Option<&'next [u8]>, StoreError> {
    if next.is_none() {
        *next = rows.next();
    }
    if let Some(Err(error)) = next.take_if(|row| row.is_err()) {
        return Err(error);
    }
    Ok(next.as_ref().and_then(|row| row.as_ref().ok()).map(|(key, _)| key.as_slice()))
}

impl Rows {
    /// Continues the merge over the captured lineage, keeping its position across drain.
    fn follow(&mut self) {
        let Some(run) = &mut self.held else { return };
        if run.next.is_none() {
            run.next = run.seek(self.last.as_deref(), &self.end.as_ref().map(Vec::as_slice));
            if run.next.is_none() {
                self.held = None;
            }
        }
    }

    /// Projects the base rows to pairs for `Pairs`, or to keys once no pair is buffered.
    fn project(&mut self, projection: ReadMode) -> Result<(), StoreError> {
        let projected = match &mut self.current {
            Some(Current::Keys { rows: _, next: _ }) => projection == ReadMode::Pairs,
            Some(Current::Pairs { rows, next }) if projection == ReadMode::Keys => {
                if next.is_none() {
                    *next = rows.buffered();
                }
                next.is_none()
            }
            Some(Current::Pairs { rows: _, next: _ }) | None => false,
        };
        if projected {
            let after = self.last.as_deref();
            self.current = Some(match self.current.take().expect("a live cursor keeps its rows") {
                Current::Keys { rows, next: _ } => {
                    Current::Pairs { rows: rows.project(after)?, next: None }
                }
                Current::Pairs { rows, next: _ } => {
                    Current::Keys { rows: rows.project(after)?, next: None }
                }
            });
        }
        Ok(())
    }

    fn step(&mut self, projection: ReadMode) -> Option<Result<ReadRow, StoreError>> {
        if self.ended {
            return None;
        }
        let result = (|| {
            loop {
                self.follow();
                self.project(projection)?;
                let current =
                    self.current.as_mut().expect("a live cursor keeps its rows until it ends");
                let candidate = self
                    .held
                    .as_ref()
                    .and_then(|run| run.next.as_ref())
                    .map(|selected| selected.key.as_slice());
                let key = current.head()?;
                let select =
                    candidate.is_some_and(|selected| key.is_none_or(|key| selected <= key));
                let consume = select && key == candidate;
                if consume {
                    drop(current.take());
                }
                let next = if select {
                    match self.take_held(projection) {
                        Some(row) => row,
                        None => continue,
                    }
                } else {
                    match current.take() {
                        Some(row) => row?,
                        None => return Ok(None),
                    }
                };
                self.remember(&next.key);
                return Ok(Some(next));
            }
        })();
        if !matches!(result, Ok(Some(_))) {
            self.ended = true;
            self.current = None;
            self.held = None;
        }
        result.transpose()
    }

    /// Records `key` as the last key handed out.
    fn remember(&mut self, key: &[u8]) {
        match &mut self.last {
            Some(last) => {
                last.clear();
                last.extend_from_slice(key);
            }
            None => self.last = Some(Vec::from(key)),
        }
    }

    /// The chain's selected row, or `None` for a deletion, which is passed over while projection
    /// resumes after it.
    fn take_held(&mut self, projection: ReadMode) -> Option<ReadRow> {
        // reason: the caller selected the chain's next row.
        let ReadRow { key, value } = self
            .held
            .as_mut()
            .and_then(|run| run.next.take())
            .expect("the selected chain row is present");
        match value {
            Some(value) => Some(ReadRow {
                key,
                value: match projection {
                    ReadMode::Pairs => Some(value),
                    ReadMode::Keys => None,
                },
            }),
            None => {
                self.last = Some(key);
                None
            }
        }
    }

    /// Gives back a value a step handed out and its reader did not keep, for the next step.
    pub(crate) fn recycle(&mut self, value: Vec<u8>) {
        if let Some(Current::Pairs { rows, next: _ }) = &mut self.current {
            rows.recycle(value);
        }
    }

    pub(crate) fn next_key(&mut self) -> Option<Result<Vec<u8>, StoreError>> {
        self.step(ReadMode::Keys).map(|row| row.map(|step| step.key))
    }
}

impl Iterator for Rows {
    type Item = StoragePair;
    fn next(&mut self) -> Option<Self::Item> {
        self.step(ReadMode::Pairs).map(|row| {
            row.map(|step| (step.key, step.value.expect("a pair step projects its value")))
        })
    }
}

/// A cursor's fixed lineage, merge position and next row.
struct HeldRun {
    source: Arc<Lineage>,
    child: Option<ChildInfo>,
    from: Bound<Vec<u8>>,
    merge: Option<HeldMerge>,
    next: Option<ReadRow>,
}

impl HeldRun {
    fn seek(&mut self, last: Option<&[u8]>, to: &Bound<&[u8]>) -> Option<ReadRow> {
        let child = self.child.as_ref().map(ChildInfo::storage_key);
        let from = match last {
            Some(last) => Bound::Excluded(last),
            None => self.from.as_ref().map(Vec::as_slice),
        };
        let merge = self
            .merge
            .get_or_insert_with(|| HeldMerge::seeded(&self.source.payloads, child, &from));
        merge.next(&self.source.payloads, to)
    }
}

/// One block's next row in a merge: its key, owned, the block's position in the merged blocks,
/// the row's item and the end of the block's rows in the merged namespace. Heads order by the
/// least key first and, among equal keys, the newest block, so `BinaryHeap`, a max-heap, pops
/// the version a read selects.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Head {
    key: core::cmp::Reverse<Vec<u8>>,
    position: usize,
    item: u32,
    end: u32,
}

/// An ordered merge of the captured payloads in one namespace. Each step visits only the
/// blocks that wrote its key, without taking an index guard.
struct HeldMerge(std::collections::BinaryHeap<Head>);

impl HeldMerge {
    /// Each selected block's first row in `child`, positioned by binary search.
    fn seeded(held: &[Arc<Changes>], child: Option<&[u8]>, from: &Bound<&[u8]>) -> Self {
        let mut heads = std::collections::BinaryHeap::with_capacity(held.len());
        for (position, changes) in held.iter().enumerate() {
            let Some(rows) = crate::generation::namespace(changes, child) else { continue };
            let Some(item) = crate::generation::rows_from(&rows, from) else { continue };
            heads.push(Head {
                key: core::cmp::Reverse(Vec::from(changes.storage_key(item))),
                position,
                item,
                end: rows.item(rows.len()),
            });
        }
        Self(heads)
    }

    /// The newest version of the least key, advancing every block that wrote it.
    fn next(&mut self, held: &[Arc<Changes>], to: &Bound<&[u8]>) -> Option<ReadRow> {
        let peeked = self.0.peek()?;
        if match *to {
            Bound::Included(to) => peeked.key.0.as_slice() > to,
            Bound::Excluded(to) => peeked.key.0.as_slice() >= to,
            Bound::Unbounded => false,
        } {
            return None;
        }
        // reason: peeked above.
        let newest = self.0.pop().expect("a peeked head is still in the heap");
        let changes = held.get(newest.position).expect("a head names a selected block");
        let value = crate::generation::value(changes, newest.item).map(
            |StorageBytes { hashed, bytes: value }| StorageBytes {
                hashed,
                bytes: Vec::from(value),
            },
        );
        let key = newest.key.0.clone();
        self.advance(changes, newest);
        while self.0.peek().is_some_and(|older| older.key.0 == key) {
            // reason: peeked above.
            let older = self.0.pop().expect("a peeked head is still in the heap");
            self.advance(held.get(older.position).expect("a head names a selected block"), older);
        }
        Some(ReadRow { key, value })
    }

    fn advance(&mut self, changes: &Changes, mut head: Head) {
        head.item += 1;
        if head.item < head.end {
            head.key.0.clear();
            head.key.0.extend_from_slice(changes.storage_key(head.item));
            self.0.push(head);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
